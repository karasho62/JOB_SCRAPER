"""Shared Playwright runner for browser-backed generic Sources (ADR-0015, ADR-0016, ADR-0017)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from dataclasses import dataclass
import logging
import re
import tempfile
from typing import Any, NoReturn

import httpx

from app.utils.run_metrics import timed, timed_async
from app.config import settings
from app.utils.async_work import await_owned
from app.manual_actions.browser_tabs import has_other_open_tab, page_is_closed
from app.manual_actions.live_browser_registry import get_live_browser_registry, is_live_browser_session
from app.scraper.browser_launch import launch_persistent_context_with_fallback_async
from app.scraper.browser_lightweight import (
    install_async_lightweight_routes,
    should_enable_lightweight_page_mode,
)
from app.scraper.retry_after import RetryAfterTooLong, RetryWindow
from app.scraper.browser_worker_budget import GlobalBrowserWorkerBudgetCoordinator
from app.scraper.isolated_worker_pool import (
    IsolatedWorkerPoolCoordinator,
    run_worker_io,
    derive_worker_profile_path,
)
from app.scraper.manual_action import (
    derive_source_browser_profile_path,
    resolve_manual_action_cdp_connect_host,
)
from app.services.crawl_cancellation_token import CrawlCancellationRequested
from app.sources.connectors.base import (
    DEFAULT_HTTP_HEADERS,
    SourceBlockedError,
    detect_waf_or_block,
    raise_for_browser_status,
)

logger = logging.getLogger(__name__)

# A listing container and the old cards can remain visible while the site's
# request is in flight. Observe job identities, ignoring loading skeletons.
_LISTING_KEYS = """selector => Array.from(document.querySelectorAll(selector), node =>
    node.getAttribute('data-job-id') ||
    (node.matches('a') ? node : node.querySelector('a[href]'))?.getAttribute('href')
).filter(key => key && key !== '#')"""
_LISTING_ADVANCED = """([selector, previous]) => {
    const keys = (%s)(selector);
    const old = new Set(previous);
    return keys.some(key => !old.has(key));
}""" % _LISTING_KEYS


_CLOSED_TARGET_MARKERS = (
    "target page, context or browser has been closed",
    "browser has been closed",
    "context or browser has been closed",
    "browser context is unavailable",
    "target closed",
    "connection closed",
    "session closed",
)


_PROXY_TRANSPORT_MARKERS = (
    "err_proxy",
    "err_tunnel",
    "err_socks",
)
_NETWORK_ERR_MARKERS = (
    "net::err_",
    "ns_error_",
    *_PROXY_TRANSPORT_MARKERS,
)


class _PaginationStallTimeoutError(TimeoutError):
    """Raised when a JS pagination click settles without rendering new cards."""


def is_target_closed_error(exc: BaseException) -> bool:
    """Return True if *exc* represents a closed Playwright page/context/CDP browser."""
    if type(exc).__name__ == "TargetClosedError":
        return True
    msg = str(exc or "").lower()
    return any(marker in msg for marker in _CLOSED_TARGET_MARKERS)


_is_target_closed_error = is_target_closed_error


@dataclass(frozen=True)
class BrowserFetchResult:
    html: str
    final_url: str
    status_code: int


class GenericBrowserSourceRunner:
    """Isolated Playwright browser worker adhering to Global Browser Worker Budget.

    Guarantees:
    - Acquires 1 elastic browser slot via `GlobalBrowserWorkerBudgetCoordinator.acquire_slot()`
      before launching Chromium, automatically heartbeating while active and releasing
      immediately on exit, `SourceBlockedError`, `CancelledError`, or error.
    - Isolates multi-worker profile directories via `derive_worker_profile_path()`.
    - Supports `reuse_open_browser` CDP attachment via `LiveBrowserRegistry` without
      closing the operator's verification window on exit.
    - Respects headless-only `Lightweight Page Mode` (ADR-0016).
    - Never attempts to bypass CAPTCHAs or Cloudflare Turnstile challenges.
    """

    def __init__(
        self,
        *,
        source_site: str,
        crawl_job_id: str | None = None,
        worker_index: int = 1,
        crawl_mode: str = "headless",
        lightweight_page_mode: bool = False,
        reuse_open_browser: bool = False,
        browser_profile_path: str | None = None,
        proxy_config: dict[str, str] | None = None,
        session_factory: Any = None,
        cancellation_token: Any | None = None,
        coordinator: IsolatedWorkerPoolCoordinator | None = None,
        navigation_timeout_ms: int = 30000,
        retry_window: RetryWindow | None = None,
        before_navigation: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self.source_site = str(source_site).strip().lower()
        self.crawl_job_id = str(crawl_job_id or f"smoke-{self.source_site}")
        self.worker_index = max(1, int(worker_index))
        self.crawl_mode = "headed" if crawl_mode == "headed" else "headless"
        self.lightweight_page_mode = bool(lightweight_page_mode)
        self.reuse_open_browser = bool(reuse_open_browser)
        self.browser_profile_path = browser_profile_path
        self.proxy_config = proxy_config
        self.session_factory = session_factory
        self.cancellation_token = cancellation_token
        self.coordinator = coordinator
        self.navigation_timeout_ms = navigation_timeout_ms
        self.retry_window = retry_window or RetryWindow(self.source_site)
        self._before_navigation = before_navigation

        self._slot_cm: Any = None
        self._lease_id: str | None = None
        self._pw_ctx: Any = None
        self._playwright: Any = None
        self._cdp_browser: Any = None
        self._context: Any = None
        self._cdp_work_page: Any = None
        self._cdp_work_page_owned: bool = False
        self._pagination_page: Any = None
        self._pagination_base_url: str | None = None
        self._pagination_position = 1
        self._attached_over_cdp: bool = False
        self._temp_dir: tempfile.TemporaryDirectory[str] | None = None

    @timed_async("browser_start")
    async def __aenter__(self) -> GenericBrowserSourceRunner:
        if self.session_factory is not None:
            budget = GlobalBrowserWorkerBudgetCoordinator(
                session_factory=self.session_factory,
            )
            self._slot_cm = budget.acquire_slot(
                source_site=self.source_site,
                crawl_job_id=self.crawl_job_id,
                worker_index=self.worker_index,
                cancellation_token=self.cancellation_token,
                coordinator=self.coordinator,
            )
            self._lease_id = await self._slot_cm.__aenter__()

        try:
            from playwright.async_api import async_playwright

            self._pw_ctx = async_playwright()
            self._playwright = await self._pw_ctx.__aenter__()

            user_data_dir = self._resolve_profile_dir()

            if self.reuse_open_browser and user_data_dir:
                attached = await self._try_attach_live_cdp(user_data_dir)
                if attached:
                    return self
                raise SourceBlockedError(
                    f"No reusable {self.source_site} verified browser session is available "
                    "for this profile. Click Open Verification Browser again (keep it open) "
                    "or choose Fresh Profile.",
                    source_site=self.source_site,
                    classification="content_anomaly",
                    evidence={"reason": "cdp_session_unavailable"},
                )

            headless = self.crawl_mode != "headed"
            extra_launch_kwargs: dict[str, Any] = {
                "user_agent": DEFAULT_HTTP_HEADERS["User-Agent"],
                "locale": "en-HK",
                "viewport": {"width": 1366, "height": 900},
                "args": ["--disable-blink-features=AutomationControlled"],
            }
            if self.proxy_config:
                extra_launch_kwargs["proxy"] = self.proxy_config

            launch_result = await launch_persistent_context_with_fallback_async(
                self._playwright.chromium,
                user_data_dir=user_data_dir,
                browser_channel=(
                    settings.jobsdb_headed_browser_channel if not headless else None
                ),
                executable_path=None,
                headless=headless,
                extra_launch_kwargs=extra_launch_kwargs,
            )
            self._context = launch_result.context
            if should_enable_lightweight_page_mode(
                lightweight_page_mode=self.lightweight_page_mode,
                crawl_mode=self.crawl_mode,
                resume_strategy=(
                    "reuse_open_browser" if self.reuse_open_browser else None
                ),
            ):
                await install_async_lightweight_routes(self._context)
            return self
        except BaseException:
            await self.close()
            raise

    @timed_async("browser_stop")
    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        await self.close()

    async def _try_attach_live_cdp(self, profile_path: str) -> bool:
        session = await run_worker_io(lambda: get_live_browser_registry().get(profile_path))
        if not is_live_browser_session(session):
            logger.warning(
                "manual_action_attach_failure source=%s profile=%s reason=no_live_session",
                self.source_site,
                profile_path,
            )
            return False

        debug_port = session.debug_port
        cdp_host = settings.manual_action_cdp_host or settings.manual_action_helper_host
        cdp_connect_host = resolve_manual_action_cdp_connect_host(cdp_host)
        cdp_url = f"http://{cdp_connect_host}:{debug_port}"
        logger.info(
            "manual_action_attach_attempt source=%s cdp_host=%s cdp_connect_host=%s debug_port=%s profile=%s",
            self.source_site,
            cdp_host,
            cdp_connect_host,
            debug_port,
            profile_path,
        )
        try:
            self._cdp_browser = await self._playwright.chromium.connect_over_cdp(
                cdp_url
            )
            contexts = list(getattr(self._cdp_browser, "contexts", ()) or ())
            if not contexts:
                logger.warning("No verified browser context for source=%s", self.source_site)
                return False
            self._context = contexts[0]
            self._attached_over_cdp = True
            logger.info(
                "manual_action_attach_success source=%s cdp_url=%s pages=%d",
                self.source_site,
                cdp_url,
                len(list(getattr(self._context, "pages", ()) or ())),
            )
            return True
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "manual_action_attach_failure source=%s cdp_url=%s profile=%s error=%s",
                self.source_site,
                cdp_url,
                profile_path,
                exc,
            )
            return False

    def _resolve_profile_dir(self) -> str:
        if self.reuse_open_browser:
            base = self.browser_profile_path or derive_source_browser_profile_path(
                self.source_site, settings.jobsdb_headed_browser_user_data_dir
            )
            if not base:
                raise SourceBlockedError(
                    "No verified browser profile is configured for this source.",
                    source_site=self.source_site,
                    classification="content_anomaly",
                    evidence={"reason": "cdp_session_unavailable"},
                )
            # The registry may refer to a host-only profile outside this container.
            return derive_worker_profile_path(base, self.worker_index)
        # Fresh runs, including headed retries, must never inherit host cookies.
        if self._temp_dir is None:
            self._temp_dir = tempfile.TemporaryDirectory(
                prefix=f"jobscraper-{self.source_site}-", suffix=f"-w{self.worker_index}"
            )
        return self._temp_dir.name

    @staticmethod
    def _urls_match_for_reuse(target_url: str, existing_url: str) -> bool:
        from urllib.parse import urlsplit

        try:
            t = urlsplit(str(target_url or "").strip())
            e = urlsplit(str(existing_url or "").strip())
        except ValueError:
            return False
        if (
            t.scheme not in {"https", "http"} or e.scheme != t.scheme
            or not t.netloc or t.netloc.lower() != e.netloc.lower()
            or t.query != e.query or t.fragment != e.fragment
        ):
            return False
        t_path = t.path.rstrip("/")
        e_path = e.path.rstrip("/")
        if t_path == e_path:
            return True
        # Robert Walters also serves /<category>/jobs.html under /expertise.
        return bool(
            t.hostname in {"www.robertwalters.com.hk", "robertwalters.com.hk"}
            and t_path and e_path == "/expertise" + t_path
        )

    def _raise_cdp_closed_block(self, url: str, exc: BaseException) -> NoReturn:
        self._cdp_work_page = None
        self._cdp_work_page_owned = False
        raise SourceBlockedError(
            f"{self.source_site} verification browser window was closed or disconnected. "
            "Click Open Verification Browser again (keep it open) and resume this crawl.",
            source_site=self.source_site,
            classification="content_anomaly",
            blocked_url=url,
            evidence={"reason": "browser_target_closed", "error_type": type(exc).__name__},
        ) from exc

    async def _pace_navigation(self) -> None:
        if self._before_navigation is not None:
            await self._before_navigation()
        await self.retry_window.wait()

    async def _navigate(self, page: Any, url: str) -> int:
        await self._pace_navigation()
        with timed("navigate"):
            response = await page.goto(
                url,
                wait_until="domcontentloaded",
                timeout=self.navigation_timeout_ms,
            )
        if response is None:
            return 200
        headers = getattr(response, "headers", {}) or {}
        self.retry_window.observe(headers.get("retry-after"))
        return int(response.status)

    async def _read_and_validate_page(
        self,
        page: Any,
        *,
        url: str,
        status_code: int,
        wait_selector: str | None,
        wait_ms: int,
        selector_timeout_ms: int = 8000,
    ) -> BrowserFetchResult:
        if status_code >= 400:
            # A failed navigation cannot yield a trusted vacancy. Classify
            # access challenges first, then use the normal HTTP failure paths
            # (notably terminal 404/410) without waiting for job selectors.
            wait_selector = None
            wait_ms = 0
        if wait_selector:
            try:
                if "script" in wait_selector and callable(getattr(page, "wait_for_function", None)):
                    # A script is attached but never visible. Wait for the
                    # relevant data or an ordinary visible fallback element.
                    with timed("ready"):
                        await page.wait_for_function(
                            """selector => {
                                if (/just a moment|attention required|verify you are human/i.test(document.title)) return true;
                                return Array.from(document.querySelectorAll(selector)).some(node => {
                                    if (node.tagName !== 'SCRIPT') {
                                        return node.getClientRects().length && getComputedStyle(node).visibility !== 'hidden';
                                    }
                                    const data = node.textContent || '';
                                    if (node.id === '__NEXT_DATA__') return data.includes('props');
                                    return data.includes('JobPosting') && data.includes('description');
                                });
                            }""",
                            arg=wait_selector, polling=100, timeout=selector_timeout_ms,
                        )
                else:
                    with timed("ready"):
                        await page.wait_for_selector(wait_selector, timeout=selector_timeout_ms)
            except Exception as exc:  # noqa: BLE001
                if _is_target_closed_error(exc):
                    raise
        elif wait_ms > 0:
            with timed("ready"):
                await asyncio.sleep(wait_ms / 1000.0)

        html = await page.content()
        final_url = page.url or url
        blocked = detect_waf_or_block(
            source_site=self.source_site,
            status_code=status_code,
            url=final_url,
            body=html,
        )
        if blocked is not None:
            raise blocked
        raise_for_browser_status(self.source_site, final_url, status_code)
        return BrowserFetchResult(
            html=html,
            final_url=final_url,
            status_code=status_code,
        )

    def _normalize_browser_transport_error(
        self, url: str, exc: BaseException
    ) -> httpx.TransportError | None:
        """Normalize Playwright timeouts and network/proxy errors into httpx.TransportError."""
        if isinstance(
            exc,
            (
                SourceBlockedError,
                httpx.HTTPError,
                RetryAfterTooLong,
                CrawlCancellationRequested,
                _PaginationStallTimeoutError,
                asyncio.CancelledError,
                KeyboardInterrupt,
                SystemExit,
            ),
        ):
            return None
        if _is_target_closed_error(exc):
            return None
        exc_type = type(exc)
        module = str(getattr(exc_type, "__module__", "") or "")
        type_name = exc_type.__name__
        msg = str(exc or "").lower()
        is_playwright_exc = module.startswith("playwright.")
        is_timeout = type_name in {"TimeoutError", "PlaywrightTimeoutError"} or isinstance(
            exc, TimeoutError
        )
        is_network_msg = any(marker in msg for marker in _NETWORK_ERR_MARKERS)
        if not (is_playwright_exc or is_timeout or is_network_msg):
            return None

        request = httpx.Request("GET", url)
        if any(marker in msg for marker in _PROXY_TRANSPORT_MARKERS):
            return httpx.ProxyError(
                f"{self.source_site} browser proxy transport failed ({type_name})",
                request=request,
            )
        if is_timeout or "err_timed_out" in msg:
            return httpx.ReadTimeout(
                f"{self.source_site} browser navigation timed out",
                request=request,
            )
        return httpx.ConnectError(
            f"{self.source_site} browser transport failed ({type_name})",
            request=request,
        )

    async def _fetch_with_page(
        self,
        page: Any,
        *,
        url: str,
        wait_selector: str | None,
        wait_ms: int,
    ) -> BrowserFetchResult:
        try:
            status_code = await self._navigate(page, url)
            return await self._read_and_validate_page(
                page,
                url=url,
                status_code=status_code,
                wait_selector=wait_selector,
                wait_ms=wait_ms,
            )
        except SourceBlockedError:
            raise
        except Exception as exc:  # noqa: BLE001
            if (self.reuse_open_browser or self._attached_over_cdp) and _is_target_closed_error(
                exc
            ):
                self._raise_cdp_closed_block(url, exc)
            transport_exc = self._normalize_browser_transport_error(url, exc)
            if transport_exc is not None:
                raise transport_exc from exc
            raise

    async def _get_or_create_cdp_work_page(self, url: str) -> Any:
        if self._cdp_work_page is not None and page_is_closed(self._cdp_work_page):
            self._cdp_work_page = None
            self._cdp_work_page_owned = False
        if self._cdp_work_page is None:
            try:
                self._cdp_work_page = await self._context.new_page()
                self._cdp_work_page_owned = True
            except Exception as exc:  # noqa: BLE001
                if _is_target_closed_error(exc):
                    self._raise_cdp_closed_block(url, exc)
                raise
        return self._cdp_work_page

    async def fetch_page(
        self,
        url: str,
        *,
        wait_selector: str | None = None,
        wait_ms: int = 1200,
    ) -> BrowserFetchResult:
        if self._context is None:
            raise RuntimeError("GenericBrowserSourceRunner must be entered via async with")

        # When attached to the operator's verified browser over CDP, prefer reading an
        # already-verified open tab on the exact target URL so we don't trigger a fresh
        # WAF re-challenge or disturb the user's open window.
        if self._attached_over_cdp:
            try:
                pages = list(getattr(self._context, "pages", ()) or ())
            except Exception as exc:  # noqa: BLE001
                if _is_target_closed_error(exc):
                    self._raise_cdp_closed_block(url, exc)
                pages = []

            for existing_page in pages:
                # A JS-only board can leave the work tab on page 4 at the page 1 URL.
                if existing_page is self._cdp_work_page or page_is_closed(existing_page):
                    continue
                if not self._urls_match_for_reuse(url, getattr(existing_page, "url", "")):
                    continue
                try:
                    result = await self._read_and_validate_page(
                        existing_page,
                        url=url,
                        status_code=200,
                        wait_selector=wait_selector,
                        wait_ms=0,
                        selector_timeout_ms=4000,
                    )
                    if result.html.strip():
                        return result
                except SourceBlockedError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    if _is_target_closed_error(exc):
                        is_connected_fn = getattr(self._cdp_browser, "is_connected", None)
                        browser_disconnected = callable(is_connected_fn) and not is_connected_fn()
                        if browser_disconnected or not list(getattr(self._context, "pages", ()) or ()):
                            self._raise_cdp_closed_block(url, exc)

            page = await self._get_or_create_cdp_work_page(url)
            self._pagination_base_url = None
            return await self._fetch_with_page(
                page,
                url=url,
                wait_selector=wait_selector,
                wait_ms=wait_ms,
            )

        try:
            page = await self._context.new_page()
        except Exception as exc:  # noqa: BLE001
            if self.reuse_open_browser and _is_target_closed_error(exc):
                self._raise_cdp_closed_block(url, exc)
            raise
        try:
            return await self._fetch_with_page(
                page,
                url=url,
                wait_selector=wait_selector,
                wait_ms=wait_ms,
            )
        finally:
            try:
                await page.close()
            except Exception:  # noqa: BLE001
                pass

    def can_continue_pagination(self, base_url: str, target_page: int) -> bool:
        """A previous fallback proved that this query requires in-page navigation."""
        return (
            self._pagination_base_url == base_url
            and self._pagination_position + 1 == target_page
            and self._pagination_page is not None
            and not page_is_closed(self._pagination_page)
        )

    async def _click_and_wait_for_listing(
        self,
        page: Any,
        control: Any,
        *,
        base_url: str,
        wait_selector: str | None,
        wait_ms: int,
    ) -> BrowserFetchResult:
        previous = await page.evaluate(_LISTING_KEYS, wait_selector) if wait_selector else []
        await self._pace_navigation()
        await control.click(timeout=5000)
        if previous:
            from playwright.async_api import TimeoutError as PlaywrightTimeoutError

            try:
                advanced = await page.wait_for_function(
                    _LISTING_ADVANCED, arg=[wait_selector, previous],
                    polling=100, timeout=min(self.navigation_timeout_ms, 6000),
                )
                await advanced.dispose()
            except PlaywrightTimeoutError as exc:
                # Surface an actual access challenge before reporting a stalled click.
                await self._read_and_validate_page(
                    page, url=base_url, status_code=200, wait_selector=None, wait_ms=0,
                )
                raise _PaginationStallTimeoutError(
                    f"{self.source_site} pagination did not display new job cards"
                ) from exc
        elif wait_ms > 0:
            with timed("ready"):
                await asyncio.sleep(wait_ms / 1000.0)
        return await self._read_and_validate_page(
            page, url=base_url, status_code=200, wait_selector=wait_selector,
            wait_ms=0, selector_timeout_ms=6000,
        )

    async def click_pagination_item(
        self,
        *,
        base_url: str,
        item_selectors: tuple[str, ...],
        target_page: int,
        wait_selector: str | None = None,
        wait_ms: int = 1200,
    ) -> BrowserFetchResult | None:
        """Click a JS/client-side pagination control in-place and return updated HTML."""
        if self._context is None:
            raise RuntimeError("GenericBrowserSourceRunner must be entered via async with")

        # JavaScript "Next" controls advance the current DOM. Keep one page
        # per worker and reset it when the full query (including filters) changes.
        try:
            if self._attached_over_cdp:
                page = await self._get_or_create_cdp_work_page(base_url)
            elif self._pagination_page is None or page_is_closed(self._pagination_page):
                page = await self._context.new_page()
            else:
                page = self._pagination_page
            if (
                page is not self._pagination_page
                or self._pagination_base_url != base_url
                or target_page <= self._pagination_position
            ):
                self._pagination_page = page
                self._pagination_base_url = None
                status_code = await self._navigate(page, base_url)
                await self._read_and_validate_page(
                    page, url=base_url, status_code=status_code,
                    wait_selector=wait_selector, wait_ms=0,
                )
                self._pagination_base_url = base_url
                self._pagination_position = 1

            # A fresh profile may resume at page 4 on a Next-only board.
            # Prefer a direct numbered control. Validate every intermediate
            # page so an access challenge stops navigation immediately.
            result = None
            while self._pagination_position < target_page:
                if self.cancellation_token is not None:
                    await run_worker_io(self.cancellation_token.raise_if_cancelled)
                following = self._pagination_position + 1
                control = None
                exact_text_re = re.compile(rf"^\s*{int(target_page)}\s*$")
                for selector in item_selectors:
                    locator = page.locator(selector)
                    numbered = locator.filter(has_text=exact_text_re)
                    if await numbered.count() > 0:
                        control, following = numbered.first, target_page
                        break
                    if control is None and "next" in selector.lower() and await locator.count() > 0:
                        control = locator.first
                    if control is None and following < target_page:
                        adjacent = locator.filter(has_text=re.compile(rf"^\s*{following}\s*$"))
                        if await adjacent.count() > 0:
                            control = adjacent.first
                if control is None:
                    return None

                # A cancelled or failed click leaves the document at an unknown
                # position. Only resume in place after verifying the new cards.
                self._pagination_base_url = None
                result = await self._click_and_wait_for_listing(
                    page, control, base_url=base_url, wait_selector=wait_selector,
                    wait_ms=wait_ms,
                )
                self._pagination_base_url = base_url
                self._pagination_position = following
            return result
        except SourceBlockedError:
            raise
        except Exception as exc:  # noqa: BLE001
            if (self.reuse_open_browser or self._attached_over_cdp) and _is_target_closed_error(exc):
                self._raise_cdp_closed_block(base_url, exc)
            transport_exc = self._normalize_browser_transport_error(base_url, exc)
            if transport_exc is not None:
                raise transport_exc from exc
            raise

    async def close(self) -> None:
        await await_owned(asyncio.create_task(self._close_owned_resources()))

    async def _close_owned_resources(self) -> None:
        # Register in reverse teardown order. Even a cancelled close must release
        # Playwright, temporary profiles and the global slot.
        async with AsyncExitStack() as cleanup:
            if self._slot_cm is not None:
                cleanup.push_async_callback(self._close_resource, self._slot_cm.__aexit__, None, None, None)
            if self._temp_dir is not None:
                cleanup.push_async_callback(self._close_resource, asyncio.to_thread, self._temp_dir.cleanup)
            if self._pw_ctx is not None:
                cleanup.push_async_callback(self._close_resource, self._pw_ctx.__aexit__, None, None, None)
            if not self._attached_over_cdp:
                if self._context is not None:
                    cleanup.push_async_callback(self._close_resource, self._context.close)
            elif self._cdp_work_page_owned and self._cdp_work_page is not None:
                cleanup.push_async_callback(
                    self._close_resource, self._close_work_tab, self._context, self._cdp_work_page
                )
            self._pagination_page = None
            self._pagination_base_url = None
            self._pagination_position = 1
            self._cdp_work_page = None
            self._cdp_work_page_owned = False
            self._context = None
            self._cdp_browser = None
            self._attached_over_cdp = False
            self._pw_ctx = None
            self._playwright = None
            self._temp_dir = None
            self._slot_cm = None
            self._lease_id = None

    @staticmethod
    async def _close_work_tab(context: Any, page: Any) -> None:
        if has_other_open_tab(context, page):
            await page.close()

    async def _close_resource(self, callback: Any, *args: Any) -> None:
        try:
            await callback(*args)
        except Exception:
            logger.warning("Failed to clean up %s browser resource", self.source_site, exc_info=True)
