from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import logging
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any, Awaitable, Callable, cast

if TYPE_CHECKING:
    from playwright.sync_api import (
        Browser as SyncBrowser,
        BrowserContext as SyncBrowserContext,
        Page as SyncPage,
        Playwright as SyncPlaywright,
    )

from app.utils.run_metrics import measured_worker, timed
from app.config import settings
from app.crawl_modes import resolve_crawl_mode
from app.utils.async_work import await_owned
from app.manual_actions.browser_tabs import has_other_open_tab, sync_source_tab
from app.manual_actions.live_browser_registry import get_live_browser_registry, is_live_browser_session
from app.scraper.isolated_worker_pool import run_worker_io
from app.scraper.access_block import classify_public_access_evidence
from app.scraper.browser_wait import challenge_headers, wait_for_attachment, wait_for_page
from app.scraper.browser_launch import launch_persistent_context_with_fallback
from app.scraper.browser_lightweight import (
    install_sync_lightweight_routes,
    should_enable_lightweight_page_mode,
)
from app.scraper.log_events import build_scrape_log_event
from app.scraper.browser_profile_recovery import (
    PROFILE_SCOPE_FIXED,
    PROFILE_SCOPE_FRESH,
    cleanup_orphan_profiles,
    cleanup_profile,
    delete_owned_profile,
    fresh_profile_path,
    is_profile_lock_error,
)
from app.scraper.manual_action import (
    ManualActionRequiredError,
    RESUME_STRATEGY_FRESH_PROFILE,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    build_session_recovery_manual_action,
    derive_source_browser_profile_path,
    resolve_manual_action_cdp_connect_host,
)
from app.scraper.proxy_rotation import (
    ProxyLease,
    ProxyLeaseUnavailableError,
    SourceProxyRuntime,
    build_source_proxy_runtime,
    get_active_source_proxy_runtime,
)
from app.sources.connectors.browser_runner import is_target_closed_error
from app.sources.seek.config import SeekSiteConfig, get_seek_site_config
from app.sources.seek.parsers import parse_seek_detail_page
from app.sources.vacancy_url import same_vacancy
from app.services.crawl_cancellation_token import (
    CrawlCancellationRequested,
    NoopCrawlCancellationToken,
)


PageContentFetcher = Callable[[str], Awaitable[str]]
SyncPageContentFetcher = Callable[[str], str]

logger = logging.getLogger(__name__)

_HEADED_DISPLAY_UNAVAILABLE_MARKERS = (
    "without having a XServer running",
    "Missing X server or $DISPLAY",
    "use 'xvfb-run",
)


class SeekDetailTerminalUnavailableError(RuntimeError):
    """Raised when a SEEK/JobsDB detail page returns 404/410 or expired/removed job notice."""

    def __init__(
        self,
        *,
        source_site: str,
        source_job_id: str,
        status_code: int | None = None,
        reason: str = "job_unavailable",
        message: str | None = None,
    ) -> None:
        self.source_site = source_site
        self.source_job_id = str(source_job_id)
        self.status_code = status_code
        self.reason = reason
        super().__init__(
            message
            or f"{source_site} detail page {source_job_id} is permanently unavailable ({reason})"
        )


class JobsDBBrowserDetailScraper:
    def __init__(
        self,
        *,
        source_site: str | SeekSiteConfig | None = None,
        request_payload: dict | None = None,
        page_content_fetcher: PageContentFetcher | None = None,
        sync_page_content_fetcher: SyncPageContentFetcher | None = None,
        browser_channel: str | None = None,
        user_data_dir: str | None = None,
        executable_path: str | None = None,
        navigation_timeout_ms: int | None = None,
        cancellation_token=None,
        proxy_runtime: SourceProxyRuntime | None = None,
        lightweight_page_mode: bool | None = None,
    ):
        self.request_payload = dict(request_payload or {})
        raw_source = (
            source_site
            if source_site is not None
            else (self.request_payload.get("source_site") or "jobsdb")
        )
        self.site_config: SeekSiteConfig = get_seek_site_config(raw_source)
        self.source_site: str = self.site_config.source_site
        self.base_url: str = (
            settings.jobsdb_base_url.rstrip("/")
            if self.source_site == "jobsdb"
            else self.site_config.base_url.rstrip("/")
        )
        self.resume_strategy = self.request_payload.get("resume_strategy") or RESUME_STRATEGY_FRESH_PROFILE
        try:
            self.crawl_mode = resolve_crawl_mode(
                self.source_site,
                self.request_payload.get("crawl_mode"),
            )
        except ValueError:
            self.crawl_mode = resolve_crawl_mode(self.source_site)
        self.page_content_fetcher = page_content_fetcher
        self.sync_page_content_fetcher = sync_page_content_fetcher
        self.browser_channel = browser_channel or settings.jobsdb_headed_browser_channel
        self.user_data_dir = user_data_dir or derive_source_browser_profile_path(
            self.source_site,
            settings.jobsdb_headed_browser_user_data_dir,
        )
        self.executable_path = executable_path or settings.jobsdb_headed_browser_executable_path
        self.navigation_timeout_ms = (
            navigation_timeout_ms
            if navigation_timeout_ms is not None
            else settings.jobsdb_headed_navigation_timeout_ms
        )
        self.cancellation_token = cancellation_token or NoopCrawlCancellationToken()
        self.lightweight_page_mode = (
            bool(lightweight_page_mode)
            if lightweight_page_mode is not None
            else bool(self.request_payload.get("lightweight_page_mode", False))
        )
        self._executor: ThreadPoolExecutor | None = None
        self._runtime_started = False
        self._sync_playwright: SyncPlaywright | None = None
        self._sync_browser: SyncBrowser | None = None
        self._sync_context: SyncBrowserContext | None = None
        self._sync_page: SyncPage | None = None
        self._owns_cdp_tab = False
        self._last_page_title: str | None = None
        self._last_page_url: str | None = None
        self._last_response_status: int | None = None
        self._last_response_headers: dict[str, str] | None = None
        self._resolved_user_data_dir: Path | None = None
        self._profile_scope = PROFILE_SCOPE_FIXED
        self._stale_profile_retry_attempted = False
        self._proxy_runtime: SourceProxyRuntime = (
            proxy_runtime
            or get_active_source_proxy_runtime(self.source_site)
            or build_source_proxy_runtime(self.source_site, settings_obj=settings)
        )
        self._proxy_lease: ProxyLease | None = None

    async def __aenter__(self):
        if self.page_content_fetcher is None and self.sync_page_content_fetcher is None:
            self._executor = ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix=f"{self.source_site}-headed",
            )
            loop = asyncio.get_running_loop()
            try:
                await await_owned(loop.run_in_executor(self._executor, measured_worker(self._start_sync_runtime)))
            except BaseException as exc:
                # Stop on the owning executor, even if cancellation raced with launch.
                try:
                    await self.__aexit__(type(exc), exc, exc.__traceback__)
                except Exception:
                    logger.warning("Failed to clean up browser startup", exc_info=True)
                if isinstance(exc, Exception) and self.resume_strategy == RESUME_STRATEGY_FRESH_PROFILE:
                    if self.crawl_mode == "headed":
                        self._raise_if_headed_display_unavailable(exc)
                    self._raise_if_profile_in_use(exc)
                raise
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if self._executor is not None:
            loop = asyncio.get_running_loop()
            try:
                await await_owned(loop.run_in_executor(self._executor, measured_worker(self._stop_sync_runtime)))
            finally:
                self._executor.shutdown(wait=True)
                self._executor = None
                if (
                    self._profile_scope == PROFILE_SCOPE_FRESH
                    and self._resolved_user_data_dir is not None
                    and (
                        exc_type is None
                        or not issubclass(exc_type, ManualActionRequiredError)
                    )
                ):
                    try:
                        await run_worker_io(
                            delete_owned_profile,
                            self._resolved_user_data_dir,
                            profile_scope=PROFILE_SCOPE_FRESH,
                            browser_channel=self.browser_channel,
                            configured_path=self.user_data_dir,
                        )
                    except Exception as cleanup_error:
                        logger.warning(
                            "jobsdb_browser_profile_cleanup_failed crawl_job_id=%s error_type=%s",
                            self.request_payload.get("crawl_job_id"),
                            type(cleanup_error).__name__,
                        )
        return None

    async def fetch_job_detail(self, job_id: str, client=None) -> dict | None:
        url = self.site_config.job_detail_url(job_id)
        logger.debug(
            build_scrape_log_event(
                "SCRAPE_DETAIL_START",
                source=self.source_site,
                crawl_job_id=self.request_payload.get("crawl_job_id"),
                source_job_id=job_id,
                url=url,
            )
        )
        try:
            html = await self._fetch_page_content(url)
        except (ManualActionRequiredError, CrawlCancellationRequested):
            raise
        except Exception as exc:
            if self._proxy_runtime.enabled and not is_target_closed_error(exc):
                await self._proxy_runtime.report_network_failure(
                    stage="detail_page",
                    lease=self._proxy_lease,
                )
            raise
        is_non_error_status = (
            self._last_response_status is None
            or 200 <= self._last_response_status < 300
        )
        header_or_url_evidence = (
            classify_public_access_evidence(
                status_code=self._last_response_status,
                final_url=self._last_page_url or url,
                title=self._last_page_title,
                text="",
                headers=self._last_response_headers,
            )
            if is_non_error_status
            else None
        )
        detail: dict[str, Any] | None = None
        changed = not same_vacancy(url, self._last_page_url or url)
        if header_or_url_evidence is None and is_non_error_status and not changed:
            detail = parse_seek_detail_page(
                html, job_id=job_id, site_config=self.site_config
            )

        if detail is not None:
            if self._proxy_runtime.enabled:
                await self._proxy_runtime.report_success(
                    stage="detail_page",
                    lease=self._proxy_lease,
                )
            logger.debug(
                build_scrape_log_event(
                    "SCRAPE_DETAIL_OK",
                    source=self.source_site,
                    crawl_job_id=self.request_payload.get("crawl_job_id"),
                    source_job_id=job_id,
                    url=url,
                )
            )
            return detail

        # Strip Cloudflare's passive precursor script URL included on normal HTTP 200 SEEK pages
        # so it does not trigger a false-positive waf_challenge classification.
        sanitized_html = (html or "").replace(
            "/cdn-cgi/challenge-platform/scripts/precursor/",
            "/cdn-cgi/passive-telemetry/",
        )
        access_evidence = header_or_url_evidence or classify_public_access_evidence(
            status_code=self._last_response_status,
            final_url=self._last_page_url or url,
            title=self._last_page_title,
            text=sanitized_html if len(sanitized_html) <= 65536 else sanitized_html[:4096],
            headers=self._last_response_headers,
        )
        if access_evidence is not None or self._looks_like_interstitial(sanitized_html):
            classification = (
                access_evidence.classification
                if access_evidence is not None
                else "waf_challenge"
            )
            evidence = (
                access_evidence.to_payload()
                if access_evidence is not None
                else {
                    "status_code": self._last_response_status,
                    "final_url": self._last_page_url or url,
                    "reason": "interstitial_marker",
                }
            )
            if self._proxy_runtime.enabled:
                if self._last_response_status in {403, 429}:
                    await self._proxy_runtime.report_http_failure(
                        stage="detail_page",
                        lease=self._proxy_lease,
                        status_code=self._last_response_status,
                    )
                else:
                    await self._proxy_runtime.report_challenge(
                        stage="detail_page",
                        lease=self._proxy_lease,
                    )
            logger.warning(
                build_scrape_log_event(
                    "SCRAPE_DETAIL_MANUAL_ACTION",
                    source=self.source_site,
                    crawl_job_id=self.request_payload.get("crawl_job_id"),
                    source_job_id=job_id,
                    url=url,
                    classification=classification,
                    status_code=self._last_response_status,
                    reason=evidence.get("reason"),
                )
            )
            manual_action = build_session_recovery_manual_action(
                source_site=self.source_site,
                stage="detail_page",
                blocked_url=self._last_page_url or url,
                referer=self.base_url,
                classification=classification,
                evidence=evidence,
                resume_context=self._browser_resume_context(),
            )
            raise manual_action
        if self._proxy_runtime.enabled:
            await self._proxy_runtime.report_success(
                stage="detail_page",
                lease=self._proxy_lease,
            )
        if self._last_response_status in {404, 410}:
            raise SeekDetailTerminalUnavailableError(
                source_site=self.source_site,
                source_job_id=job_id,
                status_code=self._last_response_status,
                reason=f"http_{self._last_response_status}",
            )
        if self._looks_like_unavailable_page(html):
            raise SeekDetailTerminalUnavailableError(
                source_site=self.source_site,
                source_job_id=job_id,
                status_code=self._last_response_status,
                reason="page_not_found_or_expired",
            )
        logger.warning(
            build_scrape_log_event(
                "SCRAPE_DETAIL_FAIL",
                source=self.source_site,
                crawl_job_id=self.request_payload.get("crawl_job_id"),
                source_job_id=job_id,
                reason="redirect_identity_mismatch" if changed else "missing_detail_payload",
            )
        )
        return None

    async def _fetch_page_content(self, url: str) -> str:
        await run_worker_io(self.cancellation_token.raise_if_cancelled)
        if self.page_content_fetcher is not None:
            self._last_response_status = None
            self._last_response_headers = None
            self._last_page_title = None
            self._last_page_url = url
            return await self.page_content_fetcher(url)
        fetcher = self.sync_page_content_fetcher or self._fetch_page_content_sync
        if self._executor is None:
            self._last_response_status = None
            self._last_response_headers = None
            self._last_page_title = None
            self._last_page_url = url
            return await run_worker_io(fetcher, url)
        loop = asyncio.get_running_loop()
        return cast(str, await await_owned(loop.run_in_executor(self._executor, measured_worker(fetcher), url)))

    @timed("browser_start")
    def _start_sync_runtime(self) -> None:
        if self._runtime_started:
            return

        from playwright.sync_api import sync_playwright

        self._sync_playwright = sync_playwright().start()
        try:
            if self.resume_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER:
                self._attach_to_live_browser()
                self._runtime_started = True
                return
            logger.info(
                "manual_action_fresh_resume_selected",
                extra={
                    "crawl_job_id": self.request_payload.get("crawl_job_id"),
                    "strategy": self.resume_strategy,
                    "source_site": self.source_site,
                    "crawl_mode": self.crawl_mode,
                },
            )

            launch_kwargs: dict[str, Any] = {
                "headless": self.crawl_mode == "headless",
            }
            if self.executable_path:
                launch_kwargs["executable_path"] = self.executable_path
            else:
                launch_kwargs["channel"] = self.browser_channel
            if self._proxy_runtime.enabled:
                try:
                    self._proxy_lease = asyncio.run(self._proxy_runtime.acquire_lease())
                except ProxyLeaseUnavailableError as exc:
                    self._raise_if_proxy_unavailable(exc)
                    raise
                proxy_config = self._proxy_runtime.build_playwright_proxy_config(
                    self._proxy_lease
                )
                if proxy_config is not None:
                    launch_kwargs["proxy"] = proxy_config

            playwright = self._sync_playwright
            assert playwright is not None
            profile_path = self._resolve_user_data_dir()
            try:
                launch_result = launch_persistent_context_with_fallback(
                    playwright.chromium,
                    user_data_dir=str(profile_path),
                    browser_channel=self.browser_channel,
                    executable_path=self.executable_path,
                    headless=self.crawl_mode == "headless",
                    extra_launch_kwargs={
                        key: value
                        for key, value in launch_kwargs.items()
                        if key != "headless"
                    },
                )
            except Exception as exc:
                if not self._retry_stale_profile_once(exc, profile_path):
                    raise
                launch_result = launch_persistent_context_with_fallback(
                    playwright.chromium,
                    user_data_dir=str(profile_path),
                    browser_channel=self.browser_channel,
                    executable_path=self.executable_path,
                    headless=self.crawl_mode == "headless",
                    extra_launch_kwargs={
                        key: value
                        for key, value in launch_kwargs.items()
                        if key != "headless"
                    },
                )
            if launch_result.attempted_fallback:
                logger.warning(
                    "jobsdb_browser_channel_fallback requested=%s resolved=%s crawl_job_id=%s",
                    launch_result.requested_channel,
                    launch_result.resolved_channel,
                    self.request_payload.get("crawl_job_id"),
                )
            context = launch_result.context
            self._sync_context = context
            context.set_default_navigation_timeout(self.navigation_timeout_ms)
            if should_enable_lightweight_page_mode(
                lightweight_page_mode=self.lightweight_page_mode,
                crawl_mode=self.crawl_mode,
                resume_strategy=self.resume_strategy,
            ):
                install_sync_lightweight_routes(context)
            self._sync_page = context.pages[0] if context.pages else context.new_page()
            self._runtime_started = True
        except BaseException:
            try:
                self._stop_sync_runtime()
            except Exception:
                logger.warning("Failed to clean up JobsDB sync runtime startup", exc_info=True)
            raise

    def _attach_to_live_browser(self) -> None:
        session = get_live_browser_registry().get(str(self._resolve_user_data_dir()))
        if not is_live_browser_session(session):
            raise self._build_reuse_open_browser_unavailable_error(
                message="No reusable browser session is available for this automation profile. Open the manual browser again or choose Fresh Profile."
            )
        cdp_host = settings.manual_action_cdp_host or settings.manual_action_helper_host
        cdp_connect_host = resolve_manual_action_cdp_connect_host(cdp_host)

        logger.info(
            build_scrape_log_event(
                "manual_action_attach_attempt",
                source=self.source_site,
                crawl_job_id=self.request_payload.get("crawl_job_id"),
                strategy=self.resume_strategy,
                crawl_mode=self.crawl_mode,
                cdp_host=cdp_host,
                cdp_connect_host=cdp_connect_host,
                debug_port=session.debug_port,
            )
        )
        playwright = self._sync_playwright
        assert playwright is not None
        try:
            self.cancellation_token.raise_if_cancelled()
            browser = playwright.chromium.connect_over_cdp(
                f"http://{cdp_connect_host}:{session.debug_port}"
            )
            self._sync_browser = browser
        except ManualActionRequiredError:
            raise
        except Exception as exc:
            logger.info(
                build_scrape_log_event(
                    "manual_action_attach_failure",
                    source=self.source_site,
                    crawl_job_id=self.request_payload.get("crawl_job_id"),
                    strategy=self.resume_strategy,
                    crawl_mode=self.crawl_mode,
                    cdp_host=cdp_host,
                    cdp_connect_host=cdp_connect_host,
                    debug_port=session.debug_port,
                    error_type=type(exc).__name__,
                )
            )
            raise self._build_reuse_open_browser_unavailable_error(
                message="The reusable browser session is unavailable. Reopen the manual browser or choose Fresh Profile."
            ) from exc
        context = browser.contexts[0] if browser.contexts else None
        self._sync_context = context
        if context is None:
            logger.info(
                build_scrape_log_event(
                    "manual_action_attach_failure",
                    source=self.source_site,
                    crawl_job_id=self.request_payload.get("crawl_job_id"),
                    strategy=self.resume_strategy,
                    crawl_mode=self.crawl_mode,
                    cdp_host=cdp_host,
                    cdp_connect_host=cdp_connect_host,
                    debug_port=session.debug_port,
                    reason="attached_browser_has_no_context",
                )
            )
            raise self._build_reuse_open_browser_unavailable_error(
                message="The reusable browser session is unavailable. Reopen the manual browser or choose Fresh Profile."
            )

        context.set_default_navigation_timeout(self.navigation_timeout_ms)
        self._sync_page, self._owns_cdp_tab = sync_source_tab(context, self.base_url)
        wait_for_attachment(self._sync_page, self.cancellation_token)
        logger.info(
            build_scrape_log_event(
                "manual_action_attach_success",
                source=self.source_site,
                crawl_job_id=self.request_payload.get("crawl_job_id"),
                strategy=self.resume_strategy,
                crawl_mode=self.crawl_mode,
                cdp_host=cdp_host,
                cdp_connect_host=cdp_connect_host,
                debug_port=session.debug_port,
            )
        )

    @timed("browser_stop")
    def _stop_sync_runtime(self) -> None:
        # Only close the temporary work tab in a borrowed browser.
        context = self._sync_context if self._sync_browser is None else None
        borrowed = self._sync_context if self._owns_cdp_tab else None
        page = self._sync_page
        playwright = self._sync_playwright
        self._sync_page = None
        self._owns_cdp_tab = False
        self._sync_context = None
        self._sync_browser = None
        self._sync_playwright = None
        self._runtime_started = False
        self._last_page_title = None
        self._last_page_url = None
        self._last_response_status = None
        self._last_response_headers = None
        self._proxy_lease = None

        try:
            if context is not None:
                context.close()
            elif borrowed is not None and page is not None and has_other_open_tab(borrowed, page):
                page.close()
        finally:
            if playwright is not None:
                playwright.stop()

    def _build_reuse_open_browser_unavailable_error(self, *, message: str) -> ManualActionRequiredError:
        return ManualActionRequiredError(
            source_site=self.source_site,
            stage="reuse_open_browser_unavailable",
            blocked_url=self.base_url,
            message=message,
            instructions=[
                "Reopen the visible browser for this automation profile and try Reuse Open Browser again.",
                "If no visible browser is available, resume with Fresh Profile instead.",
            ],
        )

    def _fetch_page_content_sync(self, url: str) -> str:
        if not self._runtime_started:
            self._start_sync_runtime()
        self.cancellation_token.raise_if_cancelled()
        page = self._sync_page
        assert page is not None
        with timed("navigate"):
            response = page.goto(url, wait_until="domcontentloaded")
        response_status = getattr(response, "status", None)
        self._last_response_status = (
            response_status
            if isinstance(response_status, int) and not isinstance(response_status, bool)
            else None
        )
        self._last_response_headers = challenge_headers(response)
        if self._last_response_headers:
            self._last_page_title = None
            self._last_page_url = str(getattr(page, "url", url) or url)
            return ""
        if self._last_response_status not in {401, 403, 404, 410, 429}:
            with timed("ready"):
                self._wait_until_detail_ready_or_timeout(timeout_ms=3000, poll_interval_ms=100)
        self._last_page_title = page.title()
        self._last_page_url = str(getattr(page, "url", url) or url)
        return page.content()

    def _is_detail_page_ready_sync(self) -> bool:
        evaluate_fn = getattr(self._sync_page, "evaluate", None)
        if callable(evaluate_fn):
            try:
                ready = evaluate_fn(
                    """() => {
                        const job = window.SEEK_REDUX_DATA?.jobdetails?.result?.job;
                        if (typeof job?.content === 'string' && job.content.trim()) return true;
                        // The page may already have discarded its bootstrap global.
                        // The Python parser can still read an inline JSON assignment.
                        for (const script of document.scripts) {
                            const data = (script.textContent || '').trimStart();
                            if (data.startsWith('window.SEEK_REDUX_DATA') &&
                                data.includes('"jobdetails"') && data.includes('"content"')) return true;
                        }
                        const title = (document.title || '').toLowerCase();
                        if (
                            title.includes('just a moment') ||
                            title.includes('attention required') ||
                            title.includes('404')
                        ) return true;
                        const body = (document.body ? document.body.innerText : '').toLowerCase();
                        if (
                            body.includes('this job is no longer available') ||
                            body.includes('this job ad has expired') ||
                            body.includes('job is no longer advertised') ||
                            body.includes('sorry, you have been blocked') ||
                            body.includes('verify you are human') ||
                            body.includes('confirm you are human') ||
                            body.includes('complete the security check') ||
                            body.includes('we couldn\\'t find that page')
                        ) return true;
                        return false;
                    }"""
                )
                return bool(ready)
            except Exception:
                return False
        content_fn = getattr(self._sync_page, "content", None)
        if callable(content_fn):
            try:
                html = str(content_fn() or "")
                if "window.SEEK_REDUX_DATA" in html and '"jobdetails"' in html and '"content"' in html:
                    return True
                if self._looks_like_interstitial(html) or self._looks_like_unavailable_page(html):
                    return True
            except Exception:
                return False
        return False

    def _wait_until_detail_ready_or_timeout(
        self,
        *,
        timeout_ms: int = 3000,
        poll_interval_ms: int = 100,
    ) -> None:
        wait_for_page(
            self._sync_page, self.cancellation_token, timeout_ms,
            ready=self._is_detail_page_ready_sync, poll_interval_ms=poll_interval_ms,
        )

    def _wait_for_timeout_with_cancellation(self, timeout_ms: int) -> None:
        wait_for_page(self._sync_page, self.cancellation_token, timeout_ms)

    def _looks_like_interstitial(self, html: str) -> bool:
        lowered_html = (html or "").lower()
        lowered_title = str(self._last_page_title or "").lower()
        lowered_url = str(self._last_page_url or "").lower()
        challenge_markers = (
            "just a moment",
            "cf-challenge",
            "challenges.cloudflare.com",
            "/cdn-cgi/challenge-platform",
            "challenge-platform",
            "__cf_chl_",
        )
        return any(
            marker in lowered_html or marker in lowered_title or marker in lowered_url
            for marker in challenge_markers
        )

    def _looks_like_unavailable_page(self, html: str) -> bool:
        lowered_html = (html or "").lower()
        lowered_title = str(self._last_page_title or "").lower()
        unavailable_markers = (
            "404 page not found",
            "we couldn't find that page",
            "we couldn’t find that page",
            "this job is no longer available",
            "this job ad has expired",
            "job is no longer advertised",
        )
        return any(
            marker in lowered_title or marker in lowered_html
            for marker in unavailable_markers
        )

    def _raise_if_headed_display_unavailable(self, exc: Exception) -> None:
        message = str(exc or "")
        if not any(marker in message for marker in _HEADED_DISPLAY_UNAVAILABLE_MARKERS):
            return

        logger.warning(
            "jobsdb_headed_display_unavailable source=%s crawl_job_id=%s user_data_dir=%s error=%s",
            self.source_site,
            self.request_payload.get("crawl_job_id"),
            self._resolve_user_data_dir(),
            message.splitlines()[0] if message else type(exc).__name__,
        )
        raise ManualActionRequiredError(
            source_site=self.source_site,
            stage="headed_display_unavailable",
            blocked_url=self.base_url,
            message=(
                f"{self.source_site} headed browser could not start because this runtime has no X server/$DISPLAY. "
                "Start the host-side headed worker or run the crawl from a desktop session, then resume."
            ),
            action_type="environment_setup",
            instructions=[
                "Start the host-side headed worker or run the backend in a desktop session with display support.",
                "Retry the crawl after headed browser launch is available in this runtime.",
            ],
        ) from exc

    def _raise_if_proxy_unavailable(self, exc: Exception) -> None:
        raise ManualActionRequiredError(
            source_site=self.source_site,
            stage="proxy_unavailable",
            blocked_url=self.base_url,
            message=(
                f"No usable {self.source_site} proxy lease is available. "
                "Check the proxy configuration or try again later."
            ),
            instructions=[
                f"Verify the {self.source_site} proxy settings and provider availability.",
                "Wait for quarantined leases to recover or adjust proxy settings, then click Resume.",
            ],
            resume_context=self._browser_resume_context(),
        ) from exc

    def _raise_if_profile_in_use(self, exc: Exception) -> None:
        if not self._is_profile_lock_error(exc):
            return

        raise ManualActionRequiredError(
            source_site=self.source_site,
            stage="browser_profile_in_use",
            blocked_url=self.base_url,
            message=(
                "The headless worker browser profile could not start. Reset the "
                "worker profile if it is stale, then resume this crawl."
                if self.crawl_mode == "headless"
                else "Close all Edge windows using the automation profile, then click Resume."
            ),
            action_type=(
                "profile_recovery"
                if self.crawl_mode == "headless"
                else "close_browser_window"
            ),
            instructions=(
                [
                    "Use Reset Browser Profile when the worker confirms no active browser session remains.",
                    "Return to the task and resume with Fresh Profile or the explicit verification browser.",
                ]
                if self.crawl_mode == "headless"
                else [
                    "Close all Edge windows that use the listed automation profile.",
                    "Return to the app and click Resume.",
                ]
            ),
            resume_context=self._browser_resume_context(),
        ) from exc

    @staticmethod
    def _is_profile_lock_error(exc: Exception) -> bool:
        return is_profile_lock_error(exc)

    def _retry_stale_profile_once(self, exc: Exception, profile_path: Path) -> bool:
        if (
            not self.request_payload.get("is_resume")
            or self._profile_scope != PROFILE_SCOPE_FRESH
            or self._stale_profile_retry_attempted
            or not self._is_profile_lock_error(exc)
        ):
            return False
        self._stale_profile_retry_attempted = True
        try:
            reset_result = cleanup_profile(
                profile_path,
                profile_scope=PROFILE_SCOPE_FRESH,
                browser_channel=self.browser_channel,
                configured_path=self.user_data_dir,
            )
        except Exception as cleanup_error:
            logger.info(
                "jobsdb_browser_profile_retry_unavailable crawl_job_id=%s error_type=%s",
                self.request_payload.get("crawl_job_id"),
                type(cleanup_error).__name__,
            )
            return False
        if not reset_result.available:
            logger.info(
                "jobsdb_browser_profile_retry_blocked crawl_job_id=%s reason=%s liveness=%s",
                self.request_payload.get("crawl_job_id"),
                reset_result.reason,
                reset_result.liveness.state,
            )
            return False
        logger.info(
            "jobsdb_browser_profile_retry_after_safe_reset crawl_job_id=%s",
            self.request_payload.get("crawl_job_id"),
        )
        return True

    def _resolve_user_data_dir(self) -> Path:
        if self._resolved_user_data_dir is not None:
            return self._resolved_user_data_dir

        if (
            self.resume_strategy == RESUME_STRATEGY_FRESH_PROFILE
            and self.request_payload.get("crawl_job_id")
        ):
            try:
                cleanup_orphan_profiles(
                    configured_path=self.user_data_dir,
                    browser_channel=self.browser_channel,
                )
            except Exception as cleanup_error:
                logger.info(
                    "jobsdb_browser_profile_orphan_cleanup_skipped crawl_job_id=%s error_type=%s",
                    self.request_payload.get("crawl_job_id"),
                    type(cleanup_error).__name__,
                )
            self._resolved_user_data_dir = fresh_profile_path(
                str(self.request_payload["crawl_job_id"]),
                configured_path=self.user_data_dir,
                browser_channel=self.browser_channel,
            )
            self._profile_scope = PROFILE_SCOPE_FRESH
            self._resolved_user_data_dir.mkdir(parents=True, exist_ok=True)
            return self._resolved_user_data_dir

        if self.user_data_dir:
            self._resolved_user_data_dir = Path(self.user_data_dir)
            return self._resolved_user_data_dir

        local_appdata = os.environ.get("LOCALAPPDATA")
        if local_appdata:
            self._resolved_user_data_dir = (
                Path(local_appdata) / "job_scraper" / "playwright" / self.browser_channel
            )
            return self._resolved_user_data_dir

        self._resolved_user_data_dir = Path(".playwright") / self.browser_channel
        return self._resolved_user_data_dir

    def _browser_resume_context(self) -> dict[str, Any]:
        profile_path = self._resolve_user_data_dir()
        return {
            "crawl_mode": self.crawl_mode,
            "browser_channel": self.browser_channel,
            "browser_profile_path": str(profile_path),
            "profile_scope": self._profile_scope,
        }
