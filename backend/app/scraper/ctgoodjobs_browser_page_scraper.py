from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from playwright.sync_api import (
        Browser as SyncBrowser,
        BrowserContext as SyncBrowserContext,
        Page as SyncPage,
        Playwright as SyncPlaywright,
    )

from app.utils.run_metrics import measured_worker, timed
from app.config import settings
from app.sources.ctgoodjobs.parsers import CTCategoryDocument, CTDetailDocument
from app.sources.vacancy_url import VacancyRedirectError, same_vacancy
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
from app.scraper.browser_profile_recovery import (
    PROFILE_SCOPE_FIXED,
    PROFILE_SCOPE_FRESH,
    PROFILE_SCOPE_OPERATION,
    cleanup_orphan_profiles,
    cleanup_profile,
    delete_owned_profile,
    fresh_profile_path,
    is_profile_lock_error,
    operation_profile_path,
)
from app.scraper.ctgoodjobs.category_registry import CTGOODJOBS_BASE_URL
from app.scraper.ctgoodjobs.html_fetcher import CTGoodJobsFetchError, looks_like_interstitial_html
from app.scraper.ctgoodjobs.page_state import (
    CTGoodJobsTerminalUnavailableError,
    classify_ctgoodjobs_detail_page,
    is_valid_ctgoodjobs_page,
)
from app.sources.connectors.browser_runner import is_target_closed_error
from app.scraper.manual_action import (
    RESUMABLE_SESSION_CLASSIFICATIONS,
    RESUME_STRATEGY_FRESH_PROFILE,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    ManualActionRequiredError,
    build_session_recovery_manual_action,
    derive_source_browser_profile_path,
    resolve_manual_action_cdp_connect_host,
)
from app.scraper.proxy_rotation import (
    ProxyLease,
    ProxyLeaseUnavailableError,
    build_source_proxy_runtime,
)
from app.services.crawl_cancellation_token import (
    CrawlCancellationRequested,
    NoopCrawlCancellationToken,
)
from app.utils.anti_detection import ExponentialBackoff

PageContentFetcher = Callable[[str], Awaitable[str]]
SyncPageContentFetcher = Callable[[str], str]

logger = logging.getLogger(__name__)

HEADED_DISPLAY_UNAVAILABLE_MARKERS = (
    "without having a XServer running",
    "Missing X server or $DISPLAY",
    "use 'xvfb-run",
)


def _load_sync_playwright():
    from playwright.sync_api import sync_playwright

    return sync_playwright


class CTGoodJobsBrowserPageScraper:
    def __init__(
        self,
        *,
        request_payload: dict | None = None,
        page_content_fetcher: PageContentFetcher | None = None,
        sync_page_content_fetcher: SyncPageContentFetcher | None = None,
        browser_channel: str | None = None,
        user_data_dir: str | None = None,
        executable_path: str | None = None,
        navigation_timeout_ms: int | None = None,
        max_attempts: int = 3,
        cancellation_token=None,
        detail_pacing_controller=None,
        listing_pacing_controller=None,
        lightweight_page_mode: bool | None = None,
    ):
        self.request_payload = dict(request_payload or {})
        self.resume_strategy = self.request_payload.get("resume_strategy") or RESUME_STRATEGY_FRESH_PROFILE
        self.crawl_mode = resolve_crawl_mode(
            "ctgoodjobs",
            self.request_payload.get("crawl_mode"),
        )
        self.page_content_fetcher = page_content_fetcher
        self.sync_page_content_fetcher = sync_page_content_fetcher
        self.browser_channel = browser_channel or settings.jobsdb_headed_browser_channel
        self.user_data_dir = user_data_dir or derive_source_browser_profile_path(
            "ctgoodjobs",
            settings.jobsdb_headed_browser_user_data_dir,
        )
        self.executable_path = executable_path or settings.jobsdb_headed_browser_executable_path
        self.navigation_timeout_ms = (
            navigation_timeout_ms
            if navigation_timeout_ms is not None
            else settings.jobsdb_headed_navigation_timeout_ms
        )
        self.max_attempts = max(1, int(max_attempts))
        self.cancellation_token = cancellation_token or NoopCrawlCancellationToken()
        self.detail_pacing_controller = detail_pacing_controller
        self.listing_pacing_controller = listing_pacing_controller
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
        self._last_response_headers: dict[str, str] = {}
        self._category_document: CTCategoryDocument | None = None
        self._detail_document: CTDetailDocument | None = None
        self._proxy_runtime = build_source_proxy_runtime("ctgoodjobs", settings_obj=settings)
        self._proxy_lease: ProxyLease | None = None
        self._resolved_user_data_dir: Path | None = None
        self._profile_scope = PROFILE_SCOPE_FIXED
        self._stale_profile_retry_attempted = False
        self._manual_action_raised = False

    async def __aenter__(self):
        if self.page_content_fetcher is None and self.sync_page_content_fetcher is None:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ctgoodjobs-browser")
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
        self._category_document = None
        self._detail_document = None
        if self._executor is not None:
            loop = asyncio.get_running_loop()
            try:
                await await_owned(loop.run_in_executor(self._executor, measured_worker(self._stop_sync_runtime)))
            finally:
                self._executor.shutdown(wait=True)
                self._executor = None
                exited_for_manual_action = self._manual_action_raised or (
                    exc_type is not None
                    and issubclass(exc_type, ManualActionRequiredError)
                )
                if (
                    self._profile_scope in {PROFILE_SCOPE_FRESH, PROFILE_SCOPE_OPERATION}
                    and self._resolved_user_data_dir is not None
                    and not (
                        self._profile_scope == PROFILE_SCOPE_FRESH
                        and exited_for_manual_action
                    )
                    and (
                        not exited_for_manual_action
                        or self.request_payload.get("cleanup_profile_on_manual_action") is True
                    )
                ):
                    try:
                        await run_worker_io(
                            delete_owned_profile,
                            self._resolved_user_data_dir,
                            profile_scope=self._profile_scope,
                            browser_channel=self.browser_channel,
                            configured_path=self.user_data_dir,
                        )
                    except Exception as cleanup_error:  # noqa: BLE001
                        logger.warning(
                            "ctgoodjobs_browser_profile_cleanup_failed crawl_job_id=%s error_type=%s",
                            self.request_payload.get("crawl_job_id"),
                            type(cleanup_error).__name__,
                        )

    @property
    def last_page_url(self) -> str | None:
        return self._last_page_url

    def take_category_document(self, html: str) -> str | CTCategoryDocument:
        document, self._category_document = self._category_document, None
        return document if document is not None and document.html is html else html

    def take_detail_document(self, html: str) -> str | CTDetailDocument:
        """Reuse only this worker's exact response and release it immediately."""
        document, self._detail_document = self._detail_document, None
        return document if document is not None and document.html is html else html

    async def fetch_page_html(
        self,
        url: str,
        *,
        stage: str,
        referer: str | None = None,
    ) -> str:
        backoff = ExponentialBackoff(base_delay=1.0, max_delay=8.0, max_retries=self.max_attempts, jitter=0.25)

        self._category_document = None
        self._detail_document = None
        for attempt in range(self.max_attempts):
            try:
                if stage == "category_page" and self.listing_pacing_controller is not None:
                    await self.listing_pacing_controller.before_attempt()
                elif stage == "detail_page" and self.detail_pacing_controller is not None:
                    await self.detail_pacing_controller.before_attempt()
                html = await self._fetch_page_content(url)
                final_url = self._last_page_url or url
                changed = stage == "detail_page" and not same_vacancy(url, final_url)
                status_allows_content_fallback = (
                    self._last_response_status is None
                    or 200 <= self._last_response_status < 300
                )
                unavailable_evidence = None
                document = None
                category = None
                if stage == "detail_page":
                    unavailable_evidence = classify_ctgoodjobs_detail_page(
                        status_code=self._last_response_status,
                        final_url=final_url, title=self._last_page_title, html=html,
                    )
                    if status_allows_content_fallback and not unavailable_evidence and html and not changed:
                        with timed("parse"):
                            document = CTDetailDocument.read(html)
                    valid_page = document is not None and document.has_job(final_url)
                elif stage == "category_page" and status_allows_content_fallback and html:
                    with timed("parse"):
                        category = CTCategoryDocument.read(html)
                    valid_page = category.valid
                else:
                    valid_page = status_allows_content_fallback and is_valid_ctgoodjobs_page(
                        stage=stage, html=html, url=final_url,
                    )
                access_evidence = classify_public_access_evidence(
                    status_code=self._last_response_status,
                    final_url=final_url,
                    title=self._last_page_title,
                    headers=self._last_response_headers,
                    text=(
                        None
                        if valid_page
                        else (html if len(html) <= 65536 else html[:4096])
                    ),
                )
                classification = (
                    access_evidence.classification if access_evidence is not None else None
                )
                if access_evidence is not None and classification == "ip_blocked":
                    if self._proxy_runtime.enabled:
                        if access_evidence.status_code in {403, 429}:
                            await self._proxy_runtime.report_http_failure(
                                stage=stage,
                                lease=self._proxy_lease,
                                status_code=access_evidence.status_code,
                            )
                        else:
                            await self._proxy_runtime.report_challenge(
                                stage=stage,
                                lease=self._proxy_lease,
                            )
                    logger.warning(
                        "SCRAPE_FETCH_MANUAL_ACTION source=ctgoodjobs "
                        "crawl_job_id=%s stage=%s classification=ip_blocked "
                        "status_code=%s reason=%s",
                        self.request_payload.get("crawl_job_id"),
                        stage,
                        access_evidence.status_code,
                        access_evidence.reason,
                    )
                    raise build_session_recovery_manual_action(
                        source_site="ctgoodjobs",
                        stage=stage,
                        blocked_url=access_evidence.final_url or url,
                        referer=referer,
                        classification="ip_blocked",
                        evidence=access_evidence.to_payload(),
                        resume_context=self._browser_resume_context(),
                    )
                if access_evidence is not None and classification == "source_blocked":
                    if self._proxy_runtime.enabled:
                        if access_evidence.status_code in {403, 429}:
                            await self._proxy_runtime.report_http_failure(
                                stage=stage,
                                lease=self._proxy_lease,
                                status_code=access_evidence.status_code,
                            )
                        else:
                            await self._proxy_runtime.report_challenge(
                                stage=stage,
                                lease=self._proxy_lease,
                            )
                    logger.warning(
                        "SCRAPE_FETCH_MANUAL_ACTION source=ctgoodjobs "
                        "crawl_job_id=%s stage=%s classification=source_blocked "
                        "status_code=%s reason=%s",
                        self.request_payload.get("crawl_job_id"),
                        stage,
                        access_evidence.status_code,
                        access_evidence.reason,
                    )
                    raise self._build_access_block_manual_action(
                        classification="source_blocked",
                        stage=stage,
                        blocked_url=access_evidence.final_url or url,
                        referer=referer,
                        evidence=access_evidence.to_payload(),
                    )
                if access_evidence is not None and classification == "access_denied":
                    if self._proxy_runtime.enabled:
                        await self._proxy_runtime.report_http_failure(
                            stage=stage,
                            lease=self._proxy_lease,
                            status_code=access_evidence.status_code or self._last_response_status,
                        )
                    logger.warning(
                        "SCRAPE_FETCH_MANUAL_ACTION source=ctgoodjobs "
                        "crawl_job_id=%s stage=%s classification=access_denied "
                        "status_code=%s reason=%s",
                        self.request_payload.get("crawl_job_id"),
                        stage,
                        access_evidence.status_code,
                        access_evidence.reason,
                    )
                    raise self._build_access_block_manual_action(
                        classification="access_denied",
                        stage=stage,
                        blocked_url=access_evidence.final_url or url,
                        referer=referer,
                        evidence=access_evidence.to_payload(),
                    )
                if classification == "waf_challenge" or (
                    not valid_page and self._looks_like_interstitial(html)
                ):
                    if self._proxy_runtime.enabled:
                        await self._proxy_runtime.report_challenge(
                            stage=stage,
                            lease=self._proxy_lease,
                        )
                    challenge_evidence = (
                        access_evidence.to_payload()
                        if access_evidence
                        else {
                            "final_url": self._last_page_url or url,
                            "status_code": self._last_response_status,
                            "reason": "interstitial_marker",
                        }
                    )
                    logger.warning(
                        "SCRAPE_FETCH_MANUAL_ACTION source=ctgoodjobs crawl_job_id=%s "
                        "stage=%s classification=waf_challenge reason=%s",
                        self.request_payload.get("crawl_job_id"),
                        stage,
                        challenge_evidence.get("reason"),
                    )
                    raise build_session_recovery_manual_action(
                        source_site="ctgoodjobs",
                        stage=stage,
                        blocked_url=self._last_page_url or url,
                        referer=referer,
                        classification="waf_challenge",
                        evidence=challenge_evidence,
                        resume_context=self._browser_resume_context(),
                    )
                if unavailable_evidence is not None:
                    raise CTGoodJobsTerminalUnavailableError.from_evidence(unavailable_evidence)
                if changed:
                    raise VacancyRedirectError()
                self._category_document = category
                self._detail_document = document
                if self._proxy_runtime.enabled:
                    await self._proxy_runtime.report_success(
                        stage=stage,
                        lease=self._proxy_lease,
                    )
                return html
            except ManualActionRequiredError:
                self._manual_action_raised = True
                raise
            except (
                CTGoodJobsFetchError,
                CTGoodJobsTerminalUnavailableError,
                VacancyRedirectError,
                CrawlCancellationRequested,
            ):
                raise
            except Exception as exc:
                if is_target_closed_error(exc):
                    if self.resume_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER:
                        self._manual_action_raised = True
                        raise self._build_reuse_open_browser_unavailable_error(
                            message=(
                                "The reusable browser session was closed or disconnected. "
                                "Reopen the manual browser or choose Fresh Profile."
                            )
                        ) from exc
                elif self._proxy_runtime.enabled:
                    await self._proxy_runtime.report_network_failure(
                        stage=stage,
                        lease=self._proxy_lease,
                    )
                if attempt == self.max_attempts - 1:
                    raise CTGoodJobsFetchError(
                        stage=stage,
                        url=url,
                        attempts=attempt + 1,
                        exception_type=type(exc).__name__,
                    ) from exc
                await self._reset_runtime_for_retry()
                with timed("retry_wait"):
                    await self.cancellation_token.sleep(backoff.get_delay(attempt))

        raise AssertionError("unreachable")

    async def _fetch_page_content(self, url: str) -> str:
        await run_worker_io(self.cancellation_token.raise_if_cancelled)
        self._last_response_headers = {}
        if self.page_content_fetcher is not None:
            self._last_response_status = None
            self._last_page_title = None
            self._last_page_url = url
            return await self.page_content_fetcher(url)
        fetcher = self.sync_page_content_fetcher or self._fetch_page_content_sync
        if self._executor is None:
            self._last_response_status = None
            self._last_page_title = None
            self._last_page_url = url
            return await run_worker_io(fetcher, url)
        loop = asyncio.get_running_loop()
        return cast(str, await await_owned(loop.run_in_executor(self._executor, measured_worker(fetcher), url)))

    @timed("browser_start")
    def _start_sync_runtime(self) -> None:
        if self._runtime_started:
            return

        sync_playwright = _load_sync_playwright()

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
                    "source_site": "ctgoodjobs",
                    "crawl_mode": self.crawl_mode,
                },
            )

            launch_kwargs: dict[str, Any] = {"headless": self.crawl_mode == "headless"}
            if self.executable_path:
                launch_kwargs["executable_path"] = self.executable_path
            else:
                launch_kwargs["channel"] = self.browser_channel
            if self._proxy_runtime.enabled:
                try:
                    self._proxy_lease = asyncio.run(self._proxy_runtime.acquire_lease())
                except Exception as exc:
                    self._raise_if_proxy_unavailable(exc)
                    raise
                proxy_config = self._proxy_runtime.build_playwright_proxy_config(self._proxy_lease)
                if proxy_config:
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
                        key: value for key, value in launch_kwargs.items() if key != "headless"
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
                        key: value for key, value in launch_kwargs.items() if key != "headless"
                    },
                )
            if launch_result.attempted_fallback:
                logger.warning(
                    "ctgoodjobs_browser_channel_fallback requested=%s resolved=%s crawl_job_id=%s",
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
                logger.warning("Failed to clean up CTGoodJobs sync runtime startup", exc_info=True)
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
            "manual_action_attach_attempt",
            extra={
                "crawl_job_id": self.request_payload.get("crawl_job_id"),
                "strategy": self.resume_strategy,
                "source_site": "ctgoodjobs",
                "cdp_host": cdp_host,
                "cdp_connect_host": cdp_connect_host,
                "debug_port": session.debug_port,
            },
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
                "manual_action_attach_failure",
                extra={
                    "crawl_job_id": self.request_payload.get("crawl_job_id"),
                    "strategy": self.resume_strategy,
                    "source_site": "ctgoodjobs",
                    "cdp_host": cdp_host,
                    "cdp_connect_host": cdp_connect_host,
                    "debug_port": session.debug_port,
                    "error": str(exc),
                },
            )
            raise self._build_reuse_open_browser_unavailable_error(
                message="The reusable browser session is unavailable. Reopen the manual browser or choose Fresh Profile."
            ) from exc
        context = browser.contexts[0] if browser.contexts else None
        self._sync_context = context
        if context is None:
            logger.info(
                "manual_action_attach_failure",
                extra={
                    "crawl_job_id": self.request_payload.get("crawl_job_id"),
                    "strategy": self.resume_strategy,
                    "source_site": "ctgoodjobs",
                    "cdp_host": cdp_host,
                    "cdp_connect_host": cdp_connect_host,
                    "debug_port": session.debug_port,
                    "error": "Attached browser exposes no reusable context",
                },
            )
            raise self._build_reuse_open_browser_unavailable_error(
                message="The reusable browser session is unavailable. Reopen the manual browser or choose Fresh Profile."
            )

        context.set_default_navigation_timeout(self.navigation_timeout_ms)
        self._sync_page, self._owns_cdp_tab = sync_source_tab(context, CTGOODJOBS_BASE_URL)
        wait_for_attachment(self._sync_page, self.cancellation_token)
        logger.info(
            "manual_action_attach_success",
            extra={
                "crawl_job_id": self.request_payload.get("crawl_job_id"),
                "strategy": self.resume_strategy,
                "source_site": "ctgoodjobs",
                "cdp_host": cdp_host,
                "cdp_connect_host": cdp_connect_host,
                "debug_port": session.debug_port,
            },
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
        self._last_response_headers = {}
        self._proxy_lease = None

        try:
            if context is not None:
                context.close()
            elif borrowed is not None and page is not None and has_other_open_tab(borrowed, page):
                page.close()
        finally:
            if playwright is not None:
                playwright.stop()

    async def _reset_runtime_for_retry(self) -> None:
        if (
            self.resume_strategy != RESUME_STRATEGY_FRESH_PROFILE
            or not self._proxy_runtime.enabled
            or not self._runtime_started
            or self._executor is None
        ):
            return

        loop = asyncio.get_running_loop()
        await await_owned(loop.run_in_executor(self._executor, measured_worker(self._stop_sync_runtime)))

    def _build_reuse_open_browser_unavailable_error(self, *, message: str) -> ManualActionRequiredError:
        return ManualActionRequiredError(
            source_site="ctgoodjobs",
            stage="reuse_open_browser_unavailable",
            blocked_url=f"{CTGOODJOBS_BASE_URL}/jobs",
            message=message,
            instructions=[
                "Reopen the visible browser for this automation profile and try Reuse Open Browser again.",
                "If no visible browser is available, resume with Fresh Profile instead.",
            ],
            resume_context=self._browser_resume_context(),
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
        if self._last_response_status not in {401, 403, 404, 405, 410, 429}:
            with timed("ready"):
                self._wait_until_page_ready_or_timeout(timeout_ms=3000, poll_interval_ms=100)
        self._last_page_title = page.title()
        self._last_page_url = str(getattr(page, "url", url) or url)
        return page.content()

    def _is_page_ready_sync(self) -> bool:
        evaluate_fn = getattr(self._sync_page, "evaluate", None)
        if callable(evaluate_fn):
            try:
                ready = evaluate_fn(
                    r"""() => {
                        // Organization, WebSite and breadcrumb metadata can
                        // arrive well before the vacancies on a dynamic page.
                        const detail = /\/job\/\d+(?:\/|$)/.test(location.pathname);
                        for (const script of document.querySelectorAll('script[type="application/ld+json"]')) {
                            const data = script.textContent || '';
                            if (!data.includes(detail ? 'JobPosting' : 'ItemList')) continue;
                            let parsed;
                            try { parsed = JSON.parse(data); } catch { continue; }
                            const nodes = Array.isArray(parsed) ? parsed : [parsed];
                            for (const node of nodes) {
                                const graph = node?.['@graph'];
                                for (const obj of Array.isArray(graph) ? [node, ...graph] : [node]) {
                                    const type = obj?.['@type'];
                                    if (detail && type === 'JobPosting' &&
                                        typeof obj.description === 'string' && obj.description.trim()) return true;
                                    if (!detail && [type].flat().includes('ItemList') &&
                                        (obj.numberOfItems === 0 || obj.numberOfItems === '0' ||
                                         (Array.isArray(obj.itemListElement) && obj.itemListElement.length))) return true;
                                }
                            }
                        }
                        const title = (document.title || '').toLowerCase();
                        if (
                            title.includes('just a moment') ||
                            title.includes('attention required') ||
                            title.includes('404')
                        ) return true;
                        if (
                            document.querySelector('.jd--expired, [data-page-state="job-not-found"], [data-page-state="job-expired"]')
                        ) return true;
                        if (!detail && document.querySelector('a[href*="/job/"]') &&
                            document.querySelector('article[data-job-id], .job-card')) return true;
                        if (detail) for (const script of document.scripts) {
                            const data = script.textContent || '';
                            if (data.includes('__next_f.push') && data.includes('jobContent') &&
                                data.includes('jobId') && data.includes('jobDescription')) return true;
                        }
                        const body = (document.body ? document.body.innerText : '').toLowerCase();
                        if (
                            body.includes('verify you are human') ||
                            body.includes('confirm you are human') ||
                            body.includes('complete the security check') ||
                            body.includes('sorry, you have been blocked') ||
                            body.includes('page not found')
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
                lowered = html.lower()
                if "application/ld+json" in lowered or self._looks_like_interstitial(html):
                    return True
            except Exception:
                return False
        return False

    def _wait_until_page_ready_or_timeout(
        self,
        *,
        timeout_ms: int = 3000,
        poll_interval_ms: int = 100,
    ) -> None:
        wait_for_page(
            self._sync_page, self.cancellation_token, timeout_ms,
            ready=self._is_page_ready_sync, poll_interval_ms=poll_interval_ms,
        )

    def _wait_for_timeout_with_cancellation(self, timeout_ms: int) -> None:
        wait_for_page(self._sync_page, self.cancellation_token, timeout_ms)

    def _looks_like_interstitial(self, html: str) -> bool:
        return looks_like_interstitial_html(html) or self._response_indicates_cloudflare_challenge(html)

    def _response_indicates_cloudflare_challenge(self, html: str) -> bool:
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

    def _raise_if_headed_display_unavailable(self, exc: Exception) -> None:
        message = str(exc or "")
        if not any(marker in message for marker in HEADED_DISPLAY_UNAVAILABLE_MARKERS):
            return

        logger.warning(
            "ctgoodjobs_headed_display_unavailable crawl_job_id=%s user_data_dir=%s error=%s",
            self.request_payload.get("crawl_job_id"),
            self._resolve_user_data_dir(),
            message.splitlines()[0] if message else type(exc).__name__,
        )
        raise ManualActionRequiredError(
            source_site="ctgoodjobs",
            stage="headed_display_unavailable",
            blocked_url=f"{CTGOODJOBS_BASE_URL}/jobs",
            message=(
                "CTGoodJobs headed browser could not start because this runtime has no X server/$DISPLAY. "
                "Start the host-side headed worker or run the crawl from a desktop session, then resume."
            ),
            action_type="environment_setup",
            instructions=[
                "Start the host-side headed worker or run the backend in a desktop session with display support.",
                "Retry the crawl after headed browser launch is available in this runtime.",
            ],
        ) from exc

    def _raise_if_profile_in_use(self, exc: Exception) -> None:
        message = str(exc or "")
        if any(marker in message for marker in HEADED_DISPLAY_UNAVAILABLE_MARKERS):
            return
        if not is_profile_lock_error(exc):
            return

        logger.warning(
            "ctgoodjobs_browser_profile_in_use crawl_job_id=%s user_data_dir=%s error=%s",
            self.request_payload.get("crawl_job_id"),
            self._resolve_user_data_dir(),
            message.splitlines()[0] if message else type(exc).__name__,
        )
        raise ManualActionRequiredError(
            source_site="ctgoodjobs",
            stage="browser_profile_in_use",
            blocked_url=f"{CTGOODJOBS_BASE_URL}/jobs",
            message=(
                "The headless worker browser profile could not start. Reset the "
                "worker profile if it is stale, then resume this crawl."
                if self.crawl_mode == "headless"
                else "Close the browser using the automation profile, then click Resume."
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
                    "Close the browser that uses the listed automation profile.",
                    "Return to the app and click Resume.",
                ]
            ),
            resume_context=self._browser_resume_context(),
        ) from exc

    def _retry_stale_profile_once(self, exc: Exception, profile_path: Path) -> bool:
        if (
            not self.request_payload.get("is_resume")
            or self._profile_scope != PROFILE_SCOPE_FRESH
            or self._stale_profile_retry_attempted
            or not is_profile_lock_error(exc)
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
        except Exception as cleanup_error:  # noqa: BLE001
            logger.info(
                "ctgoodjobs_browser_profile_retry_unavailable crawl_job_id=%s error_type=%s",
                self.request_payload.get("crawl_job_id"),
                type(cleanup_error).__name__,
            )
            return False
        if not reset_result.available:
            logger.info(
                "ctgoodjobs_browser_profile_retry_blocked crawl_job_id=%s reason=%s liveness=%s",
                self.request_payload.get("crawl_job_id"),
                reset_result.reason,
                reset_result.liveness.state,
            )
            return False
        logger.info(
            "ctgoodjobs_browser_profile_retry_after_safe_reset crawl_job_id=%s",
            self.request_payload.get("crawl_job_id"),
        )
        return True

    def _build_access_block_manual_action(
        self,
        *,
        classification: str,
        stage: str,
        blocked_url: str,
        referer: str | None,
        evidence: dict[str, Any],
    ) -> ManualActionRequiredError:
        normalized = str(classification or "").strip().lower()
        resume_context = self._browser_resume_context()
        if normalized in RESUMABLE_SESSION_CLASSIFICATIONS:
            return build_session_recovery_manual_action(
                source_site="ctgoodjobs",
                stage=stage,
                blocked_url=blocked_url,
                referer=referer,
                classification=normalized,
                evidence=evidence,
                resume_context=resume_context,
            )
        if normalized == "source_blocked":
            return ManualActionRequiredError(
                source_site="ctgoodjobs",
                stage=stage,
                blocked_url=blocked_url,
                referer=referer,
                classification="source_blocked",
                message=(
                    "CTGoodJobs explicitly blocked access to this page. "
                    "Wait until the site allows access before resuming."
                ),
                instructions=[
                    "Inspect the blocked CTGoodJobs page in the browser.",
                    "Resume this crawl when access is restored.",
                ],
                evidence=evidence,
                resume_context=resume_context,
            )
        return ManualActionRequiredError(
            source_site="ctgoodjobs",
            stage=stage,
            blocked_url=blocked_url,
            referer=referer,
            classification=normalized or "access_denied",
            action_type="session_recovery",
            message=(
                "CTGoodJobs denied access (HTTP 403). Wait until the restriction is lifted."
            ),
            instructions=[
                "Check the access notice and any stated waiting period.",
                "Resume this crawl once access is restored. Completed progress is preserved.",
            ],
            evidence=evidence,
            resume_context=resume_context,
        )

    def _raise_if_proxy_unavailable(self, exc: Exception) -> None:
        message = str(exc or "")
        if not isinstance(exc, ProxyLeaseUnavailableError) and (
            "Unable to acquire a usable CTGoodJobs proxy lease" not in message
            and "Unable to acquire a usable ctgoodjobs proxy lease" not in message
        ):
            return

        raise ManualActionRequiredError(
            source_site="ctgoodjobs",
            stage="proxy_unavailable",
            blocked_url=f"{CTGOODJOBS_BASE_URL}/jobs",
            message="No usable CTGoodJobs proxy lease is available. Check the proxy configuration or try again later.",
            instructions=[
                "Verify the CTGoodJobs proxy settings and provider availability.",
                "If you are using a pool, wait for a healthy lease or relax the filtering requirements.",
                "Return to the app and click Resume after proxy availability is restored.",
            ],
        ) from exc

    def _resolve_user_data_dir(self) -> Path:
        if self._resolved_user_data_dir is not None:
            return self._resolved_user_data_dir

        if self.resume_strategy == RESUME_STRATEGY_FRESH_PROFILE:
            owner_id = self.request_payload.get("crawl_job_id")
            operation_id = self.request_payload.get("profile_operation_id")
            if owner_id or operation_id:
                try:
                    cleanup_orphan_profiles(
                        configured_path=self.user_data_dir,
                        browser_channel=self.browser_channel,
                    )
                except Exception as cleanup_error:  # noqa: BLE001
                    logger.info(
                        "ctgoodjobs_browser_profile_orphan_cleanup_skipped crawl_job_id=%s error_type=%s",
                        owner_id,
                        type(cleanup_error).__name__,
                    )
                if owner_id:
                    self._resolved_user_data_dir = fresh_profile_path(
                        str(owner_id),
                        configured_path=self.user_data_dir,
                        browser_channel=self.browser_channel,
                    )
                    self._profile_scope = PROFILE_SCOPE_FRESH
                else:
                    self._resolved_user_data_dir = operation_profile_path(
                        str(operation_id),
                        configured_path=self.user_data_dir,
                        browser_channel=self.browser_channel,
                    )
                    self._profile_scope = PROFILE_SCOPE_OPERATION
                self._resolved_user_data_dir.mkdir(parents=True, exist_ok=True)
                return self._resolved_user_data_dir

        if self.user_data_dir:
            self._resolved_user_data_dir = Path(self.user_data_dir)
            return self._resolved_user_data_dir

        local_appdata = os.environ.get("LOCALAPPDATA")
        if local_appdata:
            self._resolved_user_data_dir = Path(local_appdata) / "job_scraper" / "playwright" / self.browser_channel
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
