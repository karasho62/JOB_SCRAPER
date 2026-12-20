"""
Category List Scraper

Paginates through JobsDB categories to collect all job IDs.
Phase 1 of the two-phase scraping approach.
"""

import asyncio
import logging
import random
import re
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from playwright.async_api import (
        Browser as AsyncBrowser,
        BrowserContext as AsyncBrowserContext,
        Page as AsyncPage,
        Playwright as AsyncPlaywright,
    )

from urllib.parse import urlencode

import httpx

from app.utils.run_metrics import timed, timed_async
from app.config import settings
from app.manual_actions.browser_tabs import has_other_open_tab, page_is_closed
from app.manual_actions.live_browser_registry import (
    get_live_browser_registry,
    is_live_browser_session,
)
from app.scraper.access_block import classify_public_access_evidence
from app.scraper.browser_wait import explicit_challenge
from app.scraper.categories import JOBSDB_CATEGORIES, get_category_by_id, get_category_name
from app.scraper.isolated_worker_pool import run_worker_io
from app.utils.async_work import await_owned
from app.scraper.log_events import build_scrape_log_event
from app.scraper.manual_action import (
    ManualActionRequiredError,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    build_session_recovery_manual_action,
    derive_source_browser_profile_path,
    resolve_manual_action_cdp_connect_host,
)
from app.scraper.proxy_rotation import (
    ProxyLease,
    SourceProxyRuntime,
    build_source_proxy_runtime,
    get_active_source_proxy_runtime,
)
from app.sources.connectors.browser_runner import is_target_closed_error
from app.sources.jobsdb.request import build_jobsdb_search_params
from app.sources.seek.config import SeekSiteConfig, get_seek_site_config
from app.sources.seek.parsers import (
    build_seek_browser_listing_payload,
    parse_seek_total_count_text,
)
from app.sources.seek.request import build_seek_search_params
from app.utils.anti_detection import get_stealth_headers
from app.utils.time import utc_now

logger = logging.getLogger(__name__)

ListingPageSink = Callable[..., Awaitable[None]]
ListingPageStartSink = Callable[..., Awaitable[None]]
JOBSDB_RETRYABLE_TRANSPORT_ERRORS = (
    httpx.TimeoutException,
    httpx.NetworkError,
    httpx.RemoteProtocolError,
    httpx.ProxyError,
)


class JobsDBListingPaginationInconsistentError(RuntimeError):
    """JobsDB advertised listing work but yielded no Job identities."""

    def __init__(
        self,
        *,
        total_count: int,
        total_pages: int,
        pages_scraped: int,
    ) -> None:
        super().__init__(
            "JobsDB listing pagination inconsistent: "
            f"total_count={total_count} "
            f"total_pages={total_pages} "
            f"pages_scraped={pages_scraped}"
        )


def _listing_page_data(payload: Any, *, page: int) -> tuple[int, list[dict[str, Any]]]:
    """Only an explicit zero with a valid collection proves a category is empty."""
    count = payload.get("totalCount") if isinstance(payload, dict) else None
    jobs = payload.get("data") if isinstance(payload, dict) else None
    if isinstance(count, str) and count.isascii() and count.isdecimal() and len(count) <= 12:
        count = int(count)
    if type(count) is not int or count < 0 or not isinstance(jobs, list) or (not count and jobs):
        raise ValueError(f"Invalid listing response on page {page}: expected totalCount and data")
    for job in jobs:
        identity = job.get("id") if isinstance(job, dict) else None
        if type(identity) not in (int, str) or not str(identity or "").strip():
            raise ValueError(f"Invalid listing response on page {page}: missing job identifier")
    return count, jobs


_WS_URL_RE = re.compile(r"wss?://\S+", re.IGNORECASE)


def _sanitize_cdp_error(exc: BaseException) -> str:
    redacted = _WS_URL_RE.sub("[redacted-ws-url]", str(exc))
    collapsed = " ".join(redacted.splitlines())
    return collapsed[:240]


class _VerifiedBrowserCDPListingClient:
    """Reuse an operator-verified visible browser session over CDP for listing API calls."""

    def __init__(
        self,
        *,
        source_site: str,
        base_url: str,
        browser_channel: str | None = None,
        browser_profile_path: str | None = None,
        registry=None,
    ) -> None:
        self.source_site = source_site
        self.base_url = base_url.rstrip("/")
        self.browser_channel = browser_channel or settings.jobsdb_headed_browser_channel
        self.browser_profile_path = browser_profile_path or derive_source_browser_profile_path(
            source_site,
            settings.jobsdb_headed_browser_user_data_dir,
        )
        self._registry = registry
        self._playwright: AsyncPlaywright | None = None
        self._browser: AsyncBrowser | None = None
        self._context: AsyncBrowserContext | None = None
        self._owned_page: AsyncPage | None = None

    def _build_unavailable_error(self, message: str) -> ManualActionRequiredError:
        return ManualActionRequiredError(
            source_site=self.source_site,
            stage="browser_session",
            blocked_url=f"{self.base_url}/jobs",
            referer=self.base_url,
            message=message,
            action_type="human_verification",
            instructions=[
                "Click Open Verification Browser to launch the visible browser for this source profile.",
                "Complete any verification challenge in that browser, then resume with Reuse Open Browser (or choose Fresh Profile).",
            ],
            resume_context={
                "browser_channel": self.browser_channel,
                "browser_profile_path": self.browser_profile_path,
            },
        )

    @timed_async("browser_start")
    async def __aenter__(self) -> "_VerifiedBrowserCDPListingClient":
        registry = self._registry or get_live_browser_registry()
        profile_path = str(self.browser_profile_path or "").strip()
        session = registry.get(profile_path) if profile_path else None
        if not is_live_browser_session(session):
            raise self._build_unavailable_error(
                "No reusable verified browser session is available for this listing profile. "
                "Open the verification browser again or choose Fresh Profile."
            )

        cdp_host = settings.manual_action_cdp_host or settings.manual_action_helper_host
        cdp_connect_host = resolve_manual_action_cdp_connect_host(cdp_host)
        debug_port = int(session.debug_port)
        logger.info(
            build_scrape_log_event(
                "manual_action_attach_attempt",
                source=self.source_site,
                cdp_host=cdp_host,
                cdp_connect_host=cdp_connect_host,
                debug_port=debug_port,
            )
        )
        from playwright.async_api import async_playwright

        playwright = await async_playwright().start()
        self._playwright = playwright
        try:
            browser = await playwright.chromium.connect_over_cdp(
                f"http://{cdp_connect_host}:{debug_port}"
            )
            self._browser = browser
            self._context = browser.contexts[0] if browser.contexts else None
            if self._context is None:
                raise RuntimeError("Attached browser exposes no reusable context")
            logger.info(
                build_scrape_log_event(
                    "manual_action_attach_success",
                    source=self.source_site,
                    cdp_host=cdp_host,
                    cdp_connect_host=cdp_connect_host,
                    debug_port=debug_port,
                )
            )
        except ManualActionRequiredError:
            await self.aclose()
            raise
        except Exception as exc:
            logger.warning(
                build_scrape_log_event(
                    "manual_action_attach_failure",
                    source=self.source_site,
                    cdp_host=cdp_host,
                    cdp_connect_host=cdp_connect_host,
                    debug_port=debug_port,
                    error_type=type(exc).__name__,
                    error=_sanitize_cdp_error(exc),
                )
            )
            await self.aclose()
            raise self._build_unavailable_error(
                "Unable to attach to the operator's verified browser session over CDP. "
                "Reopen the verification browser or choose Fresh Profile."
            ) from exc
        except BaseException:
            await self.aclose()
            raise
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await await_owned(asyncio.create_task(self._close_owned_resources()))

    async def _close_owned_resources(self) -> None:
        context = self._context
        owned_page = self._owned_page
        playwright = self._playwright
        self._owned_page = None
        self._context = None
        self._browser = None
        self._playwright = None

        async with AsyncExitStack() as cleanup:
            if playwright is not None:
                cleanup.push_async_callback(self._close_resource, playwright.stop)
            if (
                context is not None
                and owned_page is not None
                and not page_is_closed(owned_page)
                and has_other_open_tab(context, owned_page)
            ):
                cleanup.push_async_callback(self._close_resource, owned_page.close)

    @staticmethod
    async def _close_resource(callback: Callable[[], Awaitable[Any]]) -> None:
        try:
            await callback()
        except Exception:
            pass

    async def _pick_reusable_page(self):
        if self._context is None:
            raise self._build_unavailable_error(
                "Attached browser context is unavailable. Reopen the verification browser."
            )
        pages = list(self._context.pages or [])
        same_origin = next(
            (
                page
                for page in pages
                if str(getattr(page, "url", "") or "").startswith(self.base_url)
            ),
            None,
        )
        if same_origin is not None:
            return same_origin
        web_page = next(
            (
                page
                for page in pages
                if str(getattr(page, "url", "") or "").startswith(("http://", "https://"))
            ),
            None,
        )
        if web_page is not None:
            return web_page
        if self._owned_page is not None and not page_is_closed(self._owned_page):
            return self._owned_page
        page = await self._context.new_page()
        self._owned_page = page
        return page

    async def fetch_category_page(
        self,
        *,
        classification_id: int,
        page: int,
        page_url: str,
    ) -> dict[str, Any]:
        """Navigate the operator's verified browser tab to a SEEK listing page and extract jobs."""
        try:
            return await self._fetch_category_page_inner(
                classification_id=classification_id,
                page=page,
                page_url=page_url,
            )
        except ManualActionRequiredError:
            raise
        except Exception as exc:
            if is_target_closed_error(exc):
                raise self._build_unavailable_error(
                    "Verification browser session was closed or disconnected. "
                    "Reopen the verification browser or choose Fresh Profile."
                ) from exc
            raise

    async def _fetch_category_page_inner(
        self,
        *,
        classification_id: int,
        page: int,
        page_url: str,
    ) -> dict[str, Any]:
        """Inner browser-page extraction helper for verified CDP sessions."""
        tab = await self._pick_reusable_page()
        current_tab_url = str(getattr(tab, "url", "") or "").strip()
        reused_current_tab = False
        response = None
        response_headers: dict[str, str] = {}
        if current_tab_url == page_url:
            try:
                existing_cards = await tab.evaluate(
                    "() => document.querySelectorAll('article[data-job-id], [data-testid=\"job-card\"]').length"
                )
                if isinstance(existing_cards, int) and existing_cards > 0:
                    reused_current_tab = True
            except Exception:
                reused_current_tab = False

        if not reused_current_tab:
            with timed("navigate"):
                response = await tab.goto(page_url, wait_until="domcontentloaded", timeout=30_000)
            response_headers = explicit_challenge(getattr(response, "headers", None))
            all_headers_fn = getattr(response, "all_headers", None)
            if not response_headers and callable(all_headers_fn):
                try:
                    response_headers = explicit_challenge(await all_headers_fn())
                except Exception:
                    pass
            # Do not wait for job cards on a known denial. On a normal
            # response wait for a stable card set, an explicit empty page
            # or a visible challenge. Never interact with verification UI.
            if not response_headers and getattr(response, "status", None) not in {401, 403, 404, 410, 429}:
                try:
                    with timed("ready"):
                        await tab.wait_for_function(
                            r"""async () => {
                                const title = (document.title || '').toLowerCase();
                                if (title.includes('just a moment') || title.includes('attention required')) return true;
                                if (/verify you are human|confirm you are human|complete the security check/i.test(
                                    (document.body?.innerText || '').slice(0, 8192)
                                )) return true;
                                const cards = () => Array.from(
                                    document.querySelectorAll('article[data-job-id], [data-testid="job-card"]'),
                                    e => e.getAttribute('data-job-id') || e.textContent.slice(0, 80)
                                ).join('|');
                                const signature = cards();
                                const count = document.querySelector('[data-automation="totalJobsCount"], [data-automation="totalJobsMessage"]');
                                if (!signature) return !!count && /^0\s+jobs?\b/i.test(count.textContent.trim());
                                await new Promise(resolve => setTimeout(resolve, 150));
                                return signature === cards() &&
                                    !document.querySelector('[data-automation="searchResults"][aria-busy="true"]');
                            }""",
                            polling=150, timeout=12_000,
                        )
                except Exception:
                    # Extract the final DOM and classify it using the same
                    # content, status and header checks as a ready page.
                    pass

        status_code = getattr(response, "status", None) if response is not None else None
        normalized_status = (
            status_code
            if isinstance(status_code, int) and not isinstance(status_code, bool)
            else None
        )
        final_url = str(getattr(tab, "url", "") or page_url)
        try:
            page_title = await tab.title()
        except Exception:
            page_title = ""

        # A verified session can encounter another challenge. Avoid running
        # extraction against a denied or navigationally unstable document.
        blocked = classify_public_access_evidence(
            status_code=normalized_status, final_url=final_url, title=page_title, headers=response_headers,
        )
        snapshot = {} if blocked else await tab.evaluate(
            """() => {
                const rawCache = (window.__APOLLO_CLIENT__ && window.__APOLLO_CLIENT__.cache && typeof window.__APOLLO_CLIENT__.cache.extract === 'function')
                    ? window.__APOLLO_CLIENT__.cache.extract()
                    : (window.SEEK_APOLLO_DATA || null);
                let apolloCache = null;
                if (rawCache && typeof rawCache === 'object') {
                    apolloCache = {};
                    if (rawCache.ROOT_QUERY && typeof rawCache.ROOT_QUERY === 'object') {
                        const filteredRoot = {};
                        for (const [k, v] of Object.entries(rawCache.ROOT_QUERY)) {
                            if (k.startsWith('jobSearch')) {
                                filteredRoot[k] = v;
                            }
                        }
                        apolloCache.ROOT_QUERY = filteredRoot;
                    }
                    for (const [k, v] of Object.entries(rawCache)) {
                        if (k.startsWith('JobSearchV7') || k.startsWith('SeekClassification')) {
                            apolloCache[k] = v;
                        }
                    }
                }
                const cards = Array.from(
                    document.querySelectorAll('article[data-job-id], [data-testid="job-card"]')
                );
                const domCards = cards.map((el) => {
                    let jobId = (el.getAttribute('data-job-id') || '').trim();
                    if (!jobId) {
                        const link = el.querySelector('a[href*="/job/"]');
                        const match = link ? (link.getAttribute('href') || '').match(/\\/job\\/(\\d+)/) : null;
                        jobId = match ? match[1] : '';
                    }
                    const textOf = (sel) => {
                        const node = el.querySelector(sel);
                        return node ? (node.textContent || '').trim() : '';
                    };
                    return {
                        id: jobId,
                        title: textOf('[data-automation="jobTitle"], [data-testid="job-card-title"]'),
                        company: textOf('[data-automation="jobCompany"]'),
                        location: textOf('[data-automation="jobLocation"], [data-automation="jobCardLocation"]'),
                        salary: textOf('[data-automation="jobSalary"], [data-testid="job-salary"]'),
                        teaser: textOf('[data-automation="jobShortDescription"], [data-testid="job-card-teaser"]'),
                        classification: textOf('[data-automation="jobClassification"]'),
                        subClassification: textOf('[data-automation="jobSubClassification"]'),
                        listingDate: textOf('[data-automation="jobListingDate"]'),
                    };
                }).filter((card) => Boolean(card.id));

                const totalEl = document.querySelector(
                    '[data-automation="totalJobsCount"], [data-automation="totalJobsMessage"], h1'
                );
                const nextLink = document.querySelector(
                    'a[aria-label="Next"], a[data-automation="page-next"]'
                );
                const bodyText = document.body ? (document.body.innerText || '').slice(0, 8192) : '';
                return {
                    apolloCache,
                    domCards,
                    bodyText,
                    totalCountText: totalEl ? (totalEl.textContent || '').trim() : '',
                    hasNextPage: Boolean(nextLink && nextLink.getAttribute('href')),
                };
            }"""
        )
        snapshot_dict = snapshot if isinstance(snapshot, dict) else {}
        dom_cards = list(snapshot_dict.get("domCards") or [])
        is_http_error = normalized_status is not None and normalized_status >= 400
        has_cf_mitigated = str(response_headers.get("cf-mitigated") or "").strip().lower() == "challenge"

        # A normal HTTP 200 SEEK page includes Cloudflare's passive precursor script
        # (/cdn-cgi/challenge-platform/scripts/precursor/main.js) inside <head>.
        # Only treat the page as blocked/challenged if HTTP failed, cf-mitigated fired,
        # or no job cards rendered and visible page evidence indicates a challenge/block.
        if is_http_error or has_cf_mitigated or not dom_cards:
            try:
                page_html = "" if has_cf_mitigated else await tab.content()
            except Exception:
                page_html = ""
            # Strip passive Cloudflare precursor script tag so empty-result pages do not false-positive
            sanitized_html = page_html[:8192].replace(
                "/cdn-cgi/challenge-platform/scripts/precursor/",
                "/cdn-cgi/passive-telemetry/",
            )
            evidence_text = str(snapshot_dict.get("bodyText") or "") or sanitized_html
            if is_http_error or has_cf_mitigated:
                evidence_text = f"{evidence_text}\n{sanitized_html}"
            access_evidence = classify_public_access_evidence(
                status_code=normalized_status,
                final_url=final_url,
                title=page_title,
                text=evidence_text,
                headers=response_headers,
            )
            if access_evidence is not None:
                raise build_session_recovery_manual_action(
                    source_site=self.source_site,
                    stage="category_page",
                    blocked_url=page_url,
                    referer=self.base_url,
                    classification=access_evidence.classification,
                    evidence=access_evidence.to_payload(),
                    resume_context={
                        "browser_channel": self.browser_channel,
                        "browser_profile_path": self.browser_profile_path,
                    },
                )

        if is_http_error:
            raise ValueError(f"Verified listing returned HTTP {normalized_status} on page {page}")

        payload = build_seek_browser_listing_payload(
            require_empty_evidence=True,
            apollo_cache=snapshot_dict.get("apolloCache"),
            dom_cards=dom_cards,
            total_count_hint=parse_seek_total_count_text(snapshot_dict.get("totalCountText")),
            classification_id=int(classification_id),
            page=int(page),
            site_config=self.source_site,
        )
        payload["hasNextPage"] = bool(snapshot_dict.get("hasNextPage"))
        logger.info(
            "Verified browser page listing extracted source=%s category_id=%s page=%s total_count=%s jobs_extracted=%s has_next=%s final_url=%s",
            self.source_site,
            classification_id,
            page,
            payload["totalCount"],
            len(payload["data"]),
            payload["hasNextPage"],
            final_url,
        )
        return payload

    async def get(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> httpx.Response:
        if self._context is None:
            raise self._build_unavailable_error(
                "Attached browser context is unavailable. Reopen the verification browser."
            )
        full_url = f"{url}?{urlencode(params, doseq=True)}" if params else url
        pages = list(self._context.pages or [])
        same_origin_page = next(
            (
                page
                for page in pages
                if str(getattr(page, "url", "") or "").startswith(self.base_url)
            ),
            None,
        )

        if same_origin_page is not None:
            try:
                fetched = await same_origin_page.evaluate(
                    """async (targetUrl) => {
                        const resp = await fetch(targetUrl, {
                            method: "GET",
                            credentials: "include",
                            headers: {"Accept": "application/json, text/plain, */*"}
                        });
                        const text = await resp.text();
                        return {
                            status: resp.status,
                            url: resp.url || targetUrl,
                            contentType: resp.headers.get("content-type") || "",
                            cfMitigated: resp.headers.get("cf-mitigated") || "",
                            text,
                        };
                    }""",
                    full_url,
                )
                if isinstance(fetched, dict) and fetched.get("status") is not None:
                    status_code = int(fetched["status"])
                    response_url = str(fetched.get("url") or full_url)
                    body = str(fetched.get("text") or "").encode("utf-8")
                    response_headers: dict[str, str] = {}
                    content_type = str(fetched.get("contentType") or "")
                    if content_type:
                        response_headers["content-type"] = content_type
                    cf_mitigated = str(fetched.get("cfMitigated") or "")
                    if cf_mitigated:
                        response_headers["cf-mitigated"] = cf_mitigated
                    logger.info(
                        "Verified browser in-page fetch completed source=%s status=%s content_type=%s page_url=%s",
                        self.source_site,
                        status_code,
                        content_type or "unknown",
                        str(getattr(same_origin_page, "url", "") or ""),
                    )
                    return httpx.Response(
                        status_code=status_code,
                        headers=response_headers,
                        content=body,
                        request=httpx.Request("GET", response_url),
                    )
            except Exception as exc:
                logger.warning(
                    "Verified browser in-page fetch failed; falling back to context.request source=%s error_type=%s error=%s",
                    self.source_site,
                    type(exc).__name__,
                    str(exc),
                )
        else:
            logger.warning(
                "No same-origin tab found in verified browser context source=%s expected_origin=%s open_pages=%s",
                self.source_site,
                self.base_url,
                [str(getattr(page, "url", "") or "") for page in pages],
            )

        fallback_headers = {
            k: v
            for k, v in (headers or {}).items()
            if k.lower() not in {"user-agent", "sec-ch-ua", "sec-ch-ua-mobile", "sec-ch-ua-platform"}
        }
        api_response = await self._context.request.get(
            url,
            params=params,
            headers=fallback_headers or None,
            timeout=30_000,
        )
        body = await api_response.body()
        response_headers = dict(api_response.headers or {})
        response_url = str(api_response.url or full_url)
        status_code = int(api_response.status)
        logger.info(
            "Verified browser context.request fallback completed source=%s status=%s",
            self.source_site,
            status_code,
        )

        return httpx.Response(
            status_code=status_code,
            headers=response_headers,
            content=body,
            request=httpx.Request("GET", response_url),
        )


class _ProxiedHttpxListingClient:
    """Standard httpx listing client backed by SourceProxyRuntime (sticky/direct)."""

    def __init__(
        self,
        *,
        proxy_runtime: SourceProxyRuntime,
        timeout_s: float | None = None,
    ) -> None:
        self._proxy_runtime = proxy_runtime
        self._timeout_s = (
            float(timeout_s)
            if timeout_s is not None
            else float(proxy_runtime.request_timeout_s)
        )
        self._client: httpx.AsyncClient | None = None
        self._client_lease_id: str | None = None
        self.last_lease: ProxyLease | None = None

    async def __aenter__(self) -> "_ProxiedHttpxListingClient":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        client = self._client
        self._client = None
        self._client_lease_id = None
        if client is not None:
            await client.aclose()

    async def _ensure_client_for_lease(self, lease: ProxyLease | None) -> httpx.AsyncClient:
        lease_id = lease.lease_id if lease is not None else None
        if self._client is not None and self._client_lease_id == lease_id:
            return self._client
        if self._client is not None:
            old_client = self._client
            self._client = None
            self._client_lease_id = None
            await old_client.aclose()
        self._client = httpx.AsyncClient(
            timeout=self._timeout_s,
            trust_env=False,
            **self._proxy_runtime.build_httpx_client_kwargs(lease),
        )
        self._client_lease_id = lease_id
        return self._client

    async def get(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> httpx.Response:
        lease = await self._proxy_runtime.acquire_lease()
        self.last_lease = lease
        client = await self._ensure_client_for_lease(lease)
        merged_headers = self._proxy_runtime.merge_request_headers(dict(headers or {}))
        return await client.get(url, params=params, headers=merged_headers)


class CategoryListScraper:
    """Scrapes job listings from SEEK APAC sites (JobsDB HK / JobStreet SG) by category."""

    BASE_URL = "https://hk.jobsdb.com/api/jobsearch/v5/search"
    PAGE_SIZE = 32  # Max allowed by API

    def __init__(
        self,
        *,
        source_site: str | SeekSiteConfig = "jobsdb",
        before_request=None,
        sleep=None,
        resume_strategy: str | None = None,
        browser_channel: str | None = None,
        browser_profile_path: str | None = None,
        cdp_client_factory: Callable[..., Any] | None = None,
        proxy_runtime: SourceProxyRuntime | None = None,
    ):
        self.site_config: SeekSiteConfig = get_seek_site_config(source_site)
        self.source_site: str = self.site_config.source_site
        site_origin = (
            settings.jobsdb_base_url.rstrip("/")
            if self.source_site == "jobsdb"
            else self.site_config.base_url.rstrip("/")
        )
        self.base_url: str = site_origin
        self.search_api_url: str = self.site_config.search_api_url
        self.BASE_URL = self.search_api_url
        self.headers = get_stealth_headers(
            origin=site_origin,
            referer=f"{site_origin}/",
            accept="application/json, text/plain, */*",
            content_type=None,
        )
        self.min_delay = getattr(settings, "scraper_min_delay", 3.0)
        self.max_delay = getattr(settings, "scraper_max_delay", 6.0)
        self.burst_size: int = 0
        self.burst_pause_seconds: float = 0.0
        self.before_request = before_request
        self.sleep = sleep or asyncio.sleep
        self.reuse_first_page = False
        self.resume_strategy = str(resume_strategy or "").strip() or None
        self.browser_channel = browser_channel
        self.browser_profile_path = browser_profile_path
        self._cdp_client_factory = cdp_client_factory
        self._listing_stack: AsyncExitStack | None = None
        self._worker_client: Any = None
        self._proxy_runtime = proxy_runtime

    def _resolve_proxy_runtime(self) -> SourceProxyRuntime:
        if self._proxy_runtime is not None:
            return self._proxy_runtime
        active = get_active_source_proxy_runtime(self.source_site)
        if active is not None:
            return active
        return build_source_proxy_runtime(self.source_site, settings_obj=settings)

    def _open_listing_client(self):
        if self.resume_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER:
            factory = self._cdp_client_factory or _VerifiedBrowserCDPListingClient
            return factory(
                source_site=self.source_site,
                base_url=self.base_url,
                browser_channel=self.browser_channel,
                browser_profile_path=self.browser_profile_path,
            )
        proxy_runtime = self._resolve_proxy_runtime()
        if proxy_runtime.enabled:
            return _ProxiedHttpxListingClient(proxy_runtime=proxy_runtime)
        return httpx.AsyncClient(timeout=30.0, trust_env=False)

    @asynccontextmanager
    async def listing_session(self):
        """Borrow one client per isolated worker, including a verified CDP tab."""
        if self._listing_stack is not None:
            raise RuntimeError("Listing worker already has an active session")
        async with AsyncExitStack() as stack:
            self._listing_stack = stack
            try:
                yield
            finally:
                self._worker_client = None
                self._listing_stack = None

    @asynccontextmanager
    async def _category_client(self):
        stack = self._listing_stack
        if stack is None:
            async with self._open_listing_client() as client:
                yield client
            return
        if self._worker_client is None:
            self._worker_client = await stack.enter_async_context(self._open_listing_client())
        yield self._worker_client

    @timed_async("listing")
    async def fetch_page(
        self,
        classification_id: int,
        page: int = 1,
        client: httpx.AsyncClient | None = None,
    ) -> dict[str, Any]:
        """Fetch a single page of job listings for a category."""
        if self.source_site == "jobsdb":
            params = build_jobsdb_search_params(
                classification_id,
                page=page,
                page_size=self.PAGE_SIZE,
            )
        else:
            params = build_seek_search_params(
                classification_id,
                site_config=self.site_config,
                page=page,
                page_size=self.PAGE_SIZE,
            )

        should_close = client is None
        managed_client = None
        if client is None:
            managed_client = self._open_listing_client()
            client = await managed_client.__aenter__()

        try:
            if hasattr(client, "fetch_category_page"):
                page_url = self._build_category_page_url(
                    classification_id,
                    page=page,
                    sort_by_date=True,
                )
                return cast(
                    dict[str, Any],
                    await client.fetch_category_page(
                        classification_id=classification_id,
                        page=page,
                        page_url=page_url,
                    ),
                )
            proxy_runtime = self._resolve_proxy_runtime()
            max_retries = max(int(settings.scraper_max_retries), 0)
            for attempt in range(1, max_retries + 2):
                try:
                    with timed("http"):
                        response = await client.get(
                            self.search_api_url,
                            params=params,
                            headers=self.headers,
                        )
                    break
                except JOBSDB_RETRYABLE_TRANSPORT_ERRORS as exc:
                    if proxy_runtime.enabled:
                        await proxy_runtime.report_network_failure(
                            stage="listing_page",
                            lease=getattr(client, "last_lease", None),
                        )
                    if attempt > max_retries:
                        raise
                    delay = float(2 ** (attempt - 1))
                    logger.warning(
                        build_scrape_log_event(
                            "SCRAPE_LISTING_PAGE_RETRY",
                            source=self.source_site,
                            category_id=classification_id,
                            current_page=page,
                            attempt=attempt,
                            max_attempts=max_retries + 1,
                            delay_seconds=delay,
                            error_type=type(exc).__name__,
                        )
                    )
                    with timed("retry_wait"):
                        await self.sleep(delay)
            active_lease = getattr(client, "last_lease", None)
            content_type = str(response.headers.get("content-type") or "").lower()
            access_text = (
                ""
                if 200 <= response.status_code < 300
                and "application/json" in content_type
                else response.text[:65536]
            )
            access_evidence = classify_public_access_evidence(
                status_code=response.status_code,
                final_url=str(response.url),
                text=access_text,
                headers=response.headers,
            )
            if access_evidence is not None:
                if proxy_runtime.enabled:
                    blocked_status = access_evidence.status_code or response.status_code
                    if blocked_status in {403, 429}:
                        await proxy_runtime.report_http_failure(
                            stage="listing_page",
                            lease=active_lease,
                            status_code=blocked_status,
                        )
                    else:
                        await proxy_runtime.report_challenge(
                            stage="listing_page",
                            lease=active_lease,
                        )
                raise build_session_recovery_manual_action(
                    source_site=self.source_site,
                    stage="category_page",
                    blocked_url=self._build_category_page_url(
                        classification_id,
                        page=page,
                    ),
                    referer=self.base_url,
                    classification=access_evidence.classification,
                    evidence=access_evidence.to_payload(),
                )
            try:
                response.raise_for_status()
            except httpx.HTTPStatusError:
                if proxy_runtime.enabled:
                    await proxy_runtime.report_http_failure(
                        stage="listing_page",
                        lease=active_lease,
                        status_code=response.status_code,
                    )
                raise
            try:
                with timed("parse"):
                    payload = response.json()
            except ValueError as exc:
                if self._looks_like_interstitial_response(response):
                    if proxy_runtime.enabled:
                        await proxy_runtime.report_challenge(
                            stage="listing_page",
                            lease=active_lease,
                        )
                    raise build_session_recovery_manual_action(
                        source_site=self.source_site,
                        stage="category_page",
                        blocked_url=self._build_category_page_url(classification_id, page=page),
                        referer=self.base_url,
                        classification="waf_challenge",
                        evidence={
                            "status_code": response.status_code,
                            "final_url": str(response.url),
                            "reason": "non_json_interstitial",
                        },
                    ) from exc
                raise
            if proxy_runtime.enabled:
                await proxy_runtime.report_success(
                    stage="listing_page",
                    lease=active_lease,
                )
            return cast(dict[str, Any], payload)
        finally:
            if should_close and managed_client is not None:
                await managed_client.__aexit__(None, None, None)
            elif should_close:
                await client.aclose()

    def _looks_like_interstitial_response(self, response: httpx.Response) -> bool:
        content_type = str(response.headers.get("content-type") or "").lower()
        if "application/json" in content_type:
            return False

        lowered = str(getattr(response, "text", "") or "").lower()
        return (
            "just a moment" in lowered
            or "cf-challenge" in lowered
            or "challenges.cloudflare.com" in lowered
        )

    def _build_category_page_url(
        self,
        classification_id: int,
        *,
        page: int,
        sort_by_date: bool = False,
    ) -> str:
        category = get_category_by_id(int(classification_id))
        if category is None:
            return self.base_url

        base_url = f"{self.base_url}/jobs-in-{category.slug}"
        query_params: list[tuple[str, str]] = []
        if int(page or 1) > 1:
            query_params.append(("page", str(int(page))))
        if sort_by_date:
            query_params.append(("sortmode", "ListedDate"))
        if query_params:
            return f"{base_url}?{urlencode(query_params)}"
        return base_url

    async def scrape_category(
        self,
        classification_id: int,
        max_pages: int | None = None,
        on_progress: Callable[[int, int, int], None] | None = None,
        page_sink: ListingPageSink | None = None,
        on_page_start: ListingPageStartSink | None = None,
        start_page: int = 1,
        completed_pages: frozenset[int] = frozenset(),
    ) -> dict[str, Any]:
        """
        Scrape all job IDs from a category.

        Args:
            classification_id: The category ID to scrape
            max_pages: Optional limit on pages to scrape
            on_progress: Optional callback(current_page, total_pages, jobs_found)
            start_page: First missing page in the category.
            completed_pages: Durable pages to skip, including a sparse reverse walk.

        Returns:
            Dict with job_ids, total_count, pages_scraped, category info
        """
        job_ids: list[str] = []
        initial_page = max(1, int(start_page or 1))
        page = 1
        total_count = 0
        pages_scraped = 0
        remaining_limit: int | None = None
        inconsistent_empty = False
        category_name = get_category_name(classification_id) or f"Category {classification_id}"
        logger.info(
            build_scrape_log_event(
                "SCRAPE_LISTING_START",
                source=self.source_site,
                category_id=classification_id,
                max_pages=max_pages,
                start_page=initial_page,
            )
        )

        before_request = self.before_request
        effective_sleep = self.sleep
        is_browser_page_mode = False
        async with self._category_client() as client:
            is_browser_page_mode = hasattr(client, "fetch_category_page")
            if max_pages and initial_page > max_pages:
                return {
                    "classification_id": classification_id,
                    "category_name": category_name,
                    "job_ids": [],
                    "total_count": 0,
                    "pages_scraped": 0,
                }
            first_fetch_page = initial_page if (is_browser_page_mode or completed_pages) else 1
            if is_browser_page_mode and on_page_start is not None:
                await on_page_start(
                    category_id=classification_id,
                    category_name=category_name,
                    page=first_fetch_page,
                    total_pages=max_pages or first_fetch_page,
                )
            # First request to get total count (and resume page directly in browser-page mode)
            if before_request is not None:
                await run_worker_io(before_request)
            result = await self.fetch_page(classification_id, first_fetch_page, client)
            first_page_result = result
            total_count, probe_jobs = _listing_page_data(result, page=first_fetch_page)

            if total_count == 0:
                return {
                    "classification_id": classification_id,
                    "category_name": category_name,
                    "job_ids": [],
                    "total_count": 0,
                    "pages_scraped": 0,
                }

            # Calculate total pages
            effective_page_size = int(result.get("pageSize") or self.PAGE_SIZE)
            if effective_page_size <= 0:
                effective_page_size = self.PAGE_SIZE
            total_pages = (total_count + effective_page_size - 1) // effective_page_size
            if max_pages:
                total_pages = min(total_pages, max_pages)

            if (
                (first_fetch_page > total_pages or (first_fetch_page == total_pages > 1))
                and not probe_jobs
                and all(previous in completed_pages for previous in range(1, first_fetch_page))
            ):
                # The source shrank (or its last partial tail page emptied) since the
                # previous worker saved the prefix. Record the confirmed terminal
                # request, never an unvisited gap.
                if page_sink is not None:
                    await page_sink(
                        category_id=classification_id, category_name=category_name,
                        page=first_fetch_page, total_pages=first_fetch_page, jobs=[],
                    )
                return {
                    "classification_id": classification_id,
                    "category_name": category_name,
                    "job_ids": [],
                    "total_count": total_count,
                    "pages_scraped": 1,
                }

            if is_browser_page_mode:
                # Browser-page mode: walk forward from `initial_page` (page 1 or resumed
                # checkpoint page) so progress stages immediately and never jumps back to page 1.
                page = first_fetch_page
                jobs = probe_jobs
                # No cards despite a positive count is a manual-recovery
                # condition below. It must not leave a completed checkpoint.
                if page_sink is not None and jobs:
                    await page_sink(
                        category_id=classification_id,
                        category_name=category_name,
                        page=page,
                        total_pages=total_pages if result.get("hasNextPage", True) else page,
                        jobs=list(jobs),
                    )
                pages_scraped += 1
                job_ids.extend([job["id"] for job in jobs])
                if on_progress:
                    on_progress(page, total_pages, len(job_ids))

                has_next = first_page_result.get("hasNextPage", True)
                while page < total_pages and jobs and has_next:
                    page += 1
                    if page in completed_pages:
                        continue
                    if (
                        self.burst_size > 0
                        and self.burst_pause_seconds > 0
                        and pages_scraped > 0
                        and pages_scraped % self.burst_size == 0
                    ):
                        logger.info(
                            "Listing burst pause source=%s category_id=%s pages_scraped=%s pause_seconds=%s",
                            self.source_site,
                            classification_id,
                            pages_scraped,
                            self.burst_pause_seconds,
                        )
                        with timed("pace"):
                            await effective_sleep(float(self.burst_pause_seconds))
                    else:
                        delay = random.uniform(self.min_delay, self.max_delay)
                        with timed("pace"):
                            await effective_sleep(delay)

                    if on_page_start is not None:
                        await on_page_start(
                            category_id=classification_id,
                            category_name=category_name,
                            page=page,
                            total_pages=total_pages,
                        )
                    if before_request is not None:
                        await run_worker_io(before_request)
                    result = await self.fetch_page(classification_id, page, client)
                    current_count, jobs = _listing_page_data(result, page=page)
                    has_next = result.get("hasNextPage", True)
                    if not jobs and current_count > (page - 1) * effective_page_size:
                        # An empty interior page cannot close the category.
                        raise JobsDBListingPaginationInconsistentError(
                            total_count=current_count, total_pages=total_pages, pages_scraped=pages_scraped + 1,
                        )
                    if page_sink is not None:
                        await page_sink(
                            category_id=classification_id,
                            category_name=category_name,
                            page=page,
                            total_pages=total_pages if jobs and has_next else page,
                            jobs=list(jobs),
                        )
                    pages_scraped += 1
                    if not jobs:
                        break
                    job_ids.extend([job["id"] for job in jobs])
                    if on_progress:
                        on_progress(page, total_pages, len(job_ids))
            else:
                # The first probe is for the lowest missing page. On resume
                # a previous reverse walk may already have saved the tail.
                probe_staged = False
                async def stage_reverse(current: int, count: int, cards: list[dict[str, Any]]) -> None:
                    nonlocal inconsistent_empty, remaining_limit
                    if not cards:
                        if count > (current - 1) * effective_page_size:
                            # SEEK/JobStreet SG totalCount is approximate and can
                            # leave the final tail page empty while earlier pages
                            # still hold cards; only interior gaps fail closed.
                            if current == total_pages > 1 and (probe_jobs or job_ids):
                                remaining_limit = min(
                                    remaining_limit or total_pages,
                                    current - 1,
                                )
                            else:
                                # Preserve any valid siblings, but never close a
                                # gap that was advertised as containing results.
                                inconsistent_empty = True
                                return
                        if not probe_jobs and not job_ids:
                            return
                        # Tail drift is distinct from an empty interior page.
                        # Restrict the next pass to pages the later response
                        # still advertises, bounded by the current walk.
                        limit = (count + effective_page_size - 1) // effective_page_size
                        remaining_limit = min(remaining_limit or total_pages, limit or current - 1)
                    if page_sink is not None:
                        await page_sink(
                            category_id=classification_id, category_name=category_name,
                            page=current, total_pages=max(current, remaining_limit or total_pages),
                            jobs=list(cards),
                        )

                for page in range(total_pages, first_fetch_page - 1, -1):
                    if page in completed_pages:
                        continue
                    cached = page == first_fetch_page and self.reuse_first_page
                    if pages_scraped and not cached:
                        with timed("pace"):
                            await effective_sleep(random.uniform(self.min_delay, self.max_delay))
                    if on_page_start is not None:
                        await on_page_start(
                            category_id=classification_id, category_name=category_name,
                            page=page, total_pages=total_pages,
                        )
                    if cached:
                        result = first_page_result
                    else:
                        if before_request is not None:
                            await run_worker_io(before_request)
                        result = await self.fetch_page(classification_id, page, client)
                    current_count, jobs = _listing_page_data(result, page=page)
                    await stage_reverse(page, current_count, jobs)
                    pages_scraped += 1
                    probe_staged |= page == first_fetch_page
                    job_ids.extend(job["id"] for job in jobs)
                    if on_progress:
                        on_progress(page, total_pages, len(job_ids))
                    if not jobs and pages_scraped > 1:
                        break

                # An inflated total can make the tail empty. Keep the verified
                # probe without charging an extra request or dropping its cards.
                if not probe_staged and self.reuse_first_page:
                    page = first_fetch_page
                    if on_page_start is not None:
                        await on_page_start(
                            category_id=classification_id, category_name=category_name,
                            page=page, total_pages=total_pages,
                        )
                    jobs = probe_jobs
                    await stage_reverse(page, total_count, jobs)
                    pages_scraped += 1
                    job_ids.extend(job["id"] for job in jobs)
                    if on_progress:
                        on_progress(page, total_pages, len(job_ids))

        if total_count > 0 and (not job_ids or inconsistent_empty):
            if (
                is_browser_page_mode
                or self.resume_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER
            ):
                raise build_session_recovery_manual_action(
                    source_site=self.source_site,
                    stage="category_page",
                    blocked_url=self._build_category_page_url(
                        classification_id,
                        page=page,
                    ),
                    referer=self.base_url,
                    classification="content_anomaly",
                    message=(
                        f"{self.source_site} browser session returned 0 job cards despite "
                        f"advertising {total_count} jobs on category {classification_id} page {page}. "
                        "Inspect the original tab and resume once the category results have loaded."
                    ),
                    resume_context={
                        "classification_id": classification_id,
                        "page": page,
                        "total_count": total_count,
                        "browser_channel": (
                            self.browser_channel or settings.jobsdb_headed_browser_channel
                        ),
                        "browser_profile_path": (
                            self.browser_profile_path
                            or derive_source_browser_profile_path(
                                self.source_site,
                                settings.jobsdb_headed_browser_user_data_dir,
                            )
                        ),
                    },
                )
            raise JobsDBListingPaginationInconsistentError(
                total_count=total_count,
                total_pages=total_pages,
                pages_scraped=pages_scraped,
            )

        return {
            "classification_id": classification_id,
            "category_name": category_name,
            "job_ids": job_ids,
            "total_count": total_count,
            "pages_scraped": pages_scraped,
            **({"remaining_page_limit": remaining_limit} if remaining_limit else {}),
            "scraped_at": utc_now().isoformat(),
        }

    async def get_category_stats(self, classification_id: int) -> dict[str, Any]:
        """Get job count for a category without full scraping."""
        result = await self.fetch_page(classification_id, page=1)
        return {
            "classification_id": classification_id,
            "category_name": get_category_name(classification_id),
            "total_count": result.get("totalCount", 0),
        }

    async def get_all_category_stats(self) -> list[dict[str, Any]]:
        """Get job counts for all categories."""
        stats = []
        for cat_id in JOBSDB_CATEGORIES:
            stat = await self.get_category_stats(cat_id)
            stats.append(stat)
            await asyncio.sleep(0.5)  # Brief delay between requests
        return stats
