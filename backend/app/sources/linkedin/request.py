from __future__ import annotations

import asyncio
import logging
import random
import re
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, cast
from urllib.parse import urlencode
from weakref import WeakKeyDictionary

import httpx

from app.config import settings
from app.manual_actions.browser_tabs import linkedin_tab
from app.scraper.access_block import PublicAccessEvidence
from app.scraper.http_clients import OwnedHttpClient, request_clients
from app.scraper.retry_after import RetryWindow, retry_after_seconds
from app.scraper.isolated_worker_pool import run_worker_io
from app.scraper.manual_action import (
    derive_source_browser_profile_path,
    resolve_manual_action_cdp_connect_host,
)
from app.scraper.proxy_rotation import (
    SourceProxyRuntime,
    build_source_proxy_runtime,
    get_active_source_proxy_runtime,
)
from app.sources.connectors.browser_runner import is_target_closed_error
from app.sources.linkedin.access import classify_linkedin_guest_response
from app.sources.linkedin.constants import (
    DEFAULT_LINKEDIN_HEADERS,
    GUEST_DETAIL_URL,
    GUEST_SEARCH_URL,
    LINKEDIN_COUNTRY_BY_GEO_ID,
    LINKEDIN_GEO_IDS,
    LINKEDIN_JOB_FUNCTION_BY_CODE,
    LINKEDIN_JOB_VIEW_BASE_URL,
    LINKEDIN_MAX_START_OFFSET,
    LINKEDIN_PAGE_SIZE,
    LINKEDIN_STALLED_CONSECUTIVE_PAGES,
    LINKEDIN_TIME_RANGES,
)
from app.sources.linkedin.parsers import (
    parse_linkedin_detail_html,
    parse_linkedin_search_cards,
)
from app.sources.jobspy import jobspy_amount, jobspy_records, jobspy_text
from app.sources.linkedin.retry import request_retry_window
from app.utils.source_identity import strip_source_prefix

logger = logging.getLogger(__name__)

_TIME_RANGE_RAW_RE = re.compile(r"^r[0-9]+$")


class LinkedInAccessBlockedError(RuntimeError):
    """Raised on the first confirmed restriction or inconsistent response."""

    def __init__(
        self,
        evidence: PublicAccessEvidence,
        *,
        attempts: int,
        quarantined_leases: tuple[str, ...] = (),
    ) -> None:
        self.evidence = evidence
        self.attempts = int(attempts)
        self.quarantined_leases = quarantined_leases
        super().__init__(
            f"LinkedIn guest access blocked ({evidence.classification}: {evidence.reason}) "
            f"after {attempts} attempt(s)"
        )


@dataclass(frozen=True, slots=True)
class LinkedInFetchResult:
    url: str
    status_code: int
    html: str
    lease_identity: str | None
    attempts: int
    quarantined_leases: tuple[str, ...] = ()
    params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class PageDuplicationDecision:
    total_cards: int
    new_ids: tuple[str, ...]
    duplicate_ids: tuple[str, ...]
    duplicate_ratio: float
    consecutive_stalled_pages: int
    is_stalled: bool


class StalledQueryTargetTracker:
    """Implements the CONTEXT.md Stalled Query Target duplicate-ratio stop rule.

    Stops a Query Target as degraded (not naturally exhausted) when consecutive pages
    produce zero new listing identities or exceed ``duplicate_ratio_threshold``.
    """

    def __init__(
        self,
        *,
        max_consecutive_stalled_pages: int = LINKEDIN_STALLED_CONSECUTIVE_PAGES,
        duplicate_ratio_threshold: float = 0.95,
    ) -> None:
        if max_consecutive_stalled_pages < 1:
            raise ValueError("max_consecutive_stalled_pages must be >= 1")
        if not 0.0 < duplicate_ratio_threshold <= 1.0:
            raise ValueError("duplicate_ratio_threshold must be in (0.0, 1.0]")
        self.max_consecutive_stalled_pages = int(max_consecutive_stalled_pages)
        self.duplicate_ratio_threshold = float(duplicate_ratio_threshold)
        self.seen_job_ids: set[str] = set()
        self.consecutive_stalled_pages = 0

    def record_page(self, job_ids: Sequence[str]) -> PageDuplicationDecision:
        cleaned_ids = [str(item).strip() for item in job_ids if str(item).strip()]
        total_cards = len(cleaned_ids)
        new_ids: list[str] = []
        duplicate_ids: list[str] = []
        for job_id in cleaned_ids:
            if job_id in self.seen_job_ids:
                duplicate_ids.append(job_id)
            else:
                self.seen_job_ids.add(job_id)
                new_ids.append(job_id)

        duplicate_ratio = (len(duplicate_ids) / total_cards) if total_cards > 0 else 0.0
        page_stalled = total_cards > 0 and (
            len(new_ids) == 0 or duplicate_ratio >= self.duplicate_ratio_threshold
        )
        if page_stalled:
            self.consecutive_stalled_pages += 1
        else:
            self.consecutive_stalled_pages = 0

        return PageDuplicationDecision(
            total_cards=total_cards,
            new_ids=tuple(new_ids),
            duplicate_ids=tuple(duplicate_ids),
            duplicate_ratio=duplicate_ratio,
            consecutive_stalled_pages=self.consecutive_stalled_pages,
            is_stalled=(
                self.consecutive_stalled_pages >= self.max_consecutive_stalled_pages
            ),
        )


def resolve_linkedin_geo_id(
    *,
    country_code: str | None = None,
    geo_id: str | None = None,
) -> tuple[str, str]:
    """Resolve and validate a (country_code, geo_id) pair for HK or SG."""

    if geo_id is not None and str(geo_id).strip():
        resolved_geo = str(geo_id).strip()
        resolved_country = (
            str(country_code).strip().upper()
            if country_code and str(country_code).strip()
            else LINKEDIN_COUNTRY_BY_GEO_ID.get(resolved_geo, "HK")
        )
        if resolved_country not in LINKEDIN_GEO_IDS:
            raise ValueError(f"Unsupported LinkedIn country_code: {resolved_country!r}")
        return resolved_country, resolved_geo

    resolved_country = str(country_code or "HK").strip().upper()
    if resolved_country not in LINKEDIN_GEO_IDS:
        raise ValueError(
            f"Unsupported LinkedIn country_code {resolved_country!r}; "
            f"expected one of {sorted(LINKEDIN_GEO_IDS)}"
        )
    return resolved_country, LINKEDIN_GEO_IDS[resolved_country]


def resolve_linkedin_time_range(time_range: str | None) -> str | None:
    """Resolve a human alias ('24h', '7d', '30d') or raw f_TPR token ('r86400')."""

    if time_range is None:
        return None
    normalized = str(time_range).strip().lower()
    if not normalized:
        return None
    if normalized in LINKEDIN_TIME_RANGES:
        return LINKEDIN_TIME_RANGES[normalized]
    if _TIME_RANGE_RAW_RE.fullmatch(normalized):
        return normalized
    raise ValueError(
        f"Unsupported LinkedIn time_range {time_range!r}; "
        f"expected one of {sorted(LINKEDIN_TIME_RANGES)} or r<seconds>"
    )


def clamp_linkedin_start_offset(start: int) -> int:
    """Strictly cap LinkedIn guest pagination offset at <= LINKEDIN_MAX_START_OFFSET (975)."""

    if isinstance(start, bool):
        raise ValueError("LinkedIn start offset must not be boolean")
    offset = int(start)
    if offset < 0:
        raise ValueError("LinkedIn start offset cannot be negative")
    return min(offset, LINKEDIN_MAX_START_OFFSET)


def iter_linkedin_start_offsets(
    *,
    max_pages: int = 39,
    start_offset: int = 0,
    page_size: int = LINKEDIN_PAGE_SIZE,
) -> list[int]:
    """Generate deterministic LinkedIn guest pagination offsets strictly capped <= 975."""

    if isinstance(max_pages, bool) or isinstance(start_offset, bool) or isinstance(page_size, bool):
        raise ValueError("LinkedIn pagination bounds must not be boolean")
    if max_pages < 1:
        return []
    if start_offset < 0:
        raise ValueError("start_offset cannot be negative")
    if page_size < 1:
        raise ValueError("page_size must be positive")
    offsets: list[int] = []
    for index in range(int(max_pages)):
        offset = int(start_offset) + (index * int(page_size))
        if offset > LINKEDIN_MAX_START_OFFSET:
            break
        offsets.append(offset)
    return offsets


def build_linkedin_search_params(
    *,
    function_code: str | None = None,
    country_code: str = "HK",
    geo_id: str | None = None,
    time_range: str | None = None,
    keyword: str | None = None,
    start: int = 0,
) -> dict[str, str | int]:
    """Build guest search query parameters with `start` strictly capped at <= 975."""

    _resolved_country, resolved_geo_id = resolve_linkedin_geo_id(
        country_code=country_code,
        geo_id=geo_id,
    )
    capped_start = clamp_linkedin_start_offset(start)
    params: dict[str, str | int] = {
        "geoId": resolved_geo_id,
        "start": capped_start,
    }
    if function_code is not None and str(function_code).strip():
        normalized_fn = strip_source_prefix(str(function_code), "linkedin").lower()
        if normalized_fn not in LINKEDIN_JOB_FUNCTION_BY_CODE:
            raise ValueError(
                f"Unsupported LinkedIn f_F job function code: {function_code!r}"
            )
        params["f_F"] = normalized_fn

    resolved_tpr = resolve_linkedin_time_range(time_range)
    if resolved_tpr is not None:
        params["f_TPR"] = resolved_tpr

    if keyword is not None and str(keyword).strip():
        params["keywords"] = " ".join(str(keyword).split())

    return params


def build_linkedin_detail_url(source_job_id: str | int) -> str:
    """Build the unauthenticated LinkedIn guest jobPosting detail URL."""

    clean_id = strip_source_prefix(str(source_job_id), "linkedin")
    if not clean_id or not clean_id.isdigit():
        raise ValueError(
            f"LinkedIn source_job_id must be numeric; got {source_job_id!r}"
        )
    return GUEST_DETAIL_URL.format(job_id=clean_id)


def build_linkedin_public_search_url(
    *,
    function_code: str | None = None,
    country_code: str = "HK",
    geo_id: str | None = None,
    time_range: str | None = None,
    keyword: str | None = None,
) -> str:
    """Build a human-viewable public LinkedIn job search URL for HITL verification."""

    params = build_linkedin_search_params(
        function_code=function_code,
        country_code=country_code,
        geo_id=geo_id,
        time_range=time_range,
        keyword=keyword,
        start=0,
    )
    params.pop("start", None)
    query = urlencode(params)
    return (
        f"https://www.linkedin.com/jobs/search?{query}"
        if query
        else "https://www.linkedin.com/jobs/search"
    )


def resolve_linkedin_browser_profile_path() -> str | None:
    """Resolve the source-isolated LinkedIn manual verification browser profile path."""

    base = settings.jobsdb_headed_browser_user_data_dir
    derived = derive_source_browser_profile_path("linkedin", base)
    if not derived:
        return None
    derived_path = Path(derived)
    if derived_path.name == "linkedin-browser-profile":
        return str(derived_path)
    return str(derived_path.with_name("linkedin-browser-profile"))


_LIVE_BROWSER_PROFILE_LOCKS: WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[str, asyncio.Lock]
] = WeakKeyDictionary()


def _get_live_browser_profile_lock(profile_path: str) -> asyncio.Lock:
    """Serialize CDP tab navigation per (event loop, profile_path) when reusing one tab."""
    loop = asyncio.get_running_loop()
    per_loop = _LIVE_BROWSER_PROFILE_LOCKS.get(loop)
    if per_loop is None:
        per_loop = {}
        _LIVE_BROWSER_PROFILE_LOCKS[loop] = per_loop
    lock = per_loop.get(profile_path)
    if lock is None:
        lock = asyncio.Lock()
        per_loop[profile_path] = lock
    return lock


async def fetch_linkedin_html_via_live_browser(
    url: str,
    *,
    kind: Literal["search", "detail"] = "search",
    params: Mapping[str, Any] | None = None,
    profile_path: str | None = None,
    timeout_ms: int = 45_000,
) -> LinkedInFetchResult:
    """Fetch a public LinkedIn guest URL using the operator's live verified CDP browser.

    Strictly compliant Human-in-the-Loop reuse: connects only to an operator-opened
    verification browser registered in ``LiveBrowserRegistry``, reuses an existing open
    tab instead of repeatedly spawning/closing tabs (avoiding macOS window focus-stealing
    and popup flicker), and never harvests cookies or attempts CAPTCHA/authwall bypasses.
    """

    from app.manual_actions.live_browser_registry import get_live_browser_registry, is_live_browser_session

    resolved_profile = profile_path or resolve_linkedin_browser_profile_path()
    if not resolved_profile:
        raise RuntimeError("reuse_open_browser_unavailable: missing LinkedIn browser profile path")
    request_params = dict(params or {})
    if "start" in request_params:
        request_params["start"] = clamp_linkedin_start_offset(
            int(request_params["start"])
        )
    full_url = f"{url}?{urlencode(request_params)}" if request_params else url

    cdp_host = settings.manual_action_cdp_host or settings.manual_action_helper_host
    cdp_connect_host = resolve_manual_action_cdp_connect_host(cdp_host)

    from playwright.async_api import async_playwright

    profile_lock = _get_live_browser_profile_lock(resolved_profile)
    window = request_retry_window()
    async with profile_lock:
        # Read the live session only after waiting. The operator may close or
        # replace the browser while another page is active or during a backoff.
        await window.wait()
        session = await run_worker_io(lambda: get_live_browser_registry().get(resolved_profile))
        if not is_live_browser_session(session):
            raise RuntimeError(
                "reuse_open_browser_unavailable: no live LinkedIn verification browser session"
            )
        async with async_playwright() as pw:
            try:
                browser = await pw.chromium.connect_over_cdp(
                    f"http://{cdp_connect_host}:{session.debug_port}"
                )
            except Exception as exc:  # noqa: BLE001
                raise RuntimeError(
                    f"reuse_open_browser_unavailable: failed to connect over CDP ({exc})"
                ) from exc

            context = browser.contexts[0] if browser.contexts else None
            if context is None:
                raise RuntimeError(
                    "reuse_open_browser_unavailable: attached browser has no open context"
                )

            try:
                reused_page = linkedin_tab(context, "jobs")
                created_new_page = reused_page is None
                page = reused_page if reused_page is not None else await context.new_page()
                try:
                    response = await page.goto(
                        full_url,
                        wait_until="domcontentloaded",
                        timeout=timeout_ms,
                    )
                    status_code = response.status if response is not None else 200
                    headers = getattr(response, "headers", {}) or {}
                    window.observe(headers.get("retry-after"))
                    final_url = page.url or full_url
                    html = await page.content()
                finally:
                    if created_new_page:
                        try:
                            await page.close()
                        except Exception:  # noqa: BLE001
                            pass
            except Exception as exc:
                if is_target_closed_error(exc):
                    raise RuntimeError(
                        f"reuse_open_browser_unavailable: live LinkedIn browser closed ({exc})"
                    ) from exc
                raise

    start_offset = int(request_params.get("start", 0) or 0)
    evidence = classify_linkedin_guest_response(
        status_code,
        final_url,
        html,
        kind=kind,
        start_offset=start_offset,
        headers=headers,
    )
    if evidence is not None:
        raise LinkedInAccessBlockedError(
            evidence,
            attempts=1,
            quarantined_leases=(),
        )

    if not 200 <= status_code < 300:
        # Do not merge an HTTP error page with the listing as a successful job.
        httpx.Response(status_code, request=httpx.Request("GET", final_url)).raise_for_status()

    return LinkedInFetchResult(
        url=final_url,
        status_code=status_code,
        html=html,
        lease_identity="live_browser_cdp",
        attempts=1,
        quarantined_leases=(),
        params=request_params,
    )


def _resolve_linkedin_proxy_runtime(
    proxy_runtime: SourceProxyRuntime | None,
) -> SourceProxyRuntime:
    if proxy_runtime is not None:
        return proxy_runtime
    active = get_active_source_proxy_runtime("linkedin")
    if active is not None:
        return active
    return build_source_proxy_runtime("linkedin")


@dataclass(slots=True)
class _GuestWorker:
    lifetime: AsyncExitStack
    owner: asyncio.Task[Any] | None
    client: httpx.AsyncClient | None = None
    window: RetryWindow | None = None
    timeout: float | None = None


_worker: ContextVar[_GuestWorker | None] = ContextVar("linkedin_guest_worker", default=None)


@asynccontextmanager
async def linkedin_guest_session() -> AsyncIterator[None]:
    """One lazy, cookie-free direct transport per sequential Jobs worker."""
    async with AsyncExitStack() as lifetime:
        token = _worker.set(_GuestWorker(lifetime, asyncio.current_task()))
        try:
            yield
        finally:
            _worker.reset(token)


@asynccontextmanager
async def _guest_client(
    factory: Callable[[dict[str, Any]], httpx.AsyncClient] | None,
    options: dict[str, Any],
    timeout_s: float,
    window: RetryWindow,
    *,
    direct: bool,
) -> AsyncIterator[httpx.AsyncClient]:
    # Isolate injected transports and proxy leases. No job worker can use a
    # sibling's cookies or hooks, even when a child task inherits the context.
    worker = _worker.get()
    if (worker is None or not direct or options or factory is not None
            or worker.owner is not asyncio.current_task()
            or (worker.client is not None and (worker.window is not window or worker.timeout != timeout_s))):
        worker = None
    if worker is not None and worker.client is not None:
        client = worker.client
    else:
        client = factory(options) if factory else await request_clients().create(
            timeout=timeout_s, follow_redirects=True, **options,
        )
        if worker is not None:
            await worker.lifetime.enter_async_context(OwnedHttpClient(client))
            worker.client, worker.window, worker.timeout = client, window, timeout_s
    async with (nullcontext(client) if worker is not None else OwnedHttpClient(client)):
        if hasattr(client, "event_hooks") and window.before_request not in client.event_hooks["request"]:
            window.watch(client)
        try:
            yield client
        finally:
            if worker is not None:
                client.cookies.clear()


async def fetch_linkedin_guest_html(
    url: str,
    *,
    kind: Literal["search", "detail"] = "search",
    params: Mapping[str, Any] | None = None,
    proxy_runtime: SourceProxyRuntime | None = None,
    client_factory: Callable[[dict[str, Any]], httpx.AsyncClient] | None = None,
    max_attempts: int = 3,
    headers: Mapping[str, str] | None = None,
    timeout_s: float = 30.0,
) -> LinkedInFetchResult:
    """Read public Jobs HTML. Stop at an auth wall, denial or challenge.

    A direct 429 may only retry when the server specifies a positive wait.
    Never switch leases in response to a restriction.
    """

    runtime = _resolve_linkedin_proxy_runtime(proxy_runtime)
    stage = "listing_page" if kind == "search" else "detail_page"
    attempts_limit = max(1, int(max_attempts))
    quarantined_leases: list[str] = []
    last_evidence: PublicAccessEvidence | None = None

    request_params = dict(params or {})
    if "start" in request_params:
        request_params["start"] = clamp_linkedin_start_offset(
            int(request_params["start"])
        )

    merged_headers = runtime.merge_request_headers(
        {**DEFAULT_LINKEDIN_HEADERS, **dict(headers or {})}
    )

    window = request_retry_window()
    for attempt in range(1, attempts_limit + 1):
        await window.wait()
        lease = await runtime.acquire_lease()
        # A sibling may have received Retry-After while this worker waited for its lease.
        await window.wait()
        client_kwargs = runtime.build_httpx_client_kwargs(lease)
        try:
            async with _guest_client(
                client_factory, client_kwargs, timeout_s, window,
                direct=lease is None and not runtime.enabled,
            ) as client:
                await window.wait()
                response = await client.get(
                    url,
                    params=request_params or None,
                    headers=merged_headers,
                )
        except httpx.HTTPError:
            await runtime.report_network_failure(stage=stage, lease=lease)
            if attempt >= attempts_limit:
                raise
            continue

        if not hasattr(client, "event_hooks"):
            window.observe(response.headers.get("retry-after"))

        evidence = classify_linkedin_guest_response(
            response.status_code,
            str(response.url),
            response.text,
            kind=kind,
            start_offset=int(request_params.get("start", 0) or 0),
            headers=response.headers,
        )
        if evidence is not None:
            last_evidence = evidence
            if evidence.classification == "content_anomaly":
                raise LinkedInAccessBlockedError(evidence, attempts=attempt)
            if (response.status_code == 429 and evidence.classification == "ip_blocked"
                    and lease is None and not runtime.enabled and attempt < attempts_limit
                    and (retry_after_seconds(response.headers.get("retry-after")) or 0) > 0):
                # The response hook set the shared deadline before any worker
                # can send another request. A direct retry uses the same route.
                continue
            if lease is not None and lease.identity:
                quarantined_leases.append(lease.identity)
            if response.status_code in {403, 429, 999}:
                await runtime.report_http_failure(
                    stage=stage,
                    lease=lease,
                    status_code=response.status_code,
                    immediate=True,
                )
            else:
                await runtime.report_challenge(
                    stage=stage,
                    lease=lease,
                    immediate=True,
                )
            logger.warning(
                "LinkedIn guest request blocked (attempt=%s/%s classification=%s reason=%s status=%s proxy=%s)",
                attempt,
                attempts_limit,
                evidence.classification,
                evidence.reason,
                response.status_code,
                lease.redacted_proxy_url if lease is not None else "direct",
            )
            raise LinkedInAccessBlockedError(
                evidence,
                attempts=attempt,
                quarantined_leases=tuple(quarantined_leases),
            )

        if 200 <= response.status_code < 300:
            await runtime.report_success(stage=stage, lease=lease)
            return LinkedInFetchResult(
                url=str(response.url),
                status_code=response.status_code,
                html=response.text,
                lease_identity=lease.identity if lease is not None else None,
                attempts=attempt,
                quarantined_leases=tuple(quarantined_leases),
                params=request_params,
            )

        await runtime.report_http_failure(
            stage=stage,
            lease=lease,
            status_code=response.status_code,
        )
        if response.status_code >= 500 and attempt < attempts_limit:
            if not window.remaining() and client_factory is None:
                window.defer(min(2.0 * attempt + random.uniform(0.5, 1.5), 15.0))
            continue
        response.raise_for_status()

    assert last_evidence is not None
    raise LinkedInAccessBlockedError(
        last_evidence,
        attempts=attempts_limit,
        quarantined_leases=tuple(quarantined_leases),
    )


async def fetch_linkedin_search_page(
    *,
    function_code: str | None = None,
    country_code: str = "HK",
    geo_id: str | None = None,
    time_range: str | None = None,
    keyword: str | None = None,
    start: int = 0,
    proxy_runtime: SourceProxyRuntime | None = None,
    client_factory: Callable[[dict[str, Any]], httpx.AsyncClient] | None = None,
    max_attempts: int = 3,
) -> tuple[list[dict[str, Any]], LinkedInFetchResult]:
    """Fetch and parse one LinkedIn guest search page (25 cards)."""

    resolved_country, resolved_geo = resolve_linkedin_geo_id(
        country_code=country_code,
        geo_id=geo_id,
    )
    params = build_linkedin_search_params(
        function_code=function_code,
        country_code=resolved_country,
        geo_id=resolved_geo,
        time_range=time_range,
        keyword=keyword,
        start=start,
    )
    fetch_result = await fetch_linkedin_guest_html(
        GUEST_SEARCH_URL,
        kind="search",
        params=params,
        proxy_runtime=proxy_runtime,
        client_factory=client_factory,
        max_attempts=max_attempts,
    )
    cards = await run_worker_io(
        parse_linkedin_search_cards, fetch_result.html, country_code=resolved_country,
    )
    if function_code:
        normalized_fn = strip_source_prefix(function_code, "linkedin").lower()
        for card in cards:
            card["query_function_code"] = normalized_fn
    return cards, fetch_result


async def fetch_linkedin_job_detail(
    source_job_id: str | int,
    *,
    country_code: str = "HK",
    proxy_runtime: SourceProxyRuntime | None = None,
    client_factory: Callable[[dict[str, Any]], httpx.AsyncClient] | None = None,
    max_attempts: int = 3,
) -> tuple[dict[str, Any], LinkedInFetchResult]:
    """Fetch and parse one LinkedIn guest jobPosting detail page."""

    resolved_country, _ = resolve_linkedin_geo_id(country_code=country_code)
    url = build_linkedin_detail_url(source_job_id)
    fetch_result = await fetch_linkedin_guest_html(
        url,
        kind="detail",
        proxy_runtime=proxy_runtime,
        client_factory=client_factory,
        max_attempts=max_attempts,
    )
    parsed = await run_worker_io(
        parse_linkedin_detail_html, fetch_result.html,
        source_job_id=source_job_id, response_url=fetch_result.url,
        country_code=resolved_country,
    )
    return parsed, fetch_result


def _extract_jobspy_numeric_id(row: Mapping[str, Any]) -> str | None:
    for key in ("id", "job_id", "source_job_id"):
        raw = jobspy_text(row.get(key))
        if raw is None:
            continue
        text = raw.removeprefix("li-")
        text = strip_source_prefix(text, "linkedin")
        if text.isdigit():
            return text
    job_url = jobspy_text(row.get("job_url")) or jobspy_text(row.get("job_url_direct")) or ""
    match = re.search(r"/jobs/view/(?:[^/?#]*-)?(\d+)", job_url)
    if match:
        return match.group(1)
    return None


def _extract_jobspy_company_slug(row: Mapping[str, Any]) -> str | None:
    company_url = jobspy_text(row.get("company_url")) or ""
    match = re.search(r"/company/([^/?#]+)", company_url, re.IGNORECASE)
    if match:
        return match.group(1).strip().strip("/").lower() or None
    return None


async def fetch_linkedin_jobs_via_jobspy(
    *,
    keyword: str | None = None,
    country_code: str = "HK",
    function_code: str | None = None,
    hours_old: int | None = None,
    results_wanted: int = LINKEDIN_PAGE_SIZE,
    offset: int = 0,
    linkedin_fetch_description: bool = True,
    proxy_runtime: SourceProxyRuntime | None = None,
    scrape_fn: Callable[..., Any] | None = None,
) -> list[dict[str, Any]]:
    """Optional adapter wrapper around `python-jobspy` (`jobspy.scrape_jobs`).

    Routes requests through `SourceProxyRuntime("linkedin")` and normalizes rows
    into the exact same parsed LinkedIn job dict schema as the native guest parser.
    """

    resolved_country, _ = resolve_linkedin_geo_id(country_code=country_code)
    capped_offset = clamp_linkedin_start_offset(offset)

    if scrape_fn is None:
        try:
            from jobspy import scrape_jobs as default_scrape_jobs
        except ImportError as exc:
            raise RuntimeError(
                "python-jobspy is not installed; install python-jobspy>=1.1.75"
            ) from exc
        scrape_fn = cast(Callable[..., Any], default_scrape_jobs)

    runtime = _resolve_linkedin_proxy_runtime(proxy_runtime)
    lease = await runtime.acquire_lease()

    location_label = "Singapore" if resolved_country == "SG" else "Hong Kong"
    kwargs: dict[str, Any] = {
        "site_name": ["linkedin"],
        "search_term": " ".join(str(keyword or "").split()) or None,
        "location": location_label,
        "results_wanted": max(1, int(results_wanted)),
        "offset": capped_offset,
        "linkedin_fetch_description": bool(linkedin_fetch_description),
    }
    if hours_old is not None:
        kwargs["hours_old"] = int(hours_old)
    if lease is not None:
        kwargs["proxies"] = [lease.proxy_url]

    try:
        raw_result = await run_worker_io(scrape_fn, **kwargs)
    except Exception as exc:
        await runtime.report_network_failure(stage="listing_page", lease=lease)
        raise RuntimeError(f"LinkedIn JobSpy request failed ({type(exc).__name__})") from None

    await runtime.report_success(stage="listing_page", lease=lease)
    return await run_worker_io(_normalize_jobspy_result, raw_result, resolved_country, function_code)


def _normalize_jobspy_result(
    raw_result: Any, resolved_country: str, function_code: str | None,
) -> list[dict[str, Any]]:
    records = jobspy_records(raw_result)
    normalized_fn = (
        strip_source_prefix(function_code, "linkedin").lower()
        if function_code
        else None
    )
    normalized_jobs: list[dict[str, Any]] = []
    for row in records:
        source_job_id = _extract_jobspy_numeric_id(row)
        title = jobspy_text(row.get("title"))
        if not source_job_id or not title:
            continue

        min_amount = jobspy_amount(row.get("min_amount"))
        max_amount = jobspy_amount(row.get("max_amount"))
        currency = jobspy_text(row.get("currency"))
        interval = jobspy_text(row.get("interval"))
        salary_range = jobspy_text(row.get("salary_range"))
        if salary_range is None and (min_amount is not None or max_amount is not None):
            prefix = f"{currency} " if currency else ""
            interval_suffix = f"/{interval}" if interval else ""
            if min_amount is not None and max_amount is not None:
                salary_range = (
                    f"{prefix}{min_amount} - {max_amount}{interval_suffix}"
                )
            else:
                bound = min_amount if min_amount is not None else max_amount
                salary_range = f"{prefix}{bound}{interval_suffix}"

        raw_job_fn = row.get("job_function")
        if not isinstance(raw_job_fn, list):
            raw_job_fn = jobspy_text(raw_job_fn)
        job_functions: list[str] = []
        if isinstance(raw_job_fn, str):
            job_functions = [
                part.strip()
                for part in re.split(r"\s*,\s*(?:and\s+)?|\s+and\s+", raw_job_fn)
                if part.strip()
            ]
        elif isinstance(raw_job_fn, list):
            job_functions = [text for item in raw_job_fn if (text := jobspy_text(item))]
        if not job_functions and normalized_fn:
            job_functions = [normalized_fn]

        is_remote = row.get("is_remote")
        workplace_type = jobspy_text(row.get("workplace_type"))
        if workplace_type is None and is_remote is True:
            workplace_type = "Remote"

        posted_raw = row.get("date_posted")
        isoformat_fn = getattr(posted_raw, "isoformat", None)
        posted_date = jobspy_text(
            isoformat_fn() if posted_raw is not None and callable(isoformat_fn) else posted_raw
        )
        canonical_url = f"{LINKEDIN_JOB_VIEW_BASE_URL}/{source_job_id}"

        normalized_jobs.append(
            {
                "source_site": "linkedin",
                "source_job_id": source_job_id,
                "source_url": canonical_url,
                "canonical_job_url": canonical_url,
                "title": title,
                "company_name": jobspy_text(row.get("company")),
                "company_slug": _extract_jobspy_company_slug(row),
                "location": jobspy_text(row.get("location")),
                "country_code": resolved_country,
                "posted_date": posted_date,
                "salary_range": salary_range,
                "description": jobspy_text(row.get("description")),
                "employment_type": jobspy_text(row.get("job_type")),
                "job_functions": job_functions,
                "workplace_type": workplace_type,
                "source_industry_label": jobspy_text(
                    row.get("company_industry")
                ),
            }
        )

    if records and not normalized_jobs:
        raise ValueError("LinkedIn JobSpy page contained no usable postings")
    return normalized_jobs
