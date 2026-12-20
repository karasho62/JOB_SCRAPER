"""Prefect 3 crawl flow and tasks for cookieless LinkedIn Jobs ingestion (Stage 5 Surface A)."""

from __future__ import annotations

import asyncio
import inspect
import logging
import random
import threading
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import Any, Literal, cast
from uuid import UUID

import httpx
from prefect import flow, task
from prefect.cache_policies import NO_CACHE
from prefect.context import FlowRunContext
from sqlalchemy import select

from app.config import settings
from app.crawl_cancellation import CrawlCancellationRequested
from app.database import SessionLocal, runtime_table_names
from app.models.canonical_employer import CompanyIndustry
from app.models.crawl_job_listing import CrawlJobListing
from app.models.linkedin_coverage import LinkedInKeywordEntry
from app.repositories.company_repository import CompanyRepository
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.repositories.job_repository import JobRepository
from app.scraper.http_clients import crawl_http_clients
from app.scraper.isolated_worker_pool import (
    IsolatedWorkerPoolCoordinator,
    run_worker_io,
    clamp_worker_count,
    discover_reusable_worker_profiles,
    strip_worker_profile_suffix,
)
from app.scraper.request_errors import crawl_error_message
from app.scraper.manual_action import (
    RESUMABLE_SESSION_CLASSIFICATIONS,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    ManualActionRequiredError,
    build_session_recovery_manual_action,
)
from app.scraper.proxy_rotation import SourceProxyRuntime
from app.search.meilisearch_service import (
    BatchedMeilisearchSyncBuffer,
    DEFAULT_BULK_MEILISEARCH_BATCH_SIZE,
    suppress_post_commit_meilisearch_sync,
    sync_job_id_best_effort,
)
from app.services.canonical_employer_service import (
    CanonicalEmployerService,
    map_source_industry_label_to_code,
)
from app.services.linkedin_keyword_catalog import (
    LinkedInKeywordCatalog,
    normalize_linkedin_keyword,
)
from app.services.scraper_pacing_settings_service import (
    ResolvedDetailPacing,
    ScraperPacingSettingsService,
    get_polite_listing_pacing,
    get_polite_pacing,
)
from app.sources.contracts import (
    build_linkedin_canonical_job,
    build_linkedin_company_data,
)
from app.sources.linkedin.constants import (
    GUEST_SEARCH_URL,
    LINKEDIN_JOB_VIEW_BASE_URL,
    LINKEDIN_STALLED_CONSECUTIVE_PAGES,
)
from app.sources.linkedin.parsers import (
    LinkedInDetailIdentityError,
    parse_linkedin_detail_html,
    parse_linkedin_search_cards,
)
from app.sources.linkedin.request import (
    LinkedInAccessBlockedError,
    build_linkedin_detail_url,
    build_linkedin_public_search_url,
    build_linkedin_search_params,
    fetch_linkedin_html_via_live_browser,
    fetch_linkedin_job_detail,
    fetch_linkedin_search_page,
    iter_linkedin_start_offsets,
    linkedin_guest_session,
    resolve_linkedin_browser_profile_path,
    resolve_linkedin_geo_id,
)
from app.sources.linkedin.retry import linkedin_retry_window, request_retry_window
from app.utils.source_identity import strip_source_prefix
from app.utils.time import utc_now
from app.workflows.crawl_flows import sync_meilisearch_task
from app.workflows.detail_backlog import (
    DetailWorkQueue,
    detail_snapshot_metrics_for_plan,
    frozen_detail_queue,
    mark_listing_detail_status,
    record_detail_progress,
    standalone_detail_queue,
)
from app.workflows.ingest_service import InvalidIngestPayloadError, JobIngestService
from app.workflows.linkedin_listing_progress import LinkedInListingProgress
from app.workflows.listing_checkpoint import (
    ListingCheckpoint,
    SettledPage,
    load_resume_state,
    stage_listing_page,
)

logger = logging.getLogger(__name__)


def _invoke_callable(task_obj: Any, *args: Any, **kwargs: Any) -> Any:
    """Call a Prefect task inside an active flow run, or its raw `.fn` outside Prefect."""
    if FlowRunContext.get() is not None:
        return task_obj(*args, **kwargs)
    raw_fn = getattr(task_obj, "fn", task_obj)
    return raw_fn(*args, **kwargs)


def _build_linkedin_meilisearch_sync_buffer(
    *,
    sync_meilisearch: bool,
    resolved_factory: Any,
) -> tuple[BatchedMeilisearchSyncBuffer | None, dict[str, Any]]:
    """Build a 25-item batching Meilisearch sync buffer routed through sync_meilisearch_task."""
    summary: dict[str, Any] = {"synced_count": 0, "job_ids": []}
    if not sync_meilisearch:
        return None, summary
    summary_lock = threading.Lock()

    def _flush_batch(_db: Any, batch: Sequence[UUID]) -> Any:
        batch_ids = [str(item) for item in batch]
        outcome = _invoke_callable(
            sync_meilisearch_task,
            batch_ids,
            session_factory=resolved_factory,
        )
        with summary_lock:
            if isinstance(outcome, dict):
                summary["synced_count"] += int(outcome.get("synced_count") or 0)
                summary["job_ids"].extend(list(outcome.get("job_ids") or ()))
            else:
                summary["synced_count"] += len(batch_ids)
                summary["job_ids"].extend(batch_ids)
        return outcome

    return (
        BatchedMeilisearchSyncBuffer(
            batch_size=DEFAULT_BULK_MEILISEARCH_BATCH_SIZE,
            session_factory=resolved_factory,
            sync_fn=_flush_batch,
            manages_own_session=True,
        ),
        summary,
    )


async def _invoke_async_task(task_obj: Any, *args: Any, **kwargs: Any) -> Any:
    result = _invoke_callable(task_obj, *args, **kwargs)
    if inspect.isawaitable(result):
        return await result
    return result


def _merge_listing_and_detail(
    listing_card: dict[str, Any] | None,
    detail: dict[str, Any],
) -> dict[str, Any]:
    if not listing_card:
        return dict(detail)
    merged = dict(listing_card)
    for key, value in detail.items():
        if (value is not None and value != "" and value != []) or key not in merged:
            merged[key] = value
    return merged


def _parse_optional_uuid(value: str | UUID | None) -> UUID | None:
    if value is None:
        return None
    if isinstance(value, UUID):
        return value
    raw = str(value).strip()
    if not raw:
        return None
    try:
        return UUID(raw)
    except ValueError:
        return None


def _is_cancelled(cancel_check: Callable[[], bool] | None) -> bool:
    if cancel_check is None:
        return False
    try:
        return bool(cancel_check())
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "LinkedIn cancellation check callback raised %s; continuing crawl loop",
            type(exc).__name__,
        )
        return False


def _resolve_linkedin_pacing(
    session_factory: Any,
    pacing_override: Mapping[str, float | int] | None,
    *,
    phase: Literal["detail", "listing"] = "detail",
) -> ResolvedDetailPacing:
    if pacing_override is not None:
        return ResolvedDetailPacing.from_payload(dict(pacing_override), phase=phase)
    db = session_factory()
    try:
        if "scraper_pacing_settings" in runtime_table_names(db):
            return ScraperPacingSettingsService(db).resolve("linkedin", phase=phase)
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Failed to resolve LinkedIn %s pacing settings (%s); using source defaults",
            phase,
            type(exc).__name__,
        )
    finally:
        db.close()
    default_cfg = (
        get_polite_listing_pacing("linkedin")
        if phase == "listing"
        else get_polite_pacing("linkedin")
    )
    return ResolvedDetailPacing.from_payload(default_cfg.model_dump(), phase=phase)


class _LinkedInPolitePacer:
    """Enforce polite interval + burst pacing between LinkedIn guest HTTP requests."""

    def __init__(
        self,
        *,
        config: ResolvedDetailPacing,
        enabled: bool,
        sleep_fn: Callable[[float], Any] | None = None,
        uniform_fn: Callable[[float, float], float] = random.uniform,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        self.config = config
        self.enabled = enabled
        self.sleep_fn = sleep_fn or asyncio.sleep
        self._custom_sleep = sleep_fn is not None
        self.uniform_fn = uniform_fn
        self.stop_event = stop_event
        self.request_count = 0

    async def before_request(
        self,
        *,
        cancel_check: Callable[[], bool] | None = None,
    ) -> bool:
        """Sleep politely before request N>0. Returns False if cancelled or stopped."""
        if _is_cancelled(cancel_check) or (
            self.stop_event is not None and self.stop_event.is_set()
        ):
            return False
        if self.enabled and self.request_count > 0:
            if (
                self.config.burst_size > 0
                and self.request_count % self.config.burst_size == 0
            ):
                delay = float(self.config.burst_pause_seconds)
            else:
                delay = float(
                    self.uniform_fn(
                        self.config.interval_min_seconds,
                        self.config.interval_max_seconds,
                    )
                )
            if delay > 0:
                if self.stop_event is not None and not self._custom_sleep:
                    remaining = delay
                    while remaining > 0:
                        if _is_cancelled(cancel_check) or self.stop_event.is_set():
                            return False
                        step = min(remaining, 0.25)
                        try:
                            await asyncio.wait_for(
                                self.stop_event.wait(),
                                timeout=step,
                            )
                            return False
                        except asyncio.TimeoutError:
                            remaining -= step
                else:
                    maybe_awaitable = self.sleep_fn(delay)
                    if inspect.isawaitable(maybe_awaitable):
                        await maybe_awaitable
        if _is_cancelled(cancel_check) or (
            self.stop_event is not None and self.stop_event.is_set()
        ):
            return False
        self.request_count += 1
        return True


def _build_linkedin_manual_action(
    *,
    stage: str,
    blocked_url: str,
    classification: str | None,
    resume_context: dict[str, Any],
    message: str | None = None,
    evidence: dict[str, Any] | None = None,
) -> ManualActionRequiredError:
    normalized_classification = str(classification or "content_anomaly").strip().lower()
    if normalized_classification not in RESUMABLE_SESSION_CLASSIFICATIONS:
        normalized_classification = "content_anomaly"
    raw_profile_path = (
        resume_context.get("browser_profile_path")
        or resolve_linkedin_browser_profile_path()
    )
    profile_path = strip_worker_profile_suffix(str(raw_profile_path or "")) or raw_profile_path
    enriched_context = {
        **resume_context,
        "browser_channel": settings.jobsdb_headed_browser_channel,
        "browser_profile_path": profile_path,
        "reuse_open_browser_supported": True,
    }
    if deadline := request_retry_window().resume_deadline():
        enriched_context["retry_after_utc"] = deadline
        evidence = {**(evidence or {}), "retry_after_utc": deadline}
    return build_session_recovery_manual_action(
        source_site="linkedin",
        stage=stage,
        blocked_url=blocked_url,
        classification=normalized_classification,
        resume_context=enriched_context,
        message=message,
        evidence=evidence,
    )


def _normalize_query_targets(
    *,
    query_targets: Sequence[Any] | None,
    function_codes: Sequence[str],
    country_codes: Sequence[str],
    time_range: str | None,
    keywords: Sequence[str],
) -> list[dict[str, Any]]:
    """Resolve an exact ordered target list without Cartesian expansion when query_targets is given."""
    if query_targets:
        normalized: list[dict[str, Any]] = []
        for raw_target in query_targets:
            if hasattr(raw_target, "parameter_payload"):
                params = dict(raw_target.parameter_payload)
                classification_id = getattr(raw_target, "classification_id", None)
            elif isinstance(raw_target, Mapping):
                nested = raw_target.get("parameters")
                if isinstance(nested, Mapping):
                    params = dict(nested)
                    classification_id = raw_target.get("classification_id")
                else:
                    params = dict(raw_target)
                    classification_id = raw_target.get("classification_id")
            else:
                continue

            func_code = str(params.get("function_code") or "").strip().lower() or None
            if func_code:
                func_code = strip_source_prefix(func_code, "linkedin").lower()
            resolved_country, resolved_geo = resolve_linkedin_geo_id(
                country_code=params.get("country_code") or "HK",
                geo_id=params.get("geo_id"),
            )
            kw_raw = str(params.get("keyword") or "").strip()
            keyword = " ".join(kw_raw.split()) or None
            norm_kw_raw = params.get("normalized_keyword")
            normalized_keyword = (
                normalize_linkedin_keyword(str(norm_kw_raw))
                if norm_kw_raw is not None and str(norm_kw_raw).strip()
                else (normalize_linkedin_keyword(keyword) if keyword else None)
            )
            resolved_classification_id = (
                str(classification_id).strip()
                if classification_id
                else (f"linkedin:{func_code}" if func_code else None)
            )
            target_time_range = params.get("time_range")
            if target_time_range is None:
                target_time_range = time_range
            normalized.append(
                {
                    "function_code": func_code,
                    "country_code": resolved_country,
                    "geo_id": resolved_geo,
                    "time_range": target_time_range,
                    "keyword": keyword,
                    "normalized_keyword": normalized_keyword,
                    "classification_id": resolved_classification_id,
                }
            )
        if normalized:
            return normalized

    normalized_keywords: tuple[str | None, ...] = (
        tuple(
            " ".join(str(term).split())
            for term in keywords
            if str(term or "").strip()
        )
        or (None,)
    )
    fallback_targets: list[dict[str, Any]] = []
    for country_code in country_codes:
        resolved_country, resolved_geo_id = resolve_linkedin_geo_id(
            country_code=country_code
        )
        for function_code in function_codes:
            clean_fn = (
                strip_source_prefix(str(function_code), "linkedin").lower()
                if function_code
                else None
            )
            for keyword in normalized_keywords:
                fallback_targets.append(
                    {
                        "function_code": clean_fn,
                        "country_code": resolved_country,
                        "geo_id": resolved_geo_id,
                        "time_range": time_range,
                        "keyword": keyword,
                        "normalized_keyword": (
                            normalize_linkedin_keyword(keyword) if keyword else None
                        ),
                        "classification_id": f"linkedin:{clean_fn}" if clean_fn else None,
                    }
                )
    return fallback_targets


def _record_keyword_evidence_best_effort(
    session_factory: Any, progress: LinkedInListingProgress, crawl_job_uuid: UUID | None,
) -> None:
    db = session_factory()
    try:
        updates = progress.updates()
        if not updates or LinkedInKeywordEntry.__tablename__ not in runtime_table_names(db):
            return
        if crawl_job_uuid is not None:
            job = CrawlJobRepository().lock_progress_row(db, crawl_job_uuid)
            if job.status != "running" or job.source_site != "linkedin":
                return
        LinkedInKeywordCatalog(db).record_completed_targets(updates)
        db.commit()
    except Exception as exc:  # noqa: BLE001
        db.rollback()
        logger.warning("Failed to record LinkedIn keyword evidence: %s", exc)
    finally:
        db.close()


def _linkedin_resume_rows(
    session_factory: Any, crawl_job_uuid: UUID, *, fetch_details: bool,
) -> tuple[dict[str, UUID], set[str], int]:
    """Keep the first rank, reusing pending IDs and skipping completed work."""
    with session_factory() as db:
        rows = db.execute(
            select(
                CrawlJobListing.source_job_id, CrawlJobListing.id, CrawlJobListing.listing_rank,
                CrawlJobListing.detail_status, CrawlJobListing.published_job_id,
            ).where(
                CrawlJobListing.crawl_job_id == crawl_job_uuid,
                CrawlJobListing.source_site == "linkedin",
            ).execution_options(yield_per=1000)
        )
        persisted = {}
        settled = set()
        last_rank = 0
        for source_id, listing_id, rank, status, published_id in rows:
            persisted[source_id] = listing_id
            last_rank = max(last_rank, rank or 0)
            if status in {"completed", "terminal_unavailable", "identity_conflict"} or (
                not fetch_details and published_id is not None
            ):
                settled.add(source_id)
        return persisted, settled, last_rank


def _stage_linkedin_page(
    session_factory: Any,
    *,
    crawl_job_uuid: UUID,
    cards: list[dict[str, Any]],
    classification_id: str | None,
    listing_page: int,
    first_rank: int,
    persisted_sources: dict[str, UUID],
    pages_processed: int,
    cards_seen: int,
) -> dict[str, UUID]:
    rows = []
    for rank, card in enumerate(cards, start=first_rank):
        source_job_id = str(card["source_job_id"]).strip()
        rows.append({
            "source_job_id": source_job_id,
            "source_url": str(card.get("source_url") or card.get("canonical_job_url") or "").strip()
            or f"{LINKEDIN_JOB_VIEW_BASE_URL}/{source_job_id}",
            "source_classification_id": classification_id,
            "source_classification_name": None,
            "listing_page": listing_page,
            "listing_rank": rank,
            "listing_payload": dict(card),
        })
    return stage_listing_page(
        session_factory, crawl_job_uuid=crawl_job_uuid, source_site="linkedin",
        rows=rows, known_ids=persisted_sources, pages_processed=pages_processed, cards_seen=cards_seen,
    )


def _load_existing_linkedin_source_job_ids(
    session_factory: Any,
    source_job_ids: Sequence[str],
) -> set[str]:
    """Return source_job_ids already published in the jobs table for LinkedIn."""
    normalized_ids = [
        str(item or "").strip() for item in source_job_ids if str(item or "").strip()
    ]
    if not normalized_ids:
        return set()
    db = session_factory()
    try:
        if "jobs" not in runtime_table_names(db):
            return set()
        return JobRepository().published_source_ids(
            db, source_site="linkedin", source_job_ids=normalized_ids,
        )
    finally:
        db.close()


@task(name="fetch-linkedin-search-page-task", retries=0, cache_policy=NO_CACHE)
async def fetch_linkedin_search_page_task(
    *,
    function_code: str | None = None,
    country_code: str = "HK",
    geo_id: str | None = None,
    time_range: str | None = None,
    keyword: str | None = None,
    start: int = 0,
    proxy_runtime: SourceProxyRuntime | None = None,
    client_factory: Any = None,
    max_attempts: int = 3,
    use_live_browser: bool = False,
    cdp_fetcher: Callable[..., Any] | None = None,
    browser_profile_path: str | None = None,
) -> dict[str, Any]:
    """Fetch one cookieless LinkedIn guest search page over standard httpx + rotating proxy or live CDP browser."""

    if use_live_browser:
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
        if cdp_fetcher is not None:
            fetch_result = cdp_fetcher(GUEST_SEARCH_URL, kind="search", params=params)
            if inspect.isawaitable(fetch_result):
                fetch_result = await fetch_result
        else:
            fetch_result = await fetch_linkedin_html_via_live_browser(
                GUEST_SEARCH_URL,
                kind="search",
                params=params,
                profile_path=browser_profile_path,
            )
        cards = await run_worker_io(
            parse_linkedin_search_cards, fetch_result.html, country_code=resolved_country,
        )
        if function_code:
            normalized_fn = strip_source_prefix(function_code, "linkedin").lower()
            for card in cards:
                card["query_function_code"] = normalized_fn
    else:
        cards, fetch_result = await fetch_linkedin_search_page(
            function_code=function_code,
            country_code=country_code,
            geo_id=geo_id,
            time_range=time_range,
            keyword=keyword,
            start=start,
            proxy_runtime=proxy_runtime,
            client_factory=client_factory,
            max_attempts=max_attempts,
        )
    return {
        "cards": cards,
        "start": fetch_result.params.get("start", start),
        "attempts": fetch_result.attempts,
        "quarantined_leases": list(fetch_result.quarantined_leases),
        "url": fetch_result.url,
    }


@task(name="fetch-linkedin-job-detail-task", retries=0, cache_policy=NO_CACHE)
async def fetch_linkedin_job_detail_task(
    source_job_id: str | int,
    *,
    country_code: str = "HK",
    listing_card: dict[str, Any] | None = None,
    proxy_runtime: SourceProxyRuntime | None = None,
    client_factory: Any = None,
    max_attempts: int = 3,
    use_live_browser: bool = False,
    cdp_fetcher: Callable[..., Any] | None = None,
    browser_profile_path: str | None = None,
) -> dict[str, Any]:
    """Fetch one cookieless LinkedIn guest jobPosting detail page and merge listing context."""

    if use_live_browser:
        resolved_country, _ = resolve_linkedin_geo_id(country_code=country_code)
        detail_url = build_linkedin_detail_url(source_job_id)
        if cdp_fetcher is not None:
            fetch_result = cdp_fetcher(detail_url, kind="detail", params=None)
            if inspect.isawaitable(fetch_result):
                fetch_result = await fetch_result
        else:
            fetch_result = await fetch_linkedin_html_via_live_browser(
                detail_url,
                kind="detail",
                profile_path=browser_profile_path,
            )
        detail = await run_worker_io(
            parse_linkedin_detail_html, fetch_result.html,
            source_job_id=source_job_id, response_url=fetch_result.url,
            country_code=resolved_country,
        )
    else:
        detail, fetch_result = await fetch_linkedin_job_detail(
            source_job_id,
            country_code=country_code,
            proxy_runtime=proxy_runtime,
            client_factory=client_factory,
            max_attempts=max_attempts,
        )
    expected = strip_source_prefix(str(source_job_id), "linkedin")
    if str(detail.get("source_job_id") or "") != expected:
        raise LinkedInDetailIdentityError("LinkedIn detail posting ID differs from the requested job")
    merged = _merge_listing_and_detail(listing_card, detail)
    return {
        "detail": merged,
        "attempts": fetch_result.attempts,
        "quarantined_leases": list(fetch_result.quarantined_leases),
        "url": fetch_result.url,
    }


def _can_retry_ingest(_task, _run, state) -> bool:
    """Replaying the same input cannot resolve a rejected identity or lost owner."""
    return not isinstance(state.data, (InvalidIngestPayloadError, CrawlCancellationRequested))


@task(
    name="ingest-linkedin-job-task", retries=2, retry_delay_seconds=5,
    cache_policy=NO_CACHE, retry_condition_fn=_can_retry_ingest,
)
def ingest_linkedin_job_task(
    parsed_job: dict[str, Any],
    *,
    crawl_job_id: str | None = None,
    listing_id: str | None = None,
    complete_listing_ids: Sequence[str] = (),
    attempt_started_at: datetime | None = None,
    session_factory: Any = None,
    sync_meilisearch: bool = True,
) -> dict[str, Any]:
    """Persist one LinkedIn job via JobIngestService + CanonicalEmployerService + Meilisearch sync."""

    resolved_factory = session_factory or SessionLocal
    canonical_job = build_linkedin_canonical_job(parsed_job)
    company_data = build_linkedin_company_data(canonical_job)
    source_industry_label = company_data.get("industry")

    db = resolved_factory()
    meilisearch_synced = False
    try:
        with suppress_post_commit_meilisearch_sync(db):
            company_repo = CompanyRepository()
            company, _company_action = company_repo.upsert_company(
                db,
                company_data,
                auto_commit=False,
            )
            if source_industry_label and not company.industry:
                company.industry = source_industry_label
                db.flush()

            employer_service = CanonicalEmployerService(db)
            employer = employer_service.resolve_or_create(company, auto_commit=False)
            if employer is not None and source_industry_label:
                detected_kind = employer_service.detect_kind(
                    company.name,
                    source_industry_label,
                )
                mapped_code = map_source_industry_label_to_code(
                    source_industry_label,
                    employer_kind=detected_kind,
                )
                seeded_code = (
                    mapped_code
                    if mapped_code is not None
                    and db.get(CompanyIndustry, mapped_code) is not None
                    else None
                )
                update_kwargs: dict[str, Any] = {}
                if (
                    not employer.employer_kind_override_by_operator
                    and employer.employer_kind != "agency"
                    and detected_kind == "agency"
                ):
                    update_kwargs["employer_kind"] = "agency"
                if (
                    not employer.industry_override_by_operator
                    and employer.primary_industry_code is None
                    and seeded_code is not None
                ):
                    update_kwargs["primary_industry_code"] = seeded_code
                if update_kwargs and isinstance(employer.id, UUID):
                    employer, _ = employer_service.update_classification(
                        company_id_or_canonical_id=employer.id,
                        operator_override=False,
                        trigger_search_sync=False,
                        auto_commit=False,
                        **update_kwargs,
                    )

            ingest_service = JobIngestService(session_factory=resolved_factory)
            result = ingest_service.ingest_canonical_job(
                db,
                canonical_job.to_dict(),
                prepared_company=company,
                crawl_job_id=crawl_job_id,
                listing_id=listing_id,
                complete_listing_ids=complete_listing_ids,
                attempt_started_at=attempt_started_at,
                detail_payload=parsed_job,
                sync_meilisearch=False,
                auto_commit=False,
                emitted_by="prefect-linkedin-ingest-task",
            )
            # Read ORM values while the objects are loaded, before commit expiry.
            company_key = company.company_id
            employer_id = str(employer.id) if employer is not None else None
            industry_code = employer.primary_industry_code if employer is not None else None
            employer_kind = employer.employer_kind if employer is not None else None
            db.commit()

        if sync_meilisearch:
            meilisearch_synced = bool(sync_job_id_best_effort(db, result.job_id))

        return {
            "action": result.action,
            "job_id": result.job_id,
            "compat_job_id": f"linkedin:{result.source_job_id}",
            "company_id": result.company_id,
            "compat_company_id": company_key,
            "canonical_employer_id": employer_id,
            "primary_industry_code": industry_code,
            "employer_kind": employer_kind,
            "source_site": result.source_site,
            "source_job_id": result.source_job_id,
            "country_code": canonical_job.raw_data.get("country_code"),
            "meilisearch_synced": meilisearch_synced,
        }
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def _ingest_and_queue_search(
    job_payload: dict[str, Any],
    *,
    sync_buffer: BatchedMeilisearchSyncBuffer | None,
    **kwargs: Any,
) -> dict[str, Any]:
    # Join one owned operation on cancellation. A committed job must enter the
    # buffer before the pool's final flush even if the caller was cancelled.
    outcome = _invoke_callable(
        ingest_linkedin_job_task, job_payload, sync_meilisearch=False, **kwargs
    )
    if sync_buffer is not None:
        sync_buffer.add(outcome["job_id"])
    return cast(dict[str, Any], outcome)


def _linkedin_detail_item(row: CrawlJobListing, ids: tuple[UUID, ...]) -> dict[str, Any]:
    return {
        "listing_id": row.id,
        "listing_ids": tuple(str(lid) for lid in ids),
        "source_job_id": (row.source_job_id or "").strip(),
        "country_code": str((row.listing_payload or {}).get("country_code") or "HK").strip().upper() or "HK",
        "listing_card": dict(row.listing_payload or {}),
    }


def _linkedin_detail_candidates(
    session_factory: Any, crawl_job_uuid: UUID | None, detail_runtime_plan: Any | None,
    resume_state: dict[str, Any],
) -> DetailWorkQueue:
    if detail_runtime_plan is not None:
        return frozen_detail_queue(
            session_factory, source_site="linkedin", plan=detail_runtime_plan,
            crawl_job_uuid=crawl_job_uuid, to_item=_linkedin_detail_item,
        )

    return standalone_detail_queue(
        session_factory, source_site="linkedin", crawl_job_uuid=crawl_job_uuid,
        to_item=_linkedin_detail_item, resume_job_id=str(resume_state.get("source_job_id") or "").strip(),
    )


async def _linkedin_worker_profiles(
    count: int, *, use_live_browser: bool, profile_path: str | None
) -> list[str | None]:
    if use_live_browser and profile_path and count > 1:
        profiles = await run_worker_io(
            discover_reusable_worker_profiles, profile_path, requested_workers=count
        )
        return list(profiles) or [profile_path]
    return [profile_path] * count


async def _run_linkedin_detail_phase(
    *,
    crawl_job_id: str | None,
    crawl_job_uuid: UUID | None,
    resolved_factory: Any,
    proxy_runtime: SourceProxyRuntime | None,
    client_factory: Any,
    max_attempts: int,
    sync_meilisearch: bool,
    pacer: _LinkedInPolitePacer,
    cancel_check: Callable[[], bool] | None,
    should_emit_manual_action: bool,
    use_live_browser: bool,
    cdp_fetcher: Callable[..., Any] | None,
    browser_profile_path: str | None,
    resume_state: dict[str, Any],
    detail_runtime_plan: Any | None = None,
    concurrency: int = 1,
    pacing_config: ResolvedDetailPacing | None = None,
    pacing_enabled: bool = True,
    sleep_fn: Callable[[float], Any] | None = None,
) -> dict[str, Any]:
    """Claim and fetch pending LinkedIn CrawlJobListing rows for detail-phase runs."""
    ingested_job_ids: list[str] = []
    sync_buffer, sync_summary = _build_linkedin_meilisearch_sync_buffer(
        sync_meilisearch=sync_meilisearch,
        resolved_factory=resolved_factory,
    )
    quarantined_leases: list[str] = []
    failed_items: list[dict[str, Any]] = []
    jobs_created = 0
    jobs_updated = 0
    jobs_skipped = 0
    listings_processed = 0

    candidates = await run_worker_io(
        _linkedin_detail_candidates, resolved_factory, crawl_job_uuid, detail_runtime_plan, resume_state
    )
    coordinator = IsolatedWorkerPoolCoordinator()

    async def _process_one_candidate(
        candidate: dict[str, Any],
        *,
        worker_pacer: _LinkedInPolitePacer,
        worker_profile_path: str | None,
        coordinator: IsolatedWorkerPoolCoordinator,
    ) -> bool:
        nonlocal jobs_created, jobs_updated, jobs_skipped, listings_processed
        listing_id = candidate["listing_id"]
        source_job_id = candidate["source_job_id"]
        country_code = candidate["country_code"]

        if coordinator.should_stop() or not await worker_pacer.before_request():
            return False

        async def mark(status: str, error: Exception | None = None) -> None:
            if crawl_job_uuid is not None:
                await run_worker_io(
                    mark_listing_detail_status,
                    resolved_factory,
                    listing_ids=candidate["listing_ids"],
                    status=status,
                    crawl_job_uuid=crawl_job_uuid,
                    count_attempt=status == "running",
                    error_message=crawl_error_message(error) if error is not None else None,
                )

        await mark("running")
        blocked_url = f"{LINKEDIN_JOB_VIEW_BASE_URL}/{source_job_id}/"
        try:
            detail_outcome = await _invoke_async_task(
                fetch_linkedin_job_detail_task,
                source_job_id,
                country_code=country_code,
                listing_card=candidate["listing_card"],
                proxy_runtime=proxy_runtime,
                client_factory=client_factory,
                max_attempts=max_attempts,
                use_live_browser=use_live_browser,
                cdp_fetcher=cdp_fetcher,
                browser_profile_path=worker_profile_path,
            )
        except LinkedInDetailIdentityError as exc:
            await mark("failed", exc)
            failed_items.append({
                "source_job_id": source_job_id, "error_type": type(exc).__name__, "reason": crawl_error_message(exc),
            })
            jobs_skipped += 1
            return True
        except LinkedInAccessBlockedError as exc:
            quarantined_leases.extend(exc.quarantined_leases)
            await mark("manual_action_required", exc)
            if should_emit_manual_action:
                manual_exc = _build_linkedin_manual_action(
                    stage="linkedin_detail",
                    blocked_url=blocked_url,
                    classification=exc.evidence.classification,
                    resume_context={
                        "crawl_phase": "detail",
                        "source_job_id": source_job_id,
                        "listing_id": str(listing_id),
                        "browser_profile_path": browser_profile_path,
                    },
                    evidence={
                        "reason": exc.evidence.reason,
                        "status_code": exc.evidence.status_code,
                        "attempts": exc.attempts,
                    },
                )
                coordinator.signal_manual_action(manual_exc)
                return False
            failed_items.append(
                {
                    "source_job_id": source_job_id,
                    "error_type": type(exc).__name__,
                    "reason": exc.evidence.reason,
                }
            )
            jobs_skipped += 1
            return True
        except RuntimeError as exc:
            if "reuse_open_browser_unavailable" in str(exc):
                await mark("manual_action_required", exc)
                manual_exc = _build_linkedin_manual_action(
                    stage="reuse_open_browser_unavailable",
                    blocked_url=blocked_url,
                    classification="waf_challenge",
                    resume_context={
                        "crawl_phase": "detail",
                        "source_job_id": source_job_id,
                        "listing_id": str(listing_id),
                        "browser_profile_path": browser_profile_path,
                    },
                    message=(
                        "No reusable LinkedIn verification browser session is available. "
                        "Open the verification browser again or choose Fresh Profile."
                    ),
                )
                coordinator.signal_manual_action(manual_exc)
                return False
            raise
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code if exc.response is not None else None
            outcome_status = (
                "terminal_unavailable" if status_code in {404, 410} else "failed"
            )
            await mark(outcome_status, exc)
            failed_items.append(
                {
                    "source_job_id": source_job_id,
                    "error_type": "HTTPStatusError",
                    "status_code": status_code,
                }
            )
            jobs_skipped += 1
            return True

        # Graceful save: once detail payload was fetched, finish ingest + mark_detail_completed.
        quarantined_leases.extend(detail_outcome.get("quarantined_leases") or ())
        job_payload = detail_outcome["detail"]
        try:
            ingest_outcome = await run_worker_io(
                _ingest_and_queue_search,
                job_payload,
                crawl_job_id=crawl_job_id,
                listing_id=str(listing_id),
                complete_listing_ids=candidate["listing_ids"],
                session_factory=resolved_factory,
                sync_buffer=sync_buffer,
            )
        except InvalidIngestPayloadError as exc:
            await mark("failed", exc)
            failed_items.append(
                {
                    "source_job_id": source_job_id,
                    "error_type": "InvalidIngestPayloadError",
                    "reason": crawl_error_message(exc),
                }
            )
            jobs_skipped += 1
            return True

        listings_processed += 1
        ingested_job_ids.append(ingest_outcome["job_id"])
        action = ingest_outcome["action"]
        if action == "created":
            jobs_created += 1
        elif action == "updated":
            jobs_updated += 1
        else:
            jobs_skipped += 1

        return True

    worker_count = min(clamp_worker_count(concurrency), candidates.target_count)
    profiles = await _linkedin_worker_profiles(
        worker_count, use_live_browser=use_live_browser, profile_path=browser_profile_path
    )

    async def worker(index: int) -> None:
        if not await coordinator.wait_stagger(index, sleep_fn=sleep_fn):
            return
        worker_pacer = _LinkedInPolitePacer(
            config=pacing_config or pacer.config, enabled=pacing_enabled,
            sleep_fn=sleep_fn, stop_event=coordinator.stop_event,
        )
        async with linkedin_guest_session():
            while not coordinator.should_stop():
                candidate = await candidates.take()
                if candidate is None or coordinator.should_stop() or not await _process_one_candidate(
                    candidate, worker_pacer=worker_pacer, worker_profile_path=profiles[index - 1],
                    coordinator=coordinator,
                ):
                    return

    try:
        with linkedin_retry_window(), crawl_http_clients():
            request_retry_window().restore_deadline(resume_state.get("retry_after_utc"))
            await coordinator.run_workers(worker, len(profiles), cancel_check=cancel_check)
    finally:
        if sync_buffer is not None:
            await run_worker_io(sync_buffer.flush)
    metrics = (
        await run_worker_io(detail_snapshot_metrics_for_plan, resolved_factory, detail_runtime_plan)
        if detail_runtime_plan is not None else {}
    )
    if "detail_run_completed" in metrics:
        # The LinkedIn summary also counts unpublishable targets as skipped.
        metrics["jobs_skipped"] = max(
            jobs_skipped,
            metrics.get("jobs_skipped", 0) + metrics["detail_run_failed"]
            + metrics["detail_run_terminal_unavailable"],
        )
    if coordinator.first_manual_action is not None:
        if metrics:
            await run_worker_io(
                record_detail_progress, resolved_factory,
                crawl_job_uuid=crawl_job_uuid, metrics_patch=metrics,
            )
        raise coordinator.first_manual_action
    return {
        "status": "cancelled" if coordinator.cancelled else "completed",
        "source_site": "linkedin",
        "crawl_phase": "detail",
        "targets_run": listings_processed,
        "stalled_targets": [],
        "blocked_targets": [],
        "failed_items": failed_items,
        "pages_fetched": 0,
        "cards_seen": candidates.loaded_count,
        "ingested_job_ids": ingested_job_ids,
        "jobs_created": jobs_created,
        "jobs_updated": jobs_updated,
        "jobs_skipped": jobs_skipped,
        "quarantined_leases": quarantined_leases,
        "meilisearch_sync": sync_summary,
        **metrics,
    }


@flow(name="linkedin-jobs-crawl-flow", log_prints=True)
async def linkedin_jobs_crawl_flow(
    *,
    function_codes: Sequence[str] = ("it",),
    country_codes: Sequence[str] = ("HK",),
    time_range: str | None = "7d",
    keywords: Sequence[str] = (),
    max_pages: int = 3,
    fetch_details: bool = True,
    crawl_job_id: str | None = None,
    proxy_runtime: SourceProxyRuntime | None = None,
    client_factory: Any = None,
    session_factory: Any = None,
    sync_meilisearch: bool = True,
    max_attempts: int = 3,
    max_consecutive_stalled_pages: int = LINKEDIN_STALLED_CONSECUTIVE_PAGES,
    duplicate_ratio_threshold: float = 0.95,
    query_targets: Sequence[Any] | None = None,
    run_page_cap: int | None = None,
    crawl_phase: str = "listing",
    cancel_check: Callable[[], bool] | None = None,
    resume_context: Any | None = None,
    detail_pacing: Mapping[str, float | int] | None = None,
    listing_pacing: Mapping[str, float | int] | None = None,
    detail_concurrency: int | None = None,
    listing_concurrency: int | None = None,
    enforce_pacing: bool | None = None,
    sleep_fn: Callable[[float], Any] | None = None,
    emit_manual_action_on_block: bool | None = None,
    cdp_fetcher: Callable[..., Any] | None = None,
    detail_runtime_plan: Any | None = None,
    skip_existing: bool = True,
) -> dict[str, Any]:
    """Run cookieless LinkedIn Jobs collection for HK/SG f_F targets with HITL & polite pacing."""

    resolved_factory = session_factory or SessionLocal
    crawl_job_uuid = _parse_optional_uuid(crawl_job_id)
    normalized_phase = str(crawl_phase or "listing").strip().lower() or "listing"
    resume_state = await run_worker_io(
        load_resume_state, resolved_factory, crawl_job_uuid, resume_context, "linkedin", normalized_phase
    ) if resume_context is not None else {}
    resume_strategy = str(
        resume_state.get("resume_strategy") or resume_state.get("strategy") or ""
    ).strip().lower()
    use_live_browser = resume_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER
    browser_profile_path = (
        resume_state.get("browser_profile_path")
        or resolve_linkedin_browser_profile_path()
    )
    should_emit_manual_action = (
        bool(crawl_job_id)
        if emit_manual_action_on_block is None
        else bool(emit_manual_action_on_block)
    )

    if detail_runtime_plan is not None:
        detail_pacing = getattr(detail_runtime_plan, "detail_pacing", None) or detail_pacing
        detail_concurrency = getattr(detail_runtime_plan, "detail_concurrency", None) or detail_concurrency
    detail_pacing_config = await run_worker_io(
        _resolve_linkedin_pacing, resolved_factory, detail_pacing, phase="detail"
    )
    if enforce_pacing is not None:
        pacing_enabled = bool(enforce_pacing)
    elif sleep_fn is not None:
        pacing_enabled = True
    elif client_factory is not None and crawl_job_id is None:
        # Keep mocked-HTTP standalone unit tests fast unless explicitly opted in.
        pacing_enabled = False
    else:
        pacing_enabled = True
    detail_pacer = _LinkedInPolitePacer(
        config=detail_pacing_config,
        enabled=pacing_enabled,
        sleep_fn=sleep_fn,
    )
    if normalized_phase == "detail" or (listing_pacing is None and detail_pacing is not None):
        # Preserve single-override caller/test behavior when only detail_pacing is supplied.
        listing_pacing_config = detail_pacing_config
    else:
        listing_pacing_config = await run_worker_io(
            _resolve_linkedin_pacing, resolved_factory, listing_pacing, phase="listing"
        )

    resolved_detail_concurrency = clamp_worker_count(
        detail_concurrency
        if detail_concurrency is not None
        else getattr(detail_runtime_plan, "detail_concurrency", None)
        or detail_pacing_config.concurrency,
        default=1,
    )
    resolved_listing_concurrency = clamp_worker_count(
        listing_concurrency
        if listing_concurrency is not None
        else listing_pacing_config.concurrency,
        default=1,
    )

    if normalized_phase == "detail":
        return await _run_linkedin_detail_phase(
            crawl_job_id=crawl_job_id,
            crawl_job_uuid=crawl_job_uuid,
            resolved_factory=resolved_factory,
            proxy_runtime=proxy_runtime,
            client_factory=client_factory,
            max_attempts=max_attempts,
            sync_meilisearch=sync_meilisearch,
            pacer=detail_pacer,
            cancel_check=cancel_check,
            should_emit_manual_action=should_emit_manual_action,
            use_live_browser=use_live_browser,
            cdp_fetcher=cdp_fetcher,
            browser_profile_path=browser_profile_path,
            resume_state=resume_state,
            detail_runtime_plan=detail_runtime_plan,
            concurrency=resolved_detail_concurrency,
            pacing_config=detail_pacing_config,
            pacing_enabled=pacing_enabled,
            sleep_fn=sleep_fn,
        )

    targets = _normalize_query_targets(
        query_targets=query_targets,
        function_codes=function_codes,
        country_codes=country_codes,
        time_range=time_range,
        keywords=keywords,
    )
    offsets = iter_linkedin_start_offsets(max_pages=max_pages)
    page_budget = (
        max(1, int(run_page_cap))
        if run_page_cap is not None
        else None
    )

    raw_resume_offset = resume_state.get("start_offset")
    resume_start_offset = (
        int(raw_resume_offset) if raw_resume_offset is not None else None
    )
    checkpoint = ListingCheckpoint.restore(
        resume_state, targets=len(targets), depth=len(offsets),
        concurrency=resolved_listing_concurrency,
        legacy_page=offsets.index(resume_start_offset) + 1 if resume_start_offset in offsets else 1,
    )
    progress = LinkedInListingProgress(targets)
    journal = bool(crawl_job_uuid and resume_state.get("manual_action_event_sequence"))
    if resume_state:
        await run_worker_io(
            progress.restore, resolved_factory, crawl_job_uuid, checkpoint,
            resume_state.get("listing_checkpoint") or {},
            max_consecutive_stalled_pages=max_consecutive_stalled_pages,
            duplicate_ratio_threshold=duplicate_ratio_threshold,
        )
    if crawl_job_uuid and "_listing_recovery_origin" in resume_state:
        def replay_page(delta: SettledPage, at) -> None:
            index = delta.target
            if delta.unavailable:
                checkpoint.skip_target(index)
            elif not delta.ids:
                checkpoint.complete_page(index, delta.page, 0, finished=True)
            else:
                progress.tracker(
                    index, max_consecutive_stalled_pages=max_consecutive_stalled_pages,
                    duplicate_ratio_threshold=duplicate_ratio_threshold,
                )
                decision = progress.settle(index, delta.ids)
                checkpoint.complete_page(
                    index, delta.page, len(delta.ids),
                    finished=decision.is_stalled or delta.page == len(offsets),
                )
            if index not in checkpoint.active:
                progress.close(index, completed=not delta.unavailable, finished_at=at)

        await run_worker_io(
            checkpoint.replay, resolved_factory, crawl_job_uuid, resume_state,
            source="linkedin", targets=len(targets), depth=len(offsets), cap=page_budget,
            settle=replay_page,
        )
        for active_target in checkpoint.active:
            progress.tracker(
                active_target, max_consecutive_stalled_pages=max_consecutive_stalled_pages,
                duplicate_ratio_threshold=duplicate_ratio_threshold,
            )

    async def record_page(index: int, page: int, ids: list[str], *, unavailable: bool = False) -> None:
        if journal and crawl_job_uuid:
            delta = SettledPage(source="linkedin", target=index, page=page, ids=ids, unavailable=unavailable)
            await run_worker_io(delta.save, resolved_factory, crawl_job_uuid)

    ingested_job_ids: list[str] = []
    flow_sync_buffer, sync_summary = _build_linkedin_meilisearch_sync_buffer(
        sync_meilisearch=sync_meilisearch,
        resolved_factory=resolved_factory,
    )
    quarantined_leases: list[str] = []
    stalled_targets: list[dict[str, Any]] = []
    blocked_targets: list[dict[str, Any]] = []
    failed_items: list[dict[str, Any]] = []
    targets_run = 0
    pages_fetched = checkpoint.pages_completed
    cards_seen = checkpoint.cards_seen
    jobs_created = 0
    jobs_updated = 0
    jobs_skipped = 0
    coordinator = IsolatedWorkerPoolCoordinator()
    progress_lock = asyncio.Lock()
    page_requests = checkpoint.requests_settled
    page_cap_reached = False
    persisted_sources: dict[str, UUID] = {}
    staged_sources: set[str] = set()
    last_rank = 0
    if resume_state and crawl_job_uuid is not None:
        persisted_sources, staged_sources, last_rank = await run_worker_io(
            _linkedin_resume_rows, resolved_factory, crawl_job_uuid, fetch_details=fetch_details,
        )

    async def commit_page(selected_cards, classification_id, page_index, card_count):
        nonlocal pages_fetched, cards_seen, last_rank
        async with progress_lock:
            if crawl_job_uuid is not None:
                new_cards = [
                    card for card in selected_cards
                    if card["source_job_id"] not in persisted_sources
                ]
                staged_ids = await run_worker_io(
                    _stage_linkedin_page,
                    resolved_factory,
                    crawl_job_uuid=crawl_job_uuid,
                    cards=new_cards,
                    classification_id=classification_id,
                    listing_page=page_index,
                    first_rank=last_rank + 1,
                    persisted_sources=persisted_sources,
                    pages_processed=pages_fetched + 1,
                    cards_seen=cards_seen + card_count,
                )
                persisted_sources.update(staged_ids)
                last_rank += len(staged_ids)
            pages_fetched += 1
            cards_seen += card_count

    async def settle_inline_failure(
        listing_id: UUID | None, started_at: datetime | None, status: str, message: str,
    ) -> None:
        if listing_id is None or crawl_job_uuid is None or started_at is None:
            return
        await run_worker_io(
            mark_listing_detail_status, resolved_factory,
            listing_ids=(listing_id,), crawl_job_uuid=crawl_job_uuid,
            status=status, error_message=message, attempt_started_at=started_at,
        )

    async def _run_one_listing_target(
        target_idx: int,
        target: dict[str, Any],
        *,
        worker_listing_pacer: _LinkedInPolitePacer,
        worker_detail_pacer: _LinkedInPolitePacer,
        worker_profile_path: str | None,
        coordinator: IsolatedWorkerPoolCoordinator,
    ) -> None:
        nonlocal targets_run, jobs_created, jobs_updated
        nonlocal jobs_skipped, page_requests, page_cap_reached

        if coordinator.should_stop():
            return
        if page_budget is not None and page_requests >= page_budget:
            page_cap_reached = True
            return

        resolved_country = target["country_code"]
        resolved_geo_id = target["geo_id"]
        function_code = target["function_code"]
        keyword = target["keyword"]
        target_time_range = target["time_range"]
        classification_id = target["classification_id"]

        targets_run += 1
        tracker = progress.tracker(
            target_idx, max_consecutive_stalled_pages=max_consecutive_stalled_pages,
            duplicate_ratio_threshold=duplicate_ratio_threshold,
        )
        target_aborted = False

        start_page = checkpoint.claim(target_idx)
        for page_index, offset in enumerate(offsets, start=1):
            if page_index < start_page:
                continue
            if coordinator.should_stop():
                target_aborted = True
                break
            if page_budget is not None and page_requests >= page_budget:
                page_cap_reached = True
                target_aborted = True
                break

            if not await worker_listing_pacer.before_request():
                target_aborted = True
                break
            if coordinator.should_stop():
                target_aborted = True
                break

            # Reserve before yielding to transport. A completed-page counter
            # alone lets simultaneous requests exceed the reviewed cap.
            if page_budget is not None and page_requests >= page_budget:
                page_cap_reached = True
                target_aborted = True
                break
            page_requests += 1
            public_search_url = build_linkedin_public_search_url(
                function_code=function_code,
                country_code=resolved_country,
                geo_id=resolved_geo_id,
                time_range=target_time_range,
                keyword=keyword,
            )
            try:
                search_outcome = await _invoke_async_task(
                    fetch_linkedin_search_page_task,
                    function_code=function_code,
                    country_code=resolved_country,
                    geo_id=resolved_geo_id,
                    time_range=target_time_range,
                    keyword=keyword,
                    start=offset,
                    proxy_runtime=proxy_runtime,
                    client_factory=client_factory,
                    max_attempts=max_attempts,
                    use_live_browser=use_live_browser,
                    cdp_fetcher=cdp_fetcher,
                    browser_profile_path=worker_profile_path,
                )
            except LinkedInAccessBlockedError as exc:
                quarantined_leases.extend(exc.quarantined_leases)
                if should_emit_manual_action:
                    manual_exc = _build_linkedin_manual_action(
                        stage="linkedin_listing",
                        blocked_url=public_search_url,
                        classification=exc.evidence.classification,
                        resume_context={
                            "crawl_phase": "listing",
                            "target_index": target_idx,
                            "start_offset": offset,
                            "function_code": function_code,
                            "country_code": resolved_country,
                            "keyword": keyword,
                            "browser_profile_path": browser_profile_path,
                        },
                        evidence={
                            "reason": exc.evidence.reason,
                            "status_code": exc.evidence.status_code,
                            "attempts": exc.attempts,
                        },
                    )
                    coordinator.signal_manual_action(manual_exc)
                    target_aborted = True
                    break
                checkpoint.skip_target(target_idx)
                blocked_targets.append(
                    {
                        "country_code": resolved_country,
                        "function_code": function_code,
                        "keyword": keyword,
                        "offset": offset,
                        "classification": exc.evidence.classification,
                        "reason": exc.evidence.reason,
                    }
                )
                target_aborted = True
                break
            except RuntimeError as exc:
                if "reuse_open_browser_unavailable" in str(exc):
                    manual_exc = _build_linkedin_manual_action(
                        stage="reuse_open_browser_unavailable",
                        blocked_url=public_search_url,
                        classification="waf_challenge",
                        resume_context={
                            "crawl_phase": "listing",
                            "target_index": target_idx,
                            "start_offset": offset,
                            "browser_profile_path": browser_profile_path,
                        },
                        message=(
                            "No reusable LinkedIn verification browser session is available. "
                            "Open the verification browser again or choose Fresh Profile."
                        ),
                    )
                    coordinator.signal_manual_action(manual_exc)
                    target_aborted = True
                    break
                raise
            except httpx.HTTPStatusError as exc:
                await record_page(target_idx, page_index, [], unavailable=True)
                checkpoint.skip_target(target_idx)
                blocked_targets.append(
                    {
                        "country_code": resolved_country,
                        "function_code": function_code,
                        "keyword": keyword,
                        "offset": offset,
                        "status_code": (
                            exc.response.status_code
                            if exc.response is not None
                            else None
                        ),
                        "reason": "http_status_error",
                    }
                )
                target_aborted = True
                break

            quarantined_leases.extend(
                search_outcome.get("quarantined_leases") or ()
            )
            cards: list[dict[str, Any]] = list(search_outcome.get("cards") or ())
            if not cards:
                await commit_page([], classification_id, page_index, 0)
                await record_page(target_idx, page_index, [])
                checkpoint.complete_page(target_idx, page_index, 0, finished=True)
                break
            # A manual pause inside a detail request must replay this page.
            # Commit its duplicate history only after all selected cards settle.
            page_ids = [str(card["source_job_id"] or "").strip() for card in cards]
            new_id_set = {key for key in page_ids if key and key not in tracker.seen_job_ids}
            if skip_existing and fetch_details:
                # Already published and reserved identities need no more reads in
                # overlapping queries. Recheck the shared set after yielding.
                unchecked = new_id_set.difference(staged_sources)
                if unchecked:
                    published = await run_worker_io(
                        _load_existing_linkedin_source_job_ids, resolved_factory, list(unchecked),
                    )
                    staged_sources.update(published)
            # A legacy blocked ID only identifies the interrupted card. Page
            # order can change between attempts. Skip only settled identities
            # proven by the listing journal or the explicit skip-existing rule.
            selected_cards: list[dict[str, Any]] = []
            for card, source_job_id in zip(cards, page_ids, strict=True):
                if coordinator.should_stop():
                    target_aborted = True
                    break
                if source_job_id not in new_id_set:
                    continue
                # Reserve before yielding. Different Query Targets can surface
                # the same job while the first detail request is still in flight.
                if source_job_id in staged_sources:
                    jobs_skipped += 1
                    continue
                staged_sources.add(source_job_id)
                selected_cards.append({**card, "source_job_id": source_job_id})

            if coordinator.should_stop() or target_aborted:
                break
            await commit_page(selected_cards, classification_id, page_index, len(cards))

            for card in selected_cards:
                if coordinator.should_stop():
                    target_aborted = True
                    break
                source_job_id = card["source_job_id"]
                staged_listing_id = persisted_sources.get(source_job_id)
                attempt_started_at = None
                if fetch_details:
                    if not await worker_detail_pacer.before_request():
                        target_aborted = True
                        break
                    if coordinator.should_stop():
                        target_aborted = True
                        break
                    detail_public_url = f"{LINKEDIN_JOB_VIEW_BASE_URL}/{source_job_id}/"
                    attempt_started_at = utc_now()
                    try:
                        detail_outcome = await _invoke_async_task(
                            fetch_linkedin_job_detail_task,
                            source_job_id,
                            country_code=resolved_country,
                            listing_card=card,
                            proxy_runtime=proxy_runtime,
                            client_factory=client_factory,
                            max_attempts=max_attempts,
                            use_live_browser=use_live_browser,
                            cdp_fetcher=cdp_fetcher,
                            browser_profile_path=worker_profile_path,
                        )
                    except LinkedInDetailIdentityError as exc:
                        await settle_inline_failure(
                            staged_listing_id, attempt_started_at, "failed", crawl_error_message(exc),
                        )
                        failed_items.append({
                            "source_job_id": source_job_id, "error_type": type(exc).__name__, "reason": crawl_error_message(exc),
                        })
                        jobs_skipped += 1
                        continue
                    except LinkedInAccessBlockedError as exc:
                        quarantined_leases.extend(exc.quarantined_leases)
                        await settle_inline_failure(
                            staged_listing_id, attempt_started_at,
                            "manual_action_required" if should_emit_manual_action else "failed",
                            exc.evidence.reason,
                        )
                        if should_emit_manual_action:
                            manual_exc = _build_linkedin_manual_action(
                                stage="linkedin_detail",
                                blocked_url=detail_public_url,
                                classification=exc.evidence.classification,
                                resume_context={
                                    "crawl_phase": "listing",
                                    "target_index": target_idx,
                                    "start_offset": offset,
                                    "source_job_id": source_job_id,
                                    "browser_profile_path": browser_profile_path,
                                },
                                evidence={
                                    "reason": exc.evidence.reason,
                                    "status_code": exc.evidence.status_code,
                                    "attempts": exc.attempts,
                                },
                            )
                            coordinator.signal_manual_action(manual_exc)
                            target_aborted = True
                            break
                        failed_items.append(
                            {
                                "source_job_id": source_job_id,
                                "error_type": "LinkedInAccessBlockedError",
                                "reason": exc.evidence.reason,
                            }
                        )
                        jobs_skipped += 1
                        continue
                    except RuntimeError as exc:
                        if "reuse_open_browser_unavailable" in str(exc):
                            manual_exc = _build_linkedin_manual_action(
                                stage="reuse_open_browser_unavailable",
                                blocked_url=detail_public_url,
                                classification="waf_challenge",
                                resume_context={
                                    "crawl_phase": "listing",
                                    "target_index": target_idx,
                                    "start_offset": offset,
                                    "source_job_id": source_job_id,
                                    "browser_profile_path": browser_profile_path,
                                },
                                message=(
                                    "No reusable LinkedIn verification browser session is available. "
                                    "Open the verification browser again or choose Fresh Profile."
                                ),
                            )
                            coordinator.signal_manual_action(manual_exc)
                            target_aborted = True
                            break
                        raise
                    except httpx.HTTPStatusError as exc:
                        status_code = exc.response.status_code
                        await settle_inline_failure(
                            staged_listing_id, attempt_started_at,
                            "terminal_unavailable" if status_code in {404, 410} else "failed",
                            f"LinkedIn detail returned HTTP {status_code}",
                        )
                        failed_items.append(
                            {
                                "source_job_id": source_job_id,
                                "error_type": "HTTPStatusError",
                                "status_code": status_code,
                            }
                        )
                        jobs_skipped += 1
                        continue
                    except httpx.TransportError as exc:
                        await settle_inline_failure(
                            staged_listing_id, attempt_started_at, "failed", type(exc).__name__,
                        )
                        raise
                    quarantined_leases.extend(
                        detail_outcome.get("quarantined_leases") or ()
                    )
                    job_payload = detail_outcome["detail"]
                else:
                    job_payload = dict(card)

                try:
                    ingest_outcome = await run_worker_io(
                        _ingest_and_queue_search,
                        job_payload,
                        attempt_started_at=attempt_started_at,
                        complete_listing_ids=(
                            (str(staged_listing_id),) if fetch_details and staged_listing_id else ()
                        ),
                        crawl_job_id=crawl_job_id,
                        listing_id=(
                            str(staged_listing_id) if staged_listing_id else None
                        ),
                        session_factory=resolved_factory,
                        sync_buffer=flow_sync_buffer,
                    )
                except InvalidIngestPayloadError as exc:
                    await settle_inline_failure(
                        staged_listing_id, attempt_started_at, "failed", crawl_error_message(exc),
                    )
                    logger.warning(
                        "Skipping invalid LinkedIn job payload source_job_id=%s: %s",
                        source_job_id,
                        crawl_error_message(exc),
                    )
                    failed_items.append(
                        {
                            "source_job_id": source_job_id,
                            "error_type": "InvalidIngestPayloadError",
                            "reason": crawl_error_message(exc),
                        }
                    )
                    jobs_skipped += 1
                    continue

                ingested_job_ids.append(ingest_outcome["job_id"])
                action = ingest_outcome["action"]
                if action == "created":
                    jobs_created += 1
                elif action == "updated":
                    jobs_updated += 1
                else:
                    jobs_skipped += 1

            if coordinator.should_stop() or target_aborted:
                break

            # LinkedIn may publish inline details. A staged page alone is
            # insufficient evidence that all its selected cards settled.
            await record_page(target_idx, page_index, page_ids)
            decision = progress.settle(target_idx, page_ids)
            checkpoint.complete_page(
                target_idx, page_index, len(cards),
                finished=decision.is_stalled or page_index == len(offsets),
            )
            if decision.is_stalled:
                stalled_targets.append(
                    {
                        "country_code": resolved_country,
                        "function_code": function_code,
                        "keyword": keyword,
                        "stopped_at_offset": offset,
                        "consecutive_stalled_pages": decision.consecutive_stalled_pages,
                        "duplicate_ratio": decision.duplicate_ratio,
                    }
                )
                break

        if target_idx not in checkpoint.active:
            progress.close(target_idx, completed=not target_aborted)

    remaining_count = len(checkpoint.active) + len(targets) - checkpoint.next_target
    worker_count = min(resolved_listing_concurrency, remaining_count)
    if page_budget is not None:
        page_cap_reached = bool(remaining_count and page_requests >= page_budget)
        worker_count = min(worker_count, max(0, page_budget - page_requests))
    profiles = await _linkedin_worker_profiles(
        worker_count, use_live_browser=use_live_browser, profile_path=browser_profile_path
    )
    remaining = checkpoint.remaining(len(targets))

    async def worker(index: int) -> None:
        if not await coordinator.wait_stagger(index, sleep_fn=sleep_fn):
            return
        worker_detail = _LinkedInPolitePacer(
            config=detail_pacing_config, enabled=pacing_enabled,
            sleep_fn=sleep_fn, stop_event=coordinator.stop_event,
        )
        worker_listing = (
            worker_detail if listing_pacing is None and detail_pacing is not None
            else _LinkedInPolitePacer(
                config=listing_pacing_config, enabled=pacing_enabled,
                sleep_fn=sleep_fn, stop_event=coordinator.stop_event,
            )
        )
        async with linkedin_guest_session():
            for idx in remaining:
                if coordinator.should_stop() or page_cap_reached:
                    break
                await _run_one_listing_target(
                    idx, targets[idx], worker_listing_pacer=worker_listing,
                    worker_detail_pacer=worker_detail, worker_profile_path=profiles[index - 1],
                    coordinator=coordinator,
                )

    try:
        with linkedin_retry_window(), crawl_http_clients():
            request_retry_window().restore_deadline(resume_state.get("retry_after_utc"))
            await coordinator.run_workers(worker, len(profiles), cancel_check=cancel_check)
        if coordinator.cancelled and coordinator.first_manual_action is None and crawl_job_uuid:
            from app.services.source_verification import sibling_stop

            coordinator.first_manual_action = await run_worker_io(
                sibling_stop, resolved_factory, crawl_job_uuid, "linkedin",
            )
        if coordinator.first_manual_action is not None:
            coordinator.first_manual_action.resume_context["listing_checkpoint"] = await run_worker_io(
                progress.save, resolved_factory, crawl_job_uuid, checkpoint,
            )
            raise coordinator.first_manual_action
        if not coordinator.cancelled and progress.finished:
            await run_worker_io(_record_keyword_evidence_best_effort, resolved_factory, progress, crawl_job_uuid)
    finally:
        if flow_sync_buffer is not None:
            await run_worker_io(flow_sync_buffer.flush)
    return {
        "status": "cancelled" if coordinator.cancelled else "completed",
        "source_site": "linkedin",
        "crawl_phase": normalized_phase,
        "targets_run": targets_run,
        "stalled_targets": stalled_targets,
        "blocked_targets": blocked_targets,
        "failed_items": failed_items,
        "pages_fetched": pages_fetched,
        "page_cap_reached": page_cap_reached,
        "page_requests": page_requests,
        "listings_staged": len(persisted_sources),
        "cards_seen": cards_seen,
        "ingested_job_ids": ingested_job_ids,
        "jobs_created": jobs_created,
        "jobs_updated": jobs_updated,
        "jobs_skipped": jobs_skipped,
        "quarantined_leases": quarantined_leases,
        "meilisearch_sync": sync_summary,
    }
