"""Unified Prefect 3 listing & detail flow engine for generic Sources (ADR-0017)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime
import inspect
import logging
import random
import threading
from typing import Any, Literal
from uuid import UUID

import httpx
from prefect import flow
from sqlalchemy.exc import DataError, SQLAlchemyError

from app.utils.run_metrics import increment, timed, timed_async
from app.config import settings
from app.database import SessionLocal, runtime_table_names
from app.models.canonical_employer import CompanyIndustry
from app.models.crawl_job_listing import CrawlJobListing
from app.repositories.company_repository import CompanyRepository
from app.scraper.browser_worker_budget import BrowserWorkerLeaseLost
from app.scraper.retry_after import RetryAfterTooLong, RetryWindow
from app.scraper.http_clients import CrawlHttpClients
from app.scraper.isolated_worker_pool import (
    IsolatedWorkerPoolCoordinator,
    WorkerPoolStopped,
    clamp_worker_count,
    discover_reusable_worker_slots,
    run_worker_io,
)
from app.scraper.request_errors import crawl_error_message
from app.scraper.manual_action import (
    RESUMABLE_SESSION_CLASSIFICATIONS,
    ManualActionRequiredError,
    build_session_recovery_manual_action,
    derive_source_browser_profile_path,
)
from app.scraper.proxy_rotation import (
    ProxyLease,
    ProxyLeaseUnavailableError,
    SourceProxyRuntime,
    build_source_proxy_runtime,
)
from app.search.meilisearch_service import (
    BatchedMeilisearchSyncBuffer,
    DEFAULT_BULK_MEILISEARCH_BATCH_SIZE,
    suppress_post_commit_meilisearch_sync,
)
from app.services.canonical_employer_service import (
    CanonicalEmployerService,
    map_source_industry_label_to_code,
)
from app.services.crawl_cancellation_token import CrawlCancellationRequested
from app.services.scraper_pacing_settings_service import (
    ResolvedDetailPacing,
    ScraperPacingSettingsService,
    get_polite_listing_pacing,
    get_polite_pacing,
)
from app.sources.connectors import get_connector
from app.sources.connectors.base import (
    BaseSourceConnector,
    JobDetailData,
    ListingCard,
    SourceBlockedError,
    VacancyExpiredError,
)
from app.sources.connectors.browser_runner import GenericBrowserSourceRunner
from app.sources.contracts import (
    build_generic_canonical_job,
    build_generic_company_data,
)
from app.sources.registry import get_source_spec
from app.utils.async_work import await_owned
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
from app.workflows.feed_index import FeedIndexWindow, feed_index_layout
from app.workflows.generic_listing_progress import GenericListingProgress
from app.workflows.ingest_service import InvalidIngestPayloadError, JobIngestService
from app.workflows.listing_checkpoint import (
    ListingCheckpoint,
    SettledPage,
    load_resume_state,
    persisted_listing_positions,
    stage_listing_page,
)

logger = logging.getLogger(__name__)



class _CallbackCancellationToken:
    """Lightweight cancellation token bridging cancel_check into GlobalBrowserWorkerBudget."""

    def __init__(self, cancel_check: Callable[[], bool] | None) -> None:
        self._cancel_check = cancel_check

    def is_cancelled(self) -> bool:
        return _is_cancelled(self._cancel_check)

    def raise_if_cancelled(self) -> None:
        if self.is_cancelled():
            raise CrawlCancellationRequested("Crawl cancelled by operator request")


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
            "Cancellation check callback raised %s; continuing crawl loop",
            type(exc).__name__,
        )
        return False


def _resolve_pacing(
    source_site: str,
    session_factory: Any,
    pacing_override: Mapping[str, Any] | None,
    *,
    phase: Literal["detail", "listing"],
) -> ResolvedDetailPacing:
    if pacing_override is not None:
        return ResolvedDetailPacing.from_payload(dict(pacing_override), phase=phase)
    db = session_factory()
    try:
        if "scraper_pacing_settings" in runtime_table_names(db):
            return ScraperPacingSettingsService(db).resolve(source_site, phase=phase)
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Failed to resolve %s pacing settings for %s (%s); using source defaults",
            phase,
            source_site,
            type(exc).__name__,
        )
    finally:
        db.close()
    default_cfg = (
        get_polite_listing_pacing(source_site)
        if phase == "listing"
        else get_polite_pacing(source_site)
    )
    return ResolvedDetailPacing.from_payload(default_cfg.model_dump(), phase=phase)


class _GenericPolitePacer:
    """Interruptible polite pacer for generic HTTP & browser workers."""

    def __init__(
        self,
        *,
        config: ResolvedDetailPacing,
        enabled: bool = True,
        stop_event: asyncio.Event | None = None,
        sleep_fn: Callable[[float], Any] | None = None,
    ) -> None:
        self.config = config
        self.enabled = enabled
        self.stop_event = stop_event
        self.sleep_fn = sleep_fn or asyncio.sleep
        self._custom_sleep = sleep_fn is not None
        self.request_count = 0
        self._first_request_ready = False
        self._transport_lock = asyncio.Lock()

    async def before_transport(self, _request: httpx.Request | None = None) -> None:
        # The worker has already paced the first request for a logical page.
        # Subsequent redirects, form posts and recovery hops also need spacing.
        async with self._transport_lock:
            if self.stop_event is not None and self.stop_event.is_set():
                raise WorkerPoolStopped("Crawl stopped before the next request")
            if not self._first_request_ready and not await self.before_request():
                raise WorkerPoolStopped("Crawl stopped during request pacing")
            self._first_request_ready = False
            increment("http_attempts")

    @timed_async("pace")
    async def before_request(
        self,
        *,
        cancel_check: Callable[[], bool] | None = None,
    ) -> bool:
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
                delay = random.uniform(
                    float(self.config.interval_min_seconds),
                    float(self.config.interval_max_seconds),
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
                    maybe = self.sleep_fn(delay)
                    if inspect.isawaitable(maybe):
                        await maybe
        if _is_cancelled(cancel_check) or (
            self.stop_event is not None and self.stop_event.is_set()
        ):
            return False
        self.request_count += 1
        self._first_request_ready = True
        return True


def _build_manual_action_from_block(
    *,
    source_site: str,
    stage: str,
    exc: SourceBlockedError,
    resume_context: dict[str, Any],
) -> ManualActionRequiredError:
    spec = get_source_spec(source_site)
    normalized_classification = str(exc.classification or "content_anomaly").strip().lower()
    if str(exc.evidence.get("reason") or "").lower() in _LOCAL_CDP_BLOCK_REASONS:
        stage, normalized_classification = "reuse_open_browser_unavailable", "content_anomaly"
    elif normalized_classification not in RESUMABLE_SESSION_CLASSIFICATIONS:
        normalized_classification = "ip_blocked" if exc.http_status == 429 else "content_anomaly"
    blocked_url = exc.blocked_url or (spec.default_blocked_url if spec else None) or ""
    profile_path = derive_source_browser_profile_path(
        source_site,
        settings.jobsdb_headed_browser_user_data_dir,
    )
    enriched_context = {
        **resume_context,
        "browser_channel": settings.jobsdb_headed_browser_channel,
        "browser_profile_path": profile_path,
        "reuse_open_browser_supported": bool(
            spec is not None and spec.is_browser_backed and profile_path
        ),
    }
    if deadline := exc.evidence.get("retry_after_utc"):
        enriched_context["retry_after_utc"] = deadline
    return build_session_recovery_manual_action(
        source_site=source_site,
        stage=stage,
        blocked_url=blocked_url,
        code=429 if exc.http_status == 429 else None,
        classification=normalized_classification,
        instructions=(["Reopen the original verification browser, then resume this job."]
                      if stage == "reuse_open_browser_unavailable" else None),
        resume_context=enriched_context,
        message=crawl_error_message(exc),
        evidence=exc.evidence,
    )


def _build_proxy_unavailable_manual_action(
    *,
    source_site: str,
    stage: str,
    exc: ProxyLeaseUnavailableError,
    resume_context: dict[str, Any],
) -> ManualActionRequiredError:
    spec = get_source_spec(source_site)
    return build_session_recovery_manual_action(
        source_site=source_site,
        stage="proxy_unavailable",
        blocked_url=(spec.default_blocked_url if spec else None) or "",
        classification="ip_blocked",
        resume_context=resume_context,
        message=crawl_error_message(exc),
        evidence={"reason": "proxy_lease_unavailable", "phase": stage},
    )


def _build_meilisearch_sync_buffers(
    *,
    sync_meilisearch: bool,
    session_factory: Any,
    feed_window: FeedIndexWindow | None = None,
    count: int = 1,
) -> tuple[list[BatchedMeilisearchSyncBuffer], dict[str, Any]]:
    summary: dict[str, Any] = {"synced_count": 0, "job_ids": []}
    summary_lock = threading.Lock()
    if not sync_meilisearch:
        return [], summary

    def _flush_batch(_db: Any, batch: Sequence[UUID]) -> Any:
        if feed_window is not None:
            feed_window.batch_started()
        batch_ids = [str(item) for item in batch]
        raw_fn = getattr(sync_meilisearch_task, "fn", sync_meilisearch_task)
        outcome = raw_fn(batch_ids, session_factory=session_factory)
        with summary_lock:
            if isinstance(outcome, dict):
                summary["synced_count"] += int(outcome.get("synced_count") or 0)
                summary["job_ids"].extend(list(outcome.get("job_ids") or ()))
            else:
                summary["synced_count"] += len(batch_ids)
                summary["job_ids"].extend(batch_ids)
        return outcome

    buffers = [
        BatchedMeilisearchSyncBuffer(
            batch_size=DEFAULT_BULK_MEILISEARCH_BATCH_SIZE,
            session_factory=session_factory,
            sync_fn=_flush_batch,
            manages_own_session=True,
        )
        for _ in range(count)
    ]
    return buffers, summary


def _drain_index_buffers(buffers: list[BatchedMeilisearchSyncBuffer]) -> None:
    for buffer in buffers:
        buffer.flush()


def _ingest_generic_detail(
    *,
    source_site: str,
    detail: JobDetailData,
    crawl_job_id: str | None,
    listing_id: str | None,
    listing_ids: Sequence[str],
    attempt_started_at: datetime | None = None,
    session_factory: Any,
    sync_buffer: BatchedMeilisearchSyncBuffer | None,
) -> dict[str, Any]:
    spec = get_source_spec(source_site)
    canonical_job = build_generic_canonical_job(source_site, detail.to_parsed_job())
    company_data = build_generic_company_data(canonical_job)
    source_industry_label = company_data.get("industry")

    # Guarantee non-empty company identity on canonical payload for JobIngestService.
    canonical_payload = canonical_job.to_dict()
    if not str(canonical_payload.get("company_name") or "").strip():
        canonical_payload["company_name"] = company_data["name"]
    raw_copy = dict(canonical_payload.get("raw_data") or {})
    raw_copy.setdefault("source_company_id", company_data["source_company_id"])
    canonical_payload["raw_data"] = raw_copy

    db = session_factory()
    try:
        with suppress_post_commit_meilisearch_sync(db):
            company_repo = CompanyRepository()
            company, _company_action = company_repo.upsert_company(
                db,
                company_data,
                auto_commit=False,
            )
            if (
                source_industry_label
                and not company.industry
                and not (spec is not None and spec.is_agency)
            ):
                company.industry = source_industry_label
                db.flush()

            employer_service = CanonicalEmployerService(db)
            # The repository already links every new or unlinked source company.
            # Only read its employer here if classification evidence can contribute.
            employer = (
                employer_service.resolve_or_create(company, auto_commit=False)
                if source_industry_label or (spec is not None and spec.is_agency)
                else None
            )
            if employer is not None:
                update_kwargs: dict[str, Any] = {}
                if spec is not None and spec.is_agency:
                    if (
                        not employer.employer_kind_override_by_operator
                        and employer.employer_kind != "agency"
                    ):
                        update_kwargs["employer_kind"] = "agency"
                elif source_industry_label:
                    detected_kind = employer_service.detect_kind(
                        str(company.name or ""),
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
                if update_kwargs:
                    employer_service.update_classification(
                        company_id_or_canonical_id=employer.id,  # type: ignore[arg-type]
                        operator_override=False,
                        trigger_search_sync=False,
                        auto_commit=False,
                        **update_kwargs,
                    )

            ingest_service = JobIngestService(session_factory=session_factory)
            result = ingest_service.ingest_canonical_job(
                db,
                canonical_payload,
                prepared_company=company,
                crawl_job_id=crawl_job_id,
                listing_id=listing_id,
                complete_listing_ids=listing_ids,
                attempt_started_at=attempt_started_at,
                sync_meilisearch=False,
                auto_commit=False,
                emitted_by=f"prefect-{source_site}-ingest",
            )
            db.commit()

        result_dict = (
            dict(result)
            if isinstance(result, Mapping)
            else {
                "action": getattr(result, "action", None),
                "job_id": (
                    str(getattr(result, "job_id", ""))
                    if getattr(result, "job_id", None) is not None
                    else None
                ),
            }
        )
        job_id = result_dict.get("job_id")
        if sync_buffer is not None and job_id:
            try:
                sync_buffer.add(UUID(str(job_id)))
            except ValueError:
                pass
        return result_dict
    except Exception as exc:
        db.rollback()
        if isinstance(exc, DataError) and not exc.connection_invalidated:
            # PostgreSQL string_data_right_truncation is specific to the
            # vacancy. Keep the original staging evidence and let the next
            # item proceed. Do not swallow other database or ownership faults.
            state = getattr(exc.orig, "sqlstate", None) or getattr(exc.orig, "pgcode", None)
            if state == "22001":
                raise InvalidIngestPayloadError(
                    "oversized_source_field", "A source field exceeds its supported length",
                ) from None
        raise
    finally:
        db.close()


def _normalize_query_targets(
    source_site: str,
    query_targets: Sequence[Any] | None,
    connector: BaseSourceConnector,
) -> list[dict[str, Any]]:
    normalized: list[dict[str, Any]] = []
    if query_targets:
        for raw in query_targets:
            if hasattr(raw, "parameters"):
                params = (
                    raw.parameters.model_dump(mode="json")
                    if hasattr(raw.parameters, "model_dump")
                    else dict(raw.parameters)
                )
                cls_id = getattr(raw, "classification_id", None)
                cls_name = getattr(raw, "classification_name", None)
            elif isinstance(raw, Mapping):
                nested = raw.get("parameters")
                params = dict(nested) if isinstance(nested, Mapping) else dict(raw)
                cls_id = raw.get("classification_id")
                cls_name = raw.get("classification_name")
            else:
                continue
            native_id = str(params.get("native_id") or "all").strip()
            normalized.append(
                {
                    **params,
                    "native_id": native_id,
                    "classification_id": str(cls_id or f"{source_site}:{native_id}"),
                    "classification_name": str(cls_name or native_id),
                }
            )
    if normalized:
        return normalized
    return [
        {
            "native_id": cat.native_id,
            "query_kind": cat.query_kind,
            "url_path": cat.url_path,
            "search_term": cat.search_term,
            "country_code": cat.country_code,
            "classification_id": f"{source_site}:{cat.native_id}",
            "classification_name": cat.label,
        }
        for cat in connector.categories()
    ]


def _stage_listing_page(
    session_factory: Any,
    *,
    crawl_job_uuid: UUID | None,
    source_site: str,
    cards: Sequence[ListingCard],
    target: dict[str, Any],
    listing_page: int,
    first_rank: int,
    staged_ids: set[str],
    pages_processed: int,
    cards_seen: int,
    settled: SettledPage | None = None,
) -> set[str]:
    if crawl_job_uuid is None:
        return set()
    rows = []
    for rank, card in enumerate(cards, start=first_rank):
        source_job_id = str(card.source_job_id or "").strip()
        source_url = str(card.source_url or "").strip()
        if not source_job_id or not source_url:
            continue
        rows.append({
            "source_job_id": source_job_id,
            "source_url": source_url,
            "source_classification_id": card.source_classification_id or target.get("classification_id"),
            "source_classification_name": card.source_classification_name or target.get("classification_name"),
            "listing_page": listing_page,
            "listing_rank": rank,
            "listing_payload": card.to_listing_payload(),
        })
    return set(stage_listing_page(
        session_factory, crawl_job_uuid=crawl_job_uuid, source_site=source_site,
        rows=rows, known_ids=staged_ids, pages_processed=pages_processed, cards_seen=cards_seen,
        settled=settled,
    ))


def _row_to_detail_item(
    row: CrawlJobListing,
    sibling_listing_ids: Sequence[UUID] | None = None,
) -> dict[str, Any]:
    payload = dict(row.listing_payload) if isinstance(row.listing_payload, Mapping) else {}
    source_job_id = (row.source_job_id or "").strip()
    # Preserve a conflicting payload ID for the worker to reject before fetch.
    payload["source_job_id"] = str(payload.get("source_job_id") or source_job_id).strip()
    payload.setdefault("source_url", row.source_url)
    if row.source_classification_id and not payload.get("source_classification_id"):
        payload["source_classification_id"] = row.source_classification_id
    if row.source_classification_name and not payload.get("source_classification_name"):
        payload["source_classification_name"] = row.source_classification_name
    all_ids = [str(lid) for lid in (sibling_listing_ids or (row.id,))]
    if str(row.id) not in all_ids:
        all_ids.insert(0, str(row.id))
    return {
        "listing_id": str(row.id),
        "listing_ids": all_ids,
        "source_job_id": source_job_id,
        "source_url": row.source_url,
        "payload": payload,
    }


def _load_detail_backlog_items(
    session_factory: Any,
    *,
    source_site: str,
    detail_runtime_plan: Any | None,
    detail_run_cap: int,
    crawl_job_uuid: UUID | None = None,
) -> DetailWorkQueue:
    """Load eligible detail targets strictly honoring a frozen DetailRuntimePlan Backlog Snapshot."""
    if detail_runtime_plan is not None:
        return frozen_detail_queue(
            session_factory, source_site=source_site, plan=detail_runtime_plan,
            crawl_job_uuid=crawl_job_uuid, to_item=_row_to_detail_item,
        )

    return standalone_detail_queue(
        session_factory, source_site=source_site, crawl_job_uuid=crawl_job_uuid,
        to_item=_row_to_detail_item, limit=max(1, detail_run_cap),
    )


_LOCAL_CDP_BLOCK_REASONS = frozenset({"browser_target_closed", "cdp_browser_closed", "cdp_session_unavailable"})


async def _acquire_proxy_lease(
    proxy_runtime: SourceProxyRuntime,
) -> ProxyLease | None:
    if not proxy_runtime.enabled:
        return None
    lease_or_awaitable: ProxyLease | Awaitable[ProxyLease | None] | None = (
        proxy_runtime.acquire_lease()
    )
    if inspect.isawaitable(lease_or_awaitable):
        return await lease_or_awaitable
    return lease_or_awaitable


def _is_proxy_lease_usable(proxy_runtime: SourceProxyRuntime, lease: ProxyLease) -> bool:
    check = getattr(proxy_runtime, "is_lease_usable", None)
    return check(lease) if check is not None else True


async def _report_proxy_success(
    proxy_runtime: SourceProxyRuntime,
    *,
    stage: str,
    lease: ProxyLease | None,
) -> None:
    if not proxy_runtime.enabled or lease is None:
        return
    await proxy_runtime.report_success(stage=stage, lease=lease)


async def _report_proxy_block(
    proxy_runtime: SourceProxyRuntime,
    *,
    stage: str,
    lease: ProxyLease | None,
    exc: SourceBlockedError,
) -> None:
    if not proxy_runtime.enabled or lease is None:
        return
    reason = str(exc.evidence.get("reason") or "").strip().lower()
    if reason in _LOCAL_CDP_BLOCK_REASONS:
        return
    if exc.classification != "waf_challenge" and exc.http_status in {403, 429, 999}:
        await proxy_runtime.report_http_failure(
            stage=stage,
            lease=lease,
            status_code=exc.http_status,
        )
        return
    await proxy_runtime.report_challenge(stage=stage, lease=lease)


async def _report_proxy_http_failure(
    proxy_runtime: SourceProxyRuntime,
    *,
    stage: str,
    lease: ProxyLease | None,
    status_code: int | None,
) -> None:
    if not proxy_runtime.enabled or lease is None:
        return
    if status_code in {404, 410}:
        return
    await proxy_runtime.report_http_failure(
        stage=stage,
        lease=lease,
        status_code=status_code,
    )


async def _report_proxy_network_failure(
    proxy_runtime: SourceProxyRuntime,
    *,
    stage: str,
    lease: ProxyLease | None,
) -> None:
    if not proxy_runtime.enabled or lease is None:
        return
    await proxy_runtime.report_network_failure(stage=stage, lease=lease)


class _WorkerTransport:
    """Manage a worker's HTTP client, optional browser runner, and proxy lease."""

    def __init__(
        self,
        *,
        worker_idx: int,
        pacer: _GenericPolitePacer,
        is_browser: bool,
        should_use_proxy: bool,
        proxy_runtime: SourceProxyRuntime,
        make_client_and_proxy: Callable[..., Any],
        make_browser_runner: Callable[..., GenericBrowserSourceRunner],
    ) -> None:
        self.worker_idx = worker_idx
        self.pacer = pacer
        self.is_browser = is_browser
        self.should_use_proxy = should_use_proxy
        self.proxy_runtime = proxy_runtime
        self._make_client_and_proxy = make_client_and_proxy
        self._make_browser_runner = make_browser_runner
        self.client: httpx.AsyncClient | None = None
        self.browser_cm: GenericBrowserSourceRunner | None = None
        self.proxy_lease: ProxyLease | None = None

    @property
    def proxy_url(self) -> str | None:
        return self.proxy_lease.proxy_url if self.proxy_lease is not None else None

    def needs_open(self) -> bool:
        return self.client is None or (
            self.should_use_proxy
            and (
                self.proxy_lease is None
                or not _is_proxy_lease_usable(self.proxy_runtime, self.proxy_lease)
            )
        )

    async def close(self) -> None:
        try:
            if self.browser_cm is not None:
                await self.browser_cm.close()
        finally:
            self.browser_cm = None
            self.proxy_lease = None
            if self.client is not None:
                await self.client.aclose()
                self.client = None

    async def open(self) -> None:
        if self.client is not None or self.browser_cm is not None:
            await await_owned(asyncio.create_task(self.close()))
        client, lease = await self._make_client_and_proxy(
            self.pacer, acquire_proxy=self.should_use_proxy
        )
        self.client = client
        await client.__aenter__()
        if self.is_browser:
            self.browser_cm = self._make_browser_runner(self.worker_idx, lease, self.pacer)
            await self.browser_cm.__aenter__()
        self.proxy_lease = lease


@flow(name="generic-source-crawl-flow")
async def generic_source_crawl_flow(
    *,
    source_site: str,
    crawl_phase: Literal["listing", "detail"] = "listing",
    query_targets: Sequence[Any] | None = None,
    max_pages: int = 3,
    run_page_cap: int | None = None,
    crawl_mode: str = "headless",
    lightweight_page_mode: bool = False,
    crawl_job_id: str | None = None,
    session_factory: Any = None,
    cancel_check: Callable[[], bool] | None = None,
    resume_context: Any | None = None,
    pacing: Mapping[str, Any] | None = None,
    concurrency: int = 1,
    detail_runtime_plan: Any | None = None,
    detail_run_cap: int = 200,
    sync_meilisearch: bool = True,
    connector: BaseSourceConnector | None = None,
    client_factory: Callable[[], httpx.AsyncClient] | None = None,
    proxy_runtime: SourceProxyRuntime | None = None,
    enable_pacing: bool = True,
) -> dict[str, Any]:
    """Execute listing or detail collection for any declarative generic Source."""

    resolved_source = str(source_site).strip().lower()
    spec = get_source_spec(resolved_source)
    resolved_factory = session_factory or SessionLocal
    resolved_connector = connector or get_connector(resolved_source)
    crawl_job_uuid = _parse_optional_uuid(crawl_job_id)
    is_browser = bool(spec is not None and spec.is_browser_backed)
    effective_concurrency = clamp_worker_count(concurrency, default=1)
    resolved_proxy = proxy_runtime or build_source_proxy_runtime(resolved_source)
    resolved_pacing = await run_worker_io(
        _resolve_pacing,
        resolved_source,
        resolved_factory,
        pacing,
        phase=crawl_phase,
    )
    resume_state = await run_worker_io(
        load_resume_state, resolved_factory, crawl_job_uuid, resume_context, resolved_source, crawl_phase
    ) if resume_context is not None else {}
    resume_strategy = str(
        resume_state.get("resume_strategy") or resume_state.get("strategy") or ""
    ).strip().lower()
    reuse_open_browser = resume_strategy == "reuse_open_browser"
    resume_profile_path = (
        str(resume_state.get("browser_profile_path") or "").strip() or None
    )
    browser_slots = list(range(1, effective_concurrency + 1))
    if is_browser and reuse_open_browser and effective_concurrency > 1:
        resume_profile_path = resume_profile_path or derive_source_browser_profile_path(
            resolved_source, settings.jobsdb_headed_browser_user_data_dir
        )
        slots = await run_worker_io(
            discover_reusable_worker_slots, resume_profile_path or "",
            requested_workers=effective_concurrency,
        )
        # Preserve gaps (e.g. w1 and w3). With no live registration let a
        # single attach report the usual actionable manual pause.
        browser_slots = [idx for idx, _profile in slots] or [1]
    coordinator = IsolatedWorkerPoolCoordinator()
    cancellation_token = _CallbackCancellationToken(coordinator.should_stop)

    http_clients = CrawlHttpClients()
    retry_window = RetryWindow(resolved_source)
    retry_window.restore_deadline(resume_state.get("retry_after_utc"))

    def pause_for_retry(exc: RetryAfterTooLong) -> None:
        # Keep the same checkpoint resumable without parking a browser or
        # charging every remaining listing for a single server response.
        coordinator.signal_manual_action(_build_manual_action_from_block(
            source_site=resolved_source,
            stage=crawl_phase,
            exc=SourceBlockedError(
                str(exc), source_site=resolved_source, classification="source_blocked",
            ),
            resume_context={},
        ))

    def remember_server_wait(action: ManualActionRequiredError) -> None:
        deadline = retry_window.resume_deadline()
        if deadline:
            action.resume_context["retry_after_utc"] = deadline
            action.evidence["retry_after_utc"] = deadline
            action.message = f"{action.message} Retry after {deadline}."
            action.args = (action.message,)

    async def _make_client_and_proxy(
        pacer: _GenericPolitePacer,
        *,
        acquire_proxy: bool = True,
    ) -> tuple[httpx.AsyncClient, ProxyLease | None]:
        proxy_lease = (
            await _acquire_proxy_lease(resolved_proxy)
            if acquire_proxy
            else None
        )
        if client_factory is not None:
            client = client_factory()
        else:
            client = await http_clients.create(
                timeout=resolved_proxy.request_timeout_s if proxy_lease is not None else 30.0,
                follow_redirects=True,
                **resolved_proxy.build_httpx_client_kwargs(proxy_lease),
            )
        if hasattr(client, "event_hooks"):
            client.event_hooks["request"].append(pacer.before_transport)
            retry_window.watch(client)
        return client, proxy_lease

    def _make_browser_runner(
        worker_idx: int, lease: ProxyLease | None, pacer: _GenericPolitePacer,
    ) -> GenericBrowserSourceRunner:
        return GenericBrowserSourceRunner(
            source_site=resolved_source,
            crawl_job_id=crawl_job_id,
            worker_index=browser_slots[worker_idx - 1],
            crawl_mode=crawl_mode,
            lightweight_page_mode=lightweight_page_mode,
            reuse_open_browser=reuse_open_browser,
            browser_profile_path=resume_profile_path if reuse_open_browser else None,
            proxy_config=(
                resolved_proxy.build_playwright_proxy_config(lease) if lease is not None else None
            ),
            session_factory=resolved_factory,
            cancellation_token=cancellation_token,
            coordinator=coordinator,
            retry_window=retry_window,
            before_navigation=pacer.before_transport,
        )

    # ------------------------------------------------------------------
    # LISTING PHASE
    # ------------------------------------------------------------------
    if crawl_phase == "listing":
        from app.sources.connectors.ecosystems.feed import PublicFeedConnector

        targets = _normalize_query_targets(resolved_source, query_targets, resolved_connector)
        if (len(targets) > 1 and not resolved_proxy.enabled
                and isinstance(resolved_connector, PublicFeedConnector)):
            resolved_connector = resolved_connector.for_listing_run()
        effective_page_cap = (
            max(1, int(run_page_cap))
            if run_page_cap is not None
            else max(1, len(targets) * max(1, int(max_pages)))
        )

        depth = max(1, int(max_pages))
        checkpoint = ListingCheckpoint.restore(
            resume_state, targets=len(targets), depth=depth, concurrency=effective_concurrency
        )
        targets_run = 0
        progress = (
            await run_worker_io(
                GenericListingProgress.restore, resolved_factory, crawl_job_uuid, checkpoint,
                resolved_source, resume_state.get("listing_checkpoint") or {},
            )
            if resume_state else GenericListingProgress()
        )
        journal = bool(crawl_job_uuid and resume_state.get("manual_action_event_sequence"))
        if crawl_job_uuid and "_listing_recovery_origin" in resume_state:
            def replay_page(delta: SettledPage, _at) -> None:
                index = delta.target
                if delta.unavailable:
                    checkpoint.skip_target(index)
                else:
                    stalled = progress.settle(index, set(delta.ids), has_more=delta.has_more)
                    checkpoint.complete_page(
                        index, delta.page, len(delta.ids),
                        finished=not delta.has_more or not delta.ids or stalled or delta.page == depth,
                    )
                if index not in checkpoint.active:
                    progress.close(index)

            await run_worker_io(
                checkpoint.replay, resolved_factory, crawl_job_uuid, resume_state,
                source=resolved_source, targets=len(targets), depth=depth,
                cap=effective_page_cap, settle=replay_page,
            )
        pages_fetched = checkpoint.pages_completed
        page_requests = checkpoint.requests_settled
        cards_seen = checkpoint.cards_seen
        staged_job_ids, last_rank = (
            await run_worker_io(persisted_listing_positions, resolved_factory, crawl_job_uuid, resolved_source)
            if resume_state else (set(), 0)
        )
        last_rank = max(last_rank, cards_seen)
        listings_staged = len(staged_job_ids)
        progress_lock = asyncio.Lock()
        # Workers share the iterator on the event loop. Claim before the first await.
        remaining = checkpoint.remaining(len(targets))
        remaining_count = len(checkpoint.active) + len(targets) - checkpoint.next_target
        resume_target_index = min(checkpoint.active, default=checkpoint.next_target)
        resume_start_page = checkpoint.active.get(resume_target_index, 1)

        async def skip_unavailable(index: int, page: int) -> None:
            if journal and crawl_job_uuid:
                skipped = SettledPage(source=resolved_source, target=index, page=page, unavailable=True)
                await run_worker_io(skipped.save, resolved_factory, crawl_job_uuid)
            checkpoint.skip_target(index)

        async def _listing_worker(worker_idx: int) -> None:
            nonlocal pages_fetched, page_requests, cards_seen, listings_staged, targets_run, last_rank
            pacer = _GenericPolitePacer(
                config=resolved_pacing,
                enabled=enable_pacing,
                stop_event=coordinator.stop_event,
            )
            try:
                await retry_window.wait()
            except RetryAfterTooLong as exc:
                pause_for_retry(exc)
                return
            reusing_cdp_browser = is_browser and reuse_open_browser
            transport = _WorkerTransport(
                worker_idx=worker_idx,
                pacer=pacer,
                is_browser=is_browser,
                should_use_proxy=resolved_proxy.enabled and not reusing_cdp_browser,
                proxy_runtime=resolved_proxy,
                make_client_and_proxy=_make_client_and_proxy,
                make_browser_runner=_make_browser_runner,
            )
            try:
                try:
                    await transport.open()
                except ManualActionRequiredError as exc:
                    exc.resume_context.setdefault("target_index", resume_target_index)
                    exc.resume_context.setdefault("page", resume_start_page)
                    coordinator.signal_manual_action(exc)
                    return
                except ProxyLeaseUnavailableError as exc:
                    coordinator.signal_manual_action(
                        _build_proxy_unavailable_manual_action(
                            source_site=resolved_source,
                            stage="listing",
                            exc=exc,
                            resume_context={
                                "target_index": resume_target_index,
                                "page": resume_start_page,
                            },
                        )
                    )
                    return
                except SourceBlockedError as exc:
                    resume_ctx: dict[str, Any] = {
                        "target_index": resume_target_index,
                        "page": resume_start_page,
                    }
                    if 0 <= resume_target_index < len(targets):
                        resume_ctx["classification_id"] = targets[
                            resume_target_index
                        ].get("classification_id")
                    coordinator.signal_manual_action(
                        _build_manual_action_from_block(
                            source_site=resolved_source,
                            stage="listing",
                            exc=exc,
                            resume_context=resume_ctx,
                        )
                    )
                    return
                while not coordinator.should_stop() and page_requests < effective_page_cap:
                    target_idx = next(remaining, None)
                    if target_idx is None:
                        break
                    target = targets[target_idx]
                    start_page = checkpoint.claim(target_idx)
                    try:
                        targets_run += 1
                        for page_num in range(start_page, depth + 1):
                            if coordinator.should_stop() or page_requests >= effective_page_cap:
                                break
                            can_proceed = await pacer.before_request()
                            if not can_proceed:
                                break
                            # Reserve synchronously before yielding to the transport.
                            if coordinator.should_stop() or page_requests >= effective_page_cap:
                                break
                            page_requests += 1

                            try:
                                if transport.needs_open():
                                    await transport.open()
                                assert transport.client is not None
                                target_with_proxy = (
                                    {**target, "proxy_url": transport.proxy_url}
                                    if transport.proxy_url
                                    else target
                                )
                                with timed("listing"):
                                    page_result = await resolved_connector.fetch_listing_page(
                                        transport.client,
                                        target_with_proxy,
                                        page=page_num,
                                        browser_runner=transport.browser_cm,
                                    )
                            except ManualActionRequiredError as exc:
                                exc.resume_context.setdefault("target_index", target_idx)
                                exc.resume_context.setdefault("page", page_num)
                                exc.resume_context.setdefault(
                                    "classification_id", target.get("classification_id")
                                )
                                coordinator.signal_manual_action(exc)
                                return
                            except ProxyLeaseUnavailableError as exc:
                                coordinator.signal_manual_action(
                                    _build_proxy_unavailable_manual_action(
                                        source_site=resolved_source,
                                        stage="listing",
                                        exc=exc,
                                        resume_context={
                                            "target_index": target_idx,
                                            "page": page_num,
                                            "classification_id": target.get("classification_id"),
                                        },
                                    )
                                )
                                return
                            except SourceBlockedError as exc:
                                await _report_proxy_block(
                                    resolved_proxy,
                                    stage="listing_page",
                                    lease=transport.proxy_lease,
                                    exc=exc,
                                )
                                coordinator.signal_manual_action(
                                    _build_manual_action_from_block(
                                        source_site=resolved_source,
                                        stage="listing",
                                        exc=exc,
                                        resume_context={
                                            "target_index": target_idx,
                                            "page": page_num,
                                            "classification_id": target.get("classification_id"),
                                        },
                                    )
                                )
                                return
                            except httpx.HTTPStatusError as exc:
                                status_code = (
                                    exc.response.status_code
                                    if exc.response is not None
                                    else None
                                )
                                if status_code in {404, 410}:
                                    logger.warning(
                                        "Skipping dead listing target source=%s classification_id=%s page=%s status=%s",
                                        resolved_source,
                                        target.get("classification_id"),
                                        page_num,
                                        status_code,
                                    )
                                    await skip_unavailable(target_idx, page_num)
                                    break
                                await _report_proxy_http_failure(
                                    resolved_proxy,
                                    stage="listing_page",
                                    lease=transport.proxy_lease,
                                    status_code=status_code,
                                )
                                raise
                            except httpx.HTTPError:
                                await _report_proxy_network_failure(
                                    resolved_proxy,
                                    stage="listing_page",
                                    lease=transport.proxy_lease,
                                )
                                raise

                            await _report_proxy_success(
                                resolved_proxy,
                                stage="listing_page",
                                lease=transport.proxy_lease,
                            )

                            if page_result.unavailable_status is not None:
                                if page_result.cards or page_result.unavailable_status not in {404, 410}:
                                    raise ValueError("Conflicting category availability evidence")
                                await skip_unavailable(target_idx, page_num)
                                break
                            # Independently enforce page evidence before advancing the journal.
                            page_result.require_page(resolved_source, page_num)
                            page_ids = {card.source_job_id for card in page_result.cards}
                            if (resolved_source in {"jump_mingpao", "ambition_hk", "robert_walters"}
                                    and page_num > 1 and page_ids
                                    and page_ids.issubset(progress.seen.get(target_idx, set()))):
                                # A restarted browser loses its last DOM. Use the saved
                                # query history before recording the new page as settled.
                                raise ValueError(
                                    f"{resolved_source} pagination returned only previously committed IDs"
                                )
                            # Keep card ranks, the progress snapshot and the commit
                            # in the same order across concurrent targets.
                            async with progress_lock:
                                staged = await run_worker_io(
                                    _stage_listing_page,
                                    resolved_factory,
                                    crawl_job_uuid=crawl_job_uuid,
                                    source_site=resolved_source,
                                    cards=page_result.cards,
                                    target=target,
                                    listing_page=page_num,
                                    first_rank=last_rank + 1,
                                    staged_ids=staged_job_ids,
                                    pages_processed=pages_fetched + 1,
                                    cards_seen=cards_seen + len(page_result.cards),
                                    settled=SettledPage(
                                        source=resolved_source, target=target_idx, page=page_num,
                                        ids=[card.source_job_id for card in page_result.cards],
                                        has_more=page_result.has_more,
                                    ) if journal else None,
                                )
                                last_rank += len(page_result.cards)
                                stalled = progress.settle(target_idx, page_ids, has_more=page_result.has_more)
                                finished = (not page_result.has_more or not page_result.cards
                                            or stalled or page_num == depth)
                                checkpoint.complete_page(
                                    target_idx, page_num, len(page_result.cards), finished=finished
                                )
                                pages_fetched = checkpoint.pages_completed
                                cards_seen = checkpoint.cards_seen
                                staged_job_ids.update(staged)
                                listings_staged = len(staged_job_ids)

                            if finished:
                                break
                    finally:
                        if target_idx not in checkpoint.active:
                            progress.close(target_idx)
            except RetryAfterTooLong as exc:
                pause_for_retry(exc)
            except (WorkerPoolStopped, CrawlCancellationRequested):
                if not coordinator.should_stop():
                    coordinator.signal_cancel()
                return
            finally:
                if transport.client is not None or transport.browser_cm is not None:
                    await await_owned(asyncio.create_task(transport.close()))

        worker_count = min(len(browser_slots), remaining_count, max(0, effective_page_cap - page_requests))
        await coordinator.run_workers(_listing_worker, worker_count, cancel_check=cancel_check)

        if coordinator.cancelled and coordinator.first_manual_action is None and crawl_job_uuid:
            from app.services.source_verification import sibling_stop

            coordinator.first_manual_action = await run_worker_io(
                sibling_stop, resolved_factory, crawl_job_uuid, resolved_source,
            )
        if coordinator.first_manual_action is not None:
            coordinator.first_manual_action.resume_context["listing_checkpoint"] = await run_worker_io(
                progress.save, resolved_factory, crawl_job_uuid, checkpoint, resolved_source,
            )
            remember_server_wait(coordinator.first_manual_action)
            raise coordinator.first_manual_action

        return {
            "status": "cancelled" if coordinator.cancelled else "completed",
            "source_site": resolved_source,
            "crawl_phase": "listing",
            "pages_fetched": pages_fetched,
            "page_requests": page_requests,
            "unavailable_targets": checkpoint.pages_skipped,
            "cards_seen": cards_seen,
            "listings_staged": listings_staged,
            "targets_run": targets_run,
            "stalled_targets": [
                str(targets[i].get("classification_id") or i) for i in progress.stalled
            ],
            "jobs_created": 0,
            "jobs_updated": 0,
            "jobs_skipped": 0,
        }

    # ------------------------------------------------------------------
    # DETAIL PHASE (supports zero-HTTP Feed-Hydrated Detail + HTTP/Browser fetch)
    # ------------------------------------------------------------------
    effective_cap = int(
        getattr(detail_runtime_plan, "complete_run_cap", None)
        or detail_run_cap
        or 200
    )
    backlog_items = await run_worker_io(
        _load_detail_backlog_items,
        resolved_factory,
        source_site=resolved_source,
        detail_runtime_plan=detail_runtime_plan,
        detail_run_cap=effective_cap,
        crawl_job_uuid=crawl_job_uuid,
    )

    jobs_created = 0
    jobs_updated = 0
    jobs_skipped = 0
    jobs_failed = 0
    hydrated_count = 0
    fetched_count = 0

    hydrates_by_spec = bool(
        resolved_connector.payload_hydrates_detail
        or (spec is not None and spec.payload_hydrates_detail)
    )

    feed_only = getattr(
        getattr(resolved_connector, "fetch_job_detail", None), "__func__", None
    ) is BaseSourceConnector.fetch_job_detail
    feed_window = None
    layout = None
    if (
        feed_only and hydrates_by_spec and sync_meilisearch and effective_concurrency > 1
        and backlog_items.target_count > DEFAULT_BULK_MEILISEARCH_BATCH_SIZE
        and settings.embedding_backend.strip().lower() == "onnx"
        and settings.onnx_reuse_indexed_vectors
    ):
        if resolved_source == "hkstp" and detail_runtime_plan is not None:
            layout = await run_worker_io(
                feed_index_layout, resolved_factory, detail_runtime_plan, DEFAULT_BULK_MEILISEARCH_BATCH_SIZE,
            )
        if layout is None or not layout.positions:
            feed_window = FeedIndexWindow()
    positions = layout.positions if layout is not None else {}
    sync_buffers, sync_summary = _build_meilisearch_sync_buffers(
        sync_meilisearch=sync_meilisearch,
        session_factory=resolved_factory,
        feed_window=feed_window,
        count=max(positions.values(), default=0) + 1,
    )

    async def _detail_worker(worker_idx: int) -> None:
        nonlocal jobs_created, jobs_updated, jobs_skipped, jobs_failed
        nonlocal hydrated_count, fetched_count

        pacer = _GenericPolitePacer(
            config=resolved_pacing,
            enabled=enable_pacing,
            stop_event=coordinator.stop_event,
        )
        transport = _WorkerTransport(
            worker_idx=worker_idx,
            pacer=pacer,
            is_browser=is_browser,
            should_use_proxy=resolved_proxy.enabled and not (is_browser and reuse_open_browser),
            proxy_runtime=resolved_proxy,
            make_client_and_proxy=_make_client_and_proxy,
            make_browser_runner=_make_browser_runner,
        )

        try:
            while not coordinator.should_stop():
                item = await backlog_items.take()
                if item is None or coordinator.should_stop():
                    break
                if feed_window is not None:
                    await feed_window.acquire(sync_buffers[0])
                opening = False
                started = utc_now()
                try:
                    if coordinator.should_stop():
                        break
                    listing_id = item["listing_id"]
                    listing_ids = item.get("listing_ids") or [listing_id]
                    card_payload = item["payload"]
                    expected = str(item["source_job_id"]).strip()
                    if str(card_payload.get("source_job_id") or expected).strip() != expected:
                        raise InvalidIngestPayloadError(
                            "listing_identity_mismatch", "Listing payload has a different source job ID",
                        )
                    detail_obj: JobDetailData | None = None
                    if feed_only or hydrates_by_spec or bool(card_payload.get("has_full_detail")):
                        detail_obj = resolved_connector.hydrate_detail_from_listing(
                            card_payload
                        )
                        if detail_obj is not None:
                            hydrated_count += 1

                    if detail_obj is None:
                        if feed_only:
                            raise InvalidIngestPayloadError(
                                "incomplete_feed_detail", "Feed payload cannot supply the required job details",
                            )
                        if not await pacer.before_request():
                            break
                        try:
                            await retry_window.wait()
                            if transport.needs_open():
                                # Full listing payloads need no client, proxy or browser slot.
                                opening = True
                                await transport.open()
                                opening = False
                                if coordinator.should_stop():
                                    break
                            assert transport.client is not None
                            started = utc_now()
                            with timed("detail"):
                                detail_obj = await resolved_connector.fetch_job_detail(
                                    transport.client,
                                    card_payload,
                                    browser_runner=transport.browser_cm,
                                )
                            fetched_count += 1
                        except ManualActionRequiredError as exc:
                            if not opening:
                                await run_worker_io(
                                    mark_listing_detail_status,
                                    resolved_factory,
                                    listing_ids=listing_ids,
                                    status="manual_action_required",
                                    crawl_job_uuid=crawl_job_uuid,
                                    attempt_started_at=started,
                                    error_message=crawl_error_message(exc),
                                )
                            exc.resume_context.setdefault("listing_id", listing_id)
                            exc.resume_context.setdefault(
                                "source_job_id", item["source_job_id"]
                            )
                            coordinator.signal_manual_action(exc)
                            return
                        except ProxyLeaseUnavailableError as exc:
                            coordinator.signal_manual_action(
                                _build_proxy_unavailable_manual_action(
                                    source_site=resolved_source,
                                    stage="detail",
                                    exc=exc,
                                    resume_context={
                                        "listing_id": listing_id,
                                        "source_job_id": item["source_job_id"],
                                    },
                                )
                            )
                            return
                        except SourceBlockedError as exc:
                            await _report_proxy_block(
                                resolved_proxy,
                                stage="detail_page",
                                lease=transport.proxy_lease,
                                exc=exc,
                            )
                            # A failed browser attach is a run-level pause. No detail
                            # request started, so leave the previous row and its attempts
                            # untouched, including an existing manual-action marker.
                            if not opening:
                                await run_worker_io(
                                    mark_listing_detail_status,
                                    resolved_factory,
                                    listing_ids=listing_ids,
                                    status="manual_action_required",
                                    crawl_job_uuid=crawl_job_uuid,
                                    attempt_started_at=started,
                                    error_message=crawl_error_message(exc),
                                )
                            coordinator.signal_manual_action(
                                _build_manual_action_from_block(
                                    source_site=resolved_source,
                                    stage="detail",
                                    exc=exc,
                                    resume_context={
                                        "listing_id": listing_id,
                                        "source_job_id": item["source_job_id"],
                                    },
                                )
                            )
                            return
                        except httpx.HTTPStatusError as exc:
                            status_code = (
                                exc.response.status_code
                                if exc.response is not None
                                else None
                            )
                            await _report_proxy_http_failure(
                                resolved_proxy,
                                stage="detail_page",
                                lease=transport.proxy_lease,
                                status_code=status_code,
                            )
                            raise
                        except httpx.HTTPError:
                            await _report_proxy_network_failure(
                                resolved_proxy,
                                stage="detail_page",
                                lease=transport.proxy_lease,
                            )
                            raise

                        await _report_proxy_success(
                            resolved_proxy,
                            stage="detail_page",
                            lease=transport.proxy_lease,
                        )

                    if str(detail_obj.source_job_id).strip() != expected:
                        raise InvalidIngestPayloadError(
                            "listing_identity_mismatch", "Detail has a different source job ID",
                        )
                    if resolved_source == "jump_mingpao" and not str(detail_obj.description or "").strip():
                        raise InvalidIngestPayloadError(
                            "incomplete_job_detail", "JUMP detail page has no vacancy description",
                        )
                    outcome = await run_worker_io(
                        _ingest_generic_detail,
                        attempt_started_at=started,
                        source_site=resolved_source,
                        detail=detail_obj,
                        crawl_job_id=crawl_job_id,
                        listing_id=listing_id,
                        listing_ids=listing_ids,
                        session_factory=resolved_factory,
                        sync_buffer=sync_buffers[positions.get(expected, 0)] if sync_buffers else None,
                    )
                    action = str(outcome.get("action") or "").lower()
                    if action == "created":
                        jobs_created += 1
                    elif action == "updated":
                        jobs_updated += 1
                    else:
                        jobs_skipped += 1
                except (httpx.HTTPStatusError, VacancyExpiredError) as exc:
                    if opening:
                        raise
                    terminal_status = (
                        exc.response.status_code
                        if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None else None
                    )
                    listing_ids = item.get("listing_ids") or [item["listing_id"]]
                    if isinstance(exc, VacancyExpiredError) or terminal_status in {404, 410}:
                        logger.info(
                            "Detail target terminal unavailable source=%s job=%s status=%s",
                            resolved_source,
                            item.get("source_job_id"),
                            terminal_status,
                        )
                        await run_worker_io(
                            mark_listing_detail_status,
                            resolved_factory,
                            listing_ids=listing_ids,
                            status="terminal_unavailable",
                            crawl_job_uuid=crawl_job_uuid,
                            attempt_started_at=started,
                            error_message=crawl_error_message(exc),
                        )
                    else:
                        jobs_failed += 1
                        logger.warning(
                            "Detail crawl error source=%s job=%s: %s",
                            resolved_source,
                            item.get("source_job_id"),
                            crawl_error_message(exc),
                        )
                        await run_worker_io(
                            mark_listing_detail_status,
                            resolved_factory,
                            listing_ids=listing_ids,
                            status="failed",
                            crawl_job_uuid=crawl_job_uuid,
                            attempt_started_at=started,
                            error_message=crawl_error_message(exc),
                        )
                except CrawlCancellationRequested:
                    coordinator.signal_cancel()
                    return
                except RetryAfterTooLong as exc:
                    pause_for_retry(exc)
                    return
                except (SQLAlchemyError, BrowserWorkerLeaseLost):
                    # Ownership loss or an unavailable database fails the run.
                    raise
                except SourceBlockedError as exc:
                    # A stored feed may contain verification HTML. Its
                    # validation happens before opening an HTTP transport.
                    coordinator.signal_manual_action(
                        _build_manual_action_from_block(
                            source_site=resolved_source, stage="detail", exc=exc,
                            resume_context={"listing_id": item["listing_id"],
                                            "source_job_id": item["source_job_id"]},
                        )
                    )
                    return
                except InvalidIngestPayloadError as exc:
                    jobs_failed += 1
                    await run_worker_io(
                        mark_listing_detail_status,
                        resolved_factory,
                        listing_ids=item.get("listing_ids") or [item["listing_id"]],
                        status="failed",
                        crawl_job_uuid=crawl_job_uuid,
                        attempt_started_at=started,
                        error_message=crawl_error_message(exc),
                    )
                except Exception as exc:  # noqa: BLE001
                    if opening:
                        raise
                    jobs_failed += 1
                    logger.warning(
                        "Detail crawl error source=%s job=%s: %s",
                        resolved_source,
                        item.get("source_job_id"),
                        crawl_error_message(exc),
                    )
                    await run_worker_io(
                        mark_listing_detail_status,
                        resolved_factory,
                        listing_ids=item.get("listing_ids") or [item["listing_id"]],
                        status="failed",
                        crawl_job_uuid=crawl_job_uuid,
                        attempt_started_at=started,
                        error_message=crawl_error_message(exc),
                    )
                finally:
                    if feed_window is not None:
                        feed_window.release()
        finally:
            if transport.client is not None or transport.browser_cm is not None:
                await await_owned(asyncio.create_task(transport.close()))

    try:
        if backlog_items.target_count:
            worker_count = min(
                effective_concurrency if hydrates_by_spec else len(browser_slots), backlog_items.target_count
            )
            await coordinator.run_workers(_detail_worker, worker_count, cancel_check=cancel_check)
    finally:
        if sync_buffers:
            await run_worker_io(_drain_index_buffers, sync_buffers)

    settled_completed = jobs_created + jobs_updated + jobs_skipped
    detail_snapshot_metrics: dict[str, Any] = {
        "detail_run_completed": settled_completed,
        "detail_run_failed": jobs_failed,
        "detail_run_manual_action_required": 1 if coordinator.first_manual_action is not None else 0,
        "detail_target_rows": backlog_items.loaded_count,
    }
    if detail_runtime_plan is not None:
        detail_snapshot_metrics.update(
            await run_worker_io(
                detail_snapshot_metrics_for_plan, resolved_factory, detail_runtime_plan
            )
        )

    layout_hint = {}
    if (
        layout is not None and not coordinator.cancelled and coordinator.first_manual_action is None
        and settled_completed == hydrated_count == sync_summary["synced_count"] == len(layout.order)
        and detail_snapshot_metrics["detail_run_completed"] == settled_completed
        and jobs_failed == fetched_count == detail_snapshot_metrics["detail_run_failed"] == 0
    ):
        layout_hint = layout.metrics()
    if coordinator.first_manual_action is not None:
        detail_snapshot_metrics["detail_run_manual_action_required"] = max(
            detail_snapshot_metrics["detail_run_manual_action_required"], 1,
        )
    jobs_failed = detail_snapshot_metrics["detail_run_failed"]
    await run_worker_io(
        record_detail_progress,
        resolved_factory,
        crawl_job_uuid=crawl_job_uuid,
        metrics_patch={
            "jobs_created": jobs_created,
            "jobs_updated": jobs_updated,
            "jobs_skipped": jobs_skipped,
            "jobs_failed": jobs_failed,
            "detail_hydrated_count": hydrated_count,
            "detail_fetched_count": fetched_count,
            "meilisearch_synced": sync_summary["synced_count"],
            **detail_snapshot_metrics,
            **layout_hint,
        },
    )

    if coordinator.first_manual_action is not None:
        remember_server_wait(coordinator.first_manual_action)
        raise coordinator.first_manual_action

    return {
        "status": "cancelled" if coordinator.cancelled else "completed",
        "source_site": resolved_source,
        "crawl_phase": "detail",
        "jobs_created": jobs_created,
        "jobs_updated": jobs_updated,
        "jobs_skipped": jobs_skipped,
        "jobs_failed": jobs_failed,
        "detail_hydrated_count": hydrated_count,
        "detail_fetched_count": fetched_count,
        "meilisearch_synced": sync_summary["synced_count"],
        "pages_fetched": 0,
        "cards_seen": backlog_items.loaded_count,
        "listings_staged": 0,
        "targets_run": 0,
        "stalled_targets": [],
        **detail_snapshot_metrics,
    }
