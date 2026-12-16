"""Unified Prefect 3 listing & detail flow engine for generic Sources (ADR-0017)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
import inspect
import logging
import random
import threading
from typing import Any, Literal
from uuid import UUID

import httpx
from prefect import flow
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.exc import SQLAlchemyError

from app.config import settings
from app.database import SessionLocal
from app.models.canonical_employer import CompanyIndustry
from app.models.crawl_job import CrawlJob
from app.models.crawl_job_listing import CrawlJobListing
from app.repositories.company_repository import CompanyRepository
from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.scraper.isolated_worker_pool import (
    IsolatedWorkerPoolCoordinator,
    WorkerPoolStopped,
    clamp_worker_count,
)
from app.scraper.manual_action import (
    RESUMABLE_SESSION_CLASSIFICATIONS,
    ManualActionRequiredError,
    build_session_recovery_manual_action,
    derive_source_browser_profile_path,
)
from app.scraper.proxy_rotation import (
    ProxyLease,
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
    SourceBlockedError,
)
from app.sources.connectors.browser_runner import GenericBrowserSourceRunner
from app.sources.contracts import (
    build_generic_canonical_job,
    build_generic_company_data,
)
from app.sources.registry import get_source_spec
from app.utils.time import utc_now
from app.workflows.crawl_flows import sync_meilisearch_task
from app.workflows.ingest_service import InvalidIngestPayloadError, JobIngestService

logger = logging.getLogger(__name__)

STALLED_CONSECUTIVE_PAGES = 3


class _CallbackCancellationToken:
    """Lightweight cancellation token bridging cancel_check into GlobalBrowserWorkerBudget."""

    def __init__(self, cancel_check: Callable[[], bool] | None) -> None:
        self._cancel_check = cancel_check

    def is_cancelled(self) -> bool:
        return _is_cancelled(self._cancel_check)

    def raise_if_cancelled(self) -> None:
        if self.is_cancelled():
            raise CrawlCancellationRequested("Crawl cancelled by operator request")


def _extract_resume_state(resume_context: Any) -> dict[str, Any]:
    if resume_context is None:
        return {}
    if isinstance(resume_context, Mapping):
        return dict(resume_context)
    if hasattr(resume_context, "model_dump"):
        return dict(resume_context.model_dump())
    return {
        key: getattr(resume_context, key)
        for key in (
            "resume_strategy",
            "strategy",
            "target_index",
            "page",
            "source_job_id",
            "browser_profile_path",
            "listing_id",
        )
        if hasattr(resume_context, key)
    }


def _table_exists(db: Any, table_name: str) -> bool:
    try:
        return bool(sa_inspect(db.connection()).has_table(table_name))
    except (SQLAlchemyError, AttributeError, TypeError):
        return False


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
    except Exception:  # noqa: BLE001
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
        if _table_exists(db, "scraper_pacing_settings"):
            return ScraperPacingSettingsService(db).resolve(source_site, phase=phase)
    except Exception:  # noqa: BLE001
        pass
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
        return True


def _build_manual_action_from_block(
    *,
    source_site: str,
    stage: str,
    exc: SourceBlockedError,
    resume_context: dict[str, Any],
) -> ManualActionRequiredError:
    spec = get_source_spec(source_site)
    normalized_classification = str(exc.classification or "waf_challenge").strip().lower()
    if normalized_classification not in RESUMABLE_SESSION_CLASSIFICATIONS:
        normalized_classification = "waf_challenge"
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
    return build_session_recovery_manual_action(
        source_site=source_site,
        stage=stage,
        blocked_url=blocked_url,
        classification=normalized_classification,
        resume_context=enriched_context,
        message=str(exc),
        evidence=exc.evidence,
    )


def _build_meilisearch_sync_buffer(
    *,
    sync_meilisearch: bool,
    session_factory: Any,
) -> tuple[BatchedMeilisearchSyncBuffer | None, dict[str, Any]]:
    summary: dict[str, Any] = {"synced_count": 0, "job_ids": []}
    summary_lock = threading.Lock()
    if not sync_meilisearch:
        return None, summary

    def _flush_batch(_db: Any, batch: Sequence[UUID]) -> None:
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

    return (
        BatchedMeilisearchSyncBuffer(
            batch_size=DEFAULT_BULK_MEILISEARCH_BATCH_SIZE,
            session_factory=session_factory,
            sync_fn=_flush_batch,
            manages_own_session=True,
        ),
        summary,
    )


def _ingest_generic_detail(
    *,
    source_site: str,
    detail: JobDetailData,
    crawl_job_id: str | None,
    listing_id: str | None,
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
            employer = employer_service.resolve_or_create(company, auto_commit=False)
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
                crawl_job_id=crawl_job_id,
                listing_id=listing_id,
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
    except Exception:
        db.rollback()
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


def _stage_listing(
    session_factory: Any,
    *,
    crawl_job_uuid: UUID | None,
    source_site: str,
    card_payload: dict[str, Any],
    classification_id: str | None,
    classification_name: str | None,
    listing_page: int,
    listing_rank: int,
) -> UUID | None:
    if crawl_job_uuid is None:
        return None
    db = session_factory()
    try:
        if not _table_exists(db, CrawlJobListing.__tablename__) or not _table_exists(
            db, CrawlJob.__tablename__
        ):
            return None
        if db.get(CrawlJob, crawl_job_uuid) is None:
            return None
        source_job_id = str(card_payload.get("source_job_id") or "").strip()
        source_url = str(
            card_payload.get("source_url") or card_payload.get("canonical_job_url") or ""
        ).strip()
        if not source_job_id or not source_url:
            return None
        listing, _action = CrawlJobListingRepository().upsert_listing(
            db,
            crawl_job_id=crawl_job_uuid,
            source_site=source_site,
            source_job_id=source_job_id,
            source_url=source_url,
            source_classification_id=classification_id,
            source_classification_name=classification_name,
            listing_page=listing_page,
            listing_rank=listing_rank,
            listing_payload=card_payload,
            auto_commit=True,
        )
        return listing.id
    except Exception as exc:  # noqa: BLE001
        db.rollback()
        logger.debug(
            "Skipping %s listing staging for %s: %s",
            source_site,
            card_payload.get("source_job_id"),
            exc,
        )
        return None
    finally:
        db.close()


def _record_progress(
    session_factory: Any,
    *,
    crawl_job_uuid: UUID | None,
    metrics_patch: dict[str, Any],
) -> None:
    if crawl_job_uuid is None:
        return
    db = session_factory()
    try:
        if not _table_exists(db, CrawlJob.__tablename__):
            return
        if db.get(CrawlJob, crawl_job_uuid) is None:
            return
        CrawlJobRepository().merge_metrics(
            db,
            crawl_job_id=crawl_job_uuid,
            metrics_patch=metrics_patch,
            auto_commit=True,
        )
    except Exception:  # noqa: BLE001
        db.rollback()
    finally:
        db.close()


def _row_to_detail_item(
    row: CrawlJobListing,
    sibling_listing_ids: Sequence[UUID] | None = None,
) -> dict[str, Any]:
    payload = dict(row.listing_payload) if isinstance(row.listing_payload, Mapping) else {}
    payload.setdefault("source_job_id", row.source_job_id)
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
        "source_job_id": row.source_job_id,
        "source_url": row.source_url,
        "payload": payload,
    }


def _load_detail_backlog_items(
    session_factory: Any,
    *,
    source_site: str,
    detail_runtime_plan: Any | None,
    detail_run_cap: int,
) -> list[dict[str, Any]]:
    """Load eligible detail targets strictly honoring a frozen DetailRuntimePlan Backlog Snapshot."""
    db = session_factory()
    try:
        if not _table_exists(db, CrawlJobListing.__tablename__):
            return []

        if detail_runtime_plan is not None:
            # Strict Backlog Snapshot authority: read DetailRuntimePlan.targets
            # (never fall back to live DB backlog if the frozen snapshot is empty!).
            plan_targets = tuple(getattr(detail_runtime_plan, "targets", ()) or ())
            if not plan_targets:
                return []

            all_plan_ids: list[UUID] = []
            for target in plan_targets:
                for lid in getattr(target, "listing_ids", ()) or ():
                    parsed = _parse_optional_uuid(lid)
                    if parsed is not None:
                        all_plan_ids.append(parsed)
            if not all_plan_ids:
                return []

            rows = (
                db.query(CrawlJobListing)
                .filter(
                    CrawlJobListing.source_site == source_site,
                    CrawlJobListing.id.in_(all_plan_ids),
                )
                .all()
            )
            rows_by_id: dict[UUID, CrawlJobListing] = {row.id: row for row in rows}
            items: list[dict[str, Any]] = []
            for target in plan_targets:
                target_ids = [
                    parsed
                    for lid in (getattr(target, "listing_ids", ()) or ())
                    if (parsed := _parse_optional_uuid(lid)) is not None
                ]
                target_rows = [rows_by_id[lid] for lid in target_ids if lid in rows_by_id]
                if not target_rows:
                    continue
                # On resume, skip targets already completed across their rows.
                if all(row.detail_status == "completed" for row in target_rows):
                    continue
                primary = next(
                    (row for row in target_rows if row.detail_status != "completed"),
                    target_rows[0],
                )
                items.append(_row_to_detail_item(primary, sibling_listing_ids=target_ids))
            return items

        # Standalone/test mode without a frozen DetailRuntimePlan
        rows = (
            db.query(CrawlJobListing)
            .filter(
                CrawlJobListing.source_site == source_site,
                CrawlJobListing.detail_status.in_(
                    ("pending", "failed", "manual_action_required")
                ),
            )
            .order_by(CrawlJobListing.created_at.asc())
            .limit(max(1, detail_run_cap))
            .all()
        )
        return [_row_to_detail_item(row) for row in rows]
    finally:
        db.close()


def _mark_listing_detail_status(
    session_factory: Any,
    *,
    listing_ids: Sequence[str],
    status: str,
    crawl_job_uuid: UUID | None = None,
    published_job_id: str | None = None,
    error_message: str | None = None,
) -> None:
    parsed_ids = [
        lid for raw in listing_ids if (lid := _parse_optional_uuid(raw)) is not None
    ]
    if not parsed_ids:
        return
    parsed_published = _parse_optional_uuid(published_job_id)
    now = utc_now()
    db = session_factory()
    try:
        rows = (
            db.query(CrawlJobListing)
            .filter(CrawlJobListing.id.in_(parsed_ids))
            .all()
        )
        for row in rows:
            row.detail_status = status
            row.detail_attempts = int(row.detail_attempts or 0) + 1
            if crawl_job_uuid is not None:
                row.last_detail_crawl_job_id = crawl_job_uuid
            if status == "completed":
                row.detail_error_message = None
                row.detail_completed_at = now
                if parsed_published is not None:
                    row.published_job_id = parsed_published
            elif error_message is not None:
                row.detail_error_message = error_message[:1000]
        db.commit()
    except Exception:  # noqa: BLE001
        db.rollback()
    finally:
        db.close()


_LOCAL_CDP_BLOCK_REASONS = frozenset({"cdp_browser_closed", "cdp_session_unavailable"})


async def _acquire_proxy_lease(
    proxy_runtime: SourceProxyRuntime,
) -> ProxyLease | None:
    if not proxy_runtime.enabled:
        return None
    lease = proxy_runtime.acquire_lease()
    if inspect.isawaitable(lease):
        lease = await lease
    return lease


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
    resolved_pacing = _resolve_pacing(
        resolved_source,
        resolved_factory,
        pacing,
        phase=crawl_phase,
    )
    resume_state = _extract_resume_state(resume_context)
    resume_strategy = str(
        resume_state.get("resume_strategy") or resume_state.get("strategy") or ""
    ).strip().lower()
    reuse_open_browser = resume_strategy == "reuse_open_browser"
    resume_profile_path = (
        str(resume_state.get("browser_profile_path") or "").strip() or None
    )
    cancellation_token = _CallbackCancellationToken(cancel_check)

    async def _make_client_and_proxy(
        *,
        acquire_proxy: bool = True,
    ) -> tuple[httpx.AsyncClient, ProxyLease | None]:
        proxy_lease = (
            await _acquire_proxy_lease(resolved_proxy)
            if acquire_proxy
            else None
        )
        if client_factory is not None:
            return client_factory(), proxy_lease
        kwargs: dict[str, Any] = {
            "timeout": (
                resolved_proxy.request_timeout_s
                if proxy_lease is not None
                else 30.0
            ),
            "follow_redirects": True,
            **resolved_proxy.build_httpx_client_kwargs(proxy_lease),
        }
        return httpx.AsyncClient(**kwargs), proxy_lease

    def _make_browser_runner(
        worker_idx: int, lease: ProxyLease | None
    ) -> GenericBrowserSourceRunner:
        return GenericBrowserSourceRunner(
            source_site=resolved_source,
            crawl_job_id=crawl_job_id,
            worker_index=worker_idx,
            crawl_mode=crawl_mode,
            lightweight_page_mode=lightweight_page_mode,
            reuse_open_browser=reuse_open_browser,
            browser_profile_path=resume_profile_path,
            proxy_config=(
                resolved_proxy.build_playwright_proxy_config(lease) if lease is not None else None
            ),
            session_factory=resolved_factory,
            cancellation_token=cancellation_token,
            coordinator=coordinator,
        )

    # ------------------------------------------------------------------
    # LISTING PHASE
    # ------------------------------------------------------------------
    if crawl_phase == "listing":
        targets = _normalize_query_targets(resolved_source, query_targets, resolved_connector)
        effective_page_cap = (
            max(1, int(run_page_cap))
            if run_page_cap is not None
            else max(1, len(targets) * max(1, int(max_pages)))
        )

        resume_target_index = 0
        resume_start_page = 1
        if resume_state.get("target_index") is not None:
            try:
                resume_target_index = max(0, int(resume_state["target_index"]))
            except (TypeError, ValueError):
                resume_target_index = 0
        if resume_state.get("page") is not None:
            try:
                resume_start_page = max(1, int(resume_state["page"]))
            except (TypeError, ValueError):
                resume_start_page = 1

        pages_fetched = 0
        cards_seen = 0
        listings_staged = 0
        targets_run = 0
        stalled_targets: list[str] = []
        global_seen_ids: set[str] = set()
        staged_job_ids: set[str] = set()
        page_budget_lock = asyncio.Lock()
        coordinator = IsolatedWorkerPoolCoordinator()
        queue: asyncio.Queue[tuple[int, dict[str, Any], int]] = asyncio.Queue()
        for idx, target in enumerate(targets):
            if idx < resume_target_index:
                continue
            start_page = resume_start_page if idx == resume_target_index else 1
            queue.put_nowait((idx, target, start_page))

        async def _listing_worker(worker_idx: int) -> None:
            nonlocal pages_fetched, cards_seen, listings_staged, targets_run
            pacer = _GenericPolitePacer(
                config=resolved_pacing,
                enabled=enable_pacing,
                stop_event=coordinator.stop_event,
            )
            reusing_cdp_browser = is_browser and reuse_open_browser
            client, proxy_lease = await _make_client_and_proxy(
                acquire_proxy=not reusing_cdp_browser
            )
            proxy_url = proxy_lease.proxy_url if proxy_lease is not None else None
            browser_cm = _make_browser_runner(worker_idx, proxy_lease) if is_browser else None
            async with client:
                try:
                    if browser_cm is not None:
                        try:
                            await browser_cm.__aenter__()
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
                    while not coordinator.should_stop() and not _is_cancelled(cancel_check):
                        try:
                            target_idx, target, start_page = queue.get_nowait()
                        except asyncio.QueueEmpty:
                            break
                        try:
                            targets_run += 1
                            consecutive_empty = 0
                            target_with_proxy = (
                                {**target, "proxy_url": proxy_url}
                                if proxy_url
                                else target
                            )
                            for page_num in range(start_page, max(1, int(max_pages)) + 1):
                                if coordinator.should_stop() or _is_cancelled(cancel_check):
                                    break
                                can_proceed = await pacer.before_request(
                                    cancel_check=cancel_check
                                )
                                if not can_proceed:
                                    break
                                async with page_budget_lock:
                                    if pages_fetched >= effective_page_cap:
                                        break
                                    pages_fetched += 1

                                try:
                                    page_result = await resolved_connector.fetch_listing_page(
                                        client,
                                        target_with_proxy,
                                        page=page_num,
                                        browser_runner=browser_cm,
                                    )
                                except SourceBlockedError as exc:
                                    await _report_proxy_block(
                                        resolved_proxy,
                                        stage="listing_page",
                                        lease=proxy_lease,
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
                                            "Skipping dead listing target source=%s classification_id=%s page=%s status=%s url=%s",
                                            resolved_source,
                                            target.get("classification_id"),
                                            page_num,
                                            status_code,
                                            exc.request.url if exc.request is not None else "",
                                        )
                                        break
                                    await _report_proxy_http_failure(
                                        resolved_proxy,
                                        stage="listing_page",
                                        lease=proxy_lease,
                                        status_code=status_code,
                                    )
                                    raise
                                except httpx.HTTPError:
                                    await _report_proxy_network_failure(
                                        resolved_proxy,
                                        stage="listing_page",
                                        lease=proxy_lease,
                                    )
                                    raise

                                await _report_proxy_success(
                                    resolved_proxy,
                                    stage="listing_page",
                                    lease=proxy_lease,
                                )

                                new_in_page = 0
                                for rank, card in enumerate(page_result.cards, start=1):
                                    cards_seen += 1
                                    if card.source_job_id not in global_seen_ids:
                                        global_seen_ids.add(card.source_job_id)
                                        new_in_page += 1
                                    payload = card.to_listing_payload()
                                    staged_id = _stage_listing(
                                        resolved_factory,
                                        crawl_job_uuid=crawl_job_uuid,
                                        source_site=resolved_source,
                                        card_payload=payload,
                                        classification_id=card.source_classification_id
                                        or target.get("classification_id"),
                                        classification_name=card.source_classification_name
                                        or target.get("classification_name"),
                                        listing_page=page_num,
                                        listing_rank=rank,
                                    )
                                    if (
                                        staged_id is not None
                                        and card.source_job_id not in staged_job_ids
                                    ):
                                        staged_job_ids.add(card.source_job_id)
                                        listings_staged += 1

                                _record_progress(
                                    resolved_factory,
                                    crawl_job_uuid=crawl_job_uuid,
                                    metrics_patch={
                                        "pages_processed": pages_fetched,
                                        "job_ids_collected": cards_seen,
                                        "listings_staged": listings_staged,
                                    },
                                )

                                if new_in_page == 0:
                                    consecutive_empty += 1
                                    if (
                                        page_result.has_more
                                        and consecutive_empty >= STALLED_CONSECUTIVE_PAGES
                                    ):
                                        stalled_targets.append(
                                            str(target.get("classification_id") or target_idx)
                                        )
                                        break
                                else:
                                    consecutive_empty = 0

                                if not page_result.has_more or not page_result.cards:
                                    break
                        finally:
                            queue.task_done()
                except (WorkerPoolStopped, CrawlCancellationRequested):
                    return
                finally:
                    if browser_cm is not None:
                        await browser_cm.close()

        worker_count = min(effective_concurrency, max(1, queue.qsize()))
        if queue.qsize() > 0:
            await asyncio.gather(*(_listing_worker(i + 1) for i in range(worker_count)))

        if coordinator.first_manual_action is not None:
            raise coordinator.first_manual_action

        return {
            "status": "cancelled" if _is_cancelled(cancel_check) else "completed",
            "source_site": resolved_source,
            "crawl_phase": "listing",
            "pages_fetched": pages_fetched,
            "cards_seen": cards_seen,
            "listings_staged": listings_staged,
            "targets_run": targets_run,
            "stalled_targets": stalled_targets,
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
    backlog_items = _load_detail_backlog_items(
        resolved_factory,
        source_site=resolved_source,
        detail_runtime_plan=detail_runtime_plan,
        detail_run_cap=effective_cap,
    )

    sync_buffer, sync_summary = _build_meilisearch_sync_buffer(
        sync_meilisearch=sync_meilisearch,
        session_factory=resolved_factory,
    )
    jobs_created = 0
    jobs_updated = 0
    jobs_skipped = 0
    jobs_failed = 0
    hydrated_count = 0
    fetched_count = 0

    coordinator = IsolatedWorkerPoolCoordinator()
    detail_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    for item in backlog_items:
        detail_queue.put_nowait(item)

    hydrates_by_spec = bool(
        resolved_connector.payload_hydrates_detail
        or (spec is not None and spec.payload_hydrates_detail)
    )

    async def _detail_worker(worker_idx: int) -> None:
        nonlocal jobs_created, jobs_updated, jobs_skipped, jobs_failed
        nonlocal hydrated_count, fetched_count

        pacer = _GenericPolitePacer(
            config=resolved_pacing,
            enabled=enable_pacing and not hydrates_by_spec,
            stop_event=coordinator.stop_event,
        )
        needs_browser = is_browser and not hydrates_by_spec
        reusing_cdp_browser = needs_browser and reuse_open_browser
        should_use_proxy = resolved_proxy.enabled and not reusing_cdp_browser
        client, proxy_lease = await _make_client_and_proxy(
            acquire_proxy=should_use_proxy and not hydrates_by_spec
        )
        browser_cm = None
        try:
            await client.__aenter__()
            if needs_browser:
                browser_cm = _make_browser_runner(worker_idx, proxy_lease)
            try:
                if browser_cm is not None:
                    try:
                        await browser_cm.__aenter__()
                    except SourceBlockedError as exc:
                        detail_resume_ctx: dict[str, Any] = {}
                        if resume_state.get("listing_id") is not None:
                            detail_resume_ctx["listing_id"] = resume_state["listing_id"]
                        if resume_state.get("source_job_id") is not None:
                            detail_resume_ctx["source_job_id"] = resume_state["source_job_id"]
                        coordinator.signal_manual_action(
                            _build_manual_action_from_block(
                                source_site=resolved_source,
                                stage="detail",
                                exc=exc,
                                resume_context=detail_resume_ctx,
                            )
                        )
                        return
                while not coordinator.should_stop() and not _is_cancelled(cancel_check):
                    try:
                        item = detail_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                    try:
                        listing_id = item["listing_id"]
                        listing_ids = item.get("listing_ids") or [listing_id]
                        card_payload = item["payload"]
                        detail_obj: JobDetailData | None = None

                        if hydrates_by_spec or bool(card_payload.get("has_full_detail")):
                            detail_obj = resolved_connector.hydrate_detail_from_listing(
                                card_payload
                            )
                            if detail_obj is not None:
                                hydrated_count += 1

                        if detail_obj is None:
                            can_proceed = await pacer.before_request(
                                cancel_check=cancel_check
                            )
                            if not can_proceed:
                                break
                            try:
                                if should_use_proxy and (
                                    proxy_lease is None
                                    or not _is_proxy_lease_usable(resolved_proxy, proxy_lease)
                                ):
                                    proxy_lease = None
                                    if browser_cm is not None:
                                        await browser_cm.close()
                                        browser_cm = None
                                    await client.aclose()
                                    client, new_lease = await _make_client_and_proxy(
                                        acquire_proxy=True
                                    )
                                    await client.__aenter__()
                                    if needs_browser:
                                        browser_cm = _make_browser_runner(worker_idx, new_lease)
                                        await browser_cm.__aenter__()
                                    # Only reuse a replacement once both transports are ready.
                                    proxy_lease = new_lease
                                detail_obj = await resolved_connector.fetch_job_detail(
                                    client,
                                    card_payload,
                                    browser_runner=browser_cm,
                                )
                                fetched_count += 1
                            except SourceBlockedError as exc:
                                await _report_proxy_block(
                                    resolved_proxy,
                                    stage="detail_page",
                                    lease=proxy_lease,
                                    exc=exc,
                                )
                                _mark_listing_detail_status(
                                    resolved_factory,
                                    listing_ids=listing_ids,
                                    status="manual_action_required",
                                    crawl_job_uuid=crawl_job_uuid,
                                    error_message=str(exc),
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
                                    lease=proxy_lease,
                                    status_code=status_code,
                                )
                                raise
                            except httpx.HTTPError:
                                await _report_proxy_network_failure(
                                    resolved_proxy,
                                    stage="detail_page",
                                    lease=proxy_lease,
                                )
                                raise

                            await _report_proxy_success(
                                resolved_proxy,
                                stage="detail_page",
                                lease=proxy_lease,
                            )

                        outcome = await asyncio.to_thread(
                            _ingest_generic_detail,
                            source_site=resolved_source,
                            detail=detail_obj,
                            crawl_job_id=crawl_job_id,
                            listing_id=listing_id,
                            session_factory=resolved_factory,
                            sync_buffer=sync_buffer,
                        )
                        action = str(outcome.get("action") or "").lower()
                        if action == "created":
                            jobs_created += 1
                        elif action == "updated":
                            jobs_updated += 1
                        else:
                            jobs_skipped += 1
                        _mark_listing_detail_status(
                            resolved_factory,
                            listing_ids=listing_ids,
                            status="completed",
                            crawl_job_uuid=crawl_job_uuid,
                            published_job_id=outcome.get("job_id"),
                        )
                    except httpx.HTTPStatusError as exc:
                        status_code = (
                            exc.response.status_code if exc.response is not None else None
                        )
                        listing_ids = item.get("listing_ids") or [item["listing_id"]]
                        if status_code in {404, 410}:
                            logger.info(
                                "Detail target terminal unavailable source=%s job=%s status=%s",
                                resolved_source,
                                item.get("source_job_id"),
                                status_code,
                            )
                            _mark_listing_detail_status(
                                resolved_factory,
                                listing_ids=listing_ids,
                                status="terminal_unavailable",
                                crawl_job_uuid=crawl_job_uuid,
                                error_message=str(exc),
                            )
                        else:
                            jobs_failed += 1
                            logger.warning(
                                "Detail crawl error source=%s job=%s: %s",
                                resolved_source,
                                item.get("source_job_id"),
                                exc,
                            )
                            _mark_listing_detail_status(
                                resolved_factory,
                                listing_ids=listing_ids,
                                status="failed",
                                crawl_job_uuid=crawl_job_uuid,
                                error_message=str(exc),
                            )
                    except CrawlCancellationRequested:
                        return
                    except InvalidIngestPayloadError as exc:
                        jobs_failed += 1
                        _mark_listing_detail_status(
                            resolved_factory,
                            listing_ids=item.get("listing_ids") or [item["listing_id"]],
                            status="failed",
                            crawl_job_uuid=crawl_job_uuid,
                            error_message=str(exc),
                        )
                    except Exception as exc:  # noqa: BLE001
                        jobs_failed += 1
                        logger.warning(
                            "Detail crawl error source=%s job=%s: %s",
                            resolved_source,
                            item.get("source_job_id"),
                            exc,
                        )
                        _mark_listing_detail_status(
                            resolved_factory,
                            listing_ids=item.get("listing_ids") or [item["listing_id"]],
                            status="failed",
                            crawl_job_uuid=crawl_job_uuid,
                            error_message=str(exc),
                        )
                    finally:
                        detail_queue.task_done()
            except (WorkerPoolStopped, CrawlCancellationRequested):
                return
            finally:
                if browser_cm is not None:
                    await browser_cm.close()
        finally:
            await client.aclose()

    try:
        if backlog_items:
            worker_count = min(effective_concurrency, len(backlog_items))
            await asyncio.gather(*(_detail_worker(i + 1) for i in range(worker_count)))
    finally:
        if sync_buffer is not None:
            sync_buffer.flush()

    settled_completed = jobs_created + jobs_updated + jobs_skipped
    detail_snapshot_metrics: dict[str, Any] = {
        "detail_run_completed": settled_completed,
        "detail_run_failed": jobs_failed,
        "detail_run_manual_action_required": 1 if coordinator.first_manual_action is not None else 0,
        "detail_target_rows": len(backlog_items),
    }
    if detail_runtime_plan is not None:
        plan_targets = list(getattr(detail_runtime_plan, "targets", ()) or ())
        target_count = len(plan_targets)
        primary_ids: list[UUID] = []
        for target in plan_targets:
            t_lids = getattr(target, "listing_ids", None)
            if t_lids:
                primary_ids.append(t_lids[0])
            else:
                lid = getattr(target, "listing_id", None)
                if lid is not None:
                    primary_ids.append(lid)
        snap_completed = 0
        snap_failed = 0
        snap_manual = 0
        snap_unavailable = 0
        if primary_ids:
            db_snap = resolved_factory()
            try:
                rows_by_id = {
                    row.id: row
                    for row in db_snap.query(CrawlJobListing)
                    .filter(CrawlJobListing.id.in_(primary_ids))
                    .all()
                }
                for pid in primary_ids:
                    row = rows_by_id.get(pid)
                    st = str(getattr(row, "detail_status", "") or "").strip().lower()
                    if st == "completed":
                        snap_completed += 1
                    elif st == "failed":
                        snap_failed += 1
                    elif st == "manual_action_required":
                        snap_manual += 1
                    elif st == "terminal_unavailable":
                        snap_unavailable += 1
            finally:
                db_snap.close()
        snap_remaining = max(
            target_count - snap_completed - snap_failed - snap_unavailable,
            0,
        )
        cutoff_at = getattr(detail_runtime_plan, "snapshot_cutoff_at", None)
        run_cap = int(
            getattr(detail_runtime_plan, "complete_run_cap", None) or target_count
        )
        detail_snapshot_metrics.update(
            {
                "detail_target_rows": target_count,
                "detail_snapshot_target_count": target_count,
                "detail_snapshot_fetched_count": snap_completed,
                "detail_snapshot_failed_count": snap_failed,
                "detail_snapshot_manual_action_count": snap_manual,
                "detail_snapshot_unavailable_count": snap_unavailable,
                "detail_snapshot_remaining_count": snap_remaining,
                "detail_run_cap": run_cap,
            }
        )
        if cutoff_at is not None:
            detail_snapshot_metrics["detail_snapshot_cutoff_at"] = (
                cutoff_at.isoformat() if hasattr(cutoff_at, "isoformat") else str(cutoff_at)
            )

    _record_progress(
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
        },
    )

    if coordinator.first_manual_action is not None:
        raise coordinator.first_manual_action

    return {
        "status": "cancelled" if _is_cancelled(cancel_check) else "completed",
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
        "cards_seen": len(backlog_items),
        "listings_staged": 0,
        "targets_run": 0,
        "stalled_targets": [],
        **detail_snapshot_metrics,
    }
