import asyncio
import logging
import math
import uuid
from collections.abc import Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Dict, Iterable, List, Optional, TypedDict, TypeVar, cast as typing_cast

from sqlalchemy import String, and_, case, cast, exists, func, insert, or_, select, text, true, update
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.orm import Session, aliased, defer
from sqlalchemy.sql import ColumnElement

from app.database import runtime_table_names
from app.job_intelligence.enrichment_evidence import (
    JobEnrichmentEvidence,
    MANUAL_ORIGIN,
    SOCIAL_POST_ORIGIN,
    source_enrichment_input_fingerprint_expression,
)
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.enrichment_run import RECOVERABLE_JOB_RUNS, EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import (
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.search.meilisearch_service import (
    BatchedMeilisearchSyncBuffer,
    schedule_post_commit_job_sync,
)
from app.search.posted_date_filters import apply_posted_date_filters
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from app.services.enrichment_dispatch import request_job_enrichment
from app.services.enrichment_metrics import measure_execution, record_selection
from app.services.job_item_order import JobItemOrder, pending_items
from app.services.job_reuse import exact_plan, publish_match
from app.utils.run_metrics import capture_totals, increment, timed
from app.utils.async_work import await_owned, gather_workers, run_sync_step
from app.utils.db_transactions import after_commit_once, release_implicit_read
from app.utils.time import utc_now_naive
from app.workers.event_types import INGEST_ITEM_SETTLED_EVENT_TYPE
from app.workflows.prefect_runtime import PREFECT_TERMINAL_STATES, PrefectOrchestrator

_PreflightJobT = TypeVar("_PreflightJobT", Job, SimpleNamespace)
ACTIVE_RUN_STATUSES = ("pending", "running", "stopping")
TERMINAL_RUN_STATUSES = (
    "completed",
    "completed_with_failures",
    "completed_with_exclusions",
    "failed",
    "cancelled",
)
RESERVED_RUN_STATUSES = ("waiting", *ACTIVE_RUN_STATUSES)
ACTIVE_SLOT_LOCK_KEY = "job_scraper:enrichment_run:active_slot"
TERMINAL_PREFECT_FLOW_STATES = PREFECT_TERMINAL_STATES | {"NOT_FOUND"}
ORPHANED_STOPPING_GRACE_SECONDS = 300
# Only after a fatal error. Custom providers need not have the gateway's
# request deadlines, so a non-returning peer must not hold the run forever.
EXTERNAL_ABORT_GRACE_SECONDS = 0.5

logger = logging.getLogger(__name__)

_TRANSIENT_RESULT_ERROR_MARKERS = (
    "429",
    "500",
    "502",
    "503",
    "504",
    "524",
    "rate limit",
    "too many requests",
    "timeout",
    "timed out",
    "connection reset",
    "connection aborted",
    "connection error",
    "unavailable",
    "upstream request failed",
)


def _is_transient_enrichment_error(result: Dict[str, object]) -> bool:
    if result.get("status") in {"success", "excluded"}:
        return False
    combined = f"{result.get('error_code') or ''} {result.get('error') or ''}".lower()
    return any(marker in combined for marker in _TRANSIENT_RESULT_ERROR_MARKERS)


def _is_retryable_db_contention(exc: BaseException) -> bool:
    if not isinstance(exc, (OperationalError, DBAPIError)):
        return False
    orig = getattr(exc, "orig", None)
    pgcode = getattr(orig, "pgcode", None)
    if pgcode in {"40P01", "40001"}:
        return True
    message = str(exc).lower()
    return (
        "deadlock detected" in message
        or "could not serialize access" in message
        or "database is locked" in message
    )


def _resolve_db_session_budget(bind: Any, max_workers: int) -> int:
    pool = getattr(bind, "pool", None)
    size_fn = getattr(pool, "size", None)
    if not callable(size_fn):
        return max(1, int(max_workers))
    try:
        pool_size = int(size_fn())
    except (TypeError, ValueError):
        return max(1, int(max_workers))
    if pool_size <= 0:
        return max(1, int(max_workers))
    max_overflow = max(0, int(getattr(pool, "_max_overflow", 0) or 0))
    capacity = pool_size + max_overflow
    budget = max(1, capacity - 3) if capacity >= 4 else 1
    return max(1, min(int(max_workers), budget))


async def _run_sync_with_db_retry(
    operation,
    *args,
    rollback_fn=None,
    max_attempts: int = 3,
    **kwargs,
):
    for attempt in range(max_attempts):
        try:
            return await run_sync_step(operation, *args, **kwargs)
        except Exception as exc:
            if rollback_fn is not None:
                await run_sync_step(rollback_fn)
            if attempt + 1 >= max_attempts or not _is_retryable_db_contention(exc):
                raise
            with timed("retry_wait"):
                await asyncio.sleep(0.05 * (attempt + 1))


class AdaptiveConcurrencyController:
    """AIMD adaptive concurrency throttle for interactive AI enrichment runs."""

    def __init__(
        self,
        *,
        max_concurrency: int,
        min_concurrency: int | None = None,
        success_window: int = 8,
    ) -> None:
        self.max_concurrency = max(1, int(max_concurrency))
        default_min = (
            max(2, self.max_concurrency // 3) if self.max_concurrency >= 3 else 1
        )
        resolved_min = (
            default_min if min_concurrency is None else int(min_concurrency)
        )
        self.min_concurrency = max(1, min(resolved_min, self.max_concurrency))
        self.success_window = max(1, int(success_window))
        self._current_limit = self.max_concurrency
        self._in_flight = 0
        self._consecutive_successes = 0
        self._condition = asyncio.Condition()

    @property
    def current_limit(self) -> int:
        return self._current_limit

    def record_success(self) -> None:
        self._consecutive_successes += 1
        if (
            self._consecutive_successes >= self.success_window
            and self._current_limit < self.max_concurrency
        ):
            self._current_limit += 1
            self._consecutive_successes = 0

    def record_transient_failure(self) -> None:
        self._consecutive_successes = 0
        next_limit = max(self.min_concurrency, self._current_limit // 2)
        if next_limit < self._current_limit:
            self._current_limit = next_limit

    def record_non_transient_failure(self) -> None:
        self._consecutive_successes = 0

    @asynccontextmanager
    async def slot(self):
        async with self._condition:
            await self._condition.wait_for(
                lambda: self._in_flight < self._current_limit
            )
            self._in_flight += 1
        try:
            yield
        finally:
            async with self._condition:
                self._in_flight = max(0, self._in_flight - 1)
                self._condition.notify_all()


@dataclass(frozen=True)
class CrawlAutoRunAppendResult:
    run: EnrichmentRun
    action: str
    skipped_reason: str | None = None

    @property
    def id(self):
        return self.run.id

    def __getattr__(self, name):
        return getattr(self.run, name)


@dataclass(frozen=True)
class PendingJobFilters:
    source_sites: tuple[str, ...] = ()
    source_classification_ids: tuple[str, ...] = ()
    source_subclassification_ids: tuple[str, ...] = ()
    source_classification_names: tuple[str, ...] = ()
    source_subclassification_names: tuple[str, ...] = ()
    posted_date_from: date | None = None
    posted_date_to: date | None = None
    job_ids: tuple[str, ...] = ()

    @property
    def has_constraints(self) -> bool:
        return bool(
            self.source_sites
            or self.source_classification_ids
            or self.source_subclassification_ids
            or self.source_classification_names
            or self.source_subclassification_names
            or self.posted_date_from
            or self.posted_date_to
            or self.job_ids
        )


class _ExcludedTaxonomyGroup(TypedDict):
    source_classification_id: str | None
    source_classification_name: str | None
    count: int
    reason: str
    job_ids: list[str]


@dataclass(frozen=True)
class PendingSelectionReport:
    """Read-only, preflight-backed snapshot of one pending selection."""

    matching_pending_count: int
    selected_job_ids: tuple[str, ...]
    supported_job_ids: tuple[str, ...]
    excluded_reasons_by_job_id: dict[str, str]
    excluded_items: tuple[_ExcludedTaxonomyGroup, ...]

    @property
    def selected_item_count(self) -> int:
        return len(self.selected_job_ids)

    @property
    def effective_item_count(self) -> int:
        return len(self.supported_job_ids)

    @property
    def excluded_item_count(self) -> int:
        return len(self.excluded_reasons_by_job_id)

    def to_preview_payload(self) -> dict[str, object]:
        return {
            "matching_pending_count": self.matching_pending_count,
            "selected_item_count": self.selected_item_count,
            "effective_item_count": self.effective_item_count,
            "excluded_item_count": self.excluded_item_count,
            "excluded_items": [dict(item) for item in self.excluded_items],
        }


class ActiveEnrichmentRunError(RuntimeError):
    def __init__(self, run_id: str):
        self.run_id = run_id
        super().__init__(f"Enrichment run {run_id} already owns the active slot")


@dataclass
class _JobPublication:
    """Commit the prepared Job and its run progress using the same session."""

    run_id: str
    item_id: str
    job_id: uuid.UUID
    flow_id: str | None
    orchestrator: PrefectOrchestrator
    committed: bool | None = None

    def __call__(self, db: Session) -> bool:
        writer = EnrichmentRunService(db, prefect_orchestrator=self.orchestrator)
        writer.execution_flow_run_id = self.flow_id
        self.committed = writer._update_item_finished(
            self.run_id, self.item_id, {"status": "success"},
            defer_meilisearch_sync=True, expected_job_id=self.job_id,
        ) is not None
        return self.committed


class EnrichmentRunService:
    """Persist enrichment runs and their items."""

    def __init__(
        self,
        db: Session,
        *,
        prefect_orchestrator: PrefectOrchestrator | None = None,
    ):
        self.db = db
        self.crawl_job_repository = CrawlJobRepository()
        self.prefect_orchestrator = prefect_orchestrator or PrefectOrchestrator()
        self.execution_flow_run_id: str | None = None

    def _has_social_post_evidence_table(self) -> bool:
        return SocialPostJobEvidence.__tablename__ in runtime_table_names(self.db)

    def _query_corpus_jobs(self, *entities):
        # Evidence tables have at most one row per Job. Joining them preserves
        # cardinality and avoids expensive correlated EXISTS/JIT compilation.
        query = (
            self.db.query(*entities)
            .select_from(Job)
            .outerjoin(
                JobSourceAttributeProjection,
                JobSourceAttributeProjection.job_id == Job.id,
            )
            .outerjoin(ManualJobEvidence, ManualJobEvidence.job_id == Job.id)
        )
        if self._has_social_post_evidence_table():
            query = query.outerjoin(
                SocialPostJobEvidence,
                SocialPostJobEvidence.job_id == Job.id,
            )
        return query.outerjoin(
            JobRelatedJobsSnapshot, JobRelatedJobsSnapshot.source_job_id == Job.id
        ).filter(Job.is_deleted.is_(False))

    def _ai_actionable_predicate(self):
        clauses = [
            JobSourceAttributeProjection.job_id.is_not(None),
            and_(
                func.lower(Job.source_site) == MANUAL_ORIGIN,
                ManualJobEvidence.job_id.is_not(None),
                func.length(func.trim(func.coalesce(Job.description, ""))) > 0,
            ),
        ]
        if self._has_social_post_evidence_table():
            clauses.append(
                and_(
                    func.lower(Job.source_site) == SOCIAL_POST_ORIGIN,
                    SocialPostJobEvidence.job_id.is_not(None),
                    func.length(func.trim(func.coalesce(Job.description, ""))) > 0,
                )
            )
        return or_(*clauses)

    def _pending_evidence_predicate(self):
        has_social = self._has_social_post_evidence_table()
        non_source_origins = (
            (MANUAL_ORIGIN, SOCIAL_POST_ORIGIN) if has_social else (MANUAL_ORIGIN,)
        )
        bind = self.db.get_bind()
        is_postgresql = bind is not None and bind.dialect.name == "postgresql"
        source_hash_expr = (
            source_enrichment_input_fingerprint_expression(
                typing_cast(ColumnElement[str], JobSourceAttributeProjection.evidence_hash)
            )
            if is_postgresql
            else JobSourceAttributeProjection.evidence_hash
        )
        effective_source_hash_expr = func.coalesce(
            Job.source_enrichment_input_hash,
            source_hash_expr,
        )
        clauses = [
            Job.ai_enriched_at.is_(None),
            and_(
                func.lower(Job.source_site).not_in(non_source_origins),
                JobSourceAttributeProjection.job_id.is_not(None),
                case(
                    (Job.ai_enriched_at.is_(None), True),
                    (JobRelatedJobsSnapshot.source_evidence_hash.is_(None), True),
                    else_=(
                        JobRelatedJobsSnapshot.source_evidence_hash
                        != effective_source_hash_expr
                    ),
                ),
            ),
            and_(
                func.lower(Job.source_site) == MANUAL_ORIGIN,
                ManualJobEvidence.job_id.is_not(None),
                or_(
                    ManualJobEvidence.enriched_evidence_hash.is_(None),
                    ManualJobEvidence.enriched_evidence_hash
                    != ManualJobEvidence.evidence_hash,
                ),
            ),
        ]
        if has_social:
            clauses.append(
                and_(
                    func.lower(Job.source_site) == SOCIAL_POST_ORIGIN,
                    SocialPostJobEvidence.job_id.is_not(None),
                    or_(
                        SocialPostJobEvidence.enriched_evidence_hash.is_(None),
                        SocialPostJobEvidence.enriched_evidence_hash
                        != SocialPostJobEvidence.evidence_hash,
                    ),
                )
            )
        return or_(*clauses)

    def _query_ai_actionable_jobs(self, *entities):
        return self._query_corpus_jobs(*entities).filter(self._ai_actionable_predicate())

    def _acquire_active_slot_lock(self) -> None:
        if self.db.get_bind().dialect.name == "postgresql":
            self.db.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
                {"lock_key": ACTIVE_SLOT_LOCK_KEY},
            )

    def get_active_run(
        self, *, include_job_ids: bool = True
    ) -> Optional[EnrichmentRun]:
        query = self.db.query(EnrichmentRun)
        if not include_job_ids:
            query = query.options(defer(EnrichmentRun.job_ids, raiseload=True))
        return (
            query.filter(EnrichmentRun.status.in_(ACTIVE_RUN_STATUSES))
            .order_by(EnrichmentRun.created_at.asc(), EnrichmentRun.id.asc())
            .first()
        )

    def _get_prefect_flow_state_type(
        self, flow_run_id: str | None
    ) -> Optional[str]:
        if not flow_run_id:
            return None
        if not hasattr(self.prefect_orchestrator, "get_flow_run_state_type"):
            return None
        try:
            state_type = self.prefect_orchestrator.get_flow_run_state_type(flow_run_id)
        except Exception:  # noqa: BLE001
            return None
        normalized = str(state_type or "").strip().upper()
        return normalized or None

    def _is_prefect_flow_terminal(self, flow_run_id: str | None) -> bool:
        state_type = self._get_prefect_flow_state_type(flow_run_id)
        return state_type in TERMINAL_PREFECT_FLOW_STATES

    def reconcile_terminal_stopping_runs(self) -> int:
        """Settle orphaned 'stopping' runs and lingering active items on terminal runs."""
        try:
            if not release_implicit_read(self.db):
                return 0
            with self.db.begin():
                stopping_rows = (
                    self.db.query(
                        EnrichmentRun.id,
                        EnrichmentRun.prefect_flow_run_id,
                        EnrichmentRun.stop_requested_at,
                        EnrichmentRun.started_at,
                        EnrichmentRun.created_at,
                    )
                    .filter(EnrichmentRun.status == "stopping")
                    .all()
                )
                orphaned_terminal_ids = [
                    run_id
                    for (run_id,) in (
                        self.db.query(EnrichmentRun.id)
                        .filter(
                            EnrichmentRun.status.in_(TERMINAL_RUN_STATUSES),
                            exists().where(
                                EnrichmentRunItem.run_id == EnrichmentRun.id,
                                EnrichmentRunItem.status.in_(("pending", "running")),
                            ),
                        )
                        .all()
                    )
                ]
        except Exception:  # noqa: BLE001
            try:
                self.db.rollback()
            except Exception:  # noqa: BLE001
                pass
            return 0
        if not stopping_rows and not orphaned_terminal_ids:
            return 0

        settled = 0
        stale_stopping_cutoff = utc_now_naive() - timedelta(
            seconds=ORPHANED_STOPPING_GRACE_SECONDS
        )
        for run_id, flow_run_id, stop_requested_at, started_at, created_at in stopping_rows:
            if flow_run_id:
                if not self._is_prefect_flow_terminal(flow_run_id):
                    continue
                flow_filter = EnrichmentRun.prefect_flow_run_id == flow_run_id
            else:
                stop_anchor = stop_requested_at or started_at or created_at
                if stop_anchor is not None and stop_anchor > stale_stopping_cutoff:
                    continue
                flow_filter = EnrichmentRun.prefect_flow_run_id.is_(None)
            try:
                run = (
                    self.db.query(EnrichmentRun)
                    .filter(
                        EnrichmentRun.id == run_id,
                        flow_filter,
                        EnrichmentRun.status == "stopping",
                    )
                    .populate_existing()
                    .with_for_update()
                    .one_or_none()
                )
                if run is None or run.status != "stopping":
                    self.db.rollback()
                    continue
                self._finalize_stopping_run(run, error_message="Stopped by operator")
                self.db.commit()
                settled += 1
            except Exception:  # noqa: BLE001
                self.db.rollback()
                logger.debug(
                    "Best-effort stopping enrichment reconciliation skipped run_id=%s",
                    run_id,
                )

        for run_id in orphaned_terminal_ids:
            try:
                run = (
                    self.db.query(EnrichmentRun)
                    .filter(
                        EnrichmentRun.id == run_id,
                        EnrichmentRun.status.in_(TERMINAL_RUN_STATUSES),
                    )
                    .populate_existing()
                    .with_for_update()
                    .one_or_none()
                )
                if run is None or run.status not in TERMINAL_RUN_STATUSES:
                    self.db.rollback()
                    continue
                if self._reconcile_terminal_run_items(run):
                    self.db.commit()
                    settled += 1
                else:
                    self.db.rollback()
            except Exception:  # noqa: BLE001
                self.db.rollback()
                logger.debug(
                    "Best-effort terminal item reconciliation skipped run_id=%s",
                    run_id,
                )
        return settled

    def _require_active_slot(self) -> None:
        # A remote status check must not hold the global scheduling lock.
        self.reconcile_terminal_stopping_runs()
        self._acquire_active_slot_lock()
        active_run = self.get_active_run(include_job_ids=False)
        if active_run is not None:
            raise ActiveEnrichmentRunError(str(active_run.id or ""))

    def _reserved_job_exists(self):
        return (
            self.db.query(EnrichmentRunItem.id)
            .join(EnrichmentRun, EnrichmentRun.id == EnrichmentRunItem.run_id)
            .filter(
                EnrichmentRunItem.job_id == Job.id,
                EnrichmentRun.status.in_(RESERVED_RUN_STATUSES),
                EnrichmentRunItem.status.in_(("pending", "running")),
            )
            .exists()
        )

    def _query_pending_candidates(
        self, *entities, filters: PendingJobFilters | None = None,
        require_description: bool = False,
    ):
        normalized = filters or PendingJobFilters()
        pending = self._pending_evidence_predicate()
        if require_description:
            # A standalone WHERE on description can decompress every historical
            # Job before the snapshot join. Gate that read on evidence freshness.
            pending = case(
                (pending, func.length(func.trim(func.coalesce(Job.description, ""))) > 0),
                else_=False,
            )
        query = self._query_ai_actionable_jobs(*entities).filter(
            pending, ~self._reserved_job_exists(),
        )
        if normalized.job_ids:
            normalized_job_uuids = [
                jid if isinstance(jid, uuid.UUID) else uuid.UUID(str(jid))
                for jid in dict.fromkeys(normalized.job_ids)
                if str(jid).strip()
            ]
            if normalized_job_uuids:
                query = query.filter(Job.id.in_(normalized_job_uuids))
        non_source_selected = tuple(
            origin
            for origin in (MANUAL_ORIGIN, SOCIAL_POST_ORIGIN)
            if origin in normalized.source_sites
        )
        if normalized.source_sites:
            query = query.filter(
                func.lower(Job.source_site).in_(normalized.source_sites)
            )
        if normalized.source_classification_ids:
            predicate = Job.source_classification_paths.any(
                JobSourceClassificationPath.nodes.any(
                    and_(
                        JobSourceClassificationPathNode.source_position == 0,
                        JobSourceClassificationPathNode.source_classification_id.in_(
                            normalized.source_classification_ids
                        ),
                    )
                )
            )
            query = query.filter(
                or_(func.lower(Job.source_site).in_(non_source_selected), predicate)
                if non_source_selected
                else predicate
            )
        if normalized.source_subclassification_ids:
            predicate = Job.source_classification_paths.any(
                JobSourceClassificationPath.nodes.any(
                    and_(
                        JobSourceClassificationPathNode.source_position > 0,
                        JobSourceClassificationPathNode.source_classification_id.in_(
                            normalized.source_subclassification_ids
                        ),
                    )
                )
            )
            query = query.filter(
                or_(func.lower(Job.source_site).in_(non_source_selected), predicate)
                if non_source_selected
                else predicate
            )
        if normalized.source_classification_names:
            predicate = func.lower(Job.source_classification_name).in_(
                normalized.source_classification_names
            )
            query = query.filter(
                or_(func.lower(Job.source_site).in_(non_source_selected), predicate)
                if non_source_selected
                else predicate
            )
        if normalized.source_subclassification_names:
            predicate = func.lower(Job.source_subclassification_name).in_(
                normalized.source_subclassification_names
            )
            query = query.filter(
                or_(func.lower(Job.source_site).in_(non_source_selected), predicate)
                if non_source_selected
                else predicate
            )
        return apply_posted_date_filters(
            query,
            posted_date_from=normalized.posted_date_from,
            posted_date_to=normalized.posted_date_to,
        )

    def preview_pending_jobs(
        self, *, filters: PendingJobFilters, limit: int
    ) -> dict[str, object]:
        return self.inspect_pending_selection(
            filters=filters, limit=limit
        ).to_preview_payload()

    def count_pending_jobs(
        self,
        *,
        filters: PendingJobFilters | None = None,
        job_ids: Iterable[str] = (),
    ) -> int:
        """Return the current pending population without running taxonomy preflight."""
        query = self._query_pending_candidates(func.count(Job.id), filters=filters)
        normalized_job_ids = tuple(
            job_id if isinstance(job_id, uuid.UUID) else uuid.UUID(str(job_id))
            for job_id in job_ids
            if str(job_id).strip()
        )
        if normalized_job_ids:
            query = query.filter(Job.id.in_(normalized_job_ids))
        return int(query.scalar() or 0)

    def inspect_pending_selection(
        self, *, filters: PendingJobFilters, limit: int
    ) -> PendingSelectionReport:
        """Resolve one oldest-first pending slice and its taxonomy preflight."""
        matching_count = self.count_pending_jobs(filters=filters)
        selected_jobs = self._select_pending_job_summaries(filters=filters, limit=limit)
        supported_jobs, excluded_reasons, excluded_items = self._preflight_jobs(
            selected_jobs
        )
        return PendingSelectionReport(
            matching_pending_count=matching_count,
            selected_job_ids=tuple(str(job.id) for job in selected_jobs),
            supported_job_ids=tuple(str(job.id) for job in supported_jobs),
            excluded_reasons_by_job_id=dict(excluded_reasons),
            excluded_items=tuple(excluded_items),
        )

    @timed("selection")
    def _select_pending_job_summaries(
        self,
        *,
        filters: PendingJobFilters | None,
        limit: Optional[int],
    ) -> list[SimpleNamespace]:
        has_description = (
            func.length(func.trim(func.coalesce(Job.description, ""))) > 0
        ).label("has_description")
        query = self._query_pending_candidates(
            Job.id,
            func.lower(Job.source_site).label("source_site"),
            Job.source_classification_id,
            Job.source_classification_name,
            has_description,
            filters=filters,
        ).order_by(Job.created_at.asc(), Job.id.asc())
        if limit is not None:
            query = query.limit(limit)
        return [
            SimpleNamespace(
                id=row.id,
                source_site=row.source_site,
                source_classification_id=row.source_classification_id,
                source_classification_name=row.source_classification_name,
                has_description=bool(row.has_description),
            )
            for row in query.all()
        ]

    def _select_pending_jobs(
        self,
        *,
        filters: PendingJobFilters | None,
        limit: Optional[int],
    ) -> list[Job]:
        query = self._query_pending_candidates(Job, filters=filters).order_by(
            Job.created_at.asc(), Job.id.asc()
        )
        if limit is not None:
            query = query.limit(limit)
        return typing_cast(list[Job], query.all())

    @timed("preflight")
    def _preflight_jobs(
        self,
        jobs: Sequence[_PreflightJobT],
    ) -> tuple[list[_PreflightJobT], dict[str, str], list[_ExcludedTaxonomyGroup]]:
        supported: list[_PreflightJobT] = []
        excluded_reasons: dict[str, str] = {}
        grouped: dict[tuple[str | None, str | None, str], _ExcludedTaxonomyGroup] = {}
        support_by_job_id = JobEnrichmentEvidence(self.db).inspect_support_batch(
            typing_cast(Iterable[Job], jobs)
        )
        for job in jobs:
            is_supported, failure_reason = (
                support_by_job_id.get(job.id, (False, "job_enrichment_not_supported"))
                if isinstance(job.id, uuid.UUID)
                else (False, "job_enrichment_not_supported")
            )
            if is_supported:
                supported.append(job)
                continue
            reason = failure_reason or "job_enrichment_not_supported"
            job_id = str(job.id)
            excluded_reasons[job_id] = reason
            key = (
                job.source_classification_id,
                job.source_classification_name,
                reason,
            )
            item = grouped.setdefault(
                key,
                {
                    "source_classification_id": job.source_classification_id,
                    "source_classification_name": job.source_classification_name,
                    "count": 0,
                    "reason": reason,
                    "job_ids": [],
                },
            )
            item["count"] += 1
            item["job_ids"].append(job_id)
        return supported, excluded_reasons, list(grouped.values())

    def get_pending_filter_options(self) -> list[dict[str, object]]:
        candidates = self._query_pending_candidates(
            Job.id, func.lower(Job.source_site).label("source_site")
        ).subquery()
        rep_rows = (
            self.db.query(
                candidates.c.source_site,
                func.min(cast(JobSourceClassificationPath.id, String)),
            )
            .select_from(candidates)
            .outerjoin(
                JobSourceClassificationPath,
                JobSourceClassificationPath.job_id == candidates.c.id,
            )
            .group_by(
                candidates.c.source_site,
                JobSourceClassificationPath.path_fingerprint,
            )
            .order_by(candidates.c.source_site.asc())
            .all()
        )
        # Origin belongs to the pending Job, independently of optional paths.
        # A missing path/node yields a source-only option, including Manual Entry.
        paths: dict[tuple[str, str | None], dict[str, Any]] = {}
        rep_path_ids: list[uuid.UUID] = []
        for source_site, raw_path_id in rep_rows:
            if raw_path_id is None:
                paths.setdefault(
                    (source_site, None),
                    {"source_site": source_site, "nodes": []},
                )
                continue
            path_uuid = (
                raw_path_id
                if isinstance(raw_path_id, uuid.UUID)
                else uuid.UUID(str(raw_path_id))
            )
            rep_path_ids.append(path_uuid)
            paths.setdefault(
                (source_site, str(path_uuid)),
                {"source_site": source_site, "nodes": []},
            )

        if rep_path_ids:
            node_rows = (
                self.db.query(
                    func.lower(JobSourceClassificationPathNode.source_site),
                    JobSourceClassificationPathNode.path_id,
                    JobSourceClassificationPathNode.source_position,
                    JobSourceClassificationPathNode.source_classification_id,
                    JobSourceClassificationPathNode.label,
                )
                .filter(JobSourceClassificationPathNode.path_id.in_(rep_path_ids))
                .order_by(
                    JobSourceClassificationPathNode.path_id.asc(),
                    JobSourceClassificationPathNode.source_position.asc(),
                )
                .all()
            )
            for (
                source_site,
                path_id,
                source_position,
                classification_id,
                label,
            ) in node_rows:
                path = paths.get((source_site, str(path_id)))
                if path is None:
                    continue
                path["nodes"].append(
                    {
                        "source_position": int(source_position),
                        "source_classification_id": classification_id,
                        "label": label,
                    }
                )
        return list(paths.values())

    def _job_queue_counts_query(self):
        reserved = (
            self.db.query(EnrichmentRunItem.job_id)
            .join(EnrichmentRun, EnrichmentRun.id == EnrichmentRunItem.run_id)
            .filter(
                EnrichmentRun.status.in_(RESERVED_RUN_STATUSES),
                EnrichmentRunItem.status.in_(("pending", "running")),
            )
            .distinct()
            .subquery()
        )
        actionable = self._ai_actionable_predicate()
        manual = func.lower(Job.source_site) == MANUAL_ORIGIN
        pending = and_(
            actionable,
            self._pending_evidence_predicate(),
            reserved.c.job_id.is_(None),
        )
        missing_description = and_(
            manual,
            ManualJobEvidence.job_id.is_not(None),
            func.length(func.trim(func.coalesce(Job.description, ""))) == 0,
        )
        if self._has_social_post_evidence_table():
            missing_description = or_(
                missing_description,
                and_(
                    func.lower(Job.source_site) == SOCIAL_POST_ORIGIN,
                    SocialPostJobEvidence.job_id.is_not(None),
                    func.length(func.trim(func.coalesce(Job.description, ""))) == 0,
                ),
            )
        return (
            self._query_corpus_jobs(
                func.count(Job.id).label("total_jobs"),
                func.count(Job.ai_enriched_at).label("enriched_jobs"),
                func.count(case((
                    and_(actionable, Job.ai_enriched_at.is_not(None)), Job.id,
                ))).label("eligible_enriched_jobs"),
                func.count(case((actionable, Job.id))).label("ai_eligible_jobs"),
                func.count(case((pending, Job.id))).label("pending_jobs"),
                func.count(case((and_(manual, pending), Job.id))).label(
                    "manual_pending_jobs"
                ),
                func.count(case((missing_description, Job.id))).label(
                    "needs_job_description"
                ),
            )
            .outerjoin(reserved, reserved.c.job_id == Job.id)
        )

    def get_job_queue_counts(self) -> dict[str, int]:
        row = self._job_queue_counts_query().one()
        counts = {key: int(value or 0) for key, value in row._mapping.items()}
        return {
            **counts,
            "ineligible_jobs": max(counts["total_jobs"] - counts["ai_eligible_jobs"], 0),
        }

    @staticmethod
    def _normalize_execution_mode(execution_mode: str | None) -> str:
        normalized = str(execution_mode or "interactive").strip().lower() or "interactive"
        if normalized not in {"interactive", "batch"}:
            raise ValueError(f"Unsupported execution_mode: {execution_mode}")
        return normalized

    def create_post_scrape_run(
        self,
        job_ids: List[str],
        *,
        execution_mode: str = "interactive",
    ) -> EnrichmentRun:
        """Persist a post-scrape run for internal `jobs.id` UUID values."""
        self._acquire_active_slot_lock()
        initial_status = "waiting" if self.get_active_run() is not None else "pending"
        return self._create_run(
            source_type="post_scrape",
            job_ids=job_ids,
            initial_status=initial_status,
            execution_mode=execution_mode,
        )

    def _create_run(
        self,
        source_type: str,
        job_ids: List[str],
        *,
        trigger_crawl_job_id: str | uuid.UUID | None = None,
        initial_status: str = "pending",
        excluded_reasons_by_job_id: dict[str, str] | None = None,
        run_snapshot: dict[str, object] | None = None,
        execution_mode: str = "interactive",
        provider_batch_id: str | None = None,
        prefect_flow_run_id: str | None = None,
    ) -> EnrichmentRun:
        """Persist a run and its pending items for internal `jobs.id` UUID values."""
        normalized_mode = self._normalize_execution_mode(execution_mode)
        normalized_job_ids = [str(job_id) for job_id in job_ids]
        item_count = len(normalized_job_ids)
        excluded_reasons = excluded_reasons_by_job_id or {}
        excluded_count = sum(
            1 for job_id in normalized_job_ids if job_id in excluded_reasons
        )
        pending_count = item_count - excluded_count
        effective_status = initial_status
        if (
            excluded_count
            and pending_count == 0
            and initial_status in {"pending", "waiting"}
        ):
            effective_status = "completed_with_exclusions"
        completed_at = (
            utc_now_naive() if effective_status == "completed_with_exclusions" else None
        )
        run = EnrichmentRun(
            source_type=source_type,
            trigger_crawl_job_id=typing_cast(
                Any,
                uuid.UUID(str(trigger_crawl_job_id)) if trigger_crawl_job_id else None,
            ),
            status=effective_status,
            job_ids=normalized_job_ids,
            total_items=item_count,
            pending_items=pending_count,
            completed_items=0,
            failed_items=0,
            cancelled_items=0,
            excluded_items=excluded_count,
            completed_at=completed_at,
            run_snapshot=run_snapshot,
        )
        if hasattr(EnrichmentRun, "execution_mode"):
            run.execution_mode = normalized_mode
        if hasattr(EnrichmentRun, "provider_batch_id") and provider_batch_id is not None:
            run.provider_batch_id = provider_batch_id
        if hasattr(EnrichmentRun, "prefect_flow_run_id") and prefect_flow_run_id is not None:
            run.prefect_flow_run_id = prefect_flow_run_id
        self.db.add(run)
        self.db.flush()

        item_created_at = utc_now_naive()
        item_rows = [
            {
                "id": str(uuid.uuid4()),
                "run_id": run.id,
                "job_id": uuid.UUID(job_id),
                "position": position,
                "status": ("excluded" if job_id in excluded_reasons else "pending"),
                "error_message": excluded_reasons.get(job_id),
                "attempt_count": 0,
                "created_at": item_created_at,
            }
            for position, job_id in enumerate(normalized_job_ids)
        ]
        for start in range(0, len(item_rows), 1000):
            self.db.execute(
                insert(EnrichmentRunItem),
                item_rows[start : start + 1000],
            )

        self.db.flush()
        return run

    def create_post_scrape_run_for_batch(
        self,
        job_ids: List[str],
        *,
        execution_mode: str = "interactive",
    ) -> Optional[EnrichmentRun]:
        """Create a post-scrape run only when the scrape batch persisted rows."""
        if not job_ids:
            return None

        return self.create_post_scrape_run(
            job_ids=job_ids,
            execution_mode=execution_mode,
        )

    def create_manual_job_run(self, job_id: str) -> EnrichmentRun:
        """Create the internal run used by the manual-job creation workflow."""
        self._require_active_slot()
        return self._create_run(source_type="manual_job_create", job_ids=[job_id])

    def create_manual_pending_run(
        self,
        limit: Optional[int] = None,
        *,
        filters: PendingJobFilters | None = None,
        execution_mode: str = "interactive",
    ) -> Optional[EnrichmentRun]:
        """Create a manual run from filtered pending unenriched jobs."""
        self._require_active_slot()
        with capture_totals() as totals:
            selected_jobs = self._select_pending_job_summaries(filters=filters, limit=limit)
            if not selected_jobs:
                return None
            _, excluded_reasons_by_job_id, _ = self._preflight_jobs(selected_jobs)
            run = self._create_run(
                source_type="manual_pending",
                job_ids=[str(job.id) for job in selected_jobs],
                excluded_reasons_by_job_id=excluded_reasons_by_job_id,
                execution_mode=execution_mode,
            )
        record_selection(self.db, "job_ai", str(run.id), totals)
        return run

    def get_crawl_auto_run(self, crawl_job_id: str) -> Optional[EnrichmentRun]:
        crawl_job_uuid = uuid.UUID(str(crawl_job_id))
        return (
            self.db.query(EnrichmentRun)
            .filter(
                EnrichmentRun.source_type == "crawl_auto",
                EnrichmentRun.trigger_crawl_job_id == crawl_job_uuid,
            )
            .order_by(
                EnrichmentRun.created_at.desc(),
                EnrichmentRun.id.desc(),
            )
            .first()
        )

    def append_job_to_crawl_auto_run(
        self, *, crawl_job_id: str, job_id: str
    ) -> CrawlAutoRunAppendResult:
        crawl_job_uuid = uuid.UUID(str(crawl_job_id))
        job_uuid = uuid.UUID(str(job_id))
        run = self.get_crawl_auto_run(str(crawl_job_uuid))
        if run is None:
            run = self._create_run(
                source_type="crawl_auto",
                job_ids=[],
                trigger_crawl_job_id=crawl_job_uuid,
                initial_status="waiting",
            )
            run.total_items = 0
            run.pending_items = 0
            run.completed_items = 0
            run.failed_items = 0
            run.job_ids = []
            run.excluded_items = 0
            self.db.flush()

        existing_item = (
            self.db.query(EnrichmentRunItem)
            .filter(
                EnrichmentRunItem.run_id == run.id,
                EnrichmentRunItem.job_id == job_uuid,
            )
            .first()
        )
        if existing_item is not None:
            return CrawlAutoRunAppendResult(run=run, action="duplicate")

        if run.status not in {"waiting", "pending"}:
            return CrawlAutoRunAppendResult(
                run=run,
                action="skipped_terminal",
                skipped_reason=f"run_status={run.status}",
            )

        next_position = len(list(run.job_ids or []))
        run.job_ids = list(run.job_ids or []) + [str(job_uuid)]
        run.total_items = int(run.total_items or 0) + 1
        run.pending_items = int(run.pending_items or 0) + 1
        self.db.add(
            EnrichmentRunItem(
                run_id=run.id,
                job_id=typing_cast(Any, job_uuid),
                position=next_position,
                status="pending",
            )
        )
        self.db.flush()
        return CrawlAutoRunAppendResult(run=run, action="added")

    def request_run_execution(
        self, run_id: str, *, source_service: str = "ai-api"
    ) -> bool:
        """Request a pending run, waiting for the outer commit on automatic promotion."""
        return request_job_enrichment(
            self.db, run_id, self.prefect_orchestrator.trigger_job_enrichment_flow,
        )

    def request_ready_pending_runs(
        self, *, source_service: str = "enrichment-worker"
    ) -> int:
        self.promote_next_ready_waiting_run(source_service=source_service)
        pending_runs = (
            self.db.query(EnrichmentRun)
            .filter(EnrichmentRun.status == "pending")
            .order_by(EnrichmentRun.created_at.asc(), EnrichmentRun.id.asc())
            .all()
        )
        requested_count = 0
        for run in pending_runs:
            gate = self.describe_pending_gate(run)
            if gate is None or gate.get("reason") != "queued_for_execution":
                continue
            assert isinstance(run.id, str)
            if self.request_run_execution(run.id, source_service=source_service):
                requested_count += 1
        return requested_count

    def promote_next_ready_waiting_run(
        self,
        *,
        source_service: str = "enrichment-worker",
    ) -> Optional[EnrichmentRun]:
        """Promote the oldest ready automatic run when the active slot is free."""
        self._acquire_active_slot_lock()
        if self.get_active_run() is not None:
            return None

        waiting_runs = (
            self.db.query(EnrichmentRun)
            .filter(EnrichmentRun.status == "waiting")
            .order_by(EnrichmentRun.created_at.asc(), EnrichmentRun.id.asc())
            .all()
        )
        for run in waiting_runs:
            gate = self.describe_pending_gate(run)
            if gate is None or gate.get("reason") != "queued_for_execution":
                continue
            run.status = "pending"
            self.db.flush()
            assert isinstance(run.id, str)
            self.request_run_execution(run.id, source_service=source_service)
            return run
        return None

    def request_crawl_auto_run_if_ready(self, crawl_job_id: str) -> bool:
        crawl_job_uuid = uuid.UUID(str(crawl_job_id))
        crawl_job = (
            self.db.query(CrawlJob).filter(CrawlJob.id == crawl_job_uuid).first()
        )
        run = self.get_crawl_auto_run(str(crawl_job_uuid))
        if crawl_job is None or run is None:
            return False
        gate = self.describe_pending_gate(run, crawl_job=crawl_job)
        if gate is None:
            return False
        if gate["reason"] != "queued_for_execution":
            return False
        if run.status == "waiting":
            promoted = self.promote_next_ready_waiting_run()
            return promoted is not None and promoted.id == run.id
        assert isinstance(run.id, str)
        return self.request_run_execution(run.id, source_service="enrichment-worker")

    @staticmethod
    def _pending_gate_static_reason(
        run: EnrichmentRun,
    ) -> tuple[bool, Dict[str, object] | None]:
        """Return (needs_crawl_lookup, static_gate_result) before querying runtime/crawl tables."""
        if (
            str(run.status or "").lower() not in {"waiting", "pending"}
            or run.started_at is not None
        ):
            return False, None

        if not run.total_items:
            return False, {
                "reason": "queued_for_execution",
            }

        if run.source_type != "crawl_auto" or run.trigger_crawl_job_id is None:
            return False, {
                "reason": "queued_for_execution",
            }

        return True, None

    @staticmethod
    def _safe_non_negative_int(value: Any) -> int:
        if value is None or isinstance(value, bool):
            return 0
        if isinstance(value, float) and not math.isfinite(value):
            return 0
        try:
            return max(int(value), 0)
        except (TypeError, ValueError, OverflowError):
            return 0

    @staticmethod
    def _evaluate_crawl_auto_pending_gate(
        run: EnrichmentRun,
        *,
        runtime_ready: bool,
        resolved_crawl_job: CrawlJob | None,
        settled_event_count: int,
    ) -> Dict[str, object]:
        if not runtime_ready:
            return {
                "reason": "waiting_for_ai_runtime",
            }

        if resolved_crawl_job is None:
            return {
                "reason": "waiting_for_crawl_completion",
                "crawl_job_status": "missing",
            }

        if resolved_crawl_job.status not in {"completed", "failed"}:
            return {
                "reason": "waiting_for_crawl_completion",
                "crawl_job_status": str(resolved_crawl_job.status or "unknown"),
            }

        metrics = dict(resolved_crawl_job.metrics or {})
        items_emitted = EnrichmentRunService._safe_non_negative_int(
            metrics.get("items_emitted")
        )
        ingest_items_seen = EnrichmentRunService._safe_non_negative_int(
            metrics.get("ingest_items_seen")
        )
        ingest_items_failed = EnrichmentRunService._safe_non_negative_int(
            metrics.get("ingest_items_failed")
        )
        ingest_dead_lettered = EnrichmentRunService._safe_non_negative_int(
            metrics.get("ingest_dead_lettered")
        )
        effective_ingest_items_seen = max(
            ingest_items_seen,
            EnrichmentRunService._safe_non_negative_int(run.total_items),
        )
        ingest_items_settled = effective_ingest_items_seen + max(
            ingest_items_failed, ingest_dead_lettered
        )
        safe_settled = EnrichmentRunService._safe_non_negative_int(settled_event_count)
        if safe_settled > 0:
            ingest_items_settled = max(ingest_items_settled, safe_settled)
        if items_emitted > 0 and ingest_items_settled < items_emitted:
            return {
                "reason": "waiting_for_ingest_settle",
                "emitted_items": items_emitted,
                "settled_items": ingest_items_settled,
                "crawl_job_status": str(resolved_crawl_job.status or "unknown"),
            }

        return {
            "reason": "queued_for_execution",
        }

    def describe_pending_gate(
        self,
        run: EnrichmentRun,
        *,
        crawl_job: CrawlJob | None = None,
    ) -> Dict[str, object] | None:
        needs_lookup, static_gate = self._pending_gate_static_reason(run)
        if not needs_lookup:
            return static_gate

        runtime_ready = bool(
            AIRuntimeSettingsService(self.db)
            .get_profile_runtime_metadata("jobs")
            .is_ready
        )
        if not runtime_ready:
            return {
                "reason": "waiting_for_ai_runtime",
            }

        resolved_crawl_job = crawl_job
        if resolved_crawl_job is None:
            resolved_crawl_job = (
                self.db.query(CrawlJob)
                .filter(CrawlJob.id == run.trigger_crawl_job_id)
                .first()
            )

        settled_event_count = 0
        if (
            resolved_crawl_job is not None
            and resolved_crawl_job.status in {"completed", "failed"}
        ):
            settled_event_count = int(
                self.crawl_job_repository.count_events(
                    self.db,
                    resolved_crawl_job.id,
                    event_types={INGEST_ITEM_SETTLED_EVENT_TYPE},
                )
                or 0
            )

        return self._evaluate_crawl_auto_pending_gate(
            run,
            runtime_ready=True,
            resolved_crawl_job=resolved_crawl_job,
            settled_event_count=settled_event_count,
        )

    def describe_pending_gates(
        self,
        runs: Sequence[EnrichmentRun],
    ) -> dict[str, Dict[str, object] | None]:
        """Batch pending-gate resolution across runs to avoid N+1 runtime/crawl queries."""
        results: dict[str, Dict[str, object] | None] = {}
        crawl_auto_runs: list[EnrichmentRun] = []

        for run in runs:
            needs_lookup, static_gate = self._pending_gate_static_reason(run)
            run_id = str(run.id) if run.id is not None else ""
            if not needs_lookup:
                if run_id:
                    results[run_id] = static_gate
                continue
            crawl_auto_runs.append(run)

        if not crawl_auto_runs:
            return results

        runtime_ready = bool(
            AIRuntimeSettingsService(self.db)
            .get_profile_runtime_metadata("jobs")
            .is_ready
        )
        if not runtime_ready:
            for run in crawl_auto_runs:
                if run.id is not None:
                    results[str(run.id)] = {"reason": "waiting_for_ai_runtime"}
            return results

        crawl_job_ids: list[Any] = list(
            {
                run.trigger_crawl_job_id
                for run in crawl_auto_runs
                if run.trigger_crawl_job_id is not None
            }
        )
        crawl_jobs_by_id: dict[str, CrawlJob] = {}
        if crawl_job_ids:
            crawl_jobs_by_id = {
                str(job.id): job
                for job in self.db.query(CrawlJob)
                .filter(CrawlJob.id.in_(crawl_job_ids))
                .all()
                if job.id is not None
            }

        terminal_crawl_job_ids: list[Any] = [
            job.id
            for job in crawl_jobs_by_id.values()
            if job.id is not None and job.status in {"completed", "failed"}
        ]
        settled_counts_by_job_id: dict[str, int] = {}
        if terminal_crawl_job_ids:
            settled_counts_by_job_id = {
                str(crawl_job_id): int(count or 0)
                for crawl_job_id, count in (
                    self.db.query(
                        CrawlJobEvent.crawl_job_id,
                        func.count(CrawlJobEvent.id),
                    )
                    .filter(
                        CrawlJobEvent.crawl_job_id.in_(terminal_crawl_job_ids),
                        CrawlJobEvent.event_type == INGEST_ITEM_SETTLED_EVENT_TYPE,
                    )
                    .group_by(CrawlJobEvent.crawl_job_id)
                    .all()
                )
            }

        for run in crawl_auto_runs:
            if run.id is None or run.trigger_crawl_job_id is None:
                continue
            crawl_job_key = str(run.trigger_crawl_job_id)
            results[str(run.id)] = self._evaluate_crawl_auto_pending_gate(
                run,
                runtime_ready=True,
                resolved_crawl_job=crawl_jobs_by_id.get(crawl_job_key),
                settled_event_count=settled_counts_by_job_id.get(crawl_job_key, 0),
            )
        return results

    def get_run(
        self, run_id: str, *, include_job_ids: bool = True
    ) -> Optional[EnrichmentRun]:
        """Fetch a persisted run by ID."""
        query = self.db.query(EnrichmentRun).filter(EnrichmentRun.id == run_id)
        if not include_job_ids:
            query = query.options(defer(EnrichmentRun.job_ids, raiseload=True))
        return query.first()

    def _claim_pending(self, run_id: str) -> Optional[EnrichmentRun]:
        run = self._lock_run(run_id)
        if run is None or run.status != "pending":
            return None
        if run.source_type in RECOVERABLE_JOB_RUNS and self.execution_flow_run_id:
            # A worker can start while the dispatcher is still waiting for
            # Prefect's receipt. Establish ownership in the claim transaction.
            if (
                run.prefect_flow_run_id and run.prefect_flow_run_id != self.execution_flow_run_id
            ) or (run.run_snapshot or {}).get("previous_owner") == self.execution_flow_run_id:
                return None
            run.prefect_flow_run_id = self.execution_flow_run_id

        run.status = "running"
        run.started_at = run.started_at or utc_now_naive()
        run.completed_at = None
        run.error_message = None
        run.current_job_title = None
        return run

    def _displaced(self, run: EnrichmentRun) -> bool:
        # Only runs with a delivery generation can replace a failed Prefect flow.
        # Control-plane repairs have no execution ID and lock the run directly.
        return (
            self.execution_flow_run_id is not None
            and run.source_type in RECOVERABLE_JOB_RUNS
            and run.prefect_flow_run_id != self.execution_flow_run_id
        )

    def claim_run(self, run_id: str) -> Optional[EnrichmentRun]:
        run = self._claim_pending(run_id)
        if run is None:
            return None
        self.db.commit()
        self.db.refresh(run)
        return run

    def list_runs(
        self,
        status: Optional[str] = None,
        source_type: Optional[str] = None,
        limit: Optional[int] = None,
        *,
        include_job_ids: bool = True,
    ) -> List[EnrichmentRun]:
        """List persisted runs with optional filters."""
        query = self.db.query(EnrichmentRun)
        if not include_job_ids:
            query = query.options(defer(EnrichmentRun.job_ids, raiseload=True))
        if status:
            statuses = [part.strip() for part in status.split(",") if part.strip()]
            if len(statuses) == 1:
                query = query.filter(EnrichmentRun.status == statuses[0])
            elif statuses:
                query = query.filter(EnrichmentRun.status.in_(statuses))
        if source_type:
            query = query.filter(EnrichmentRun.source_type == source_type)
        query = query.order_by(
            EnrichmentRun.created_at.desc(),
            EnrichmentRun.id.desc(),
        )
        if limit is not None:
            query = query.limit(limit)
        return query.all()

    def list_runs_for_monitor(
        self, *, include_job_ids: bool = True
    ) -> List[EnrichmentRun]:
        """Select both monitor slots from one lifecycle snapshot."""
        active = (
            self.db.query(EnrichmentRun.id)
            .filter(EnrichmentRun.status.in_(ACTIVE_RUN_STATUSES))
            .order_by(EnrichmentRun.created_at.asc(), EnrichmentRun.id.asc())
            .limit(1)
            .cte("monitor_active")
        )
        active_id = self.db.query(active.c.id).scalar_subquery()
        terminal_ids = (
            self.db.query(EnrichmentRun.id)
            .filter(EnrichmentRun.status.in_(TERMINAL_RUN_STATUSES))
            .order_by(
                EnrichmentRun.completed_at.desc(),
                EnrichmentRun.created_at.desc(),
                EnrichmentRun.id.desc(),
            )
            .limit(case((active_id.is_not(None), 1), else_=2))
            .correlate(None)
        )
        selected_ids = self.db.query(active.c.id.label("run_id")).union_all(terminal_ids).subquery()
        query = self.db.query(EnrichmentRun).join(
            selected_ids, selected_ids.c.run_id == EnrichmentRun.id
        )
        if not include_job_ids:
            query = query.options(defer(EnrichmentRun.job_ids, raiseload=True))
        return (
            query
            .order_by(
                case((EnrichmentRun.id == active_id, 0), else_=1),
                EnrichmentRun.completed_at.desc(),
                EnrichmentRun.created_at.desc(),
                EnrichmentRun.id.desc(),
            )
            .all()
        )

    def list_run_items(
        self,
        run_id: str,
        status: Optional[str] = None,
    ) -> List[EnrichmentRunItem]:
        """List items for a run, optionally filtered by item status."""
        query = (
            self.db.query(EnrichmentRunItem)
            .populate_existing()
            .filter(EnrichmentRunItem.run_id == run_id)
            .order_by(
                EnrichmentRunItem.position.asc(),
                EnrichmentRunItem.id.asc(),
            )
        )
        if status:
            query = query.filter(EnrichmentRunItem.status == status)
        return query.all()

    def list_run_items_or_none(
        self,
        run_id: str,
        status: Optional[str] = None,
    ) -> Optional[List[EnrichmentRunItem]]:
        """List items for an existing run in one query, or return None when the run is missing."""
        join_conditions = [EnrichmentRunItem.run_id == EnrichmentRun.id]
        if status:
            join_conditions.append(EnrichmentRunItem.status == status)

        rows = (
            self.db.query(
                EnrichmentRun.id.label("run_id"),
                EnrichmentRunItem,
            )
            .select_from(EnrichmentRun)
            .outerjoin(EnrichmentRunItem, and_(*join_conditions))
            .filter(EnrichmentRun.id == run_id)
            .order_by(
                EnrichmentRunItem.position.asc(),
                EnrichmentRunItem.id.asc(),
            )
            .all()
        )
        if not rows:
            return None
        return [item for _, item in rows if item is not None]

    def list_run_item_page_or_none(
        self,
        run_id: str,
        *,
        page: int,
        page_size: int,
        status: Optional[str] = None,
    ) -> Optional[dict]:
        """Read parent existence, outcome count and a bounded page coherently."""
        conditions = [EnrichmentRunItem.run_id == run_id]
        if status:
            conditions.append(EnrichmentRunItem.status == status)
        total = (
            self.db.query(func.count(EnrichmentRunItem.id))
            .filter(*conditions)
            .scalar_subquery()
        )
        bounded = (
            self.db.query(EnrichmentRunItem)
            .filter(*conditions)
            .order_by(EnrichmentRunItem.position.asc(), EnrichmentRunItem.id.asc())
            .offset((page - 1) * page_size)
            .limit(page_size)
            .subquery()
        )
        item = aliased(EnrichmentRunItem, bounded)
        rows = (
            self.db.query(EnrichmentRun.id, total.label("total"), item)
            .select_from(EnrichmentRun)
            .outerjoin(item, true())
            .filter(EnrichmentRun.id == run_id)
            .order_by(item.position.asc(), item.id.asc())
            .all()
        )
        if not rows:
            return None
        matched = rows[0].total
        return {
            "items": [row[2] for row in rows if row[2] is not None],
            "total": matched,
            "page": page,
            "page_size": page_size,
            "total_pages": (matched + page_size - 1) // page_size,
        }

    def mark_run_failed(
        self, run_id: str, error_message: str
    ) -> Optional[EnrichmentRun]:
        """Persist a terminal failure state for a run when orchestration aborts."""
        run = self._lock_run(run_id)
        if run is None or self._displaced(run):
            return run
        if run.status == "stopping":
            return self._finalize_stopping_run(run, error_message=error_message)
        if run.status in TERMINAL_RUN_STATUSES:
            return run

        items = self.list_run_items(run_id)
        completed_items = 0
        failed_items = 0
        excluded_items = 0
        timestamp = utc_now_naive()
        latest_failure_timestamp = timestamp
        running_items = [item for item in items if item.status == "running"]
        pending_items = [item for item in items if item.status == "pending"]

        for item in items:
            if item.status == "completed":
                completed_items += 1
                continue

            if item.status == "failed":
                # Preserve item-level diagnostics from earlier failures.
                if item.started_at is None:
                    item.started_at = timestamp
                if item.completed_at is None:
                    item.completed_at = timestamp
                failed_items += 1
                continue

            if item.status == "excluded":
                excluded_items += 1
        for item in pending_items:
            item.status = "failed"
            item.error_message = error_message
            if item.started_at is None:
                item.started_at = timestamp
            item.completed_at = timestamp
            failed_items += 1

        for offset, item in enumerate(running_items, start=1):
            failure_timestamp = timestamp + timedelta(microseconds=offset)
            if run.source_type == "automatic_pending" and not item.error_code:
                item.error_code = "worker_interrupted"
            item.status = "failed"
            item.error_message = error_message
            if item.started_at is None:
                item.started_at = timestamp
            item.completed_at = failure_timestamp
            failed_items += 1
            latest_failure_timestamp = failure_timestamp

        if failed_items > 0:
            run.status = "failed" if completed_items == 0 else "completed_with_failures"
        elif excluded_items > 0:
            run.status = "completed_with_exclusions"
        else:
            run.status = "failed"
        run.pending_items = 0
        run.completed_items = completed_items
        run.failed_items = failed_items
        run.cancelled_items = 0
        run.excluded_items = excluded_items
        if run.started_at is None:
            run.started_at = timestamp
        run.completed_at = latest_failure_timestamp
        run.current_job_title = None
        run.error_message = error_message
        self._sync_linked_crawl_job_ai_metrics(run)
        self.db.flush()
        self.promote_next_ready_waiting_run()
        self.db.flush()
        return run

    def _lock_run(self, run_id: str) -> Optional[EnrichmentRun]:
        return (
            self.db.query(EnrichmentRun)
            .filter(EnrichmentRun.id == run_id)
            .populate_existing()
            .with_for_update()
            .one_or_none()
        )

    def cancel_run(self, run_id: str, error_message: str) -> Optional[EnrichmentRun]:
        """Cancel an unclaimed run without converting its items into failed jobs."""
        run = self._lock_run(run_id)
        if run is None or run.status in TERMINAL_RUN_STATUSES:
            return run
        return self._finalize_stopping_run(run, error_message=error_message)

    def _stop_snapshot(self, run_id: str):
        with self.db.begin():
            return (
                self.db.query(
                    EnrichmentRun.status, EnrichmentRun.prefect_flow_run_id,
                    EnrichmentRun.provider_batch_id,
                )
                .filter(EnrichmentRun.id == run_id)
                .one_or_none()
            )

    def request_stop(self, run_id: str) -> Optional[EnrichmentRun]:
        """Stop cooperatively first. Never free a worker on an ambiguous reply."""
        snapshot = self._stop_snapshot(run_id) if release_implicit_read(self.db) else None
        terminal = sent = False
        if (
            snapshot and snapshot.prefect_flow_run_id
            and snapshot.status in ("running", "stopping") and not snapshot.provider_batch_id
        ):
            flow_id = snapshot.prefect_flow_run_id
            terminal = self._is_prefect_flow_terminal(flow_id)
            if not terminal and snapshot.status == "stopping" and self._stop_snapshot(run_id) == snapshot:
                try:
                    sent = self.prefect_orchestrator.cancel_flow_run(
                        flow_id, message="Force-stopped by operator",
                    )
                except Exception:
                    logger.warning("Could not confirm Prefect cancellation for run %s", run_id)
                if not sent:
                    terminal = self._is_prefect_flow_terminal(flow_id)

        run = self._lock_run(run_id)
        if run is None or run.status in TERMINAL_RUN_STATUSES:
            return run
        flow_id = run.prefect_flow_run_id
        if snapshot and (run.status, flow_id, run.provider_batch_id) != tuple(snapshot):
            # Another stop, claim or replacement won the race during Prefect I/O.
            return run
        if run.status in {"waiting", "pending"}:
            if flow_id:
                orchestrator = self.prefect_orchestrator
                after_commit_once(
                    self.db, ("cancel", flow_id),
                    lambda: orchestrator.cancel_flow_run(flow_id, message="Stopped by operator"),
                )
            return self._finalize_stopping_run(run)
        if run.execution_mode == "batch" and run.provider_batch_id:
            return self._finalize_stopping_run(run)
        if run.status == "running":
            run.status = "stopping"
            run.stop_requested_at = utc_now_naive()
            run.error_message = "Stop requested by operator; in-flight items are finishing"
        elif run.status == "stopping":
            run.error_message = (
                "Force stop requested by operator; terminating worker" if sent
                else "Worker exit unconfirmed. Waiting for the worker or Prefect to confirm."
            )
        if terminal:
            return self._finalize_stopping_run(run)
        self.db.flush()
        return run

    @staticmethod
    def _unsettled_error_code(run: EnrichmentRun):
        # A bulk stop must distinguish an unknown provider result from work
        # still waiting in the queue. Evaluate status before assigning it.
        item = EnrichmentRunItem
        if run.source_type != "automatic_pending":
            return item.error_code
        return case(
            (item.status == "running", func.coalesce(item.error_code, "worker_interrupted")),
            else_=item.error_code,
        )

    def _finalize_stopping_run(
        self,
        run: EnrichmentRun,
        *,
        error_message: str = "Stopped by operator",
    ) -> EnrichmentRun:
        timestamp = utc_now_naive()
        self.db.flush()
        (
            self.db.query(EnrichmentRunItem)
            .filter(
                EnrichmentRunItem.run_id == run.id,
                EnrichmentRunItem.status.in_(("pending", "running")),
            )
            .update(
                {
                    EnrichmentRunItem.status: "cancelled",
                    EnrichmentRunItem.error_code: self._unsettled_error_code(run),
                    EnrichmentRunItem.error_message: error_message,
                    EnrichmentRunItem.started_at: func.coalesce(EnrichmentRunItem.started_at, timestamp),
                    EnrichmentRunItem.completed_at: timestamp,
                },
                synchronize_session="fetch",
            )
        )
        run.started_at = run.started_at or timestamp
        self.db.flush()
        assert isinstance(run.id, str)
        counts = self._count_items_by_status(run.id)
        run.status = "cancelled"
        run.pending_items = 0
        run.completed_items = counts["completed"]
        run.failed_items = counts["failed"]
        run.cancelled_items = counts["cancelled"]
        run.excluded_items = counts["excluded"]
        run.completed_at = timestamp
        run.current_job_title = None
        run.error_message = error_message
        self._sync_linked_crawl_job_ai_metrics(run)
        self.db.flush()
        self.promote_next_ready_waiting_run()
        self.db.flush()
        return run

    def get_overview(self, *, include_job_ids: bool = True) -> dict:
        """Read counters and the last completed run from one SQL snapshot."""
        queue = self._job_queue_counts_query().subquery()
        runs = self.db.query(
            func.coalesce(
                func.sum(case((EnrichmentRun.status == "running", 1), else_=0)),
                0,
            ).label("running_runs"),
            func.coalesce(
                func.sum(
                    case((EnrichmentRun.status.in_(ACTIVE_RUN_STATUSES), 1), else_=0)
                ),
                0,
            ).label("active_runs"),
        ).subquery()
        failed_items = (
            self.db.query(func.count(EnrichmentRunItem.id))
            .filter(EnrichmentRunItem.status == "failed")
            .scalar_subquery()
        )
        last_completed_id = (
            self.db.query(EnrichmentRun.id)
            .filter(
                EnrichmentRun.status.in_(
                    [
                        "completed",
                        "completed_with_failures",
                        "completed_with_exclusions",
                    ]
                )
            )
            .order_by(
                EnrichmentRun.completed_at.desc(),
                EnrichmentRun.created_at.desc(),
                EnrichmentRun.id.desc(),
            )
            .limit(1)
            .scalar_subquery()
        )
        query = (
            self.db.query(
                *queue.c,
                runs.c.running_runs,
                runs.c.active_runs,
                failed_items.label("failed_items"),
                # Keep the no-failures fast path; PostgreSQL need not execute
                # the latest-attempt window when there are no failed items.
                case(
                    (failed_items > 0, self._current_failed_jobs_query().scalar_subquery()),
                    else_=0,
                ).label("failed_jobs"),
                EnrichmentRun,
            )
            .select_from(queue)
            .join(runs, true())
            .outerjoin(EnrichmentRun, EnrichmentRun.id == last_completed_id)
        )
        if not include_job_ids:
            query = query.options(defer(EnrichmentRun.job_ids, raiseload=True))
        row = query.one()
        counts = {
            key: int(value or 0)
            for key, value in row._mapping.items()
            if key != "EnrichmentRun"
        }
        return {
            **counts,
            "ineligible_jobs": max(counts["total_jobs"] - counts["ai_eligible_jobs"], 0),
            "last_completed_run": row.EnrichmentRun,
        }

    def _current_failed_jobs_query(self):
        latest_item_per_job = self.db.query(
            EnrichmentRunItem.job_id.label("job_id"),
            EnrichmentRunItem.status.label("status"),
            func.row_number()
            .over(
                partition_by=EnrichmentRunItem.job_id,
                order_by=(
                    EnrichmentRunItem.created_at.desc(),
                    EnrichmentRunItem.id.desc(),
                ),
            )
            .label("row_number"),
        ).subquery()

        return (
            self.db.query(func.count())
            .select_from(latest_item_per_job)
            .join(Job, Job.id == latest_item_per_job.c.job_id)
            .filter(
                latest_item_per_job.c.row_number == 1,
                latest_item_per_job.c.status == "failed",
                Job.ai_enriched_at.is_(None),
                Job.is_deleted.is_(False),
            )
        )

    def _count_current_failed_jobs(self) -> int:
        return int(self._current_failed_jobs_query().scalar() or 0)

    def _compute_in_progress_items(self, run: EnrichmentRun) -> int:
        if run.status not in ACTIVE_RUN_STATUSES:
            return 0
        in_progress = (
            int(run.total_items or 0)
            - int(run.pending_items or 0)
            - int(run.completed_items or 0)
            - int(run.failed_items or 0)
            - int(run.cancelled_items or 0)
            - int(run.excluded_items or 0)
        )
        return max(in_progress, 0)

    def _sync_linked_crawl_job_ai_metrics(self, run: EnrichmentRun) -> None:
        if run.trigger_crawl_job_id is None:
            return

        metrics_patch = {
            "ai_run_id": run.id,
            "ai_total_items": int(run.total_items or 0),
            "ai_completed_items": int(run.completed_items or 0),
            "ai_failed_items": int(run.failed_items or 0),
        }
        self.crawl_job_repository.merge_metrics(
            self.db,
            crawl_job_id=run.trigger_crawl_job_id,
            metrics_patch=metrics_patch,
            auto_commit=False,
        )

    def _serialize_run_progress(self, run_id: str) -> Dict[str, object]:
        run = self.db.query(EnrichmentRun).filter(EnrichmentRun.id == run_id).one()
        return {
            "status": run.status,
            "pending_items": run.pending_items,
            "completed_items": run.completed_items,
            "failed_items": run.failed_items,
            "cancelled_items": run.cancelled_items,
            "excluded_items": run.excluded_items,
            "current_job_title": run.current_job_title,
            "in_progress_items": self._compute_in_progress_items(run),
        }

    def _count_items_by_status(self, run_id: str) -> Dict[str, int]:
        counts = {
            "pending": 0,
            "running": 0,
            "completed": 0,
            "failed": 0,
            "cancelled": 0,
            "excluded": 0,
        }
        rows = (
            self.db.query(
                EnrichmentRunItem.status,
                func.count(EnrichmentRunItem.id),
            )
            .filter(EnrichmentRunItem.run_id == run_id)
            .group_by(EnrichmentRunItem.status)
            .all()
        )
        for status, count in rows:
            counts[str(status)] = int(count)
        return counts

    @staticmethod
    def _running_title_query(run_id: str, *, exclude: str | None = None):
        # Find a single indexed ID first. SQLite omits table qualifiers
        # inside RETURNING, so each subquery uses only one table.
        latest = (
            select(EnrichmentRunItem.job_id)
            .where(
                EnrichmentRunItem.run_id == run_id,
                EnrichmentRunItem.status == "running",
            )
            .order_by(
                EnrichmentRunItem.started_at.desc(),
                EnrichmentRunItem.position.desc(),
                EnrichmentRunItem.id.desc(),
            )
            .limit(1)
            .correlate(None)
        )
        if exclude is not None:
            latest = latest.where(EnrichmentRunItem.id != exclude)
        return select(Job.title).where(Job.id == latest.scalar_subquery()).correlate(None)

    def _resolve_latest_running_job_title(self, run_id: str) -> Optional[str]:
        return typing_cast(str | None, self.db.scalar(self._running_title_query(run_id)))

    @staticmethod
    def _has_initialized_counters(run: EnrichmentRun) -> bool:
        return (
            run.pending_items is not None
            and run.completed_items is not None
            and run.failed_items is not None
            and run.cancelled_items is not None
            and run.excluded_items is not None
        )

    def _progress_snapshot_from_run(self, run: EnrichmentRun) -> Dict[str, object]:
        return {
            "status": run.status,
            "pending_items": run.pending_items,
            "completed_items": run.completed_items,
            "failed_items": run.failed_items,
            "cancelled_items": run.cancelled_items,
            "excluded_items": run.excluded_items,
            "current_job_title": run.current_job_title,
            "in_progress_items": self._compute_in_progress_items(run),
        }

    def _transition_item(
        self, run_id: str, item_id: str, *, expected: str,
        expected_job_id: uuid.UUID | None = None, **values: Any,
    ) -> tuple[EnrichmentRun, uuid.UUID] | None:
        """Serialize on the parent, then settle one owned item exactly once."""
        run = (
            self.db.query(EnrichmentRun)
            .options(defer(EnrichmentRun.job_ids))
            .filter(EnrichmentRun.id == run_id)
            .populate_existing()
            .with_for_update()
            .one()
        )
        if self._displaced(run) or run.status not in ("running", "stopping"):
            self.db.rollback()
            return None
        item = EnrichmentRunItem
        statement = update(item).where(
            item.run_id == run_id, item.id == item_id, item.status == expected,
        )
        if expected_job_id is not None:
            statement = statement.where(item.job_id == expected_job_id)
        # The second statement sees all sibling changes committed before the
        # parent lock. Exclude this item from the RETURNING snapshot explicitly.
        title = self._running_title_query(run_id, exclude=item_id).scalar_subquery()
        changed = self.db.execute(
            statement.values(**values).returning(item.job_id, title)
            .execution_options(synchronize_session="fetch")
        ).first()
        if changed is None:
            # This session may already hold staged Job, taxonomy and evidence
            # writes. Never commit those without the corresponding item.
            self.db.rollback()
            return None
        run.current_job_title = changed[1]
        return run, changed[0]

    def _commit_item_progress(
        self, run: EnrichmentRun, *, previous: str, current: str,
    ) -> Dict[str, object]:
        assert isinstance(run.id, str)
        if self._has_initialized_counters(run):
            if previous == "pending":
                run.pending_items = max(int(run.pending_items or 0) - 1, 0)
            if current == "completed":
                run.completed_items = int(run.completed_items or 0) + 1
            elif current == "excluded":
                run.excluded_items = int(run.excluded_items or 0) + 1
            elif current == "failed":
                run.failed_items = int(run.failed_items or 0) + 1
        else:
            counts = self._count_items_by_status(run.id)
            run.pending_items = counts["pending"]
            run.completed_items = counts["completed"]
            run.failed_items = counts["failed"]
            run.cancelled_items = counts["cancelled"]
            run.excluded_items = counts["excluded"]
        self._sync_linked_crawl_job_ai_metrics(run)
        progress = self._progress_snapshot_from_run(run)
        self.db.commit()
        return progress

    def _update_item_started(
        self, run_id: str, item_id: str, job_title: Optional[str],
        *, expected_job_id: uuid.UUID | None = None,
    ) -> Optional[Dict[str, object]]:
        # Claim under the run lock taken by the counter update itself. Returning
        # the lightweight parent avoids an extra query and the full job ID list.
        parent = EnrichmentRun
        item = EnrichmentRunItem
        run = self.db.scalar(
            update(parent)
            .where(parent.id == run_id, parent.status == "running", parent.pending_items > 0)
            .values(pending_items=parent.pending_items - 1, current_job_title=job_title, error_message=None)
            .returning(parent)
            .options(defer(parent.job_ids))
            .execution_options(populate_existing=True, synchronize_session="fetch")
        )
        statement = update(item).where(
            item.run_id == run_id, item.id == item_id, item.status == "pending",
        )
        if expected_job_id is not None:
            statement = statement.where(item.job_id == expected_job_id)
        if run is None or self._displaced(run) or self.db.scalar(
            statement.values(
                status="running", started_at=func.coalesce(item.started_at, utc_now_naive()),
                attempt_count=item.attempt_count + 1,
            ).returning(item.id)
        ) is None:
            self.db.rollback()
            return None
        progress = self._progress_snapshot_from_run(run)
        self.db.commit()
        return progress

    def _update_item_finished(
        self,
        run_id: str,
        item_id: str,
        result: Dict[str, object],
        *,
        defer_meilisearch_sync: bool = False,
        expected_job_id: uuid.UUID | None = None,
    ) -> Optional[Dict[str, object]]:
        code = str(result["error_code"]) if result.get("error_code") is not None else None
        if result.get("status") == "success":
            status = "completed"
            message = str(result["error"]) if result.get("error") else None
        elif result.get("status") == "excluded":
            status = "excluded"
            message = str(result.get("error") or "job_enrichment_excluded")
        else:
            status = "failed"
            message = str(result.get("error") or "missing result for run item")
            code = code or "enrichment_failed"
        changed = self._transition_item(
            run_id, item_id, expected="running", status=status,
            expected_job_id=expected_job_id,
            error_message=message, error_code=code, completed_at=utc_now_naive(),
        )
        if changed is None:
            return None
        run, job_id = changed
        if status == "completed" and not defer_meilisearch_sync:
            schedule_post_commit_job_sync(self.db, job_id)
        if status == "failed" and run.source_type == "automatic_pending":
            from app.services.job_automation import persist_failure

            wait = result.get("retry_after")
            persist_failure(
                self.db, run, code,
                float(wait) if isinstance(wait, (int, float)) else 0,
            )
        return self._commit_item_progress(run, previous="running", current=status)

    def _update_item_excluded(
        self, run_id: str, item_id: str, reason: str,
        *, expected_job_id: uuid.UUID | None = None,
    ) -> Optional[Dict[str, object]]:
        changed = self._transition_item(
            run_id, item_id, expected="pending", status="excluded",
            expected_job_id=expected_job_id,
            error_message=reason, completed_at=utc_now_naive(),
        )
        if changed is None:
            return None
        return self._commit_item_progress(changed[0], previous="pending", current="excluded")

    def _resolve_run_concurrency(self) -> int:
        return AIRuntimeSettingsService(self.db).get_effective_concurrency("jobs")

    def _build_run_requested_payload(self, run: EnrichmentRun) -> dict[str, object]:
        return {
            "run_id": run.id,
            "source_type": run.source_type,
            "execution_mode": getattr(run, "execution_mode", "interactive"),
            "trigger_crawl_job_id": str(run.trigger_crawl_job_id)
            if run.trigger_crawl_job_id
            else None,
            "total_items": int(run.total_items or 0),
            "excluded_items": int(run.excluded_items or 0),
        }

    def _prepare_execution(self, run_id: str, *, claim: bool, order_copies: bool = False):
        # The claim, frozen item order and runtime settings must agree before
        # committing. A failed preparation cannot leave a run marked running.
        run = self._claim_pending(run_id) if claim else self._lock_run(run_id)
        if run is None or run.status != "running" or self._displaced(run):
            existing = run or self.get_run(run_id)
            self.db.commit()
            if existing is None:
                raise ValueError(f"Enrichment run not found: {run_id}")
            return existing, None

        reuse_plan = exact_plan(run)
        maximum = self._resolve_run_concurrency()
        items, after = pending_items(
            self.db, run_id,
            group=order_copies and maximum > 1 and reuse_plan is None and int(run.pending_items or 0) > 1,
        )
        concurrency = min(maximum, len(items) or 1)
        fingerprint = None
        if reuse_plan is not None:
            concurrency = min(2, concurrency)
        elif run.source_type == "automatic_pending":
            from app.services.job_automation import allowed_concurrency

            concurrency = min(concurrency, allowed_concurrency(self.db, run))
            if concurrency <= 0:
                self._finalize_stopping_run(run, error_message="Automatic authorization changed")
                self.db.commit()
                return run, None
            fingerprint = str((run.run_snapshot or {})["profile_fingerprint"])
        self._sync_linked_crawl_job_ai_metrics(run)
        self.db.commit()
        return run, (items, concurrency, fingerprint, reuse_plan, after)

    def _prepare_item_execution(self, run_id: str, item_id: str, job_id: uuid.UUID) -> bool:
        # Evidence is fingerprinted under a row lock immediately before the model
        # call and compared again under the publication lock. The queue admission
        # check needs only origin, description presence and the evidence key.
        job = (
            self.db.query(
                Job.id, Job.title, Job.source_site,
                (func.length(func.trim(func.coalesce(Job.description, ""))) > 0).label("has_description"),
                JobSourceAttributeProjection.job_id.is_not(None).label("projected"),
            ).outerjoin(
                JobSourceAttributeProjection, JobSourceAttributeProjection.job_id == Job.id,
            ).filter(Job.id == job_id, Job.is_deleted.is_(False)).one_or_none()
        )
        if job is None:
            self._update_item_excluded(run_id, item_id, "JOB_NOT_FOUND", expected_job_id=job_id)
            return False
        origin = str(job.source_site or "").strip().lower()
        if origin in (MANUAL_ORIGIN, SOCIAL_POST_ORIGIN):
            supported, reason = JobEnrichmentEvidence(self.db).inspect_support_batch(
                typing_cast(Iterable[Job], [job])
            )[job_id]
            if not supported:
                self._update_item_excluded(
                    run_id, item_id, reason or "job_enrichment_not_supported", expected_job_id=job_id,
                )
                return False
        elif not job.projected:
            self._update_item_excluded(run_id, item_id, "source_attributes_missing", expected_job_id=job_id)
            return False
        return self._update_item_started(run_id, item_id, job.title, expected_job_id=job_id) is not None

    def _fail_execution(self, run_id: str, error_message: str) -> None:
        self.db.rollback()
        self.mark_run_failed(run_id, error_message)
        self.db.commit()

    def _handle_cancelled_execution(self, run_id: str) -> None:
        self.db.rollback()
        self.db.expire_all()
        run = (
            self.db.query(EnrichmentRun)
            .filter(EnrichmentRun.id == run_id)
            .with_for_update()
            .one_or_none()
        )
        if run is None or run.status != "stopping" or self._displaced(run):
            self.db.rollback()
            return
        self._finalize_stopping_run(run, error_message="Stopped by operator")
        self.db.commit()

    async def _execute_builtin_job_item(
        self,
        service: Any,
        job_id: uuid.UUID,
        *,
        sync_buffer: BatchedMeilisearchSyncBuffer,
        cached_llm_client: Any,
        cached_llm_runtime_status: dict[str, Any] | None,
        db_semaphore: asyncio.Semaphore,
        publication: _JobPublication | None = None,
        reuse_plan: dict[str, Any] | None = None,
    ) -> dict[str, object]:
        from app.ai.job_insight_extractor import JobInsightExtractor
        from app.ai.llm_client import get_llm_status, safe_llm_error_message
        from app.services import ai_enrichment_service as ai_enrichment_mod
        from app.services.ai_enrichment_service import JobInsightValidationError

        results: dict[str, object] = {"job_id": str(job_id), "status": "success"}

        @timed("prepare")
        def _prepare_phase():
            # Close the prepare session before releasing db_semaphore so no SQLAlchemy
            # session or QueuePool connection stays checked out across LLM I/O.
            item_db = ai_enrichment_mod.SessionLocal()
            try:
                job = service._load_locked_job(item_db, job_id)
                if job is None:
                    item_db.rollback()
                    return None, {
                        "job_id": str(job_id),
                        "status": "error",
                        "error": "job not found",
                    }
                prepared = service._prepare_job(job, item_db, results, locked=True)
                if prepared is None:
                    item_db.rollback()
                    return None, results
                enrichment_input, inputs = prepared
                reused = service._find_reusable_enrichment(
                    item_db,
                    job_id=uuid.UUID(str(results["job_id"])),
                    enrichment_input=enrichment_input,
                    inputs=inputs,
                )
                item_db.rollback()
                return (enrichment_input, inputs, reused), None
            except Exception:
                item_db.rollback()
                raise
            finally:
                item_db.close()

        @timed("publish")
        def _publish_phase(enrichment_input, inputs, insight, llm_status):
            item_db = ai_enrichment_mod.SessionLocal()
            try:
                job = service._load_locked_job(item_db, job_id)
                if job is None:
                    item_db.rollback()
                    results.update(
                        {
                            "job_id": str(job_id),
                            "status": "error",
                            "error": "job not found",
                        }
                    )
                    return
                service._publish_job(
                    job,
                    item_db,
                    results,
                    enrichment_input,
                    inputs,
                    insight,
                    llm_status,
                    defer_meilisearch_sync=True,
                    meilisearch_sync_buffer=sync_buffer,
                    locked=True,
                    commit_publication=publication,
                )
            except Exception:
                item_db.rollback()
                raise
            finally:
                item_db.close()

        generated = False
        try:
            if reuse_plan is not None:
                async with db_semaphore:
                    reused_result = await _run_sync_with_db_retry(
                        publish_match, service, job_id, reuse_plan, sync_buffer, publication
                    )
                    return typing_cast(dict[str, object], reused_result)
            async with db_semaphore:
                prep_state, early_result = await _run_sync_with_db_retry(
                    _prepare_phase,
                )
            if early_result is not None:
                return typing_cast(dict[str, object], early_result)

            enrichment_input, inputs, reused = prep_state
            if reused is not None:
                donor_id, insight, llm_status = reused
                results["reused_from_job_id"] = str(donor_id)
            else:
                with timed("inference"):
                    extract_with_runtime = getattr(
                        service.insight_extractor, "extract_with_runtime", None
                    )
                    if callable(extract_with_runtime):
                        if (
                            cached_llm_client is not None
                            and isinstance(service.insight_extractor, JobInsightExtractor)
                            and service.insight_extractor.llm is None
                        ):
                            captured = await extract_with_runtime(
                                **inputs,
                                client=cached_llm_client,
                                runtime_status=cached_llm_runtime_status,
                            )
                        else:
                            captured = await extract_with_runtime(**inputs)
                        insight, llm_status = captured.insight, captured.runtime_status
                    else:
                        llm_status = dict(await run_sync_step(get_llm_status, "jobs"))
                        insight = await service.insight_extractor.extract(**inputs)
                generated = True

            async with db_semaphore:
                await _run_sync_with_db_retry(
                    _publish_phase,
                    enrichment_input,
                    inputs,
                    insight,
                    llm_status,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if getattr(exc, "abort_run", False):
                raise
            message = (
                str(exc)
                if isinstance(exc, JobInsightValidationError)
                else safe_llm_error_message(exc)
            )
            logger.error("Enrichment failed for job %s: %s", results["job_id"], message)
            results["status"] = "error"
            results["error"] = message
            if generated and isinstance(exc, DBAPIError):
                # SQL retries exhausted after a potentially billable response.
                # Keep automatic selection from buying that response again.
                results["error_code"] = "worker_interrupted"
        return results

    async def execute_run(
        self,
        run_id: str,
        enrichment_service=None,
        *,
        claim: bool = True,
        meilisearch_sync_buffer: BatchedMeilisearchSyncBuffer | None = None,
    ) -> EnrichmentRun:
        async with measure_execution(self.db, "job_ai", run_id):
            return await self._execute_measured(
                run_id, enrichment_service, claim=claim, meilisearch_sync_buffer=meilisearch_sync_buffer,
            )

    async def _execute_measured(
        self, run_id: str, enrichment_service=None, *, claim: bool,
        meilisearch_sync_buffer: BatchedMeilisearchSyncBuffer | None,
    ) -> EnrichmentRun:
        """Execute with sequential run SQL and independently owned item providers."""
        from app.ai.attempt_window import current_window
        from app.ai.job_insight_extractor import JobInsightExtractor
        from app.ai.llm_client import resolve_current_llm_runtime, safe_llm_error_message
        from app.services import ai_enrichment_service as ai_enrichment_mod
        from app.services.ai_enrichment_service import (
            AIEnrichmentService,
            get_ai_enrichment_service,
        )

        session_lock = asyncio.Lock()

        async def db_step(operation, *args, **kwargs):
            async with session_lock:
                return await _run_sync_with_db_retry(
                    operation,
                    *args,
                    rollback_fn=self.db.rollback,
                    **kwargs,
                )

        try:
            existing, context = await db_step(
                self._prepare_execution, run_id, claim=claim,
                order_copies=enrichment_service is None or isinstance(enrichment_service, AIEnrichmentService),
            )
        except BaseException:
            await db_step(self.db.rollback)
            raise
        if context is None:
            return typing_cast(EnrichmentRun, existing)
        items, concurrency, expected_fingerprint, reuse_plan, after = context
        window = current_window()
        if window is not None and expected_fingerprint:
            window.strict_auth = True
        service = AIEnrichmentService() if reuse_plan is not None else enrichment_service or get_ai_enrichment_service()
        is_builtin_service = isinstance(service, AIEnrichmentService)
        split_builtin_db_phases = reuse_plan is not None or (
            is_builtin_service
            and type(service).enrich_job_id is AIEnrichmentService.enrich_job_id
            and type(service).enrich_job is AIEnrichmentService.enrich_job
            and "enrich_job_id" not in getattr(service, "__dict__", {})
            and "enrich_job" not in getattr(service, "__dict__", {})
        )

        cached_llm_client = None
        cached_llm_runtime_status = None
        if (
            reuse_plan is None
            and is_builtin_service
            and isinstance(service.insight_extractor, JobInsightExtractor)
            and service.insight_extractor.llm is None
        ):
            try:
                if expected_fingerprint:
                    cached_llm_client, cached_llm_runtime_status = await run_sync_step(
                        resolve_current_llm_runtime, "jobs", expected_fingerprint=expected_fingerprint,
                    )
                else:
                    cached_llm_client, cached_llm_runtime_status = await run_sync_step(
                        resolve_current_llm_runtime, "jobs"
                    )
            except Exception:
                if expected_fingerprint:
                    await db_step(self._fail_execution, run_id, "Jobs profile unavailable")
                    raise
                cached_llm_client = None
                cached_llm_runtime_status = None

        if meilisearch_sync_buffer is not None:
            sync_buffer = meilisearch_sync_buffer
        else:
            bind = self.db.get_bind()
            sync_buffer = BatchedMeilisearchSyncBuffer(
                batch_size=50,
                session_factory=(lambda: Session(bind=bind)) if bind is not None else None,
            )

        pool_bind = None
        if is_builtin_service:
            session_factory = getattr(ai_enrichment_mod, "SessionLocal", None)
            kw = getattr(session_factory, "kw", None)
            if isinstance(kw, dict):
                pool_bind = kw.get("bind")
        db_budget = _resolve_db_session_budget(
            pool_bind or self.db.get_bind(),
            concurrency,
        )
        db_session_semaphore = asyncio.Semaphore(db_budget)

        concurrency_controller = AdaptiveConcurrencyController(
            max_concurrency=concurrency
        )
        if not split_builtin_db_phases or concurrency == 1:
            after = {}
        item_queue = JobItemOrder(items, after)
        increment("copies_deferred", len(after))

        # Drain sibling publications after a provider circuit opens. Cancelling
        # them here could mark an already committed result as a failed retry.
        provider_abort: Exception | None = None
        generated = False
        external_calls: set[asyncio.Timeout] = set()

        async def worker() -> None:
            nonlocal provider_abort, generated
            while provider_abort is None:
                entry = await item_queue.take()
                if entry is None:
                    return
                item_id, job_id = entry
                result: Dict[str, object] | None = None
                published = False
                try:
                    async with concurrency_controller.slot():
                        if provider_abort is not None:
                            return
                        if not await db_step(
                            self._prepare_item_execution, run_id, item_id, job_id
                        ):
                            continue
                        if provider_abort is not None:
                            return
                        transient_failure = False
                        publication = None
                        try:
                            if split_builtin_db_phases:
                                publication = _JobPublication(
                                    run_id, item_id, job_id, self.execution_flow_run_id,
                                    self.prefect_orchestrator,
                                )
                                result = await self._execute_builtin_job_item(
                                    service,
                                    job_id,
                                    sync_buffer=sync_buffer,
                                    cached_llm_client=cached_llm_client,
                                    cached_llm_runtime_status=cached_llm_runtime_status,
                                    db_semaphore=db_session_semaphore,
                                    publication=publication,
                                    reuse_plan=reuse_plan,
                                )
                            elif is_builtin_service:
                                async with db_session_semaphore:
                                    result = await service.enrich_job_id(
                                        job_id,
                                        meilisearch_sync_buffer=sync_buffer,
                                        llm_client=cached_llm_client,
                                        llm_runtime_status=cached_llm_runtime_status,
                                        reuse_identical_enrichment=True,
                                    )
                            else:
                                # Limit only the external call, never the SQL
                                # settlement or index flush that follows it.
                                async with asyncio.timeout(None) as deadline:
                                    external_calls.add(deadline)
                                    try:
                                        result = await service.enrich_job_id(job_id)
                                    finally:
                                        external_calls.remove(deadline)
                        except Exception as exc:
                            if getattr(exc, "abort_run", False) and provider_abort is None:
                                provider_abort = exc
                                cutoff = asyncio.get_running_loop().time() + EXTERNAL_ABORT_GRACE_SECONDS
                                for peer in external_calls:
                                    peer.reschedule(cutoff)
                            # The raw message can inform local throttling only.
                            transient_failure = _is_transient_enrichment_error({"error": exc})
                            result = {
                                "job_id": str(job_id),
                                "status": "error",
                                "error": safe_llm_error_message(exc),
                            }
                            window = current_window()
                            if window is not None and window.blocked:
                                result["error_code"] = window.blocked
                                result["retry_after"] = window.retry_after
                        if publication is not None and publication.committed is False:
                            continue
                        status = result.get("status")
                        if status == "success":
                            concurrency_controller.record_success()
                        elif transient_failure or _is_transient_enrichment_error(result):
                            concurrency_controller.record_transient_failure()
                        elif status != "excluded":
                            concurrency_controller.record_non_transient_failure()
                        committed = publication is not None and publication.committed
                        if not committed:
                            committed = await db_step(
                                self._update_item_finished,
                                run_id,
                                item_id,
                                result,
                                defer_meilisearch_sync=True,
                                expected_job_id=job_id,
                            ) is not None
                        if committed:
                            if status == "success":
                                published = True
                                if not result.get("reused_from_job_id"):
                                    generated = True
                                increment("reused" if result.get("reused_from_job_id") else "generated")
                            elif status == "excluded":
                                increment("unsupported")
                            else:
                                increment("failed")
                finally:
                    item_queue.finish(item_id, published=published)
                    # External providers return after publishing. A failed or
                    # cancelled progress write cannot undo their committed job.
                    if not is_builtin_service and result and result.get("status") == "success":
                        await run_sync_step(sync_buffer.add, job_id)

        try:
            await gather_workers(*(worker() for _ in range(concurrency)))
            if provider_abort is not None:
                raise provider_abort
            return typing_cast(
                EnrichmentRun, await db_step(
                    self._finalize_execution, run_id, generated=generated,
                    exhausted=bool(window and window.failures),
                )
            )
        except asyncio.CancelledError:
            await await_owned(
                asyncio.create_task(db_step(self._handle_cancelled_execution, run_id))
            )
            raise
        except Exception as exc:
            await await_owned(
                asyncio.create_task(
                    db_step(self._fail_execution, run_id, safe_llm_error_message(exc))
                )
            )
            raise
        finally:
            # All workers have drained, including any publication in flight.
            if sync_buffer.pending_count:
                await run_sync_step(sync_buffer.flush)

    def _reconcile_terminal_run_items(
        self,
        run: EnrichmentRun,
        *,
        timestamp: datetime | None = None,
    ) -> int:
        if run.status not in TERMINAL_RUN_STATUSES:
            return 0
        ts = timestamp or run.completed_at or utc_now_naive()
        target_status = "cancelled" if run.status == "cancelled" else "failed"
        default_error = run.error_message or (
            "Stopped by operator"
            if target_status == "cancelled"
            else "Run finished with unsettled item"
        )
        updated = (
            self.db.query(EnrichmentRunItem)
            .filter(
                EnrichmentRunItem.run_id == run.id,
                EnrichmentRunItem.status.in_(("pending", "running")),
            )
            .update(
                {
                    EnrichmentRunItem.status: target_status,
                    EnrichmentRunItem.error_code: self._unsettled_error_code(run),
                    EnrichmentRunItem.error_message: func.coalesce(
                        EnrichmentRunItem.error_message, default_error
                    ),
                    EnrichmentRunItem.started_at: func.coalesce(
                        EnrichmentRunItem.started_at, ts
                    ),
                    EnrichmentRunItem.completed_at: ts,
                },
                synchronize_session="fetch",
            )
        )
        if not updated:
            return 0
        self.db.flush()
        assert isinstance(run.id, str)
        counts = self._count_items_by_status(run.id)
        run.pending_items = 0
        run.completed_items = counts["completed"]
        run.failed_items = counts["failed"]
        run.cancelled_items = counts["cancelled"]
        run.excluded_items = counts["excluded"]
        run.current_job_title = None
        if run.completed_at is None:
            run.completed_at = ts
        self._sync_linked_crawl_job_ai_metrics(run)
        self.db.flush()
        return int(updated)

    def _finalize_execution(
        self, run_id: str, *, generated: bool = False, exhausted: bool = False,
    ) -> EnrichmentRun:
        self.db.expire_all()
        run = (
            self.db.query(EnrichmentRun)
            .filter(EnrichmentRun.id == run_id)
            .with_for_update()
            .one()
        )
        if self._displaced(run):
            self.db.commit()
            return run
        if run.status == "stopping":
            run = self._finalize_stopping_run(run)
            self.db.commit()
            return run
        if run.status in TERMINAL_RUN_STATUSES:
            self._reconcile_terminal_run_items(run)
            self.db.commit()
            return run

        ts = utc_now_naive()
        (
            self.db.query(EnrichmentRunItem)
            .filter(
                EnrichmentRunItem.run_id == run_id,
                EnrichmentRunItem.status.in_(("pending", "running")),
            )
            .update(
                {
                    EnrichmentRunItem.status: "failed",
                    EnrichmentRunItem.error_message: func.coalesce(
                        EnrichmentRunItem.error_message,
                        "Run finished with unsettled item",
                    ),
                    EnrichmentRunItem.error_code: func.coalesce(
                        EnrichmentRunItem.error_code,
                        "unsettled_item",
                    ),
                    EnrichmentRunItem.started_at: func.coalesce(
                        EnrichmentRunItem.started_at, ts
                    ),
                    EnrichmentRunItem.completed_at: ts,
                },
                synchronize_session="fetch",
            )
        )
        self.db.flush()

        counts = self._count_items_by_status(run_id)
        completed_items = counts["completed"]
        failed_items = counts["failed"]
        excluded_items = counts["excluded"]
        if run.source_type == "automatic_pending":
            from app.services.job_automation import confirm_recovery, persist_failure

            if generated and completed_items:
                confirm_recovery(self.db, run)
            elif exhausted and failed_items:
                # Small or mostly reused batches may not hit the three-error
                # threshold. No call succeeded. Do not immediately buy another
                # full batch of attempts against the same offline service.
                persist_failure(self.db, run, "provider_unavailable")
        if failed_items > 0:
            run.status = "completed_with_failures"
        elif excluded_items > 0:
            run.status = "completed_with_exclusions"
        else:
            run.status = "completed"
        run.pending_items = 0
        run.completed_items = completed_items
        run.failed_items = failed_items
        run.cancelled_items = counts["cancelled"]
        run.excluded_items = excluded_items
        run.current_job_title = None
        run.error_message = (
            None if failed_items == 0 else f"{failed_items} item(s) failed"
        )
        run.completed_at = ts
        self._sync_linked_crawl_job_ai_metrics(run)
        self.db.flush()
        self.promote_next_ready_waiting_run()
        self.db.commit()
        return run

    def create_retry_run_from_failed_items(
        self, run_id: str
    ) -> Optional[EnrichmentRun]:
        """Create a new retry run from failed items in an earlier run."""
        self._require_active_slot()
        failed_item_rows = (
            self.db.query(
                EnrichmentRun,
                EnrichmentRunItem,
            )
            .select_from(EnrichmentRun)
            .outerjoin(
                EnrichmentRunItem,
                and_(
                    EnrichmentRunItem.run_id == EnrichmentRun.id,
                    EnrichmentRunItem.status == "failed",
                ),
            )
            .filter(EnrichmentRun.id == run_id)
            .order_by(
                EnrichmentRunItem.position.asc(),
                EnrichmentRunItem.id.asc(),
            )
            .all()
        )
        if not failed_item_rows:
            return None

        original = failed_item_rows[0][0]
        if exact_plan(original) is not None:
            raise ValueError("Preview manual exact reuse again to retry without generation")
        failed_items = [item for _, item in failed_item_rows if item is not None]
        if not failed_items:
            raise ValueError(f"Run {run_id} has no failed items to retry")
        ordered_job_ids = list(
            dict.fromkeys(item.job_id for item in failed_items if item.job_id is not None)
        )
        eligible_ids: set[object] = set()
        for start in range(0, len(ordered_job_ids), 500):
            batch = ordered_job_ids[start : start + 500]
            rows = (
                self._query_ai_actionable_jobs(Job.id)
                .filter(
                    self._pending_evidence_predicate(),
                    ~self._reserved_job_exists(),
                    Job.id.in_(batch),
                )
                .all()
            )
            eligible_ids.update(job_id for (job_id,) in rows)

        retry_job_ids = [
            str(job_id) for job_id in ordered_job_ids if job_id in eligible_ids
        ]
        if not retry_job_ids:
            raise ValueError(
                f"Run {run_id} has no remaining eligible failed items to retry"
            )
        return self._create_run(
            source_type="retry_failed",
            job_ids=retry_job_ids,
            execution_mode=getattr(original, "execution_mode", "interactive")
            or "interactive",
        )
