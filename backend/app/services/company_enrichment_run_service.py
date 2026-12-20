from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from dataclasses import dataclass
import logging
import uuid
from types import SimpleNamespace
from typing import Any, List, Optional, TypeVar, cast

from sqlalchemy import and_, case, func, or_, select, text, update
from sqlalchemy.orm import Query, Session
from sqlalchemy.orm.exc import NoResultFound

from app.ai.llm_client import safe_llm_error_message
from app.models import Company
from app.models.company_enrichment_run import (
    CompanyEnrichmentRun,
    CompanyEnrichmentRunItem,
)
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from app.services.enrichment_dispatch import dispatch_committed_enrichment
from app.services.enrichment_metrics import measure_execution, record_selection
from app.utils.run_metrics import capture_totals, increment, timed
from app.utils.async_work import gather_workers, run_sync_step
from app.utils.time import utc_now_naive
from app.services.company_queries import ranked_employers
from app.workflows.prefect_runtime import PrefectOrchestrator

_RowT = TypeVar("_RowT")
logger = logging.getLogger(__name__)

ACTIVE_RUN_STATUSES = ("pending", "running")
TERMINAL_RUN_STATUSES = ("completed", "completed_with_failures", "failed")


@dataclass(frozen=True)
class _CompanyItem:
    id: str
    company_id: uuid.UUID
    canonical_employer_id: uuid.UUID | None


@dataclass
class _RunPublication:
    """Bind one immutable work item to the publisher's short-lived transaction."""

    run_id: str
    item: _CompanyItem
    names: dict[uuid.UUID, str]
    orchestrator: PrefectOrchestrator
    staged: bool = False

    def __call__(self, db: Session) -> None:
        writer = CompanyEnrichmentRunService(db, prefect_orchestrator=self.orchestrator)
        writer._update_item_finished(
            self.run_id, self.item.id, error_message=None, company_names_by_id=self.names,
            publication_identity=(self.item.company_id, self.item.canonical_employer_id),
        )
        self.staged = True


class CompanyEnrichmentRunService:
    """Persist and execute company enrichment runs."""

    def __init__(
        self,
        db: Session,
        *,
        prefect_orchestrator: PrefectOrchestrator | None = None,
    ):
        self.db = db
        self.prefect_orchestrator = prefect_orchestrator or PrefectOrchestrator()

    def _eligible_company_query(self, mode: str):
        if mode not in {"generate_missing", "regenerate_existing"}:
            raise ValueError(f"Unsupported Company Enrichment mode: {mode}")
        groups = ranked_employers(self.db, mode=mode)
        missing = mode == "generate_missing"
        priority = (
            groups.c.created_at.asc() if missing
            else groups.c.ai_description_updated_at.asc().nullsfirst()
        )
        return (
            self.db.query(groups.c.company_id, groups.c.canonical_employer_id)
            .filter(groups.c.missing == int(missing))
            .order_by(priority, groups.c.company_id.asc())
        )

    def _explicit_targets(
        self, company_ids: list[str], limit: int,
    ) -> list[tuple[uuid.UUID, uuid.UUID | None]]:
        # Preserve request order while charging at most one item per employer.
        ordered = list(dict.fromkeys(uuid.UUID(str(value)) for value in company_ids))
        available: dict[uuid.UUID, uuid.UUID | None] = {}
        for start in range(0, len(ordered), 500):
            for company_id, employer_id in self.db.query(
                Company.id, Company.canonical_employer_id
            ).filter(
                Company.id.in_(ordered[start : start + 500]),
                Company.is_deleted.is_(False),
            ).all():
                if isinstance(company_id, uuid.UUID):
                    available[company_id] = (
                        employer_id if isinstance(employer_id, uuid.UUID) else None
                    )
        targets: dict[uuid.UUID, tuple[uuid.UUID, uuid.UUID | None]] = {}
        for company_id in ordered:
            if company_id in available:
                employer_id = available[company_id]
                targets.setdefault(employer_id or company_id, (company_id, employer_id))
            if len(targets) >= limit:
                break
        return list(targets.values())

    def lock_active_slot_for_dispatch(self) -> Optional[CompanyEnrichmentRun]:
        """Serialize concurrent API launches, including the absence of an active run."""
        if self.db.get_bind().dialect.name == "postgresql":
            self.db.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:key))"),
                {"key": "job_scraper:company_enrichment_run:active_slot"},
            )
        return self.get_active_run()

    def get_active_run(self) -> Optional[CompanyEnrichmentRun]:
        return (
            self.db.query(CompanyEnrichmentRun)
            .filter(CompanyEnrichmentRun.status.in_(ACTIVE_RUN_STATUSES))
            .order_by(
                CompanyEnrichmentRun.created_at.desc(),
                CompanyEnrichmentRun.id.desc(),
            )
            .first()
        )

    def get_latest_terminal_run(self) -> Optional[CompanyEnrichmentRun]:
        return (
            self.db.query(CompanyEnrichmentRun)
            .filter(CompanyEnrichmentRun.status.in_(TERMINAL_RUN_STATUSES))
            .order_by(
                CompanyEnrichmentRun.completed_at.desc(),
                CompanyEnrichmentRun.created_at.desc(),
                CompanyEnrichmentRun.id.desc(),
            )
            .first()
        )

    def _current_run_query(
        self, query: Query[_RowT]
    ) -> Query[_RowT]:
        current_statuses = ACTIVE_RUN_STATUSES + TERMINAL_RUN_STATUSES
        status_priority = case(
            (CompanyEnrichmentRun.status.in_(ACTIVE_RUN_STATUSES), 0),
            else_=1,
        )
        recency_timestamp = case(
            (CompanyEnrichmentRun.status.in_(ACTIVE_RUN_STATUSES), CompanyEnrichmentRun.created_at),
            else_=CompanyEnrichmentRun.completed_at,
        )
        return (
            query
            .filter(CompanyEnrichmentRun.status.in_(current_statuses))
            .order_by(
                status_priority.asc(),
                recency_timestamp.desc(),
                CompanyEnrichmentRun.created_at.desc(),
                CompanyEnrichmentRun.id.desc(),
            )
        )

    def get_current_run(self) -> Optional[CompanyEnrichmentRun]:
        return self._current_run_query(self.db.query(CompanyEnrichmentRun)).first()

    def _run_with_current_company_query(self):
        current_company_id = (
            self.db.query(CompanyEnrichmentRunItem.company_id)
            .filter(
                CompanyEnrichmentRunItem.run_id == CompanyEnrichmentRun.id,
                CompanyEnrichmentRunItem.status == "running",
            )
            .order_by(
                CompanyEnrichmentRunItem.started_at.desc(),
                CompanyEnrichmentRunItem.position.desc(),
                CompanyEnrichmentRunItem.id.desc(),
            )
            .limit(1)
            .correlate(CompanyEnrichmentRun)
            .scalar_subquery()
        )
        return self.db.query(
            CompanyEnrichmentRun,
            case(
                (func.lower(CompanyEnrichmentRun.status).in_(ACTIVE_RUN_STATUSES), current_company_id),
                else_=None,
            ).label("current_company_id"),
        )

    def get_current_run_with_company_identity(self) -> tuple[CompanyEnrichmentRun, uuid.UUID | None] | None:
        """Read current run metadata and running Company identity together."""
        row = self._current_run_query(self._run_with_current_company_query()).first()
        return (row[0], row[1]) if row is not None else None

    def get_run_with_company_identity(self, run_id: str) -> tuple[CompanyEnrichmentRun, uuid.UUID | None] | None:
        """Read exact run metadata and running Company identity together."""
        row = self._run_with_current_company_query().filter(CompanyEnrichmentRun.id == run_id).first()
        return (row[0], row[1]) if row is not None else None

    def get_run(self, run_id: str) -> Optional[CompanyEnrichmentRun]:
        return (
            self.db.query(CompanyEnrichmentRun)
            .filter(CompanyEnrichmentRun.id == run_id)
            .first()
        )

    def list_resumable_run_ids(self) -> list[str]:
        """Return committed runs that have not entered execution yet."""
        runs = (
            self.db.query(CompanyEnrichmentRun.id)
            .filter(
                CompanyEnrichmentRun.status == "pending",
                CompanyEnrichmentRun.started_at.is_(None),
                CompanyEnrichmentRun.completed_at.is_(None),
            )
            .order_by(CompanyEnrichmentRun.created_at.asc(), CompanyEnrichmentRun.id.asc())
            .all()
        )
        if not runs:
            return []

        run_ids = [str(run_id) for (run_id,) in runs]
        started_run_ids = {
            str(run_id)
            for (run_id,) in (
                self.db.query(CompanyEnrichmentRunItem.run_id)
                .filter(
                    CompanyEnrichmentRunItem.run_id.in_(run_ids),
                    or_(
                        CompanyEnrichmentRunItem.status != "pending",
                        CompanyEnrichmentRunItem.started_at.is_not(None),
                        CompanyEnrichmentRunItem.completed_at.is_not(None),
                    ),
                )
                .distinct()
                .all()
            )
        }
        candidate_run_ids = [run_id for run_id in run_ids if run_id not in started_run_ids]
        if not candidate_run_ids:
            return []

        item_counts: dict[str, int] = {
            str(run_id_val): int(count_val or 0)
            for run_id_val, count_val in self.db.query(
                CompanyEnrichmentRunItem.run_id,
                func.count(CompanyEnrichmentRunItem.id),
            )
            .filter(CompanyEnrichmentRunItem.run_id.in_(candidate_run_ids))
            .group_by(CompanyEnrichmentRunItem.run_id)
            .all()
            if run_id_val is not None
        }
        # A normal pending run always freezes at least one Company. Treat rows
        # without items as corrupt data instead of turning them into a no-op run.
        return [run_id for run_id in candidate_run_ids if item_counts.get(run_id, 0) > 0]

    def _lock_run(self, run_id: str) -> CompanyEnrichmentRun | None:
        return self.db.get(
            CompanyEnrichmentRun, run_id, populate_existing=True, with_for_update=True,
        )

    def _claim_pending(
        self, run_id: str
    ) -> tuple[CompanyEnrichmentRun, list[CompanyEnrichmentRunItem]] | None:
        run = self._lock_run(run_id)
        if (
            run is None
            or run.status != "pending"
            or run.started_at is not None
            or run.completed_at is not None
        ):
            return None

        items = self.list_run_items(run_id)
        if not items or len(items) != run.total_items or any(
            item.status != "pending"
            or item.started_at is not None
            or item.completed_at is not None
            for item in items
        ):
            return None

        timestamp = utc_now_naive()
        run.status = "running"
        run.started_at = run.started_at or timestamp
        run.completed_at = None
        run.error_message = None
        run.current_company_name = None
        run.pending_items = len(items)
        run.completed_items = run.failed_items = 0
        return run, items

    def claim_run(self, run_id: str) -> Optional[CompanyEnrichmentRun]:
        """Claim a pending batch and release the lock before provider preparation."""
        claim = self._claim_pending(run_id)
        if claim is None:
            return None
        run, _ = claim
        self.db.commit()
        self.db.refresh(run)
        return run

    def list_run_items(self, run_id: str) -> List[CompanyEnrichmentRunItem]:
        return (
            self.db.query(CompanyEnrichmentRunItem)
            .populate_existing()
            .filter(CompanyEnrichmentRunItem.run_id == run_id)
            .order_by(
                CompanyEnrichmentRunItem.position.asc(),
                CompanyEnrichmentRunItem.id.asc(),
            )
            .all()
        )

    def list_run_items_or_none(
        self, run_id: str, *, company_ids: list[uuid.UUID] | None = None
    ) -> Optional[List[CompanyEnrichmentRunItem]]:
        """Read full or scoped items in one query, distinguishing missing runs."""
        join_condition = CompanyEnrichmentRunItem.run_id == CompanyEnrichmentRun.id
        if company_ids is not None:
            join_condition = and_(
                join_condition,
                or_(
                    CompanyEnrichmentRunItem.company_id.in_(set(company_ids)),
                    CompanyEnrichmentRunItem.canonical_employer_id.in_(
                        select(Company.canonical_employer_id).where(
                            Company.id.in_(set(company_ids)),
                            Company.canonical_employer_id.is_not(None),
                        )
                    ),
                ),
            )
        rows = (
            self.db.query(
                CompanyEnrichmentRun.id.label("run_id"),
                CompanyEnrichmentRunItem,
            )
            .select_from(CompanyEnrichmentRun)
            .outerjoin(
                CompanyEnrichmentRunItem,
                join_condition,
            )
            .filter(CompanyEnrichmentRun.id == run_id)
            .order_by(
                CompanyEnrichmentRunItem.position.asc(),
                CompanyEnrichmentRunItem.id.asc(),
            )
            .all()
        )
        if not rows:
            return None
        return [item for _, item in rows if item is not None]

    def _count_items_by_status(self, run_id: str) -> dict[str, int]:
        counts = {"pending": 0, "running": 0, "completed": 0, "failed": 0}
        rows = (
            self.db.query(
                CompanyEnrichmentRunItem.status,
                func.count(CompanyEnrichmentRunItem.id),
            )
            .filter(CompanyEnrichmentRunItem.run_id == run_id)
            .group_by(CompanyEnrichmentRunItem.status)
            .all()
        )
        for status, count in rows:
            counts[str(status)] = int(count)
        return counts

    def _resolve_run_concurrency(self) -> int:
        return AIRuntimeSettingsService(self.db).get_effective_concurrency("companies")

    def _update_item_started(
        self, run_id: str, item_id: str, company_name: str | None,
    ) -> bool:
        # This short run-owned transaction takes the parent lock in the counter
        # update itself. A stale or duplicate item rolls the counter back too.
        parent = CompanyEnrichmentRun
        item = CompanyEnrichmentRunItem
        active = self.db.scalar(
            update(parent)
            .where(parent.id == run_id, parent.status == "running", parent.pending_items > 0)
            .values(
                pending_items=parent.pending_items - 1, current_company_name=company_name, error_message=None,
            )
            .returning(parent.id)
        )
        if active is None or self.db.scalar(
            update(item)
            .where(item.run_id == run_id, item.id == item_id, item.status == "pending")
            .values(status="running", started_at=utc_now_naive(), completed_at=None, error_message=None)
            .returning(item.id)
        ) is None:
            self.db.rollback()
            return False
        self.db.commit()
        return True

    def _update_item_finished(
        self,
        run_id: str,
        item_id: str,
        *,
        error_message: Optional[str],
        company_names_by_id: dict[uuid.UUID, str],
        publication_identity: tuple[uuid.UUID, uuid.UUID | None] | None = None,
    ) -> None:
        run = self._lock_run(run_id)
        item = CompanyEnrichmentRunItem
        changed = None
        if run is not None and run.status == "running":
            statement = update(item).where(
                item.run_id == run_id, item.id == item_id, item.status == "running",
            )
            if publication_identity is not None:
                statement = statement.where(
                    item.company_id == publication_identity[0],
                    item.canonical_employer_id == publication_identity[1],
                )
            # A RETURNING subquery sees the statement snapshot. Exclude the
            # finishing item explicitly and use the indexed running order.
            other = (
                select(item.company_id)
                .where(item.run_id == run_id, item.status == "running", item.id != item_id)
                .order_by(item.started_at.desc(), item.position.desc(), item.id.desc())
                .limit(1).correlate(None).scalar_subquery()
            )
            changed = self.db.execute(
                statement.values(
                    status="completed" if error_message is None else "failed",
                    error_message=error_message, completed_at=utc_now_naive(),
                ).returning(item.id, other)
            ).first()
        if run is None or changed is None:
            if publication_identity is not None:
                raise NoResultFound("The company enrichment run no longer owns this publication")
            self.db.commit()
            return
        current_id = changed[1]
        if error_message is None:
            run.completed_items = int(run.completed_items or 0) + 1
        else:
            run.failed_items = int(run.failed_items or 0) + 1
        run.current_company_name = (
            company_names_by_id.get(current_id)
            if isinstance(current_id, uuid.UUID)
            else None
        )
        if publication_identity is None:
            self.db.commit()
            increment("failed" if error_message is not None else "published")

    def create_pending_run(
        self,
        *,
        mode: str = "generate_missing",
        requested_limit: int,
        company_ids: Optional[List[str]] = None,
        web_search_enabled: bool = False,
        execution_mode: str = "interactive",
    ) -> Optional[CompanyEnrichmentRun]:
        if requested_limit < 1:
            raise ValueError("requested_limit must be positive")
        normalized_execution_mode = (
            str(execution_mode or "interactive").strip().lower() or "interactive"
        )
        if normalized_execution_mode not in {"interactive", "batch"}:
            raise ValueError(f"Unsupported execution_mode: {execution_mode}")
        with capture_totals() as totals, timed("selection"):
            if company_ids is None:
                targets = self._eligible_company_query(mode).limit(requested_limit).all()
            else:
                targets = self._explicit_targets(company_ids, requested_limit)
        if not targets:
            return None

        run = CompanyEnrichmentRun(
            status="pending",
            total_items=len(targets),
            pending_items=len(targets),
            completed_items=0,
            failed_items=0,
            web_search_enabled=bool(web_search_enabled),
            mode=mode,
            requested_limit=requested_limit,
        )
        if hasattr(CompanyEnrichmentRun, "execution_mode"):
            run.execution_mode = normalized_execution_mode
        self.db.add(run)
        self.db.flush()

        for position, (company_id, employer_id) in enumerate(targets):
            self.db.add(
                CompanyEnrichmentRunItem(
                    run_id=run.id,
                    company_id=company_id,
                    canonical_employer_id=employer_id,
                    position=position,
                    status="pending",
                )
            )

        self.db.flush()
        record_selection(self.db, "company_ai", str(run.id), totals)
        return run

    def dispatch_run_to_prefect(self, run_id: str) -> str | None:
        """Trigger a committed Canonical Employer enrichment run once."""
        return dispatch_committed_enrichment(
            self.db, CompanyEnrichmentRun, run_id,
            self.prefect_orchestrator.trigger_company_enrichment_flow,
        )

    def mark_run_failed(self, run_id: str, error_message: str) -> Optional[CompanyEnrichmentRun]:
        run = self._lock_run(run_id)
        if run is None or run.status in TERMINAL_RUN_STATUSES:
            return run

        timestamp = utc_now_naive()
        item = CompanyEnrichmentRunItem
        self.db.execute(
            update(item)
            .where(item.run_id == run_id, item.status.in_(("pending", "running")))
            .values(
                status="failed",
                error_message=func.coalesce(item.error_message, error_message),
                started_at=func.coalesce(item.started_at, timestamp),
                completed_at=timestamp,
            )
        )
        counts = self._count_items_by_status(run_id)
        completed_items, failed_items = counts["completed"], counts["failed"]
        final_error: str | None = error_message
        if failed_items == 0 and completed_items == run.total_items:
            run.status = "completed"
            final_error = None
        else:
            run.status = "failed" if completed_items == 0 else "completed_with_failures"
        run.pending_items = 0
        run.completed_items = completed_items
        run.failed_items = failed_items
        run.started_at = run.started_at or timestamp
        run.completed_at = timestamp
        run.current_company_name = None
        run.error_message = final_error
        self.db.flush()
        return run

    def _commit_result(self, run: CompanyEnrichmentRun | None):
        # Make the scalar result readable after the worker returns its
        # connection, including when the caller immediately closes the Session.
        self.db.flush()
        if run is not None:
            self.db.expunge(run)
        self.db.commit()
        return run

    def _prepare_execution(self, run_id: str):
        # Publish the claim only after the local inputs have loaded. A preparation
        # failure rolls back to a pending run, with no provider request issued.
        claim = self._claim_pending(run_id)
        if claim is None:
            existing = self._commit_result(self.get_run(run_id))
            if existing is None:
                raise NoResultFound(f"Company Enrichment run not found: {run_id}")
            return existing, None
        run, items = claim
        company_ids = [item.company_id for item in items]
        companies_by_id = {
            company.id: company
            for company in (
                self.db.query(Company)
                .filter(
                    Company.id.in_(company_ids),
                    Company.is_deleted.is_(False),
                )
                .all()
            )
        }
        company_names_by_id = {
            company_id: company.name
            for company_id, company in companies_by_id.items()
        }
        company_snapshots_by_id = {
            company_id: SimpleNamespace(
                id=company.id,
                name=company.name,
                industry=company.industry,
                location=company.location,
                website=company.website,
                ai_description=company.ai_description,
            )
            for company_id, company in companies_by_id.items()
        }

        context = SimpleNamespace(
            items=[
                _CompanyItem(
                    id=str(item.id), company_id=cast(uuid.UUID, item.company_id),
                    canonical_employer_id=cast(uuid.UUID | None, item.canonical_employer_id),
                )
                for item in items
            ],
            companies=company_snapshots_by_id,
            names=company_names_by_id,
            force=run.mode == "regenerate_existing",
            web_search_enabled=bool(run.web_search_enabled),
            concurrency=min(self._resolve_run_concurrency(), len(items) or 1),
        )
        self.db.commit()
        return run, context

    async def execute_run(self, run_id: str, enrichment_service=None) -> CompanyEnrichmentRun:
        async with measure_execution(self.db, "company_ai", run_id), AsyncExitStack() as resources:
            return await self._execute_measured(run_id, resources, enrichment_service)

    async def _execute_measured(
        self, run_id: str, resources: AsyncExitStack, enrichment_service=None,
    ) -> CompanyEnrichmentRun:
        import inspect
        from app.ai.llm_client import get_llm_client
        from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
        from app.services import company_enrichment_service as company_enrichment_mod
        from app.services.company_enrichment_service import CompanyEnrichmentService
        from app.services.enrichment_run_service import (
            _resolve_db_session_budget,
            _run_sync_with_db_retry,
        )

        # All workers share this run Session, but never a database phase.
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
            existing, context = await db_step(self._prepare_execution, run_id)
        except BaseException:
            await db_step(self.db.rollback)
            raise
        if context is None:
            return cast(CompanyEnrichmentRun, existing)
        item_queue: asyncio.Queue[_CompanyItem] = asyncio.Queue()
        for item in context.items:
            item_queue.put_nowait(item)

        bind = self.db.get_bind()
        sync_buffer = BatchedMeilisearchSyncBuffer(
            batch_size=50, session_factory=(lambda: Session(bind=bind)) if bind is not None else None,
        )
        session_factory = getattr(company_enrichment_mod, "SessionLocal", None)
        factory_kw = getattr(session_factory, "kw", None)
        pool_bind = factory_kw.get("bind") if isinstance(factory_kw, dict) else None
        db_budget = _resolve_db_session_budget(
            pool_bind or bind, context.concurrency
        )
        db_session_semaphore = asyncio.Semaphore(db_budget)
        try:
            from app.ai.searxng_client import SearXNGClient
            from app.config import is_searxng_web_search_enabled

            service = enrichment_service or await run_sync_step(CompanyEnrichmentService)
            shared_searxng_client = None
            if (
                context.web_search_enabled
                and is_searxng_web_search_enabled()
                and getattr(service, "searxng_client", None) is None
            ):
                shared_searxng_client = SearXNGClient()
                batch = getattr(shared_searxng_client, "batch", None)
                if callable(batch):
                    await resources.enter_async_context(batch())
            cached_llm_client = None
            if getattr(service, "llm", None) is None:
                try:
                    cached_llm_client = await run_sync_step(get_llm_client, "companies")
                except Exception as exc:
                    logger.warning(
                        "Failed to pre-resolve companies LLM client for run %s (%s)",
                        run_id,
                        type(exc).__name__,
                    )
                    cached_llm_client = None
            supports_buffer_on_id = False
            supports_employer_id = False
            supports_db_semaphore = False
            supports_llm_client = False
            supports_searxng_client = False
            supports_completion = False
            if hasattr(service, "enrich_company_id"):
                try:
                    sig = inspect.signature(service.enrich_company_id)
                    supports_buffer_on_id = "meilisearch_sync_buffer" in sig.parameters
                    supports_employer_id = "canonical_employer_id" in sig.parameters
                    supports_db_semaphore = "db_semaphore" in sig.parameters
                    supports_llm_client = "llm_client" in sig.parameters
                    supports_searxng_client = "searxng_client" in sig.parameters
                    supports_completion = "stage_completion" in sig.parameters
                except (TypeError, ValueError):
                    supports_buffer_on_id = False

            abort: Exception | None = None

            async def worker() -> None:
                nonlocal abort
                while abort is None:
                    try:
                        item = item_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return

                    try:
                        if not await db_step(
                            self._update_item_started, run_id, item.id,
                            context.names.get(item.company_id),
                        ):
                            continue
                        if abort is not None:
                            return
                        error_message = None
                        publication: _RunPublication | None = None
                        company = context.companies.get(item.company_id)
                        try:
                            if company is None:
                                raise NoResultFound(f"Company not found for enrichment run item {item.id}")
                            if hasattr(service, "enrich_company_id"):
                                extra: dict[str, Any] = {}
                                if supports_buffer_on_id:
                                    extra["meilisearch_sync_buffer"] = sync_buffer
                                if supports_employer_id:
                                    extra["canonical_employer_id"] = item.canonical_employer_id
                                if supports_db_semaphore:
                                    extra["db_semaphore"] = db_session_semaphore
                                if supports_llm_client and cached_llm_client is not None:
                                    extra["llm_client"] = cached_llm_client
                                if supports_searxng_client and shared_searxng_client is not None:
                                    extra["searxng_client"] = shared_searxng_client
                                if supports_completion:
                                    publication = _RunPublication(
                                        run_id, item, context.names, self.prefect_orchestrator,
                                    )
                                    extra["stage_completion"] = publication
                                if supports_db_semaphore:
                                    await service.enrich_company_id(
                                        item.company_id,
                                        force=context.force,
                                        web_search_enabled=context.web_search_enabled,
                                        **extra,
                                    )
                                else:
                                    async with db_session_semaphore:
                                        await service.enrich_company_id(
                                            item.company_id,
                                            force=context.force,
                                            web_search_enabled=context.web_search_enabled,
                                            **extra,
                                        )
                            else:
                                # Compatibility services receive the shared Session.
                                # Own it until their entire call has completed.
                                async with session_lock:
                                    await service.enrich_company_description(
                                        company,
                                        self.db,
                                        force=context.force,
                                        web_search_enabled=context.web_search_enabled,
                                    )
                        except Exception as exc:
                            if getattr(exc, "abort_run", False) and abort is None:
                                # Stop admission and drain responses already being
                                # published before reconciling outstanding items.
                                abort = exc
                            error_message = safe_llm_error_message(exc)
                        if publication is not None and publication.staged and error_message is None:
                            increment("published")
                            continue
                        await db_step(
                            self._update_item_finished,
                            run_id,
                            item.id,
                            error_message=error_message,
                            company_names_by_id=context.names,
                        )
                    finally:
                        item_queue.task_done()

            await gather_workers(*(worker() for _ in range(context.concurrency)))
            if abort is not None:
                raise abort
            return cast(
                CompanyEnrichmentRun, await db_step(self._finalize_execution, run_id)
            )
        except asyncio.CancelledError:
            await db_step(self.db.rollback)
            raise
        except Exception as exc:
            error_message = safe_llm_error_message(exc)

            def _fail_and_commit():
                self.db.rollback()
                return self._commit_result(self.mark_run_failed(run_id, error_message))

            failed_run = await db_step(_fail_and_commit)
            if failed_run is None:
                raise NoResultFound(
                    f"Company Enrichment run not found: {run_id}"
                ) from exc
            return cast(CompanyEnrichmentRun, failed_run)
        finally:
            await run_sync_step(sync_buffer.flush)

    def _finalize_execution(self, run_id: str):
        run = self._lock_run(run_id)
        if run is None:
            raise NoResultFound(f"Company Enrichment run not found: {run_id}")
        if run.status != "running":
            return self._commit_result(run)
        counts = self._count_items_by_status(run_id)
        if counts["pending"] or counts["running"]:
            raise RuntimeError("Cannot finish a company enrichment run with unfinished items")
        first_failed_item = (
            self.db.query(CompanyEnrichmentRunItem)
            .filter(
                CompanyEnrichmentRunItem.run_id == run_id,
                CompanyEnrichmentRunItem.status == "failed",
            )
            .order_by(
                CompanyEnrichmentRunItem.position.asc(),
                CompanyEnrichmentRunItem.id.asc(),
            )
            .first()
        )
        first_error_message = first_failed_item.error_message if first_failed_item is not None else None

        run.pending_items = counts["pending"]
        run.completed_items = counts["completed"]
        run.failed_items = counts["failed"]
        run.current_company_name = None
        run.completed_at = utc_now_naive()
        if run.failed_items == 0:
            run.status = "completed"
            run.error_message = None
        elif run.completed_items == 0:
            run.status = "failed"
            run.error_message = first_error_message
        else:
            run.status = "completed_with_failures"
            run.error_message = (
                f"{run.failed_items} item(s) failed. First error: {first_error_message}"
                if first_error_message
                else f"{run.failed_items} item(s) failed"
            )
        return self._commit_result(run)

    def create_retry_run_from_failed_items(
        self,
        run_id: str,
    ) -> Optional[CompanyEnrichmentRun]:
        original = self.get_run(run_id)
        if original is None:
            return None
        item = CompanyEnrichmentRunItem
        # A failed representative might have moved or been deleted. Retry the
        # frozen employer through a live sibling, never the new owner.
        failed_ids = [
            str(company_id)
            for (company_id,) in (
                self.db.query(Company.id)
                .select_from(item)
                .join(Company, or_(
                    Company.canonical_employer_id == item.canonical_employer_id,
                    and_(item.canonical_employer_id.is_(None), Company.id == item.company_id),
                ))
                .filter(item.run_id == run_id, item.status == "failed", Company.is_deleted.is_(False))
                .order_by(
                    item.position, item.id, (item.company_id == Company.id).desc(),
                    Company.created_at, Company.id,
                )
                .with_for_update(of=Company)
            )
        ]
        if not failed_ids:
            raise ValueError(f"Run {run_id} has no failed items to retry")
        return self.create_pending_run(
            mode=str(original.mode or "generate_missing"),
            requested_limit=int(original.requested_limit or len(failed_ids)),
            company_ids=failed_ids,
            web_search_enabled=bool(original.web_search_enabled),
            execution_mode=getattr(original, "execution_mode", "interactive")
            or "interactive",
        )
