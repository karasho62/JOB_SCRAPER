from __future__ import annotations

import logging
import math
import threading
import time
import weakref
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Callable, Literal, cast
from uuid import UUID

import httpx
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.unattended import DeferredSchedule, VerificationMember
from app.services.deferred_schedules import (
    TickSkipped,
    acknowledge_tick,
    admit_tick,
    finish_empty_detail_tick,
)
from app.services.source_verification import (
    installed,
    pause_sibling,
    protect_legacy_waits,
    require_open_source,
    restore_hold,
    retain_interrupted_resume,
    start_recovery,
    validate_attachment,
)
from app.config import settings
from app.crawl_cancellation import (
    ACTIVE_EXECUTION_STATUSES,
    ACTIVE_MANUAL_DETAIL_STATUSES,
    can_request_cancellation,
)
from app.crawl_phases import resolve_crawl_phase
from app.crawl_modes import (
    get_supported_crawl_modes,
    normalize_source_site,
    resolve_crawl_mode,
)
from app.crawl_control.dispatch_plan_contracts import (
    DispatchPlanSnapshotV1,
    ExecutionAuthorityV1,
    ExecutionResumeContextV1,
    OneOffRunV1,
    SavedAutomationRunV1,
)
from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    CrawlScopeBacklogScopeV1,
    DetailSettingsV1,
    EntireSnapshotDetailLimitV1,
    LISTING_TECHNICAL_RUN_PAGE_CAP,
    ListingBatchBacklogScopeV1,
    ListingSettingsV1,
    MultiSourceBacklogSummaryResponseV1,
    MultiSourceBacklogSummaryRowV1,
    MultiSourceLaunchDispatchRequestV1,
    MultiSourceLaunchDispatchResponseV1,
    MultiSourceLaunchDispatchResultRowV1,
    MultiSourceLaunchPreviewRequestV1,
    MultiSourceLaunchPreviewResponseV1,
    MultiSourceLaunchPreviewRowStatus,
    MultiSourceLaunchPreviewRowV1,
    MultiSourceLaunchSourceSpecV1,
    SourceBacklogScopeV1,
    SourceSite,
    StopAfterDetailLimitV1,
)
from app.crawl_control.dispatch_plan_service import DispatchPlanService, EmptyScheduledDetail
from app.crawl_control.errors import (
    CrawlControlError,
    DetailRunConflictError,
    DispatchPlanExpiredError,
    DispatchPlanReviewRequiredError,
    ScopeRuleInvalidError,
)
from app.models.crawl_job import CrawlJob
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.schedule import ScrapeSchedule, ScheduleExecution
from app.models.scraper_pacing_settings import ScraperPacingSettings
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.repositories.crawl_job_execution_repository import CrawlJobExecutionRepository
from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
from app.repositories.schedule_repository import ScheduleRepository
from app.services.crawl_job_cancellation_service import CrawlJobCancellationService
from app.services.source_classification_registry import SourceClassificationRegistry
from app.services.source_sites import (
    ACTIVE_CRAWL_SOURCE_SITES,
    SOURCE_LABELS,
    resolve_default_max_pages,
)
from app.services.scraper_pacing_settings_service import (
    DEFAULT_DETAIL_PACING,
    DEFAULT_LISTING_PACING,
    ResolvedDetailPacing,
    ScraperPacingSettingsService,
    is_browser_backed_source,
)
from app.scraper.retry_after import server_wait_message
from app.scraper.manual_action import (
    DEFAULT_RESUME_STRATEGY,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    ResumeStrategy,
    SUPPORTED_RESUME_STRATEGIES,
    derive_source_browser_profile_path,
    normalize_manual_action_payload,
)
from app.utils.db_transactions import release_implicit_read
from app.utils.time import utc_now
from app.workflows.prefect_runtime import (
    PREFECT_TERMINAL_STATES,
    PrefectOrchestrator,
    PrefectTriggerResult,
    ensure_headed_crawl_worker_available,
)

logger = logging.getLogger(__name__)

_SHARED_ORPHAN_RECONCILE_LOCK = threading.Lock()
_SHARED_ORPHAN_RECONCILE_BY_BIND: weakref.WeakKeyDictionary[Any, float] = (
    weakref.WeakKeyDictionary()
)
_SHARED_ORPHAN_RECONCILE_FALLBACK: dict[str, float] = {}
_ORPHAN_PREFECT_TIMEOUT_SECONDS = 1.0
_ORPHAN_STATUSES = ("dispatching", "queued", "running")
_TERMINAL_PREFECT_STATES = PREFECT_TERMINAL_STATES | {"NOT_FOUND"}


def reset_orphan_reconcile_throttle() -> None:
    """Clear the shared orphan-reconciliation throttle timers (used in tests)."""
    with _SHARED_ORPHAN_RECONCILE_LOCK:
        _SHARED_ORPHAN_RECONCILE_BY_BIND.clear()
        _SHARED_ORPHAN_RECONCILE_FALLBACK.clear()


def _resolve_throttle_engine(db: Session) -> Any | None:
    bind: Any
    try:
        bind = db.get_bind()
    except Exception:  # noqa: BLE001
        bind = getattr(db, "bind", None)
    if bind is None:
        return None
    return getattr(bind, "engine", bind)

def _resolve_source_browser_defaults(
    source_site: str | None,
) -> tuple[str | None, str | None]:
    normalized_source = str(source_site or "").strip().lower()
    if normalized_source == "offertoday":
        return (
            settings.offertoday_headed_browser_channel,
            settings.offertoday_headed_browser_user_data_dir,
        )
    from app.scraper.manual_action import SOURCE_BROWSER_PROFILE_DIR_NAMES

    if normalized_source in SOURCE_BROWSER_PROFILE_DIR_NAMES:
        return (
            settings.jobsdb_headed_browser_channel,
            derive_source_browser_profile_path(
                normalized_source,
                settings.jobsdb_headed_browser_user_data_dir,
            ),
        )
    return None, None


class ActiveManualDetailCrawlConflict(RuntimeError):
    pass


def resolve_resume_detail_statuses(classification: str | None) -> list[str]:
    if str(classification or "").strip().lower() == "content_anomaly":
        return ["failed", "manual_action_required", "pending"]
    return ["manual_action_required", "pending"]


SubmissionStatus = Literal["dispatched", "unconfirmed", "failed"]


@dataclass(frozen=True)
class CrawlJobDispatchResult:
    crawl_job: CrawlJob
    schedule_execution: ScheduleExecution | None
    dispatch_plan: DispatchPlanSnapshotV1 | None = None
    dispatch_status: SubmissionStatus = "dispatched"
    dispatch_reason: str | None = None


@dataclass(frozen=True)
class _CrawlSubmission:
    """Plain values only. The initiating Session owns all ORM state."""

    job_id: UUID
    plan_id: UUID
    source_site: SourceSite
    crawl_phase: str
    crawl_mode: str | None


class CrawlJobDispatchService:
    """Persist authoritative CrawlJobs and trigger Prefect execution one-way (ADR-0010)."""

    def __init__(
        self,
        *,
        crawl_job_repository: CrawlJobRepository | None = None,
        schedule_repository: ScheduleRepository | None = None,
        prefect_orchestrator: PrefectOrchestrator | None = None,
        cancellation_service: CrawlJobCancellationService | None = None,
        dispatch_plan_service_factory: (
            Callable[[Session], DispatchPlanService] | None
        ) = None,
    ):
        self.crawl_job_repository = crawl_job_repository or CrawlJobRepository()
        self.schedule_repository = schedule_repository or ScheduleRepository()
        self.prefect_orchestrator = prefect_orchestrator or PrefectOrchestrator()
        self.cancellation_service = (
            cancellation_service or CrawlJobCancellationService()
        )
        self.execution_repository = CrawlJobExecutionRepository()
        self._dispatch_plan_service_factory = (
            dispatch_plan_service_factory or DispatchPlanService
        )

    def dispatch_manual_crawl_job(
        self,
        db: Session,
        *,
        source_site: str,
        crawl_phase: str | None = None,
        crawl_mode: str | None = None,
        category_ids: list[int | str],
        max_pages: int | None,
        source_listing_crawl_job_id=None,
        detail_limit: int = 100,
        requested_by: str | None = None,
    ) -> CrawlJobDispatchResult:
        self.reconcile_orphaned_active_jobs(db)
        self._reconcile_terminal_cancelling_jobs_only(db)
        plan_request = self._build_manual_plan_request(
            source_site=source_site,
            crawl_phase=crawl_phase,
            crawl_mode=crawl_mode,
            category_ids=category_ids,
            max_pages=max_pages,
            source_listing_crawl_job_id=source_listing_crawl_job_id,
            detail_limit=detail_limit,
        )
        if plan_request.detail_settings is not None:
            normalized_source = normalize_source_site(source_site)
            ScraperPacingSettingsService(db).resolve(
                normalized_source,
                for_update=True,
            )
            conflicts = self.crawl_job_repository.list_active_manual_detail_jobs_for_update(
                db,
                source_site=normalized_source,
                statuses=set(ACTIVE_MANUAL_DETAIL_STATUSES),
            )
            if conflicts:
                raise ActiveManualDetailCrawlConflict(
                    "An active manual Job Detail task already exists for "
                    f"{normalized_source}: {conflicts[0].id}"
                )
        plan_service = self._dispatch_plan_service_factory(db)
        try:
            preparation = plan_service.prepare_run(
                plan_request,
                prepared_by=requested_by or "api",
                auto_commit=False,
            )
        except Exception:
            db.rollback()
            raise
        return self.dispatch_prepared_plan(
            db,
            reconcile_active=False,
            plan_id=preparation.plan.plan_id,
            confirmation_token=preparation.confirmation_token,
            expected_plan_fingerprint=preparation.plan.plan_fingerprint,
            requested_by=requested_by,
        )

    @staticmethod
    def _build_manual_plan_request(
        *,
        source_site: str,
        crawl_phase: str | None,
        crawl_mode: str | None,
        category_ids: list[int | str],
        max_pages: int | None,
        source_listing_crawl_job_id,
        detail_limit: int,
    ) -> OneOffRunV1:
        source_site = normalize_source_site(source_site)
        classification_ids = tuple(
            str(value)
            if str(value).startswith(f"{source_site}:")
            else f"{source_site}:{value}"
            for value in category_ids
        )
        scope = AuthoredCrawlScopeV1(
            source_site=source_site,
            mode="selected" if classification_ids else "all",
            classification_ids=classification_ids,
        )
        crawl_mode = resolve_crawl_mode(
            source_site,
            crawl_mode,
        )
        if resolve_crawl_phase(crawl_phase) == "listing":
            page_depth = int(
                max_pages
                if max_pages is not None
                else resolve_default_max_pages(source_site)
            )
            return OneOffRunV1(
                scope=scope,
                listing_settings=ListingSettingsV1(
                    crawl_mode=crawl_mode,
                    page_depth=page_depth,
                    run_page_cap=(
                        3600 if source_site == "offertoday" else 1_000_000_000
                    ),
                ),
            )

        backlog_scope: (
            ListingBatchBacklogScopeV1
            | CrawlScopeBacklogScopeV1
            | SourceBacklogScopeV1
        )
        if source_listing_crawl_job_id:
            backlog_scope = ListingBatchBacklogScopeV1(
                source_listing_crawl_job_id=source_listing_crawl_job_id,
            )
        elif classification_ids:
            backlog_scope = CrawlScopeBacklogScopeV1(scope=scope)
        else:
            backlog_scope = SourceBacklogScopeV1()
        return OneOffRunV1(
            scope=scope,
            detail_settings=DetailSettingsV1(
                crawl_mode=crawl_mode,
                backlog_scope=backlog_scope,
                limit=StopAfterDetailLimitV1(
                    detail_run_cap=int(detail_limit),
                ),
            ),
        )

    def dispatch_schedule_crawl_job(
        self,
        db: Session,
        *,
        schedule: ScrapeSchedule,
        requested_by: str = "scheduler-worker",
        trigger_type: str = "schedule",
        triggered_at: datetime | None = None,
        catch_up: bool = False,
    ) -> CrawlJobDispatchResult:
        tick_time = triggered_at or utc_now()
        self.reconcile_orphaned_active_jobs(db)
        self._reconcile_terminal_cancelling_jobs_only(db)
        if schedule.scope_contract is None or trigger_type != "schedule":
            raise DispatchPlanReviewRequiredError(
                automation_id=schedule.id,
            )
        plan_service = self._dispatch_plan_service_factory(db)
        try:
            admit_tick(db, schedule, triggered_at=tick_time, catch_up=catch_up)
            preparation = plan_service.prepare_run(
                SavedAutomationRunV1(
                    automation_id=schedule.id,
                ),
                prepared_by=requested_by,
                trigger_kind="scheduled_automation",
                auto_commit=False,
                automation=schedule,
                skip_empty_schedule=installed(db),
            )
        except EmptyScheduledDetail:
            try:
                reason = finish_empty_detail_tick(db, schedule)
                db.commit()
            except Exception:
                db.rollback()
                raise
            raise TickSkipped(reason) from None
        except Exception:
            db.rollback()
            raise
        return self.dispatch_prepared_plan(
            db,
            reconcile_active=False,
            plan_id=preparation.plan.plan_id,
            confirmation_token=None,
            requested_by=requested_by,
            automation=schedule,
        )

    def dispatch_prepared_plan(
        self,
        db: Session,
        *,
        plan_id,
        confirmation_token: str | None,
        requested_by: str | None = None,
        expected_plan_fingerprint: str | None = None,
        expected_source_site: str | None = None,
        automation: ScrapeSchedule | None = None,
        reconcile_active: bool = True,
    ) -> CrawlJobDispatchResult:
        """Consume a reviewed plan and create every durable run artifact once."""

        # Compound requests reconcile once before preparing or iterating their plans.
        if reconcile_active:
            self.reconcile_orphaned_active_jobs(db)
            self._reconcile_terminal_cancelling_jobs_only(db)
        result, submission = self._commit_prepared_plan(
            db, plan_id=plan_id, confirmation_token=confirmation_token,
            requested_by=requested_by, expected_plan_fingerprint=expected_plan_fingerprint,
            expected_source_site=expected_source_site, automation=automation,
        )
        status, reason = self._record_submission(db, submission, self._submit_crawl(submission))
        db.refresh(result.crawl_job)
        if result.schedule_execution is not None:
            db.refresh(result.schedule_execution)
        return replace(result, dispatch_status=status, dispatch_reason=reason)

    def _commit_prepared_plan(
        self,
        db: Session,
        *,
        plan_id,
        confirmation_token: str | None,
        requested_by: str | None,
        expected_plan_fingerprint: str | None,
        expected_source_site: str | None,
        automation: ScrapeSchedule | None = None,
    ) -> tuple[CrawlJobDispatchResult, _CrawlSubmission]:
        plan_service = self._dispatch_plan_service_factory(db)
        try:
            plan, prepared_snapshot = plan_service.lock_prepared_for_dispatch(
                plan_id,
                confirmation_token=confirmation_token,
                expected_plan_fingerprint=expected_plan_fingerprint,
                expected_source_site=expected_source_site,
            )
            locked_automation, automation_snapshot = (
                plan_service.lock_current_automation(
                    prepared_snapshot,
                    automation=automation,
                )
            )
            require_open_source(db, str(prepared_snapshot.content.source_site))
            plan_service.revalidate_runtime_readiness(prepared_snapshot)

            request_payload = self._build_plan_request_payload(
                prepared_snapshot
            )
            schedule_id = (
                locked_automation.id if locked_automation is not None else None
            )
            trigger_type = (
                "schedule"
                if prepared_snapshot.content.trigger_kind
                == "scheduled_automation"
                else "manual"
            )
            crawl_job = self.crawl_job_repository.create_crawl_job(
                db,
                source_site=prepared_snapshot.content.source_site,
                trigger_type=trigger_type,
                request_payload=request_payload,
                requested_by=requested_by,
                schedule_id=schedule_id,
                dispatch_plan_id=prepared_snapshot.plan_id,
                dispatch_plan_fingerprint=(
                    prepared_snapshot.plan_fingerprint
                ),
                status="queued",
                auto_commit=False,
            )
            assert isinstance(crawl_job.id, UUID)
            execution = None
            if locked_automation is not None:
                assert automation_snapshot is not None
                assert isinstance(locked_automation.id, UUID)
                execution = self.schedule_repository.create_execution(
                    db,
                    schedule_id=locked_automation.id,
                    status="pending",
                    crawl_job_id=crawl_job.id,
                    automation_id_snapshot=locked_automation.id,
                    automation_snapshot=automation_snapshot,
                    dispatch_plan_id=prepared_snapshot.plan_id,
                    dispatch_plan_fingerprint=(
                        prepared_snapshot.plan_fingerprint
                    ),
                    auto_commit=False,
                )
                execution.request_payload_snapshot = dict(request_payload)

            plan_service.claim_detail_membership(
                prepared_snapshot,
                crawl_job_id=crawl_job.id,
            )
            consumed_snapshot = plan_service.mark_consumed_in_transaction(
                plan,
                prepared_snapshot,
                crawl_job=crawl_job,
            )
            if locked_automation is not None:
                assert consumed_snapshot.consumed_at is not None
                locked_automation.last_run_at = consumed_snapshot.consumed_at
                if trigger_type == "schedule":
                    acknowledge_tick(db, locked_automation, crawl_job.id)
            authority = ExecutionAuthorityV1(
                crawl_job_id=crawl_job.id,
                dispatch_plan=consumed_snapshot,
            )
            event_payload = self._build_requested_event_payload(
                crawl_job,
                execution_authority=authority,
            )
            self.crawl_job_repository.append_event(
                db,
                crawl_job_id=crawl_job.id,
                event_type="crawl.requested",
                payload=event_payload,
                emitted_by=requested_by or trigger_type,
                auto_commit=False,
            )

            submission = _CrawlSubmission(
                job_id=crawl_job.id, plan_id=consumed_snapshot.plan_id,
                source_site=prepared_snapshot.content.source_site,
                crawl_phase=prepared_snapshot.content.crawl_phase,
                crawl_mode=request_payload.get("crawl_mode"),
            )
            db.commit()
        except DispatchPlanExpiredError:
            plan_service.persist_expired_plan_after_rollback(plan_id)
            raise
        except Exception:
            db.rollback()
            raise

        return CrawlJobDispatchResult(crawl_job, execution, consumed_snapshot), submission

    def repair_schedule_delivery(self, db: Session) -> str:
        """Close the commit-to-Prefect gap without consuming a second plan.

        A retry uses the original crawl-job idempotency key. Only durable
        schedule receipts are eligible, never a fresh plan or operator resume.
        """
        if not self.prefect_orchestrator.enabled or not installed(db):
            return "idle"
        job = db.scalar(
            select(CrawlJob)
            .join(DeferredSchedule, DeferredSchedule.crawl_job_id == CrawlJob.id)
            .where(
                CrawlJob.status == "queued",
                CrawlJob.trigger_type == "schedule",
                CrawlJob.started_at.is_(None),
                CrawlJob.prefect_flow_run_id.is_(None),
                CrawlJob.dispatch_plan_id.is_not(None),
                CrawlJob.updated_at < utc_now() - timedelta(seconds=90),
            )
            .order_by(CrawlJob.updated_at)
            .limit(1)
            .with_for_update(of=CrawlJob, skip_locked=True)
        )
        if job is None or job.resume_context:
            return "idle"
        if pause_sibling(db, job):
            return "retained"
        assert isinstance(job.id, UUID)
        authority = self._dispatch_plan_service_factory(db).load_execution_authority(job.id)
        if authority is None:
            return "missing_plan"
        content = authority.dispatch_plan.content
        submission = _CrawlSubmission(
            job_id=cast(UUID, job.id),
            plan_id=authority.dispatch_plan.plan_id,
            source_site=content.source_site,
            crawl_phase=content.crawl_phase,
            crawl_mode=(job.request_payload or {}).get("crawl_mode"),
        )
        job.updated_at = utc_now()
        db.commit()
        receipt = self._submit_crawl(submission)
        status, _ = self._record_submission(db, submission, receipt)
        return status

    def _submit_crawl(self, submission: _CrawlSubmission) -> PrefectTriggerResult:
        try:
            result = self.prefect_orchestrator.trigger_crawl_flow(
                submission.job_id, submission.plan_id, source_site=submission.source_site,
                crawl_phase=submission.crawl_phase, crawl_mode=submission.crawl_mode,
            )
        except Exception:
            # A transport or adapter failure can occur after Prefect accepts the
            # request. Never republish a consumed plan on an ambiguous result.
            logger.exception("CRAWL_SUBMISSION_ERROR crawl_job_id=%s", submission.job_id)
            return PrefectTriggerResult(triggered=False, reason="dispatch_error")
        logger.info(
            "SCRAPE_DISPATCHED source=%s crawl_job_id=%s phase=%s mode=%s "
            "dispatch_plan_id=%s prefect_triggered=%s prefect_flow_run_id=%s",
            submission.source_site, submission.job_id, submission.crawl_phase,
            submission.crawl_mode, submission.plan_id, result.triggered, result.flow_run_id,
        )
        return result

    def _record_submission(
        self, db: Session, submission: _CrawlSubmission, receipt: PrefectTriggerResult,
    ) -> tuple[SubmissionStatus, str | None]:
        if getattr(receipt, "reason", None) == "prefect_disabled":
            # Local runners consume these committed jobs directly.
            return "dispatched", None

        with db.begin():
            job = self.crawl_job_repository.get_crawl_job_by_id_for_update(db, submission.job_id)
            if job is None or job.dispatch_plan_id != submission.plan_id:
                raise ValueError("Crawl job no longer belongs to the submitted plan")
            # A fast worker may already have claimed this run, or a replacement
            # may have taken over before the initial response arrived.
            if job.prefect_flow_run_id or job.resume_context:
                return "dispatched", None
            if receipt.triggered and receipt.flow_run_id:
                job.prefect_flow_run_id = receipt.flow_run_id
                return "dispatched", None
            if job.status != "queued" or job.started_at or job.completed_at:
                return "dispatched", None

            payload = {
                "crawl_job_id": str(job.id), "source_site": submission.source_site,
                "crawl_phase": submission.crawl_phase, "dispatch_plan_id": str(submission.plan_id),
            }
            if getattr(receipt, "submission_attempted", None) is False and not self.execution_repository.live_worker_jobs(
                db, [cast(UUID, job.id)], include_all_executions=True,
            ):
                message = "Prefect deployment lookup failed before submission. Check the deployment and prepare a new plan."
                now = utc_now()
                released = self.cancellation_service.release_running_detail_rows(
                    db, crawl_job_id=job.id, dispatch_plan_id=submission.plan_id,
                    timestamp=now, outcome="dispatch_failed_retryable",
                ) if submission.crawl_phase == "detail" else []
                self.crawl_job_repository.record_runtime_event(
                    db, crawl_job_id=job.id, status="failed", event_type="crawl.failed",
                    payload={**payload, "status": "failed", "message": message,
                             "reason": receipt.reason, "released_detail_rows": len(released)},
                    completed_at=now, error_message=message,
                    emitted_by="prefect-control-plane", auto_commit=False,
                )
                return "failed", message

            message = "Prefect did not confirm submission. Check this run before starting another one."
            self.crawl_job_repository.append_event(
                db, crawl_job_id=job.id, event_type="crawl.dispatch_unconfirmed",
                payload={**payload, "status": "queued", "message": message},
                emitted_by="prefect-control-plane", auto_commit=False,
            )
            return "unconfirmed", message

    def cancel_crawl_job(
        self,
        db: Session,
        *,
        crawl_job_id,
        requested_by: str | None = None,
        reason: str = "Cancelled by API request.",
    ) -> CrawlJob:
        crawl_job = self.crawl_job_repository.get_crawl_job_by_id_for_update(
            db, crawl_job_id
        )
        if crawl_job is None:
            raise ValueError(f"Crawl job not found: {crawl_job_id}")

        if crawl_job.status == "cancelled":
            return crawl_job
        if crawl_job.status == "cancelling":
            return self._send_cancel_request(db, crawl_job, crawl_job.error_message or reason)
        if not can_request_cancellation(
            trigger_type=str(crawl_job.trigger_type or ""),
            status=str(crawl_job.status or ""),
            schedule_id=crawl_job.schedule_id,
        ):
            raise RuntimeError(f"Crawl job cannot be cancelled from status '{crawl_job.status}'")

        crawl_job.status = "cancelling"
        crawl_job.completed_at = None
        crawl_job.error_message = reason
        execution = self.execution_repository.get_latest_active_for_job(
            db,
            crawl_job.id,
            for_update=True,
        )
        if execution is not None:
            self.execution_repository.request_stop(execution)

        event_payload = {
            "crawl_job_id": str(crawl_job.id),
            "source_site": crawl_job.source_site,
            "crawl_phase": resolve_crawl_phase((crawl_job.request_payload or {}).get("crawl_phase")),
            "crawl_mode": resolve_crawl_mode(
                crawl_job.source_site,
                (crawl_job.request_payload or {}).get("crawl_mode"),
            ),
            "schedule_id": str(crawl_job.schedule_id) if crawl_job.schedule_id else None,
            "reason": reason,
            "requested_by": requested_by,
            "status": "cancelling",
            "execution_generation": (
                str(execution.generation) if execution is not None else None
            ),
            "prefect_flow_run_id": getattr(crawl_job, "prefect_flow_run_id", None),
        }
        self.crawl_job_repository.append_event(
            db,
            crawl_job_id=crawl_job.id,
            event_type="crawl.cancel_requested",
            payload=event_payload,
            emitted_by=requested_by or "api",
            auto_commit=False,
        )
        return self._send_cancel_request(db, crawl_job, reason)

    def _send_cancel_request(self, db: Session, crawl_job: CrawlJob, reason: str) -> CrawlJob:
        job_id = crawl_job.id
        flow_id = getattr(crawl_job, "prefect_flow_run_id", None)
        # Make the stop visible to cooperative workers and release the job lock
        # before talking to Prefect, including when retrying a previous request.
        db.commit()
        orchestrator = self.prefect_orchestrator
        if hasattr(orchestrator, "request_flow_cancellation"):
            state = orchestrator.request_flow_cancellation(flow_id, message=reason)
        else:
            accepted = orchestrator.cancel_flow_run(flow_id, message=reason)
            state = "CANCELLING" if accepted else None
        if flow_id and not state and hasattr(orchestrator, "get_flow_run_state_type"):
            state = orchestrator.get_flow_run_state_type(flow_id)
        if flow_id and state not in _TERMINAL_PREFECT_STATES:
            db.refresh(crawl_job)
            return crawl_job

        current = self.crawl_job_repository.get_crawl_job_by_id_for_update(db, job_id)
        if current is None:
            raise ValueError(f"Crawl job not found: {job_id}")
        if (
            current.status == "cancelling"
            and getattr(current, "prefect_flow_run_id", None) == flow_id
            and not self.execution_repository.live_worker_jobs(db, [cast(UUID, job_id)], include_all_executions=True)
        ):
            self._acknowledge_cancelled_in_session(db, crawl_job=current, reason=reason)
        else:
            db.commit()
        db.refresh(current)
        return current

    def _acknowledge_cancelled_in_session(
        self,
        db: Session,
        *,
        crawl_job: CrawlJob,
        reason: str,
    ) -> CrawlJob:
        timestamp = utc_now()
        recovered_records = self.cancellation_service.release_running_detail_rows(
            db,
            crawl_job_id=crawl_job.id,
            dispatch_plan_id=getattr(crawl_job, "dispatch_plan_id", None),
            timestamp=timestamp,
        )
        metrics = dict(crawl_job.metrics or {})
        crawl_phase = resolve_crawl_phase(
            (crawl_job.request_payload or {}).get("crawl_phase")
        )
        if crawl_phase == "listing":
            metrics["listing_completed"] = False
            metrics["listing_partial"] = True
        crawl_job.metrics = metrics
        crawl_job.status = "cancelled"
        crawl_job.completed_at = timestamp
        crawl_job.error_message = reason
        self.crawl_job_repository.append_event(
            db,
            crawl_job_id=crawl_job.id,
            event_type="crawl.cancelled",
            payload={
                "crawl_job_id": str(crawl_job.id),
                "source_site": crawl_job.source_site,
                "crawl_phase": crawl_phase,
                "status": "cancelled",
                "reason": reason,
                "execution_generation": None,
                "released_detail_rows": len(recovered_records),
            },
            emitted_by="prefect-control-plane",
            auto_commit=False,
        )
        if recovered_records:
            self.crawl_job_repository.append_event(
                db,
                crawl_job_id=crawl_job.id,
                event_type="crawl.detail_cancelled_recovered",
                payload={"records": recovered_records},
                emitted_by="prefect-control-plane",
                auto_commit=False,
            )
        job_id = str(crawl_job.id)
        db.commit()
        try:
            from app.scraper.browser_worker_budget import (
                get_browser_worker_budget_coordinator,
            )

            get_browser_worker_budget_coordinator().release_all_for_crawl_job_sync(
                job_id
            )
        except Exception:  # noqa: BLE001
            logger.debug(
                "Best-effort browser budget cleanup skipped on cancel crawl_job_id=%s",
                job_id,
            )
        return crawl_job

    @staticmethod
    def _normalize_utc(value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    def _is_recently_updated(
        self,
        crawl_job: CrawlJob,
        *,
        now: datetime,
        grace_seconds: float = 30.0,
    ) -> bool:
        reference = (
            self._normalize_utc(getattr(crawl_job, "updated_at", None))
            or self._normalize_utc(getattr(crawl_job, "created_at", None))
            or self._normalize_utc(getattr(crawl_job, "queued_at", None))
        )
        if reference is None:
            return False
        normalized_now = self._normalize_utc(now)
        assert normalized_now is not None
        return (normalized_now - reference).total_seconds() < grace_seconds

    def _inspect_orphaned_prefect_flow_run(
        self,
        flow_run_id: str,
        *,
        still_idle: Callable[[], bool],
        include_cancelling: bool = False,
        allow_orphan_crash: bool = True,
    ) -> tuple[bool, bool, str | None]:
        if not getattr(self.prefect_orchestrator, "enabled", True):
            return False, False, None

        api_url = str(getattr(self.prefect_orchestrator, "api_url", "") or "").rstrip("/")
        if api_url and hasattr(self.prefect_orchestrator, "_client"):
            client = self.prefect_orchestrator._client()
            request_timeout = min(
                float(getattr(self.prefect_orchestrator, "timeout_seconds", 2.0)),
                _ORPHAN_PREFECT_TIMEOUT_SECONDS,
            )
            try:
                flow_url = f"{api_url}/flow_runs/{flow_run_id}"
                run_resp = client.get(flow_url, timeout=request_timeout)
                if run_resp.status_code == 404:
                    return True, False, "Prefect flow run not found (NOT_FOUND)."
                run_resp.raise_for_status()
                flow_run = run_resp.json() if run_resp.content else {}
                if not isinstance(flow_run, dict):
                    return False, False, None

                state_type = PrefectOrchestrator.confirmed_flow_state(flow_run, flow_run_id)
                if state_type in _TERMINAL_PREFECT_STATES:
                    return (
                        True,
                        False,
                        f"Prefect flow run already terminated ({state_type}).",
                    )
                allowed_states = (
                    {"RUNNING", "PENDING", "CANCELLING"}
                    if include_cancelling
                    else {"RUNNING", "PENDING"}
                )
                if state_type not in allowed_states or not allow_orphan_crash:
                    return False, False, None

                work_pool_name = str(flow_run.get("work_pool_name") or "").strip()
                start_time = PrefectOrchestrator._parse_prefect_timestamp(
                    flow_run.get("start_time")
                )
                if not work_pool_name or start_time is None:
                    return False, False, None

                workers_resp = client.post(
                    f"{api_url}/work_pools/{work_pool_name}/workers/filter",
                    json={},
                    timeout=request_timeout,
                )
                if workers_resp.status_code != 200 or not workers_resp.content:
                    return False, False, None
                replaced = PrefectOrchestrator.worker_pool_replaced(workers_resp.json(), start_time)
                # Progress may have resumed during the inventory request.
                if replaced is not True or not still_idle():
                    return False, False, None
                latest = client.get(flow_url, timeout=request_timeout)
                latest.raise_for_status()
                if not PrefectOrchestrator.same_flow_snapshot(flow_run, latest.json()) or not still_idle():
                    return False, False, None
                try:
                    crash_resp = client.post(
                        f"{flow_url}/set_state",
                        json={
                            "state": {
                                "type": "CRASHED",
                                "name": "Crashed",
                                "message": "Orphaned active flow run after worker restart",
                            },
                            "force": False,
                        },
                        timeout=request_timeout,
                    )
                    crash_resp.raise_for_status()
                    if not PrefectOrchestrator.accepted_crash(crash_resp.json()):
                        return False, False, None
                except (httpx.HTTPError, ValueError, RuntimeError, OSError):
                    return False, False, None
                return (
                    True,
                    True,
                    f"Prefect {state_type} flow run orphaned after worker restart (pool={work_pool_name}).",
                )
            except (httpx.HTTPError, ValueError, RuntimeError, OSError):
                return False, False, None
            finally:
                if hasattr(self.prefect_orchestrator, "_close_if_owned"):
                    self.prefect_orchestrator._close_if_owned(client)
                else:
                    client.close()

        if hasattr(self.prefect_orchestrator, "get_flow_run_state_type"):
            state_type = self.prefect_orchestrator.get_flow_run_state_type(flow_run_id)
            if state_type in _TERMINAL_PREFECT_STATES:
                return (
                    True,
                    False,
                    f"Prefect flow run already terminated ({state_type}).",
                )
        return False, False, None

    def reconcile_orphaned_active_jobs_throttled(
        self,
        db: Session,
        *,
        min_interval_seconds: float = 15.0,
    ) -> int:
        if isinstance(min_interval_seconds, bool):
            raise ValueError("min_interval_seconds must be a finite non-negative number")
        interval = float(min_interval_seconds)
        if not math.isfinite(interval) or interval < 0.0:
            raise ValueError("min_interval_seconds must be a finite non-negative number")
        now_mono = time.monotonic()
        engine = _resolve_throttle_engine(db)
        with _SHARED_ORPHAN_RECONCILE_LOCK:
            last_run: float | None = None
            use_weak_map = False
            if engine is not None:
                try:
                    last_run = _SHARED_ORPHAN_RECONCILE_BY_BIND.get(engine)
                    use_weak_map = True
                except TypeError:
                    use_weak_map = False
            if not use_weak_map:
                last_run = _SHARED_ORPHAN_RECONCILE_FALLBACK.get("default")
            if last_run is not None and (now_mono - last_run) < interval:
                return 0
            if use_weak_map:
                _SHARED_ORPHAN_RECONCILE_BY_BIND[engine] = now_mono
            else:
                _SHARED_ORPHAN_RECONCILE_FALLBACK["default"] = now_mono
        return self.reconcile_orphaned_active_jobs(db)

    def _recovery_candidates(
        self,
        db: Session,
        *,
        cancelling: bool,
        job_id=None,
        stale_only: bool | None = None,
    ) -> list[tuple[Any, str | None, bool]]:
        """Read small immutable observations and finish the owned read before Prefect I/O."""
        if not release_implicit_read(db):
            return []
        enforce_stale = (not cancelling) if stale_only is None else stale_only
        stale_cutoff = utc_now() - timedelta(seconds=30)
        reference_ts = func.coalesce(
            CrawlJob.updated_at, CrawlJob.created_at, CrawlJob.queued_at
        )
        query = select(
            CrawlJob.id,
            CrawlJob.prefect_flow_run_id,
            (reference_ts <= stale_cutoff).label("is_stale"),
        )
        if cancelling:
            query = query.where(CrawlJob.status == "cancelling")
        else:
            query = query.where(
                CrawlJob.status.in_(_ORPHAN_STATUSES),
                CrawlJob.prefect_flow_run_id.is_not(None),
            )
        if enforce_stale:
            query = query.where(reference_ts <= stale_cutoff)
        if job_id is not None:
            query = query.where(CrawlJob.id == job_id)
        try:
            with db.begin():
                rows = db.execute(query).all()
                active = self.execution_repository.live_worker_jobs(
                    db, [row.id for row in rows], include_all_executions=cancelling,
                )
                return [
                    (row.id, row.prefect_flow_run_id, bool(row.is_stale))
                    for row in rows
                    if row.id not in active and (cancelling or row.prefect_flow_run_id)
                ]
        except Exception:  # noqa: BLE001
            logger.debug("Unable to read crawl recovery candidates", exc_info=True)
            return []

    def _make_idle_probe(
        self,
        db: Session,
        *,
        job_id: Any,
        flow_run_id: str | None,
        cancelling: bool,
        stale_only: bool | None = None,
    ) -> Callable[[], bool]:
        def _still_idle() -> bool:
            return any(
                row_id == job_id and row_flow == flow_run_id
                for row_id, row_flow, _ in self._recovery_candidates(
                    db,
                    cancelling=cancelling,
                    job_id=job_id,
                    stale_only=stale_only,
                )
            )

        return _still_idle

    def _stale_manual_action_candidates(
        self,
        db: Session,
        *,
        cutoff: datetime,
    ) -> list[tuple[Any, str | None]]:
        """Read aged manual_action_required jobs outside row locks."""
        if not release_implicit_read(db):
            return []
        normalized_cutoff = self._normalize_utc(cutoff)
        assert normalized_cutoff is not None
        query = select(
            CrawlJob.id,
            CrawlJob.prefect_flow_run_id,
            CrawlJob.updated_at,
            CrawlJob.created_at,
            CrawlJob.queued_at,
        ).where(CrawlJob.status == "manual_action_required")
        try:
            with db.begin():
                if installed(db):
                    protect_legacy_waits(db)
                    query = query.where(
                        ~select(1).where(VerificationMember.crawl_job_id == CrawlJob.id).exists()
                    )
                rows = db.execute(query).all()
                candidate_ids: list[tuple[Any, str | None]] = []
                for row in rows:
                    reference = (
                        self._normalize_utc(row.updated_at)
                        or self._normalize_utc(row.created_at)
                        or self._normalize_utc(row.queued_at)
                    )
                    if reference is not None and reference <= normalized_cutoff:
                        candidate_ids.append((row.id, row.prefect_flow_run_id))
                if not candidate_ids:
                    return []
                active = self.execution_repository.live_worker_jobs(
                    db, [job_id for job_id, _ in candidate_ids]
                )
                return [
                    (job_id, flow_run_id)
                    for job_id, flow_run_id in candidate_ids
                    if job_id not in active
                ]
        except Exception:  # noqa: BLE001
            logger.debug("Unable to read stale manual_action_required candidates", exc_info=True)
            return []

    def reconcile_stale_manual_action_jobs(
        self,
        db: Session,
        *,
        max_age: timedelta | None = None,
    ) -> int:
        """Expire abandoned manual_action_required jobs older than max_age."""
        stale_hours = int(getattr(settings, "crawl_manual_action_stale_hours", 24) or 0)
        effective_max_age = (
            max_age if max_age is not None else timedelta(hours=max(stale_hours, 0))
        )
        if effective_max_age <= timedelta(0):
            return 0

        now = utc_now()
        cutoff = now - effective_max_age
        age_hours = max(int(effective_max_age.total_seconds() // 3600), 1)
        reason = f"Manual action timed out after {age_hours}h without operator recovery."

        settled = 0
        for job_id, flow_run_id in self._stale_manual_action_candidates(db, cutoff=cutoff):
            if flow_run_id and getattr(self.prefect_orchestrator, "enabled", False):
                try:
                    self.prefect_orchestrator.cancel_flow_run(
                        flow_run_id,
                        message=reason,
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "Best-effort Prefect cancel skipped for stale manual_action_required crawl_job_id=%s flow_run_id=%s: %s",
                        job_id,
                        flow_run_id,
                        exc,
                    )
            try:
                crawl_job = self.crawl_job_repository.get_crawl_job_by_id_for_update(
                    db, job_id
                )
                if (
                    crawl_job is None
                    or crawl_job.status != "manual_action_required"
                    or (installed(db) and db.get(VerificationMember, job_id) is not None)
                    or self._is_recently_updated(
                        crawl_job,
                        now=now,
                        grace_seconds=effective_max_age.total_seconds(),
                    )
                    or self.execution_repository.live_worker_jobs(db, [job_id])
                ):
                    db.rollback()
                    continue

                timestamp = utc_now()
                recovered_records = self.cancellation_service.release_running_detail_rows(
                    db,
                    crawl_job_id=crawl_job.id,
                    dispatch_plan_id=getattr(crawl_job, "dispatch_plan_id", None),
                    timestamp=timestamp,
                    outcome="orphaned_retryable",
                )
                active_executions = (
                    db.query(CrawlJobExecution)
                    .filter(
                        CrawlJobExecution.crawl_job_id == crawl_job.id,
                        CrawlJobExecution.status.in_(list(ACTIVE_EXECUTION_STATUSES)),
                    )
                    .with_for_update()
                    .all()
                )
                for execution in active_executions:
                    self.execution_repository.mark_exit(
                        execution,
                        status="stale",
                        exit_code=None,
                    )

                crawl_phase = resolve_crawl_phase(
                    (crawl_job.request_payload or {}).get("crawl_phase")
                )
                crawl_job.status = "failed"
                crawl_job.completed_at = timestamp
                crawl_job.error_message = reason
                self.crawl_job_repository.append_event(
                    db,
                    crawl_job_id=crawl_job.id,
                    event_type="crawl.failed",
                    payload={
                        "crawl_job_id": str(crawl_job.id),
                        "source_site": crawl_job.source_site,
                        "crawl_phase": crawl_phase,
                        "status": "failed",
                        "reason": reason,
                        "manual_action_expired": True,
                        "stale_age_hours": age_hours,
                        "released_detail_rows": len(recovered_records),
                    },
                    emitted_by="prefect-control-plane",
                    auto_commit=False,
                )
                self.crawl_job_repository._sync_linked_schedule_execution(
                    db,
                    crawl_job=crawl_job,
                    event_type="crawl.failed",
                    payload={"status": "failed", "reason": reason},
                )
                db.commit()
                try:
                    from app.scraper.browser_worker_budget import (
                        get_browser_worker_budget_coordinator,
                    )

                    get_browser_worker_budget_coordinator().release_all_for_crawl_job_sync(
                        str(job_id)
                    )
                except Exception:  # noqa: BLE001
                    logger.debug(
                        "Best-effort browser budget cleanup skipped on stale manual action reconcile crawl_job_id=%s",
                        job_id,
                    )
                logger.warning(
                    "Settled stale manual_action_required crawl_job_id=%s source=%s age_hours=%s",
                    job_id,
                    crawl_job.source_site,
                    age_hours,
                )
                settled += 1
            except Exception:  # noqa: BLE001
                db.rollback()
                logger.warning(
                    "Stale manual_action_required reconciliation skipped crawl_job_id=%s",
                    job_id,
                    exc_info=True,
                )
        return settled

    def reconcile_orphaned_active_jobs(self, db: Session) -> int:
        """Settle active CrawlJobs whose Prefect run is terminal or orphaned.

        Prefect HTTP inspection always executes BEFORE acquiring any row-level
        ``FOR UPDATE`` lock so healthy running jobs are never locked across
        network calls.
        """
        settled = self.reconcile_stale_manual_action_jobs(db)
        if not getattr(self.prefect_orchestrator, "enabled", False):
            return settled
        for job_id, flow_run_id, _is_stale in self._recovery_candidates(db, cancelling=False):
            if not flow_run_id:
                continue
            try:
                is_orphaned, marked_crashed, reason = self._inspect_orphaned_prefect_flow_run(
                    flow_run_id,
                    still_idle=self._make_idle_probe(
                        db,
                        job_id=job_id,
                        flow_run_id=flow_run_id,
                        cancelling=False,
                    ),
                )
                if not is_orphaned:
                    continue

                crawl_job = self.crawl_job_repository.get_crawl_job_by_id_for_update(
                    db, job_id
                )
                if (
                    crawl_job is None
                    or crawl_job.status not in _ORPHAN_STATUSES
                    or self._is_recently_updated(crawl_job, now=utc_now())
                    or self.execution_repository.live_worker_jobs(db, [job_id])
                    or str(getattr(crawl_job, "prefect_flow_run_id", "") or "")
                    != flow_run_id
                ):
                    db.rollback()
                    continue

                if pause_sibling(db, crawl_job) or retain_interrupted_resume(db, crawl_job):
                    settled += 1
                    continue
                timestamp = utc_now()
                recovered_records = self.cancellation_service.release_running_detail_rows(
                    db,
                    crawl_job_id=crawl_job.id,
                    dispatch_plan_id=getattr(crawl_job, "dispatch_plan_id", None),
                    timestamp=timestamp,
                    outcome="orphaned_retryable",
                )
                active_executions = (
                    db.query(CrawlJobExecution)
                    .filter(
                        CrawlJobExecution.crawl_job_id == crawl_job.id,
                        CrawlJobExecution.status.in_(list(ACTIVE_EXECUTION_STATUSES)),
                    )
                    .with_for_update()
                    .all()
                )
                for execution in active_executions:
                    self.execution_repository.mark_exit(
                        execution,
                        status="stale",
                        exit_code=None,
                    )

                crawl_phase = resolve_crawl_phase(
                    (crawl_job.request_payload or {}).get("crawl_phase")
                )
                effective_reason = reason or "Orphaned active crawl run reconciled as failed."
                crawl_job.status = "failed"
                crawl_job.completed_at = timestamp
                crawl_job.error_message = effective_reason
                self.crawl_job_repository.append_event(
                    db,
                    crawl_job_id=crawl_job.id,
                    event_type="crawl.failed",
                    payload={
                        "crawl_job_id": str(crawl_job.id),
                        "source_site": crawl_job.source_site,
                        "crawl_phase": crawl_phase,
                        "status": "failed",
                        "reason": effective_reason,
                        "orphaned_reconciled": True,
                        "prefect_marked_crashed": marked_crashed,
                        "released_detail_rows": len(recovered_records),
                    },
                    emitted_by="prefect-control-plane",
                    auto_commit=False,
                )
                self.crawl_job_repository._sync_linked_schedule_execution(
                    db,
                    crawl_job=crawl_job,
                    event_type="crawl.failed",
                    payload={"status": "failed", "reason": effective_reason},
                )
                db.commit()
                try:
                    from app.scraper.browser_worker_budget import (
                        get_browser_worker_budget_coordinator,
                    )

                    get_browser_worker_budget_coordinator().release_all_for_crawl_job_sync(
                        str(job_id)
                    )
                except Exception:  # noqa: BLE001
                    logger.debug(
                        "Best-effort browser budget cleanup skipped on orphan reconcile crawl_job_id=%s",
                        job_id,
                    )
                settled += 1
            except Exception:  # noqa: BLE001
                db.rollback()
                logger.debug(
                    "Best-effort orphan reconciliation skipped crawl_job_id=%s",
                    job_id,
                )
        return settled

    def reconcile_terminal_cancelling_jobs(self, db: Session) -> int:
        """Settle orphaned 'cancelling' runs whose Prefect flow run already terminated."""
        self.reconcile_orphaned_active_jobs_throttled(db)
        return self._reconcile_terminal_cancelling_jobs_only(db)

    def _reconcile_terminal_cancelling_jobs_only(self, db: Session) -> int:
        """Settle 'cancelling' runs whose Prefect flow run terminated or was orphaned (lock-safe)."""
        settled = 0
        for job_id, flow_run_id, is_stale in self._recovery_candidates(db, cancelling=True):
            try:
                marked_crashed = False
                orphan_reason: str | None = None
                if flow_run_id:
                    is_orphaned, marked_crashed, orphan_reason = (
                        self._inspect_orphaned_prefect_flow_run(
                            flow_run_id,
                            include_cancelling=True,
                            allow_orphan_crash=is_stale,
                            still_idle=self._make_idle_probe(
                                db,
                                job_id=job_id,
                                flow_run_id=flow_run_id,
                                cancelling=True,
                                stale_only=True,
                            ),
                        )
                    )
                    if not is_orphaned:
                        continue
                crawl_job = self.crawl_job_repository.get_crawl_job_by_id_for_update(db, job_id)
                if (
                    crawl_job is None
                    or crawl_job.status != "cancelling"
                    or crawl_job.prefect_flow_run_id != flow_run_id
                    or (marked_crashed and self._is_recently_updated(crawl_job, now=utc_now()))
                    or self.execution_repository.live_worker_jobs(db, [job_id], include_all_executions=True)
                ):
                    db.rollback()
                    continue
                self._acknowledge_cancelled_in_session(
                    db,
                    crawl_job=crawl_job,
                    reason=crawl_job.error_message
                    or orphan_reason
                    or "Cancelled after worker/Prefect flow termination.",
                )
                settled += 1
            except Exception:  # noqa: BLE001
                db.rollback()
                logger.debug(
                    "Best-effort cancelling reconciliation skipped crawl_job_id=%s",
                    job_id,
                )
        return settled

    def resume_crawl_job(
        self,
        db: Session,
        *,
        crawl_job_id,
        requested_by: str | None = None,
        strategy: ResumeStrategy | None = None,
        expected_event_sequence: int | None = None,
    ) -> CrawlJob:
        crawl_job = self.crawl_job_repository.get_crawl_job_by_id_for_update(
            db, crawl_job_id
        )
        if crawl_job is None:
            raise ValueError(f"Crawl job not found: {crawl_job_id}")
        if crawl_job.status in {"dispatching", "queued", "running"}:
            resume_context = getattr(crawl_job, "resume_context", None)
            if isinstance(resume_context, dict) and resume_context:
                latest_event = self.crawl_job_repository.get_latest_manual_action_event(
                    db, crawl_job_id
                )
                if (
                    latest_event is None
                    or resume_context.get("manual_action_event_sequence")
                    == latest_event.sequence_no
                ):
                    return crawl_job
        assert isinstance(crawl_job.id, UUID)
        execution_authority = DispatchPlanService(db).load_execution_authority(
            crawl_job.id
        )
        DispatchPlanService.require_worker_runtime_supported(
            execution_authority,
            supported_phases=("listing", "detail"),
        )
        assert execution_authority is not None

        if crawl_job.status != "manual_action_required":
            raise RuntimeError(f"Crawl job cannot be resumed from status '{crawl_job.status}'")

        latest_event = self.crawl_job_repository.get_latest_manual_action_event(db, crawl_job_id)
        if latest_event is None:
            raise RuntimeError("Crawl job is not resumable from its latest event")

        if expected_event_sequence is not None and latest_event.sequence_no != expected_event_sequence:
            raise CrawlControlError(
                "STALE_VERIFICATION", "Verification changed. Refresh the crawl before resuming."
            )
        latest_event_payload = dict(latest_event.payload or {})
        default_browser_channel, default_browser_profile_path = (
            _resolve_source_browser_defaults(crawl_job.source_site)
        )
        manual_action = normalize_manual_action_payload(
            latest_event_payload.get("manual_action"),
            source_site=str(crawl_job.source_site or ""),
            request_payload=(
                latest_event_payload.get("request_payload")
                or crawl_job.request_payload
                or {}
            ),
            default_browser_channel=default_browser_channel,
            default_browser_profile_path=default_browser_profile_path,
        )
        if not manual_action.get("resume_supported"):
            raise RuntimeError("Crawl job manual action does not support resume")

        if wait_message := server_wait_message(manual_action):
            raise RuntimeError(wait_message)
        selected_strategy = DEFAULT_RESUME_STRATEGY if strategy is None else strategy
        if selected_strategy not in SUPPORTED_RESUME_STRATEGIES:
            raise RuntimeError(f"Unsupported resume strategy: {selected_strategy}")
        if (
            selected_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER
            and not manual_action.get("reuse_open_browser_supported")
        ):
            raise RuntimeError(
                "Crawl job manual action does not support reuse-open-browser resume"
            )
        plan = execution_authority.dispatch_plan
        settings_contract = (
            plan.content.listing_settings or plan.content.detail_settings
        )
        assert settings_contract is not None
        effective_crawl_mode = settings_contract.crawl_mode
        browser_channel = None
        browser_profile_path = None
        if selected_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER:
            if manual_action.get("source_hold_owner"):
                validate_attachment(manual_action)
            browser_channel = str(manual_action.get("browser_channel") or "")
            browser_profile_path = str(
                manual_action.get("browser_profile_path") or ""
            )
        previous_context = crawl_job.resume_context
        previous_error = crawl_job.error_message
        previous_completion = crawl_job.completed_at
        previous_owner = crawl_job.prefect_flow_run_id
        job_id, source_site = crawl_job.id, crawl_job.source_site
        assert job_id is not None
        plan_id, sequence = crawl_job.dispatch_plan_id, latest_event.sequence_no
        crawl_job.resume_context = ExecutionResumeContextV1(
            manual_action_event_sequence=latest_event.sequence_no,
            requested_at=utc_now(),
            resume_strategy=selected_strategy,
            manual_action_classification=(
                str(manual_action.get("classification") or "") or None
            ),
            detail_statuses=tuple(
                resolve_resume_detail_statuses(
                    manual_action.get("classification")
                )
            ),
            browser_channel=browser_channel,
            browser_profile_path=browser_profile_path,
        ).model_dump(mode="json")
        ensure_headed_crawl_worker_available(
            crawl_mode=effective_crawl_mode,
            source_site=crawl_job.source_site,
        )

        assert sequence is not None
        start_recovery(db, crawl_job, int(sequence))
        crawl_job.status = "dispatching"
        crawl_job.completed_at = None
        crawl_job.error_message = None
        resume_requested_payload = {
            "crawl_job_id": str(crawl_job.id),
            "source_site": crawl_job.source_site,
            "requested_by": requested_by,
            "status": crawl_job.status,
            "strategy": selected_strategy,
            "manual_action": manual_action,
        }
        self.crawl_job_repository.append_event(
            db,
            crawl_job_id=crawl_job.id,
            event_type="crawl.resume_requested",
            payload=resume_requested_payload,
            emitted_by=requested_by or "api",
            auto_commit=False,
        )

        requested_payload = self._build_requested_event_payload(
            crawl_job,
            execution_authority=execution_authority,
        )
        self.crawl_job_repository.append_event(
            db,
            crawl_job_id=crawl_job.id,
            event_type="crawl.requested",
            payload=requested_payload,
            emitted_by=requested_by or "api",
            auto_commit=False,
        )
        context = dict(crawl_job.resume_context)
        db.commit()

        def still_requested() -> bool:
            # A second browser, cancellation or a newer manual pause may have
            # taken over during the Prefect request. Refresh under the row lock.
            db.refresh(crawl_job, with_for_update={"key_share": True})
            return (
                crawl_job.status == "dispatching"
                and crawl_job.resume_context == context
                and crawl_job.prefect_flow_run_id == previous_owner
            )

        def restore_pause() -> None:
            restore_hold(db, crawl_job)
            crawl_job.status = "manual_action_required"
            crawl_job.error_message = previous_error
            crawl_job.completed_at = previous_completion
            crawl_job.resume_context = previous_context
            self.crawl_job_repository.append_event(
                db, crawl_job_id=job_id, event_type="crawl.resume_unconfirmed",
                payload={
                    "manual_action_event_sequence": sequence,
                    "status": "manual_action_required",
                    "manual_action": manual_action,
                },
                emitted_by=requested_by or "api", auto_commit=False,
            )
            db.commit()
            raise CrawlControlError(
                "CRAWL_RESUME_UNCONFIRMED",
                "Could not confirm the previous worker stopped or resumed. Please retry.",
            )

        orchestrator = self.prefect_orchestrator
        # Local runners may implement only the original Boolean resume API.
        resume = orchestrator.resume_crawl_flow_run
        if getattr(orchestrator, "enabled", True):
            resume = getattr(orchestrator, "request_crawl_resume", resume)
        resumed_existing = resume(
            previous_owner, run_input={"strategy": selected_strategy, "resume_context": context},
        )
        if not resumed_existing and still_requested():
            if resumed_existing is None or self.execution_repository.live_worker_jobs(db, [cast(UUID, job_id)]):
                restore_pause()
            db.commit()
            trigger_result = self.prefect_orchestrator.trigger_crawl_flow(
                cast(UUID | str, job_id),
                cast(UUID | str | None, plan_id),
                source_site=source_site,
                crawl_phase=plan.content.crawl_phase,
                crawl_mode=effective_crawl_mode,
                idempotency_suffix=f"resume-{sequence}",
            )
            if still_requested():
                if trigger_result.flow_run_id:
                    crawl_job.prefect_flow_run_id = trigger_result.flow_run_id
                elif trigger_result.reason != "prefect_disabled":
                    restore_pause()
        db.commit()
        db.refresh(crawl_job)
        logger.info(
            "SCRAPE_RESUMED source=%s crawl_job_id=%s mode=%s resumed_existing=%s prefect_flow_run_id=%s",
            crawl_job.source_site,
            crawl_job.id,
            effective_crawl_mode,
            resumed_existing,
            getattr(crawl_job, "prefect_flow_run_id", None),
        )
        return crawl_job

    def _build_requested_event_payload(
        self,
        crawl_job: CrawlJob,
        *,
        execution_authority: ExecutionAuthorityV1,
    ) -> dict[str, Any]:
        request_payload = dict(crawl_job.request_payload or {})
        crawl_phase = resolve_crawl_phase(request_payload.get("crawl_phase"))
        crawl_mode = resolve_crawl_mode(
            crawl_job.source_site,
            request_payload.get("crawl_mode"),
        )
        content = execution_authority.dispatch_plan.content
        settings_contract = content.listing_settings or content.detail_settings
        assert settings_contract is not None
        crawl_phase = content.crawl_phase
        crawl_mode = settings_contract.crawl_mode
        return {
            "crawl_job_id": str(crawl_job.id),
            "source_site": crawl_job.source_site,
            "crawl_phase": crawl_phase,
            "crawl_mode": crawl_mode,
            "trigger_type": crawl_job.trigger_type,
            "schedule_id": str(crawl_job.schedule_id) if crawl_job.schedule_id else None,
            "requested_by": crawl_job.requested_by,
            "request_payload": request_payload,
            "dispatch_plan_id": (
                str(getattr(crawl_job, "dispatch_plan_id", None))
                if getattr(crawl_job, "dispatch_plan_id", None) is not None
                else None
            ),
            "dispatch_plan_fingerprint": getattr(
                crawl_job,
                "dispatch_plan_fingerprint",
                None,
            ),
            "resume_context": getattr(crawl_job, "resume_context", None),
            "status": crawl_job.status,
            "queued_at": crawl_job.queued_at.isoformat() if crawl_job.queued_at else None,
        }

    @staticmethod
    def _build_plan_request_payload(
        snapshot: DispatchPlanSnapshotV1,
    ) -> dict[str, Any]:
        content = snapshot.content
        settings_contract = content.listing_settings or content.detail_settings
        assert settings_contract is not None
        payload: dict[str, Any] = {
            "source_site": content.source_site,
            "crawl_phase": content.crawl_phase,
            "crawl_mode": settings_contract.crawl_mode,
            "dispatch_plan_id": str(snapshot.plan_id),
            "dispatch_plan_fingerprint": snapshot.plan_fingerprint,
            "category_ids": [
                selected.classification_id
                for selected in content.resolved_scope.selected_classifications
            ],
            "skip_existing": True,
        }
        if content.listing_settings is not None:
            payload.update(
                {
                    "max_pages": content.listing_settings.page_depth,
                    "page_depth": content.listing_settings.page_depth,
                    "run_page_cap": content.listing_settings.run_page_cap,
                    "lightweight_page_mode": DispatchPlanService.lightweight_page_mode(
                        snapshot
                    ),
                }
            )
            return payload

        detail_settings = content.detail_settings
        assert detail_settings is not None
        backlog_scope = detail_settings.backlog_scope
        detail_scope: str = backlog_scope.kind
        if detail_scope == "source_backlog":
            detail_scope = "global"
        payload.update(
            {
                "detail_scope": detail_scope,
                "detail_limit": snapshot.detail_target_count,
                "detail_statuses": list(
                    dict.fromkeys(
                        target.eligibility_status for target in snapshot.targets
                    )
                ),
            }
        )
        if backlog_scope.kind == "listing_batch":
            payload["source_listing_crawl_job_id"] = str(
                backlog_scope.source_listing_crawl_job_id
            )
        pacing = DispatchPlanService.detail_pacing_payload(snapshot)
        if pacing is not None:
            payload["detail_pacing"] = pacing
        payload["detail_concurrency"] = DispatchPlanService.detail_concurrency(
            snapshot
        )
        payload["lightweight_page_mode"] = DispatchPlanService.lightweight_page_mode(
            snapshot
        )
        return payload

    def get_multi_source_backlog_summary(
        self,
        db: Session,
    ) -> MultiSourceBacklogSummaryResponseV1:
        """Return per-source backlog counts, active conflicts, pacing, and budget snapshot."""

        pacing_service = ScraperPacingSettingsService(db)
        budget_snapshot = pacing_service.get_browser_worker_budget_snapshot()
        now = utc_now()

        pending_counts_by_source = CrawlJobListingRepository().count_eligible_targets_by_source(
            db, source_sites=ACTIVE_CRAWL_SOURCE_SITES, cutoff=now,
        )
        pacing_rows_by_source = {
            str(row.source_site): row
            for row in db.query(ScraperPacingSettings)
            .filter(ScraperPacingSettings.source_site.in_(ACTIVE_CRAWL_SOURCE_SITES))
            .all()
        }
        default_listing_pacing = ResolvedDetailPacing.from_payload(
            DEFAULT_LISTING_PACING.model_dump(),
            phase="listing",
        )
        default_detail_pacing = ResolvedDetailPacing.from_payload(
            DEFAULT_DETAIL_PACING.model_dump(),
            phase="detail",
        )

        active_counts, manual_details = CrawlJobRepository.active_counts_and_detail_conflicts(
            db, statuses=ACTIVE_MANUAL_DETAIL_STATUSES,
        )

        from app.sources.registry import get_source_spec

        rows: list[MultiSourceBacklogSummaryRowV1] = []
        for source_site in ACTIVE_CRAWL_SOURCE_SITES:
            typed_source = cast(SourceSite, source_site)
            pending_detail_count = pending_counts_by_source.get(source_site, 0)

            pacing_row = pacing_rows_by_source.get(source_site)
            if pacing_row is not None:
                listing_pacing = ScraperPacingSettingsService._resolved_from_row(
                    pacing_row,
                    phase="listing",
                )
                detail_pacing = ScraperPacingSettingsService._resolved_from_row(
                    pacing_row,
                    phase="detail",
                )
            else:
                listing_pacing = default_listing_pacing
                detail_pacing = default_detail_pacing
            supported_modes = [
                cast(Literal["headless", "headed"], mode)
                for mode in get_supported_crawl_modes(source_site)
            ]
            default_mode = cast(
                Literal["headless", "headed"],
                resolve_crawl_mode(source_site, None),
            )

            source_spec = get_source_spec(source_site)
            rows.append(
                MultiSourceBacklogSummaryRowV1(
                    source_site=typed_source,
                    label=SOURCE_LABELS[source_site],
                    group=source_spec.group if source_spec is not None else "boards",
                    group_label=(
                        source_spec.group_label
                        if source_spec is not None
                        else "Job Boards"
                    ),
                    is_agency=bool(source_spec.is_agency) if source_spec is not None else False,
                    payload_hydrates_detail=(
                        bool(source_spec.payload_hydrates_detail)
                        if source_spec is not None
                        else False
                    ),
                    pending_detail_count=pending_detail_count,
                    has_active_detail_conflict=source_site in manual_details,
                    active_detail_crawl_job_id=manual_details.get(source_site),
                    active_run_count=active_counts.get(source_site, 0),
                    default_crawl_mode=default_mode,
                    supported_crawl_modes=supported_modes,
                    default_max_pages=resolve_default_max_pages(source_site),
                    listing_concurrency=listing_pacing.concurrency,
                    detail_concurrency=detail_pacing.concurrency,
                    lightweight_page_mode=detail_pacing.lightweight_page_mode,
                    is_browser_backed=is_browser_backed_source(source_site),
                )
            )

        return MultiSourceBacklogSummaryResponseV1(
            global_browser_worker_budget=budget_snapshot["global_browser_worker_budget"],
            active_browser_workers=budget_snapshot["active_browser_workers"],
            queued_browser_workers=budget_snapshot["queued_browser_workers"],
            sources=rows,
        )

    def preview_multi_source_launch(
        self,
        db: Session,
        request: MultiSourceLaunchPreviewRequestV1,
        *,
        prepared_by: str = "api",
    ) -> MultiSourceLaunchPreviewResponseV1:
        """Prepare independent single-Source Dispatch Plans for a Multi-Source Launch."""

        pacing_service = ScraperPacingSettingsService(db)
        budget_snapshot = pacing_service.get_browser_worker_budget_snapshot()
        plan_service = self._dispatch_plan_service_factory(db)
        sub_phases: tuple[Literal["listing", "detail"], ...] = (
            ("listing", "detail")
            if request.phase == "listing_and_detail"
            else (request.phase,)
        )

        rows: list[MultiSourceLaunchPreviewRowV1] = []
        for source_spec in request.sources:
            source_site = source_spec.source_site
            listing_pacing = pacing_service.resolve(source_site, phase="listing")
            detail_pacing = pacing_service.resolve(source_site, phase="detail")
            listing_concurrency = listing_pacing.concurrency
            detail_concurrency = detail_pacing.concurrency
            lightweight_page_mode = detail_pacing.lightweight_page_mode
            browser_backed = is_browser_backed_source(source_site)
            effective_crawl_mode = cast(
                Literal["headless", "headed"],
                resolve_crawl_mode(source_site, source_spec.crawl_mode),
            )

            for sub_phase in sub_phases:
                effective_max_pages = (
                    (
                        source_spec.max_pages
                        if source_spec.max_pages is not None
                        else resolve_default_max_pages(source_site)
                    )
                    if sub_phase == "listing"
                    else None
                )
                effective_detail_run_cap = (
                    source_spec.detail_run_cap if sub_phase == "detail" else None
                )

                row = self._prepare_multi_source_preview_row(
                    db,
                    plan_service=plan_service,
                    source_spec=source_spec,
                    crawl_phase=sub_phase,
                    crawl_mode=effective_crawl_mode,
                    effective_max_pages=effective_max_pages,
                    effective_detail_run_cap=effective_detail_run_cap,
                    listing_concurrency=listing_concurrency,
                    detail_concurrency=detail_concurrency,
                    lightweight_page_mode=lightweight_page_mode,
                    browser_backed=browser_backed,
                    prepared_by=prepared_by,
                )
                rows.append(row)

        ready_count = sum(1 for row in rows if row.status == "ready")
        if ready_count > 0:
            db.commit()
        else:
            db.rollback()

        skipped_count = len(rows) - ready_count
        total_browser_slots_requested = sum(
            row.browser_slots_requested for row in rows if row.status == "ready"
        )
        return MultiSourceLaunchPreviewResponseV1(
            phase=request.phase,
            global_browser_worker_budget=budget_snapshot["global_browser_worker_budget"],
            active_browser_workers=budget_snapshot["active_browser_workers"],
            queued_browser_workers=budget_snapshot["queued_browser_workers"],
            total_browser_slots_requested=total_browser_slots_requested,
            ready_count=ready_count,
            skipped_count=skipped_count,
            rows=rows,
        )

    def _prepare_multi_source_preview_row(
        self,
        db: Session,
        *,
        plan_service: DispatchPlanService,
        source_spec: MultiSourceLaunchSourceSpecV1,
        crawl_phase: Literal["listing", "detail"],
        crawl_mode: Literal["headless", "headed"],
        effective_max_pages: int | None,
        effective_detail_run_cap: int | None,
        listing_concurrency: int,
        detail_concurrency: int,
        lightweight_page_mode: bool,
        browser_backed: bool,
        prepared_by: str,
    ) -> MultiSourceLaunchPreviewRowV1:
        source_site = source_spec.source_site
        base_kwargs: dict[str, Any] = {
            "source_site": source_site,
            "crawl_phase": crawl_phase,
            "crawl_mode": crawl_mode,
            "detail_run_cap": effective_detail_run_cap,
            "max_pages": effective_max_pages,
            "listing_concurrency": listing_concurrency,
            "detail_concurrency": detail_concurrency,
            "lightweight_page_mode": lightweight_page_mode,
            "is_browser_backed": browser_backed,
        }

        savepoint = db.begin_nested()
        try:
            one_off_request = self._build_multi_source_one_off_request(
                db,
                source_spec=source_spec,
                crawl_phase=crawl_phase,
                crawl_mode=crawl_mode,
                effective_max_pages=effective_max_pages,
                effective_detail_run_cap=effective_detail_run_cap,
            )
            preparation = plan_service.prepare_run(
                one_off_request,
                prepared_by=prepared_by,
                auto_commit=False,
            )
        except (DetailRunConflictError, ActiveManualDetailCrawlConflict) as exc:
            if savepoint.is_active:
                savepoint.rollback()
            reason = exc.message if isinstance(exc, CrawlControlError) else str(exc)
            return MultiSourceLaunchPreviewRowV1(
                **base_kwargs,
                status="skipped_conflict",
                reason=reason,
                browser_slots_requested=0,
            )
        except (CrawlControlError, ValueError) as exc:
            if savepoint.is_active:
                savepoint.rollback()
            reason = exc.message if isinstance(exc, CrawlControlError) else str(exc)
            return MultiSourceLaunchPreviewRowV1(
                **base_kwargs,
                status="skipped_error",
                reason=reason,
                browser_slots_requested=0,
            )
        except Exception:
            if savepoint.is_active:
                savepoint.rollback()
            logger.exception(
                "MULTI_SOURCE_PREVIEW_FAILED source=%s phase=%s",
                source_site,
                crawl_phase,
            )
            return MultiSourceLaunchPreviewRowV1(
                **base_kwargs,
                status="skipped_error",
                reason="Unexpected error while preparing dispatch plan",
                browser_slots_requested=0,
            )

        plan = preparation.plan
        backlog_eligible_count = 0
        selected_target_count = 0
        if crawl_phase == "detail":
            detail_settings = plan.content.detail_settings
            snapshot = detail_settings.backlog_snapshot if detail_settings else None
            if snapshot is not None:
                backlog_eligible_count = snapshot.eligible_target_count
                selected_target_count = snapshot.selected_target_count
        else:
            selected_target_count = plan.content.resolved_scope.query_target_count

        if plan.readiness.status == "ready" and (
            crawl_phase == "listing" or selected_target_count > 0
        ):
            if savepoint.is_active:
                savepoint.commit()
            slots = (
                (listing_concurrency if crawl_phase == "listing" else detail_concurrency)
                if browser_backed
                else 0
            )
            return MultiSourceLaunchPreviewRowV1(
                **base_kwargs,
                status="ready",
                backlog_eligible_count=backlog_eligible_count,
                selected_target_count=selected_target_count,
                browser_slots_requested=slots,
                plan_id=plan.plan_id,
                plan_fingerprint=plan.plan_fingerprint,
                confirmation_token=preparation.confirmation_token,
                expires_at=plan.expires_at,
            )

        if savepoint.is_active:
            savepoint.rollback()
        row_status, reason = self._classify_blocked_preview_row(
            crawl_phase=crawl_phase,
            selected_target_count=selected_target_count,
            blocking_errors=plan.readiness.blocking_errors,
        )
        return MultiSourceLaunchPreviewRowV1(
            **base_kwargs,
            status=row_status,
            reason=reason,
            backlog_eligible_count=backlog_eligible_count,
            selected_target_count=selected_target_count,
            browser_slots_requested=0,
        )

    @staticmethod
    def _build_multi_source_one_off_request(
        db: Session,
        *,
        source_spec: MultiSourceLaunchSourceSpecV1,
        crawl_phase: Literal["listing", "detail"],
        crawl_mode: Literal["headless", "headed"],
        effective_max_pages: int | None,
        effective_detail_run_cap: int | None,
    ) -> OneOffRunV1:
        source_site = source_spec.source_site
        if crawl_phase == "listing":
            assert effective_max_pages is not None
            if source_spec.classification_ids:
                scope = AuthoredCrawlScopeV1(
                    source_site=source_site,
                    mode="selected",
                    classification_ids=source_spec.classification_ids,
                )
            elif source_site == "offertoday":
                roots = SourceClassificationRegistry(db).list_top_level("offertoday")
                if not roots:
                    raise ScopeRuleInvalidError(
                        "No active top-level OfferToday classification available for listing",
                        context={"source_site": "offertoday"},
                    )
                scope = AuthoredCrawlScopeV1(
                    source_site="offertoday",
                    mode="selected",
                    classification_ids=(roots[0].classification_id,),
                )
            else:
                scope = AuthoredCrawlScopeV1(
                    source_site=source_site,
                    mode="all",
                    classification_ids=(),
                )
            return OneOffRunV1(
                scope=scope,
                listing_settings=ListingSettingsV1(
                    crawl_mode=crawl_mode,
                    page_depth=effective_max_pages,
                    run_page_cap=LISTING_TECHNICAL_RUN_PAGE_CAP,
                ),
            )

        backlog_scope: CrawlScopeBacklogScopeV1 | SourceBacklogScopeV1
        if source_spec.classification_ids:
            scope = AuthoredCrawlScopeV1(
                source_site=source_site,
                mode="selected",
                classification_ids=source_spec.classification_ids,
            )
            backlog_scope = CrawlScopeBacklogScopeV1(scope=scope)
        else:
            scope = AuthoredCrawlScopeV1(
                source_site=source_site,
                mode="all",
                classification_ids=(),
            )
            backlog_scope = SourceBacklogScopeV1()
        limit = (
            StopAfterDetailLimitV1(detail_run_cap=effective_detail_run_cap)
            if effective_detail_run_cap is not None
            else EntireSnapshotDetailLimitV1()
        )
        return OneOffRunV1(
            scope=scope,
            detail_settings=DetailSettingsV1(
                crawl_mode=crawl_mode,
                backlog_scope=backlog_scope,
                limit=limit,
            ),
        )

    @staticmethod
    def _classify_blocked_preview_row(
        *,
        crawl_phase: Literal["listing", "detail"],
        selected_target_count: int,
        blocking_errors,
    ) -> tuple[MultiSourceLaunchPreviewRowStatus, str]:
        for error in blocking_errors:
            if error.code == "DETAIL_RUN_CONFLICT":
                return "skipped_conflict", error.message
        for error in blocking_errors:
            if error.code == "DETAIL_BACKLOG_EMPTY":
                return "skipped_empty", error.message
        if crawl_phase == "detail" and selected_target_count == 0:
            return (
                "skipped_empty",
                "No eligible detail targets were found at review cutoff",
            )
        if blocking_errors:
            return "skipped_error", blocking_errors[0].message
        return "skipped_error", "Dispatch Plan is not runtime-ready"

    def dispatch_multi_source_launch(
        self,
        db: Session,
        request: MultiSourceLaunchDispatchRequestV1,
        *,
        requested_by: str | None = None,
    ) -> MultiSourceLaunchDispatchResponseV1:
        """Independently dispatch each confirmed single-Source Dispatch Plan."""

        self.reconcile_orphaned_active_jobs(db)
        self._reconcile_terminal_cancelling_jobs_only(db)
        rows: dict[int, MultiSourceLaunchDispatchResultRowV1] = {}
        # Keep a bounded window of committed but unsubmitted jobs. Only send
        # plain immutable requests across threads, never the caller's Session.
        limit = 4
        with ThreadPoolExecutor(max_workers=limit, thread_name_prefix="crawl-dispatch") as pool:
            for start in range(0, len(request.items), limit):
                pending: dict[int, _CrawlSubmission] = {}
                for index, item in enumerate(request.items[start:start + limit], start):
                    try:
                        _, submission = self._commit_prepared_plan(
                            db, plan_id=item.plan_id, confirmation_token=item.confirmation_token,
                            expected_plan_fingerprint=item.expected_plan_fingerprint,
                            expected_source_site=item.source_site, requested_by=requested_by,
                        )
                        pending[index] = submission
                        continue
                    except (DetailRunConflictError, ActiveManualDetailCrawlConflict) as exc:
                        status = "skipped_conflict"
                        reason = exc.message if isinstance(exc, CrawlControlError) else str(exc)
                    except (CrawlControlError, ValueError) as exc:
                        status = "failed"
                        reason = exc.message if isinstance(exc, CrawlControlError) else str(exc)
                    except Exception:
                        logger.exception("MULTI_SOURCE_DISPATCH_FAILED plan_id=%s", item.plan_id)
                        status, reason = "failed", "Unexpected error while dispatching plan"
                    db.rollback()
                    rows[index] = MultiSourceLaunchDispatchResultRowV1(
                        source_site=item.source_site, plan_id=item.plan_id, status=status, reason=reason,
                    )

                receipts = list(pool.map(self._submit_crawl, pending.values()))
                for (index, submission), receipt in zip(pending.items(), receipts, strict=True):
                    dispatch_reason: str | None
                    try:
                        status, dispatch_reason = self._record_submission(db, submission, receipt)
                    except Exception:
                        db.rollback()
                        logger.exception("CRAWL_RECEIPT_NOT_SAVED crawl_job_id=%s", submission.job_id)
                        status, dispatch_reason = "unconfirmed", "Could not save the Prefect response. Check this run."
                    rows[index] = MultiSourceLaunchDispatchResultRowV1(
                        source_site=submission.source_site, plan_id=submission.plan_id, status=status,
                        crawl_job_id=submission.job_id, reason=dispatch_reason,
                    )

        results = [rows[index] for index in range(len(request.items))]
        return MultiSourceLaunchDispatchResponseV1(
            dispatched_count=sum(row.status == "dispatched" for row in results),
            unconfirmed_count=sum(row.status == "unconfirmed" for row in results),
            skipped_count=sum(row.status == "skipped_conflict" for row in results),
            failed_count=sum(row.status == "failed" for row in results),
            results=results,
        )
