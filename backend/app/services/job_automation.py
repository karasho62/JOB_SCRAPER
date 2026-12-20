"""Opt-in job admissions. Persist quota before Prefect I/O, never park a worker."""
from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime, timedelta
from typing import Any, Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import func, or_, select, text, true
from sqlalchemy.orm import Session

from app.config import AI_ENRICHMENT_RUN_CONCURRENCY_MAX
from app.database import runtime_table_names
from app.models.enrichment_run import MANUAL_REUSE, RECOVERABLE_JOB_RUNS, EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.unattended import JobAutomation, JobReservation
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from app.services.enrichment_metrics import record_selection
from app.services.enrichment_run_service import (
    ACTIVE_SLOT_LOCK_KEY,
    EnrichmentRunService,
    PendingJobFilters,
)
from app.sources.registry import SOURCE_SPEC_BY_KEY
from app.utils.run_metrics import capture_totals, timed
from app.utils.time import as_utc, utc_now

HK = ZoneInfo("Asia/Hong_Kong")
AUTOMATIC = "automatic_pending"
MANUAL_WINDOW = timedelta(seconds=60)
# Enough items for the existing three-failure circuit, even on a large queue.
RECOVERY_BATCH = 3
ALLOWED_SOURCES = tuple(SOURCE_SPEC_BY_KEY)


class AutomationSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool
    source_sites: list[str] = Field(max_length=len(ALLOWED_SOURCES))
    daily_limit: int = Field(ge=0, le=2_147_483_647)
    batch_size: int = Field(ge=1, le=100)
    concurrency: int = Field(ge=1, le=AI_ENRICHMENT_RUN_CONCURRENCY_MAX)

    @model_validator(mode="after")
    def valid_scope(self) -> AutomationSettings:
        if self.enabled and not self.daily_limit:
            raise ValueError("Set a positive daily job limit before enabling automation")
        if len(set(self.source_sites)) != len(self.source_sites) or any(
            source not in ALLOWED_SOURCES for source in self.source_sites
        ):
            raise ValueError("Choose registered collection sources without duplicates")
        return self


class AutomationStatus(AutomationSettings):
    paused: bool
    quota_date: date
    reserved: int
    recent_reserved: int
    remaining: int
    blocked_reason: str | None
    last_outcome: str | None
    last_tick_at: datetime | None
    next_check_at: datetime | None
    source_options: list[str]


class AutomationConflict(ValueError):
    """Safe, operator-facing validation messages only."""


def _policy(db: Session) -> JobAutomation | None:
    return db.get(JobAutomation, 1, populate_existing=True, with_for_update=True)


def _used(db: Session, day: date) -> tuple[int, int]:
    used, recent = db.execute(select(
        func.sum(JobReservation.reserved), func.sum(JobReservation.recent)
    ).where(JobReservation.quota_date == day)).one()
    return int(used or 0), int(recent or 0)


def status(db: Session, *, now: datetime | None = None) -> AutomationStatus:
    day = as_utc(now or utc_now()).astimezone(HK).date()
    row = db.get(JobAutomation, 1)
    used, recent = _used(db, day)
    limit = row.daily_limit if row else 0
    return AutomationStatus(
        enabled=bool(row and row.enabled), paused=bool(row and row.paused),
        quota_date=day, daily_limit=limit, reserved=used, recent_reserved=recent,
        remaining=max(0, limit - used), batch_size=row.batch_size if row else 20,
        concurrency=row.concurrency if row else 1, source_sites=list(row.source_sites) if row else [],
        source_options=list(ALLOWED_SOURCES), blocked_reason=row.blocked_reason if row else None,
        last_outcome=row.last_outcome if row else None,
        last_tick_at=as_utc(row.last_tick_at) if row and row.last_tick_at else None,
        next_check_at=as_utc(row.next_check_at) if row and row.next_check_at else None,
    )


def _test_after(stamp: str | None, previous: datetime | None) -> bool:
    if not stamp or not previous:
        return False
    try:
        return as_utc(datetime.fromisoformat(stamp)) > as_utc(previous)
    except ValueError:
        return False


def configure(
    db: Session, change: AutomationSettings | Literal["pause", "resume"],
) -> AutomationStatus:
    """Serialize first enablement with claims. Changes never reset quota or cooldown."""
    EnrichmentRunService(db)._acquire_active_slot_lock()
    row = _policy(db)
    if row is None:
        if isinstance(change, str):
            raise AutomationConflict("Configure job automation first")
        row = JobAutomation()
        row.id = 1
        db.add(row)
        db.flush()
    if isinstance(change, str):
        if not row.enabled:
            raise AutomationConflict("Enable job automation before pausing or resuming")
        row.paused = change == "pause"
    else:
        for name, value in change.model_dump().items():
            setattr(row, name, value)
    if row.enabled and change != "pause":
        meta = AIRuntimeSettingsService(db).get_profile_runtime_metadata("jobs")
        if not meta.is_ready or not meta.config_fingerprint:
            raise AutomationConflict("Test the current Jobs profile successfully first")
        if row.blocked_reason == "authentication" and not _test_after(meta.last_tested_at, row.last_tick_at):
            raise AutomationConflict("Test the Jobs profile again after the authentication failure")
        if change == "resume" and row.profile_fingerprint != meta.config_fingerprint:
            raise AutomationConflict("Save settings to confirm the changed Jobs profile")
        row.profile_fingerprint = meta.config_fingerprint
        row.blocked_reason = None
    db.flush()
    if row.paused or not row.enabled:
        _cancel_unclaimed(EnrichmentRunService(db))
    return status(db)


def _cancel_unclaimed(service: EnrichmentRunService) -> None:
    # A lost dispatch receipt must not keep a manual slot indefinitely. A
    # worker holding a claim lock has already started and is allowed to drain.
    pending = service.db.scalar(
        select(EnrichmentRun.id).where(
            EnrichmentRun.source_type == AUTOMATIC, EnrichmentRun.status == "pending",
        ).with_for_update(skip_locked=True).limit(1)
    )
    if pending:
        service.cancel_run(pending, "Automatic dispatch paused before claim")


def _recent_slots(used: int, limit: int) -> int:
    # Differences of rounded cumulative counts also work for repeated one-item ticks.
    return ((used + limit) * 7 + 5) // 10 - (used * 7 + 5) // 10


@timed("selection")
def _select(
    service: EnrichmentRunService, row: JobAutomation, now: datetime, used: int, limit: int,
) -> tuple[list[str], int]:
    """Oldest first within each band. Keep both scans bounded including backfill."""
    cutoff = now.replace(tzinfo=None) - timedelta(days=1)
    # Do not retry poison items on each tick. Three attempted failures require
    # manual review. An interrupted call may have been charged even without
    # a receipt. Its review requirement must survive quota rollover, while
    # unstarted items from the same run get only a short deferral.
    deferred = (
        select(EnrichmentRunItem.job_id)
        .join(JobReservation, JobReservation.run_id == EnrichmentRunItem.run_id)
        .where(
            EnrichmentRunItem.job_id.is_not(None),
            EnrichmentRunItem.status.in_(("failed", "excluded", "cancelled")),
        )
        .group_by(EnrichmentRunItem.job_id)
        .having(or_(
            func.max(EnrichmentRunItem.created_at) >= cutoff,
            func.sum(EnrichmentRunItem.attempt_count) >= 3,
            func.count().filter(EnrichmentRunItem.error_code == "worker_interrupted") > 0,
        ))
    )
    query = service._query_pending_candidates(
        Job.id, func.lower(Job.source_site).label("source_site"),
        Job.source_classification_id, Job.source_classification_name,
        true().label("has_description"),
        filters=PendingJobFilters(source_sites=tuple(row.source_sites) or ALLOWED_SOURCES),
        require_description=True,
    ).filter(~Job.id.in_(deferred)).order_by(Job.created_at, Job.id)
    fresh = query.filter(Job.created_at >= cutoff).limit(limit).all()
    older = query.filter(Job.created_at < cutoff).limit(limit).all()
    eligible, _, _ = service._preflight_jobs([*fresh, *older])
    allowed = {item.id for item in eligible}
    new_ids = [str(job.id) for job in fresh if job.id in allowed]
    old_ids = [str(job.id) for job in older if job.id in allowed]
    n = min(len(new_ids), max(_recent_slots(used, limit), limit - len(old_ids)))
    # Interleave to avoid starving the oldest work on a slow or interrupted batch.
    old_count = min(len(old_ids), limit-n)
    count = n + old_count
    selected: list[str] = []
    i = j = 0
    while len(selected) < count:
        if i * count < (len(selected) + 1) * n:
            selected.append(new_ids[i])
            i += 1
        else:
            selected.append(old_ids[j])
            j += 1
    return selected, n


def _try_slot(db: Session) -> bool:
    if db.get_bind().dialect.name != "postgresql":
        return True
    return bool(db.scalar(
        text("SELECT pg_try_advisory_xact_lock(hashtext(:key))"), {"key": ACTIVE_SLOT_LOCK_KEY},
    ))


def _admit(db: Session, service: EnrichmentRunService, now: datetime) -> tuple[str, str | None]:
    if not _try_slot(db):
        return "busy", None
    row = _policy(db)
    if not row:
        return "disabled", None
    if not row.enabled or row.paused or row.blocked_reason:
        _cancel_unclaimed(service)
        if not row.enabled:
            return "disabled", None
        return row.blocked_reason or "paused", None
    if row.next_check_at and as_utc(row.next_check_at) > now:
        return "cooldown", None
    row.last_tick_at = now
    active = service.get_active_run(include_job_ids=False)
    if active:
        if active.source_type == AUTOMATIC and active.status == "pending" and not active.prefect_flow_run_id:
            return "redelivery", str(active.id)
        return "busy", None
    if db.scalar(select(EnrichmentRun.id).where(EnrichmentRun.status == "waiting").limit(1)):
        if service.promote_next_ready_waiting_run():
            return "waiting_promoted", None
    latest = db.scalar(select(func.max(EnrichmentRun.completed_at)).where(
        EnrichmentRun.source_type == AUTOMATIC,
    ))
    if latest and as_utc(latest) + MANUAL_WINDOW > now:
        return "manual_window", None
    day = now.astimezone(HK).date()
    used, _ = _used(db, day)
    capacity = min(row.batch_size, row.daily_limit - used)
    if capacity <= 0:
        return "daily_limit", None
    # An elapsed deadline permits a small, normally charged batch. Keep the
    # marker through idle ticks, missing acknowledgments and reuse-only runs.
    recovery = {}
    if row.next_check_at:
        capacity = min(capacity, RECOVERY_BATCH)
        recovery["recovery_after"] = as_utc(row.next_check_at).isoformat()
    runtime = AIRuntimeSettingsService(db)
    meta = runtime.get_profile_runtime_metadata("jobs")
    if not meta.is_ready or not meta.config_fingerprint or meta.config_fingerprint != row.profile_fingerprint:
        row.blocked_reason = "profile_changed"
        return row.blocked_reason, None
    with capture_totals() as totals:
        ids, recent = _select(service, row, now, used, capacity)
        if not ids:
            return "no_candidates", None
        run = service._create_run(
            source_type=AUTOMATIC, job_ids=ids,
            run_snapshot={
                "concurrency": min(row.concurrency, runtime.get_effective_concurrency("jobs")),
                "profile_fingerprint": row.profile_fingerprint,
                "source_sites": row.source_sites, "delivery": 0,
                **recovery,
            },
        )
    key = str(run.id)
    reservation = JobReservation()
    reservation.run_id = key
    reservation.quota_date = day
    reservation.reserved = len(ids)
    reservation.recent = recent
    reservation.created_at = now
    db.add(reservation)
    record_selection(db, "job_ai", key, totals)
    return "reserved", key


def allowed_concurrency(db: Session, run: EnrichmentRun) -> int:
    """Fail closed if authorization changed between reservation and worker claim."""
    snapshot = run.run_snapshot or {}
    policy = db.get(JobAutomation, 1, populate_existing=True)
    reserved = db.get(JobReservation, str(run.id))
    if not (
        policy and policy.enabled and not policy.paused and not policy.blocked_reason
        and reserved and reserved.reserved == run.total_items
        and snapshot.get("profile_fingerprint") == policy.profile_fingerprint
        and snapshot.get("source_sites") == policy.source_sites
        and run.execution_mode == "interactive"
        and (not policy.next_check_at or as_utc(policy.next_check_at) <= utc_now())
    ):
        return 0
    meta = AIRuntimeSettingsService(db).get_profile_runtime_metadata("jobs")
    if not meta.is_ready or not meta.config_fingerprint or meta.config_fingerprint != policy.profile_fingerprint:
        return 0
    return min(int(snapshot.get("concurrency") or 0), policy.concurrency)


def confirm_recovery(db: Session, run: EnrichmentRun) -> None:
    """Only a published generation may lift the matching expired cooldown."""
    snapshot = run.run_snapshot or {}
    if run.source_type != AUTOMATIC or not snapshot.get("recovery_after"):
        return
    policy = _policy(db)
    if (
        policy and not policy.blocked_reason and policy.next_check_at
        and snapshot.get("profile_fingerprint") == policy.profile_fingerprint
        and snapshot["recovery_after"] == as_utc(policy.next_check_at).isoformat()
        and as_utc(policy.next_check_at) <= utc_now()
    ):
        policy.next_check_at = None


def persist_failure(
    db: Session, run: EnrichmentRun, reason: str | None, delay: float = 0,
) -> None:
    """Persist the circuit in the same transaction as the failed item, not telemetry."""
    if run.source_type != AUTOMATIC or reason not in {"authentication", "provider_cooldown", "provider_unavailable"}:
        return
    policy = _policy(db)
    if not policy:
        return
    now = utc_now()
    if reason == "authentication":
        policy.blocked_reason = reason
        policy.last_tick_at = now
    elif delay > 86400 * 365:
        # An unrepresentable or extreme server deadline requires human review.
        policy.blocked_reason = "provider_wait"
        policy.last_tick_at = now
    else:
        deadline = now + timedelta(seconds=max(900, delay))
        if not policy.next_check_at or as_utc(policy.next_check_at) < deadline:
            policy.next_check_at = deadline
    policy.last_outcome = reason


def _repair_delivery(
    service: EnrichmentRunService, now: datetime,
) -> str | None:
    """Replace a confirmed terminal owner once. Never reissue a possible model call."""
    db = service.db
    active = service.get_active_run(include_job_ids=False)
    if not active or active.source_type not in RECOVERABLE_JOB_RUNS:
        return None
    if not active.prefect_flow_run_id:
        if active.source_type == MANUAL_REUSE and active.status == "pending":
            return "exact_pending"
        return None
    run_id, owner = str(active.id), str(active.prefect_flow_run_id)
    updated_at = as_utc(active.started_at or active.created_at or now)
    if (now - updated_at) < timedelta(minutes=3):
        return "busy"
    db.rollback()
    state = service._get_prefect_flow_state_type(owner)
    if state not in {"CRASHED", "FAILED", "CANCELLED", "COMPLETED"}:
        return "busy"
    run = service._lock_run(run_id)
    if (
        not run or run.source_type not in RECOVERABLE_JOB_RUNS or run.prefect_flow_run_id != owner
        or run.status not in {"running", "pending", "stopping"}
    ):
        return "owner_changed"
    if state == "CANCELLED" or run.status == "stopping":
        service.cancel_run(run_id, "Automation stopped")
        return "stopped"
    snapshot = dict(run.run_snapshot or {})
    if int(snapshot.get("delivery", 0)) >= 1:
        service.mark_run_failed(run_id, "Automatic recovery exhausted")
        return "recovery_exhausted"
    interrupted = db.query(EnrichmentRunItem).filter(
        EnrichmentRunItem.run_id == run_id, EnrichmentRunItem.status == "running",
    )
    if run.source_type == MANUAL_REUSE:
        # Exact reuse cannot generate. Its publication and item settlement
        # commit together, so unfinished items can safely repeat the checks.
        reset = interrupted.update({"status": "pending", "started_at": None}, synchronize_session=False)
        run.pending_items = int(run.pending_items or 0) + reset
    else:
        failed = interrupted.update({
            "status": "failed", "completed_at": now.replace(tzinfo=None),
            "error_code": "worker_interrupted", "error_message": "Interrupted after claim, review before retry",
        }, synchronize_session=False)
        run.failed_items = int(run.failed_items or 0) + failed
    if not run.pending_items:
        db.flush()
        service._finalize_execution(run_id)
        return "settled"
    run.run_snapshot = {**snapshot, "delivery": 1, "previous_owner": owner}
    run.prefect_flow_run_id = None
    run.current_job_title = None
    run.status = "pending"
    db.flush()
    return "exact_pending" if run.source_type == MANUAL_REUSE else "recovered"


def tick(
    factory: Callable[[], Session], *, now: datetime | None = None, orchestrator: Any = None,
) -> str:
    """One control tick, with no transaction or quota lock across Prefect HTTP."""
    now = as_utc(now or utc_now())
    with factory() as db:
        if EnrichmentRun.__tablename__ not in runtime_table_names(db):
            return "disabled"
        service = EnrichmentRunService(db, prefect_orchestrator=orchestrator)
        repaired = _repair_delivery(service, now)
        if repaired == "exact_pending":
            # Only redeliver a previously authorised manual run. Never admit
            # new items here, even if the automatic schedule is disabled.
            key = db.scalar(select(EnrichmentRun.id).where(
                EnrichmentRun.source_type == MANUAL_REUSE, EnrichmentRun.status == "pending",
                EnrichmentRun.execution_mode == "interactive", EnrichmentRun.prefect_flow_run_id.is_(None),
            ))
            db.commit()
            if key is None:
                return "owner_changed"
            try:
                return "dispatched" if service.request_run_execution(key) else "delivery_pending"
            except Exception:
                return "delivery_pending"
        if repaired:
            db.commit()
            if repaired != "recovered":
                return repaired
        if db.get(JobAutomation, 1) is None:
            return "disabled"
        outcome, run_id = _admit(db, service, now)
        policy = db.get(JobAutomation, 1)
        if policy and outcome not in {"busy", "disabled", "paused", "cooldown"}:
            policy.last_outcome = outcome
        db.commit()
        if run_id is None:
            return outcome
        # Retry a missing acknowledgement on a later tick with the same
        # Prefect idempotency key and the original reservation.
        try:
            sent = service.request_run_execution(run_id, source_service="nas-control")
        except Exception:
            sent = False
        outcome = "dispatched" if sent else "delivery_pending"
        policy = _policy(db)
        if policy and policy.last_outcome in {"reserved", "redelivery"} and policy.last_tick_at and as_utc(policy.last_tick_at) == now:
            policy.last_outcome = outcome
            db.commit()
        return outcome
