"""Source-level verification fence, owned by PostgreSQL, independent of Prefect."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any
from uuid import UUID

from sqlalchemy import case, or_, select, text
from sqlalchemy.orm import Session

from app.database import runtime_table_names
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.unattended import SourceVerification, VerificationMember
from app.scraper.retry_after import manual_retry_deadline
from app.utils.time import utc_now

logger = logging.getLogger(__name__)

ATTACHMENT_STAGES = frozenset(
    {"browser_session", "reuse_open_browser_unavailable", "cdp_bridge_unavailable"}
)
_LOCAL_STAGES = ATTACHMENT_STAGES | {
    "proxy_unavailable",
    "browser_profile_in_use",
    "profile_lock",
    "headed_display_unavailable",
}
PAUSED = "source_verification_wait"


def action_kind(action: Mapping[str, Any]) -> str:
    """Legacy helper failures sometimes carry action_type=human_verification."""
    stage = str(action.get("stage") or "").lower()
    classification = str(action.get("classification") or "").lower()
    action_type = str(action.get("action_type") or "").lower()
    evidence = action.get("evidence")
    if isinstance(evidence, Mapping) and evidence.get("reason") in {
        "cdp_session_unavailable", "cdp_browser_closed", "browser_target_closed",
    }:
        return "attachment"
    if (stage == "browser_session" and isinstance(evidence, Mapping)
            and evidence.get("reason") == "session_preflight"):
        # Legacy OfferToday session checks reused the CDP failure stage.
        stage = "session_preflight"
    if stage in ATTACHMENT_STAGES:
        return "attachment"
    if stage in _LOCAL_STAGES or action_type in {
        "environment_setup",
        "close_browser_window",
        "profile_recovery",
    }:
        return "local"
    if action_type == "source_wait":
        return "sibling"
    if classification in {"waf_challenge", "auth_expired", "captcha", "human_verification"}:
        return "verification"
    if manual_retry_deadline(action) or str(action.get("code")) == "429":
        return "server_wait"
    if not classification and action_type == "human_verification" and stage:
        return "verification"
    return classification or "other"


def installed(db: Session) -> bool:
    # The application engine is migrated. Some injected tools have a subset.
    return isinstance(db, Session) and "source_verifications" in runtime_table_names(db)


def lock_source(db: Session, source: str) -> None:
    """Serialize the absent-row case as well as existing verification changes."""
    if db.get_bind().dialect.name == "postgresql":
        db.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"job_scraper:source_verification:{source}"},
        )


def current_hold(db: Session, source: str, *, lock: bool = False) -> SourceVerification | None:
    if not installed(db):
        return None
    if lock:
        lock_source(db, source)
    return db.get(SourceVerification, source, populate_existing=True)


def require_open_source(db: Session, source: str) -> None:
    hold = current_hold(db, source, lock=True)
    if hold:
        from app.crawl_control.errors import CrawlControlError

        raise CrawlControlError(
            "SOURCE_VERIFICATION_REQUIRED",
            f"{source} is waiting for verification or resuming its original work.",
            context={"source_site": source, "owner_job_id": str(hold.owner_job_id)},
        )


def blocked(hold: SourceVerification | None, job_id: Any) -> bool:
    return hold is not None and (hold.phase != "recovering" or hold.owner_job_id != job_id)


def worker_status(db: Session) -> Any:
    """Fold the source check into the existing pre-I/O query. Never stop writes in flight."""
    # Production workers require the migration. Never add a catalog probe to
    # a heartbeat, even on an injected PostgreSQL engine.
    if not isinstance(db, Session) or (
        db.get_bind().dialect.name != "postgresql" and not installed(db)
    ):
        return CrawlJob.status
    gate = (
        select(1)
        .where(
            SourceVerification.source_site == CrawlJob.source_site,
            or_(
                SourceVerification.phase != "recovering",
                SourceVerification.owner_job_id != CrawlJob.id,
            ),
        )
        .correlate(CrawlJob)
        .exists()
    )
    return case(
        (CrawlJob.status.in_(("queued", "dispatching", "running")) & gate, PAUSED),
        else_=CrawlJob.status,
    ).label("status")


def register_pause(db: Session, job: CrawlJob, event: CrawlJobEvent) -> None:
    """Called under the job row lock, before committing the event."""
    if not installed(db):
        return
    action = dict((event.payload or {}).get("manual_action") or {})
    source = str(job.source_site)
    kind = action_kind(action)
    hold = current_hold(db, source, lock=True)
    if hold is None and kind != "verification":
        return
    db.flush()
    assert event.sequence_no is not None
    seq = int(event.sequence_no)
    job_id = UUID(str(job.id))
    if hold is None:
        hold = SourceVerification(owner_job_id=job_id, event_sequence=seq)
        hold.source_site = source
        db.add(hold)
    if hold.owner_job_id == job_id:
        # Re-attachment failed or the renewed session was challenged again.
        hold.phase = "paused"
        hold.event_sequence = seq
        hold.updated_at = utc_now()
    member = db.get(VerificationMember, job_id)
    if member is None:
        member = VerificationMember()
        member.crawl_job_id = job_id
        member.source_site = source
        db.add(member)
    member.event_sequence = seq
    action["source_hold_owner"] = str(hold.owner_job_id)
    action["pause_kind"] = kind
    action["event_sequence"] = seq
    action["source_wait"] = hold.owner_job_id != job_id
    event.payload = {**dict(event.payload or {}), "manual_action": action}


def protect_legacy_waits(db: Session) -> None:
    """Adopt genuine pre-upgrade challenges before any expiry or new dispatch."""
    from app.repositories.crawl_job_repository import CrawlJobRepository

    candidates = db.scalars(
        select(CrawlJob)
        .where(
            CrawlJob.status == "manual_action_required",
            ~select(1).where(VerificationMember.crawl_job_id == CrawlJob.id).exists(),
        )
        .order_by(CrawlJob.source_site, CrawlJob.updated_at, CrawlJob.id)
        .with_for_update()
    ).all()
    for job in candidates:
        event = CrawlJobRepository().get_latest_manual_action_event(db, job.id)
        if event is None:
            continue
        action = (event.payload or {}).get("manual_action") or {}
        if action_kind(action) == "verification":
            register_pause(db, job, event)
            db.flush()


def retain_interrupted_resume(db: Session, job: CrawlJob) -> bool:
    """A confirmed lost worker cannot release the source or its detail claims."""
    if not job.resume_context or job.status not in {"dispatching", "running"}:
        return False
    hold = current_hold(db, str(job.source_site), lock=True)
    if not hold or hold.owner_job_id != job.id or hold.phase != "recovering":
        return False
    from app.repositories.crawl_job_repository import CrawlJobRepository

    repo = CrawlJobRepository()
    event = repo.get_latest_manual_action_event(db, job.id)
    if event is None or event.sequence_no != hold.event_sequence:
        return False
    # A fresh event sequence also fences a late worker from a previous resume.
    message = (
        "Previous recovery worker stopped. Check the original browser and resume the retained run."
    )
    payload = dict(event.payload or {})
    # Keep the original pause as the lower bound across consecutive crashes.
    # Only completed pages after that exact event belong to this recovery.
    if (job.request_payload or {}).get("crawl_phase") == "listing":
        payload.setdefault("listing_recovery_origin", event.sequence_no)
    action = dict(payload.get("manual_action") or {})
    action.update(message=message, resume_supported=True)
    payload["manual_action"] = action
    repo.record_runtime_event(
        db,
        crawl_job_id=job.id,
        status="manual_action_required",
        event_type="crawl.manual_action_required",
        payload=payload,
        error_message=message,
        completed_at=utc_now(),
        emitted_by="source-recovery",
    )
    return True


def start_recovery(db: Session, job: CrawlJob, sequence: int) -> None:
    hold = current_hold(db, str(job.source_site), lock=True)
    if hold is None:
        return
    if (
        hold.owner_job_id != job.id
        or hold.event_sequence != sequence
        or hold.phase not in {"paused", "ready"}
    ):
        from app.crawl_control.errors import CrawlControlError

        raise CrawlControlError(
            "SOURCE_VERIFICATION_REQUIRED",
            "Resume the source verification owner first.",
            context={"owner_job_id": str(hold.owner_job_id)},
        )
    hold.phase = "recovering"
    hold.updated_at = utc_now()


def restore_hold(db: Session, job: CrawlJob) -> None:
    hold = current_hold(db, str(job.source_site), lock=True)
    if hold is not None and hold.owner_job_id == job.id:
        hold.phase = "paused"
        hold.updated_at = utc_now()


def pause_sibling(db: Session, job: CrawlJob) -> bool:
    """A queued or drained sibling keeps its own frozen plan, events and profile."""
    if job.status not in {"queued", "dispatching", "running"}:
        return False
    hold = current_hold(db, str(job.source_site))
    if not blocked(hold, job.id):
        return False
    from app.repositories.crawl_job_repository import CrawlJobRepository

    message = "Waiting for the original verification on this source."
    CrawlJobRepository().record_runtime_event(
        db,
        crawl_job_id=job.id,
        status="manual_action_required",
        event_type="crawl.manual_action_required",
        payload={
            "source_site": str(job.source_site),
            "manual_action": {
                "action_type": "source_wait",
                "stage": "source_wait",
                "message": message,
                "source_site": str(job.source_site),
                "resume_supported": True,
                "reuse_open_browser_supported": False,
            },
        },
        error_message=message,
        completed_at=utc_now(),
        emitted_by="source-verification",
    )
    return True


def sibling_stop(factory: Any, job_id: UUID | None, source: str) -> Any:
    """Let a draining listing worker save its own full cursor on a site stop."""
    if not job_id:
        return None
    with factory() as db:
        if not blocked(current_hold(db, source), job_id):
            return None
    from app.scraper.manual_action import ManualActionRequiredError

    return ManualActionRequiredError(
        source_site=source,
        stage="source_wait",
        action_type="source_wait",
        blocked_url="",
        message="Waiting for the original verification on this source.",
    )


def validate_attachment(action: Mapping[str, Any]) -> None:
    """Check the worker-visible path without launching or navigating a browser."""
    from app.crawl_control.errors import CrawlControlError
    from app.manual_actions.live_browser_registry import get_live_browser_registry
    from app.scraper.browser_profile_recovery import LIVENESS_LIVE, _probe_registry_session
    from app.scraper.isolated_worker_pool import (
        clamp_worker_count,
        discover_reusable_worker_profiles,
    )

    registry = get_live_browser_registry()
    profiles = discover_reusable_worker_profiles(
        str(action.get("browser_profile_path") or ""),
        requested_workers=clamp_worker_count(action.get("worker_count"), default=1),
        registry=registry,
    )
    if not profiles:
        raise CrawlControlError(
            "VERIFICATION_BROWSER_CLOSED",
            "No live verification browser for this run. Reopen its browser, complete verification and retry.",
        )
    for profile in profiles:
        session = registry.get(profile)
        if session and _probe_registry_session(session) == LIVENESS_LIVE:
            return
    raise CrawlControlError(
        "VERIFICATION_BRIDGE_UNAVAILABLE",
        "Browser recorded but unreachable from the container. Recheck the host Helper and its bridge. Keep the window open.",
    )


def recover_one(factory: Any, dispatch: Any) -> str:
    """Advance one retained cohort. The selected member survives a crash before submission."""
    with factory() as db:
        if not installed(db):
            return "not_installed"
        sources = list(
            db.scalars(
                select(SourceVerification.source_site)
                .join(CrawlJob, CrawlJob.id == SourceVerification.owner_job_id)
                .where(
                    or_(
                        SourceVerification.phase == "ready",
                        CrawlJob.status.in_(("completed", "cancelled", "failed")),
                    )
                )
                .order_by(SourceVerification.updated_at)
            )
        )
    for source in sources:
        with factory() as db:
            hold = current_hold(db, source, lock=True)
            if not hold:
                continue
            owner = db.get(CrawlJob, hold.owner_job_id)
            if owner is None:
                continue
            if hold.phase != "ready":
                if owner.status not in {"completed", "cancelled", "failed"}:
                    continue
                # Do not release missed schedules while another runner is draining.
                if db.scalar(
                    select(CrawlJob.id)
                    .where(
                        CrawlJob.source_site == source,
                        CrawlJob.status.in_(("queued", "dispatching", "running", "cancelling")),
                    )
                    .limit(1)
                ):
                    continue
                members = list(
                    db.scalars(
                        select(VerificationMember)
                        .where(VerificationMember.source_site == source)
                        .order_by(VerificationMember.joined_at, VerificationMember.crawl_job_id)
                    )
                )
                remaining: list[tuple[bool, VerificationMember]] = []
                for member in members:
                    job = db.get(CrawlJob, member.crawl_job_id)
                    if job is not None and job.status == "manual_action_required":
                        # A different browser may have received its own real
                        # challenge. Only a purely synthetic stop can resume
                        # without a second operator decision.
                        event = db.scalar(
                            select(CrawlJobEvent).where(
                                CrawlJobEvent.crawl_job_id == member.crawl_job_id,
                                CrawlJobEvent.sequence_no == member.event_sequence,
                            )
                        )
                        action = ((event.payload or {}).get("manual_action") or {}) if event else {}
                        remaining.append((action_kind(action) == "sibling", member))
                    elif job is not None and job.status in {"completed", "failed", "cancelled"}:
                        # Only release transient membership. All events, plans and data remain.
                        db.delete(member)
                if not remaining:
                    db.delete(hold)
                    db.commit()
                    return "released"
                automatic, member = min(remaining, key=lambda candidate: candidate[0])
                assert member.event_sequence is not None
                hold.owner_job_id = member.crawl_job_id
                hold.event_sequence = member.event_sequence
                hold.updated_at = utc_now()
                hold.phase = "ready" if automatic and owner.status == "completed" else "paused"
                if hold.phase == "paused":
                    db.commit()
                    return "operator_required"
            key, seq = hold.owner_job_id, hold.event_sequence
            hold.updated_at = utc_now()
            db.commit()
            try:
                dispatch.resume_crawl_job(
                    db,
                    crawl_job_id=key,
                    requested_by="source-recovery",
                    strategy="fresh_profile",
                    expected_event_sequence=seq,
                )
            except Exception as exc:
                db.rollback()
                logger.warning("Source recovery pending for %s (%s)", source, type(exc).__name__)
                continue
            return "resumed"
    return "idle"
