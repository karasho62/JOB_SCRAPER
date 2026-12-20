"""Coalesce missed schedule triggers while preserving frozen work and scope."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.crawl_job import CrawlJob
from app.models.schedule import ScrapeSchedule
from app.models.unattended import DeferredSchedule, SourceVerification
from app.services.source_verification import current_hold, installed
from app.utils.time import utc_now

logger = logging.getLogger(__name__)


class TickSkipped(RuntimeError):
    """The delivery was handled without creating a new job."""


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def active(schedule: ScrapeSchedule | None) -> bool:
    return bool(
        schedule is not None
        and schedule.lifecycle_state == "active"
        and schedule.is_active
        and not schedule.archived_at
    )


def _matches(row: DeferredSchedule, schedule: ScrapeSchedule) -> bool:
    return row.source_site == schedule.source_site and row.crawl_phase == schedule.crawl_phase


def admit_tick(
    db: Session,
    schedule: ScrapeSchedule,
    *,
    triggered_at: datetime,
    catch_up: bool,
) -> None:
    """Take the rule lock first. Hold it through plan consumption and job creation.

    A delayed Prefect delivery and an ordinary trigger racing a recovery observe
    the same watermark. A manual run cannot acknowledge a schedule's debt.
    """
    if not installed(db):
        return
    now = utc_now()
    db.refresh(schedule, with_for_update=True)
    row = db.get(DeferredSchedule, schedule.id, populate_existing=True)
    if not active(schedule) or (
        catch_up and (row is None or row.consumed_at or not _matches(row, schedule))
    ):
        if row is not None and row.consumed_at is None:
            row.consumed_at = now
        db.commit()
        raise TickSkipped("obsolete_schedule")
    instant = min(now, _utc(triggered_at))
    if row is not None and row.consumed_at and instant <= _utc(row.consumed_at):
        db.commit()
        raise TickSkipped("already_delivered")
    hold = current_hold(db, str(schedule.source_site), lock=True)
    pending = row is not None and row.consumed_at is None
    if row is None:
        row = DeferredSchedule()
        row.schedule_id = UUID(str(schedule.id))
        db.add(row)
    if not catch_up:
        if (
            row.triggered_at is None
            or not _matches(row, schedule)
            or _utc(row.triggered_at) < instant
        ):
            row.triggered_at = instant
        row.source_site = str(schedule.source_site)
        row.crawl_phase = str(schedule.crawl_phase)
        row.crawl_job_id = None
        row.consumed_at = None
    if hold is not None:
        db.commit()
        raise TickSkipped("source_verification_pending")
    # Other eligible rules for this source may have won the same control
    # tick. Recheck after taking the source lock, not just during discovery.
    if pending and db.scalar(
        select(CrawlJob.id)
        .where(
            CrawlJob.source_site == schedule.source_site,
            CrawlJob.status.in_(("queued", "dispatching", "running", "cancelling")),
        )
        .limit(1)
    ):
        db.commit()
        raise TickSkipped("original_work_pending")
    db.flush()


def acknowledge_tick(db: Session, schedule: ScrapeSchedule, job_id: UUID) -> None:
    if installed(db):
        row = db.get(DeferredSchedule, schedule.id)
        if row is not None and row.consumed_at is None and _matches(row, schedule):
            row.crawl_job_id = job_id
            row.consumed_at = utc_now()


def invalidate_tick(db: Session, schedule_id: UUID) -> None:
    """Disable, archive, move or delete never revives an obsolete delivery."""
    if installed(db):
        row = db.get(DeferredSchedule, schedule_id, with_for_update=True)
        if row is not None and row.consumed_at is None:
            row.consumed_at = utc_now()


def finish_empty_detail_tick(db: Session, schedule: ScrapeSchedule) -> str:
    """Acknowledge a valid empty snapshot while still holding both admission locks."""
    # A missed detail tick can precede a missed listing for the same source.
    # Preserve it until the listing has had a chance to populate the backlog.
    listing = db.scalar(
        select(DeferredSchedule.schedule_id)
        .join(ScrapeSchedule, ScrapeSchedule.id == DeferredSchedule.schedule_id)
        .where(
            DeferredSchedule.source_site == schedule.source_site,
            DeferredSchedule.crawl_phase == "listing",
            DeferredSchedule.consumed_at.is_(None),
            ScrapeSchedule.source_site == schedule.source_site,
            ScrapeSchedule.crawl_phase == "listing",
            ScrapeSchedule.lifecycle_state == "active",
            ScrapeSchedule.is_active.is_(True),
            ScrapeSchedule.archived_at.is_(None),
        )
        .limit(1)
    )
    if listing is not None:
        return "listing_pending"
    invalidate_tick(db, UUID(str(schedule.id)))
    return "detail_backlog_empty"


def catch_up_one(factory: Any, dispatch: Any) -> str:
    """At most one catch-up per tick. Skip sites still draining original work."""
    with factory() as db:
        if not installed(db):
            return "not_installed"
        busy = (
            select(1)
            .where(
                CrawlJob.source_site == DeferredSchedule.source_site,
                CrawlJob.status.in_(("queued", "dispatching", "running", "cancelling")),
            )
            .exists()
        )
        held = (
            select(1).where(SourceVerification.source_site == DeferredSchedule.source_site).exists()
        )
        candidates = db.execute(
            select(DeferredSchedule.schedule_id, DeferredSchedule.triggered_at)
            .where(DeferredSchedule.consumed_at.is_(None), ~busy, ~held)
            .order_by(DeferredSchedule.triggered_at, DeferredSchedule.schedule_id)
        ).all()
    for key, instant in candidates:
        with factory() as db:
            schedule = db.get(ScrapeSchedule, key)
            if schedule is None:
                invalidate_tick(db, key)
                db.commit()
                continue
            try:
                result = dispatch.dispatch_schedule_crawl_job(
                    db,
                    schedule=schedule,
                    requested_by="prefect-catch-up",
                    triggered_at=instant,
                    catch_up=True,
                )
                return str(result.dispatch_status)
            except TickSkipped:
                continue
            except Exception as exc:
                db.rollback()
                logger.warning("Deferred rule %s remains pending (%s)", key, type(exc).__name__)
    return "idle"
