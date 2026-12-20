"""Small durable coordination records. Never store browser sessions or prompts here."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import JSON, CheckConstraint, DateTime, String
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base
from app.utils.time import utc_now


class SourceVerification(Base):
    """One alert per source. Only the owner may reopen its frozen cohort."""

    __tablename__ = "source_verifications"

    source_site: Mapped[str] = mapped_column(String(32), primary_key=True)
    owner_job_id: Mapped[UUID]
    event_sequence: Mapped[int]
    phase: Mapped[str] = mapped_column(String(16), default="paused")
    opened_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now
    )


class VerificationMember(Base):
    """Original work retained while a source is paused or draining on recovery."""

    __tablename__ = "verification_members"

    crawl_job_id: Mapped[UUID] = mapped_column(primary_key=True)
    source_site: Mapped[str] = mapped_column(String(32), index=True)
    event_sequence: Mapped[int | None]
    joined_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class DeferredSchedule(Base):
    """Latest missed trigger per rule and a delivery watermark for duplicate ticks."""

    __tablename__ = "deferred_schedules"

    schedule_id: Mapped[UUID] = mapped_column(primary_key=True)
    source_site: Mapped[str] = mapped_column(String(32), index=True)
    crawl_phase: Mapped[str] = mapped_column(String(32))
    triggered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    consumed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    crawl_job_id: Mapped[UUID | None]


class JobAutomation(Base):
    """Single explicitly enabled policy. A missing row is disabled."""

    __tablename__ = "job_automation"
    __table_args__ = (
        CheckConstraint("id = 1", name="ck_job_automation_singleton"),
        CheckConstraint(
            "daily_limit >= 0 AND batch_size > 0 AND concurrency > 0",
            name="ck_job_automation_limits",
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True, default=1, autoincrement=False)
    enabled: Mapped[bool] = mapped_column(default=False)
    paused: Mapped[bool] = mapped_column(default=False)
    source_sites: Mapped[list[str]] = mapped_column(JSON, default=list)
    daily_limit: Mapped[int] = mapped_column(default=0)
    batch_size: Mapped[int] = mapped_column(default=20)
    concurrency: Mapped[int] = mapped_column(default=1)
    profile_fingerprint: Mapped[str | None] = mapped_column(String(128))
    blocked_reason: Mapped[str | None] = mapped_column(String(64))
    last_outcome: Mapped[str | None] = mapped_column(String(64))
    last_tick_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_check_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now
    )


class JobReservation(Base):
    """Append-only admissions. A failed or cleaned up run never refunds a day."""

    __tablename__ = "job_reservations"
    __table_args__ = (
        CheckConstraint(
            "reserved > 0 AND recent >= 0 AND recent <= reserved",
            name="ck_job_reservations_count",
        ),
    )

    run_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    quota_date: Mapped[date] = mapped_column(index=True)
    reserved: Mapped[int]
    recent: Mapped[int]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class RunMeasurement(Base):
    """Only bounded aggregate counters and durations, never provider payloads."""

    __tablename__ = "run_measurements"

    workload: Mapped[str] = mapped_column(String(16), primary_key=True)
    run_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    counters: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now
    )
