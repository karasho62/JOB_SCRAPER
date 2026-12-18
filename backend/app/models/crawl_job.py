from __future__ import annotations

import uuid

from sqlalchemy import (
    CheckConstraint,
    Column,
    DateTime,
    FetchedValue,
    ForeignKey,
    Index,
    Integer,
    JSON,
    String,
    Text,
    UniqueConstraint,
    event,
    inspect,
)
from sqlalchemy.dialects.postgresql import UUID
from typing import TYPE_CHECKING, Any, Optional

from sqlalchemy.orm import Mapped, query_expression, relationship

if TYPE_CHECKING:
    from app.models.crawl_dispatch_plan import CrawlDispatchPlan
    from app.models.crawl_job_execution import CrawlJobExecution
    from app.models.crawl_run import CrawlRun
    from app.models.schedule import ScheduleExecution, ScrapeSchedule

from app.database import Base
from app.utils.time import utc_now


class CrawlJob(Base):
    """Durable control-plane record for a crawl request."""

    __tablename__ = "crawl_jobs"
    __table_args__ = (
        UniqueConstraint(
            "dispatch_plan_id",
            name="uq_crawl_jobs_dispatch_plan_id",
        ),
        CheckConstraint(
            "(dispatch_plan_id IS NULL AND dispatch_plan_fingerprint IS NULL) "
            "OR (dispatch_plan_id IS NOT NULL AND "
            "dispatch_plan_fingerprint IS NOT NULL AND "
            "length(dispatch_plan_fingerprint) = 64)",
            name="ck_crawl_jobs_dispatch_plan_link",
        ),
        Index(
            "ix_crawl_jobs_status_queued_created",
            "status",
            "queued_at",
            "created_at",
        ),
        Index(
            "ix_crawl_jobs_queued_created",
            "queued_at",
            "created_at",
        ),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, index=True)
    source_site = Column(String(32), nullable=False, index=True)
    trigger_type = Column(String(32), nullable=False)
    schedule_id = Column(
        UUID(as_uuid=True),
        ForeignKey("scrape_schedules.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    dispatch_plan_id = Column(
        UUID(as_uuid=True),
        ForeignKey(
            "crawl_dispatch_plans.id",
            name="fk_crawl_jobs_dispatch_plan_id_crawl_dispatch_plans",
            ondelete="RESTRICT",
        ),
        nullable=True,
        index=True,
    )
    dispatch_plan_fingerprint = Column(String(64), nullable=True)
    prefect_flow_run_id = Column(String(64), nullable=True, index=True)
    status = Column(String(32), nullable=False, default="queued", index=True)
    request_payload = Column(JSON, nullable=False)
    resume_context = Column(JSON(none_as_null=True), nullable=True)
    requested_by = Column(String(255), nullable=True)
    queued_at = Column(DateTime(timezone=True), nullable=False, default=utc_now, index=True)
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)
    error_message = Column(Text, nullable=True)
    metrics = Column(JSON, nullable=True)
    # Read-only page counts for legacy listings and live OfferToday attempts.
    listing_request_summary: Mapped[Any] = query_expression()
    created_at = Column(DateTime(timezone=True), nullable=False, default=utc_now, index=True)
    updated_at = Column(DateTime(timezone=True), nullable=False, default=utc_now, onupdate=utc_now)

    schedule: Mapped[Optional["ScrapeSchedule"]] = relationship("ScrapeSchedule", back_populates="crawl_jobs")
    dispatch_plan: Mapped[Optional["CrawlDispatchPlan"]] = relationship(
        "CrawlDispatchPlan",
        foreign_keys=[dispatch_plan_id],
        uselist=False,
    )
    events: Mapped[list["CrawlJobEvent"]] = relationship(
        "CrawlJobEvent",
        back_populates="crawl_job",
        cascade="all, delete-orphan",
        order_by="asc(CrawlJobEvent.sequence_no)",
    )
    schedule_executions: Mapped[list["ScheduleExecution"]] = relationship("ScheduleExecution", back_populates="crawl_job")
    crawl_runs: Mapped[list["CrawlRun"]] = relationship("CrawlRun", back_populates="crawl_job")
    executions: Mapped[list["CrawlJobExecution"]] = relationship(
        "CrawlJobExecution",
        back_populates="crawl_job",
        cascade="all, delete-orphan",
        order_by="asc(CrawlJobExecution.created_at)",
    )


class CrawlJobEvent(Base):
    """Ordered event history for a crawl job."""

    __tablename__ = "crawl_job_events"
    __table_args__ = (
        UniqueConstraint("crawl_job_id", "sequence_no", name="uq_crawl_job_events_job_sequence"),
        Index(
            "ix_crawl_job_events_job_event_sequence",
            "crawl_job_id",
            "event_type",
            "sequence_no",
        ),
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    crawl_job_id = Column(
        UUID(as_uuid=True),
        ForeignKey("crawl_jobs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    # Allocated by the repository's INSERT expression under the job lock.
    # Include the value in RETURNING so it survives a non-expiring session
    # closing without a lazy SELECT. This marker adds no database default.
    sequence_no = Column(Integer, nullable=False, server_default=FetchedValue())
    event_type = Column(String(100), nullable=False)
    payload = Column(JSON, nullable=False)
    emitted_by = Column(String(100), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=utc_now, index=True)

    crawl_job: Mapped["CrawlJob"] = relationship("CrawlJob", back_populates="events")


@event.listens_for(CrawlJob, "before_update")
def _prevent_crawl_job_dispatch_plan_update(_mapper, _connection, crawl_job) -> None:
    state = inspect(crawl_job)
    if any(
        state.attrs[field].history.has_changes()
        for field in ("dispatch_plan_id", "dispatch_plan_fingerprint")
    ):
        raise ValueError("Crawl Job Dispatch Plan authority is immutable")
    if (
        crawl_job.dispatch_plan_id is not None
        and state.attrs.request_payload.history.has_changes()
    ):
        raise ValueError("Crawl Job request snapshot is immutable")
