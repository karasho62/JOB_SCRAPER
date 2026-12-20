import uuid

from sqlalchemy import (
    JSON,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    Uuid,
    text,
)
from sqlalchemy.orm import Mapped, deferred, relationship

from app.database import Base
from app.utils.time import utc_now_naive

MANUAL_REUSE = "manual_exact_reuse"
# Only these runs have a persisted delivery generation and fenced owner.
RECOVERABLE_JOB_RUNS = ("automatic_pending", MANUAL_REUSE)


class EnrichmentRun(Base):
    """Tracks a persisted enrichment orchestration run."""

    __tablename__ = "enrichment_runs"
    __table_args__ = (
        CheckConstraint(
            "execution_mode IN ('interactive', 'batch')",
            name="ck_enrichment_runs_execution_mode",
        ),
        Index(
            "ix_enrichment_runs_terminal_completed",
            text("completed_at DESC"),
            text("created_at DESC"),
            text("id DESC"),
            postgresql_where=text(
                "status IN ('completed', 'completed_with_failures', "
                "'completed_with_exclusions')"
            ),
        ),
    )

    id = Column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    source_type = Column(String(50), nullable=False, index=True)
    trigger_crawl_job_id = Column(
        Uuid(as_uuid=True),
        ForeignKey("crawl_jobs.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    status = Column(String(32), nullable=False, default="pending", index=True)
    execution_mode = Column(
        String(20),
        nullable=False,
        default="interactive",
        server_default="interactive",
    )
    provider_batch_id = Column(String(255), nullable=True, index=True)
    prefect_flow_run_id = Column(String(64), nullable=True, index=True)
    job_ids = Column(JSON, nullable=False)
    total_items = Column(Integer, nullable=False)
    pending_items = Column(Integer, nullable=False)
    completed_items = Column(Integer, nullable=False, default=0)
    failed_items = Column(Integer, nullable=False, default=0)
    cancelled_items = Column(Integer, nullable=False, default=0)
    excluded_items = Column(Integer, nullable=False, default=0)
    run_snapshot = deferred(Column(JSON, nullable=True))
    started_at = Column(DateTime, nullable=True)
    stop_requested_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)
    current_job_title = Column(String(255), nullable=True)
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime, default=utc_now_naive, nullable=False, index=True)

    items: Mapped[list["EnrichmentRunItem"]] = relationship(
        "EnrichmentRunItem",
        back_populates="run",
        cascade="all, delete-orphan",
        order_by="EnrichmentRunItem.position, EnrichmentRunItem.id",
    )


class EnrichmentRunItem(Base):
    """Tracks each item in an enrichment run."""

    __tablename__ = "enrichment_run_items"
    __table_args__ = (
        Index(
            "ix_enrichment_run_items_excluded_run_position",
            "run_id",
            "position",
            "id",
            postgresql_include=("job_id",),
            postgresql_where=text("status = 'excluded'"),
        ),
        Index(
            "ix_enrichment_run_items_run_status_position",
            "run_id",
            "status",
            "position",
            "id",
        ),
        Index(
            "ix_enrichment_run_items_active_job",
            "job_id",
            "run_id",
            postgresql_where=text("status IN ('pending', 'running')"),
        ),
        Index(
            "ix_enrichment_run_items_failed_job",
            "job_id",
            postgresql_where=text("status = 'failed'"),
        ),
        Index(
            "ix_enrichment_run_items_job_latest",
            "job_id",
            text("created_at DESC"),
            text("id DESC"),
        ),
    )

    id = Column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    run_id = Column(
        String(36),
        ForeignKey("enrichment_runs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    job_id = Column(
        Uuid(as_uuid=True),
        ForeignKey("jobs.id"),
        nullable=False,
        index=True,
    )
    position = Column(Integer, nullable=False)
    status = Column(String(32), nullable=False, default="pending")
    error_message = Column(Text, nullable=True)
    error_code = Column(String(64), nullable=True)
    attempt_count = Column(Integer, nullable=False, default=0)
    started_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=utc_now_naive, nullable=False, index=True)

    run: Mapped["EnrichmentRun"] = relationship("EnrichmentRun", back_populates="items")
