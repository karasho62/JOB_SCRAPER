import uuid

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    Uuid,
    desc,
    false,
    text,
)
from sqlalchemy.orm import Mapped, relationship

from app.database import Base
from app.utils.time import utc_now_naive


class CompanyEnrichmentRun(Base):
    """Tracks a persisted company enrichment orchestration run."""

    __tablename__ = "company_enrichment_runs"
    __table_args__ = (
        CheckConstraint(
            "execution_mode IN ('interactive', 'batch')",
            name="ck_company_enrichment_runs_execution_mode",
        ),
    )

    id = Column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    status = Column(String(32), nullable=False, default="pending", index=True)
    execution_mode = Column(
        String(20),
        nullable=False,
        default="interactive",
        server_default="interactive",
    )
    provider_batch_id = Column(String(255), nullable=True, index=True)
    prefect_flow_run_id = Column(String(64), nullable=True, index=True)
    total_items = Column(Integer, nullable=False)
    pending_items = Column(Integer, nullable=False)
    completed_items = Column(Integer, nullable=False, default=0)
    failed_items = Column(Integer, nullable=False, default=0)
    mode = Column(String(32), nullable=False, default="generate_missing")
    requested_limit = Column(Integer, nullable=False)
    web_search_enabled = Column(
        Boolean,
        nullable=False,
        default=False,
        server_default=false(),
    )
    started_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)
    current_company_name = Column(String(255), nullable=True)
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime, default=utc_now_naive, nullable=False, index=True)

    items: Mapped[list["CompanyEnrichmentRunItem"]] = relationship(
        "CompanyEnrichmentRunItem",
        back_populates="run",
        cascade="all, delete-orphan",
        order_by="CompanyEnrichmentRunItem.position, CompanyEnrichmentRunItem.id",
    )


class CompanyEnrichmentRunItem(Base):
    """Tracks each company inside a persisted company enrichment run."""

    __tablename__ = "company_enrichment_run_items"
    __table_args__ = (
        Index(
            "uq_company_enrichment_run_employer",
            "run_id",
            "canonical_employer_id",
            unique=True,
            postgresql_where=text("canonical_employer_id IS NOT NULL"),
            sqlite_where=text("canonical_employer_id IS NOT NULL"),
        ),
        Index(
            "ix_company_enrichment_run_items_run_position",
            "run_id",
            "position",
            "id",
            postgresql_include=("company_id",),
        ),
        Index(
            "ix_company_enrichment_run_items_running_identity",
            "run_id",
            desc("started_at"),
            desc("position"),
            desc("id"),
            postgresql_include=("company_id",),
            postgresql_where=text("status = 'running'"),
        ),
    )

    id = Column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    run_id = Column(
        String(36),
        ForeignKey("company_enrichment_runs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    company_id = Column(
        Uuid(as_uuid=True),
        ForeignKey("companies.id"),
        nullable=False,
        index=True,
    )
    # Historical and unlinked items keep their Source Company key.
    canonical_employer_id = Column(
        Uuid(as_uuid=True),
        ForeignKey("canonical_employers.id"),
        nullable=True,
    )
    position = Column(Integer, nullable=False)
    status = Column(String(32), nullable=False, default="pending")
    error_message = Column(Text, nullable=True)
    started_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=utc_now_naive, nullable=False, index=True)

    run: Mapped["CompanyEnrichmentRun"] = relationship("CompanyEnrichmentRun", back_populates="items")
