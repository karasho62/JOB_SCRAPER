"""ORM models for LinkedIn Hiring Posts Lead Inbox & social_post Job Origin (ADR-0009, ADR-0013)."""

from __future__ import annotations

import uuid

from sqlalchemy import (
    JSON,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from typing import TYPE_CHECKING, Optional

from sqlalchemy.orm import Mapped, relationship

if TYPE_CHECKING:
    from app.models.canonical_employer import CanonicalEmployer
    from app.models.company import Company
    from app.models.job import Job

from app.database import Base
from app.utils.time import utc_now

SOCIAL_POST_TRIAGE_STATUSES = (
    "pending",
    "dismissed_non_hiring",
    "routed_outbound",
    "extracted",
    "failed",
)
SOCIAL_LEAD_STATUSES = (
    "pending_review",
    "promoted",
    "dismissed",
)
SOCIAL_CAPTURE_PROVIDERS = (
    "linkedin_cdp",
    "serper",
    "brave",
    "apify",
)
SOCIAL_CAPTURE_DATE_POSTED_OPTIONS = (
    "past-24h",
    "past-week",
    "past-month",
    "any",
)
SOCIAL_CAPTURE_SORT_BY_OPTIONS = (
    "date_posted",
    "relevance",
)
SOCIAL_CAPTURE_HOME_FEED_PREFILTER_MODES = (
    "broad_bilingual",
    "none",
    "watchlist_only",
)
SOCIAL_CAPTURE_TRIGGER_SOURCES = (
    "manual",
    "scheduled",
)
SOCIAL_CAPTURE_RUN_STATUSES = (
    "queued",
    "running",
    "completed",
    "skipped_browser_unavailable",
    "paused_auth_required",
    "rate_limited",
    "failed",
)
ACTIVE_SOCIAL_CAPTURE_RUN_STATUSES = (
    "queued",
    "running",
)


class SocialHiringPost(Base):
    """Raw unstructured social hiring post discovered outside the Published Job Corpus."""

    __tablename__ = "social_hiring_posts"
    __table_args__ = (
        CheckConstraint(
            "triage_status IN ('pending', 'dismissed_non_hiring', "
            "'routed_outbound', 'extracted', 'failed')",
            name="ck_social_hiring_posts_triage_status",
        ),
        Index(
            "ix_social_hiring_posts_triage_discovered",
            "triage_status",
            "discovered_at",
        ),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    activity_urn = Column(String(128), nullable=False, unique=True, index=True)
    provider = Column(String(32), nullable=False, index=True)
    post_url = Column(String(2048), nullable=False)
    author_name = Column(String(255), nullable=True)
    author_headline = Column(String(512), nullable=True)
    author_profile_url = Column(String(2048), nullable=True)
    raw_text = Column(Text, nullable=False, default="")
    image_urls = Column(JSON, nullable=False, default=list)
    outbound_job_urls = Column(JSON, nullable=False, default=list)
    raw_payload = Column(JSON, nullable=True)
    triage_status = Column(
        String(32),
        nullable=False,
        default="pending",
        server_default=text("'pending'"),
        index=True,
    )
    intent_reason = Column(Text, nullable=True)
    published_at = Column(DateTime(timezone=True), nullable=True)
    discovered_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        index=True,
    )
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
    )

    leads: Mapped[list["SocialHiringLead"]] = relationship(
        "SocialHiringLead",
        back_populates="post",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class SocialHiringLead(Base):
    """Candidate vacancy extracted from a Social Hiring Post awaiting operator triage."""

    __tablename__ = "social_hiring_leads"
    __table_args__ = (
        UniqueConstraint(
            "post_id",
            "role_index",
            name="uq_social_hiring_leads_post_role_index",
        ),
        CheckConstraint(
            "status IN ('pending_review', 'promoted', 'dismissed')",
            name="ck_social_hiring_leads_status",
        ),
        CheckConstraint(
            "confidence >= 0.0 AND confidence <= 1.0",
            name="ck_social_hiring_leads_confidence",
        ),
        CheckConstraint(
            "role_index >= 0",
            name="ck_social_hiring_leads_role_index",
        ),
        Index(
            "ix_social_hiring_leads_status_created",
            "status",
            "created_at",
        ),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    post_id = Column(
        UUID(as_uuid=True),
        ForeignKey("social_hiring_posts.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    role_index = Column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    status = Column(
        String(32),
        nullable=False,
        default="pending_review",
        server_default=text("'pending_review'"),
        index=True,
    )
    confidence = Column(
        Float,
        nullable=False,
        default=0.0,
        server_default=text("0.0"),
    )
    title = Column(String(255), nullable=False)
    company_name = Column(String(255), nullable=True)
    matched_company_id = Column(
        UUID(as_uuid=True),
        ForeignKey("companies.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    matched_canonical_employer_id = Column(
        UUID(as_uuid=True),
        ForeignKey("canonical_employers.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    location = Column(Text, nullable=True)
    country_code = Column(String(8), nullable=True, index=True)
    description = Column(Text, nullable=True)
    salary_range = Column(String(255), nullable=True)
    salary_min = Column(Integer, nullable=True)
    salary_max = Column(Integer, nullable=True)
    salary_currency = Column(String(10), nullable=True)
    employment_type_codes = Column(JSON, nullable=False, default=list)
    experience_min_years = Column(Integer, nullable=True)
    experience_max_years = Column(Integer, nullable=True)
    application_cta = Column(Text, nullable=True)
    extracted_payload = Column(JSON, nullable=True)
    operator_edited_fields = Column(JSON, nullable=False, default=list)
    promoted_job_id = Column(
        UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="SET NULL"),
        nullable=True,
        unique=True,
        index=True,
    )
    auto_promoted = Column(
        Boolean,
        nullable=False,
        default=False,
        server_default=text("false"),
    )
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        index=True,
    )
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
    )
    reviewed_at = Column(DateTime(timezone=True), nullable=True)

    post: Mapped["SocialHiringPost"] = relationship("SocialHiringPost", back_populates="leads")
    matched_company: Mapped[Optional["Company"]] = relationship("Company", foreign_keys=[matched_company_id])
    matched_canonical_employer: Mapped[Optional["CanonicalEmployer"]] = relationship(
        "CanonicalEmployer",
        foreign_keys=[matched_canonical_employer_id],
    )
    promoted_job: Mapped[Optional["Job"]] = relationship("Job", foreign_keys=[promoted_job_id])


class SocialPostJobEvidence(Base):
    """Provenance, selective fact locking, and Hiring Contact Evidence for social_post Jobs."""

    __tablename__ = "social_post_job_evidence"
    __table_args__ = (
        CheckConstraint(
            "length(evidence_hash) = 64",
            name="ck_social_post_job_evidence_hash",
        ),
        CheckConstraint(
            "enriched_evidence_hash IS NULL OR length(enriched_evidence_hash) = 64",
            name="ck_social_post_job_enriched_evidence_hash",
        ),
    )

    job_id = Column(
        UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        primary_key=True,
    )
    post_id = Column(
        UUID(as_uuid=True),
        ForeignKey("social_hiring_posts.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    lead_id = Column(
        UUID(as_uuid=True),
        ForeignKey("social_hiring_leads.id", ondelete="RESTRICT"),
        nullable=False,
        unique=True,
        index=True,
    )
    evidence_hash = Column(String(64), nullable=False)
    enriched_evidence_hash = Column(String(64), nullable=True)
    operator_authored_fields = Column(JSON, nullable=False, default=list)
    author_name = Column(String(255), nullable=True)
    author_headline = Column(String(512), nullable=True)
    author_profile_url = Column(String(2048), nullable=True)
    post_url = Column(String(2048), nullable=False)
    application_cta = Column(Text, nullable=True)
    captured_at = Column(DateTime(timezone=True), nullable=False, default=utc_now)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
    )

    job: Mapped["Job"] = relationship("Job", back_populates="social_post_evidence")
    post: Mapped["SocialHiringPost"] = relationship("SocialHiringPost", foreign_keys=[post_id])
    lead: Mapped["SocialHiringLead"] = relationship("SocialHiringLead", foreign_keys=[lead_id])


class SocialCaptureConfig(Base):
    """Singleton persisted watchlist, safety caps, and optional schedule for social post capture."""

    __tablename__ = "social_capture_configs"
    __table_args__ = (
        CheckConstraint(
            "provider IN ('linkedin_cdp', 'serper', 'brave', 'apify')",
            name="ck_social_capture_configs_provider",
        ),
        CheckConstraint(
            "date_posted IN ('past-24h', 'past-week', 'past-month', 'any')",
            name="ck_social_capture_configs_date_posted",
        ),
        CheckConstraint(
            "sort_by IN ('date_posted', 'relevance')",
            name="ck_social_capture_configs_sort_by",
        ),
        CheckConstraint(
            "home_feed_prefilter_mode IN ('broad_bilingual', 'none', 'watchlist_only')",
            name="ck_social_capture_configs_prefilter_mode",
        ),
        CheckConstraint(
            "max_queries_per_run >= 1 AND max_queries_per_run <= 10",
            name="ck_social_capture_configs_max_queries",
        ),
        CheckConstraint(
            "max_posts_per_query >= 1 AND max_posts_per_query <= 50",
            name="ck_social_capture_configs_max_posts_per_query",
        ),
        CheckConstraint(
            "max_home_feed_posts >= 0 AND max_home_feed_posts <= 60",
            name="ck_social_capture_configs_max_home_feed_posts",
        ),
        CheckConstraint(
            "max_new_posts_per_run >= 1 AND max_new_posts_per_run <= 80",
            name="ck_social_capture_configs_max_new_posts",
        ),
        CheckConstraint(
            "max_runs_per_day >= 1 AND max_runs_per_day <= 8",
            name="ck_social_capture_configs_max_runs_per_day",
        ),
        CheckConstraint(
            "scroll_delay_min_s >= 1.5 AND scroll_delay_min_s <= 15.0 "
            "AND scroll_delay_max_s >= scroll_delay_min_s AND scroll_delay_max_s <= 20.0",
            name="ck_social_capture_configs_scroll_delay",
        ),
        CheckConstraint(
            "query_delay_min_s >= 3.0 AND query_delay_min_s <= 30.0 "
            "AND query_delay_max_s >= query_delay_min_s AND query_delay_max_s <= 60.0",
            name="ck_social_capture_configs_query_delay",
        ),
    )

    id = Column(Integer, primary_key=True, default=1)
    provider = Column(
        String(32),
        nullable=False,
        default="linkedin_cdp",
        server_default=text("'linkedin_cdp'"),
    )
    queries = Column(JSON, nullable=False, default=list)
    date_posted = Column(
        String(16),
        nullable=False,
        default="past-week",
        server_default=text("'past-week'"),
    )
    sort_by = Column(
        String(16),
        nullable=False,
        default="date_posted",
        server_default=text("'date_posted'"),
    )
    include_home_feed = Column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text("true"),
    )
    home_feed_prefilter_mode = Column(
        String(32),
        nullable=False,
        default="broad_bilingual",
        server_default=text("'broad_bilingual'"),
    )
    max_queries_per_run = Column(
        Integer,
        nullable=False,
        default=5,
        server_default=text("5"),
    )
    max_posts_per_query = Column(
        Integer,
        nullable=False,
        default=20,
        server_default=text("20"),
    )
    max_home_feed_posts = Column(
        Integer,
        nullable=False,
        default=30,
        server_default=text("30"),
    )
    max_new_posts_per_run = Column(
        Integer,
        nullable=False,
        default=60,
        server_default=text("60"),
    )
    max_runs_per_day = Column(
        Integer,
        nullable=False,
        default=4,
        server_default=text("4"),
    )
    scroll_delay_min_s = Column(
        Float,
        nullable=False,
        default=2.5,
        server_default=text("2.5"),
    )
    scroll_delay_max_s = Column(
        Float,
        nullable=False,
        default=6.0,
        server_default=text("6.0"),
    )
    query_delay_min_s = Column(
        Float,
        nullable=False,
        default=6.0,
        server_default=text("6.0"),
    )
    query_delay_max_s = Column(
        Float,
        nullable=False,
        default=12.0,
        server_default=text("12.0"),
    )
    schedule_enabled = Column(
        Boolean,
        nullable=False,
        default=False,
        server_default=text("false"),
    )
    cron_expression = Column(String(128), nullable=True)
    timezone = Column(
        String(64),
        nullable=False,
        default="Asia/Hong_Kong",
        server_default=text("'Asia/Hong_Kong'"),
    )
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
    )


class SocialCaptureRun(Base):
    """Authoritative run telemetry, fail-closed audit, and daily budget record for social capture."""

    __tablename__ = "social_capture_runs"
    __table_args__ = (
        CheckConstraint(
            "trigger_source IN ('manual', 'scheduled')",
            name="ck_social_capture_runs_trigger_source",
        ),
        CheckConstraint(
            "provider IN ('linkedin_cdp', 'serper', 'brave', 'apify')",
            name="ck_social_capture_runs_provider",
        ),
        CheckConstraint(
            "status IN ('queued', 'running', 'completed', 'skipped_browser_unavailable', "
            "'paused_auth_required', 'rate_limited', 'failed')",
            name="ck_social_capture_runs_status",
        ),
        # The singleton watchlist owns one shared browser tab across all workers.
        Index(
            "uq_social_capture_runs_active",
            text("(1)"),
            unique=True,
            postgresql_where=text("status IN ('queued', 'running')"),
            sqlite_where=text("status IN ('queued', 'running')"),
        ),
        Index(
            "ix_social_capture_runs_status_created",
            "status",
            "created_at",
        ),
        Index(
            "ix_social_capture_runs_created_at",
            "created_at",
        ),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    trigger_source = Column(
        String(16),
        nullable=False,
        default="manual",
        server_default=text("'manual'"),
    )
    provider = Column(
        String(32),
        nullable=False,
        default="linkedin_cdp",
        server_default=text("'linkedin_cdp'"),
    )
    status = Column(
        String(32),
        nullable=False,
        default="queued",
        server_default=text("'queued'"),
        index=True,
    )
    config_snapshot = Column(JSON, nullable=False, default=dict)
    prefect_flow_run_id = Column(String(128), nullable=True)
    queries_executed = Column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    cards_scanned = Column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    skipped_promoted = Column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    skipped_duplicate = Column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    skipped_prefilter = Column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    posts_ingested = Column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    leads_created = Column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    auto_promoted_count = Column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    stop_reason = Column(String(64), nullable=True)
    error_message = Column(Text, nullable=True)
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
    )
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
    )


SOCIAL_HIRING_TABLES = (
    SocialHiringPost.__table__,
    SocialHiringLead.__table__,
    SocialPostJobEvidence.__table__,
    SocialCaptureConfig.__table__,
    SocialCaptureRun.__table__,
)

__all__ = [
    "ACTIVE_SOCIAL_CAPTURE_RUN_STATUSES",
    "SOCIAL_CAPTURE_DATE_POSTED_OPTIONS",
    "SOCIAL_CAPTURE_HOME_FEED_PREFILTER_MODES",
    "SOCIAL_CAPTURE_PROVIDERS",
    "SOCIAL_CAPTURE_RUN_STATUSES",
    "SOCIAL_CAPTURE_SORT_BY_OPTIONS",
    "SOCIAL_CAPTURE_TRIGGER_SOURCES",
    "SOCIAL_HIRING_TABLES",
    "SOCIAL_LEAD_STATUSES",
    "SOCIAL_POST_TRIAGE_STATUSES",
    "SocialCaptureConfig",
    "SocialCaptureRun",
    "SocialHiringLead",
    "SocialHiringPost",
    "SocialPostJobEvidence",
]
