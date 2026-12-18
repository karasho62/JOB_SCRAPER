from __future__ import annotations

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    Index,
    JSON,
    String,
    Text,
    UUID,
    UniqueConstraint,
    inspect as sa_inspect,
    text,
)
from sqlalchemy.orm import Mapped, deferred, relationship
from datetime import datetime, UTC
import json
from typing import TYPE_CHECKING, Any, Optional, cast
from app.utils.company_descriptions import effective_company_description
from app.database import Base
from app.utils.time import utc_now_naive
from app.utils.source_identity import derive_source_job_id, normalize_source_site
from app.utils.job_urls import resolve_original_job_url
import uuid

if TYPE_CHECKING:
    from app.models.company import Company
    from app.models.manual_job import ManualJobEvidence
    from app.models.social_hiring import SocialPostJobEvidence
    from app.models.source_job_attributes import (
        JobEmploymentType,
        JobSourceAttributeProjection,
        JobSourceClassificationPath,
        JobSourceEmploymentLabel,
    )


def _default_source_site(context) -> str:
    return normalize_source_site(context.get_current_parameters().get("source_site"))


def _default_source_job_id(context) -> str:
    params = context.get_current_parameters()
    source_site = normalize_source_site(params.get("source_site"))
    return derive_source_job_id(source_site, params.get("job_id"))


class Job(Base):
    """Job model for storing JobsDB job listings."""

    __tablename__ = "jobs"
    __table_args__ = (
        UniqueConstraint("source_site", "source_job_id", name="uq_jobs_source_job_key"),
        Index(
            "ix_jobs_description_trgm",
            "description",
            postgresql_using="gin",
            postgresql_ops={"description": "gin_trgm_ops"},
        ),
        Index(
            "ix_jobs_posted_date_active",
            "posted_date",
            postgresql_where=text("is_deleted IS FALSE"),
        ),
        Index(
            "ix_jobs_ai_enriched_at_active",
            "ai_enriched_at",
            postgresql_where=text("is_deleted IS FALSE"),
        ),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, index=True)
    job_id = Column(String(255), unique=True, nullable=False, index=True)
    # Added for source-aware routing. Deferred so lightweight sqlite test
    # fixtures that define a minimal `jobs` table can still query `Job` without
    # selecting this column, while production schemas include it.
    source_site = deferred(
        Column(
            String(32),
            nullable=False,
            default=_default_source_site,
            server_default=text("'jobsdb'"),
            index=True,
        )
    )
    source_job_id = deferred(
        Column(
            String(255),
            nullable=False,
            default=_default_source_job_id,
            index=True,
        )
    )
    company_id = Column(
        UUID(as_uuid=True), ForeignKey("companies.id"), nullable=False, index=True
    )
    title = Column(String(255), nullable=False, index=True)
    description = Column(Text, nullable=True)
    source_classification_id = Column(String(50), nullable=True, index=True)
    source_classification_name = Column(String(255), nullable=True, index=True)
    source_subclassification_id = Column(String(50), nullable=True, index=True)
    source_subclassification_name = Column(String(255), nullable=True, index=True)
    ai_summary = Column(Text, nullable=True)
    ai_enriched_at = Column(DateTime, nullable=True)
    source_enrichment_input_hash = deferred(Column(String(64), nullable=True))
    experience_min_years = Column(Integer, nullable=True, index=True)
    experience_max_years = Column(Integer, nullable=True, index=True)
    experience_level = Column(String(50), nullable=True, index=True)
    experience_summary = Column(Text, nullable=True)
    _experience_evidence = Column(
        "experience_evidence",
        JSON,
        nullable=True,
    )
    salary_range = Column(String(255), nullable=True)
    salary_min = Column(Integer, nullable=True, index=True)
    salary_max = Column(Integer, nullable=True, index=True)
    salary_currency = Column(String(10), default=None, nullable=True)
    effective_salary_currency = Column(String(10), nullable=True, index=True)
    currency_inferred = Column(
        Boolean,
        nullable=False,
        default=False,
        server_default=text("false"),
    )
    normalized_monthly_salary_min = Column(Integer, nullable=True, index=True)
    normalized_monthly_salary_max = Column(Integer, nullable=True, index=True)
    salary_period = Column(String(24), nullable=True)
    country_code = Column(
        String(8),
        nullable=False,
        default="HK",
        server_default=text("'HK'"),
        index=True,
    )
    location = Column(Text, nullable=True)
    employment_type = Column(String(100), nullable=True)
    raw_data = Column(JSON, nullable=True)
    posted_date = Column(DateTime, nullable=True)
    is_deleted = Column(Boolean, default=False, index=True)
    created_at = Column(DateTime, default=utc_now_naive, index=True)
    updated_at = Column(DateTime, default=utc_now_naive, onupdate=utc_now_naive)

    # Relationships
    company: Mapped[Company | None] = relationship("Company", back_populates="jobs")
    source_attribute_projection: Mapped[JobSourceAttributeProjection | None] = relationship(
        "JobSourceAttributeProjection",
        back_populates="job",
        cascade="all, delete-orphan",
        uselist=False,
        passive_deletes=True,
    )
    source_classification_paths: Mapped[list[JobSourceClassificationPath]] = relationship(
        "JobSourceClassificationPath",
        back_populates="job",
        cascade="all, delete-orphan",
        order_by="JobSourceClassificationPath.source_order",
        passive_deletes=True,
    )
    source_employment_labels: Mapped[list[JobSourceEmploymentLabel]] = relationship(
        "JobSourceEmploymentLabel",
        back_populates="job",
        cascade="all, delete-orphan",
        order_by="JobSourceEmploymentLabel.source_order",
        passive_deletes=True,
    )
    employment_type_assignments: Mapped[list[JobEmploymentType]] = relationship(
        "JobEmploymentType",
        back_populates="job",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    manual_evidence: Mapped[ManualJobEvidence | None] = relationship(
        "ManualJobEvidence",
        back_populates="job",
        cascade="all, delete-orphan",
        uselist=False,
        passive_deletes=True,
    )
    social_post_evidence: Mapped[SocialPostJobEvidence | None] = relationship(
        "SocialPostJobEvidence",
        back_populates="job",
        cascade="all, delete-orphan",
        uselist=False,
        passive_deletes=True,
    )

    @property
    def employment_types(self):
        state = sa_inspect(self, raiseerr=False)
        if (
            state is not None
            and state.detached
            and "employment_type_assignments" in state.unloaded
        ):
            return []
        resolved = []
        for assignment in self.employment_type_assignments:
            assignment_state = sa_inspect(assignment, raiseerr=False)
            if (
                assignment_state is not None
                and assignment_state.detached
                and "employment_type" in assignment_state.unloaded
            ):
                continue
            employment_type = assignment.employment_type
            if employment_type is not None:
                resolved.append(employment_type)
        resolved.sort(key=lambda item: (item.sort_order, item.code))
        return resolved

    @property
    def company_name(self) -> Optional[str]:
        """Convenience field for job detail responses."""
        if not self.company:
            return None
        return cast(Optional[str], getattr(self.company, "name", None))

    @property
    def company_ai_description(self) -> Optional[str]:
        return effective_company_description(self.company)

    def _raw_data_mapping(self) -> Optional[dict[str, Any]]:
        value: Any = self.raw_data
        if isinstance(value, dict):
            return value
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
            except json.JSONDecodeError:
                return None
            if isinstance(parsed, dict):
                return parsed
        return None

    def _coerce_raw_bool(self, value: Any) -> Optional[bool]:
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return bool(value)
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized in {"true", "1", "yes"}:
                return True
            if normalized in {"false", "0", "no"}:
                return False
        return None

    @property
    def experience_evidence(self) -> Optional[list[str]]:
        value: Any = self._experience_evidence
        if value is None:
            return None
        if isinstance(value, list):
            return value
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
            except json.JSONDecodeError:
                return [value]
            if isinstance(parsed, list):
                return parsed
            if isinstance(parsed, str):
                return [parsed]
            return None
        return None

    @experience_evidence.setter
    def experience_evidence(self, value: Any) -> None:
        self._experience_evidence = value

    @property
    def expiry_date(self) -> Optional[str]:
        raw_data = self._raw_data_mapping()
        if raw_data is None:
            return None
        value = raw_data.get("expiry_date")
        if isinstance(value, str) and value:
            return value
        expires_at = raw_data.get("expiresAt")
        if isinstance(expires_at, dict):
            maybe_value = expires_at.get("dateTimeUtc")
            if isinstance(maybe_value, str):
                return maybe_value
        return None

    @property
    def is_expired(self) -> Optional[bool]:
        raw_data = self._raw_data_mapping()
        if raw_data is None:
            return None
        if "is_expired" in raw_data:
            parsed = self._coerce_raw_bool(raw_data.get("is_expired"))
            if parsed is not None:
                return parsed
        if "isExpired" in raw_data:
            parsed = self._coerce_raw_bool(raw_data.get("isExpired"))
            if parsed is not None:
                return parsed
        expiry_date = self.expiry_date
        if not expiry_date:
            return None
        normalized = expiry_date.replace("Z", "+00:00")
        try:
            expires_at = datetime.fromisoformat(normalized)
        except ValueError:
            return None
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=UTC)
        return expires_at <= datetime.now(UTC)

    @property
    def original_job_url(self) -> Optional[str]:
        return resolve_original_job_url(
            job_id=self.job_id, source_site=self.source_site, raw_data=self.raw_data,
        )

    def __repr__(self):
        return f"<Job(id={self.id}, title={self.title})>"
