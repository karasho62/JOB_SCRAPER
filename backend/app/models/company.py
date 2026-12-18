from __future__ import annotations

from typing import TYPE_CHECKING

from sqlalchemy import Boolean, Column, DateTime, ForeignKey, Index, String, Text, UUID, UniqueConstraint, text
from sqlalchemy.orm import Mapped, deferred, relationship
from app.database import Base

if TYPE_CHECKING:
    from app.models.canonical_employer import CanonicalEmployer
    from app.models.job import Job
from app.utils.time import utc_now_naive
from app.utils.company_descriptions import COMPANY_DESCRIPTION_WHITESPACE
from app.utils.source_identity import derive_source_company_id_from_compat, normalize_source_site
import uuid


def _default_source_site(context) -> str:
    return normalize_source_site(context.get_current_parameters().get("source_site"))


def _default_source_company_id(context) -> str:
    params = context.get_current_parameters()
    source_site = normalize_source_site(params.get("source_site"))
    return derive_source_company_id_from_compat(source_site, params.get("company_id"))


class Company(Base):
    """Company model for storing JobsDB company information."""

    __tablename__ = "companies"
    __table_args__ = (
        UniqueConstraint("source_site", "source_company_id", name="uq_companies_source_company_key"),
        Index(
            "ix_companies_pending_created",
            text("created_at DESC"),
            text("id DESC"),
            postgresql_where=text(
                "is_deleted IS FALSE AND "
                "length(trim(coalesce(ai_description, ''), "
                f"'{COMPANY_DESCRIPTION_WHITESPACE}')) <= 0"
            ),
        ),
        Index(
            "ix_companies_ready_created",
            text("created_at DESC"),
            text("id DESC"),
            postgresql_where=text(
                "is_deleted IS FALSE AND "
                "length(trim(coalesce(ai_description, ''), "
                f"'{COMPANY_DESCRIPTION_WHITESPACE}')) > 0"
            ),
        ),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, index=True)
    company_id = Column(String(255), unique=True, nullable=False, index=True)
    source_site = deferred(
        Column(
            String(32),
            nullable=False,
            default=_default_source_site,
            server_default=text("'jobsdb'"),
            index=True,
        )
    )
    source_company_id = deferred(
        Column(
            String(255),
            nullable=False,
            default=_default_source_company_id,
            index=True,
        )
    )
    name = Column(String(255), nullable=False)
    website = Column(String(2048), nullable=True)
    industry = Column(String(255), nullable=True)
    location = Column(String(255), nullable=True)
    ai_description = Column(Text, nullable=True)
    ai_description_updated_at = Column(DateTime(timezone=True), nullable=True)
    canonical_employer_id = Column(
        UUID(as_uuid=True),
        ForeignKey(
            "canonical_employers.id",
            name="fk_companies_canonical_employer_id",
            ondelete="SET NULL",
        ),
        nullable=True,
        index=True,
    )
    is_deleted = Column(Boolean, default=False, index=True)
    created_at = Column(DateTime, default=utc_now_naive, index=True)
    updated_at = Column(DateTime, default=utc_now_naive, onupdate=utc_now_naive)

    # Relationships
    canonical_employer: Mapped[CanonicalEmployer | None] = relationship("CanonicalEmployer", back_populates="companies")
    jobs: Mapped[list[Job]] = relationship("Job", back_populates="company", cascade="all, delete-orphan")

    def __repr__(self):
        return f"<Company(id={self.id}, name={self.name})>"
