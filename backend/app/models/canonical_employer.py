"""ORM models for Canonical Employers and 2-level Company Industry Taxonomy (ADR-0008, ADR-0012)."""

from __future__ import annotations

import uuid

from sqlalchemy import (
    UUID,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    text,
)
from typing import TYPE_CHECKING, Optional

from sqlalchemy.orm import Mapped, relationship

if TYPE_CHECKING:
    from app.models.company import Company

from app.database import Base
from app.utils.time import utc_now


class CompanyIndustry(Base):
    """Curated two-level bilingual Company Industry Taxonomy node."""

    __tablename__ = "company_industries"
    __table_args__ = (
        CheckConstraint(
            "level IN (1, 2)",
            name="ck_company_industries_level",
        ),
        CheckConstraint(
            "(level = 1 AND parent_code IS NULL) OR (level = 2 AND parent_code IS NOT NULL)",
            name="ck_company_industries_parent_level",
        ),
    )

    code = Column(String(64), primary_key=True)
    parent_code = Column(
        String(64),
        ForeignKey("company_industries.code", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )
    level = Column(Integer, nullable=False, index=True)
    name_en = Column(String(160), nullable=False)
    name_zh_hk = Column(String(160), nullable=False)
    sort_order = Column(Integer, nullable=False, index=True)

    parent: Mapped[Optional["CompanyIndustry"]] = relationship(
        "CompanyIndustry",
        remote_side=[code],
        backref="children",
    )

    def __repr__(self) -> str:
        return f"<CompanyIndustry(code={self.code!r}, level={self.level})>"


class CanonicalEmployer(Base):
    """Global cross-source employer entity grouping immutable Source-scoped Company rows."""

    __tablename__ = "canonical_employers"
    __table_args__ = (
        CheckConstraint(
            "employer_kind IN ('direct', 'agency')",
            name="ck_canonical_employers_employer_kind",
        ),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, index=True)
    canonical_name = Column(String(255), nullable=False)
    normalized_key = Column(String(255), unique=True, nullable=False, index=True)
    employer_kind = Column(
        String(16),
        nullable=False,
        default="direct",
        server_default=text("'direct'"),
        index=True,
    )
    primary_industry_code = Column(
        String(64),
        ForeignKey("company_industries.code", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    industry_override_by_operator = Column(
        Boolean,
        nullable=False,
        default=False,
        server_default=text("false"),
    )
    employer_kind_override_by_operator = Column(
        Boolean,
        nullable=False,
        default=False,
        server_default=text("false"),
    )
    ai_description = Column(Text, nullable=True)
    ai_description_updated_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=utc_now)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
    )

    primary_industry: Mapped[Optional["CompanyIndustry"]] = relationship(
        "CompanyIndustry",
        foreign_keys=[primary_industry_code],
    )
    companies: Mapped[list["Company"]] = relationship("Company", back_populates="canonical_employer")

    def __repr__(self) -> str:
        return (
            f"<CanonicalEmployer(id={self.id}, canonical_name={self.canonical_name!r}, "
            f"employer_kind={self.employer_kind!r})>"
        )


__all__ = ["CanonicalEmployer", "CompanyIndustry"]
