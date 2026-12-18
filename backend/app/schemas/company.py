from pydantic import BaseModel, ConfigDict, Field, field_validator
from typing import Literal, Optional
from datetime import datetime
from uuid import UUID

from app.company_website import normalize_company_website


class CompanyCreateSchema(BaseModel):
    """Schema for creating a new company.

    When creating via the UI, ``company_id`` can be omitted; the server
    auto-generates one (``manual:<uuid>``).  The ``name`` field is always
    required.
    """

    model_config = ConfigDict(extra="forbid")

    company_id: Optional[str] = None
    name: str = Field(min_length=1, max_length=255)
    website: Optional[str] = Field(default=None, max_length=2048)
    industry: Optional[str] = Field(default=None, max_length=255)
    location: Optional[str] = Field(default=None, max_length=255)

    @field_validator("name")
    @classmethod
    def _normalize_name(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("name must not be blank")
        return normalized

    @field_validator("website", mode="before")
    @classmethod
    def _normalize_website(cls, value):
        return normalize_company_website(value)

    @field_validator("company_id", "industry", "location", mode="before")
    @classmethod
    def _normalize_optional_text(cls, value):
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, str):
            raise ValueError("must be a string or null")
        normalized = value.strip()
        return normalized or None


class CompanySchema(CompanyCreateSchema):
    """Schema for company response."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    ai_description: Optional[str] = None
    ai_description_updated_at: Optional[datetime] = None
    created_at: datetime
    updated_at: datetime


class CompanyIndustryNodeSchema(BaseModel):
    """One node in the curated 2-level bilingual Company Industry Taxonomy."""

    code: str
    parent_code: Optional[str] = None
    level: int
    name_en: str
    name_zh_hk: str
    sort_order: int
    children: list["CompanyIndustryNodeSchema"] = Field(default_factory=list)


class CompanyIndustryTreeResponse(BaseModel):
    """Full curated 2-level bilingual Company Industry Taxonomy tree."""

    industries: list[CompanyIndustryNodeSchema]


class CompanyClassificationUpdateSchema(BaseModel):
    """Immediate operator override payload for Canonical Employer classification."""

    model_config = ConfigDict(extra="forbid")

    employer_kind: Optional[Literal["direct", "agency"]] = None
    primary_industry_code: Optional[str] = Field(default=None, max_length=64)


class LinkedSourceCompanySchema(BaseModel):
    """Individual source Company record linked to a Canonical Employer."""

    id: UUID
    company_id: Optional[str] = None
    name: str
    source_site: Optional[str] = None
    country_code: Optional[str] = None
    location: Optional[str] = None
    website: Optional[str] = None
    job_count: int = 0


class CompanyProductSchema(CompanySchema):
    """Company response enriched with Canonical Employer and 2-level Company Industry metadata."""

    source_site: Optional[str] = None
    canonical_employer_id: Optional[UUID] = None
    canonical_employer_name: Optional[str] = None
    employer_kind: Literal["direct", "agency"] = "direct"
    primary_industry_code: Optional[str] = None
    primary_industry_label: Optional[str] = None
    primary_industry_label_zh_hk: Optional[str] = None
    industry_override_by_operator: bool = False
    employer_kind_override_by_operator: bool = False
    grouped_sources: list[str] = Field(default_factory=list)
    countries: list[str] = Field(default_factory=list)
    job_count: int = 0
    linked_companies: list[LinkedSourceCompanySchema] = Field(default_factory=list)
