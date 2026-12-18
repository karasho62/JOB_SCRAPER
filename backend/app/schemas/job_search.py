from datetime import date
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from typing import Literal, Optional, List, cast

from app.api.query_limits import page_offset
from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.search.csv_export import JOB_SEARCH_EXPORT_MAX_ROWS
from app.schemas.job import (
    AlternateJobSourceSchema,
    EmploymentTypeCode,
    EmploymentTypeSchema,
    SourceClassificationPathSchema,
)
from app.sources.registry import ALL_SOURCE_SPECS
from app.utils.salary_currency import SUPPORTED_SALARY_CURRENCIES

SourceSiteFilter = Literal[
    "jobsdb",
    "jobstreet_sg",
    "ctgoodjobs",
    "offertoday",
    "linkedin",
    "indeed_hk",
    "glassdoor_hk",
    "efinancialcareers",
    "cpjobs",
    "jobmarket_hk",
    "recruit_hk",
    "moovup",
    "wantedly",
    "jump_mingpao",
    "wellfound",
    "hkstp",
    "hkstp_careers",
    "jobs_gov_hk",
    "gov_csb",
    "cyberport",
    "michael_page",
    "hays",
    "randstad",
    "robert_half",
    "robert_walters",
    "adecco_hk",
    "ambition_hk",
    "morgan_mckinley",
    "morgan_philips",
    "links_international",
    "manual",
    "social_post",
]
EmployerKindFilter = Literal["direct", "agency"]
JobSearchSortBy = Literal[
    "relevance",
    "posted_date_desc",
    "posted_date_asc",
    "salary_desc",
    "salary_asc",
    "created_at_desc",
    "experience_asc",
    "experience_desc",
]
JOB_ORIGIN_LABELS: dict[str, str] = {
    **{spec.key: spec.resolved_origin_label for spec in ALL_SOURCE_SPECS},
    "manual": "Manual Entry",
    "social_post": "Social Hiring Post",
}
ALWAYS_VISIBLE_FACET_SOURCES = frozenset(
    {"jobsdb", "ctgoodjobs", "offertoday", "manual"}
)
_SUPPORTED_CLASSIFICATION_PREFIXES = frozenset(spec.key for spec in ALL_SOURCE_SPECS)
_EMPLOYMENT_TYPE_CODE_BY_LABEL: dict[str, EmploymentTypeCode] = {
    label.casefold(): cast(EmploymentTypeCode, code)
    for code, label, _sort_order in EMPLOYMENT_TYPE_SEEDS
}


class SearchClauseSchema(BaseModel):
    clause_type: str
    value: str


class LocationHierarchyItem(BaseModel):
    region: str
    districts: List[str]


class EmploymentTypeOption(BaseModel):
    code: str
    label: str
    order: int


class SourceClassificationOption(BaseModel):
    id: str
    label: str
    source: str
    path: str


class FilterOptionsResponse(BaseModel):
    locations: List[str]
    regions: List[str]
    location_hierarchy: List[LocationHierarchyItem]
    employment_types: List[EmploymentTypeOption]
    source_classifications: List[SourceClassificationOption]
    industries: List[str]


class JobSearchFiltersSchema(BaseModel):
    source_site: Optional[SourceSiteFilter] = None
    source_sites: Optional[List[SourceSiteFilter]] = None
    job_origin: Optional[SourceSiteFilter] = Field(
        default=None,
        description="Alias fallback mapped to source_site when source_site is unset",
    )
    company_id: Optional[UUID] = Field(
        default=None,
        description="Filter by Company UUID (expands to sibling companies sharing canonical_employer_id)",
    )
    canonical_employer_id: Optional[UUID] = Field(
        default=None,
        description="Filter by Canonical Employer UUID across all linked source companies",
    )
    country_code: Optional[str] = Field(
        default=None,
        description="Two-letter ISO country code (e.g. HK, SG)",
    )
    employer_kind: Optional[EmployerKindFilter] = Field(
        default=None,
        description="Canonical employer kind ('direct' or 'agency')",
    )
    direct_employers_only: Optional[bool] = Field(
        default=None,
        description="Convenience toggle equivalent to employer_kind='direct'",
    )
    company_industry_code: Optional[str] = Field(
        default=None,
        description="Company Industry code (L1 matches L2 children; agencies excluded)",
    )
    company_industry_codes: Optional[List[str]] = Field(
        default=None,
        description="Company Industry codes (L1 matches L2 children; agencies excluded)",
    )
    location: Optional[str] = None
    region: Optional[str] = None
    district: Optional[str] = None
    employment_type: Optional[str] = None
    source_classification_ids: Optional[List[str]] = None
    employment_type_codes: Optional[List[EmploymentTypeCode]] = None
    posted_date_from: Optional[date] = None
    posted_date_to: Optional[date] = None
    experience_years_from: Optional[int] = Field(default=None, ge=0)
    experience_years_to: Optional[int] = Field(default=None, ge=0)
    skills: Optional[List[str]] = None
    skill_ids: Optional[List[str]] = None
    technology_ids: Optional[List[str]] = None
    skill_category_ids: Optional[List[str]] = None
    effective_salary_currency: Optional[str] = Field(
        default=None,
        description="Effective salary currency (HKD, SGD, USD) for same-currency filtering",
    )
    salary_min: Optional[int] = Field(
        default=None,
        ge=0,
        description="Minimum normalized monthly salary within currency (no FX conversion)",
    )
    salary_max: Optional[int] = Field(
        default=None,
        ge=0,
        description="Maximum normalized monthly salary within currency (no FX conversion)",
    )

    @field_validator(
        "company_id",
        "canonical_employer_id",
        "country_code",
        "employer_kind",
        "company_industry_code",
        "effective_salary_currency",
        "posted_date_from",
        "posted_date_to",
        "experience_years_from",
        "experience_years_to",
        "salary_min",
        "salary_max",
        mode="before",
    )
    @classmethod
    def _coerce_blank_optionals_to_none(cls, value):
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("source_site", mode="before")
    @classmethod
    def _normalize_source_site(cls, value):
        if value is None:
            return None
        if isinstance(value, str):
            normalized = value.strip().lower()
            return normalized or None
        return value

    @field_validator("job_origin", mode="before")
    @classmethod
    def _normalize_job_origin(cls, value):
        if value is None:
            return None
        if isinstance(value, str):
            normalized = value.strip().lower()
            if not normalized:
                return None
            if normalized == "manual_entry":
                return "manual"
            return normalized
        return value

    @field_validator("source_sites", mode="before")
    @classmethod
    def _normalize_source_sites(cls, value):
        if value is None:
            return None
        if not isinstance(value, list):
            raise ValueError("source_sites must be an array")
        normalized: list[str] = []
        for raw_value in value:
            site = str(raw_value or "").strip().lower()
            if site == "manual_entry":
                site = "manual"
            if site and site not in normalized:
                normalized.append(site)
        return normalized or None

    @field_validator("country_code", mode="before")
    @classmethod
    def _normalize_country_code(cls, value):
        if value is None:
            return None
        if isinstance(value, str):
            normalized = value.strip().upper()
            if not normalized:
                return None
            if len(normalized) != 2 or not normalized.isalpha():
                raise ValueError("country_code must be a 2-letter ISO code")
            return normalized
        return value

    @field_validator("effective_salary_currency", mode="before")
    @classmethod
    def _normalize_effective_salary_currency(cls, value):
        if value is None:
            return None
        if isinstance(value, str):
            normalized = value.strip().upper()
            if not normalized:
                return None
            if normalized not in SUPPORTED_SALARY_CURRENCIES:
                raise ValueError(
                    f"Unsupported effective_salary_currency: {normalized}"
                )
            return normalized
        return value

    @field_validator("employer_kind", mode="before")
    @classmethod
    def _normalize_employer_kind(cls, value):
        if value is None:
            return None
        if isinstance(value, str):
            normalized = value.strip().lower()
            return normalized or None
        return value

    @field_validator("company_industry_code", mode="before")
    @classmethod
    def _normalize_company_industry_code(cls, value):
        if value is None:
            return None
        if isinstance(value, str):
            normalized = value.strip()
            return normalized or None
        return value

    @field_validator("company_industry_codes", mode="before")
    @classmethod
    def _normalize_company_industry_codes(cls, value):
        if value is None:
            return None
        if not isinstance(value, list):
            raise ValueError("company_industry_codes must be an array")
        normalized: list[str] = []
        for raw_value in value:
            code = str(raw_value or "").strip()
            if code and code not in normalized:
                normalized.append(code)
        return normalized or None

    @field_validator("source_classification_ids", mode="before")
    @classmethod
    def _validate_source_classification_ids(cls, value):
        if value is None:
            return None
        if not isinstance(value, list):
            raise ValueError("source_classification_ids must be an array")
        normalized: list[str] = []
        for raw_value in value:
            classification_id = str(raw_value or "").strip()
            prefix, separator, token = classification_id.partition(":")
            if (
                separator != ":"
                or prefix not in _SUPPORTED_CLASSIFICATION_PREFIXES
                or not token
                or not token[0].isalnum()
                or any(
                    not (character.isalnum() or character in {".", "_", "-"})
                    for character in token
                )
            ):
                raise ValueError(
                    f"Invalid Source Classification identity: {classification_id}"
                )
            if classification_id not in normalized:
                normalized.append(classification_id)
        return normalized or None

    @model_validator(mode="after")
    def _translate_job_origin(self):
        if self.source_site is None and self.job_origin is not None:
            self.source_site = self.job_origin
        return self

    @model_validator(mode="after")
    def _translate_direct_employers_only(self):
        if self.direct_employers_only is True and self.employer_kind is None:
            self.employer_kind = "direct"
        return self

    @model_validator(mode="after")
    def _translate_legacy_employment_type(self):
        legacy_label = str(self.employment_type or "").strip()
        if not legacy_label:
            self.employment_type = None
            return self
        legacy_code = _EMPLOYMENT_TYPE_CODE_BY_LABEL.get(legacy_label.casefold())
        if legacy_code is None:
            raise ValueError(
                "employment_type must be one recognized Employment Type label"
            )
        codes = list(self.employment_type_codes or [])
        if legacy_code not in codes:
            codes.append(legacy_code)
        self.employment_type_codes = codes
        return self

    @model_validator(mode="after")
    def _validate_posted_date_window(self):
        if (
            self.posted_date_from is not None
            and self.posted_date_to is not None
            and self.posted_date_from > self.posted_date_to
        ):
            raise ValueError("posted_date_from must be on or before posted_date_to")
        return self

    @model_validator(mode="after")
    def _validate_experience_year_window(self):
        if (
            self.experience_years_from is not None
            and self.experience_years_to is not None
            and self.experience_years_from > self.experience_years_to
        ):
            raise ValueError(
                "experience_years_from must be less than or equal to experience_years_to"
            )
        return self

    @model_validator(mode="after")
    def _validate_salary_window(self):
        if (
            self.salary_min is not None
            and self.salary_max is not None
            and self.salary_min > self.salary_max
        ):
            raise ValueError("salary_min must be less than or equal to salary_max")
        return self


class JobSearchLayerSchema(BaseModel):
    client_id: str
    text_expression: str = ""
    structured_filters: JobSearchFiltersSchema = Field(
        default_factory=JobSearchFiltersSchema
    )


class JobSearchScopeSchema(BaseModel):
    layers: List[JobSearchLayerSchema] = Field(default_factory=list)


class JobSearchRequestSchema(BaseModel):
    scope: JobSearchScopeSchema
    retrieval_mode: Literal["lexical", "semantic", "hybrid"] = "lexical"
    sort_by: JobSearchSortBy = "relevance"
    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=20, ge=1, le=100)
    include_facets: bool = True
    fold_duplicates: bool = True

    @field_validator("sort_by", mode="before")
    @classmethod
    def _normalize_sort_by(cls, value):
        if value is None:
            return "relevance"
        if isinstance(value, str):
            normalized = value.strip().lower()
            return normalized or "relevance"
        return value

    @model_validator(mode="after")
    def _validate_page_offset(self):
        page_offset(self.page, self.page_size)
        return self


class JobSearchFacetsRequestSchema(BaseModel):
    scope: JobSearchScopeSchema
    retrieval_mode: Literal["lexical", "semantic", "hybrid"] = "lexical"


class JobSearchLayerSummarySchema(BaseModel):
    client_id: str
    label: str


class JobSearchFacetOptionSchema(BaseModel):
    id: str
    label: str
    count: int = Field(ge=0)
    order: int = 0
    parent_id: Optional[str] = None
    level: Optional[str] = None
    source: Optional[str] = None
    path: Optional[str] = None
    is_selectable: bool = True


class JobSearchFacetsSchema(BaseModel):
    sources: List[JobSearchFacetOptionSchema] = Field(default_factory=list)
    employment_types: List[JobSearchFacetOptionSchema] = Field(default_factory=list)
    source_classifications: List[JobSearchFacetOptionSchema] = Field(
        default_factory=list
    )
    countries: List[JobSearchFacetOptionSchema] = Field(default_factory=list)
    company_industries: List[JobSearchFacetOptionSchema] = Field(default_factory=list)
    employer_kinds: List[JobSearchFacetOptionSchema] = Field(default_factory=list)


class JobSearchErrorSchema(BaseModel):
    code: str
    message: str
    position: int
    token: str


class JobWithCompanySchema(BaseModel):
    """Governed Job Browser card contract."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    job_id: str
    source_site: Optional[str] = None
    country_code: Optional[str] = None
    title: str
    description: Optional[str] = None
    location: Optional[str] = None
    salary_range: Optional[str] = None
    salary_min: Optional[int] = None
    salary_max: Optional[int] = None
    salary_currency: Optional[str] = None
    salary_period: Optional[str] = None
    effective_salary_currency: Optional[str] = None
    currency_inferred: bool = False
    normalized_monthly_salary_min: Optional[int] = None
    normalized_monthly_salary_max: Optional[int] = None
    employment_type: Optional[str] = None
    company_name: Optional[str] = None
    canonical_employer_id: Optional[UUID] = None
    employer_kind: Optional[EmployerKindFilter] = None
    company_industry_code: Optional[str] = None
    alternate_sources: List[AlternateJobSourceSchema] = Field(default_factory=list)
    posted_date: Optional[str] = None
    job_intelligence_freshness: Literal["not_enriched", "current", "stale"] | None = None
    experience_level: Optional[str] = None
    experience_min_years: Optional[int] = None
    experience_max_years: Optional[int] = None
    experience_evidence: Optional[List[str]] = None
    source_classification_paths: List[SourceClassificationPathSchema] = Field(
        default_factory=list
    )
    employment_types: List[EmploymentTypeSchema] = Field(default_factory=list)


class JobSearchResponse(BaseModel):
    """Paginated Job Browser response contract."""

    jobs: List[JobWithCompanySchema]
    total: int = Field(ge=0)
    page: int = Field(gt=0)
    page_size: int = Field(gt=0)
    total_pages: int = Field(ge=0)
    result_kind: Literal["exhaustive", "ranked"] = "exhaustive"
    result_limit: Optional[int] = Field(default=None, gt=0)
    ranked_candidate_count: Optional[int] = Field(default=None, ge=0)
    export_max_rows: int = Field(default=JOB_SEARCH_EXPORT_MAX_ROWS, gt=0)
    applied_scope: Optional[JobSearchScopeSchema] = None
    layer_summaries: Optional[List[JobSearchLayerSummarySchema]] = None
    facets: Optional[JobSearchFacetsSchema] = None

    @model_validator(mode="after")
    def validate_distinct_job_ids(self):
        if len({job.id for job in self.jobs}) != len(self.jobs):
            raise ValueError("Search results contain duplicate job IDs")
        return self

    @model_validator(mode="after")
    def validate_result_bounds(self):
        if len(self.jobs) > min(self.total, self.page_size):
            raise ValueError("Search result rows exceed total or page size")
        if self.total_pages != (self.total + self.page_size - 1) // self.page_size:
            raise ValueError("Search page count is inconsistent with total and page size")
        if self.jobs and self.page > self.total_pages:
            raise ValueError("Nonempty search page exceeds the last page")
        if self.result_kind == "ranked":
            if self.result_limit is not None and self.total > self.result_limit:
                raise ValueError("Ranked search total exceeds result limit")
            if (
                self.ranked_candidate_count is not None
                and self.total > self.ranked_candidate_count
            ):
                raise ValueError("Ranked search total exceeds candidate count")
        return self
