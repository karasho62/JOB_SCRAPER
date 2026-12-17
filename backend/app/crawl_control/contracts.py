from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal, TypeAlias
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.services.source_sites import ACTIVE_CRAWL_SOURCE_SITES
from app.source_classifications.domain import (
    SourceQueryTarget,
    is_source_qualified_classification_id,
    payload_fingerprint,
)


SHA256_PATTERN = r"^[0-9a-f]{64}$"
LISTING_TECHNICAL_RUN_PAGE_CAP = 1_000_000_000
SourceSite: TypeAlias = Literal[
    "jobsdb",
    "ctgoodjobs",
    "offertoday",
    "jobstreet_sg",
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
]
JsonScalar: TypeAlias = str | int | float | bool | None
ScopeImpactReasonCode: TypeAlias = Literal[
    "SCOPE_BASELINE_INVALID",
    "SCOPE_REFERENCE_MISSING",
    "SCOPE_CAPABILITY_CHANGED",
    "SCOPE_QUERY_SEMANTICS_CHANGED",
    "SCOPE_ALIAS_DEDUPLICATION_CHANGED",
    "SCOPE_WORKLOAD_CAP_EXCEEDED",
    "SCOPE_RESOLUTION_FAILED",
]

class FrozenContract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class AuthoredCrawlScopeV1(FrozenContract):
    source_site: SourceSite
    mode: Literal["all", "selected"]
    classification_ids: tuple[str, ...] = Field(default_factory=tuple)

    @field_validator("classification_ids")
    @classmethod
    def stable_deduplicate_ids(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(dict.fromkeys(value))

    @model_validator(mode="after")
    def validate_scope_shape(self) -> AuthoredCrawlScopeV1:
        if self.mode == "all" and self.classification_ids:
            raise ValueError("All scope cannot contain selected classifications")
        if self.mode == "selected" and not self.classification_ids:
            raise ValueError("Selected scope requires at least one classification")
        for classification_id in self.classification_ids:
            if not is_source_qualified_classification_id(
                classification_id, self.source_site
            ):
                raise ValueError(
                    "Every Source Classification identity must belong to source_site"
                )
        return self


class SelectedClassificationSnapshotV1(FrozenContract):
    node_key: str = Field(min_length=1, max_length=255)
    classification_id: str = Field(min_length=3, max_length=255)
    native_label: str = Field(min_length=1, max_length=500)
    native_path: tuple[str, ...] = Field(min_length=1)
    query_semantics_hash: str = Field(pattern=SHA256_PATTERN)

    @classmethod
    def from_registry_row(cls, row) -> SelectedClassificationSnapshotV1:
        query_semantics_hash = payload_fingerprint(
            {
                "classification_id": row.classification_id,
                "native_id": row.native_id,
                "query_metadata": dict(row.query_metadata or {}),
            }
        )
        return cls(
            node_key=row.classification_id,
            classification_id=row.classification_id,
            native_label=row.label,
            native_path=(row.label,),
            query_semantics_hash=query_semantics_hash,
        )


class JobsDBQueryTargetParametersV1(FrozenContract):
    native_id: int = Field(ge=1, strict=True)


class CTgoodjobsQueryTargetParametersV1(FrozenContract):
    native_id: str = Field(
        min_length=1,
        max_length=100,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]*$",
        strict=True,
    )
    url_path: str = Field(
        max_length=2048,
        pattern=r"^/jobs/jobs-in-[a-z0-9]+(?:-[a-z0-9]+)*$",
        strict=True,
    )
    crawl_mode: Literal["headless", "headed"] = "headed"


class OfferTodayQueryTargetParametersV1(FrozenContract):
    category_code: int = Field(ge=1, strict=True)
    endpoint: Literal["browse"] = "browse"
    keyword: Literal[""] = ""
    rcd_type: Literal[7] = 7


class OfferTodayKeywordQueryTargetParametersV1(FrozenContract):
    category_code: int = Field(ge=1, strict=True)
    search_family: Literal["classification_keyword_sweep"]
    endpoint: Literal["search"]
    keyword: str = Field(
        min_length=1,
        max_length=1,
        pattern=r"^[A-Z0-9]$",
        strict=True,
    )
    rcd_type: None = None


class OfferTodayAdaptiveQueryTargetParametersV1(FrozenContract):
    category_code: int = Field(ge=1, strict=True)
    search_family: Literal[
        "native_classification",
        "classification_keyword_pack",
    ]
    endpoint: Literal["search"]
    keyword: str = Field(max_length=255, strict=True)
    rcd_type: None = None
    target_kind: Literal["native_top_level", "native_child", "keyword"]
    top_level_classification_id: str = Field(min_length=3, max_length=255)
    normalized_keyword: str | None = Field(default=None, max_length=255)
    taxonomy_snapshot_fingerprint: str = Field(pattern=SHA256_PATTERN)
    keyword_catalog_fingerprint: str = Field(pattern=SHA256_PATTERN)
    keyword_catalog_updated_at: str | None = Field(default=None, max_length=64)

    @model_validator(mode="after")
    def validate_adaptive_target(self) -> OfferTodayAdaptiveQueryTargetParametersV1:
        if self.search_family == "native_classification":
            if (
                self.target_kind not in {"native_top_level", "native_child"}
                or self.keyword != ""
                or self.normalized_keyword is not None
            ):
                raise ValueError("Native OfferToday Query Target shape is invalid")
        elif (
            self.target_kind != "keyword"
            or not self.keyword.strip()
            or not self.normalized_keyword
        ):
            raise ValueError("Keyword-pack OfferToday Query Target shape is invalid")
        if not is_source_qualified_classification_id(
            self.top_level_classification_id,
            "offertoday",
        ):
            raise ValueError("OfferToday top-level classification identity is invalid")
        return self


class LinkedInQueryTargetParametersV1(FrozenContract):
    function_code: str = Field(
        min_length=1,
        max_length=16,
        pattern=r"^[a-z0-9]+$",
        strict=True,
    )
    geo_id: str = Field(
        default="103291313",
        min_length=1,
        max_length=32,
        pattern=r"^[0-9]+$",
        strict=True,
    )
    country_code: Literal["HK", "SG"] = "HK"
    time_range: str | None = Field(
        default=None,
        max_length=32,
        pattern=r"^(?:24h|7d|30d|r[0-9]+)$",
    )
    keyword: str = Field(default="", max_length=255, strict=True)
    normalized_keyword: str | None = Field(default=None, max_length=255)
    keyword_catalog_fingerprint: str | None = Field(
        default=None,
        pattern=SHA256_PATTERN,
    )


class GenericSourceQueryTargetParametersV1(FrozenContract):
    native_id: str = Field(min_length=1, max_length=128, strict=True)
    query_kind: str = Field(default="category", min_length=1, max_length=64, strict=True)
    url_path: str | None = Field(default=None, max_length=2048)
    search_term: str | None = Field(default=None, max_length=255)
    country_code: str = Field(default="HK", min_length=2, max_length=8)


QueryTargetParametersV1: TypeAlias = (
    JobsDBQueryTargetParametersV1
    | CTgoodjobsQueryTargetParametersV1
    | OfferTodayQueryTargetParametersV1
    | OfferTodayKeywordQueryTargetParametersV1
    | OfferTodayAdaptiveQueryTargetParametersV1
    | LinkedInQueryTargetParametersV1
    | GenericSourceQueryTargetParametersV1
)


class QueryTargetSnapshotV1(FrozenContract):
    adapter: str = Field(min_length=1, max_length=255)
    classification_id: str = Field(min_length=3, max_length=255)
    parameters: QueryTargetParametersV1
    query_target_fingerprint: str = Field(pattern=SHA256_PATTERN)

    @model_validator(mode="after")
    def validate_fingerprint(self) -> QueryTargetSnapshotV1:
        from app.sources.registry import GENERIC_SOURCE_KEYS

        expected_parameter_type: Any = {
            "jobsdb.classification": JobsDBQueryTargetParametersV1,
            "jobstreet_sg.classification": JobsDBQueryTargetParametersV1,
            "seek.classification": JobsDBQueryTargetParametersV1,
            "ctgoodjobs.category": CTgoodjobsQueryTargetParametersV1,
            "offertoday.category": (
                OfferTodayQueryTargetParametersV1,
                OfferTodayKeywordQueryTargetParametersV1,
                OfferTodayAdaptiveQueryTargetParametersV1,
            ),
            "linkedin.job_function": LinkedInQueryTargetParametersV1,
            **{
                f"{source_key}.catalog": GenericSourceQueryTargetParametersV1
                for source_key in GENERIC_SOURCE_KEYS
            },
        }.get(self.adapter)
        if expected_parameter_type is None or not isinstance(
            self.parameters, expected_parameter_type
        ):
            raise ValueError(
                "Query Target parameters do not match a public adapter contract"
            )
        parameters = self.parameters.model_dump(mode="json")
        expected = payload_fingerprint(
            {
                "adapter": self.adapter,
                "classification_id": self.classification_id,
                **parameters,
            }
        )
        if self.query_target_fingerprint != expected:
            raise ValueError("Query Target fingerprint does not match its payload")
        if isinstance(self.parameters, OfferTodayAdaptiveQueryTargetParametersV1):
            owner = self.parameters.top_level_classification_id
            if self.parameters.target_kind in {"native_top_level", "keyword"}:
                if self.classification_id != owner:
                    raise ValueError("OfferToday top-level Query Target owner differs")
            elif self.classification_id == owner:
                raise ValueError("OfferToday child Query Target must use its child identity")
        return self

    @classmethod
    def from_source_target(cls, target: SourceQueryTarget) -> QueryTargetSnapshotV1:
        return cls(
            adapter=target.adapter,
            classification_id=target.classification_id,
            parameters=dict(target.payload),
            query_target_fingerprint=target.fingerprint,
        )

    @property
    def parameter_payload(self) -> dict[str, JsonScalar]:
        return self.parameters.model_dump(mode="json")


class CrawlScopeWarningV1(FrozenContract):
    code: str = Field(min_length=1, max_length=100)
    message: str = Field(min_length=1, max_length=500)
    context: dict[str, JsonScalar] = Field(default_factory=dict)


class ResolvedRunScopeV1(FrozenContract):
    source_site: SourceSite
    authored_scope: AuthoredCrawlScopeV1
    selected_classifications: tuple[SelectedClassificationSnapshotV1, ...]
    classification_expansion_hash: str = Field(pattern=SHA256_PATTERN)
    query_targets: tuple[QueryTargetSnapshotV1, ...]
    query_target_count: int = Field(ge=1)
    warnings: tuple[CrawlScopeWarningV1, ...] = Field(default_factory=tuple)

    @model_validator(mode="after")
    def validate_snapshot_consistency(self) -> ResolvedRunScopeV1:
        if self.authored_scope.source_site != self.source_site:
            raise ValueError("Resolved and Authored Crawl Scope sources differ")
        if self.query_target_count != len(self.query_targets):
            raise ValueError("query_target_count does not match Query Targets")
        selected_ids = {
            item.classification_id for item in self.selected_classifications
        }
        target_ids = {item.classification_id for item in self.query_targets}
        if selected_ids != target_ids:
            raise ValueError(
                "Selected Source Classifications and Query Targets differ"
            )
        if any(
            not is_source_qualified_classification_id(item, self.source_site)
            for item in selected_ids
        ):
            raise ValueError("Resolved Source Classification belongs to another source")
        expected_expansion_hash = payload_fingerprint(
            [
                {
                    "node_key": item.node_key,
                    "classification_id": item.classification_id,
                    "query_semantics_hash": item.query_semantics_hash,
                }
                for item in self.selected_classifications
            ]
        )
        if self.classification_expansion_hash != expected_expansion_hash:
            raise ValueError(
                "Classification expansion hash does not match selected snapshots"
            )
        return self

    @property
    def fingerprint(self) -> str:
        return contract_fingerprint(self)


class ListingSettingsV1(FrozenContract):
    crawl_mode: Literal["headless", "headed"]
    page_depth: int = Field(ge=1)
    run_page_cap: int = Field(ge=1, le=LISTING_TECHNICAL_RUN_PAGE_CAP)


class ListingWorkloadPreviewV1(FrozenContract):
    query_target_count: int = Field(ge=1)
    page_depth: int = Field(ge=1)
    estimated_max_pages: int = Field(ge=1)
    run_page_cap: int = Field(ge=1)
    system_run_page_cap: int = Field(ge=1)
    within_operator_cap: bool
    within_system_cap: bool

    @model_validator(mode="after")
    def validate_workload_math(self) -> ListingWorkloadPreviewV1:
        if self.estimated_max_pages != self.query_target_count * self.page_depth:
            raise ValueError("Listing workload estimate is inconsistent")
        if self.within_operator_cap != (
            self.estimated_max_pages <= self.run_page_cap
        ):
            raise ValueError("Operator-cap result is inconsistent")
        if self.within_system_cap != (
            self.estimated_max_pages <= self.system_run_page_cap
        ):
            raise ValueError("System-cap result is inconsistent")
        return self

    @property
    def dispatchable(self) -> bool:
        return self.within_operator_cap and self.within_system_cap


class SourceBacklogScopeV1(FrozenContract):
    kind: Literal["source_backlog"] = "source_backlog"


class CrawlScopeBacklogScopeV1(FrozenContract):
    kind: Literal["crawl_scope"] = "crawl_scope"
    scope: AuthoredCrawlScopeV1


class ListingBatchBacklogScopeV1(FrozenContract):
    kind: Literal["listing_batch"] = "listing_batch"
    source_listing_crawl_job_id: UUID


DetailBacklogScopeV1: TypeAlias = Annotated[
    SourceBacklogScopeV1
    | CrawlScopeBacklogScopeV1
    | ListingBatchBacklogScopeV1,
    Field(discriminator="kind"),
]


class EntireSnapshotDetailLimitV1(FrozenContract):
    kind: Literal["entire_snapshot"] = "entire_snapshot"


class StopAfterDetailLimitV1(FrozenContract):
    kind: Literal["stop_after"] = "stop_after"
    detail_run_cap: int = Field(ge=1, le=1_000_000_000)


DetailRunLimitV1: TypeAlias = Annotated[
    EntireSnapshotDetailLimitV1 | StopAfterDetailLimitV1,
    Field(discriminator="kind"),
]


class DetailBacklogSnapshotV1(FrozenContract):
    """Finite eligible detail membership reviewed into one Dispatch Plan."""

    cutoff_at: datetime
    eligible_target_count: int = Field(ge=0)
    selected_target_count: int = Field(ge=0)
    selected_row_count: int = Field(ge=0)
    absolute_safety_cap: int = Field(ge=1)
    membership_fingerprint: str = Field(pattern=SHA256_PATTERN)

    @field_validator("cutoff_at")
    @classmethod
    def require_aware_cutoff(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Detail backlog snapshot cutoff must be timezone-aware")
        return value

    @model_validator(mode="after")
    def validate_snapshot_counts(self) -> DetailBacklogSnapshotV1:
        if self.selected_target_count > self.eligible_target_count:
            raise ValueError(
                "Detail snapshot cannot select more targets than were eligible"
            )
        if self.selected_target_count > self.absolute_safety_cap:
            raise ValueError("Detail snapshot exceeds the absolute safety cap")
        if self.selected_row_count < self.selected_target_count:
            raise ValueError(
                "Detail snapshot row membership cannot be smaller than its targets"
            )
        return self


class DetailSettingsV1(FrozenContract):
    crawl_mode: Literal["headless", "headed"]
    backlog_scope: DetailBacklogScopeV1
    limit: DetailRunLimitV1
    backlog_snapshot: DetailBacklogSnapshotV1 | None = None

    @model_validator(mode="after")
    def validate_snapshot_limit(self) -> DetailSettingsV1:
        snapshot = self.backlog_snapshot
        if snapshot is None:
            return self
        if self.limit.kind == "entire_snapshot":
            if snapshot.selected_target_count != snapshot.eligible_target_count:
                raise ValueError(
                    "Entire-snapshot detail runs must freeze every eligible target"
                )
        elif snapshot.selected_target_count > self.limit.detail_run_cap:
            raise ValueError(
                "Detail snapshot exceeds the reviewed complete-run cap"
            )
        return self


class CrawlScopePreviewV1(FrozenContract):
    resolved_scope: ResolvedRunScopeV1
    listing_workload: ListingWorkloadPreviewV1 | None = None


class CrawlScopeErrorPayloadV1(FrozenContract):
    code: str = Field(min_length=1, max_length=100)
    message: str = Field(min_length=1, max_length=500)
    context: dict[str, JsonScalar] = Field(default_factory=dict)


class CrawlScopeImpactV1(FrozenContract):
    status: Literal["compatible", "scope_review_required"]
    authored_scope: AuthoredCrawlScopeV1
    before: ResolvedRunScopeV1 | None
    after: ResolvedRunScopeV1 | None
    before_listing_workload: ListingWorkloadPreviewV1 | None = None
    after_listing_workload: ListingWorkloadPreviewV1 | None = None
    reason_codes: tuple[ScopeImpactReasonCode, ...] = Field(default_factory=tuple)
    blocking_errors: tuple[CrawlScopeErrorPayloadV1, ...] = Field(
        default_factory=tuple
    )

    @model_validator(mode="after")
    def validate_impact_shape(self) -> CrawlScopeImpactV1:
        if self.status == "compatible":
            if self.reason_codes or self.blocking_errors or self.after is None:
                raise ValueError(
                    "Compatible impact cannot contain blocking reasons or errors"
                )
        elif not self.reason_codes:
            raise ValueError("Scope review impact requires at least one reason")
        return self


def contract_fingerprint(contract: BaseModel) -> str:
    return payload_fingerprint(contract.model_dump(mode="json"))


MultiSourceLaunchPhase: TypeAlias = Literal[
    "listing", "detail", "listing_and_detail"
]
MultiSourceLaunchPreviewRowStatus: TypeAlias = Literal[
    "ready", "skipped_conflict", "skipped_empty", "skipped_error"
]
MultiSourceLaunchDispatchRowStatus: TypeAlias = Literal[
    "dispatched", "unconfirmed", "skipped_conflict", "failed"
]


def _normalize_active_source_site(value: object) -> str:
    normalized = str(value or "").strip().lower()
    if normalized not in ACTIVE_CRAWL_SOURCE_SITES:
        raise ValueError(f"Unsupported active crawl source_site: {value!r}")
    return normalized


class MultiSourceLaunchSourceSpecV1(FrozenContract):
    source_site: SourceSite
    crawl_mode: Literal["headless", "headed"] | None = None
    detail_run_cap: int | None = Field(default=None, ge=1, le=100_000)
    max_pages: int | None = Field(default=None, ge=1, le=100)
    classification_ids: tuple[str, ...] = Field(default_factory=tuple, max_length=200)

    @field_validator("detail_run_cap", "max_pages", mode="before")
    @classmethod
    def reject_boolean_integers(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("Integer limit must not be a boolean")
        return value

    @field_validator("source_site", mode="before")
    @classmethod
    def validate_active_source_site(cls, value: object) -> str:
        return _normalize_active_source_site(value)

    @field_validator("crawl_mode", mode="before")
    @classmethod
    def validate_optional_crawl_mode(cls, value: object) -> str | None:
        if value is None:
            return None
        text = str(value).strip().lower()
        if not text:
            return None
        if text not in {"headless", "headed"}:
            raise ValueError(f"Unsupported crawl_mode: {value!r}")
        return text

    @field_validator("classification_ids")
    @classmethod
    def stable_deduplicate_classification_ids(
        cls, value: tuple[str, ...]
    ) -> tuple[str, ...]:
        return tuple(dict.fromkeys(value))

    @model_validator(mode="after")
    def validate_source_classification_ownership(
        self,
    ) -> MultiSourceLaunchSourceSpecV1:
        for classification_id in self.classification_ids:
            if not is_source_qualified_classification_id(
                classification_id, self.source_site
            ):
                raise ValueError(
                    "Every Source Classification identity must belong to source_site"
                )
        return self


class MultiSourceLaunchPreviewRequestV1(FrozenContract):
    phase: MultiSourceLaunchPhase
    sources: list[MultiSourceLaunchSourceSpecV1] = Field(min_length=1, max_length=100)

    @field_validator("sources")
    @classmethod
    def deduplicate_sources(
        cls, value: list[MultiSourceLaunchSourceSpecV1]
    ) -> list[MultiSourceLaunchSourceSpecV1]:
        seen: set[str] = set()
        unique: list[MultiSourceLaunchSourceSpecV1] = []
        for item in value:
            if item.source_site not in seen:
                seen.add(item.source_site)
                unique.append(item)
        return unique


class MultiSourceLaunchPreviewRowV1(FrozenContract):
    source_site: SourceSite
    status: MultiSourceLaunchPreviewRowStatus
    reason: str | None = None
    crawl_phase: Literal["listing", "detail"]
    crawl_mode: Literal["headless", "headed"]
    backlog_eligible_count: int = Field(default=0, ge=0)
    selected_target_count: int = Field(default=0, ge=0)
    detail_run_cap: int | None = Field(default=None, ge=1, le=100_000)
    max_pages: int | None = Field(default=None, ge=1, le=100)
    listing_concurrency: int = Field(default=1, ge=1)
    detail_concurrency: int = Field(default=1, ge=1)
    lightweight_page_mode: bool = False
    is_browser_backed: bool = True
    browser_slots_requested: int = Field(default=0, ge=0)
    plan_id: UUID | None = None
    plan_fingerprint: str | None = Field(default=None, pattern=SHA256_PATTERN)
    confirmation_token: str | None = None
    expires_at: datetime | None = None


class MultiSourceLaunchPreviewResponseV1(FrozenContract):
    phase: MultiSourceLaunchPhase
    global_browser_worker_budget: int = Field(ge=1)
    active_browser_workers: int = Field(ge=0)
    queued_browser_workers: int = Field(ge=0)
    total_browser_slots_requested: int = Field(ge=0)
    ready_count: int = Field(ge=0)
    skipped_count: int = Field(ge=0)
    rows: list[MultiSourceLaunchPreviewRowV1]


class MultiSourceLaunchDispatchItemV1(FrozenContract):
    source_site: SourceSite
    plan_id: UUID
    confirmation_token: str = Field(min_length=1, max_length=256)
    expected_plan_fingerprint: str = Field(min_length=1, max_length=128)

    @field_validator("source_site", mode="before")
    @classmethod
    def validate_active_source_site(cls, value: object) -> str:
        return _normalize_active_source_site(value)


class MultiSourceLaunchDispatchRequestV1(FrozenContract):
    items: list[MultiSourceLaunchDispatchItemV1] = Field(min_length=1, max_length=200)


class MultiSourceLaunchDispatchResultRowV1(FrozenContract):
    source_site: SourceSite
    plan_id: UUID
    status: MultiSourceLaunchDispatchRowStatus
    crawl_job_id: UUID | None = None
    reason: str | None = None


class MultiSourceLaunchDispatchResponseV1(FrozenContract):
    dispatched_count: int = Field(ge=0)
    unconfirmed_count: int = Field(default=0, ge=0)
    skipped_count: int = Field(ge=0)
    failed_count: int = Field(ge=0)
    results: list[MultiSourceLaunchDispatchResultRowV1]


class MultiSourceBacklogSummaryRowV1(FrozenContract):
    source_site: SourceSite
    label: str
    group: Literal["boards", "ecosystems", "agencies"] = "boards"
    group_label: str = "Job Boards"
    is_agency: bool = False
    payload_hydrates_detail: bool = False
    pending_detail_count: int = Field(ge=0)
    has_active_detail_conflict: bool
    active_detail_crawl_job_id: UUID | None = None
    active_run_count: int = Field(ge=0)
    default_crawl_mode: Literal["headless", "headed"]
    supported_crawl_modes: list[Literal["headless", "headed"]]
    default_max_pages: int = Field(ge=1)
    listing_concurrency: int = Field(ge=1)
    detail_concurrency: int = Field(ge=1)
    lightweight_page_mode: bool
    is_browser_backed: bool


class MultiSourceBacklogSummaryResponseV1(FrozenContract):
    global_browser_worker_budget: int = Field(ge=1)
    active_browser_workers: int = Field(ge=0)
    queued_browser_workers: int = Field(ge=0)
    sources: list[MultiSourceBacklogSummaryRowV1]
