from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import Field, model_validator

from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    FrozenContract,
    ResolvedRunScopeV1,
    SHA256_PATTERN,
    SourceSite,
    CrawlScopeErrorPayloadV1,
)
from app.crawl_control.automation_contracts import (
    AutomationLifecycleState,
)
from app.crawl_control.dispatch_plan_contracts import (
    DispatchPlanReadinessV1,
    DispatchPlanState,
)


REMOVED_DISPATCH_PLAN_REASON_HISTORICAL_LISTING_DEDUPLICATION: Literal[
    "historical_listing_deduplication"
] = "historical_listing_deduplication"


class RunAuthorityProjectionV1(FrozenContract):
    authority_kind: Literal["dispatch_plan"] = "dispatch_plan"
    dispatch_plan_id: UUID
    dispatch_plan_fingerprint: str = Field(pattern=SHA256_PATTERN)
    plan_state: DispatchPlanState
    automation_id: UUID | None = None
    authored_scope: AuthoredCrawlScopeV1
    resolved_scope: ResolvedRunScopeV1
    readiness: DispatchPlanReadinessV1


class RemovedDispatchPlanAuthorityProjectionV1(FrozenContract):
    authority_kind: Literal["removed_dispatch_plan"] = "removed_dispatch_plan"
    dispatch_plan_id: UUID
    dispatch_plan_fingerprint: str = Field(pattern=SHA256_PATTERN)
    plan_state: Literal["removed"] = "removed"
    automation_id: None = None
    authored_scope: None = None
    resolved_scope: None = None
    readiness: None = None
    removal_reason: Literal[
        "historical_listing_deduplication"
    ] = REMOVED_DISPATCH_PLAN_REASON_HISTORICAL_LISTING_DEDUPLICATION


class ListingWorkloadProjectionV1(FrozenContract):
    query_target_count: int = Field(ge=1)
    page_depth: int = Field(ge=1)
    estimated_max_pages: int = Field(ge=1)
    run_page_cap: int = Field(ge=1)
    pages_requested: int = Field(ge=0)
    page_attempts: int | None = Field(default=None, ge=0, exclude_if=lambda value: value is None)
    pages_succeeded: int | None = Field(default=None, ge=0, exclude_if=lambda value: value is None)

    @model_validator(mode="after")
    def validate_workload_math(self) -> ListingWorkloadProjectionV1:
        if self.estimated_max_pages != self.query_target_count * self.page_depth:
            raise ValueError("Listing workload estimate is inconsistent")
        return self


class ListingRecoveryProjectionV1(FrozenContract):
    """Normalized continuation facts for a page-depth-capped listing run."""

    listing_partial: bool
    query_target_count: int = Field(ge=0)
    capped_query_target_count: int = Field(ge=0)
    page_depth: int = Field(ge=0)
    pages_requested: int = Field(ge=0)
    capped_classification_ids: tuple[str, ...] = ()
    continuation_supported: bool

    @model_validator(mode="after")
    def validate_recovery_shape(self) -> ListingRecoveryProjectionV1:
        if self.capped_query_target_count > self.query_target_count:
            raise ValueError("Capped Query Target count exceeds the listing scope")
        if any(not str(item).strip() for item in self.capped_classification_ids):
            raise ValueError("Capped classification IDs must be non-empty")
        if self.capped_classification_ids and (
            len(self.capped_classification_ids) > self.capped_query_target_count
        ):
            raise ValueError("Capped classification IDs exceed the capped count")
        if self.continuation_supported and not (
            self.listing_partial and self.capped_classification_ids
        ):
            raise ValueError(
                "Listing continuation requires a partial run and target IDs"
            )
        return self


class DetailSnapshotProjectionV1(FrozenContract):
    backlog_scope: dict[str, Any]
    limit_kind: Literal["entire_snapshot", "stop_after"]
    cutoff_at: datetime | None = None
    target_count: int = Field(ge=0)
    fetched_count: int = Field(ge=0)
    saved_count: int = Field(ge=0)
    failed_count: int = Field(ge=0)
    unavailable_count: int = Field(ge=0)
    manual_action_count: int = Field(ge=0)
    remaining_count: int = Field(ge=0)
    future_eligible_count: int = Field(ge=0)
    detail_run_cap: int = Field(ge=0)


class RecoveryAttemptProjectionV1(FrozenContract):
    request_event_sequence: int = Field(ge=1)
    requested_at: datetime
    requested_by: str | None = None
    strategy: Literal["fresh_profile", "reuse_open_browser"] | None = None
    trigger_classification: str | None = None
    outcome: Literal[
        "pending",
        "completed",
        "failed",
        "cancelled",
        "manual_action_required",
    ]
    outcome_event_sequence: int | None = Field(default=None, ge=1)
    outcome_at: datetime | None = None
    outcome_classification: str | None = None
    outcome_error: str | None = None

    @model_validator(mode="after")
    def validate_outcome_shape(self) -> RecoveryAttemptProjectionV1:
        outcome_fields = (
            self.outcome_event_sequence,
            self.outcome_at,
        )
        if self.outcome == "pending":
            if any(value is not None for value in outcome_fields):
                raise ValueError("Pending recovery cannot claim an outcome event")
        elif any(value is None for value in outcome_fields):
            raise ValueError("Settled recovery requires an outcome event")
        return self


class CrawlControlRunProjectionV1(FrozenContract):
    crawl_job_id: UUID
    source_site: SourceSite
    crawl_phase: Literal["listing", "detail"]
    crawl_mode: Literal["headless", "headed"]
    trigger_kind: str = Field(min_length=1, max_length=64)
    status: str = Field(min_length=1, max_length=64)
    queued_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    updated_at: datetime
    authority: RunAuthorityProjectionV1 | RemovedDispatchPlanAuthorityProjectionV1 = (
        Field(discriminator="authority_kind")
    )
    listing_workload: ListingWorkloadProjectionV1 | None = None
    detail_snapshot: DetailSnapshotProjectionV1 | None = None
    recovery_attempt: RecoveryAttemptProjectionV1 | None = None

    @model_validator(mode="after")
    def validate_phase_projection(self) -> CrawlControlRunProjectionV1:
        if self.crawl_phase == "listing":
            if self.listing_workload is None or self.detail_snapshot is not None:
                raise ValueError("Listing runs require only listing workload")
        elif self.detail_snapshot is None or self.listing_workload is not None:
            raise ValueError("Detail runs require only a detail snapshot")
        return self


BoardActionKind = Literal[
    "view_task",
    "view_logs",
    "edit",
    "run_now",
    "pause",
    "resume",
    "archive",
    "restore",
    "delete_review",
    "cancel",
    "resume_manual_action",
    "reset_browser_profile",
    "dismiss_failed_run",
]


class BoardActionV1(FrozenContract):
    action: BoardActionKind
    enabled: bool
    reason_code: str | None = Field(default=None, max_length=100)


class CrawlTaskIssueProjectionV1(FrozenContract):
    issue_class: str = Field(min_length=1, max_length=100)
    code: str | None = Field(default=None, max_length=100)
    stage: str | None = Field(default=None, max_length=100)
    summary: str = Field(min_length=1, max_length=1000)


class ManualActionGuidanceProjectionV1(FrozenContract):
    source_hold_owner: UUID | None = None
    source_wait: bool = False
    event_sequence: int | None = Field(default=None, ge=1)
    pause_kind: str | None = Field(default=None, max_length=64)
    deferred_schedules: int = Field(default=0, ge=0)
    source_site: SourceSite
    retry_after_utc: datetime | None = None
    action_type: str | None = Field(default=None, max_length=100)
    classification: str | None = Field(default=None, max_length=100)
    stage: str | None = Field(default=None, max_length=100)
    code: str | None = Field(default=None, max_length=100)
    message: str = Field(min_length=1, max_length=1000)
    instructions: tuple[str, ...] = Field(default_factory=tuple, max_length=10)
    resume_supported: bool
    resume_strategies: tuple[Literal["fresh_profile", "reuse_open_browser"], ...] = ()
    worker_ready: bool | None = None
    reset_supported: bool = False
    reset_reason: str | None = Field(default=None, max_length=200)
    profile_scope: str | None = Field(default=None, max_length=64)
    worker_count: int = Field(default=1, ge=1, le=10)


class AutomationScheduleProjectionV1(FrozenContract):
    cron_expression: str = Field(min_length=9, max_length=100)
    timezone: str = Field(min_length=1, max_length=100)
    human_summary: str = Field(min_length=1, max_length=500)
    next_run_at: datetime | None = None


class AutomationLatestOutcomeV1(FrozenContract):
    crawl_job_id: UUID
    status: str = Field(min_length=1, max_length=64)
    completed_at: datetime | None = None
    issue: CrawlTaskIssueProjectionV1 | None = None


class ResolvedScopeSummaryV1(FrozenContract):
    selected_classification_count: int = Field(ge=0)
    query_target_count: int = Field(ge=0)


class AutomationRowProjectionV2(FrozenContract):
    automation_id: UUID
    lifecycle_state: AutomationLifecycleState
    name: str = Field(min_length=1, max_length=255)
    source_site: SourceSite
    crawl_phase: Literal["listing", "detail"]
    crawl_mode: Literal["headless", "headed"]
    authored_scope: AuthoredCrawlScopeV1
    schedule: AutomationScheduleProjectionV1
    latest_outcome: AutomationLatestOutcomeV1 | None = None
    resolved_scope_summary: ResolvedScopeSummaryV1 | None = None
    current_run: CrawlControlRunProjectionV1 | None = None
    scope_review_reason: CrawlScopeErrorPayloadV1 | None = None
    actions: tuple[BoardActionV1, ...]
    created_at: datetime
    updated_at: datetime
    last_run_at: datetime | None = None


class BoardAttentionItemV2(FrozenContract):
    item_id: str = Field(min_length=1, max_length=255)
    kind: Literal[
        "manual_action",
        "cancelling",
        "scope_review_required",
        "worker_unavailable",
        "failed_run",
        "overdue_automation",
    ]
    priority: int = Field(ge=0)
    source_site: SourceSite
    code: str = Field(min_length=1, max_length=100)
    title: str = Field(min_length=1, max_length=255)
    summary: str = Field(min_length=1, max_length=1000)
    entity_kind: Literal["run", "automation"]
    entity_id: str = Field(min_length=1, max_length=255)
    failure_event_sequence: int | None = Field(default=None, ge=1)
    primary_action: BoardActionV1
    secondary_actions: tuple[BoardActionV1, ...] = ()


class DismissFailedAttentionRequestV1(FrozenContract):
    expected_failure_event_sequence: int = Field(ge=1)


class DismissFailedAttentionResponseV1(FrozenContract):
    crawl_job_id: UUID
    failure_event_sequence: int = Field(ge=1)
    dismissal_event_sequence: int = Field(ge=1)
    replayed: bool


class BoardActiveRunV2(FrozenContract):
    run: CrawlControlRunProjectionV1
    issue: CrawlTaskIssueProjectionV1 | None = None
    manual_action_guidance: ManualActionGuidanceProjectionV1 | None = None
    actions: tuple[BoardActionV1, ...]


class BoardSourceSummaryV2(FrozenContract):
    source_site: SourceSite
    state: Literal["attention", "running", "all_clear"]
    attention_count: int = Field(ge=0)
    active_run_count: int = Field(ge=0)
    upcoming_count: int = Field(ge=0)


class TaskControlBoardProjectionV2(FrozenContract):
    selected_source: SourceSite
    source_summaries: tuple[BoardSourceSummaryV2, ...]
    needs_attention: tuple[BoardAttentionItemV2, ...]
    active_runs: tuple[BoardActiveRunV2, ...]
    upcoming: tuple[AutomationRowProjectionV2, ...]
    archived_automations: tuple[AutomationRowProjectionV2, ...]
    all_clear: bool
    refreshed_at: datetime


class CrawlTaskDetailProjectionV1(FrozenContract):
    run: CrawlControlRunProjectionV1
    latest_event_sequence: int | None = Field(default=None, ge=0)
    prefect_flow_run_id: str | None = None
    prefect_ui_url: str | None = None
    persisted_status: str = Field(min_length=1, max_length=64)
    operator_state: str | None = Field(default=None, max_length=100)
    queued_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    updated_at: datetime
    detail_pacing: dict[str, Any] | None = None
    detail_concurrency: int | None = Field(default=None, ge=1, le=10)
    lightweight_page_mode: bool | None = None
    listing_recovery: ListingRecoveryProjectionV1 | None = None
    issue: CrawlTaskIssueProjectionV1 | None = None
    manual_action_guidance: ManualActionGuidanceProjectionV1 | None = None
    recovery_attempt: RecoveryAttemptProjectionV1 | None = None
    actions: tuple[BoardActionV1, ...]
