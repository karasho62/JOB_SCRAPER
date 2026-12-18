"""Pydantic v2 request/response schemas for the LinkedIn Hiring Posts Lead Inbox API."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.schemas.job import HiringContactEvidenceSchema, JobDetailSchema


class OutboundJobMatchSchema(BaseModel):
    """Cross-reference between an outbound job board URL in a post and the Published Job Corpus."""

    source_site: str
    source_job_id: str
    url: str
    existing_job_id: UUID | None = None
    existing_job_title: str | None = None
    existing_company_name: str | None = None


class SocialHiringLeadItemSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    post_id: UUID
    activity_urn: str
    provider: str
    role_index: int
    status: Literal["pending_review", "promoted", "dismissed"]
    confidence: float
    title: str
    company_name: str | None = None
    matched_company_id: UUID | None = None
    matched_canonical_employer_id: UUID | None = None
    matched_employer_kind: Literal["direct", "agency"] | None = None
    matched_employer_name: str | None = None
    location: str | None = None
    country_code: str | None = None
    description: str | None = None
    salary_range: str | None = None
    salary_min: int | None = None
    salary_max: int | None = None
    salary_currency: str | None = None
    employment_type_codes: list[str] = Field(default_factory=list)
    experience_min_years: int | None = None
    experience_max_years: int | None = None
    hiring_contact_evidence: HiringContactEvidenceSchema
    outbound_job_matches: list[OutboundJobMatchSchema] = Field(default_factory=list)
    operator_edited_fields: list[str] = Field(default_factory=list)
    promoted_job_id: UUID | None = None
    auto_promoted: bool = False
    published_at: datetime | None = None
    created_at: datetime
    updated_at: datetime
    reviewed_at: datetime | None = None


class LeadListResponseSchema(BaseModel):
    items: list[SocialHiringLeadItemSchema]
    total: int = Field(ge=0)
    page: int = Field(ge=1)
    page_size: int = Field(ge=1)
    counts_by_status: dict[str, int]
    auto_promote_high_confidence_leads: bool


class LeadPromoteRequestSchema(BaseModel):
    """Optional operator edits applied on promotion. Only edited fields lock as facts."""

    model_config = ConfigDict(extra="forbid")

    title: str | None = None
    company_name: str | None = None
    matched_company_id: UUID | None = None
    matched_canonical_employer_id: UUID | None = None
    location: str | None = None
    country_code: str | None = None
    description: str | None = None
    salary_range: str | None = None
    salary_min: int | None = None
    salary_max: int | None = None
    salary_currency: str | None = None
    employment_type_codes: list[str] | None = None
    experience_min_years: int | None = None
    experience_max_years: int | None = None
    application_cta: str | None = None


class LeadPromoteResponseSchema(BaseModel):
    lead: SocialHiringLeadItemSchema
    job: JobDetailSchema
    operator_authored_fields: list[str]
    already_promoted: bool = False


class LeadDismissRequestSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str | None = Field(default=None, max_length=500)


class LeadDismissResponseSchema(BaseModel):
    lead: SocialHiringLeadItemSchema


class LinkedInSocialBrowserStatusSchema(BaseModel):
    status: Literal[
        "browser_closed",
        "logged_out",
        "checkpoint_required",
        "logged_in_ready",
        "open_unverified",
    ]
    available: bool
    ready_for_capture: bool
    browser_profile_path: str | None = None
    browser_channel: str
    debug_port: int | None = None
    active_url: str | None = None
    active_title: str | None = None
    message: str


class SocialCaptureConfigSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    provider: Literal["linkedin_cdp", "serper", "brave", "apify"]
    queries: list[str] = Field(default_factory=list)
    date_posted: Literal["past-24h", "past-week", "past-month", "any"]
    sort_by: Literal["date_posted", "relevance"]
    include_home_feed: bool
    home_feed_prefilter_mode: Literal["broad_bilingual", "none", "watchlist_only"]
    max_queries_per_run: int
    max_posts_per_query: int
    max_home_feed_posts: int
    max_new_posts_per_run: int
    max_runs_per_day: int
    scroll_delay_min_s: float
    scroll_delay_max_s: float
    query_delay_min_s: float
    query_delay_max_s: float
    schedule_enabled: bool
    cron_expression: str | None = None
    timezone: str
    runs_today: int = Field(default=0, ge=0)
    remaining_runs_today: int = Field(default=0, ge=0)
    watchlist_presets: list[str] = Field(default_factory=list)
    prefect_schedule_sync: dict[str, Any] | None = None
    updated_at: datetime


class SocialCaptureConfigUpdateSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider: Literal["linkedin_cdp", "serper", "brave", "apify"] | None = None
    queries: list[str] | None = None
    date_posted: Literal["past-24h", "past-week", "past-month", "any"] | None = None
    sort_by: Literal["date_posted", "relevance"] | None = None
    include_home_feed: bool | None = None
    home_feed_prefilter_mode: (
        Literal["broad_bilingual", "none", "watchlist_only"] | None
    ) = None
    max_queries_per_run: int | None = Field(default=None, ge=1, le=10)
    max_posts_per_query: int | None = Field(default=None, ge=1, le=50)
    max_home_feed_posts: int | None = Field(default=None, ge=0, le=60)
    max_new_posts_per_run: int | None = Field(default=None, ge=1, le=80)
    max_runs_per_day: int | None = Field(default=None, ge=1, le=8)
    scroll_delay_min_s: float | None = Field(default=None, ge=1.5, le=15.0)
    scroll_delay_max_s: float | None = Field(default=None, ge=2.0, le=20.0)
    query_delay_min_s: float | None = Field(default=None, ge=3.0, le=30.0)
    query_delay_max_s: float | None = Field(default=None, ge=4.0, le=60.0)
    schedule_enabled: bool | None = None
    cron_expression: str | None = Field(default=None, max_length=128)
    timezone: str | None = Field(default=None, max_length=64)


class SocialCaptureRunSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    trigger_source: Literal["manual", "scheduled"]
    provider: Literal["linkedin_cdp", "serper", "brave", "apify"]
    status: Literal[
        "queued",
        "running",
        "completed",
        "skipped_browser_unavailable",
        "paused_auth_required",
        "rate_limited",
        "failed",
    ]
    config_snapshot: dict[str, Any] = Field(default_factory=dict)
    prefect_flow_run_id: str | None = None
    prefect_ui_url: str | None = None
    queries_executed: int = 0
    cards_scanned: int = 0
    skipped_promoted: int = 0
    skipped_duplicate: int = 0
    skipped_prefilter: int = 0
    posts_ingested: int = 0
    leads_created: int = 0
    auto_promoted_count: int = 0
    stop_reason: str | None = None
    error_message: str | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    created_at: datetime
    updated_at: datetime


class SocialCaptureRunListResponseSchema(BaseModel):
    items: list[SocialCaptureRunSchema]
    runs_today: int = Field(ge=0)
    max_runs_per_day: int = Field(ge=1)
    remaining_runs_today: int = Field(ge=0)
    pending_posts_count: int = Field(default=0, ge=0)
    failed_posts_count: int = Field(default=0, ge=0)


class SocialCaptureTriggerRequestSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider: Literal["linkedin_cdp", "serper", "brave", "apify"] | None = None
    queries: list[str] | None = None
    date_posted: Literal["past-24h", "past-week", "past-month", "any"] | None = None
    sort_by: Literal["date_posted", "relevance"] | None = None
    include_home_feed: bool | None = None
    max_posts_per_query: int | None = Field(default=None, ge=1, le=50)
    include_pending: bool = True


class SocialCaptureTriggerResponseSchema(BaseModel):
    run: SocialCaptureRunSchema
    execution: Literal["prefect", "inline"]
    triggered: bool
    prefect_ui_url: str | None = None
    reason: str | None = None


class ApiKeyDiscoveryProviderStatusSchema(BaseModel):
    configured: bool
    env_var: str


class BrowserDiscoveryProviderStatusSchema(BaseModel):
    configured: bool
    env_var: str
    status: str


class LinkedInLiveBrowserStatusSchema(BaseModel):
    available: bool
    status: str
    browser_profile_path: str | None = None


class LeadsDiscoveryStatusResponseSchema(BaseModel):
    configured_providers: list[str]
    default_provider: str
    providers: dict[
        str,
        BrowserDiscoveryProviderStatusSchema | ApiKeyDiscoveryProviderStatusSchema,
    ]
    linkedin_live_browser: LinkedInLiveBrowserStatusSchema
    linkedin_social_browser: LinkedInSocialBrowserStatusSchema
    manual_ingest_available: bool


class LeadTriagePostOutcomeSchema(BaseModel):
    model_config = ConfigDict(extra="allow")

    post_id: str
    triage_status: str | None = None
    status: str | None = None
    reason: str | None = None
    error: str | None = None
    outbound_job_urls: list[dict[str, str]] | None = None
    leads_created: int = 0
    lead_ids: list[str] | None = None
    auto_promoted_count: int = 0
    auto_promoted_job_ids: list[str] | None = None


class LeadTriagePrefectCaptureQueuedSchema(BaseModel):
    status: Literal["queued"]
    triggered: Literal[True]
    execution: Literal["prefect"]
    provider: str
    queries: list[str]
    include_pending: bool
    capture_run_id: str
    flow_run_id: str | None = None
    prefect_ui_url: str | None = None


class LeadTriagePrefectQueuedSchema(BaseModel):
    status: Literal["queued"]
    triggered: Literal[True]
    execution: Literal["prefect"]
    provider: str
    queries: list[str]
    include_pending: bool
    retry_failed: bool
    flow_run_id: str | None = None
    prefect_ui_url: str | None = None


class LeadTriagePrefectCaptureNotDispatchedSchema(BaseModel):
    status: Literal["not_dispatched"]
    triggered: Literal[False]
    execution: Literal["prefect"]
    provider: str
    queries: list[str]
    include_pending: bool
    reason: str | None = None


class LeadTriagePrefectNotDispatchedSchema(BaseModel):
    status: Literal["not_dispatched"]
    triggered: Literal[False]
    execution: Literal["prefect"]
    provider: str
    queries: list[str]
    include_pending: bool
    retry_failed: bool
    reason: str | None = None


class LeadTriageInlineCaptureResponseSchema(BaseModel):
    model_config = ConfigDict(extra="allow")

    status: str
    triggered: Literal[False]
    execution: Literal["inline"]
    provider: str
    queries: list[str]
    include_pending: bool
    run_id: str
    error: str | None = None
    stop_reason: str | None = None
    queries_executed: int = 0
    cards_scanned: int = 0
    skipped_promoted: int = 0
    skipped_duplicate: int = 0
    skipped_prefilter: int = 0
    posts_ingested: int = 0
    leads_created: int = 0
    auto_promoted_count: int = 0


class LeadTriageInlineFlowResponseSchema(BaseModel):
    model_config = ConfigDict(extra="allow")

    status: str
    triggered: Literal[False]
    execution: Literal["inline"]
    provider: str
    queries: list[str]
    include_pending: bool
    retry_failed: bool
    posts_processed: int = 0
    leads_created: int = 0
    auto_promoted_count: int = 0
    results: list[LeadTriagePostOutcomeSchema] = Field(default_factory=list)


LeadTriageTriggerResponseSchema = (
    LeadTriagePrefectCaptureQueuedSchema
    | LeadTriagePrefectQueuedSchema
    | LeadTriagePrefectCaptureNotDispatchedSchema
    | LeadTriagePrefectNotDispatchedSchema
    | LeadTriageInlineCaptureResponseSchema
    | LeadTriageInlineFlowResponseSchema
)


class SkippedSocialPostSchema(BaseModel):
    post_url: str
    reason: str
    message: str


class ManualSocialPostIngestResponseSchema(BaseModel):
    ingested_count: int = Field(ge=0)
    duplicate_count: int = Field(ge=0)
    skipped: list[SkippedSocialPostSchema]
    post_ids: list[str]
    triage_results: list[LeadTriagePostOutcomeSchema]
    leads_created: int = Field(ge=0)
    auto_promoted_count: int = Field(ge=0)


__all__ = [
    "ApiKeyDiscoveryProviderStatusSchema",
    "BrowserDiscoveryProviderStatusSchema",
    "LeadDismissRequestSchema",
    "LeadDismissResponseSchema",
    "LeadListResponseSchema",
    "LeadPromoteRequestSchema",
    "LeadPromoteResponseSchema",
    "LeadTriageInlineCaptureResponseSchema",
    "LeadTriageInlineFlowResponseSchema",
    "LeadTriagePostOutcomeSchema",
    "LeadTriagePrefectCaptureNotDispatchedSchema",
    "LeadTriagePrefectCaptureQueuedSchema",
    "LeadTriagePrefectNotDispatchedSchema",
    "LeadTriagePrefectQueuedSchema",
    "LeadTriageTriggerResponseSchema",
    "LeadsDiscoveryStatusResponseSchema",
    "LinkedInLiveBrowserStatusSchema",
    "LinkedInSocialBrowserStatusSchema",
    "ManualSocialPostIngestResponseSchema",
    "OutboundJobMatchSchema",
    "SkippedSocialPostSchema",
    "SocialCaptureConfigSchema",
    "SocialCaptureConfigUpdateSchema",
    "SocialCaptureRunListResponseSchema",
    "SocialCaptureRunSchema",
    "SocialCaptureTriggerRequestSchema",
    "SocialCaptureTriggerResponseSchema",
    "SocialHiringLeadItemSchema",
]
