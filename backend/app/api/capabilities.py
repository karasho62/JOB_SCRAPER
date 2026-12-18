from __future__ import annotations

from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict, Field

from app.services.runtime_capabilities_service import build_runtime_capabilities

router = APIRouter(tags=["capabilities"])


class MeilisearchCapabilitySchema(BaseModel):
    model_config = ConfigDict(extra="allow")

    available: bool
    configured: bool
    vector_support: bool
    reason: str | None = None
    url: str | None = None
    index_name: str | None = None
    embedding_backend: str | None = None


class LexicalSearchCapabilitySchema(BaseModel):
    available: bool
    meilisearch_available: bool
    reason: str | None = None


class InProcessServiceCapabilitySchema(BaseModel):
    available: bool
    configured: bool
    in_process: bool
    reason: str | None = None


class SearchExportCapabilitiesSchema(BaseModel):
    lexical: LexicalSearchCapabilitySchema
    semantic: InProcessServiceCapabilitySchema
    hybrid: InProcessServiceCapabilitySchema


class SearchCapabilitiesSchema(BaseModel):
    lexical: LexicalSearchCapabilitySchema
    semantic: InProcessServiceCapabilitySchema
    hybrid: InProcessServiceCapabilitySchema
    export: SearchExportCapabilitiesSchema


class RecommendationCapabilitiesSchema(BaseModel):
    similar_jobs: InProcessServiceCapabilitySchema


class AiWebSearchCapabilitySchema(BaseModel):
    model_config = ConfigDict(extra="allow")

    available: bool = False
    reason: str | None = None
    last_test_status: str = "untested"
    last_tested_at: str | None = None
    last_test_error: str | None = None
    last_test_latency_ms: int | None = None
    last_test_fingerprint: str | None = None


class AiProfileRuntimeStatusSchema(BaseModel):
    model_config = ConfigDict(extra="allow")

    available: bool
    is_ready: bool = False
    is_degraded: bool = False
    requires_test: bool = False
    provider: str | None = None
    model: str | None = None
    active_fingerprint: str | None = None
    last_tested_fingerprint: str | None = None
    reason: str | None = None
    last_tested_at: str | None = None
    web_search: AiWebSearchCapabilitySchema | None = None


class AiRuntimeCapabilitiesSchema(BaseModel):
    jobs: AiProfileRuntimeStatusSchema
    companies: AiProfileRuntimeStatusSchema


class PrefectWorkPoolStatusSchema(BaseModel):
    model_config = ConfigDict(extra="allow")

    name: str
    available: bool
    status: str
    is_paused: bool | None = None
    concurrency_limit: int | None = None


class PrefectOrchestrationCapabilitySchema(BaseModel):
    model_config = ConfigDict(extra="allow")

    engine: str
    enabled: bool
    available: bool
    running: bool = False
    status: str = "unknown"
    api_url: str | None = None
    ui_url: str | None = None
    work_pools: dict[str, PrefectWorkPoolStatusSchema] = Field(default_factory=dict)
    reason: str | None = None


class SchedulerRuntimeCapabilitySchema(BaseModel):
    engine: str
    enabled: bool
    available: bool
    manual_run_available: bool
    owner: str
    status: str
    running: bool
    api_url: str | None = None
    ui_url: str | None = None
    reason: str | None = None


class HeadedWorkerCapabilitySchema(BaseModel):
    available: bool
    status: str
    work_pool: str
    reason: str | None = None
    start_command: str


class CrawlWorkersCapabilitySchema(BaseModel):
    headed: HeadedWorkerCapabilitySchema
    default: PrefectWorkPoolStatusSchema
    crawler: PrefectWorkPoolStatusSchema


class ManualActionsHelperCapabilitySchema(BaseModel):
    available: bool | None = None
    configured: bool
    reachable: bool | None = None
    reason: str | None = None
    helper_url: str
    health_url: str
    manual_start_workdir: str
    manual_start_command: str
    quick_start_command: str
    windows_start_command: str
    open_browser_supported: bool
    reuse_open_browser_supported: bool
    close_profile_windows_supported: bool


class SourceClassificationHealthSchema(BaseModel):
    model_config = ConfigDict(extra="allow")

    available: bool
    active_top_level_count: int
    reason: str | None = None
    error_type: str | None = None


class SourceCapabilitySchema(BaseModel):
    model_config = ConfigDict(extra="allow")

    key: str
    label: str
    origin_label: str
    group: str
    group_label: str
    category_id_type: str
    country_code: str
    transport: str
    is_browser_backed: bool
    is_agency: bool
    canonical_agency_name: str | None = None
    payload_hydrates_detail: bool
    requires_single_classification: bool
    supported_crawl_modes: list[str]
    default_crawl_mode: str
    default_max_pages: int
    default_run_page_cap: int
    headed_runtime_mode: str
    headed_runtime_requires_worker: bool
    allowed_proxy_modes: list[str]
    default_proxy_mode: str
    polite_pacing: dict[str, Any]
    balanced_pacing: dict[str, Any]
    balanced_listing_concurrency: int
    balanced_detail_concurrency: int
    available: bool
    listing_supported: bool
    detail_supported: bool
    headless_supported: bool
    headed_supported: bool
    manual_action_supported: bool
    source_classifications: SourceClassificationHealthSchema
    proxy_supported: bool | None = None
    proxy_modes_supported: list[str] | None = None
    proxy_enabled: bool | None = None


class SourceGroupCapabilitySchema(BaseModel):
    key: str
    label: str


class SourceProxyPolicySummarySchema(BaseModel):
    model_config = ConfigDict(extra="allow")

    mode: str
    configured: bool
    rotating_pool_forbidden: bool = False
    source_site: str | None = None
    allowed_modes: list[str] | None = None
    endpoint: str | None = None
    active_lease_count: int | None = None
    quarantined_lease_count: int | None = None
    quarantined_total: int | None = None


class ProxyPolicyCapabilitySchema(BaseModel):
    residential_gateway_configured: bool
    sticky_ttl_minutes: int
    quarantine_minutes_challenge: int
    quarantine_minutes_network: int
    sources: dict[str, SourceProxyPolicySummarySchema]


class RuntimeCapabilitiesResponse(BaseModel):
    model_config = ConfigDict(extra="allow")

    meilisearch: MeilisearchCapabilitySchema | None = None
    search: SearchCapabilitiesSchema | None = None
    recommendations: RecommendationCapabilitiesSchema | None = None
    ai: AiRuntimeCapabilitiesSchema | None = None
    orchestration: PrefectOrchestrationCapabilitySchema | None = None
    scheduler: SchedulerRuntimeCapabilitySchema | None = None
    crawl_workers: CrawlWorkersCapabilitySchema | None = None
    manual_actions: ManualActionsHelperCapabilitySchema | None = None
    sources: dict[str, SourceCapabilitySchema] | None = None
    source_groups: list[SourceGroupCapabilitySchema] | None = None
    proxy_policy: ProxyPolicyCapabilitySchema | None = None


@router.get(
    "/capabilities",
    response_model=RuntimeCapabilitiesResponse,
    response_model_exclude_unset=True,
)
def get_capabilities():
    return build_runtime_capabilities()
