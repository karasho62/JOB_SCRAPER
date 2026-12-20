import os
from pathlib import Path
from typing import Optional
from urllib.parse import urlparse
from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

SUPPORTED_LLM_PROVIDERS = ("anthropic", "claude", "custom", "gemini", "zhipu", "mock")
AI_ENRICHMENT_RUN_CONCURRENCY_MIN = 1
AI_ENRICHMENT_RUN_CONCURRENCY_MAX = 50
DEFAULT_ENV_FILE = Path(__file__).resolve().parents[2] / ".env"
DEFAULT_RUNTIME_DIR = Path(__file__).resolve().parents[1] / "runtime"
ENV_FILE_OVERRIDE_ENV_VAR = "JOB_SCRAPER_ENV_FILE"


def resolve_default_env_file() -> str | None:
    """Resolve the default dotenv path, allowing tests to disable .env loading."""
    override = os.environ.get(ENV_FILE_OVERRIDE_ENV_VAR)
    if override is not None:
        return override or None
    return str(DEFAULT_ENV_FILE)


def normalize_searxng_base_url(value: Optional[str]) -> Optional[str]:
    """Normalize and validate an optional SearXNG base URL."""
    if value is None:
        return None
    normalized = str(value).strip()
    if not normalized:
        return None
    normalized = normalized.rstrip("/")
    parsed = urlparse(normalized)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("SEARXNG_BASE_URL must be an http:// or https:// URL with a host")
    return normalized


def is_searxng_web_search_enabled(cfg: Optional["Settings"] = None) -> bool:
    """Return True when SearXNG-backed company web search is enabled."""
    target = settings if cfg is None else cfg
    return bool(normalize_searxng_base_url(getattr(target, "searxng_base_url", None)))


class Settings(BaseSettings):
    """Application configuration loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=str(DEFAULT_ENV_FILE),
        case_sensitive=False,
        extra="ignore",
    )

    def __init__(self, *args, **kwargs):
        if "_env_file" not in kwargs:
            kwargs["_env_file"] = resolve_default_env_file()
        super().__init__(*args, **kwargs)

    # Database
    database_url: str = "postgresql://admin:dev_password@postgres-db:5432/jobsdb"
    db_pool_size: int = 10
    db_max_overflow: int = 20

    # Security (Fernet encryption key for persisted LLM API keys)
    app_secret_key: Optional[str] = None

    # Meilisearch bilingual search & hybrid vectors (ADR-0006)
    meilisearch_url: str = "http://meilisearch:7700"
    meilisearch_master_key: str = "dev_meili_master_key_change_me"
    meilisearch_index_name: str = "jobs"
    embedding_backend: str = "gemini"  # Options: gemini, onnx, none
    onnx_embedding_model: str = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
    onnx_intra_op_threads: int = Field(default=4, ge=1, le=4)
    onnx_reuse_indexed_vectors: bool = True

    # Prefect orchestration (ADR-0010)
    prefect_api_url: str = "http://127.0.0.1:4200/api"
    prefect_ui_base_url: str = "http://127.0.0.1:4200"
    prefect_enabled: bool = True

    # JobsDB API
    jobsdb_base_url: str = "https://hk.jobsdb.com"
    jobsdb_api_url: str = "https://hk.jobsdb.com/api/jobsearch/v5/search"

    # Scraper settings (stealth-first)
    scraper_min_delay: float = 3.0
    scraper_max_delay: float = 6.0
    scraper_max_retries: int = 3
    scraper_use_playwright_fallback: bool = True
    jobsdb_headed_browser_channel: str = "msedge"
    jobsdb_headed_browser_user_data_dir: Optional[str] = str(
        DEFAULT_RUNTIME_DIR / "manual_actions" / "jobsdb-browser-profile"
    )
    jobsdb_headed_browser_executable_path: Optional[str] = None
    jobsdb_headed_navigation_timeout_ms: int = 60000
    offertoday_headed_browser_channel: str = "msedge"
    offertoday_headed_browser_user_data_dir: Optional[str] = str(
        DEFAULT_RUNTIME_DIR / "manual_actions" / "offertoday-browser-profile"
    )
    offertoday_headed_browser_executable_path: Optional[str] = None
    offertoday_headed_navigation_timeout_ms: int = 60000
    offertoday_browser_request_timeout_ms: int = 60000
    linkedin_social_browser_channel: Optional[str] = None
    linkedin_social_browser_user_data_dir: Optional[str] = None
    crawl_execution_heartbeat_stale_seconds: int = 120
    crawl_execution_watchdog_interval_seconds: float = 5.0
    crawl_manual_action_stale_hours: int = 24
    jobsdb_headed_worker_lock_port: int = 47651
    jobsdb_headed_worker_stale_seconds: int = 60
    manual_action_helper_host: str = "127.0.0.1"
    manual_action_cdp_host: str | None = None
    jobsdb_headed_manual_action_helper_port: int = 47652
    manual_action_cdp_bridge_bind_host: str | None = None
    manual_action_cdp_bridge_allowed_cidrs: str = "172.16.0.0/12"
    manual_action_cdp_port_range_start: int = 47800
    manual_action_cdp_port_range_end: int = 47899
    manual_action_helper_extra_cors_origins: str = (
        "http://127.0.0.1:8080,http://localhost:8080"
    )
    manual_action_registry_state_path: str = str(
        DEFAULT_RUNTIME_DIR / "manual_actions" / "live_browser_sessions.json"
    )
    ctgoodjobs_proxy_enabled: bool = False
    ctgoodjobs_proxy_provider: str = "static"
    ctgoodjobs_proxy_static_url: Optional[str] = None
    ctgoodjobs_proxy_pool_api_base_url: Optional[str] = None
    ctgoodjobs_proxy_pool_get_path: str = "/get"
    ctgoodjobs_proxy_pool_delete_path: Optional[str] = "/delete"
    ctgoodjobs_proxy_request_timeout_s: float = 30.0
    ctgoodjobs_proxy_quarantine_minutes_challenge: int = 15
    ctgoodjobs_proxy_quarantine_minutes_network: int = 10
    ctgoodjobs_proxy_min_seconds_between_reuse: float = 0.0
    ctgoodjobs_proxy_require_https_capable: bool = False
    ctgoodjobs_proxy_provider_auth_header: Optional[str] = None

    # Generalized Source-Aware Proxy Policy (Stage 2)
    # Modes: direct | sticky_session | rotating_request | direct_or_static_only
    proxy_residential_gateway_url: Optional[str] = None
    proxy_sticky_ttl_minutes: int = 20
    proxy_quarantine_minutes_challenge: int = 15
    proxy_quarantine_minutes_network: int = 10
    jobsdb_proxy_mode: str = "direct"
    jobsdb_proxy_url: Optional[str] = None
    jobstreet_sg_proxy_mode: str = "direct"
    jobstreet_sg_proxy_url: Optional[str] = None
    ctgoodjobs_proxy_mode: str = "rotating_request"
    linkedin_proxy_mode: str = "rotating_request"
    linkedin_proxy_url: Optional[str] = None
    offertoday_proxy_mode: str = "direct_or_static_only"
    offertoday_static_proxy_url: Optional[str] = None

    # Scheduler worker runtime
    scheduler_heartbeat_interval_seconds: int = 15
    scheduler_reconcile_interval_seconds: int = 30
    scheduler_heartbeat_stale_seconds: int = 60

    # LLM Configuration
    llm_provider: str = (
        "gemini"  # Options: anthropic, claude, custom, gemini, zhipu, mock
    )
    anthropic_api_key: Optional[str] = None
    anthropic_model: str = "claude-sonnet-4-5"
    anthropic_base_url: Optional[str] = None  # For API proxies
    gemini_api_key: Optional[str] = None
    gemini_model: str = "gemini-2.5-flash"
    zhipu_api_key: Optional[str] = None

    # Custom LLM Provider (for proxy services)
    custom_api_key: Optional[str] = None
    custom_base_url: Optional[str] = None
    custom_api_format: str = "anthropic"
    custom_model: str = "claude-sonnet-4-5"
    retrieval_api_url: Optional[str] = None
    recommendation_api_url: Optional[str] = None

    # Optional SearXNG web search backend for Company Enrichment
    searxng_base_url: Optional[str] = None
    searxng_timeout_seconds: float = 12.0
    searxng_max_results: int = 5
    searxng_rate_limit_per_second: float = 1.5
    searxng_cache_ttl_days: int = 14
    searxng_cache_db_path: str = str(DEFAULT_RUNTIME_DIR / "searxng_cache.sqlite3")
    company_web_search_second_pass_confidence_threshold: float = 0.6

    @field_validator("searxng_base_url", mode="before")
    @classmethod
    def validate_searxng_base_url(cls, v):
        return normalize_searxng_base_url(v)

    @field_validator(
        "searxng_timeout_seconds",
        "searxng_rate_limit_per_second",
        mode="after",
    )
    @classmethod
    def validate_searxng_positive_float(cls, v: float) -> float:
        if v <= 0:
            raise ValueError("SearXNG numeric timing/rate settings must be positive")
        return v

    @field_validator("searxng_cache_ttl_days", mode="after")
    @classmethod
    def validate_searxng_positive_int(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("searxng_cache_ttl_days must be positive")
        return v

    @field_validator("searxng_max_results", mode="after")
    @classmethod
    def validate_searxng_max_results(cls, v: int) -> int:
        if not (1 <= v <= 10):
            raise ValueError("searxng_max_results must be between 1 and 10")
        return v

    @field_validator("company_web_search_second_pass_confidence_threshold", mode="after")
    @classmethod
    def validate_company_web_search_confidence_threshold(cls, v: float) -> float:
        if not (0.0 <= v <= 1.0):
            raise ValueError(
                "company_web_search_second_pass_confidence_threshold must be between 0.0 and 1.0"
            )
        return v

    @field_validator(
        "app_secret_key",
        "anthropic_base_url",
        "anthropic_api_key",
        "gemini_api_key",
        "zhipu_api_key",
        "custom_api_key",
        "custom_base_url",
        "retrieval_api_url",
        "recommendation_api_url",
        "jobsdb_headed_browser_user_data_dir",
        "jobsdb_headed_browser_executable_path",
        "offertoday_headed_browser_user_data_dir",
        "offertoday_headed_browser_executable_path",
        "linkedin_social_browser_channel",
        "linkedin_social_browser_user_data_dir",
        "manual_action_cdp_bridge_bind_host",
        "ctgoodjobs_proxy_static_url",
        "ctgoodjobs_proxy_pool_api_base_url",
        "ctgoodjobs_proxy_pool_delete_path",
        "ctgoodjobs_proxy_provider_auth_header",
        "proxy_residential_gateway_url",
        "jobsdb_proxy_url",
        "jobstreet_sg_proxy_url",
        "linkedin_proxy_url",
        "offertoday_static_proxy_url",
        "serper_api_key",
        "brave_search_api_key",
        "apify_api_token",
        "apify_linkedin_posts_actor_id",
        mode="before",
    )
    @classmethod
    def empty_str_to_none(cls, v):
        return None if v == "" else v

    @model_validator(mode="after")
    def validate_crawl_execution_timeouts(self):
        if self.offertoday_browser_request_timeout_ms <= 0:
            raise ValueError("OfferToday browser request timeout must be positive")
        if self.crawl_execution_watchdog_interval_seconds <= 0:
            raise ValueError("Crawl execution watchdog interval must be positive")
        if (
            self.crawl_execution_heartbeat_stale_seconds * 1000
            <= self.offertoday_browser_request_timeout_ms
        ):
            raise ValueError(
                "Crawl execution heartbeat stale threshold must exceed the "
                "OfferToday browser request timeout"
            )
        return self

    @model_validator(mode="after")
    def validate_manual_action_cdp_port_range(self):
        start = int(self.manual_action_cdp_port_range_start)
        end = int(self.manual_action_cdp_port_range_end)
        if not (1024 <= start <= end <= 65535):
            raise ValueError(
                "Manual action CDP port range must satisfy 1024 <= start <= end <= 65535"
            )
        for label, port in (
            ("jobsdb_headed_worker_lock_port", int(self.jobsdb_headed_worker_lock_port)),
            (
                "jobsdb_headed_manual_action_helper_port",
                int(self.jobsdb_headed_manual_action_helper_port),
            ),
        ):
            if start <= port <= end:
                raise ValueError(
                    f"Manual action CDP port range [{start}, {end}] must not overlap "
                    f"{label} ({port})"
                )
        return self

    # LinkedIn Hiring Posts Cookieless Discovery (Stage 5)
    serper_api_key: Optional[str] = None
    brave_search_api_key: Optional[str] = None
    apify_api_token: Optional[str] = None
    linkedin_posts_discovery_provider: str = "serper"
    apify_linkedin_posts_actor_id: Optional[str] = None

    # Taxonomy visibility thresholds
    filter_skill_l3_min_jobs: int = 5
    filter_skill_l2_min_jobs: int = 10
    filter_skill_l1_min_jobs: int = 20
    filter_job_l3_min_jobs: int = 5
    filter_job_l2_min_jobs: int = 10
    filter_job_l1_min_jobs: int = 20
    job_classification_conservative_mode: bool = False
    job_classification_cross_domain_min_confidence: float = 0.9
    ai_enrichment_run_concurrency: int = 10
    company_ai_enrichment_run_concurrency: Optional[int] = None

    # Application
    debug: bool = False
    uvicorn_reload: Optional[bool] = None
    uvicorn_reload_force_polling: bool = False
    uvicorn_workers: int = 1
    sqlalchemy_echo: bool = False
    log_level: str = "INFO"
    scraper_log_level: Optional[str] = None
    cors_origins: str = (
        "http://localhost:3000,"
        "http://127.0.0.1:3000,"
        "http://localhost:5173,"
        "http://127.0.0.1:5173,"
        "http://localhost:5174,"
        "http://127.0.0.1:5174"
    )


settings = Settings()
