from sqlalchemy import Boolean, CheckConstraint, Column, DateTime, Integer, String, Text, text

from app.database import Base
from app.utils.time import utc_now_naive


class AppRuntimeSettings(Base):
    """Singleton-style persisted runtime settings for AI configuration."""

    __tablename__ = "app_runtime_settings"
    __table_args__ = (
        CheckConstraint(
            "global_browser_worker_budget >= 1 AND global_browser_worker_budget <= 16",
            name="ck_app_runtime_settings_global_browser_worker_budget",
        ),
    )

    id = Column(Integer, primary_key=True, default=1)
    llm_provider = Column(String(32), nullable=True)
    company_llm_provider = Column(String(32), nullable=True)
    ai_enrichment_run_concurrency = Column(Integer, nullable=True)
    company_ai_enrichment_run_concurrency = Column(Integer, nullable=True)
    anthropic_api_key = Column(Text, nullable=True)
    anthropic_model = Column(String(255), nullable=True)
    anthropic_base_url = Column(String(512), nullable=True)

    gemini_api_key = Column(Text, nullable=True)
    gemini_model = Column(String(255), nullable=True)

    custom_api_key = Column(Text, nullable=True)
    custom_model = Column(String(255), nullable=True)
    custom_base_url = Column(String(512), nullable=True)
    custom_api_format = Column(String(64), nullable=True)

    zhipu_api_key = Column(Text, nullable=True)

    company_anthropic_api_key = Column(Text, nullable=True)
    company_anthropic_model = Column(String(255), nullable=True)
    company_anthropic_base_url = Column(String(512), nullable=True)

    company_gemini_api_key = Column(Text, nullable=True)
    company_gemini_model = Column(String(255), nullable=True)

    company_custom_api_key = Column(Text, nullable=True)
    company_custom_model = Column(String(255), nullable=True)
    company_custom_base_url = Column(String(512), nullable=True)
    company_custom_api_format = Column(String(64), nullable=True)

    company_zhipu_api_key = Column(Text, nullable=True)

    jobs_last_test_status = Column(String(32), nullable=True)
    jobs_last_tested_at = Column(DateTime, nullable=True)
    jobs_last_test_error = Column(Text, nullable=True)
    jobs_last_test_provider = Column(String(32), nullable=True)
    jobs_last_test_model = Column(String(255), nullable=True)
    jobs_last_test_latency_ms = Column(Integer, nullable=True)
    jobs_last_test_fingerprint = Column(String(128), nullable=True)
    jobs_last_successful_test_fingerprint = Column(String(128), nullable=True)

    companies_last_test_status = Column(String(32), nullable=True)
    companies_last_tested_at = Column(DateTime, nullable=True)
    companies_last_test_error = Column(Text, nullable=True)
    companies_last_test_provider = Column(String(32), nullable=True)
    companies_last_test_model = Column(String(255), nullable=True)
    companies_last_test_latency_ms = Column(Integer, nullable=True)
    companies_last_test_fingerprint = Column(String(128), nullable=True)
    companies_last_successful_test_fingerprint = Column(String(128), nullable=True)

    companies_web_search_last_test_status = Column(String(32), nullable=True)
    companies_web_search_last_tested_at = Column(DateTime, nullable=True)
    companies_web_search_last_test_error = Column(Text, nullable=True)
    companies_web_search_last_test_latency_ms = Column(Integer, nullable=True)
    companies_web_search_last_test_fingerprint = Column(String(128), nullable=True)

    auto_promote_high_confidence_leads = Column(
        Boolean,
        nullable=False,
        default=False,
        server_default=text("false"),
    )
    global_browser_worker_budget = Column(
        Integer,
        nullable=False,
        default=6,
        server_default=text("6"),
    )

    updated_at = Column(
        DateTime,
        default=utc_now_naive,
        onupdate=utc_now_naive,
        nullable=False,
    )
