"""Comprehensive tests for Stage 5 Surface B (LinkedIn Hiring Posts Lead Inbox)
and Stage 6 Slice 2 Task 3.2 (Inline Keyword Mutation Endpoints per ADR-0011).
"""

from __future__ import annotations

import io
import uuid
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, inspect
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import app.models  # noqa: F401
from alembic import command
from app.api.jobs_routes import search as jobs_search_api
from app.api.leads import router as leads_router
from app.api.linkedin_keyword_packs import router as linkedin_keyword_packs_router
from app.api.offertoday_keyword_packs import router as offertoday_keyword_packs_router
from app.api.settings import router as settings_router
from app.config import Settings
from app.database import Base, get_db
from app.job_intelligence.enrichment_evidence import (
    SOCIAL_POST_ORIGIN,
    JobEnrichmentEvidence,
)
from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.leads.discovery import (
    ApifyCookielessPostsProvider,
    DiscoveredSocialPost,
    SerperBraveSerpProvider,
    extract_activity_urn,
    is_linkedin_post_blocked,
    parse_linkedin_post_json_ld,
)
from app.leads.promotion_service import LeadPromotionError, LeadPromotionService
from app.leads.triage_service import (
    ExtractedVacancyOutput,
    HiringPostIntentOutput,
    HiringPostVacanciesOutput,
    SocialHiringTriageService,
    extract_outbound_job_urls,
    is_deterministic_job_seeker_post,
    linkedin_hiring_posts_triage_flow,
)
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.crawl_dispatch_plan import (
    CrawlDispatchPlan,
    CrawlDispatchPlanTarget,
    CrawlDispatchPlanTargetRow,
)
from app.models.crawl_job import CrawlJob
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.linkedin_coverage import (
    LINKEDIN_COVERAGE_TABLES,
    LinkedInKeywordEntry,
    LinkedInKeywordMutationLog,
)
from app.models.manual_job import ManualJobEvidence
from app.models.offertoday_coverage import (
    OFFERTODAY_COVERAGE_TABLES,
    OfferTodayKeywordEntry,
    OfferTodayKeywordMutationLog,
)
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.models.schedule import ScrapeSchedule
from app.models.social_hiring import (
    SOCIAL_HIRING_TABLES,
    SocialHiringLead,
    SocialHiringPost,
    SocialPostJobEvidence,
)
from app.models.source_classification import (
    SOURCE_CLASSIFICATION_TABLES,
    SourceClassification,
)
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
    JobSourceEmploymentLabel,
)
from app.scraper.proxy_rotation import (
    InMemoryProxyHealthService,
    SourceProxyRuntime,
    StaticProxyProvider,
)
from app.search.meilisearch_service import MeilisearchSyncService, build_job_document
from app.services.ai_enrichment_service import AIEnrichmentService
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from app.services.enrichment_run_service import EnrichmentRunService
from app.services.job_detail_read_service import compose_current_job_detail
from app.services.related_jobs_service import RelatedJobsService
from app.services.runtime_capabilities_service import build_runtime_capabilities
from app.utils.time import utc_now
from scripts.migrate_db import build_alembic_config

REPO_ROOT = Path(__file__).resolve().parents[2]


@compiles(PG_UUID, "sqlite")
def _compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _create_sqlite_session():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fk(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    tables = (
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        EmploymentType.__table__,
        JobEmploymentType.__table__,
        JobSourceAttributeProjection.__table__,
        JobSourceClassificationPath.__table__,
        JobSourceClassificationPathNode.__table__,
        JobSourceEmploymentLabel.__table__,
        ManualJobEvidence.__table__,
        JobRelatedJobsSnapshot.__table__,
        JobRelatedJobsSnapshotItem.__table__,
        CurrentTaxonomyNodeRecord.__table__,
        CurrentTaxonomyAliasRecord.__table__,
        CurrentJobSkillMention.__table__,
        CurrentJobSkillAssignment.__table__,
        CurrentSkillCandidate.__table__,
        EnrichmentRun.__table__,
        EnrichmentRunItem.__table__,
        AppRuntimeSettings.__table__,
        *SOURCE_CLASSIFICATION_TABLES,
        *OFFERTODAY_COVERAGE_TABLES,
        *LINKEDIN_COVERAGE_TABLES,
        *SOCIAL_HIRING_TABLES,
        ScrapeSchedule.__table__,
        CrawlJob.__table__,
        CrawlDispatchPlan.__table__,
        CrawlDispatchPlanTarget.__table__,
        CrawlDispatchPlanTargetRow.__table__,
    )
    Base.metadata.create_all(engine, tables=tables)
    SessionLocal = sessionmaker(bind=engine, autocommit=False, autoflush=False)
    db = SessionLocal()
    for code, label, sort_order in EMPLOYMENT_TYPE_SEEDS:
        db.add(EmploymentType(code=code, label=label, sort_order=sort_order))
    db.add(
        CurrentTaxonomyNodeRecord(
            taxonomy="skill",
            code="python",
            parent_code=None,
            level="skill",
            labels={"en": "Python"},
            sort_order=1,
            is_active=True,
            is_assignable=True,
        )
    )
    db.commit()
    return engine, SessionLocal, db


def _build_api_client(session_factory):
    app = FastAPI()
    app.include_router(settings_router)
    app.include_router(leads_router, prefix="/api")
    app.include_router(jobs_search_api.router, prefix="/api/jobs")
    app.include_router(offertoday_keyword_packs_router, prefix="/api")
    app.include_router(linkedin_keyword_packs_router, prefix="/api")

    def _override_db():
        session = session_factory()
        try:
            yield session
        finally:
            session.close()

    app.dependency_overrides[get_db] = _override_db
    return TestClient(app)


# ---------------------------------------------------------------------------
# 1. Task 2.1 — Dead Google CSE removal & cookieless discovery config
# ---------------------------------------------------------------------------


def test_task_2_1_google_cse_removed_and_discovery_keys_configured():
    assert not hasattr(Settings, "google_api_key")
    assert not hasattr(Settings, "google_cse_id")
    assert "google_api_key" not in Settings.model_fields
    assert "google_cse_id" not in Settings.model_fields

    cfg = Settings(
        _env_file=None,
        serper_api_key="",
        brave_search_api_key="",
        apify_api_token="",
        apify_linkedin_posts_actor_id="",
    )
    assert cfg.serper_api_key is None
    assert cfg.brave_search_api_key is None
    assert cfg.apify_api_token is None
    assert cfg.apify_linkedin_posts_actor_id is None
    assert cfg.linkedin_posts_discovery_provider == "serper"

    env_example = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    compose_yml = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for text_doc in (env_example, compose_yml):
        assert "GOOGLE_API_KEY" not in text_doc
        assert "GOOGLE_CSE_ID" not in text_doc
        assert "SERPER_API_KEY" in text_doc
        assert "BRAVE_SEARCH_API_KEY" in text_doc
        assert "APIFY_API_TOKEN" in text_doc
        assert "LINKEDIN_POSTS_DISCOVERY_PROVIDER" in text_doc


# ---------------------------------------------------------------------------
# 2. Task 2.2 — Alembic 0006 offline + online upgrade/downgrade & settings
# ---------------------------------------------------------------------------


def test_task_2_2_alembic_0006_offline_and_online_round_trip():
    # Offline SQL verification for 0005 -> 0006 and 0006 -> 0005
    up_buf = io.StringIO()
    up_cfg = build_alembic_config(
        database_url="postgresql://admin:dev_password@localhost:5432/jobsdb",
        output_buffer=up_buf,
    )
    command.upgrade(up_cfg, "0005_ai_batch_and_prefect:0006_linkedin_social_leads", sql=True)
    up_sql = up_buf.getvalue()
    for table_name in (
        "social_hiring_posts",
        "social_hiring_leads",
        "social_post_job_evidence",
        "linkedin_keyword_entries",
        "linkedin_keyword_csv_reviews",
        "linkedin_keyword_mutation_logs",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table_name}" in up_sql
    assert "mutation_source" in up_sql
    assert "mutation_detail" in up_sql
    assert "auto_promote_high_confidence_leads" in up_sql

    down_buf = io.StringIO()
    down_cfg = build_alembic_config(
        database_url="postgresql://admin:dev_password@localhost:5432/jobsdb",
        output_buffer=down_buf,
    )
    command.downgrade(
        down_cfg,
        "0006_linkedin_social_leads:0005_ai_batch_and_prefect",
        sql=True,
    )
    down_sql = down_buf.getvalue()
    for table_name in (
        "social_hiring_posts",
        "social_hiring_leads",
        "social_post_job_evidence",
        "linkedin_keyword_entries",
        "linkedin_keyword_csv_reviews",
        "linkedin_keyword_mutation_logs",
    ):
        assert f"DROP TABLE IF EXISTS {table_name}" in down_sql
    assert "DROP COLUMN IF EXISTS auto_promote_high_confidence_leads" in down_sql
    assert "DROP COLUMN IF EXISTS mutation_source" in down_sql

    # Online SQLite upgrade -> downgrade -> re-upgrade
    engine = create_engine("sqlite:///:memory:")
    try:
        Base.metadata.create_all(
            engine,
            tables=(
                CompanyIndustry.__table__,
                CanonicalEmployer.__table__,
                Company.__table__,
                Job.__table__,
                AppRuntimeSettings.__table__,
                *SOURCE_CLASSIFICATION_TABLES,
                *OFFERTODAY_COVERAGE_TABLES,
            ),
        )
        with engine.connect() as conn:
            cfg = build_alembic_config(connection=conn)
            command.stamp(cfg, "0005_ai_batch_and_prefect")
            command.upgrade(cfg, "0006_linkedin_social_leads")

        tables_after_up = set(inspect(engine).get_table_names())
        assert {
            "social_hiring_posts",
            "social_hiring_leads",
            "social_post_job_evidence",
            "linkedin_keyword_entries",
            "linkedin_keyword_csv_reviews",
            "linkedin_keyword_mutation_logs",
        }.issubset(tables_after_up)

        with engine.connect() as conn:
            cfg = build_alembic_config(connection=conn)
            command.downgrade(cfg, "0005_ai_batch_and_prefect")

        tables_after_down = set(inspect(engine).get_table_names())
        for table_name in (
            "social_hiring_posts",
            "social_hiring_leads",
            "social_post_job_evidence",
            "linkedin_keyword_entries",
            "linkedin_keyword_csv_reviews",
            "linkedin_keyword_mutation_logs",
        ):
            assert table_name not in tables_after_down
        settings_cols_down = {
            c["name"] for c in inspect(engine).get_columns("app_runtime_settings")
        }
        assert "auto_promote_high_confidence_leads" not in settings_cols_down

        with engine.connect() as conn:
            cfg = build_alembic_config(connection=conn)
            command.upgrade(cfg, "0006_linkedin_social_leads")
        settings_cols_reup = {
            c["name"] for c in inspect(engine).get_columns("app_runtime_settings")
        }
        assert "auto_promote_high_confidence_leads" in settings_cols_reup
    finally:
        engine.dispose()


def test_task_2_2_auto_promote_setting_preserves_llm_fingerprint_and_proxy_policy_api(
    monkeypatch,
):
    engine, SessionLocal, db = _create_sqlite_session()
    try:
        monkeypatch.setattr(
            "app.api.settings.refresh_profile_snapshot",
            lambda scope, *_: {
                "scope": scope,
                "active_provider": "mock",
                "ready": True,
            },
        )
        service = AIRuntimeSettingsService(db)
        service.update_settings(
            {
                "llm_provider": "mock",
                "company_llm_provider": "mock",
            }
        )
        values_before = service._row_values(service.get_or_create())
        jobs_fp_before = service.build_config_fingerprint("jobs", values_before)
        companies_fp_before = service.build_config_fingerprint("companies", values_before)
        service.record_profile_test_result(
            "jobs",
            ok=True,
            configured_provider="mock",
            model="mock",
            latency_ms=5,
            config_fingerprint=jobs_fp_before,
            error_message=None,
        )
        db.commit()

        assert service.is_auto_promote_high_confidence_leads_enabled() is False
        assert service.get_profile_runtime_metadata("jobs").is_ready is True

        client = _build_api_client(SessionLocal)
        put_res = client.put(
            "/api/settings/ai",
            json={"auto_promote_high_confidence_leads": True},
        )
        assert put_res.status_code == 200
        body = put_res.json()
        assert body["persisted_config"]["auto_promote_high_confidence_leads"] is True
        assert body["effective_config"]["auto_promote_high_confidence_leads"] is True

        db.expire_all()
        values_after = service._row_values(service.get_or_create())
        assert service.build_config_fingerprint("jobs", values_after) == jobs_fp_before
        assert (
            service.build_config_fingerprint("companies", values_after)
            == companies_fp_before
        )
        assert service.get_profile_runtime_metadata("jobs").is_ready is True

        policy_res = client.get("/api/settings/proxy-policy")
        assert policy_res.status_code == 200
        policy = policy_res.json()
        assert policy["sources"]["linkedin"]["mode"] == "rotating_request"
        assert policy["sources"]["offertoday"]["mode"] == "direct_or_static_only"

        monkeypatch.setattr(
            "app.services.runtime_capabilities_service.SessionLocal",
            SessionLocal,
        )
        caps = build_runtime_capabilities()
        assert "proxy_policy" in caps
        assert caps["proxy_policy"]["sources"]["linkedin"]["mode"] == "rotating_request"
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 3. Task 2.3 — Cookieless Discovery, JSON-LD, Compliance & 429/999/authwall
# ---------------------------------------------------------------------------


def test_task_2_3_compliance_and_urn_extraction():
    discovery_src = (
        REPO_ROOT / "backend" / "app" / "leads" / "discovery.py"
    ).read_text(encoding="utf-8")
    for forbidden in ("curl_cffi", "patchright", "scrapling", "li_at"):
        assert forbidden not in discovery_src

    assert (
        extract_activity_urn("urn:li:activity:7198765432109876543")
        == "urn:li:activity:7198765432109876543"
    )
    assert (
        extract_activity_urn(
            "https://www.linkedin.com/posts/jane-doe_hiring-python-activity-7198765432109876543-XyZ1"
        )
        == "urn:li:activity:7198765432109876543"
    )
    assert (
        extract_activity_urn(
            "https://www.linkedin.com/feed/update/urn%3Ali%3Aactivity%3A7198765432109876543/"
        )
        == "urn:li:activity:7198765432109876543"
    )
    assert extract_activity_urn("https://example.com/no-post") is None

    assert is_linkedin_post_blocked(429, "https://linkedin.com/posts/x", "") == (
        True,
        "http_429",
    )
    assert is_linkedin_post_blocked(999, "https://linkedin.com/posts/x", "") == (
        True,
        "http_999",
    )
    assert is_linkedin_post_blocked(
        200, "https://www.linkedin.com/authwall?trk=gf", ""
    ) == (True, "authwall")
    assert is_linkedin_post_blocked(
        200, "https://www.linkedin.com/posts/x", "<html>Join LinkedIn to view</html>"
    ) == (True, "authwall")


@pytest.mark.asyncio
async def test_task_2_3_serper_brave_and_apify_cookieless_discovery():
    public_post_html = """
    <html><head>
      <script type="application/ld+json">
      {
        "@context": "https://schema.org",
        "@type": "SocialMediaPosting",
        "url": "https://www.linkedin.com/posts/alice_hiring-activity-7200000000000000001-AbCd",
        "articleBody": "We are hiring 2 Python engineers in Hong Kong! DM me or email cv@acme.hk",
        "datePublished": "2026-11-28T09:00:00Z",
        "image": ["https://cdn.example.com/jd-poster.png"],
        "author": {
          "@type": "Person",
          "name": "Alice Wong",
          "jobTitle": "VP of Engineering at Acme HK",
          "url": "https://www.linkedin.com/in/alice-wong"
        }
      }
      </script>
    </head><body></body></html>
    """
    parsed = parse_linkedin_post_json_ld(public_post_html)
    assert parsed["author_name"] == "Alice Wong"
    assert parsed["author_headline"] == "VP of Engineering at Acme HK"
    assert parsed["author_profile_url"] == "https://www.linkedin.com/in/alice-wong"
    assert parsed["image_urls"] == ["https://cdn.example.com/jd-poster.png"]

    # Serper SERP returns 2 hits with duplicate URN + 1 hit that returns 999
    def _serp_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("X-API-KEY") == "test-serper-key"
        return httpx.Response(
            200,
            json={
                "organic": [
                    {
                        "link": "https://www.linkedin.com/posts/alice_hiring-activity-7200000000000000001-AbCd",
                        "snippet": "Fallback snippet 1",
                    },
                    {
                        "link": "https://www.linkedin.com/feed/update/urn:li:activity:7200000000000000001/",
                        "snippet": "Duplicate URN hit",
                    },
                    {
                        "link": "https://www.linkedin.com/posts/bob_hiring-activity-7200000000000000002-EfGh",
                        "snippet": "Hiring Senior Go Engineer in Singapore!",
                    },
                ]
            },
        )

    def _post_handler(request: httpx.Request) -> httpx.Response:
        if "7200000000000000001" in str(request.url):
            return httpx.Response(200, text=public_post_html)
        return httpx.Response(999, text="Request denied")

    health_service = InMemoryProxyHealthService()
    proxy_runtime = SourceProxyRuntime(
        source_site="linkedin",
        mode="rotating_request",
        provider=StaticProxyProvider(
            proxy_url="http://user:pass@proxy.example.com:8000"
        ),
        health_service=health_service,
        enabled=True,
    )

    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(_serp_handler)) as serp_client,
        httpx.AsyncClient(transport=httpx.MockTransport(_post_handler)) as post_client,
    ):
        provider = SerperBraveSerpProvider(
            provider="serper",
            serper_api_key="test-serper-key",
            proxy_runtime=proxy_runtime,
            serp_client=serp_client,
            post_http_client=post_client,
        )
        posts = await provider.discover(['"hiring" AND ("Hong Kong" OR "Singapore") AND "Python"'])

    assert len(posts) == 2
    assert posts[0].activity_urn == "urn:li:activity:7200000000000000001"
    assert posts[0].author_name == "Alice Wong"
    assert posts[0].image_urls == ["https://cdn.example.com/jd-poster.png"]
    assert posts[1].activity_urn == "urn:li:activity:7200000000000000002"
    assert posts[1].raw_payload["hydration_blocked_reason"] == "http_999"
    assert posts[1].raw_payload["hydration_mode"] == "serp_snippet_fallback"
    assert posts[1].raw_text == "Hiring Senior Go Engineer in Singapore!"
    assert proxy_runtime.metrics_snapshot()["proxy_requests_http_fail"] == 1

    # Apify cookieless provider
    def _apify_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Authorization") == "Bearer test-apify-token"
        return httpx.Response(
            200,
            json=[
                {
                    "urn": "urn:li:activity:7300000000000000001",
                    "url": "https://www.linkedin.com/posts/carol_activity-7300000000000000001-Zz",
                    "text": "Hiring ML Engineer in SG",
                    "author": {
                        "name": "Carol Tan",
                        "headline": "Head of AI",
                        "profileUrl": "https://www.linkedin.com/in/carol-tan",
                    },
                    "images": ["https://cdn.example.com/ml-poster.jpg"],
                },
                {
                    "urn": "urn:li:activity:7300000000000000001",
                    "text": "Duplicate item",
                },
            ],
        )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_apify_handler)
    ) as apify_client:
        apify = ApifyCookielessPostsProvider(
            api_token="test-apify-token",
            http_client=apify_client,
        )
        apify_posts = await apify.discover(["ML Engineer Singapore"])
    assert len(apify_posts) == 1
    assert apify_posts[0].author_name == "Carol Tan"
    assert apify_posts[0].image_urls == ["https://cdn.example.com/ml-poster.jpg"]


# ---------------------------------------------------------------------------
# 4. Task 2.4 — 3-Stage Triage: Noise Drop, Outbound Routing, Multi-Role, Auto-Promote
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_task_2_4_triage_noise_rejection_outbound_routing_and_multi_role():
    engine, _sf, db = _create_sqlite_session()
    try:
        assert is_deterministic_job_seeker_post(
            "#OpenToWork looking for backend roles in Hong Kong"
        )[0]
        assert extract_outbound_job_urls(
            "Apply here https://hk.jobsdb.com/job/12345 and https://sg.jobstreet.com/job/98765"
        ) == [
            {
                "source_site": "jobsdb",
                "source_job_id": "12345",
                "url": "https://hk.jobsdb.com/job/12345",
            },
            {
                "source_site": "jobstreet_sg",
                "source_job_id": "98765",
                "url": "https://sg.jobstreet.com/job/98765",
            },
        ]

        routed_batches: list[list[dict[str, str]]] = []
        llm_calls: list[str] = []

        class _FakeIntentClient:
            async def generate_json(self, prompt: str):
                llm_calls.append(f"intent:{prompt[:40]}")
                if "celebrating" in prompt.lower():
                    return {
                        "is_hiring_post": False,
                        "is_job_seeker": False,
                        "confidence": 0.95,
                        "reason": "celebration_chatter",
                    }
                return {
                    "is_hiring_post": True,
                    "is_job_seeker": False,
                    "confidence": 0.96,
                    "reason": "direct_hiring_announcement",
                }

        class _FakeExtractionClient:
            async def generate_json(self, prompt: str):
                llm_calls.append("extract")
                assert "https://cdn.example.com/jd-3roles.png" in prompt
                assert "OCR: Role 3 Staff SRE" in prompt
                return {
                    "application_cta": "DM me or email cv@acme.hk",
                    "vacancies": [
                        {
                            "title": "Senior Python Engineer",
                            "company_name": "Acme HK",
                            "location": "Central, Hong Kong",
                            "country_code": "HK",
                            "description": "Build FastAPI services in Python.",
                            "salary_range": "HK$60,000 - HK$80,000 / month",
                            "salary_min": 60000,
                            "salary_max": 80000,
                            "salary_currency": "HKD",
                            "employment_type_codes": ["full_time"],
                            "experience_min_years": 4,
                            "experience_max_years": 7,
                            "confidence": 0.92,
                        },
                        {
                            "title": "Frontend React Engineer",
                            "company_name": "Acme HK",
                            "location": "Hong Kong",
                            "country_code": "HK",
                            "description": "TypeScript + React 19 UI work.",
                            "employment_type_codes": ["full_time"],
                            "confidence": 0.88,
                        },
                        {
                            "title": "Staff SRE",
                            "company_name": "Acme HK",
                            "location": "Hong Kong",
                            "country_code": "HK",
                            "description": "Extracted from attached JD poster image.",
                            "employment_type_codes": ["full_time"],
                            "confidence": 0.86,
                        },
                    ],
                }

        service = SocialHiringTriageService(
            db,
            intent_client=_FakeIntentClient(),
            extraction_client=_FakeExtractionClient(),
            outbound_router=lambda urls, _session: routed_batches.append(urls) or {"queued": len(urls)},
            image_ocr_fn=lambda urls: "OCR: Role 3 Staff SRE" if urls else "",
        )

        posts = service.ingest_discovered_posts(
            [
                DiscoveredSocialPost(
                    activity_urn="urn:li:activity:1001",
                    provider="serper",
                    post_url="https://www.linkedin.com/posts/seeker-activity-1001",
                    raw_text="#OpenToWork looking for backend roles in HK",
                ),
                DiscoveredSocialPost(
                    activity_urn="urn:li:activity:1002",
                    provider="serper",
                    post_url="https://www.linkedin.com/posts/out-activity-1002",
                    raw_text="We are hiring! Apply directly: https://hk.jobsdb.com/job/12345",
                ),
                DiscoveredSocialPost(
                    activity_urn="urn:li:activity:1003",
                    provider="serper",
                    post_url="https://www.linkedin.com/posts/manager-activity-1003",
                    author_name="Alice Wong",
                    author_headline="VP Engineering @ Acme HK",
                    author_profile_url="https://www.linkedin.com/in/alice-wong",
                    raw_text="Hiring 3 open Hong Kong roles! See attached JD poster. DM me or email cv@acme.hk",
                    image_urls=["https://cdn.example.com/jd-3roles.png"],
                ),
                # Duplicate URN should be ignored cleanly
                DiscoveredSocialPost(
                    activity_urn="urn:li:activity:1003",
                    provider="serper",
                    post_url="https://www.linkedin.com/posts/manager-activity-1003",
                    raw_text="duplicate",
                ),
            ]
        )
        assert len(posts) == 3

        # 1) #OpenToWork dropped deterministically with zero LLM calls
        res1 = await service.triage_post(posts[0].id)
        assert res1["triage_status"] == "dismissed_non_hiring"
        assert res1["leads_created"] == 0
        assert llm_calls == []

        # 2) Outbound JobsDB URL routed cleanly without duplicating an unstructured lead
        res2 = await service.triage_post(posts[1].id)
        assert res2["triage_status"] == "routed_outbound"
        assert res2["leads_created"] == 0
        assert len(routed_batches) == 1
        assert routed_batches[0][0]["source_site"] == "jobsdb"
        assert routed_batches[0][0]["source_job_id"] == "12345"

        # 3) Multi-role extraction creates 3 pending_review leads & ZERO direct Job rows
        res3 = await service.triage_post(posts[2].id)
        assert res3["triage_status"] == "extracted"
        assert res3["leads_created"] == 3
        assert res3["auto_promoted_count"] == 0
        assert db.query(Job).count() == 0

        leads = (
            db.query(SocialHiringLead)
            .filter(SocialHiringLead.post_id == posts[2].id)
            .order_by(SocialHiringLead.role_index.asc())
            .all()
        )
        assert len(leads) == 3
        assert [lead.status for lead in leads] == [
            "pending_review",
            "pending_review",
            "pending_review",
        ]
        assert [lead.title for lead in leads] == [
            "Senior Python Engineer",
            "Frontend React Engineer",
            "Staff SRE",
        ]
        assert all(lead.application_cta == "DM me or email cv@acme.hk" for lead in leads)
    finally:
        db.close()
        engine.dispose()


@pytest.mark.asyncio
async def test_task_2_4_opt_in_auto_promote_only_direct_high_confidence_and_prefect_flow():
    engine, SessionLocal, db = _create_sqlite_session()
    try:
        direct_emp = CanonicalEmployer(
            canonical_name="Direct Corp HK",
            normalized_key="direct corp hk",
            employer_kind="direct",
        )
        agency_emp = CanonicalEmployer(
            canonical_name="Elite Staffing Agency",
            normalized_key="elite staffing agency",
            employer_kind="agency",
        )
        db.add_all([direct_emp, agency_emp])
        db.flush()
        db.add_all(
            [
                Company(
                    company_id="jobsdb:direct-1",
                    source_site="jobsdb",
                    source_company_id="direct-1",
                    name="Direct Corp HK",
                    canonical_employer_id=direct_emp.id,
                ),
                Company(
                    company_id="jobsdb:agency-1",
                    source_site="jobsdb",
                    source_company_id="agency-1",
                    name="Elite Staffing Agency",
                    canonical_employer_id=agency_emp.id,
                ),
            ]
        )
        db.commit()

        class _StaticIntent:
            async def generate_json(self, _prompt: str):
                return {"is_hiring_post": True, "is_job_seeker": False, "confidence": 0.99, "reason": "hiring"}

        class _MultiEmployerExtract:
            async def generate_json(self, prompt: str):
                if "Direct Corp HK" in prompt and "lowconf" not in prompt:
                    return {
                        "application_cta": "Email direct@directcorp.hk",
                        "vacancies": [
                            {
                                "title": "Principal Backend Engineer",
                                "company_name": "Direct Corp HK",
                                "location": "Hong Kong",
                                "country_code": "HK",
                                "description": "Direct employer role.",
                                "confidence": 0.94,
                            }
                        ],
                    }
                if "lowconf" in prompt:
                    return {
                        "vacancies": [
                            {
                                "title": "Junior Dev",
                                "company_name": "Direct Corp HK",
                                "location": "Hong Kong",
                                "country_code": "HK",
                                "description": "Lower confidence.",
                                "confidence": 0.85,
                            }
                        ],
                    }
                if "Elite Staffing Agency" in prompt:
                    return {
                        "vacancies": [
                            {
                                "title": "Senior Backend (Client)",
                                "company_name": "Elite Staffing Agency",
                                "location": "Singapore",
                                "country_code": "SG",
                                "description": "Agency role.",
                                "confidence": 0.95,
                            }
                        ],
                    }
                return {
                    "vacancies": [
                        {
                            "title": "Stealth Startup Engineer",
                            "company_name": "Brand New Unknown Startup",
                            "location": "Hong Kong",
                            "country_code": "HK",
                            "description": "Unmatched employer.",
                            "confidence": 0.96,
                        }
                    ],
                }

        class _FakeProvider:
            provider_name = "serper"

            async def discover(self, _queries, *, limit_per_query=20):
                return [
                    DiscoveredSocialPost(
                        activity_urn="urn:li:activity:2001",
                        provider="serper",
                        post_url="https://www.linkedin.com/posts/d1-activity-2001",
                        author_name="Direct HM",
                        raw_text="Direct Corp HK is hiring Principal Backend Engineer",
                    ),
                    DiscoveredSocialPost(
                        activity_urn="urn:li:activity:2002",
                        provider="serper",
                        post_url="https://www.linkedin.com/posts/a1-activity-2002",
                        author_name="Agency Recruiter",
                        raw_text="Elite Staffing Agency hiring for client",
                    ),
                    DiscoveredSocialPost(
                        activity_urn="urn:li:activity:2003",
                        provider="serper",
                        post_url="https://www.linkedin.com/posts/u1-activity-2003",
                        author_name="Founder",
                        raw_text="Brand New Unknown Startup hiring",
                    ),
                    DiscoveredSocialPost(
                        activity_urn="urn:li:activity:2004",
                        provider="serper",
                        post_url="https://www.linkedin.com/posts/d2-activity-2004",
                        author_name="Direct HM",
                        raw_text="Direct Corp HK lowconf junior dev",
                    ),
                ]

        # Enable opt-in auto-promote setting
        AIRuntimeSettingsService(db).update_settings(
            {"auto_promote_high_confidence_leads": True}
        )
        db.commit()

        # Run Prefect flow body directly (avoids spawning ephemeral Prefect server in unit tests)
        assert callable(getattr(linkedin_hiring_posts_triage_flow, "fn", None))
        summary = await linkedin_hiring_posts_triage_flow.fn(
            queries=['"hiring" AND "Python"'],
            provider=_FakeProvider(),
            session_factory=SessionLocal,
            intent_client=_StaticIntent(),
            extraction_client=_MultiEmployerExtract(),
        )
        assert summary["posts_processed"] == 4
        assert summary["leads_created"] == 4
        assert summary["auto_promoted_count"] == 1

        db.expire_all()
        leads_by_title = {
            lead.title: lead for lead in db.query(SocialHiringLead).all()
        }
        assert leads_by_title["Principal Backend Engineer"].status == "promoted"
        assert leads_by_title["Principal Backend Engineer"].auto_promoted is True
        assert leads_by_title["Principal Backend Engineer"].promoted_job_id is not None

        # Agency (0.95), Unknown employer (0.96), and low-confidence direct (0.85) MUST wait!
        assert leads_by_title["Senior Backend (Client)"].status == "pending_review"
        assert leads_by_title["Stealth Startup Engineer"].status == "pending_review"
        assert leads_by_title["Junior Dev"].status == "pending_review"

        promoted_job = db.get(
            Job, leads_by_title["Principal Backend Engineer"].promoted_job_id
        )
        assert promoted_job is not None
        assert promoted_job.source_site == SOCIAL_POST_ORIGIN
        evidence = db.get(SocialPostJobEvidence, promoted_job.id)
        assert evidence is not None
        assert evidence.operator_authored_fields == []
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 5. Task 2.5 — Selective Fact Locking, Enrichment, Detail, Search, Meili & Lead API
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_task_2_5_lead_promote_selective_locking_enrichment_detail_meilisearch_and_dismiss(
    monkeypatch,
):
    engine, SessionLocal, db = _create_sqlite_session()
    try:
        sync_transactions = []

        def observe_sync(session, job_id):
            sync_transactions.append((str(job_id), session.in_transaction()))
            return False

        monkeypatch.setattr("app.leads.promotion_service.sync_job_id_best_effort", observe_sync)
        monkeypatch.setattr(
            "app.services.ai_enrichment_service.sync_job_id_best_effort",
            lambda _db, _job_id: False,
        )

        post = SocialHiringPost(
            activity_urn="urn:li:activity:3001",
            provider="serper",
            post_url="https://www.linkedin.com/posts/hiring-activity-3001",
            author_name="Grace Lau",
            author_headline="Engineering Director at Harbour Tech",
            author_profile_url="https://www.linkedin.com/in/grace-lau",
            raw_text="Hiring Python Platform Engineer in HK. 5+ years experience. Annual HK$720,000 - HK$960,000. Email jobs@harbourtech.hk",
            triage_status="extracted",
        )
        db.add(post)
        db.flush()

        lead_a = SocialHiringLead(
            post_id=post.id,
            role_index=0,
            status="pending_review",
            confidence=0.91,
            title="Python Platform Engineer",
            company_name="Harbour Tech",
            location="Central, Hong Kong",
            country_code="HK",
            description="Build distributed FastAPI and Python services in Hong Kong.",
            salary_range="HK$720,000 - HK$960,000 per annum",
            salary_min=720000,
            salary_max=960000,
            salary_currency="HKD",
            employment_type_codes=["full_time"],
            experience_min_years=3,
            experience_max_years=None,
            application_cta="Email jobs@harbourtech.hk",
        )
        lead_b = SocialHiringLead(
            post_id=post.id,
            role_index=1,
            status="pending_review",
            confidence=0.72,
            title="Noise Role To Dismiss",
            company_name="Harbour Tech",
            country_code="HK",
        )
        db.add_all([lead_a, lead_b])
        db.commit()

        client = _build_api_client(SessionLocal)

        # GET /api/leads
        list_res = client.get("/api/leads", params={"status": "pending_review"})
        assert list_res.status_code == 200
        list_body = list_res.json()
        assert list_body["total"] == 2
        assert list_body["counts_by_status"]["pending_review"] == 2
        assert list_body["auto_promote_high_confidence_leads"] is False

        # Promote lead_a editing ONLY title (untouched experience/description/salary stay enrichable!)
        promote_res = client.post(
            f"/api/leads/{lead_a.id}/promote",
            json={"title": "Staff Python Platform Engineer"},
        )
        assert promote_res.status_code == 200
        promoted = promote_res.json()
        assert sync_transactions == [(promoted["job"]["id"], False)]
        assert promoted["already_promoted"] is False
        assert promoted["operator_authored_fields"] == ["title"]
        assert promoted["job"]["origin"] == "social_post"
        assert promoted["job"]["manual_editable"] is False
        assert promoted["job"]["title"] == "Staff Python Platform Engineer"
        assert promoted["job"]["normalized_monthly_salary_min"] == 60000
        assert promoted["job"]["normalized_monthly_salary_max"] == 80000
        assert promoted["job"]["effective_salary_currency"] == "HKD"
        assert promoted["job"]["original_job_url"] == post.post_url
        assert promoted["job"]["hiring_contact_evidence"] == {
            "author_name": "Grace Lau",
            "author_headline": "Engineering Director at Harbour Tech",
            "author_profile_url": "https://www.linkedin.com/in/grace-lau",
            "post_url": post.post_url,
            "application_cta": "Email jobs@harbourtech.hk",
        }
        assert [et["code"] for et in promoted["job"]["employment_types"]] == ["full_time"]

        # Idempotent second promote returns same job
        promote_again = client.post(f"/api/leads/{lead_a.id}/promote", json={})
        assert promote_again.status_code == 200
        assert promote_again.json()["already_promoted"] is True
        assert promote_again.json()["job"]["id"] == promoted["job"]["id"]

        job_id = uuid.UUID(promoted["job"]["id"])
        job = db.get(Job, job_id)
        assert job is not None
        assert job.source_site == SOCIAL_POST_ORIGIN
        assert job.job_id == f"social_post:{lead_a.id}"

        # JobEnrichmentEvidence inspects social_post cleanly
        inspection = JobEnrichmentEvidence(db).inspect(job)
        assert inspection.supported is True
        assert inspection.enrichment_input is not None
        assert inspection.enrichment_input.origin == SOCIAL_POST_ORIGIN
        assert inspection.enrichment_input.operator_authored_fields == frozenset({"title"})

        # EnrichmentRunService recognizes promoted social_post job as actionable & pending
        run_svc = EnrichmentRunService(db)
        assert run_svc.count_pending_jobs() == 1

        # Enrich promoted social_post job: untouched experience & skills ARE enriched!
        enrichment_service = AIEnrichmentService()

        class _StubExtractor:
            async def extract_with_runtime(self, **_kwargs):
                return SimpleNamespace(
                    insight={
                        "summary": "Staff Python platform role building FastAPI services.",
                        "skills": [
                            {
                                "name": "Python",
                                "disposition": "match_existing",
                                "existing_skill": "python",
                            }
                        ],
                        "experience": {
                            "experience_level": "senior_level",
                            "experience_min_years": 5,
                            "experience_max_years": 8,
                            "summary": "5-8 years experience",
                            "evidence": ["5+ years experience"],
                        },
                        "confidence": 0.93,
                        "related_jobs": [],
                    },
                    runtime_status={"active_provider": "mock", "active_model": "mock-v1"},
                )

        enrichment_service.insight_extractor = _StubExtractor()
        enrich_result = await enrichment_service.enrich_job(job, db)
        assert enrich_result["status"] == "success"

        db.expire_all()
        job = db.get(Job, job_id)
        assert job is not None
        # Untouched fields WERE enriched because only "title" was operator-edited!
        assert job.experience_min_years == 5
        assert job.experience_max_years == 8
        assert job.social_post_evidence.enriched_evidence_hash == job.social_post_evidence.evidence_hash
        assert run_svc.count_pending_jobs() == 0

        # Detail view reflects current freshness & skills & contact evidence
        detail = compose_current_job_detail(db, job)
        assert detail.origin == "social_post"
        assert detail.manual_editable is False
        assert detail.job_intelligence_freshness == "current"
        assert detail.hiring_contact_evidence is not None
        assert detail.hiring_contact_evidence.author_name == "Grace Lau"
        assert "Python" in detail.skills

        # RelatedJobsService recognizes social_post snapshot without dropping it
        other_job = Job(
            job_id="jobsdb:999001",
            source_site="jobsdb",
            source_job_id="999001",
            company_id=job.company_id,
            title="Backend Engineer",
            description="Python backend",
            country_code="HK",
        )
        db.add(other_job)
        db.flush()
        RelatedJobsService(db).replace_snapshot(
            source_job_id=job.id,
            source_evidence_hash=job.social_post_evidence.evidence_hash,
            model_provenance={"provider": "mock"},
            selections=[{"job_id": str(other_job.id), "reason": "Shared Python stack"}],
        )
        db.commit()
        related = RelatedJobsService(db).recommend_for_job(job.id)
        assert related["result_source"] == "ai_ranked"
        assert len(related["recommendations"]) == 1

        # Meilisearch batch doc builder AND direct build_job_document index job_origin & contact evidence
        sync_service = MeilisearchSyncService(
            url="http://127.0.0.1:7700",
            api_key="test-key",
            embedding_backend="none",
        )
        batch_docs = sync_service.build_documents_for_rows(db, [(job, job.company)])
        assert len(batch_docs) == 1
        assert batch_docs[0]["source_site"] == "social_post"
        assert batch_docs[0]["job_origin"] == "social_post"
        assert batch_docs[0]["hiring_contact_evidence"]["author_name"] == "Grace Lau"
        assert (
            batch_docs[0]["hiring_contact_evidence"]["application_cta"]
            == "Email jobs@harbourtech.hk"
        )

        _ = job.social_post_evidence
        doc = build_job_document(job, company=job.company)
        assert doc["source_site"] == "social_post"
        assert doc["job_origin"] == "social_post"
        assert doc["hiring_contact_evidence"]["author_name"] == "Grace Lau"
        assert doc["hiring_contact_evidence"]["application_cta"] == "Email jobs@harbourtech.hk"

        # GET /api/jobs/search?source_site=social_post returns the promoted job
        search_res = client.get("/api/jobs/search", params={"source_site": "social_post"})
        assert search_res.status_code == 200
        search_body = search_res.json()
        assert search_body["total"] == 1
        assert search_body["jobs"][0]["source_site"] == "social_post"

        # Dismiss lead_b, then verify promoting dismissed lead returns 409
        dismiss_res = client.post(
            f"/api/leads/{lead_b.id}/dismiss",
            json={"reason": "Not relevant"},
        )
        assert dismiss_res.status_code == 200
        assert dismiss_res.json()["lead"]["status"] == "dismissed"

        promote_dismissed = client.post(f"/api/leads/{lead_b.id}/promote", json={})
        assert promote_dismissed.status_code == 409
    finally:
        db.close()
        engine.dispose()


@pytest.mark.asyncio
async def test_task_2_5_operator_edited_experience_is_locked_during_enrichment(monkeypatch):
    engine, _sf, db = _create_sqlite_session()
    try:
        monkeypatch.setattr(
            "app.leads.promotion_service.sync_job_id_best_effort",
            lambda _db, _job_id: False,
        )
        monkeypatch.setattr(
            "app.services.ai_enrichment_service.sync_job_id_best_effort",
            lambda _db, _job_id: False,
        )
        post = SocialHiringPost(
            activity_urn="urn:li:activity:3099",
            provider="serper",
            post_url="https://www.linkedin.com/posts/lock-activity-3099",
            author_name="Sam",
            raw_text="Hiring Data Engineer in SG",
            triage_status="extracted",
        )
        db.add(post)
        db.flush()
        lead = SocialHiringLead(
            post_id=post.id,
            role_index=0,
            status="pending_review",
            confidence=0.80,
            title="Data Engineer",
            company_name="SG Data Co",
            country_code="SG",
            description="Python ETL pipelines in Singapore.",
            experience_min_years=2,
            experience_max_years=None,
        )
        db.add(lead)
        db.commit()

        # Operator edits experience_min_years=6, leaves experience_max_years untouched
        promo = LeadPromotionService(db).promote(
            lead.id,
            overrides={"experience_min_years": 6},
        )
        assert promo.evidence.operator_authored_fields == ["experience_min_years"]

        enrichment_service = AIEnrichmentService()

        class _StubExtractor:
            async def extract_with_runtime(self, **_kwargs):
                return SimpleNamespace(
                    insight={
                        "summary": "Data engineer role.",
                        "skills": [
                            {
                                "name": "Python",
                                "disposition": "match_existing",
                                "existing_skill": "python",
                            }
                        ],
                        "experience": {
                            "experience_level": "senior_level",
                            "experience_min_years": 3,
                            "experience_max_years": 9,
                            "summary": "3-9 years",
                            "evidence": ["3+ years"],
                        },
                        "confidence": 0.90,
                        "related_jobs": [],
                    },
                    runtime_status={"active_provider": "mock", "active_model": "mock-v1"},
                )

        enrichment_service.insight_extractor = _StubExtractor()
        res = await enrichment_service.enrich_job(promo.job, db)
        assert res["status"] == "success"

        db.expire_all()
        reloaded = db.get(Job, promo.job.id)
        assert reloaded is not None
        # Operator-edited experience_min_years preserved (6), untouched max updated (9)
        assert reloaded.experience_min_years == 6
        assert reloaded.experience_max_years == 9
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 6. Stage 6 Task 3.2 — Inline Keyword Mutation Endpoints (OfferToday & LinkedIn)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source_site", "classification_id", "api_prefix", "log_model", "entry_model"),
    [
        (
            "offertoday",
            "offertoday:118000",
            "/api/offertoday-keyword-packs",
            OfferTodayKeywordMutationLog,
            OfferTodayKeywordEntry,
        ),
        (
            "linkedin",
            "linkedin:it",
            "/api/linkedin-keyword-packs",
            LinkedInKeywordMutationLog,
            LinkedInKeywordEntry,
        ),
    ],
)
def test_task_3_2_inline_keyword_mutations_audit_caps_csv_invalidation_and_frozen_plan(
    source_site,
    classification_id,
    api_prefix,
    log_model,
    entry_model,
):
    engine, SessionLocal, db = _create_sqlite_session()
    try:
        cls = SourceClassification(
            source_site=source_site,
            classification_id=classification_id,
            native_id=classification_id.split(":", 1)[1],
            label="Information Technology",
            depth=0,
            is_top_level=True,
            is_active=True,
            query_metadata={},
        )
        db.add(cls)
        db.flush()

        # Create a frozen CrawlDispatchPlan snapshot BEFORE inline edits (ADR-0011)
        now = utc_now()
        frozen_scope_snapshot = {
            "classification_ids": [classification_id],
            "query_targets": [
                {
                    "classification_id": classification_id,
                    "keyword": "Python",
                    "normalized_keyword": "python",
                }
            ],
        }
        plan = CrawlDispatchPlan(
            state="prepared",
            source_site=source_site,
            crawl_phase="listing",
            trigger_kind="one_off",
            authored_scope={"classification_ids": [classification_id]},
            resolved_scope=frozen_scope_snapshot,
            listing_settings={"max_pages": 2},
            detail_settings=None,
            readiness={"ready": True},
            detail_target_count=0,
            plan_fingerprint="a" * 64,
            confirmation_required=False,
            confirmation_token_hash=None,
            prepared_by="operator",
            prepared_at=now,
            expires_at=now + timedelta(minutes=15),
        )
        db.add(plan)
        db.commit()

        client = _build_api_client(SessionLocal)

        # 1. Create a valid CSV review first so we can verify inline edit invalidates it
        csv_body = (
            "classification_id,classification_label,keyword,enabled,notes,"
            "last_new_job_ids,last_duplicate_rate,last_run_at\n"
            f"{classification_id},Information Technology,Rust,true,initial,,,\n"
        )
        preview_res = client.post(
            f"{api_prefix}/csv/preview",
            json={"csv_content": csv_body},
        )
        assert preview_res.status_code == 200
        preview_data = preview_res.json()
        assert preview_data["valid"] is True
        stale_token = preview_data["confirmation_token"]
        stale_hash = preview_data["csv_hash"]

        # 2. Inline POST /entries -> 201 + audit log (mutation_source='inline')
        create_res = client.post(
            f"{api_prefix}/entries",
            json={
                "classification_id": classification_id,
                "keyword": "  FastAPI  ",
                "enabled": True,
                "notes": "Core framework",
            },
        )
        assert create_res.status_code == 201
        created = create_res.json()
        assert created["action"] == "add"
        assert created["entry"]["keyword"] == "FastAPI"
        assert created["entry"]["normalized_keyword"] == "fastapi"
        assert len(created["mutation_hash"]) == 64
        entry_id = created["entry"]["id"]

        # Stale CSV review MUST now be rejected with 409 because catalog_fingerprint advanced!
        stale_confirm = client.post(
            f"{api_prefix}/csv/confirm",
            json={"confirmation_token": stale_token, "csv_hash": stale_hash},
        )
        assert stale_confirm.status_code == 409
        assert stale_confirm.json()["detail"]["code"] == "KEYWORD_CSV_REVIEW_STALE"

        # 3. Case/whitespace duplicate -> 409
        dup_res = client.post(
            f"{api_prefix}/entries",
            json={
                "classification_id": classification_id,
                "keyword": "fastapi",
                "enabled": True,
            },
        )
        assert dup_res.status_code == 409
        assert dup_res.json()["detail"]["code"] == "KEYWORD_DUPLICATE"

        # 4. Inline PATCH disable + notes update -> 200 + audit log
        patch_res = client.patch(
            f"{api_prefix}/entries/{entry_id}",
            json={"enabled": False, "notes": "Paused for tuning"},
        )
        assert patch_res.status_code == 200
        patched = patch_res.json()
        assert patched["action"] == "disable"
        assert patched["entry"]["enabled"] is False
        assert patched["entry"]["notes"] == "Paused for tuning"

        # 5. Enforce 150-enabled cap (422) on POST and PATCH
        for i in range(150):
            db.add(
                entry_model(
                    source_classification_id=cls.id,
                    keyword=f"term-{i:03d}",
                    normalized_keyword=f"term-{i:03d}",
                    enabled=True,
                    notes="",
                    created_by="seed",
                    updated_by="seed",
                )
            )
        db.commit()

        cap_post = client.post(
            f"{api_prefix}/entries",
            json={
                "classification_id": classification_id,
                "keyword": "overflow-keyword",
                "enabled": True,
            },
        )
        assert cap_post.status_code == 422
        assert cap_post.json()["detail"]["code"] == "ENABLED_LIMIT_EXCEEDED"

        cap_patch = client.patch(
            f"{api_prefix}/entries/{entry_id}",
            json={"enabled": True},
        )
        assert cap_patch.status_code == 422
        assert cap_patch.json()["detail"]["code"] == "ENABLED_LIMIT_EXCEEDED"

        # 6. Inline DELETE -> 200 + audit log; deleting missing ID -> 404
        del_res = client.delete(f"{api_prefix}/entries/{entry_id}")
        assert del_res.status_code == 200
        assert del_res.json()["action"] == "delete"
        assert del_res.json()["deleted_entry_id"] == entry_id

        missing_del = client.delete(f"{api_prefix}/entries/{uuid.uuid4()}")
        assert missing_del.status_code == 404

        # Verify mutation logs recorded all 3 inline mutations with 64-char hashes & details
        logs = (
            db.query(log_model)
            .order_by(log_model.created_at.asc(), log_model.id.asc())
            .all()
        )
        assert len(logs) == 3
        assert [log.mutation_source for log in logs] == ["inline", "inline", "inline"]
        assert [log.mutation_detail["action"] for log in logs] == [
            "add",
            "disable",
            "delete",
        ]
        assert all(len(log.csv_hash) == 64 for log in logs)

        # Verify frozen CrawlDispatchPlan snapshot was NEVER touched!
        db.expire_all()
        frozen_plan = db.get(CrawlDispatchPlan, plan.id)
        assert frozen_plan is not None
        assert frozen_plan.resolved_scope == frozen_scope_snapshot
        assert frozen_plan.plan_fingerprint == "a" * 64

        # Verify GET list and GET csv endpoints work cleanly for LinkedIn too
        list_res = client.get(api_prefix)
        assert list_res.status_code == 200
        assert list_res.json()["enabled_counts"][classification_id] == 150

        csv_res = client.get(f"{api_prefix}/csv")
        assert csv_res.status_code == 200
        assert "term-000" in csv_res.text
    finally:
        db.close()
        engine.dispose()


def test_lead_promotion_rolls_back_atomically_on_validation_and_db_errors(monkeypatch):
    engine, _sf, db = _create_sqlite_session()
    try:
        monkeypatch.setattr(
            "app.leads.promotion_service.sync_job_id_best_effort",
            lambda _db, _job_id: False,
        )
        post = SocialHiringPost(
            activity_urn="urn:li:activity:4001",
            provider="serper",
            post_url="https://www.linkedin.com/posts/atom-4001",
            author_name="Tester",
            raw_text="Hiring Python Dev",
            triage_status="extracted",
        )
        db.add(post)
        db.flush()
        lead = SocialHiringLead(
            post_id=post.id,
            role_index=0,
            status="pending_review",
            confidence=0.88,
            title="Original Title",
            company_name="Atom Corp",
            country_code="HK",
            description="Python role",
        )
        db.add(lead)
        db.commit()

        svc = LeadPromotionService(db)
        with pytest.raises(LeadPromotionError) as exc_info:
            svc.promote(
                lead.id,
                overrides={"title": "Mutated Title", "salary_min": 200, "salary_max": 100},
            )
        assert exc_info.value.code == "INVALID_SALARY_RANGE"
        assert not db.in_transaction()
        reloaded = db.get(SocialHiringLead, lead.id)
        assert reloaded is not None
        assert reloaded.title == "Original Title"
        assert reloaded.status == "pending_review"
        assert db.query(Job).count() == 0
        assert db.query(SocialPostJobEvidence).count() == 0

        # Simulate DB IntegrityError at commit time -> session rolls back cleanly
        orig_commit = db.commit

        def fail_commit():
            raise IntegrityError("INSERT INTO jobs", {}, Exception("forced"))

        monkeypatch.setattr(db, "commit", fail_commit)
        with pytest.raises(IntegrityError):
            svc.promote(lead.id, overrides={"title": "Commit Failure Title"})
        monkeypatch.setattr(db, "commit", orig_commit)

        assert not db.in_transaction()
        reloaded_after = db.get(SocialHiringLead, lead.id)
        assert reloaded_after is not None
        assert reloaded_after.title == "Original Title"
        assert reloaded_after.status == "pending_review"
        assert db.query(Job).count() == 0
        assert db.query(SocialPostJobEvidence).count() == 0
    finally:
        db.close()
        engine.dispose()


def test_lead_promotion_skips_soft_deleted_company_and_links_canonical_employer(monkeypatch):
    engine, _sf, db = _create_sqlite_session()
    try:
        monkeypatch.setattr(
            "app.leads.promotion_service.sync_job_id_best_effort",
            lambda _db, _job_id: False,
        )
        deleted_company = Company(
            company_id="social_post:acme hk",
            source_site="social_post",
            source_company_id="acme hk",
            name="Acme HK",
            is_deleted=True,
        )
        active_unlinked = Company(
            company_id="social_post:beta hk",
            source_site="social_post",
            source_company_id="beta hk",
            name="Beta HK",
            is_deleted=False,
            canonical_employer_id=None,
        )
        db.add_all([deleted_company, active_unlinked])
        db.flush()

        post = SocialHiringPost(
            activity_urn="urn:li:activity:4002",
            provider="serper",
            post_url="https://www.linkedin.com/posts/company-4002",
            author_name="HR",
            raw_text="Hiring engineers",
            triage_status="extracted",
        )
        db.add(post)
        db.flush()
        lead_acme = SocialHiringLead(
            post_id=post.id,
            role_index=0,
            status="pending_review",
            confidence=0.85,
            title="Backend Engineer",
            company_name="Acme HK",
            country_code="HK",
            description="Backend role",
        )
        lead_beta = SocialHiringLead(
            post_id=post.id,
            role_index=1,
            status="pending_review",
            confidence=0.85,
            title="Frontend Engineer",
            company_name="Beta HK",
            country_code="HK",
            description="Frontend role",
        )
        db.add_all([lead_acme, lead_beta])
        db.commit()

        svc = LeadPromotionService(db)
        res_acme = svc.promote(lead_acme.id)
        assert res_acme.job.company_id != deleted_company.id
        assert res_acme.job.company.is_deleted is False
        assert res_acme.job.company.canonical_employer_id is not None

        res_beta = svc.promote(lead_beta.id)
        assert res_beta.job.company_id == active_unlinked.id
        assert res_beta.job.company.canonical_employer_id is not None
        assert res_beta.lead.matched_canonical_employer_id == res_beta.job.company.canonical_employer_id
    finally:
        db.close()
        engine.dispose()


def test_triage_persist_vacancies_guards_already_extracted_and_auto_promote_db_error(
    monkeypatch,
):
    engine, _sf, db = _create_sqlite_session()
    try:
        monkeypatch.setattr(
            "app.leads.promotion_service.sync_job_id_best_effort",
            lambda _db, _job_id: False,
        )
        AIRuntimeSettingsService(db).update_settings(
            {"auto_promote_high_confidence_leads": True}
        )
        emp = CanonicalEmployer(
            canonical_name="Direct Auto Co",
            normalized_key="direct auto co",
            employer_kind="direct",
        )
        db.add(emp)
        db.flush()
        comp = Company(
            company_id="jobsdb:direct-auto",
            source_site="jobsdb",
            source_company_id="direct-auto",
            name="Direct Auto Co",
            canonical_employer_id=emp.id,
        )
        db.add(comp)
        post_extracted = SocialHiringPost(
            activity_urn="urn:li:activity:4003",
            provider="serper",
            post_url="https://www.linkedin.com/posts/already-4003",
            raw_text="Already extracted",
            triage_status="extracted",
        )
        post_pending = SocialHiringPost(
            activity_urn="urn:li:activity:4004",
            provider="serper",
            post_url="https://www.linkedin.com/posts/auto-4004",
            raw_text="Two direct roles",
            triage_status="pending",
        )
        db.add_all([post_extracted, post_pending])
        db.commit()

        triage_svc = SocialHiringTriageService(db)
        intent = HiringPostIntentOutput(is_hiring_post=True, confidence=0.95)
        extraction = HiringPostVacanciesOutput(
            vacancies=[
                ExtractedVacancyOutput(
                    title="Role One",
                    company_name="Direct Auto Co",
                    country_code="HK",
                    confidence=0.95,
                ),
                ExtractedVacancyOutput(
                    title="Role Two",
                    company_name="Direct Auto Co",
                    country_code="HK",
                    confidence=0.95,
                ),
            ]
        )

        # Already-extracted post is a no-op under lock
        dup_out = triage_svc._persist_vacancies(post_extracted.id, extraction, intent, [])
        assert dup_out["status"] == "already_extracted"
        assert dup_out["leads_created"] == 0
        assert db.query(SocialHiringLead).count() == 0

        # If first auto-promote hits IntegrityError, second eligible lead still auto-promotes
        orig_promote = LeadPromotionService.promote
        seen_calls = 0

        def flaky_promote(self, lead_id, **kwargs):
            nonlocal seen_calls
            seen_calls += 1
            if seen_calls == 1:
                raise IntegrityError("INSERT INTO jobs", {}, Exception("race"))
            return orig_promote(self, lead_id, **kwargs)

        monkeypatch.setattr(LeadPromotionService, "promote", flaky_promote)
        out = triage_svc._persist_vacancies(post_pending.id, extraction, intent, [])
        assert out["leads_created"] == 2
        assert out["auto_promoted_count"] == 1
        leads = {lead.title: lead for lead in db.query(SocialHiringLead).all()}
        assert leads["Role One"].status == "pending_review"
        assert leads["Role Two"].status == "promoted"
    finally:
        db.close()
        engine.dispose()
