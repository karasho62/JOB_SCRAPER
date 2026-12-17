"""Targeted audit-fix tests for Builder 1C: AI Gateway, Batch API, Employer AI, LinkedIn & Social Leads."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import uuid4

import httpx
import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.ai import gateway as gateway_mod
from app.ai.batch_adapter import (
    AnthropicBatchAdapter,
    GeminiBatchAdapter,
    MockBatchAdapter,
)
from app.ai.gateway import (
    GatewayLLMClient,
    GatewayModelConfig,
    LLMCapabilityError,
    _extract_responses_text,
    run_structured_output,
)
from app.ai.schemas import JobInsightOutput
from app.api import ai as ai_api
from app.api import leads as leads_api
from app.config import Settings, settings
from app.crawl_control.contracts import AuthoredCrawlScopeV1, ListingSettingsV1
from app.crawl_control.scope_service import CrawlScopeService
from app.data.company_industries import reconcile_company_industry_taxonomy
from app.database import Base, get_db
from app.leads.discovery import (
    ApifyCookielessPostsProvider,
    DiscoveredSocialPost,
    SerperBraveSerpProvider,
    extract_activity_urn,
    is_linkedin_post_blocked,
)
from app.leads.promotion_service import LeadPromotionError, LeadPromotionService, _strip_tz
from app.leads.triage_service import (
    SocialHiringTriageService,
    extract_outbound_job_urls,
    linkedin_hiring_posts_triage_flow,
)
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.company_enrichment_run import (
    CompanyEnrichmentRun,
    CompanyEnrichmentRunItem,
)
from app.models.crawl_job import CrawlJob
from app.models.crawl_job_listing import CrawlJobListing
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.linkedin_coverage import (
    LINKEDIN_COVERAGE_TABLES,
    LinkedInKeywordEntry,
)
from app.models.manual_job import ManualJobEvidence
from app.models.social_hiring import (
    SocialHiringLead,
    SocialHiringPost,
)
from app.models.source_classification import (
    SOURCE_CLASSIFICATION_TABLES,
    SourceClassification,
)
from app.models.source_job_attributes import EmploymentType
from app.schemas.job_intelligence import PendingSelectionScopeSchema
from app.scraper.manual_action import ManualActionRequiredError
from app.scraper.proxy_rotation import (
    InMemoryProxyHealthService,
    ProxyLease,
    ProxySelectionPolicy,
    RotatingGatewayProxyProvider,
    SourceProxyRuntime,
)
from app.security.secret_cipher import SecretCipher, is_encrypted
from app.services import runtime_capabilities_service
from app.services.ai_runtime_settings_service import (
    AIRuntimeSettingsService,
    EffectiveAIRuntimeSettings,
    ProfileRuntimeNotReadyError,
)
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.company_enrichment_service import CompanyEnrichmentService
from app.services.enrichment_run_service import EnrichmentRunService
from app.services.source_classification_registry import SourceClassificationRegistry
from app.source_classifications.adapters.linkedin import (
    LinkedInSourceClassificationAdapter,
)
from app.sources.linkedin.access import classify_linkedin_guest_response
from app.sources.linkedin.constants import GUEST_SEARCH_URL, LINKEDIN_GEO_IDS
from app.sources.linkedin.request import (
    LinkedInFetchResult,
    build_linkedin_search_params,
    fetch_linkedin_guest_html,
)
from app.workflows import enrichment_flows, linkedin_flows
from app.workflows.prefect_runtime import PrefectOrchestrator, PrefectTriggerResult


def _make_sqlite_engine(*tables):
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fk(dbapi_connection, _record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    if tables:
        Base.metadata.create_all(engine, tables=tables)
    else:
        sqlite_tables = [
            table
            for table in Base.metadata.sorted_tables
            if not any(
                "~" in str(constraint.sqltext)
                for constraint in table.constraints
                if hasattr(constraint, "sqltext")
            )
        ]
        Base.metadata.create_all(engine, tables=sqlite_tables)
    return engine, sessionmaker(bind=engine, expire_on_commit=False)


def _valid_job_insight_payload(summary: str = "Build distributed Python backends.") -> dict:
    return {
        "summary": summary,
        "skills": [
            {
                "name": "Python",
                "disposition": "unresolved",
                "evidence": "Python services",
            }
        ],
        "experience": {
            "experience_level": "senior_level",
            "experience_min_years": 5,
            "experience_max_years": 8,
            "summary": "5-8 years backend engineering",
            "evidence": ["5+ years Python"],
        },
        "related_jobs": [],
        "confidence": 0.9,
    }


# ---------------------------------------------------------------------------
# 1. Single-job enrich, social_post filter, batch validation & retry-failed
# ---------------------------------------------------------------------------


def test_single_job_enrich_request_and_dedicated_route_and_social_post_filter(monkeypatch):
    engine, factory = _make_sqlite_engine()
    try:
        # PendingSelectionScopeSchema accepts social_post & deduplicates job_ids
        jid_a = uuid4()
        jid_b = uuid4()
        scope = PendingSelectionScopeSchema(
            source_sites=["social_post", "manual"],
            job_ids=[jid_a, jid_a, jid_b],
        )
        assert scope.source_sites == ["social_post", "manual"]
        assert scope.job_ids == [jid_a, jid_b]
        assert scope.has_constraints is True
        svc_filters = scope.to_service_filters()
        assert svc_filters.job_ids == (str(jid_a), str(jid_b))
        assert svc_filters.has_constraints is True

        with factory() as db:
            company = Company(
                company_id="manual:acme",
                source_site="manual",
                source_company_id="acme",
                name="Acme",
            )
            db.add(company)
            db.flush()
            job_one = Job(
                job_id="manual:job-1",
                source_site="manual",
                source_job_id="job-1",
                company_id=company.id,
                title="Target Role",
                description="Python FastAPI role.",
            )
            job_two = Job(
                job_id="manual:job-2",
                source_site="manual",
                source_job_id="job-2",
                company_id=company.id,
                title="Other Role",
                description="Go backend role.",
            )
            db.add_all([job_one, job_two])
            db.flush()
            db.add_all(
                [
                    ManualJobEvidence(
                        job_id=job_one.id,
                        evidence_hash="a" * 64,
                        operator_authored_fields=["title"],
                    ),
                    ManualJobEvidence(
                        job_id=job_two.id,
                        evidence_hash="b" * 64,
                        operator_authored_fields=["title"],
                    ),
                ]
            )
            db.commit()
            job_one_id = job_one.id
            job_two_id = job_two.id

        mock_effective = EffectiveAIRuntimeSettings(
            llm_provider="gemini",
            ai_enrichment_run_concurrency=2,
            anthropic_api_key=None,
            anthropic_model=None,
            anthropic_base_url=None,
            gemini_api_key="gem-test",
            gemini_model="gemini-2.5-flash",
            custom_api_key=None,
            custom_model=None,
            custom_base_url=None,
            custom_api_format=None,
            zhipu_api_key=None,
        )
        monkeypatch.setattr(ai_api, "ensure_profile_runtime_ready", lambda _s: mock_effective)
        monkeypatch.setattr(
            PrefectOrchestrator,
            "trigger_job_enrichment_flow",
            lambda self, run_id, **_kw: PrefectTriggerResult(
                triggered=True, flow_run_id="flow-123"
            ),
        )

        app = FastAPI()
        app.include_router(ai_api.router)

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        # Explicit job_id works WITHOUT all_pending_acknowledged=True and targets ONLY job_one
        resp = client.post("/api/ai/enrich", json={"job_id": str(job_one_id)})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["status"] == "queued"
        assert body["total_items"] == 1
        with factory() as db:
            run = db.get(EnrichmentRun, body["run_id"])
            assert run is not None
            assert run.job_ids == [str(job_one_id)]
            # Mark terminal so active slot is free for dedicated single-job route test
            run.status = "completed"
            db.commit()

        # Dedicated POST /api/ai/jobs/{job_id}/enrich targets ONLY job_two
        single_resp = client.post(f"/api/ai/jobs/{job_two_id}/enrich", json={})
        assert single_resp.status_code == 200, single_resp.text
        assert single_resp.json()["total_items"] == 1
        assert single_resp.json()["job_id"] == str(job_two_id)

        # Missing job returns 404
        missing_resp = client.post(f"/api/ai/jobs/{uuid4()}/enrich", json={})
        assert missing_resp.status_code == 404
    finally:
        engine.dispose()


def test_request_run_execution_returns_trigger_bool_batch_409_and_retry_readiness(
    monkeypatch,
):
    engine, factory = _make_sqlite_engine()
    try:
        with factory() as db:
            company = Company(
                company_id="manual:beta",
                source_site="manual",
                source_company_id="beta",
                name="Beta",
            )
            db.add(company)
            db.flush()
            job = Job(
                job_id="manual:job-beta-1",
                source_site="manual",
                source_job_id="job-beta-1",
                company_id=company.id,
                title="Data Engineer",
                description="SQL and Python pipelines.",
            )
            db.add(job)
            db.flush()
            db.add(
                ManualJobEvidence(
                    job_id=job.id,
                    evidence_hash="c" * 64,
                    operator_authored_fields=[],
                )
            )
            db.commit()
            job_id = job.id

        zhipu_effective = EffectiveAIRuntimeSettings(
            llm_provider="zhipu",
            ai_enrichment_run_concurrency=2,
            anthropic_api_key=None,
            anthropic_model=None,
            anthropic_base_url=None,
            gemini_api_key=None,
            gemini_model=None,
            custom_api_key=None,
            custom_model=None,
            custom_base_url=None,
            custom_api_format=None,
            zhipu_api_key="zhipu-key",
        )
        gemini_effective = EffectiveAIRuntimeSettings(
            llm_provider="gemini",
            ai_enrichment_run_concurrency=2,
            anthropic_api_key=None,
            anthropic_model=None,
            anthropic_base_url=None,
            gemini_api_key="gem-key",
            gemini_model="gemini-2.5-flash",
            custom_api_key=None,
            custom_model=None,
            custom_base_url=None,
            custom_api_format=None,
            zhipu_api_key=None,
        )

        app = FastAPI()
        app.include_router(ai_api.router)

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        # Reject batch mode for zhipu on BOTH /api/ai/enrich and /api/ai/runs with HTTP 409
        monkeypatch.setattr(ai_api, "ensure_profile_runtime_ready", lambda _s: zhipu_effective)
        r1 = client.post(
            "/api/ai/enrich",
            json={"job_id": str(job_id), "execution_mode": "batch"},
        )
        assert r1.status_code == 409
        r2 = client.post(
            "/api/ai/runs",
            json={
                "filters": {"job_ids": [str(job_id)]},
                "execution_mode": "batch",
            },
        )
        assert r2.status_code == 409

        # When Prefect trigger fails (triggered=False), request_run_execution returns False
        monkeypatch.setattr(ai_api, "ensure_profile_runtime_ready", lambda _s: gemini_effective)
        monkeypatch.setattr(
            PrefectOrchestrator,
            "trigger_job_enrichment_flow",
            lambda self, run_id, **_kw: PrefectTriggerResult(
                triggered=False, reason="prefect_disabled"
            ),
        )
        r3 = client.post(
            "/api/ai/enrich",
            json={"job_id": str(job_id), "execution_mode": "batch"},
        )
        assert r3.status_code == 200
        assert r3.json()["status"] == "not_dispatched"
        original_run_id = r3.json()["run_id"]

        # Mark original batch run failed with 1 failed item
        with factory() as db:
            run = db.get(EnrichmentRun, original_run_id)
            run.status = "failed"
            run.pending_items = 0
            run.failed_items = 1
            for item in db.query(EnrichmentRunItem).filter_by(run_id=original_run_id).all():
                item.status = "failed"
                item.error_message = "boom"
            db.commit()

        # retry-failed enforces ensure_profile_runtime_ready (409 when not ready)
        def _not_ready(_scope):
            raise ProfileRuntimeNotReadyError("jobs", "not tested", code="profile_requires_test")

        monkeypatch.setattr(ai_api, "ensure_profile_runtime_ready", _not_ready)
        r_blocked = client.post(f"/api/ai/runs/{original_run_id}/retry-failed")
        assert r_blocked.status_code == 409

        # retry-failed forwards original.execution_mode ("batch")
        monkeypatch.setattr(ai_api, "ensure_profile_runtime_ready", lambda _s: gemini_effective)
        r_retry = client.post(f"/api/ai/runs/{original_run_id}/retry-failed")
        assert r_retry.status_code == 200, r_retry.text
        assert r_retry.json()["execution_mode"] == "batch"
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 2. 50% Batch API End-to-End (Gemini, Anthropic, Job & Company batch flows)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_gemini_batch_state_mapping_and_anthropic_nested_error_extraction():
    # Test BATCH_STATE_* keys and done=True fallback on non-terminal/missing state
    responses = [
        {"metadata": {"state": "BATCH_STATE_PENDING"}},
        {"metadata": {"state": "BATCH_STATE_SUCCEEDED"}, "dest": {"fileName": "files/out1"}},
        {"done": True, "metadata": {"state": "BATCH_STATE_RUNNING"}},
        {"done": True, "error": {"message": "Quota exceeded"}},
    ]
    idx = 0

    def handler(_req: httpx.Request) -> httpx.Response:
        nonlocal idx
        payload = responses[idx]
        idx += 1
        return httpx.Response(200, json=payload)

    gem = GeminiBatchAdapter(
        api_key="gem-key",
        http_client_factory=lambda: httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        ),
    )
    assert (await gem.poll_batch("batches/1")).status == "in_progress"
    s2 = await gem.poll_batch("batches/2")
    assert s2.status == "completed" and s2.results_uri == "files/out1"
    assert (await gem.poll_batch("batches/3")).status == "completed"
    assert (await gem.poll_batch("batches/4")).status == "failed"

    # Anthropic nested error.error.message extraction
    anth = AnthropicBatchAdapter(api_key="sk-ant")
    jsonl = (
        '{"custom_id":"job-1","result":{"type":"errored","error":{"type":"error",'
        '"error":{"type":"invalid_request_error","message":"Nested invalid request"}}}}\n'
        '{"custom_id":"job-2","result":{"type":"errored","error":{"message":"Flat err"}}}\n'
    )
    parsed = anth.parse_jsonl_results(jsonl)
    assert parsed[0].ok is False
    assert parsed[0].error_message == "Nested invalid request"
    assert parsed[1].ok is False
    assert parsed[1].error_message == "Flat err"


@pytest.mark.asyncio
async def test_job_batch_submit_poll_publish_missing_items_and_submission_failure_recovery(
    monkeypatch,
):
    engine, factory = _make_sqlite_engine()
    try:
        with factory() as db:
            company = Company(
                company_id="manual:batchco",
                source_site="manual",
                source_company_id="batchco",
                name="BatchCo",
            )
            db.add(company)
            db.flush()
            job_ok = Job(
                job_id="manual:batch-ok",
                source_site="manual",
                source_job_id="batch-ok",
                company_id=company.id,
                title="Senior Backend Engineer",
                description="Build Python FastAPI distributed services. 5+ years Python.",
            )
            job_missing = Job(
                job_id="manual:batch-missing",
                source_site="manual",
                source_job_id="batch-missing",
                company_id=company.id,
                title="Missing Result Role",
                description="Kubernetes platform role.",
            )
            db.add_all([job_ok, job_missing])
            db.flush()
            db.add_all(
                [
                    ManualJobEvidence(
                        job_id=job_ok.id,
                        evidence_hash="1" * 64,
                        operator_authored_fields=[],
                    ),
                    ManualJobEvidence(
                        job_id=job_missing.id,
                        evidence_hash="2" * 64,
                        operator_authored_fields=[],
                    ),
                ]
            )
            run = EnrichmentRun(
                id="run-batch-full-1",
                source_type="manual_pending",
                status="pending",
                execution_mode="batch",
                job_ids=[str(job_ok.id), str(job_missing.id)],
                total_items=2,
                pending_items=2,
            )
            db.add(run)
            db.add_all(
                [
                    EnrichmentRunItem(
                        run_id=run.id, job_id=job_ok.id, position=0, status="pending"
                    ),
                    EnrichmentRunItem(
                        run_id=run.id, job_id=job_missing.id, position=1, status="pending"
                    ),
                ]
            )
            db.commit()
            job_ok_id = job_ok.id
            job_missing_id = job_missing.id

        # Custom MockBatchAdapter that verifies shared_system_prompt AND omits job_missing on fetch
        captured_system_prompts: list[str | None] = []
        captured_output_types: list[type | None] = []

        class _PartialMockAdapter(MockBatchAdapter):
            async def submit_batch(self, items, *, shared_system_prompt=None, display_name=None):
                captured_system_prompts.append(shared_system_prompt)
                return await super().submit_batch(
                    items,
                    shared_system_prompt=shared_system_prompt,
                    display_name=display_name,
                )

            async def fetch_results(self, provider_batch_id, *, output_type=None, results_uri=None):
                captured_output_types.append(output_type)
                all_res = await super().fetch_results(
                    provider_batch_id,
                    output_type=output_type,
                    results_uri=results_uri,
                )
                return [r for r in all_res if r.custom_id == str(job_ok_id)]

        adapter = _PartialMockAdapter(
            responses={str(job_ok_id): _valid_job_insight_payload("Batch enriched summary.")}
        )
        synced: list[list[str]] = []
        monkeypatch.setattr(
            enrichment_flows,
            "sync_meilisearch_task",
            lambda job_ids, **_kw: synced.append(list(job_ids))
            or {"synced_count": len(job_ids), "job_ids": list(job_ids)},
        )
        monkeypatch.setattr(
            "app.services.ai_enrichment_service.sync_job_id_best_effort",
            lambda _db, _jid: True,
        )

        submit_res = await enrichment_flows.submit_job_batch_enrichment_task.fn(
            "run-batch-full-1",
            session_factory=factory,
            batch_adapter=adapter,
        )
        assert submit_res["submitted_items"] == 2
        assert captured_system_prompts[0] is not None
        assert "Skill Taxonomy Candidate Guidance" in captured_system_prompts[0]

        poll_res = await enrichment_flows.poll_batch_enrichment_runs_flow.fn(
            session_factory=factory,
            batch_adapter=adapter,
        )
        assert poll_res["settled_runs"] == ["run-batch-full-1"]
        assert captured_output_types == [JobInsightOutput]
        assert synced == [[str(job_ok_id)]]

        with factory() as db:
            settled_job = db.get(Job, job_ok_id)
            assert settled_job.ai_summary == "Batch enriched summary."
            assert settled_job.ai_enriched_at is not None
            assert settled_job.experience_level == "senior_level"
            assert settled_job.experience_min_years == 5
            ev = db.get(ManualJobEvidence, job_ok_id)
            assert ev.enriched_evidence_hash == ev.evidence_hash

            settled_run = db.get(EnrichmentRun, "run-batch-full-1")
            assert settled_run.status == "completed_with_failures"
            assert settled_run.completed_items == 1
            assert settled_run.failed_items == 1
            missing_item = (
                db.query(EnrichmentRunItem)
                .filter_by(run_id="run-batch-full-1", job_id=job_missing_id)
                .one()
            )
            assert missing_item.status == "failed"

        # Failure during submit_batch marks run failed (never wedges active slot!)
        with factory() as db:
            run2 = EnrichmentRun(
                id="run-batch-fail-submit",
                source_type="manual_pending",
                status="pending",
                execution_mode="batch",
                job_ids=[str(job_missing_id)],
                total_items=1,
                pending_items=1,
            )
            db.add(run2)
            db.add(
                EnrichmentRunItem(
                    run_id=run2.id, job_id=job_missing_id, position=0, status="pending"
                )
            )
            db.commit()

        class _ExplodingBatchAdapter(MockBatchAdapter):
            async def submit_batch(self, items, **_kw):
                raise RuntimeError("Upstream batch quota exceeded")

        with pytest.raises(RuntimeError, match="quota"):
            await enrichment_flows.submit_job_batch_enrichment_task.fn(
                "run-batch-fail-submit",
                session_factory=factory,
                batch_adapter=_ExplodingBatchAdapter(),
            )
        with factory() as db:
            failed_run = db.get(EnrichmentRun, "run-batch-fail-submit")
            assert failed_run.status == "failed"
            assert EnrichmentRunService(db).get_active_run() is None
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_company_batch_flow_and_poll_respect_operator_overrides_and_never_wedge(
    monkeypatch,
):
    engine, factory = _make_sqlite_engine(
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        CompanyEnrichmentRun.__table__,
        CompanyEnrichmentRunItem.__table__,
    )
    try:
        with engine.begin() as conn:
            reconcile_company_industry_taxonomy(conn)

        with factory() as db:
            employer = CanonicalEmployer(
                canonical_name="HSBC",
                normalized_key="hsbc",
                employer_kind="direct",
                employer_kind_override_by_operator=True,
                primary_industry_code=None,
                industry_override_by_operator=False,
            )
            db.add(employer)
            db.flush()
            comp_hk = Company(
                company_id="jobsdb:hsbc-hk",
                source_site="jobsdb",
                source_company_id="hsbc-hk",
                name="HSBC HK",
                canonical_employer_id=employer.id,
            )
            comp_sg = Company(
                company_id="jobstreet_sg:hsbc-sg",
                source_site="jobstreet_sg",
                source_company_id="hsbc-sg",
                name="HSBC SG",
                canonical_employer_id=employer.id,
            )
            db.add_all([comp_hk, comp_sg])
            db.commit()

            # Sibling deduplication: ONLY 1 item queued for both HK and SG HSBC rows!
            run_service = CompanyEnrichmentRunService(db)
            run = run_service.create_pending_run(
                mode="generate_missing",
                requested_limit=10,
                execution_mode="batch",
            )
            db.commit()
            assert run is not None
            assert run.total_items == 1
            assert run_service.list_run_items(run.id)[0].canonical_employer_id == employer.id
            run_id = run.id
            comp_hk_id, comp_sg_id, employer_id = comp_hk.id, comp_sg.id, employer.id

        adapter = MockBatchAdapter(
            responses={
                str(employer_id): {
                    "ai_description": "HSBC is a global banking and financial services group.",
                    "employer_kind": "agency",  # Must NOT override operator lock!
                    "primary_industry_code": "banking_retail_commercial",
                    "confidence": 0.94,
                }
            }
        )
        synced_cids: list[str] = []
        monkeypatch.setattr(
            "app.search.meilisearch_service.sync_company_jobs_best_effort",
            lambda _db, cid: synced_cids.append(str(cid)) or 1,
        )

        submit_res = await enrichment_flows.canonical_employer_enrichment_flow.fn(
            run_id,
            execution_mode="batch",
            session_factory=factory,
            batch_adapter=adapter,
        )
        assert submit_res["status"] == "running"
        assert submit_res["provider_batch_id"] is not None

        poll_res = await enrichment_flows.poll_batch_enrichment_runs_flow.fn(
            session_factory=factory,
            company_batch_adapter=adapter,
        )
        assert run_id in poll_res["settled_company_runs"]

        with factory() as db:
            settled_run = db.get(CompanyEnrichmentRun, run_id)
            assert settled_run.status == "completed"
            emp = db.get(CanonicalEmployer, employer_id)
            assert emp.ai_description == "HSBC is a global banking and financial services group."
            assert emp.employer_kind == "direct"  # Operator override preserved!
            assert emp.primary_industry_code == "banking_retail_commercial"
            assert db.get(Company, comp_hk_id).ai_description == emp.ai_description
            assert db.get(Company, comp_sg_id).ai_description == emp.ai_description
        assert {str(comp_hk_id), str(comp_sg_id)}.issubset(set(synced_cids))
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 3. CompanyEnrichmentRunService init-error safety & sibling mirroring commit
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_company_run_init_error_commits_failed_and_sibling_mirror_commits(monkeypatch):
    engine, factory = _make_sqlite_engine(
        AppRuntimeSettings.__table__,
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        CompanyEnrichmentRun.__table__,
        CompanyEnrichmentRunItem.__table__,
    )
    try:
        with factory() as db:
            employer = CanonicalEmployer(
                canonical_name="Mirrored Corp",
                normalized_key="mirrored corp",
                employer_kind="direct",
                ai_description="Already enriched global employer description.",
            )
            db.add(employer)
            db.flush()
            sibling = Company(
                company_id="linkedin:mirrored-1",
                source_site="linkedin",
                source_company_id="mirrored-1",
                name="Mirrored Corp HK",
                canonical_employer_id=employer.id,
                ai_description=None,
            )
            db.add(sibling)
            db.commit()
            sibling_id = sibling.id

        # Verify enrich_company_descriptions commits mirrored sibling and syncs Meilisearch
        synced: list[str] = []
        monkeypatch.setattr(
            "app.search.meilisearch_service.sync_company_jobs_best_effort",
            lambda _db, cid: synced.append(str(cid)) or 1,
        )
        with factory() as db:
            company_obj = db.get(Company, sibling_id)
            svc = CompanyEnrichmentService(llm=object())
            result = await svc.enrich_company_descriptions([company_obj], db, force=False)
            assert result["processed_count"] == 1
            assert result["companies"][0]["company_id"] == str(sibling_id)
        with factory() as db:
            reloaded = db.get(Company, sibling_id)
            assert reloaded.ai_description == "Already enriched global employer description."
        assert synced == [str(sibling_id)]

        # Verify CompanyEnrichmentService() init error inside execute_run commits status='failed'
        with factory() as db:
            comp2 = Company(
                company_id="jobsdb:init-fail",
                source_site="jobsdb",
                source_company_id="init-fail",
                name="Init Fail Corp",
            )
            db.add(comp2)
            db.commit()
            run_svc = CompanyEnrichmentRunService(db)
            run = run_svc.create_pending_run(mode="generate_missing", requested_limit=5)
            db.commit()
            run_id = run.id

        monkeypatch.setattr(
            "app.services.company_enrichment_service.get_llm_client",
            lambda _scope="companies": (_ for _ in ()).throw(
                RuntimeError("Companies profile not ready")
            ),
        )
        with factory() as db:
            failed = await CompanyEnrichmentRunService(db).execute_run(run_id)
            assert failed.status == "failed"
        with factory() as db:
            persisted = db.get(CompanyEnrichmentRun, run_id)
            assert persisted.status == "failed"
            assert CompanyEnrichmentRunService(db).get_active_run() is None
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 4. AI Gateway, Settings, SecretCipher & Config fixes
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_gateway_sse_empty_done_custom_provider_validator_clear_and_vision_blocks():
    # Empty response.output_text.done must NOT early-return before final completed text
    sse_stream = "\n".join(
        [
            'data: {"type": "response.output_text.done", "text": ""}',
            'data: {"type": "response.output_text.delta", "delta": "Hello "}',
            'data: {"type": "response.output_text.delta", "delta": "world"}',
            'data: {"type": "response.completed", "response": {"output": [{"type": "message", "content": [{"type": "output_text", "text": "Final answer"}]}]}}',
        ]
    )
    assert _extract_responses_text(sse_stream) == "Final answer"

    # GatewayLLMClient.from_config preserves provider='custom' for Anthropic-format custom endpoints
    custom_anth_cfg = GatewayModelConfig(
        provider="custom",
        model="claude-sonnet-4-5",
        litellm_model="anthropic/claude-sonnet-4-5",
        api_key="sk-custom",
        api_base="https://proxy.example.test",
        api_format="anthropic",
    )
    client = GatewayLLMClient.from_config(custom_anth_cfg)
    assert client.provider == "custom"
    assert client.api_format == "anthropic"

    # run_structured_output clears stale validator error AND attaches multimodal image_url blocks
    class _Out(BaseModel):
        value: str

    captured_messages: list[list[dict]] = []
    call_count = 0

    class _FakeGatewayClient:
        _error_provider_name = "gemini"

        async def complete_messages(self, messages, **_kw):
            nonlocal call_count
            call_count += 1
            captured_messages.append(messages)
            if call_count == 1:
                return '{"value": "bad"}'
            return "not-json-at-all"

    class _DomainErr(ValueError):
        pass

    def _validator(item: _Out):
        if item.value == "bad":
            raise _DomainErr("domain rejected")
        return item

    with pytest.raises(gateway_mod.LLMResponseFormatError):
        await run_structured_output(
            _Out,
            "Describe the poster",
            client=_FakeGatewayClient(),
            max_retries=1,
            image_urls=["https://cdn.example.com/poster.png"],
            validator=_validator,
        )
    # First attempt must carry multimodal image_url content block
    first_user = next(m for m in captured_messages[0] if m["role"] == "user")
    assert isinstance(first_user["content"], list)
    assert any(
        b.get("type") == "image_url"
        and b["image_url"]["url"] == "https://cdn.example.com/poster.png"
        for b in first_user["content"]
    )


def test_settings_scope_isolation_no_deadlock_auto_promote_none_and_cipher_strip(monkeypatch):
    # Config empty_str_to_none coerces gemini_api_key and zhipu_api_key
    cfg = Settings(gemini_api_key="", zhipu_api_key="", _env_file=None)
    assert cfg.gemini_api_key is None
    assert cfg.zhipu_api_key is None

    # SecretCipher strips surrounding whitespace before checking ENC_PREFIX
    key = Fernet.generate_key().decode("ascii")
    cipher = SecretCipher(key)
    enc = cipher.encrypt("sk-secret-whitespace")
    padded = f"  {enc}\n"
    assert is_encrypted(padded) is True
    assert cipher.decrypt(padded) == ("sk-secret-whitespace", False)

    # _validation_loc_for_field returns company-prefixed secret names for companies scope
    assert (
        AIRuntimeSettingsService._validation_loc_for_field("companies", "anthropic_api_key")
        == "company_anthropic_api_key"
    )
    assert (
        AIRuntimeSettingsService._validation_loc_for_field("jobs", "anthropic_api_key")
        == "anthropic_api_key"
    )

    engine, factory = _make_sqlite_engine(AppRuntimeSettings.__table__)
    try:
        key_v1 = Fernet.generate_key().decode("ascii")
        key_v2 = Fernet.generate_key().decode("ascii")
        monkeypatch.setattr(settings, "app_secret_key", key_v1)

        with factory() as db:
            svc = AIRuntimeSettingsService(db)
            svc.update_settings(
                {
                    "llm_provider": "gemini",
                    "gemini_api_key": "gem-jobs-1",
                    "gemini_model": "gemini-2.5-flash",
                    "company_llm_provider": "anthropic",
                    "company_anthropic_api_key": "sk-ant-comp-1",
                    "company_anthropic_model": "claude-sonnet-4-5",
                    "auto_promote_high_confidence_leads": True,
                }
            )
            fp_jobs = svc.build_config_fingerprint("jobs", svc._row_values(svc.get_or_create()))
            svc.record_profile_test_result(
                "jobs",
                ok=False,
                configured_provider="gemini",
                model="gemini-2.5-flash",
                latency_ms=10,
                config_fingerprint=fp_jobs,
                error_message="previous probe failure",
            )
            db.commit()

        # Rotate APP_SECRET_KEY so companies' key is now unreadable!
        monkeypatch.setattr(settings, "app_secret_key", key_v2)
        with factory() as db:
            svc = AIRuntimeSettingsService(db)
            # Updating ONLY jobs profile must NOT deadlock on unreadable companies secret!
            row = svc.update_settings(
                {
                    "gemini_api_key": "gem-jobs-v2",
                    "auto_promote_high_confidence_leads": None,  # Explicit None preserves True!
                }
            )
            db.commit()
            assert row.auto_promote_high_confidence_leads is True

            # Toggling auto_promote_high_confidence_leads does NOT reset jobs_last_test_status
            row.jobs_last_test_status = "failed"
            db.commit()
            row2 = svc.update_settings({"auto_promote_high_confidence_leads": False})
            db.commit()
            assert row2.auto_promote_high_confidence_leads is False
            assert row2.jobs_last_test_status == "failed"
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 5. LinkedIn Jobs, Scope Service, HITL CDP Resume, Leads & Runtime Capabilities
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_linkedin_pagination_offset_gt_0_no_false_quarantine_and_scope_service():
    # Clean cardless HTTP 200 at start_offset > 0 is NOT waf_challenge
    assert (
        classify_linkedin_guest_response(
            200, GUEST_SEARCH_URL, "<html><body></body></html>", kind="search", start_offset=25
        )
        is None
    )
    assert (
        classify_linkedin_guest_response(
            200, GUEST_SEARCH_URL, "<html><body></body></html>", kind="search", start_offset=0
        )
        is not None
    )

    health = InMemoryProxyHealthService()
    lease = ProxyLease(proxy_url="http://u:p@gw:8000", provider_name="pool", identity="ok-ip")

    class _OneLeaseProvider:
        provider_name = "test"

        async def acquire_lease(self):
            return lease

        async def quarantine(self, _lease):
            raise AssertionError("Should not quarantine on clean pagination end")

    runtime = SourceProxyRuntime(
        source_site="linkedin",
        mode="rotating_request",
        provider=_OneLeaseProvider(),
        health_service=health,
        selection_policy=ProxySelectionPolicy(source_site="linkedin"),
    )
    res = await fetch_linkedin_guest_html(
        GUEST_SEARCH_URL,
        kind="search",
        params=build_linkedin_search_params(function_code="it", country_code="HK", start=25),
        proxy_runtime=runtime,
        client_factory=lambda _kw: httpx.AsyncClient(
            transport=httpx.MockTransport(lambda req: httpx.Response(200, text="", request=req))
        ),
    )
    assert res.status_code == 200
    assert res.quarantined_leases == ()
    assert health.is_quarantined("ok-ip") is False

    # Scope service resolves LinkedIn keyword packs + configured multi-geo HK/SG
    engine, factory = _make_sqlite_engine(
        *SOURCE_CLASSIFICATION_TABLES,
        *LINKEDIN_COVERAGE_TABLES,
    )
    try:
        with factory() as db:
            adapter = LinkedInSourceClassificationAdapter()
            catalog = adapter.discover()
            SourceClassificationRegistry(db).synchronize_catalog(
                catalog, complete=True, compiler=adapter
            )
            it_row = (
                db.query(SourceClassification)
                .filter_by(classification_id="linkedin:it")
                .one()
            )
            it_row.query_metadata = {
                **(it_row.query_metadata or {}),
                "country_codes": ["HK", "SG"],
            }
            db.add(
                LinkedInKeywordEntry(
                    source_classification_id=it_row.id,
                    keyword="FastAPI",
                    normalized_keyword="fastapi",
                    enabled=True,
                    notes="",
                    created_by="test",
                    updated_by="test",
                )
            )
            db.commit()

            preview = CrawlScopeService(db).preview(
                AuthoredCrawlScopeV1(
                    source_site="linkedin",
                    mode="selected",
                    classification_ids=("linkedin:it",),
                ),
                listing_settings=ListingSettingsV1(
                    crawl_mode="headless",
                    page_depth=2,
                    run_page_cap=10,
                ),
            )
            assert preview.resolved_scope.query_target_count == 2
            countries = [t.parameters.country_code for t in preview.resolved_scope.query_targets]
            keywords = [t.parameters.keyword for t in preview.resolved_scope.query_targets]
            assert countries == ["HK", "SG"]
            assert keywords == ["FastAPI", "FastAPI"]
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_linkedin_flow_exact_targets_pacing_hitl_cdp_resume_and_detail_phase(
    monkeypatch,
):
    engine, factory = _make_sqlite_engine()
    try:
        with engine.begin() as conn:
            reconcile_company_industry_taxonomy(conn)
        with factory() as db:
            adapter = LinkedInSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                adapter.discover(), complete=True, compiler=adapter
            )
            it_row = (
                db.query(SourceClassification)
                .filter_by(classification_id="linkedin:it")
                .one()
            )
            db.add(
                LinkedInKeywordEntry(
                    source_classification_id=it_row.id,
                    keyword="Python",
                    normalized_keyword="python",
                    enabled=True,
                    notes="",
                    created_by="test",
                    updated_by="test",
                )
            )
            crawl_job = CrawlJob(
                source_site="linkedin",
                trigger_type="manual",
                status="running",
                request_payload={"crawl_phase": "listing"},
            )
            db.add(crawl_job)
            db.commit()
            crawl_job_id = str(crawl_job.id)

        card_html = """
        <li><div class="base-search-card" data-entity-urn="urn:li:jobPosting:7770001">
          <a class="base-card__full-link" href="https://hk.linkedin.com/jobs/view/python-eng-7770001"></a>
          <h3 class="base-search-card__title">Python Backend Engineer</h3>
          <h4 class="base-search-card__subtitle">Acme HK</h4>
          <span class="job-search-card__location">Hong Kong</span>
        </div></li>
        """
        detail_html = """
        <html><body>
          <h1 class="top-card-layout__title">Python Backend Engineer</h1>
          <a class="topcard__org-name-link" href="https://www.linkedin.com/company/acme-hk/">Acme HK</a>
          <div class="show-more-less-html__markup">Build Python FastAPI APIs.</div>
        </body></html>
        """

        monkeypatch.setattr(
            linkedin_flows,
            "sync_meilisearch_task",
            lambda job_ids, **_kw: {"synced_count": len(job_ids), "job_ids": list(job_ids)},
        )

        # 1) Exact targets + polite pacing + keyword evidence recording
        recorded_sleeps: list[float] = []
        requested_params: list[dict] = []

        def ok_handler(request: httpx.Request) -> httpx.Response:
            if "/seeMoreJobPostings/search" in str(request.url):
                requested_params.append(dict(request.url.params))
                if int(request.url.params.get("start", "0")) > 0:
                    return httpx.Response(200, text="", request=request)
                return httpx.Response(200, text=card_html, request=request)
            return httpx.Response(200, text=detail_html, request=request)

        summary = await linkedin_flows.linkedin_jobs_crawl_flow.fn(
            query_targets=[
                {
                    "classification_id": "linkedin:it",
                    "parameters": {
                        "function_code": "it",
                        "country_code": "HK",
                        "geo_id": LINKEDIN_GEO_IDS["HK"],
                        "keyword": "Python",
                        "normalized_keyword": "python",
                    },
                }
            ],
            max_pages=2,
            run_page_cap=2,
            crawl_job_id=crawl_job_id,
            proxy_runtime=SourceProxyRuntime(
                source_site="linkedin", mode="direct", enabled=False
            ),
            client_factory=lambda _kw: httpx.AsyncClient(
                transport=httpx.MockTransport(ok_handler)
            ),
            session_factory=factory,
            detail_pacing={
                "interval_min_seconds": 1.5,
                "interval_max_seconds": 1.5,
                "burst_size": 2,
                "burst_pause_seconds": 9.0,
            },
            enforce_pacing=True,
            sleep_fn=recorded_sleeps.append,
        )
        assert summary["targets_run"] == 1
        assert summary["jobs_created"] == 1
        # 3 requests (search p1, detail 1, search p2) -> 2 sleeps: 1.5s then burst 9.0s!
        assert recorded_sleeps == [1.5, 9.0]
        assert requested_params[0]["keywords"] == "Python"
        with factory() as db:
            kw = db.query(LinkedInKeywordEntry).filter_by(normalized_keyword="python").one()
            assert kw.last_new_job_ids == 1
            assert kw.last_run_at is not None

        # 2) Persistent block under crawl_job_id raises HITL ManualActionRequiredError
        with pytest.raises(ManualActionRequiredError) as ma_exc:
            await linkedin_flows.linkedin_jobs_crawl_flow.fn(
                query_targets=[
                    {
                        "classification_id": "linkedin:it",
                        "parameters": {
                            "function_code": "it",
                            "country_code": "HK",
                            "geo_id": LINKEDIN_GEO_IDS["HK"],
                            "keyword": "Python",
                        },
                    }
                ],
                max_pages=1,
                crawl_job_id=crawl_job_id,
                proxy_runtime=SourceProxyRuntime(
                    source_site="linkedin", mode="direct", enabled=False
                ),
                client_factory=lambda _kw: httpx.AsyncClient(
                    transport=httpx.MockTransport(
                        lambda req: httpx.Response(999, text="Blocked", request=req)
                    )
                ),
                session_factory=factory,
                max_attempts=1,
                enforce_pacing=False,
            )
        assert ma_exc.value.source_site == "linkedin"
        assert ma_exc.value.stage == "linkedin_listing"
        assert ma_exc.value.blocked_url.startswith("https://www.linkedin.com/jobs/search")
        assert ma_exc.value.resume_context["reuse_open_browser_supported"] is True
        assert ma_exc.value.resume_context["target_index"] == 0
        assert ma_exc.value.resume_context["start_offset"] == 0
        assert "linkedin-browser-profile" in str(
            ma_exc.value.resume_context["browser_profile_path"]
        )

        # 3) Resume via reuse_open_browser attaches via CDP fetcher from saved checkpoint
        cdp_calls: list[tuple[str, str, dict | None]] = []

        async def _fake_cdp(url, *, kind="search", params=None):
            cdp_calls.append((url, kind, dict(params or {})))
            if kind == "search":
                return LinkedInFetchResult(
                    url=url,
                    status_code=200,
                    html="" if int((params or {}).get("start", 0)) > 25 else card_html,
                    lease_identity="live_browser_cdp",
                    attempts=1,
                    params=dict(params or {}),
                )
            return LinkedInFetchResult(
                url=url,
                status_code=200,
                html=detail_html,
                lease_identity="live_browser_cdp",
                attempts=1,
            )

        resumed = await linkedin_flows.linkedin_jobs_crawl_flow.fn(
            query_targets=[
                {
                    "classification_id": "linkedin:it",
                    "parameters": {"function_code": "it", "country_code": "HK"},
                },
                {
                    "classification_id": "linkedin:eng",
                    "parameters": {"function_code": "eng", "country_code": "SG"},
                },
            ],
            max_pages=2,
            crawl_job_id=crawl_job_id,
            session_factory=factory,
            resume_context={
                "resume_strategy": "reuse_open_browser",
                "target_index": 1,
                "start_offset": 25,
            },
            cdp_fetcher=_fake_cdp,
            enforce_pacing=False,
        )
        assert resumed["targets_run"] == 1
        assert cdp_calls[0][1] == "search"
        assert cdp_calls[0][2]["f_F"] == "eng"
        assert cdp_calls[0][2]["start"] == 25

        # 4) Detail phase processes pending CrawlJobListing rows for linkedin
        with factory() as db:
            detail_cj = CrawlJob(
                source_site="linkedin",
                trigger_type="manual",
                status="running",
                request_payload={"crawl_phase": "detail"},
            )
            db.add(detail_cj)
            db.flush()
            db.add(
                CrawlJobListing(
                    crawl_job_id=detail_cj.id,
                    source_site="linkedin",
                    source_job_id="7770009",
                    source_url="https://www.linkedin.com/jobs/view/7770009",
                    detail_status="pending",
                    listing_payload={
                        "source_job_id": "7770009",
                        "title": "Detail Phase Role",
                        "country_code": "HK",
                    },
                )
            )
            db.commit()
            detail_cj_id = str(detail_cj.id)

        detail_res = await linkedin_flows.linkedin_jobs_crawl_flow.fn(
            crawl_phase="detail",
            crawl_job_id=detail_cj_id,
            proxy_runtime=SourceProxyRuntime(
                source_site="linkedin", mode="direct", enabled=False
            ),
            client_factory=lambda _kw: httpx.AsyncClient(
                transport=httpx.MockTransport(
                    lambda req: httpx.Response(200, text=detail_html, request=req)
                )
            ),
            session_factory=factory,
            enforce_pacing=False,
        )
        assert detail_res["crawl_phase"] == "detail"
        assert detail_res["jobs_created"] == 1
        with factory() as db:
            listing = (
                db.query(CrawlJobListing).filter_by(source_job_id="7770009").one()
            )
            assert listing.detail_status == "completed"
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_leads_discovery_triage_promotion_and_api_end_to_end(monkeypatch):
    # 1) URN extraction for activity, ugcPost, share + Apify candidate fallback
    assert extract_activity_urn("urn:li:ugcPost:999111222") == "urn:li:ugcPost:999111222"
    assert (
        extract_activity_urn("https://www.linkedin.com/posts/alice_hiring-share-888777666-Abc")
        == "urn:li:share:888777666"
    )

    apify_payload = [
        {
            "urn": "urn:li:fsd_update:not-matching",
            "url": "https://www.linkedin.com/posts/bob_role-ugcPost-123456789-XyZ",
            "text": "Hiring Rust Engineer in SG",
        }
    ]
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=apify_payload))
    ) as client:
        apify = ApifyCookielessPostsProvider(api_token="tok", http_client=client)
        apify_posts = await apify.discover(["Rust"])
    assert len(apify_posts) == 1
    assert apify_posts[0].activity_urn == "urn:li:ugcPost:123456789"

    # 2) Valid SocialMediaPosting JSON-LD is NOT false-positived by footer "Sign in to view"
    valid_html_with_footer = """
    <html><head>
      <script type="application/ld+json">
      {"@type": "SocialMediaPosting", "articleBody": "We are hiring in HK!", "author": {"name": "Sam"}}
      </script>
    </head><body><div>Sign in to view more comments</div></body></html>
    """
    assert is_linkedin_post_blocked(200, "https://www.linkedin.com/posts/x", valid_html_with_footer) == (
        False,
        None,
    )

    # 3) SerperBraveSerpProvider hydrates via CDP fallback when bare httpx gets 999
    async with (
        httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(
                    200,
                    json={
                        "organic": [
                            {
                                "link": "https://www.linkedin.com/posts/jane_hiring-activity-5550001-Ab",
                                "snippet": "Hiring SRE",
                            }
                        ]
                    },
                )
            )
        ) as serp_client,
        httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(999, text="Denied"))
        ) as post_client,
    ):
        serp_provider = SerperBraveSerpProvider(
            provider="serper",
            serper_api_key="key",
            proxy_runtime=SourceProxyRuntime(source_site="linkedin", mode="direct", enabled=False),
            serp_client=serp_client,
            post_http_client=post_client,
            max_attempts=1,
            cdp_post_fetcher=lambda url: (
                {
                    "post_url": url,
                    "author_name": "Jane CDP",
                    "raw_text": "Full CDP hydrated hiring post!",
                    "image_urls": [],
                },
                None,
            ),
        )
        cdp_posts = await serp_provider.discover(["SRE HK"])
    assert len(cdp_posts) == 1
    assert cdp_posts[0].author_name == "Jane CDP"
    assert cdp_posts[0].raw_payload["hydration_mode"] == "live_browser_cdp"

    # 3b) Strike-1 immediate quarantine + fresh rotating lease retry succeeds on attempt 2
    rot_attempts = {"count": 0}

    def _rotating_post_handler(request: httpx.Request) -> httpx.Response:
        rot_attempts["count"] += 1
        if rot_attempts["count"] == 1:
            return httpx.Response(999, text="Denied")
        return httpx.Response(200, text=valid_html_with_footer)

    rot_proxy_runtime = SourceProxyRuntime(
        source_site="linkedin",
        mode="rotating_request",
        provider=RotatingGatewayProxyProvider(
            gateway_url_template="http://user-{session_id}:pass@gw.example.com:8000",
            source_site="linkedin",
        ),
        health_service=InMemoryProxyHealthService(),
        enabled=True,
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_rotating_post_handler)
    ) as rot_client:
        rot_provider = SerperBraveSerpProvider(
            provider="serper",
            serper_api_key="key",
            proxy_runtime=rot_proxy_runtime,
            post_http_client=rot_client,
            max_attempts=3,
        )
        hydrated_rot, rot_err = await rot_provider.fetch_public_post_json_ld(
            "https://www.linkedin.com/posts/sam_hiring-activity-5550002-Ab"
        )
    assert rot_err is None
    assert hydrated_rot is not None
    assert hydrated_rot["author_name"] == "Sam"
    assert rot_attempts["count"] == 2
    assert rot_proxy_runtime.metrics_snapshot()["proxy_quarantined_total"] == 1
    assert rot_proxy_runtime.metrics_snapshot()["proxy_requests_http_fail"] == 1
    assert rot_proxy_runtime.metrics_snapshot()["proxy_requests_success"] == 1

    # 4) Outbound JobsDB 2-segment locale regex + fallback to Stage (c) when outbound_router is None
    assert extract_outbound_job_urls(
        "Apply at https://hk.jobsdb.com/hk/en/job/88776655 today!"
    ) == [
        {
            "source_site": "jobsdb",
            "source_job_id": "88776655",
            "url": "https://hk.jobsdb.com/hk/en/job/88776655",
        }
    ]

    # 5) _strip_tz converts aware non-UTC datetimes to UTC before stripping tzinfo
    hk_tz = timezone(timedelta(hours=8))
    hk_dt = datetime(2026, 6, 15, 16, 0, tzinfo=hk_tz)
    assert _strip_tz(hk_dt) == datetime(2026, 6, 15, 8, 0)

    # 6) Triage + Vision fallback + Promotion fixes + Lead Inbox API endpoints
    engine, factory = _make_sqlite_engine()
    try:
        with factory() as db:
            db.add(EmploymentType(code="full_time", label="Full-time", sort_order=1))
            db.commit()

            seen_vision_kwargs: list[dict] = []

            class _VisionFallbackClient:
                async def generate_json(self, prompt: str, **kwargs):
                    if "is_hiring_post" in prompt or "binary classifier" in prompt.lower() or "classify whether" in prompt.lower():
                        return {
                            "is_hiring_post": True,
                            "is_job_seeker": False,
                            "confidence": 0.95,
                            "reason": "hiring",
                        }
                    seen_vision_kwargs.append(dict(kwargs))
                    if kwargs.get("image_urls"):
                        raise LLMCapabilityError("model lacks vision")
                    return {
                        "application_cta": "Email jobs@vision.hk",
                        "vacancies": [
                            {
                                "title": "Platform Engineer",
                                "company_name": "Vision Corp",
                                "location": "Hong Kong",
                                "country_code": "HK",
                                "salary_range": "HK$50,000 - HK$70,000 per month",
                                "salary_min": 50000,
                                "salary_max": 70000,
                                "salary_currency": "HKD",
                                "confidence": 0.88,
                            }
                        ],
                    }

            triage_svc = SocialHiringTriageService(
                db,
                intent_client=_VisionFallbackClient(),
                extraction_client=_VisionFallbackClient(),
                outbound_router=None,  # Must NOT black-hole outbound URL posts!
            )
            posts = triage_svc.ingest_discovered_posts(
                [
                    DiscoveredSocialPost(
                        activity_urn="urn:li:activity:9001",
                        provider="serper",
                        post_url="https://www.linkedin.com/posts/v-activity-9001",
                        raw_text="Hiring Platform Engineer! https://hk.jobsdb.com/hk/en/job/88776655",
                        image_urls=["https://cdn.example.com/poster.png"],
                    )
                ]
            )
            outcome = await triage_svc.triage_post(posts[0].id)
            assert outcome["triage_status"] == "extracted"
            assert outcome["leads_created"] == 1
            # First call tried vision with image_urls, then degraded cleanly to text-only!
            assert seen_vision_kwargs[0].get("image_urls") == [
                "https://cdn.example.com/poster.png"
            ]
            assert "image_urls" not in seen_vision_kwargs[1]

            lead = db.query(SocialHiringLead).one()
            promo = LeadPromotionService(db)
            # title=None rejected with TITLE_REQUIRED (422)
            with pytest.raises(LeadPromotionError) as e_title:
                promo.promote(lead.id, overrides={"title": None})
            assert e_title.value.code == "TITLE_REQUIRED"
            assert e_title.value.status_code == 422

            # Non-existent matched_company_id rejected cleanly with 422 (no FK 500)
            with pytest.raises(LeadPromotionError) as e_comp:
                promo.promote(lead.id, overrides={"matched_company_id": uuid4()})
            assert e_comp.value.status_code == 422

            # Overriding salary_range re-parses salary_min/max & normalized_monthly_salary_*
            # Overriding company_name clears stale matched IDs and resolves new company
            monkeypatch.setattr(
                "app.leads.promotion_service.sync_job_id_best_effort",
                lambda _db, _jid: False,
            )
            promoted = promo.promote(
                lead.id,
                overrides={
                    "company_name": "Fresh Employer Ltd",
                    "salary_range": "SGD 6,000 - 8,000 per month",
                    "country_code": "SG",
                },
            )
            assert promoted.job.salary_min == 6000
            assert promoted.job.salary_max == 8000
            assert promoted.job.normalized_monthly_salary_min == 6000
            assert promoted.job.normalized_monthly_salary_max == 8000
            assert promoted.job.effective_salary_currency == "SGD"
            assert promoted.lead.matched_company_id == promoted.job.company_id

        # Orphaned pending post processed by include_pending=True + per-post error isolation
        with factory() as db:
            bad_post = SocialHiringPost(
                activity_urn="urn:li:activity:9002",
                provider="serper",
                post_url="https://www.linkedin.com/posts/bad-activity-9002",
                raw_text="Hiring engineer",
                triage_status="pending",
            )
            good_post = SocialHiringPost(
                activity_urn="urn:li:activity:9003",
                provider="serper",
                post_url="https://www.linkedin.com/posts/good-activity-9003",
                raw_text="#OpenToWork looking for role",
                triage_status="pending",
            )
            db.add_all([bad_post, good_post])
            db.commit()

        class _BoomIntent:
            async def generate_json(self, _prompt: str):
                raise RuntimeError("LLM down")

        flow_res = await linkedin_hiring_posts_triage_flow.fn(
            include_pending=True,
            session_factory=factory,
            intent_client=_BoomIntent(),
        )
        assert flow_res["posts_processed"] == 2
        statuses = {r["triage_status"] for r in flow_res["results"]}
        assert statuses == {"failed", "dismissed_non_hiring"}

        # Lead API: GET /api/leads/providers, POST /api/leads/triage, POST /api/leads/ingest-posts
        app = FastAPI()
        app.include_router(leads_api.router, prefix="/api")

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        from app.leads.cdp_session import LinkedInSocialSessionStatus

        monkeypatch.setattr(settings, "serper_api_key", None)
        monkeypatch.setattr(settings, "brave_search_api_key", None)
        monkeypatch.setattr(settings, "apify_api_token", None)
        monkeypatch.setattr(
            leads_api,
            "probe_linkedin_social_browser_status",
            lambda: LinkedInSocialSessionStatus(
                status="browser_closed",
                available=False,
                ready_for_capture=False,
                browser_profile_path=None,
                browser_channel="chromium",
                debug_port=None,
                active_url=None,
                active_title=None,
                message="Isolated LinkedIn Social browser is closed.",
            ),
        )
        prov_resp = client.get("/api/leads/providers")
        assert prov_resp.status_code == 200
        assert prov_resp.json()["configured_providers"] == []
        assert prov_resp.json()["manual_ingest_available"] is True

        # Requesting SERP queries when no API key is set -> actionable 409
        triage_missing_key = client.post(
            "/api/leads/triage",
            json={"queries": ["Python hiring HK"], "provider": "serper"},
        )
        assert triage_missing_key.status_code == 409
        assert (
            triage_missing_key.json()["detail"]["code"]
            == "DISCOVERY_PROVIDER_NOT_CONFIGURED"
        )

        # Direct POST /api/leads/ingest-posts ingests pasted post immediately even without SERP keys!
        ingest_resp = client.post(
            "/api/leads/ingest-posts",
            json={
                "posts": [
                    {
                        "post_url": "https://www.linkedin.com/posts/hiring-activity-9999001-Zz",
                        "raw_text": "#OpenToWork looking for backend engineer job",
                        "author_name": "Candidate A",
                    }
                ],
                "run_triage": True,
            },
        )
        assert ingest_resp.status_code == 200, ingest_resp.text
        ingest_data = ingest_resp.json()
        assert ingest_data["ingested_count"] == 1
        assert ingest_data["triage_results"][0]["triage_status"] == "dismissed_non_hiring"
    finally:
        engine.dispose()


def test_runtime_capabilities_probes_real_meilisearch_health(monkeypatch):
    monkeypatch.setattr(
        runtime_capabilities_service,
        "_runtime_status",
        lambda _scope: {"available": False},
    )
    monkeypatch.setattr(
        runtime_capabilities_service,
        "_source_capabilities",
        dict,
    )
    monkeypatch.setattr(
        runtime_capabilities_service,
        "get_prefect_runtime_status",
        lambda: {"engine": "prefect", "enabled": True, "available": False, "work_pools": {}},
    )

    from app.search import meilisearch_service

    # Unreachable Meilisearch -> semantic/hybrid/similar_jobs degrade cleanly to False
    monkeypatch.setattr(
        meilisearch_service.MeilisearchSyncService,
        "is_available",
        lambda self, force_check=False: False,
    )
    degraded = runtime_capabilities_service.build_runtime_capabilities()
    assert degraded["meilisearch"]["available"] is False
    assert degraded["search"]["semantic"]["available"] is False
    assert degraded["search"]["hybrid"]["available"] is False
    assert degraded["recommendations"]["similar_jobs"]["available"] is False
    assert degraded["search"]["lexical"]["available"] is True
    assert degraded["search"]["lexical"]["meilisearch_available"] is False

    # Healthy Meilisearch -> available=True
    monkeypatch.setattr(
        meilisearch_service.MeilisearchSyncService,
        "is_available",
        lambda self, force_check=False: True,
    )
    healthy = runtime_capabilities_service.build_runtime_capabilities()
    assert healthy["meilisearch"]["available"] is True
    assert healthy["search"]["semantic"]["available"] is True
    assert healthy["search"]["hybrid"]["available"] is True
    assert healthy["recommendations"]["similar_jobs"]["available"] is True
    assert healthy["search"]["lexical"]["meilisearch_available"] is True
