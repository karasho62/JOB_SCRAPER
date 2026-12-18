"""Company description status and run contracts through HTTP and PostgreSQL."""

import asyncio
import csv
from io import StringIO
from datetime import datetime, timedelta
import os
import uuid

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import companies as companies_api, jobs as jobs_api
from app.database import Base, get_db
from app.models import CanonicalEmployer, Company, CompanyEnrichmentRun, CompanyEnrichmentRunItem, Job
from app.models.app_runtime_settings import AppRuntimeSettings
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.company_enrichment_service import CompanyEnrichmentService
from app.services import company_enrichment_service
from app.workflows.enrichment_flows import canonical_employer_enrichment_flow, poll_batch_enrichment_runs_flow
from app.workflows.prefect_runtime import PrefectOrchestrator, PrefectTriggerResult

pytestmark = pytest.mark.integration


@pytest.fixture
def company_database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Company lifecycle requires a dedicated *_test database")
    engine = create_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    try:
        yield factory
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture
def company_client(company_database, monkeypatch):
    app = FastAPI()
    app.include_router(companies_api.router, prefix="/api")
    app.include_router(jobs_api.router, prefix="/api")

    def session():
        with company_database() as db:
            yield db

    def dispatch_locally(_orchestrator, run_id, *, execution_mode):
        # Exercise the actual worker and its independent transaction without a
        # network Prefect deployment. The request has already committed the run.
        asyncio.run(canonical_employer_enrichment_flow.fn(
            run_id, execution_mode=execution_mode, session_factory=company_database,
        ))
        return PrefectTriggerResult(triggered=True, flow_run_id=str(uuid.uuid4()))

    app.dependency_overrides[get_db] = session
    monkeypatch.setattr(
        PrefectOrchestrator, "trigger_company_enrichment_flow", dispatch_locally
    )
    monkeypatch.setattr(company_enrichment_service, "SessionLocal", company_database)
    monkeypatch.setattr(
        companies_api, "ensure_profile_runtime_ready", lambda _scope: None
    )
    with TestClient(app) as client:
        yield client


def store_company(factory, name, description, *, deleted=False, day=0):
    with factory() as db:
        company = Company(
            company_id=name,
            source_site="manual",
            source_company_id=name,
            name=name,
            ai_description=description,
            created_at=datetime(2026, 10, 1) + timedelta(days=day),
            is_deleted=deleted,
        )
        db.add(company)
        db.commit()
        return str(company.id)


def test_company_prompt_orders_tied_recent_jobs_by_id_and_bounds_context(
    company_database,
):
    timestamp = datetime(2026, 10, 1, 12, 0)
    with company_database() as db:
        company = Company(
            company_id="prompt-order-company",
            source_site="manual",
            source_company_id="prompt-order-company",
            name="Prompt Order Company",
            created_at=timestamp,
            is_deleted=False,
        )
        db.add(company)
        db.flush()
        jobs = [
            Job(
                id=uuid.UUID(int=index),
                job_id=f"prompt-job-{index}",
                source_site="manual",
                source_job_id=f"prompt-job-{index}",
                company_id=company.id,
                title=f"Prompt Job {index}",
                description=f"Evidence for prompt job {index}",
                posted_date=timestamp if index != 7 else timestamp + timedelta(days=1),
                created_at=timestamp if index != 7 else timestamp + timedelta(days=1),
                is_deleted=index == 7,
            )
            for index in range(1, 8)
        ]
        jobs.append(
            Job(
                id=uuid.UUID(int=8),
                job_id="prompt-job-newest",
                source_site="manual",
                source_job_id="prompt-job-newest",
                company_id=company.id,
                title="Prompt Job Newest",
                description="Newest evidence",
                posted_date=timestamp + timedelta(days=2),
                created_at=timestamp + timedelta(days=2),
                is_deleted=False,
            )
        )
        db.add_all(jobs)
        db.flush()

        prompt = CompanyEnrichmentService(llm=object())._prepare_company_prompt(
            company, db, web_search_enabled=False
        )

    expected_titles = [
        "Prompt Job Newest",
        "Prompt Job 6",
        "Prompt Job 5",
        "Prompt Job 4",
        "Prompt Job 3",
    ]
    positions = [prompt.index(f"- {title} |") for title in expected_titles]
    assert positions == sorted(positions)
    assert "Prompt Job 2" not in prompt
    assert "Prompt Job 1" not in prompt
    assert "Prompt Job 7" not in prompt


def seed_item_projection(factory):
    identities = [
        store_company(factory, f"Projection {index}", "Saved description")
        for index in range(4)
    ]
    with factory() as db:
        run = CompanyEnrichmentRun(
            status="completed_with_failures",
            mode="regenerate_existing",
            requested_limit=100000,
            total_items=3,
            pending_items=0,
            completed_items=2,
            failed_items=1,
        )
        empty = CompanyEnrichmentRun(
            status="completed",
            mode="generate_missing",
            requested_limit=1,
            total_items=0,
            pending_items=0,
            completed_items=0,
            failed_items=0,
        )
        db.add_all([run, empty])
        db.flush()
        for index, identity in enumerate(identities[:3]):
            db.add(
                CompanyEnrichmentRunItem(
                    run_id=run.id,
                    company_id=uuid.UUID(identity),
                    position=2 - index,
                    status="failed" if index == 0 else "completed",
                    error_message="A bounded failure" if index == 0 else None,
                )
            )
        db.commit()
        return run.id, empty.id, identities


@pytest.mark.parametrize("indices", [[0], [2, 0], [0, 0, 2], [3], [4], [0] * 100])
def test_company_item_read_projects_requested_ids_in_one_query(
    company_client, company_database, indices
):
    run_id, _, identities = seed_item_projection(company_database)
    identities.append(str(uuid.uuid4()))
    path = f"/api/companies/enrichment-runs/{run_id}/items"
    full = company_client.get(path).json()
    expected = {identities[index] for index in indices}
    statements = []
    engine = company_database.kw["bind"]

    def record(_connection, _cursor, statement, _parameters, _context, _executemany):
        if statement.lstrip().upper().startswith("SELECT"):
            statements.append(statement)

    event.listen(engine, "before_cursor_execute", record)
    try:
        result = company_client.get(
            path, params=[("company_ids", identities[index]) for index in indices]
        )
    finally:
        event.remove(engine, "before_cursor_execute", record)
    assert result.status_code == 200
    assert result.json() == {
        "items": [item for item in full["items"] if item["company_id"] in expected]
    }
    assert len(statements) == 1
    assert company_client.get(path).json() == full
    assert [item["position"] for item in full["items"]] == [0, 1, 2]


def test_company_item_scope_preserves_empty_and_missing_run(
    company_client, company_database
):
    _, empty_id, identities = seed_item_projection(company_database)
    result = company_client.get(
        f"/api/companies/enrichment-runs/{empty_id}/items",
        params={"company_ids": identities[0]},
    )
    assert result.status_code == 200 and result.json() == {"items": []}
    result = company_client.get(
        f"/api/companies/enrichment-runs/{uuid.uuid4()}/items",
        params={"company_ids": identities[0]},
    )
    assert result.status_code == 404 and result.json() == {"detail": "Run not found"}


def test_explicit_empty_service_item_scope_never_reads_whole_run(company_database):
    run_id, empty_id, _ = seed_item_projection(company_database)
    with company_database() as db:
        service = CompanyEnrichmentRunService(db)
        assert service.list_run_items_or_none(run_id, company_ids=[]) == []
        assert service.list_run_items_or_none(empty_id, company_ids=[]) == []
        assert service.list_run_items_or_none(str(uuid.uuid4()), company_ids=[]) is None
        assert len(service.list_run_items_or_none(run_id)) == 3


@pytest.mark.parametrize("values", [["invalid"], [""], [str(uuid.uuid4())] * 101])
def test_company_item_read_rejects_invalid_or_oversized_scope(
    company_client, company_database, values
):
    run_id, _, _ = seed_item_projection(company_database)
    path = f"/api/companies/enrichment-runs/{run_id}/items"
    before = company_client.get(path).json()
    result = company_client.get(
        path, params=[("company_ids", value) for value in values]
    )
    assert result.status_code == 422
    assert company_client.get(path).json() == before


@pytest.mark.parametrize(
    "description",
    [None, "", " ", "\t\r\n\v\f", "\u00a0", "\u2003\u202f\u3000", "\ufeff"],
)
def test_whitespace_description_is_pending_and_not_ready(
    company_client, company_database, description
):
    identity = store_company(company_database, "Whitespace Company", description)
    pending = company_client.get("/api/companies", params={"status": "pending"})
    assert pending.status_code == 200
    assert pending.json()["total"] == 1
    assert pending.json()["items"][0]["id"] == identity
    ready = company_client.get("/api/companies", params={"status": "ready"})
    assert ready.status_code == 200
    assert ready.json()["total"] == 0


class RecordingLLM:
    def __init__(self, output="A generated factual company description."):
        self.output = output
        self.calls = []

    async def generate(self, prompt, **options):
        self.calls.append(options)
        return self.output


def configure_company_runtime(factory):
    with factory() as db:
        row = AppRuntimeSettings(
            id=1,
            company_llm_provider="custom",
            company_custom_api_key="isolated-company-test-key",
            company_custom_base_url="https://company.example.test/v1",
            company_custom_model="company-test-model",
            company_custom_api_format="openai_chat_completions",
        )
        db.add(row)
        db.flush()
        fingerprint = AIRuntimeSettingsService(db).get_profile_runtime_metadata(
            "companies"
        ).config_fingerprint
        row.companies_last_test_status = "passed"
        row.companies_last_successful_test_fingerprint = fingerprint
        row.companies_web_search_last_test_status = "passed"
        row.companies_web_search_last_test_fingerprint = fingerprint
        db.commit()


@pytest.mark.parametrize("capability", ["stale", "missing", "failed", "unsupported"])
def test_search_retry_rejects_unavailable_capability_and_preserves_the_failed_attempt(
    company_client, company_database, monkeypatch, capability
):
    identity = store_company(
        company_database, "Retry target", "Existing company description"
    )
    configure_company_runtime(company_database)
    llm = RecordingLLM(" ")
    monkeypatch.setattr(
        company_enrichment_service, "get_llm_client", lambda _scope: llm
    )
    initial = company_client.post(
        "/api/companies/enrichment-runs",
        json={
            "mode": "regenerate_existing",
            "requested_limit": 7,
            "regenerate_confirmed": True,
            "web_search_enabled": True,
        },
    )
    assert initial.status_code == 200
    run_id = initial.json()["id"]
    run = company_client.get(f"/api/companies/enrichment-runs/{run_id}").json()
    items = company_client.get(f"/api/companies/enrichment-runs/{run_id}/items").json()
    company = company_client.get(f"/api/companies/{identity}").json()
    assert run["status"] == "failed"
    assert run["failed_items"] == 1
    assert llm.calls == [{"web_search": True}]

    with company_database() as db:
        row = db.get(AppRuntimeSettings, 1)
        if capability == "stale":
            row.companies_web_search_last_test_fingerprint = "historical-search-profile"
        elif capability == "missing":
            row.companies_web_search_last_test_fingerprint = None
            row.companies_web_search_last_test_status = None
        else:
            row.companies_web_search_last_test_status = capability
            row.companies_web_search_last_test_error = "Company Web Search probe is unavailable."
        db.commit()
    llm.output = "A successfully replaced company description."
    create_response = company_client.post(
        "/api/companies/enrichment-runs",
        json={
            "mode": "regenerate_existing",
            "requested_limit": 7,
            "regenerate_confirmed": True,
            "web_search_enabled": True,
        },
    )
    assert create_response.status_code == 409
    response = company_client.post(
        f"/api/companies/enrichment-runs/{run_id}/retry-failed"
    )
    assert response.status_code == 409
    assert response.json()["detail"] == (
        "Test the current Company profile to verify Web Search support."
        if capability in {"stale", "missing"}
        else "Company Web Search probe is unavailable."
    )
    assert company_client.get("/api/companies/enrichment-runs/current").json() == run
    assert company_client.get(
        f"/api/companies/enrichment-runs/{run_id}/items"
    ).json() == items
    assert company_client.get(f"/api/companies/{identity}").json() == company
    assert llm.calls == [{"web_search": True}]


@pytest.mark.parametrize("readiness", ["changed_profile", "failed_probe"])
def test_retry_rejects_unready_runtime_without_replacing_the_failed_run(
    company_client, company_database, monkeypatch, readiness
):
    identity = store_company(
        company_database, "Runtime retry target", "Retained description"
    )
    configure_company_runtime(company_database)

    def ensure_local_runtime(scope):
        with company_database() as db:
            return AIRuntimeSettingsService(db).ensure_profile_runtime_ready(scope)

    monkeypatch.setattr(companies_api, "ensure_profile_runtime_ready", ensure_local_runtime)
    llm = RecordingLLM(" ")
    monkeypatch.setattr(company_enrichment_service, "get_llm_client", lambda _scope: llm)
    response = company_client.post(
        "/api/companies/enrichment-runs",
        json={"mode": "regenerate_existing", "requested_limit": 7,
              "regenerate_confirmed": True},
    )
    assert response.status_code == 200
    run_id = response.json()["id"]
    original = company_client.get("/api/companies/enrichment-runs/current").json()
    detail = company_client.get(f"/api/companies/{identity}").json()
    assert original["status"] == "failed"
    with company_database() as db:
        row = db.get(AppRuntimeSettings, 1)
        if readiness == "changed_profile":
            row.company_custom_model = "changed-company-model"
        else:
            row.companies_last_test_status = "failed"
        db.commit()
    rejected = company_client.post(f"/api/companies/enrichment-runs/{run_id}/retry-failed")
    assert rejected.status_code == 409
    assert rejected.json()["detail"] == (
        "companies profile must be tested before running"
        if readiness == "changed_profile"
        else "companies profile is blocked by the last failed test"
    )
    assert company_client.get("/api/companies/enrichment-runs/current").json() == original
    assert company_client.get(f"/api/companies/{identity}").json() == detail
    assert llm.calls == [{"web_search": False}]


@pytest.mark.parametrize("search_enabled", [False, True])
def test_retry_preserves_failed_cohort_and_intent_then_replaces_saved_description(
    company_client, company_database, monkeypatch, search_enabled
):
    identity = store_company(company_database, "Retry target", "Retained description")
    configure_company_runtime(company_database)
    llm = RecordingLLM(" ")
    monkeypatch.setattr(company_enrichment_service, "get_llm_client", lambda _scope: llm)
    initial = company_client.post(
        "/api/companies/enrichment-runs",
        json={"mode": "regenerate_existing", "requested_limit": 7,
              "regenerate_confirmed": True, "web_search_enabled": search_enabled},
    )
    assert initial.status_code == 200
    original_id = initial.json()["id"]
    original = company_client.get("/api/companies/enrichment-runs/current").json()
    original_items = company_client.get(
        f"/api/companies/enrichment-runs/{original_id}/items"
    ).json()
    assert original["status"] == "failed"
    other = store_company(company_database, "Later company", "Unrelated description", day=1)
    if not search_enabled:
        with company_database() as db:
            row = db.get(AppRuntimeSettings, 1)
            row.companies_web_search_last_test_status = None
            row.companies_web_search_last_test_fingerprint = None
            db.commit()
    llm.output = "A successfully replaced company description."
    response = company_client.post(f"/api/companies/enrichment-runs/{original_id}/retry-failed")
    assert response.status_code == 200
    retry = response.json()
    assert retry["id"] != original_id
    assert retry["mode"] == "regenerate_existing"
    assert retry["requested_limit"] == 7
    assert retry["web_search_enabled"] is search_enabled
    assert retry["total_items"] == 1
    items = company_client.get(
        f"/api/companies/enrichment-runs/{retry['id']}/items"
    ).json()["items"]
    assert [item["company_id"] for item in items] == [identity]
    assert [item["status"] for item in items] == ["completed"]
    current = company_client.get("/api/companies/enrichment-runs/current").json()
    assert current["id"] == retry["id"]
    assert current["status"] == "completed"
    detail = company_client.get(f"/api/companies/{identity}").json()
    assert detail["ai_description"] == llm.output
    assert detail["ai_description_updated_at"] is not None
    assert company_client.get(f"/api/companies/{other}").json()["ai_description"] == "Unrelated description"
    assert company_client.get(f"/api/companies/enrichment-runs/{original_id}").json() == original
    assert company_client.get(f"/api/companies/enrichment-runs/{original_id}/items").json() == original_items
    assert llm.calls == [{"web_search": search_enabled}] * 2


def test_retry_returns_the_existing_active_run_without_creating_another_operation(
    company_client, company_database, monkeypatch
):
    identity = store_company(company_database, "Active run company", None)
    with company_database() as db:
        run = CompanyEnrichmentRunService(db).create_pending_run(
            mode="generate_missing", requested_limit=3, web_search_enabled=True
        )
        db.commit()
        active_id = run.id
    llm = RecordingLLM()
    monkeypatch.setattr(company_enrichment_service, "get_llm_client", lambda _scope: llm)
    original = company_client.get("/api/companies/enrichment-runs/current").json()
    response = company_client.post("/api/companies/enrichment-runs/older-run/retry-failed")
    assert response.status_code == 200
    assert response.json() == original
    assert response.json()["id"] == active_id
    assert response.json()["web_search_enabled"] is True
    assert company_client.get("/api/companies/enrichment-runs/current").json() == original
    assert company_client.get(f"/api/companies/{identity}").json()["ai_description"] is None
    assert llm.calls == []


@pytest.mark.parametrize("output", ["\u0085", "\u001c", "\u200b"])
def test_non_trim_characters_remain_content_during_generation(
    company_client, company_database, monkeypatch, output
):
    identity = store_company(company_database, "Non-trim target", None)
    llm = RecordingLLM(output)
    monkeypatch.setattr(
        company_enrichment_service, "get_llm_client", lambda _scope: llm
    )
    response = company_client.post(f"/api/companies/{identity}/enrich-description")
    assert response.status_code == 200
    assert response.json()["ai_description"] == output
    ready = company_client.get("/api/companies", params={"status": "ready"}).json()
    assert ready["total"] == 1
    assert ready["items"][0]["id"] == identity


def test_generate_and_regenerate_partition_the_visible_companies(
    company_client, company_database, monkeypatch
):
    missing = [
        store_company(company_database, f"Pending {index}", description, day=index)
        for index, description in enumerate(
            [None, "", " ", "\t\n", "\u00a0\u3000", "\ufeff"]
        )
    ]
    present = store_company(
        company_database, "Ready", "\ufeff Useful description \u00a0", day=7
    )
    zero_width = store_company(company_database, "Zero width", "\u200b", day=8)
    store_company(company_database, "Deleted", "\t", deleted=True)
    llm = RecordingLLM()
    monkeypatch.setattr(
        company_enrichment_service, "get_llm_client", lambda _scope: llm
    )
    all_companies = company_client.get(
        "/api/companies", params={"status": "all"}
    ).json()
    assert all_companies["total"] == 8
    assert {item["id"] for item in all_companies["items"][:6]} == set(missing)
    ready = company_client.get("/api/companies", params={"status": "ready"}).json()
    assert {item["id"] for item in ready["items"]} == {present, zero_width}

    response = company_client.post(
        "/api/companies/enrichment-runs",
        json={"mode": "generate_missing", "requested_limit": 100},
    )
    assert response.status_code == 200
    run = response.json()
    assert run["total_items"] == 6
    items = company_client.get(
        f"/api/companies/enrichment-runs/{run['id']}/items"
    ).json()["items"]
    assert [item["company_id"] for item in items] == missing
    assert all(item["status"] == "completed" for item in items)
    finished = company_client.get(f"/api/companies/enrichment-runs/{run['id']}").json()
    assert finished["status"] == "completed"
    assert finished["completed_items"] == 6
    assert llm.calls == [{"web_search": False}] * 6
    for identity in missing:
        detail = company_client.get(f"/api/companies/{identity}").json()
        assert detail["ai_description"] == "A generated factual company description."
        assert detail["ai_description_updated_at"] is not None
    assert (
        company_client.get(f"/api/companies/{present}").json()["ai_description"]
        == "\ufeff Useful description \u00a0"
    )
    assert (
        company_client.get("/api/companies", params={"status": "pending"}).json()[
            "total"
        ]
        == 0
    )
    assert company_client.post(
        "/api/companies/enrichment-runs",
        json={"mode": "generate_missing", "requested_limit": 100},
    ).json() == {"status": "empty", "run": None}

    regenerated = company_client.post(
        "/api/companies/enrichment-runs",
        json={
            "mode": "regenerate_existing",
            "requested_limit": 100,
            "regenerate_confirmed": True,
        },
    )
    assert regenerated.status_code == 200
    regeneration_items = company_client.get(
        f"/api/companies/enrichment-runs/{regenerated.json()['id']}/items"
    ).json()["items"]
    assert {item["company_id"] for item in regeneration_items} == set(
        missing + [present, zero_width]
    )
    assert llm.calls == [{"web_search": False}] * 14


@pytest.mark.parametrize("output", ["\ufeff \t\n\u00a0", "[ ](https://example.test)"])
def test_empty_generated_description_fails_without_overwriting_previous_value(
    company_client, company_database, monkeypatch, output
):
    identity = store_company(
        company_database, "Regenerate target", "Existing description"
    )
    llm = RecordingLLM(output)
    monkeypatch.setattr(
        company_enrichment_service, "get_llm_client", lambda _scope: llm
    )
    response = company_client.post(
        "/api/companies/enrichment-runs",
        json={
            "mode": "regenerate_existing",
            "requested_limit": 1,
            "regenerate_confirmed": True,
        },
    )
    assert response.status_code == 200
    current = company_client.get(
        f"/api/companies/enrichment-runs/{response.json()['id']}"
    ).json()
    assert current["failed_items"] == 1
    detail = company_client.get(f"/api/companies/{identity}").json()
    assert detail["ai_description"] == "Existing description"
    assert detail["ai_description_updated_at"] is None


def test_regenerate_excludes_blank_descriptions_and_legacy_generate_skips_ready(
    company_client, company_database, monkeypatch
):
    missing = store_company(company_database, "Pending BOM", "\ufeff \t\n\u00a0")
    ready = store_company(company_database, "Ready Company", "Existing description")
    llm = RecordingLLM()
    monkeypatch.setattr(
        company_enrichment_service, "get_llm_client", lambda _scope: llm
    )
    response = company_client.post(
        "/api/companies/enrichment-runs",
        json={
            "mode": "regenerate_existing",
            "requested_limit": 100,
            "regenerate_confirmed": True,
        },
    )
    assert response.status_code == 200
    items = company_client.get(
        f"/api/companies/enrichment-runs/{response.json()['id']}/items"
    ).json()["items"]
    assert [item["company_id"] for item in items] == [ready]
    assert (
        company_client.get("/api/companies", params={"status": "pending"}).json()[
            "total"
        ]
        == 1
    )
    legacy = company_client.post(
        "/api/companies/enrich-descriptions", json={"company_ids": [missing, ready]}
    )
    assert legacy.status_code == 200
    assert legacy.json()["processed_count"] == 1
    assert legacy.json()["companies"][0]["company_id"] == missing
    assert len(llm.calls) == 2


def _linked_companies(factory, description=None):
    with factory() as db:
        employer = CanonicalEmployer(
            canonical_name="Shared Platform Ltd", normalized_key="shared platform",
            ai_description=description,
        )
        db.add(employer)
        db.flush()
        linked = [
            Company(
                company_id=f"{site}:101", source_site=site, source_company_id="101",
                name=f"{site} subsidiary", canonical_employer_id=employer.id,
                created_at=datetime(2026, 1, day),
            )
            for day, site in enumerate(("jobsdb", "jobstreet_sg"), 1)
        ]
        db.add_all(linked)
        db.flush()
        job = Job(
            job_id="jobsdb:501", company_id=linked[0].id, source_site="jobsdb",
            source_job_id="501", title="Platform Engineer", description="Build services",
        )
        db.add(job)
        db.commit()
        return employer.id, linked[0].id, linked[1].id, job.id


def test_shared_description_pagination_lookup_job_detail_export_and_selection(
    company_client, company_database,
):
    description = "One shared profile for both markets."
    employer_id, hk, sg, job_id = _linked_companies(company_database, description)
    independent = store_company(company_database, "Independent", None)
    pages = [
        company_client.get(
            "/api/companies", params={"status": "all", "page": page, "page_size": 1},
        ).json()
        for page in (1, 2, 3)
    ]
    assert all(page["total"] == 2 and page["total_pages"] == 2 for page in pages)
    assert pages[0]["items"][0]["id"] == independent
    assert pages[2]["items"] == []
    grouped, = pages[1]["items"]
    assert grouped["canonical_employer_id"] == str(employer_id)
    assert grouped["ai_description"] == description
    assert {row["id"] for row in grouped["linked_companies"]} == {str(hk), str(sg)}
    for label in ("Shared Platform", "jobsdb subsidiary", "jobstreet_sg subsidiary"):
        response = company_client.get("/api/companies", params={"q": label, "status": "ready"})
        assert response.json()["items"] == [grouped]
    detail = company_client.get(f"/api/jobs/{job_id}")
    assert detail.status_code == 200, detail.text
    assert detail.json()["company_ai_description"] == description
    export = company_client.post("/api/jobs/search/export", json={
        "scope": {"layers": [{"client_id": "all"}]}, "include_facets": False,
    })
    assert export.status_code == 200, export.text
    row, = list(csv.DictReader(StringIO(export.text)))
    assert row["company_ai_description"] == description
    with company_database() as db:
        service = CompanyEnrichmentRunService(db)
        assert db.get(Job, job_id).company_ai_description == description
        pending = service.create_pending_run(requested_limit=100)
        assert [str(item.company_id) for item in pending.items] == [independent]
        refresh = service.create_pending_run(mode="regenerate_existing", requested_limit=100)
        only, = refresh.items
        assert only.canonical_employer_id == employer_id
        assert only.company_id in {hk, sg}
        assert service.list_run_items_or_none(refresh.id, company_ids=[sg]) == [only]
        assert service.list_run_items_or_none(refresh.id, company_ids=[hk]) == [only]


@pytest.mark.parametrize("relink", [False, True])
async def test_provider_batch_retains_employer_and_ignores_duplicate_results(
    company_database, monkeypatch, relink,
):
    employer_id, hk, sg, _ = _linked_companies(company_database)
    with company_database() as db:
        service = CompanyEnrichmentRunService(db)
        run = service.create_pending_run(
            company_ids=[str(hk), str(sg), str(hk)], requested_limit=10, execution_mode="batch",
        )
        db.commit()
        assert run.total_items == run.pending_items == 1
        assert run.items[0].canonical_employer_id == employer_id
        run_id = run.id

    class Adapter:
        async def submit_batch(self, batch_items, **kwargs):
            batch_item, = batch_items
            assert batch_item.custom_id == str(employer_id)
            assert batch_item.metadata["company_id"] == str(hk)
            return {"provider_batch_id": "isolated-batch"}

        async def poll_batch(self, batch_id):
            assert batch_id == "isolated-batch"
            return {
                "status": "completed",
                "results": [
                    {"custom_id": str(employer_id), "parsed_output": {"ai_description": text}}
                    for text in ("Shared platform business.", "Duplicate result must not replace it.")
                ],
            }

    adapter = Adapter()
    monkeypatch.setattr(
        CompanyEnrichmentService, "_sync_linked_company_jobs_best_effort", lambda *_: None
    )
    submitted = await canonical_employer_enrichment_flow.fn(
        run_id, execution_mode="batch", session_factory=company_database, batch_adapter=adapter,
    )
    assert submitted["submitted_items"] == 1
    if relink:
        with company_database() as db:
            new_owner = CanonicalEmployer(canonical_name="Other", normalized_key="other")
            db.add(new_owner)
            db.flush()
            db.get(Company, hk).canonical_employer_id = new_owner.id
            db.commit()

    await poll_batch_enrichment_runs_flow.fn(
        session_factory=company_database, company_batch_adapter=adapter,
    )
    with company_database() as db:
        saved = db.get(CompanyEnrichmentRun, run_id)
        if relink:
            assert saved.status == "failed"
            assert all(company.ai_description is None for company in db.query(Company))
            assert all(owner.ai_description is None for owner in db.query(CanonicalEmployer))
            retry = CompanyEnrichmentRunService(db).create_retry_run_from_failed_items(run_id)
            only, = retry.items
            assert only.canonical_employer_id == employer_id
            assert only.company_id == sg
        else:
            assert saved.status == "completed"
            assert saved.completed_items == 1
            assert db.get(CanonicalEmployer, employer_id).ai_description == "Shared platform business."
            assert db.get(Company, hk).ai_description == db.get(Company, sg).ai_description
