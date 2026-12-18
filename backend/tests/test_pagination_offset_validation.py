"""Public offset domains and recovery over guarded, owned PostgreSQL."""

from datetime import UTC, datetime
import os
from uuid import UUID

from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError
import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import ai, companies, crawl_jobs, jobs
from app.api.query_limits import POSTGRESQL_MAX_LIMIT
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.database import Base, get_db
from app.models import EnrichmentRun, EnrichmentRunItem, Job
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.schemas.job_search import JobSearchRequestSchema
from tests.db_test_helpers import bootstrap_database
from tests.test_salary_search_ranges import seed_salary_jobs, snapshot
from tests.test_dispatch_plan_service import _classification_fixture, _listing_content, _ready


MAX_OFFSET = POSTGRESQL_MAX_LIMIT
MESSAGE = "page exceeds the supported offset for page_size"
PAGED_PATHS = ["/api/jobs/search", "/api/companies", "/api/crawl-jobs/tasks", "/api/ai/runs/offset-run/items"]


def seed_offsets(db):
    seed_salary_jobs(db)
    job = db.query(Job).filter(Job.title == "wide").one()
    run = EnrichmentRun(id="offset-run", source_type="manual", status="completed",
                        job_ids=[str(job.id)], total_items=1, pending_items=0, completed_items=1)
    db.add(run)
    db.flush()
    db.add(EnrichmentRunItem(id="offset-item", run_id=run.id, job_id=job.id, position=0, status="completed"))
    now = datetime(2026, 10, 10, 8, tzinfo=UTC)
    service = DispatchPlanService(db, clock=lambda: now)
    prepared = service.prepare(_listing_content(_classification_fixture()), readiness=_ready(now),
                               prepared_by="owned-offset-fixture")
    task = CrawlJobRepository().create_crawl_job(
        db, crawl_job_id=UUID(int=204), source_site="jobsdb", trigger_type="manual",
        status="completed", request_payload={"crawl_phase": "listing", "crawl_mode": "headless"},
        dispatch_plan_id=prepared.plan.plan_id, dispatch_plan_fingerprint=prepared.plan.plan_fingerprint,
    )
    service.consume(prepared.plan.plan_id, crawl_job_id=task.id,
                    confirmation_token=prepared.confirmation_token,
                    expected_plan_fingerprint=prepared.plan.plan_fingerprint)
    task.started_at = task.completed_at = now
    db.flush()


def app_for_pages():
    app = FastAPI()
    app.include_router(jobs.router, prefix="/api")
    app.include_router(companies.router, prefix="/api")
    app.include_router(crawl_jobs.router, prefix="/api")
    app.include_router(ai.router)
    return app


@pytest.fixture(scope="module")
def offset_database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Offset tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        with factory() as db:
            seed_offsets(db)
            db.commit()
        yield factory
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture()
def offset_context(offset_database):
    app = app_for_pages()
    def session():
        with offset_database() as db:
            yield db
    app.dependency_overrides[get_db] = session
    with offset_database() as db:
        before = snapshot(db)
    with TestClient(app) as client:
        yield offset_database, client
    with offset_database() as db:
        assert snapshot(db) == before


def query_params(page, size, path):
    params = {"page": page, "page_size": size}
    if path == "/api/companies":
        params["status"] = "all"
    return params


def post_body(page, size, mode="lexical"):
    return {"scope": {"layers": []}, "page": page, "page_size": size,
            "retrieval_mode": mode, "include_facets": False}


@pytest.mark.parametrize("size", [1, 20, 100])
def test_schema_rejects_offset_overflow_for_actual_page_size(size):
    with pytest.raises(ValidationError, match=MESSAGE):
        JobSearchRequestSchema.model_validate(post_body(MAX_OFFSET // size + 2, size))


@pytest.mark.parametrize("size", [1, 20, 100])
def test_schema_keeps_exact_legal_page_boundary(size):
    page = MAX_OFFSET // size + 1
    request = JobSearchRequestSchema.model_validate(post_body(page, size))
    assert request.page == page
    assert (request.page - 1) * request.page_size <= MAX_OFFSET


@pytest.mark.integration
@pytest.mark.parametrize("path", PAGED_PATHS)
@pytest.mark.parametrize("size", [1, 20, 100])
def test_query_overflow_is422_before_sql_with_next_read_recovery(offset_context, path, size):
    factory, client = offset_context
    statements = []
    def record(_conn, _cursor, statement, _parameters, _context, _executemany):
        statements.append(statement)
    event.listen(factory.kw["bind"], "before_cursor_execute", record)
    try:
        result = client.get(path, params=query_params(MAX_OFFSET // size + 2, size, path))
    finally:
        event.remove(factory.kw["bind"], "before_cursor_execute", record)
    assert result.status_code == 422, result.text
    assert statements == []
    assert any(error["loc"] == ["query", "page"] and MESSAGE in error["msg"] for error in result.json()["detail"])
    normal = client.get(path, params=query_params(1, 1, path))
    assert normal.status_code == 200, normal.text
    assert normal.json()["page"] == 1
    assert normal.json()["total"] == (6 if path == "/api/jobs/search" else 1)
    key = "jobs" if path == "/api/jobs/search" else "items"
    assert len(normal.json()[key]) == 1


@pytest.mark.integration
@pytest.mark.parametrize("path", PAGED_PATHS)
@pytest.mark.parametrize("size", [1, 20, 100])
def test_query_exact_legal_boundary_remains200_with_truthful_total(offset_context, path, size):
    _factory, client = offset_context
    page = MAX_OFFSET // size + 1
    result = client.get(path, params=query_params(page, size, path))
    assert result.status_code == 200, result.text
    data = result.json()
    assert data["page"] == page and data["page_size"] == size
    assert data["total"] == (6 if path == "/api/jobs/search" else 1)
    key = "jobs" if path == "/api/jobs/search" else "items"
    assert data[key] == []


@pytest.mark.integration
@pytest.mark.parametrize("endpoint", ["search", "search/export"])
@pytest.mark.parametrize("mode", ["lexical", "semantic", "hybrid"])
def test_post_overflow_rejects_before_sql_and_ranked_delegation(offset_context, monkeypatch, endpoint, mode):
    factory, client = offset_context
    statements, delegated = [], []
    def record(_conn, _cursor, statement, _parameters, _context, _executemany):
        statements.append(statement)
    async def unexpected(*_args, **_kwargs):
        delegated.append(True)
        raise RuntimeError("Unexpected ranked delegation")
    monkeypatch.setattr(jobs, "_search_via_retrieval_api", unexpected)
    monkeypatch.setattr(jobs, "_export_via_retrieval_api", unexpected)
    event.listen(factory.kw["bind"], "before_cursor_execute", record)
    try:
        result = client.post(f"/api/jobs/{endpoint}", json=post_body(MAX_OFFSET // 20 + 2, 20, mode))
    finally:
        event.remove(factory.kw["bind"], "before_cursor_execute", record)
    assert result.status_code == 422, result.text
    assert any(MESSAGE in error["msg"] for error in result.json()["detail"])
    assert statements == [] and delegated == []
    normal = client.post("/api/jobs/search", json=post_body(1, 2))
    assert normal.status_code == 200 and normal.json()["total"] == 6
    assert len(normal.json()["jobs"]) == 2 and delegated == []


@pytest.mark.integration
@pytest.mark.parametrize("size", [1, 20, 100])
def test_post_legal_boundary_preserves_empty_page_and_all_scope_export(offset_context, size):
    _factory, client = offset_context
    page = MAX_OFFSET // size + 1
    result = client.post("/api/jobs/search", json=post_body(page, size))
    assert result.status_code == 200, result.text
    assert result.json()["jobs"] == [] and result.json()["total"] == 6
    assert result.json()["page"] == page and result.json()["page_size"] == size
    exported = client.post("/api/jobs/search/export", json=post_body(page, size))
    assert exported.status_code == 200, exported.text
    assert exported.headers["x-export-row-count"] == "6"
    assert len(exported.text.strip().splitlines()) == 7


@pytest.mark.integration
def test_job_skip_domain_and_ai_omitted_page_compatibility(offset_context):
    factory, client = offset_context
    statements = []
    def record(_conn, _cursor, statement, _parameters, _context, _executemany):
        statements.append(statement)
    event.listen(factory.kw["bind"], "before_cursor_execute", record)
    try:
        result = client.get("/api/jobs", params={"skip": MAX_OFFSET + 1})
    finally:
        event.remove(factory.kw["bind"], "before_cursor_execute", record)
    assert result.status_code == 422, result.text
    assert result.json()["detail"][0]["loc"] == ["query", "skip"]
    assert statements == []
    edge = client.get("/api/jobs", params={"skip": MAX_OFFSET})
    assert edge.status_code == 200 and edge.json() == []
    normal = client.get("/api/jobs", params={"skip": 0, "limit": 2})
    assert normal.status_code == 200 and len(normal.json()) == 2
    legacy = client.get("/api/ai/runs/offset-run/items")
    assert legacy.status_code == 200 and set(legacy.json()) == {"items"}
    assert [item["id"] for item in legacy.json()["items"]] == ["offset-item"]
    missing = client.get("/api/ai/runs/missing/items", params={"page": MAX_OFFSET + 1, "page_size": 1})
    assert missing.status_code == 404 and missing.json() == {"detail": "Run not found"}
