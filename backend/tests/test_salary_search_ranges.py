"""Salary window validation and preserved overlap on owned PostgreSQL."""

import csv
from io import StringIO
import os

from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import jobs as jobs_api
from app.database import Base, get_db
from app.models import Company, Job
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.schemas.job_search import (
    JobSearchFacetsRequestSchema, JobSearchFiltersSchema, JobSearchRequestSchema,
)
from tests.db_test_helpers import bootstrap_database


MESSAGE = "salary_min must be less than or equal to salary_max"
BOUNDS = {
    "wide": (20000, 100000), "zero": (0, 0), "exact": (40000, 40000),
    "minimum-only": (50000, None), "maximum-only": (None, 30000), "unknown": (None, None),
}
WINDOWS = [
    ({}, set(BOUNDS)),
    ({"salary_min": 0, "salary_max": 0}, {"zero"}),
    ({"salary_min": 40000, "salary_max": 40000}, {"wide", "exact"}),
    ({"salary_min": 100000, "salary_max": 100000}, {"wide"}),
    ({"salary_min": 100001, "salary_max": 100001}, set()),
    ({"salary_min": 0}, set(BOUNDS) - {"unknown"}),
    ({"salary_max": 50000}, set(BOUNDS) - {"unknown"}),
    ({"salary_min": 40000, "salary_max": 50000}, {"wide", "exact", "minimum-only"}),
    ({"salary_min": 0, "salary_max": 200000}, set(BOUNDS) - {"unknown"}),
]


def body(filters, mode="lexical"):
    return {"scope": {"layers": [{"client_id": "salary", "structured_filters": filters}]},
            "retrieval_mode": mode, "page_size": 100, "include_facets": False}


@pytest.mark.parametrize("model", [JobSearchFiltersSchema, JobSearchRequestSchema, JobSearchFacetsRequestSchema])
@pytest.mark.parametrize("bounds", [{"salary_min": 1, "salary_max": 0}, {"salary_min": 90000, "salary_max": 30000}])
def test_inverted_salary_window_is_rejected_at_shared_schema(model, bounds):
    payload = bounds if model is JobSearchFiltersSchema else body(bounds)
    with pytest.raises(ValidationError, match=MESSAGE):
        model.model_validate(payload)


@pytest.mark.parametrize("bounds", [{}, {"salary_min": 0, "salary_max": 0}, {"salary_min": 5},
                                   {"salary_max": 0}, {"salary_min": "", "salary_max": " "}])
def test_valid_salary_window_keeps_blank_zero_and_open_bounds(bounds):
    filters = JobSearchFiltersSchema.model_validate(bounds)
    assert filters.salary_min == (None if bounds.get("salary_min") == "" else bounds.get("salary_min"))
    assert filters.salary_max == (None if bounds.get("salary_max") == " " else bounds.get("salary_max"))


@pytest.fixture(scope="module")
def salary_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Salary tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def seed_salary_jobs(db):
    company = Company(company_id="salary-company", source_site="jobsdb", source_company_id="salary-company", name="Salary evidence company")
    for name, (minimum, maximum) in {**BOUNDS, "deleted": (0, 200000)}.items():
        job = Job(job_id=f"salary-{name}", source_site="jobsdb", source_job_id=f"salary-{name}",
                  company=company, title=name, description="Salary Python evidence",
                  salary_min=minimum, salary_max=maximum, salary_currency="HKD", is_deleted=name == "deleted")
        db.add(job)
        db.flush()
        db.add(JobSourceAttributeProjection(job_id=job.id, source_site="jobsdb", evidence_hash="a" * 64))
    db.flush()


@pytest.fixture()
def salary_context(salary_engine):
    db = sessionmaker(bind=salary_engine, expire_on_commit=False)()
    seed_salary_jobs(db)
    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    try:
        with TestClient(app, raise_server_exceptions=False) as client:
            yield db, client
    finally:
        db.rollback()
        db.close()


def snapshot(db):
    return {table.name: db.execute(text(
        f'SELECT COALESCE(jsonb_agg(value ORDER BY value::text), \'[]\'::jsonb) FROM '
        f'(SELECT to_jsonb(row) AS value FROM "{table.name}" AS row) AS rows'
    )).scalar_one() for table in Base.metadata.sorted_tables}


@pytest.mark.integration
@pytest.mark.parametrize("endpoint", ["search", "search/facets", "search/export"])
@pytest.mark.parametrize("mode", ["lexical", "semantic", "hybrid"])
def test_invalid_later_layer_fails_before_sql_or_ranked_delegation(salary_context, monkeypatch, endpoint, mode):
    db, client = salary_context
    before = snapshot(db)
    statements = []
    delegated = []
    def record(_conn, _cursor, statement, _parameters, _context, _executemany):
        statements.append(statement)
    async def unexpected(*_args, **_kwargs):
        delegated.append(True)
        raise RuntimeError("Invalid salary scope reached retrieval delegation")
    monkeypatch.setattr(jobs_api, "_search_via_retrieval_api", unexpected)
    monkeypatch.setattr(jobs_api, "_export_via_retrieval_api", unexpected)
    payload = body({"salary_min": 90000, "salary_max": 30000}, mode)
    payload["scope"]["layers"].insert(0, {"client_id": "prior", "structured_filters": {"salary_min": 0}})
    event.listen(db.bind, "before_cursor_execute", record)
    try:
        result = client.post(f"/api/jobs/{endpoint}", json=payload)
    finally:
        event.remove(db.bind, "before_cursor_execute", record)
    assert result.status_code == 422, result.text
    assert statements == []
    assert delegated == []
    assert any(MESSAGE in error["msg"] and error["loc"] == ["body", "scope", "layers", 1, "structured_filters"]
               for error in result.json()["detail"])
    assert snapshot(db) == before
    recovered = client.post("/api/jobs/search", json=body({"salary_min": 40000, "salary_max": 40000}))
    assert recovered.status_code == 200, recovered.text
    assert {job["title"] for job in recovered.json()["jobs"]} == {"wide", "exact"}


@pytest.mark.integration
def test_legacy_get_rejects_inverted_salary_with_zero_query_and_recovers(salary_context):
    db, client = salary_context
    before = snapshot(db)
    statements = []
    def record(_conn, _cursor, statement, _parameters, _context, _executemany):
        statements.append(statement)
    event.listen(db.bind, "before_cursor_execute", record)
    try:
        result = client.get("/api/jobs/search", params={"salary_min": 90000, "salary_max": 30000})
    finally:
        event.remove(db.bind, "before_cursor_execute", record)
    assert result.status_code == 422, result.text
    assert any(MESSAGE in error["msg"] for error in result.json()["detail"])
    assert statements == []
    assert snapshot(db) == before
    recovered = client.get("/api/jobs/search", params={"salary_min": 0, "salary_max": 0})
    assert recovered.status_code == 200, recovered.text
    assert [job["title"] for job in recovered.json()["jobs"]] == ["zero"]


@pytest.mark.integration
@pytest.mark.parametrize(("filters", "expected"), WINDOWS)
def test_valid_salary_membership_agrees_on_search_get_facets_and_csv(salary_context, filters, expected):
    db, client = salary_context
    before = snapshot(db)
    payload = body(filters)
    result = client.post("/api/jobs/search", json=payload)
    assert result.status_code == 200, result.text
    assert result.json()["total"] == len(expected)
    assert {job["title"] for job in result.json()["jobs"]} == expected
    for key, value in filters.items():
        assert result.json()["applied_scope"]["layers"][0]["structured_filters"][key] == value
    legacy = client.get("/api/jobs/search", params={**filters, "page_size": 100})
    assert legacy.status_code == 200, legacy.text
    assert {job["title"] for job in legacy.json()["jobs"]} == expected
    facets = client.post("/api/jobs/search/facets", json=payload)
    assert facets.status_code == 200, facets.text
    assert next(item["count"] for item in facets.json()["sources"] if item["id"] == "jobsdb") == len(expected)
    exported = client.post("/api/jobs/search/export", json=payload)
    assert exported.status_code == 200, exported.text
    rows = list(csv.DictReader(StringIO(exported.text)))
    assert {row["title"] for row in rows} == expected
    assert exported.headers["X-Export-Row-Count"] == str(len(expected))
    assert all(row["salary_currency"] == "HKD" for row in rows)
    assert snapshot(db) == before


@pytest.mark.integration
def test_valid_salary_layer_intersection_remains_inclusive(salary_context):
    db, client = salary_context
    before = snapshot(db)
    payload = body({"salary_min": 40000, "salary_max": 50000})
    payload["scope"]["layers"].insert(0, {"client_id": "prior", "structured_filters": {"salary_min": 80000, "salary_max": 90000}})
    for endpoint in ["search", "search/facets", "search/export"]:
        result = client.post(f"/api/jobs/{endpoint}", json=payload)
        assert result.status_code == 200, result.text
        if endpoint == "search":
            assert [job["title"] for job in result.json()["jobs"]] == ["wide"]
        elif endpoint == "search/facets":
            assert next(item["count"] for item in result.json()["sources"] if item["id"] == "jobsdb") == 1
        else:
            assert [row["title"] for row in csv.DictReader(StringIO(result.text))] == ["wide"]
    assert snapshot(db) == before
