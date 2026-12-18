"""Actual PG/HTTP CSV bytes and bounded source identity reads in every mode."""
import csv
from contextlib import contextmanager
from datetime import datetime
from io import StringIO
import json
import os

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest
from sqlalchemy import create_engine, event, inspect
from sqlalchemy.engine import make_url

from app.api import jobs as jobs_api, retrieval
from app.database import Base, build_application_session_factory, get_db
from app.models import Company, Job
from app.schemas.job_search import JobSearchRequestSchema
from app.search.deterministic_order import apply_deterministic_lexical_order
from app.search.embedding_contract import EMBEDDING_DIMENSIONS
from app.search.semantic_query import build_semantic_candidate_scope
from app.services.retrieval_client import RetrievalClient
from app.services.retrieval_service import RetrievalService
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


URL_CASES = [
    ("jobsdb", "123", None, "https://hk.jobsdb.com/job/123"),
    ("ctgoodjobs", "ctgoodjobs:123", None, "https://jobs.ctgoodjobs.hk/job/123"),
    ("offertoday", "offertoday:123", None, "https://www.offertoday.com/hk/job/123"),
    ("manual", "manual:123", {"url": "https://example.org/ignored"}, ""),
    # Never invent a JobsDB URL for a Source absent from the registry.
    ("future_source", "future_source:123", None, ""),
    ("linkedin", "linkedin:123", None, "https://www.linkedin.com/jobs/view/123"),
    ("jobstreet_sg", "jobstreet_sg:123", None, "https://sg.jobstreet.com/job/123"),
    ("jobsdb", "canonical", {"canonical_job_url": "https://example.org/canonical?x=1"}, "https://example.org/canonical?x=1"),
    ("ctgoodjobs", "job-url", {"job_url": "https://example.org/job-url"}, "https://example.org/job-url"),
    ("offertoday", "url", {"url": "https://example.org/url"}, "https://example.org/url"),
    ("jobsdb", "invalid", {"canonical_job_url": "invalid", "url": "https://example.org/valid"}, "https://example.org/valid"),
    ("jobsdb", "json-string", json.dumps({"canonical_job_url": "https://example.org/json"}), "https://example.org/json"),
]
CSV_FIELDS = [
    "job_id", "original_job_url", "title", "company_name", "location",
    "employment_type", "posted_date", "expiry_date", "is_expired", "salary_range",
    "salary_min", "salary_max", "salary_currency", "source_classification_name",
    "source_subclassification_name", "ai_summary", "experience_level",
    "experience_min_years", "experience_max_years", "experience_summary", "skills",
    "company_ai_description", "description_text",
]


class ControlledModel:
    def encode(self, value, *, normalize_embeddings):
        assert value == "Python" and normalize_embeddings is True
        return [1.0] + [0.0] * (EMBEDDING_DIMENSIONS - 1)


@pytest.fixture(scope="module")
def csv_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("CSV source identity tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def seed_csv_jobs(db, *, repeats=0):
    company = Company(company_id="csv-source-company", source_site="jobsdb",
        source_company_id="csv-source-company", name='平台 "Company",\nSecond line',
        ai_description='Company AI 中文,\n"quoted"')
    db.add(company)
    db.flush()
    cases = [(source, key, raw) for source, key, raw, _url in URL_CASES]
    cases.extend(("jobsdb", f"repeat-{index:05d}", None) for index in range(repeats))
    for index, (source, key, raw) in enumerate(cases):
        row = Job(job_id=key, source_site=source, source_job_id=f"source-{index:05d}",
            company_id=company.id, title=f"CSV role {index:05d}",
            description=f'Python CSV 中文, "quoted"\nsecond line {index}', raw_data=raw,
            posted_date=datetime(2026, 10, 8), salary_currency="HKD", salary_min=20000, salary_max=30000)
        db.add(row)
        db.flush()
    db.add(Job(job_id="deleted-csv", source_site="jobsdb", source_job_id="deleted-csv",
               company_id=company.id, title="Deleted CSV", description="Python", is_deleted=True))
    db.flush()


@pytest.fixture()
def csv_context(csv_engine, monkeypatch, request):
    db = build_application_session_factory(csv_engine, autoflush=True, expire_on_commit=False)()
    repeats = getattr(request, "param", 0)
    seed_csv_jobs(db, repeats=repeats)
    db.expunge_all()
    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.include_router(retrieval.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    monkeypatch.setattr(RetrievalService, "_get_query_embedding_model", lambda _self: ControlledModel())
    monkeypatch.setattr(jobs_api, "RetrievalClient", lambda **_kwargs: RetrievalClient(
        base_url="http://testserver", transport=httpx.ASGITransport(app=app)))
    try:
        with TestClient(app) as client:
            yield db, client, repeats
    finally:
        db.rollback()
        db.close()


def request_body(mode, expression="", filters=None):
    return {"scope": {"layers": [{"client_id": "csv-source", "text_expression": expression,
        "structured_filters": filters or {}}]}, "retrieval_mode": mode,
        "page": 2, "page_size": 2, "include_facets": False}


def unprepared_csv(db, payload):
    """Compare loader behavior using current serialization without export options.

    Historical byte parity is separately measured against the baseline functions.
    """
    request = JobSearchRequestSchema.model_validate(payload)
    expression = request.scope.layers[0].text_expression
    if request.retrieval_mode == "lexical" or not expression:
        query = jobs_api._build_query_from_scope(db, request.scope)
        rows = apply_deterministic_lexical_order(query).all()
    else:
        query = jobs_api._build_query_from_scope(db, build_semantic_candidate_scope(request.scope))
        rows = apply_deterministic_lexical_order(query).limit(1000).all()
    return jobs_api._serialize_export_rows(jobs_api._build_export_rows_from_results(rows, db=db)).encode()


@contextmanager
def capture_selects(db):
    statements = []

    def capture(_connection, _cursor, statement, _params, _context, _many):
        if statement.lstrip().upper().startswith("SELECT"):
            statements.append(statement)

    event.listen(db.bind, "before_cursor_execute", capture)
    try:
        yield statements
    finally:
        event.remove(db.bind, "before_cursor_execute", capture)


PATHS = ["/api/jobs/search/export", "/api/internal/jobs/search/export"]
MODES = [("lexical", ""), ("semantic", ""), ("hybrid", ""),
         ("semantic", "Python"), ("hybrid", "Python")]


@pytest.mark.parametrize("csv_context", [0, 120], indirect=True)
@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize(("mode", "expression"), MODES)
def test_all_csv_paths_keep_bytes_urls_and_no_per_job_source_reads(csv_context, path, mode, expression):
    db, client, repeats = csv_context
    payload = request_body(mode, expression)
    expected = unprepared_csv(db, payload)
    db.expunge_all()
    with capture_selects(db) as statements:
        response = client.post(path, json=payload)
    assert response.status_code == 200, response.text
    assert response.content == expected
    records = list(csv.DictReader(StringIO(response.text)))
    assert len(records) == len(URL_CASES) + repeats
    assert list(records[0]) == CSV_FIELDS
    expected_indices = {key: index for index, (_source, key, _raw, _url) in enumerate(URL_CASES)}
    expected_indices.update({f"repeat-{index:05d}": len(URL_CASES) + index for index in range(repeats)})
    assert {row["job_id"] for row in records} == set(expected_indices)
    for row in records:
        index = expected_indices[row["job_id"]]
        assert row["title"] == f"CSV role {index:05d}"
        assert row["company_name"] == '平台 "Company",\nSecond line'
        assert row["company_ai_description"] == 'Company AI 中文,\n"quoted"'
        assert row["description_text"] == f'Python CSV 中文, "quoted" second line {index}'
        assert row["posted_date"] == "2026-10-08T00:00:00"
        assert (row["salary_min"], row["salary_max"], row["salary_currency"]) == ("20000", "30000", "HKD")
    assert response.headers["x-export-row-count"] == str(len(records))
    assert response.headers["content-type"] == "text/csv; charset=utf-8"
    assert response.headers["content-disposition"] == 'attachment; filename="job-search-export.csv"'
    urls = {row["job_id"]: row["original_job_url"] for row in records}
    for _source, key, _raw, url in URL_CASES:
        assert urls[key] == url
    assert "deleted-csv" not in urls
    deferred_reads = [sql for sql in statements if sql.startswith("SELECT jobs.source_site AS jobs_source_site")]
    assert deferred_reads == []
    assert len(statements) <= 25, len(statements)


@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize("mode", ["lexical", "semantic", "hybrid"])
def test_empty_exports_keep_headers_and_no_source_fetch(csv_context, path, mode):
    db, client, _repeats = csv_context
    with capture_selects(db) as statements:
        response = client.post(path, json=request_body(mode, "Python", {"salary_min": 100000}))
    assert response.status_code == 200, response.text
    assert response.headers["x-export-row-count"] == "0"
    reader = csv.DictReader(StringIO(response.text))
    assert list(reader) == []
    assert reader.fieldnames == CSV_FIELDS
    assert all(not sql.startswith("SELECT jobs.source_site AS jobs_source_site") for sql in statements)
    assert len(statements) <= 2, len(statements)


def test_normal_query_keeps_source_identity_deferred(csv_context):
    db, _client, _repeats = csv_context
    query = jobs_api._build_query_from_scope(db, JobSearchRequestSchema.model_validate(request_body("lexical")).scope)
    job, _company = query.first()
    assert {"source_site", "source_job_id"}.issubset(inspect(job).unloaded)
