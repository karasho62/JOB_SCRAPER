"""Real PG search payload/parity, cold ORM guards and same-Session full reads."""

from contextlib import contextmanager
import csv
from datetime import datetime
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.orm import sessionmaker

from app.api import jobs as jobs_api, retrieval
from app.api.jobs_routes import search as search_routes
from app.database import Base, get_db
from app.models import Company, Job
from app.models.source_job_attributes import (
    JobEmploymentType, JobSourceClassificationPath, JobSourceClassificationPathNode,
)
from app.schemas.job_search import JobSearchScopeSchema
from app.search.embedding_contract import EMBEDDING_DIMENSIONS
from app.services import retrieval_service
from app.services.retrieval_client import RetrievalClient
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration

WIDE = '原始資料 AI "quoted",\n' * 1024
MODES = [("lexical", "Python"), ("semantic", ""), ("hybrid", ""),
         ("semantic", "Python"), ("hybrid", "Python")]
PATHS = ["/api/jobs", "/api/internal/jobs"]
UNUSED_COLUMNS = ["jobs_raw_data", "jobs_ai_summary", "jobs_experience_summary",
                  "companies_ai_description"]


class ControlledModel:
    def encode(self, _value, *, normalize_embeddings):
        assert normalize_embeddings is True
        return [1.0] + [0.0] * (EMBEDDING_DIMENSIONS - 1)


def seed(db):
    companies = [Company(company_id=f"projection-company-{i}", source_site="jobsdb",
        source_company_id=f"projection-company-{i}", name=f'平台 "Company" {i}',
        website=f"https://example.org/company/{i}", ai_description=f"Company-{i}:" + WIDE)
        for i in range(2)]
    db.add_all(companies)
    db.flush()
    for i in range(42):
        description = None if i == 41 else "Description " + "完整職責 " * 100 + ("Rust" if i == 0 else "Python")
        job = Job(job_id=f"projection-{i:03d}", source_site="manual" if i % 3 == 0 else "jobsdb",
            source_job_id=f"projection-{i:03d}", company_id=companies[i % 2].id,
            title=f"Role {i:03d}", description=description, raw_data={"unused": WIDE,
                "canonical_job_url": f"https://example.org/job/{i}",
                "expiry_date": "2099-12-31T00:00:00Z", "is_expired": False},
            ai_summary=f"Job-{i}:" + WIDE, experience_summary=f"Experience-{i}:" + WIDE,
            experience_evidence=None if i == 0 else ["完整職責", "0–2 years"],
            experience_level="entry_level", experience_min_years=0, experience_max_years=2,
            employment_type="Full-time", location="Hong Kong / 中文", salary_range="0–30000",
            salary_min=0, salary_max=30000, salary_currency="HKD",
            posted_date=datetime(2026, 10, 8, 12, 30, i))
        db.add(job)
        db.flush()
        db.add(JobEmploymentType(job_id=job.id, employment_type_code="full_time",
                                 provenance={"fixture": "browser-projection"}))
        if i == 1:
            path = JobSourceClassificationPath(job_id=job.id, source_site="jobsdb",
                source_order=0, path_fingerprint="a" * 64, is_primary=True,
                primary_basis="fixture", provenance={"fixture": True})
            db.add(path)
            db.flush()
            db.add(JobSourceClassificationPathNode(path_id=path.id, source_site="jobsdb",
                source_position=0, native_depth=0, source_classification_id="jobsdb:projection",
                native_id="projection", label="Platform / 系統"))
    db.add(Job(job_id="projection-deleted", company_id=companies[0].id,
               title="Deleted", description="Python", is_deleted=True))
    db.flush()


@pytest.fixture(scope="module")
def projection_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Browser projection requires a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture()
def context(projection_engine, monkeypatch):
    db = sessionmaker(bind=projection_engine, expire_on_commit=False)()
    seed(db)
    db.expunge_all()
    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.include_router(retrieval.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    monkeypatch.setattr(retrieval_service.RetrievalService, "_get_query_embedding_model", lambda _self: ControlledModel())
    monkeypatch.setattr(jobs_api, "RetrievalClient", lambda **_kwargs: RetrievalClient(
        base_url="http://testserver", transport=httpx.ASGITransport(app=app)))
    try:
        with TestClient(app) as client:
            yield db, client
    finally:
        db.rollback()
        db.close()


def snapshot(db):
    result = {}
    for table in Base.metadata.sorted_tables:
        rows = [json.dumps(dict(row._mapping), default=str, ensure_ascii=False, sort_keys=True)
                for row in db.execute(select(table))]
        result[table.name] = {"count": len(rows), "sha256": sha256("\n".join(sorted(rows)).encode()).hexdigest()}
    return result


@contextmanager
def capture_selects(db):
    statements = []

    def capture(_connection, _cursor, statement, params, _context, _many):
        if statement.lstrip().upper().startswith("SELECT"):
            statements.append((statement, params))

    event.listen(db.bind, "before_cursor_execute", capture)
    try:
        yield statements
    finally:
        event.remove(db.bind, "before_cursor_execute", capture)


@contextmanager
def unprojected(monkeypatch):
    with monkeypatch.context() as patch:
        for module in (jobs_api, search_routes, retrieval_service):
            patch.setattr(module, "prepare_browser_page_query", lambda query: query, raising=False)
        yield


def selected_cells(db, statements):
    queries = [(sql, params) for sql, params in statements
               if sql.startswith("SELECT jobs.") and "JOIN companies" in sql]
    assert len(queries) == 1, [sql for sql, _params in statements]
    sql, params = queries[0]
    result = db.connection().exec_driver_sql(sql, params)
    columns = list(result.keys())
    rows = result.fetchall()
    cell_bytes = sum(len(json.dumps(cell, ensure_ascii=False, default=str, separators=(",", ":")).encode())
                     for row in rows for cell in row)
    return {"columns": columns, "rows": len(rows), "selected_cell_utf8_bytes": cell_bytes,
            "select_count": len(statements), "sql": sql}


def body(mode, expression):
    return {"scope": {"layers": [{"client_id": "projection", "text_expression": expression,
        "structured_filters": {}}]}, "retrieval_mode": mode, "page": 2,
        "page_size": 7, "include_facets": True, "fold_duplicates": False}


@pytest.mark.parametrize("prefix", PATHS)
@pytest.mark.parametrize(("mode", "expression"), MODES)
def test_search_response_parity_and_actual_selected_payload(context, monkeypatch, prefix, mode, expression):
    db, client = context
    before = snapshot(db)
    payload = body(mode, expression)
    with unprojected(monkeypatch), capture_selects(db) as original_sql:
        original = client.post(f"{prefix}/search", json=payload)
    assert original.status_code == 200, original.text
    original_cells = selected_cells(db, original_sql)
    db.expunge_all()
    with capture_selects(db) as current_sql:
        current = client.post(f"{prefix}/search", json=payload)
    assert current.status_code == 200, current.text
    assert current.json() == original.json()
    current_cells = selected_cells(db, current_sql)
    assert current_cells["select_count"] <= original_cells["select_count"]
    assert current_cells["rows"] == original_cells["rows"]
    assert len(current.json()["jobs"]) == 7
    assert all(len(job["description"] or "") <= 203 for job in current.json()["jobs"])
    assert all(job["employment_types"][0]["code"] == "full_time" for job in current.json()["jobs"])
    assert snapshot(db) == before
    evidence_dir = os.getenv("BROWSER_PROJECTION_EVIDENCE_DIR")
    if evidence_dir:
        destination = Path(evidence_dir) / f"{os.environ['BROWSER_PROJECTION_EVIDENCE_LABEL']}-{prefix.rsplit('/', 2)[-2]}-{mode}-{'text' if expression else 'empty'}.json"
        destination.write_text(json.dumps({"baseline": original_cells, "current": current_cells,
            "response_sha256": sha256(current.content).hexdigest(), "full_table_equality": True,
            "tables": len(before), "payload": payload}, indent=2) + "\n")
    assert all(column in original_cells["columns"] for column in UNUSED_COLUMNS)
    assert not set(UNUSED_COLUMNS).intersection(current_cells["columns"])
    assert current_cells["selected_cell_utf8_bytes"] < original_cells["selected_cell_utf8_bytes"] * 0.15


@pytest.mark.parametrize(("mode", "expression"), MODES)
def test_same_session_search_then_csv_and_detail_keep_full_facts(context, monkeypatch, mode, expression):
    db, client = context
    before = snapshot(db)
    payload = body(mode, expression)
    with unprojected(monkeypatch):
        original_csv = client.post("/api/jobs/search/export", json=payload)
        original_search = client.post("/api/jobs/search", json=payload)
        identifier = original_search.json()["jobs"][0]["id"]
        original_detail = client.get(f"/api/jobs/{identifier}")
    assert original_csv.status_code == original_search.status_code == original_detail.status_code == 200
    db.expunge_all()
    search = client.post("/api/jobs/search", json=payload)
    exported = client.post("/api/jobs/search/export", json=payload)
    detail = client.get(f"/api/jobs/{identifier}")
    assert search.status_code == exported.status_code == detail.status_code == 200
    assert search.json() == original_search.json()
    assert exported.content == original_csv.content
    assert detail.json() == original_detail.json()
    rows = list(csv.DictReader(StringIO(exported.text)))
    assert len(rows) > payload["page_size"]
    assert exported.headers["x-export-row-count"] == str(len(rows))
    assert all(WIDE in row["ai_summary"] and WIDE in row["company_ai_description"]
               and WIDE in row["experience_summary"] for row in rows)
    assert len(detail.json()["description"]) > 200
    assert WIDE in detail.json()["company_ai_description"]
    assert detail.json()["expiry_date"] == "2099-12-31T00:00:00Z"
    assert snapshot(db) == before


def test_cold_page_guards_unused_scalars_without_changing_ordinary_model_loads(context):
    db, _client = context
    scope = JobSearchScopeSchema(layers=[])
    rows, total = jobs_api.execute_search_page(jobs_api._build_query_from_scope(db, scope), page=1, page_size=42)
    assert total == 42
    assert any(job.description is None for job, _company in rows)
    assert any(job.source_classification_paths for job, _company in rows)
    job, company = rows[0]
    with pytest.raises(InvalidRequestError, match="raiseload"):
        _ = job.raw_data
    with pytest.raises(InvalidRequestError, match="raiseload"):
        _ = company.ai_description
    full_job = db.query(Job).filter(Job.id == job.id).one()
    full_company = db.query(Company).filter(Company.id == company.id).one()
    assert full_job is job and full_company is company
    assert full_job.raw_data["unused"] == WIDE and WIDE in full_company.ai_description


@pytest.mark.parametrize("mode", ["lexical", "semantic", "hybrid"])
def test_empty_and_out_of_range_reads_preserve_totals(context, mode):
    db, client = context
    payload = body(mode, "Python")
    before = snapshot(db)
    response = client.post("/api/jobs/search", json=payload)
    assert response.status_code == 200
    total = response.json()["total"]
    payload["page"] = 100
    out_of_range = client.post("/api/jobs/search", json=payload)
    assert out_of_range.status_code == 200 and out_of_range.json()["jobs"] == []
    assert out_of_range.json()["total"] == total
    payload["scope"]["layers"][0]["structured_filters"] = {"source_site": "offertoday"}
    empty = client.post("/api/jobs/search", json=payload)
    assert empty.status_code == 200 and empty.json()["jobs"] == []
    assert empty.json()["total"] == 0 and empty.json()["total_pages"] == 0
    assert snapshot(db) == before
