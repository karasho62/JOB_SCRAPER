"""Plain Company name search through production HTTP and owned PostgreSQL."""
from datetime import datetime, timedelta
from hashlib import sha256
import json
import os

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from pathlib import Path

from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import make_url

from app.api import companies as companies_api
from app.database import Base, build_application_session_factory, get_db
from app.models import Company
from app.utils.company_descriptions import has_company_description
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


NAMES = [
    "100% Talent 中文", "1000 Talent 中文", "A100%Talent",
    "Data_Science", "Data Science", "DataXScience", "data_science",
    r"Path\Partners", "PathPartners", r"Mix\_% Labs", "Mix_ab Labs",
    "資料_分析95%", "資料 分析950", "C++ Talent", "Mixed-CASE Talent",
    "Duplicate_Name%", "Duplicate_Name%", "Ordinary Company",
]
QUERIES = ["100%", "%", "Data_Science", "_", r"Path\Partners", "\\",
           r"Mix\_%", "資料_分析", "95%", "mixed-case", "C++", "Duplicate_Name%",
           "absent%", "", None, " "]


def snapshot(db):
    result = {}
    for name in sorted(Base.metadata.tables):
        quoted = db.bind.dialect.identifier_preparer.quote(name)
        rows = db.execute(text(f"SELECT row_to_json(t)::text FROM {quoted} t ORDER BY row_to_json(t)::text")).scalars().all()
        result[name] = {"rows": len(rows), "sha256": sha256(json.dumps(rows).encode()).hexdigest()}
    return result


def seed(db):
    rows = []
    for index, name in enumerate(NAMES):
        row = Company(company_id=f"literal-company-{index}", source_site="manual",
                      source_company_id=f"literal-company-{index}", name=name,
                      ai_description=None if index % 3 == 0 else " \n " if index % 3 == 1 else "Saved Company description",
                      created_at=datetime(2026, 10, 11, 0) + timedelta(minutes=index // 2))
        db.add(row)
        rows.append(row)
    db.add(Company(company_id="literal-company-deleted", name="Data_Science 100% Path\\Partners 資料_分析95%",
                   ai_description="Saved deleted description", is_deleted=True))
    db.flush()
    return rows


@pytest.fixture(scope="module")
def company_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Literal Company search requires a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture()
def company_context(company_engine):
    db = build_application_session_factory(company_engine, autoflush=True, expire_on_commit=False)()
    rows = seed(db)
    app = FastAPI()
    app.include_router(companies_api.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    try:
        with TestClient(app) as client:
            yield db, client, rows
    finally:
        db.rollback()
        db.close()


@pytest.mark.parametrize("status", ["pending", "ready", "all"])
@pytest.mark.parametrize("query", QUERIES)
def test_company_name_query_is_literal_and_keeps_status_pages_and_identity(company_context, query, status):
    db, client, rows = company_context
    before = snapshot(db)
    expected = [row for row in rows if (not query or query.lower() in row.name.lower())
                and (status == "all" or has_company_description(row.ai_description) == (status == "ready"))]
    expected.sort(key=lambda row: (row.created_at, row.id), reverse=True)
    # Production order is pending first, then creation time/UUID descending.
    expected.sort(key=lambda row: has_company_description(row.ai_description))
    params = {"status": status, "page_size": 2}
    if query is not None:
        params["q"] = query
    total_pages = (len(expected) + 1) // 2
    for page in range(1, max(1, total_pages) + 2):
        response = client.get("/api/companies", params={**params, "page": page})
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["total"] == len(expected) and body["total_pages"] == total_pages
        assert body["page"] == page and body["page_size"] == 2
        assert [item["id"] for item in body["items"]] == [str(row.id) for row in expected[(page - 1) * 2:page * 2]]
        assert [item["name"] for item in body["items"]] == [row.name for row in expected[(page - 1) * 2:page * 2]]
    assert set(before) == set(Base.metadata.tables) and snapshot(db) == before


@pytest.mark.parametrize("status", ["pending", "ready", "all"])
@pytest.mark.parametrize("query", [None, "Data_Science", "%", "\\", "資料_分析", "Duplicate_Name%", "absent%"])
def test_lookup_projection_preserves_exact_default_identity_and_pages(company_context, query, status):
    db, client, _rows = company_context
    before = snapshot(db)
    params = {"status": status, "page_size": 2}
    if query is not None:
        params["q"] = query
    first = client.get("/api/companies", params=params).json()
    for page in range(1, max(1, first["total_pages"]) + 2):
        full = client.get("/api/companies", params={**params, "page": page}).json()
        response = client.get("/api/companies", params={**params, "page": page, "projection": "lookup"})
        assert response.status_code == 200, response.text
        expected = {**full, "items": [{key: item[key] for key in ("id", "name", "location")} for item in full["items"]]}
        assert response.json() == expected
    assert snapshot(db) == before


def test_lookup_projection_measures_unused_description_transfer_and_sql(company_context):
    db, client, rows = company_context
    for index, row in enumerate(rows):
        if index >= 2:
            row.ai_description = 'Saved Company facts 中文, "quoted".\n' * 4096
        row.location = "Hong Kong / 香港"
    db.flush()
    before = snapshot(db)
    measurements = {}
    for projection in ("full", "lookup"):
        statements = []

        def record_sql(_connection, _cursor, statement, _parameters, _context, _many, captured=statements):
            captured.append(statement)

        event.listen(db.bind, "before_cursor_execute", record_sql)
        try:
            response = client.get("/api/companies", params={"status": "all", "page_size": 10, "projection": projection})
        finally:
            event.remove(db.bind, "before_cursor_execute", record_sql)
        assert response.status_code == 200, response.text
        measurements[projection] = {"response_bytes": len(response.content), "response_sha256": sha256(response.content).hexdigest(), "statements": statements,
                                    "statement_count": len(statements), "body": response.json()}
    assert snapshot(db) == before
    evidence = os.getenv("COMPANY_LOOKUP_EVIDENCE_DIR")
    if evidence:
        label = os.environ["COMPANY_LOOKUP_EVIDENCE_LABEL"]
        recorded = {mode: {**{key: value for key, value in measurement.items() if key != "body"},
                           "fields": [sorted(item) for item in measurement["body"]["items"]],
                           "identity": [{key: item[key] for key in ("id", "name", "location")} for item in measurement["body"]["items"]],
                           "pagination": {key: value for key, value in measurement["body"].items() if key != "items"}}
                    for mode, measurement in measurements.items()}
        Path(evidence, f"measurement-{label}.json").write_text(json.dumps(recorded, indent=2) + "\n")
    full, lookup = measurements["full"], measurements["lookup"]
    assert lookup["body"] == {**full["body"], "items": [
        {key: item[key] for key in ("id", "name", "location")} for item in full["body"]["items"]]}
    assert lookup["response_bytes"] < full["response_bytes"]
    # This full page needs a count in either projection; only transferred columns
    # and bytes change, not the original exact-total query contract.
    assert lookup["statement_count"] == full["statement_count"] == 2
    page_select = next(statement for statement in lookup["statements"] if "LIMIT" in statement)
    selected_columns = page_select.split("FROM", 1)[0]
    assert "companies.ai_description" not in selected_columns
    assert "companies.website" not in selected_columns
    assert "companies.company_id" not in selected_columns


@pytest.mark.parametrize("projection", ["summary", "", "Lookup"])
def test_lookup_projection_rejects_unknown_shape_before_sql(company_context, projection):
    db, client, _rows = company_context
    statements = []

    def record_sql(_connection, _cursor, statement, _parameters, _context, _many):
        statements.append(statement)

    event.listen(db.bind, "before_cursor_execute", record_sql)
    try:
        response = client.get("/api/companies", params={"projection": projection})
    finally:
        event.remove(db.bind, "before_cursor_execute", record_sql)
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", "projection"]
    assert statements == []


def test_explicit_full_projection_preserves_default_description_response(company_context):
    _db, client, _rows = company_context
    params = {"status": "all", "page_size": 100}
    default = client.get("/api/companies", params=params)
    explicit = client.get("/api/companies", params={**params, "projection": "full"})
    assert default.status_code == explicit.status_code == 200
    assert default.json() == explicit.json()
    assert any(item["ai_description"] == "Saved Company description" for item in default.json()["items"])
