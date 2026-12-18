"""Literal lexical input across PostgreSQL public/ranked/facet/CSV readers."""
import csv
from io import StringIO
import os

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import jobs as jobs_api, retrieval as retrieval_api
from app.database import Base, get_db
from app.models import Company, Job
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.schemas.job_search import JobSearchRequestSchema
from app.services.retrieval_service import RetrievalService
from tests.db_test_helpers import bootstrap_database
from tests.test_legacy_skill_search_scope import ControlledQueryVector, snapshot

pytestmark = pytest.mark.integration


DESCRIPTIONS = {
    "Percent literal": "Python guarantee 100% uptime",
    "Percent decoy": "Python maintain 1000 servers",
    "Percent boundary trap": "Python x100%y token 100x uptime",
    "Underscore literal": "Python snake_case identifiers",
    "Underscore space": "Python snake case identifiers",
    "Underscore letter": "Python snakeXcase identifiers",
    "Backslash literal": r"Python path\to artifacts",
    "Backslash decoy": "Python pathto artifacts",
    "Unicode literal": "Python 資料_分析 95% 測試",
    "Unicode decoy": "Python 資料 分析 950 測試",
    "Normalized punctuation": "Python data_science C++ and mixed-CasE",
    "Metadata snake_case 100%": "Python unrelated metadata",
    "Null description": None,
}


def seed(db):
    company = Company(company_id="literal-company", source_site="jobsdb",
                      source_company_id="literal-company", name="Literal Search Company 中文")
    db.add(company)
    db.flush()
    for index, (title, description) in enumerate(DESCRIPTIONS.items()):
        job = Job(job_id=f"literal-{index}", source_site="jobsdb", source_job_id=f"literal-{index}",
                  company_id=company.id, title=title, description=description)
        db.add(job)
        db.flush()
        db.add(JobSourceAttributeProjection(job_id=job.id, source_site="jobsdb", evidence_hash="a" * 64))
    db.add(Job(job_id="literal-deleted", source_site="jobsdb", source_job_id="literal-deleted",
               company_id=company.id, title="Deleted", description="Python snake_case 100%", is_deleted=True))
    db.flush()


@pytest.fixture(scope="module")
def literal_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Literal search requires a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture()
def literal_context(literal_engine, monkeypatch):
    db = sessionmaker(bind=literal_engine, expire_on_commit=False)()
    seed(db)
    monkeypatch.setattr(RetrievalService, "_get_query_embedding_model", lambda _self: ControlledQueryVector())
    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.include_router(retrieval_api.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    try:
        with TestClient(app) as client:
            yield db, client
    finally:
        db.rollback()
        db.close()


# ADR 0006 includes title matches, even when the term is absent from the description.
CASES = [
    ("100%", {"Percent literal", "Percent boundary trap", "Metadata snake_case 100%"}),
    ("snake_case", {"Underscore literal", "Metadata snake_case 100%"}),
    (r"path\to", {"Backslash literal"}),
    ("%", {"Percent literal", "Percent boundary trap", "Unicode literal", "Metadata snake_case 100%"}),
    ("_", {"Underscore literal", "Unicode literal", "Normalized punctuation", "Metadata snake_case 100%"}),
    ("\\", {"Backslash literal"}),
    ("資料_分析", {"Unicode literal"}),
    ("95%", {"Unicode literal"}),
    ("=100%", {"Percent literal", "Metadata snake_case 100%"}),
    ('"100% uptime"', {"Percent literal"}),
    ("=snake_case", {"Underscore literal", "Underscore space", "Metadata snake_case 100%"}),
    ('"snake_case"', {"Underscore literal", "Underscore space", "Metadata snake_case 100%"}),
    ('"path\\to"', {"Backslash literal"}),
    ('"資料_分析"', {"Unicode literal", "Unicode decoy"}),
    ("=C++", {"Normalized punctuation"}),
    ("mixed-CASE", {"Normalized punctuation"}),
    ("Python,snake_case", {"Underscore literal", "Metadata snake_case 100%"}),
    ("not-present%", set()),
]


def body(expression, mode="lexical"):
    layers = [{"client_id": "literal-root", "text_expression": expression,
               "structured_filters": {"source_site": "jobsdb"}}]
    if mode != "lexical":
        layers.append({"client_id": "meaning-refine", "text_expression": "Python", "structured_filters": {}})
    return {"scope": {"layers": layers}, "retrieval_mode": mode,
            "page": 1, "page_size": 100, "include_facets": True}


@pytest.mark.parametrize("mode", ["lexical", "semantic", "hybrid"])
@pytest.mark.parametrize(("expression", "expected"), CASES)
def test_literal_terms_share_results_facets_and_csv(literal_context, expression, expected, mode):
    db, client = literal_context
    before = snapshot(db)
    payload = body(expression, mode)
    prefix = "/api/jobs" if mode == "lexical" else "/api/internal/jobs"
    response = client.post(f"{prefix}/search", json=payload)
    assert response.status_code == 200, response.text
    result = response.json()
    assert {job["title"] for job in result["jobs"]} == expected
    assert result["total"] == len(expected)
    assert result["applied_scope"] == JobSearchRequestSchema.model_validate(payload).scope.model_dump(mode="json")
    if mode != "lexical":
        assert result["result_kind"] == "ranked" and result["ranked_candidate_count"] == len(expected)
    facets = client.post("/api/jobs/search/facets", json={"scope": payload["scope"], "retrieval_mode": mode})
    assert facets.status_code == 200 and facets.json() == result["facets"]
    assert next(item["count"] for item in facets.json()["sources"] if item["id"] == "jobsdb") == len(expected)
    exported = client.post(f"{prefix}/search/export", json=payload)
    assert exported.status_code == 200, exported.text
    rows = list(csv.DictReader(StringIO(exported.text)))
    assert {row["title"] for row in rows} == expected
    assert exported.headers["X-Export-Row-Count"] == str(len(expected))
    if mode == "lexical":
        legacy = client.get("/api/jobs/search", params={"q": expression, "page_size": 100})
        assert legacy.status_code == 200, legacy.text
        assert {job["title"] for job in legacy.json()["jobs"]} == expected
    assert snapshot(db) == before
