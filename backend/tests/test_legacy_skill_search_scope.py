"""Legacy name scopes never broaden after current taxonomy resolution."""

import csv
import hashlib
from io import StringIO
import os

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import jobs as jobs_api, retrieval as retrieval_api
from app.database import Base, get_db
from app.models import Company, Job
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.schemas.job_search import JobSearchRequestSchema
from app.search.embedding_contract import EMBEDDING_DIMENSIONS
from app.services.retrieval_service import RetrievalService
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


MISSING_NAME = "Retired Skill 中文"
VECTOR = [1.0] + [0.0] * (EMBEDDING_DIMENSIONS - 1)


class ControlledQueryVector:
    def encode(self, value, *, normalize_embeddings):
        assert value == "Python" and normalize_embeddings is True
        return VECTOR


def seed(db):
    company = Company(company_id="legacy-skill-company", source_site="jobsdb",
                      source_company_id="legacy-skill-company", name="Skill Scope Company 中文")
    db.add(company)
    db.flush()
    for code, parent, level, label, active, assignable in [
        ("engineering", None, "skill_category", "Engineering", True, False),
        ("languages", "engineering", "technology", "Languages", True, False),
        ("python", "languages", "skill", "Python", True, True),
        ("rust", "languages", "skill", "Rust", True, True),
        ("unicode", "languages", "skill", "資料分析 中文", True, True),
        ("inactive", "languages", "skill", "Inactive Skill", False, True),
        ("empty-branch", "languages", "skill", "Empty branch", True, False),
    ]:
        db.add(CurrentTaxonomyNodeRecord(taxonomy="skill", code=code, parent_code=parent,
               level=level, labels={"en": label}, sort_order=0, is_active=active,
               is_assignable=assignable))
        db.flush()
    db.add(CurrentTaxonomyAliasRecord(taxonomy="skill", node_code="python",
               alias="Python alias", normalized_alias="python alias"))
    jobs = {}
    for label, source, skill, deleted in [
        ("Python primary", "jobsdb", "python", False),
        ("Python other source", "ctgoodjobs", "python", False),
        ("Rust unrelated", "jobsdb", "rust", False),
        ("No governed skills", "jobsdb", None, False),
        ("Unicode role", "jobsdb", "unicode", False),
        ("Deleted Python", "jobsdb", "python", True),
    ]:
        job = Job(job_id=f"legacy-{label}", source_site=source, source_job_id=f"legacy-{label}",
                  company_id=company.id, title=label, is_deleted=deleted,
                  description='Python evidence 中文, "quoted"\nsecond line')
        db.add(job)
        db.flush()
        db.add(JobSourceAttributeProjection(job_id=job.id, source_site=source, evidence_hash="a" * 64))
        if skill:
            db.add(CurrentJobSkillAssignment(job_id=job.id, taxonomy="skill", skill_code=skill,
                                            source="operator", provenance={}, mention_count=1))
        jobs[label] = job
    db.flush()
    return jobs


def snapshot(db):
    return {table: hashlib.sha256("\n".join(sorted(db.execute(text(
        f'SELECT row_to_json(t)::text FROM "{table}" t'
    )).scalars())).encode()).hexdigest() for table in inspect(db.bind).get_table_names()}


@pytest.fixture(scope="module")
def skill_scope_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Legacy Skill scope tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture()
def skill_scope_context(skill_scope_engine, monkeypatch):
    db = sessionmaker(bind=skill_scope_engine, expire_on_commit=False)()
    jobs = seed(db)
    monkeypatch.setattr(RetrievalService, "_get_query_embedding_model", lambda _self: ControlledQueryVector())
    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.include_router(retrieval_api.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    try:
        with TestClient(app) as client:
            yield db, client, jobs
    finally:
        db.rollback()
        db.close()


ALL_TITLES = {"Python primary", "Python other source", "Rust unrelated", "No governed skills", "Unicode role"}
PYTHON_TITLES = {"Python primary", "Python other source"}
CASES = [
    ({"skills": [MISSING_NAME]}, set()),
    ({"skills": ["Inactive Skill"]}, set()),
    ({"skills": ["Languages"]}, set()),
    ({"skills": ["Empty branch"]}, set()),
    ({"skills": ["python"]}, set()),
    ({"skills": ["Python alias"]}, set()),
    ({"skills": [""]}, set()),
    ({"skills": ["Python"]}, PYTHON_TITLES),
    ({"skills": [MISSING_NAME, "Python", "Python"]}, PYTHON_TITLES),
    ({"skills": ["Python", "Rust"]}, PYTHON_TITLES | {"Rust unrelated"}),
    ({"skills": ["資料分析 中文"]}, {"Unicode role"}),
    ({"skills": []}, ALL_TITLES),
    ({"skills": None}, ALL_TITLES),
    ({}, ALL_TITLES),
    ({"skill_ids": ["python"], "skills": [MISSING_NAME]}, PYTHON_TITLES),
    ({"technology_ids": ["languages"], "skills": [MISSING_NAME]}, PYTHON_TITLES | {"Rust unrelated", "Unicode role"}),
    ({"skill_category_ids": ["engineering"], "skills": [MISSING_NAME]}, PYTHON_TITLES | {"Rust unrelated", "Unicode role"}),
]


def body(filters, mode="lexical", *, layers=None):
    return {"scope": {"layers": layers or [{"client_id": "legacy-skill", "text_expression": "Python",
                "structured_filters": filters}]}, "retrieval_mode": mode,
            "page": 1, "page_size": 100, "include_facets": True}


def assert_results(client, payload, expected):
    prefix = "/api/jobs" if payload["retrieval_mode"] == "lexical" else "/api/internal/jobs"
    response = client.post(f"{prefix}/search", json=payload)
    assert response.status_code == 200, response.text
    result = response.json()
    assert {job["title"] for job in result["jobs"]} == expected
    assert result["total"] == len(expected)
    assert len({job["id"] for job in result["jobs"]}) == len(expected)
    normalized = JobSearchRequestSchema.model_validate(payload)
    assert result["applied_scope"] == normalized.scope.model_dump(mode="json")
    if payload["retrieval_mode"] != "lexical":
        assert result["result_kind"] == "ranked"
        assert result["ranked_candidate_count"] == len(expected)
    facets = client.post("/api/jobs/search/facets", json={"scope": payload["scope"],
                        "retrieval_mode": payload["retrieval_mode"]})
    assert facets.status_code == 200, facets.text
    assert facets.json() == result["facets"]
    if not expected:
        assert all(option["count"] == 0 for options in facets.json().values() for option in options)
    exported = client.post(f"{prefix}/search/export", json=payload)
    assert exported.status_code == 200, exported.text
    assert {row["title"] for row in csv.DictReader(StringIO(exported.text))} == expected
    assert exported.headers["X-Export-Row-Count"] == str(len(expected))
    return result


@pytest.mark.parametrize("mode", ["lexical", "semantic", "hybrid"])
@pytest.mark.parametrize(("filters", "expected"), CASES)
def test_legacy_skill_names_share_result_facet_and_csv_scope(skill_scope_context, filters, expected, mode):
    db, client, _jobs = skill_scope_context
    before = snapshot(db)
    assert_results(client, body(filters, mode), expected)
    if mode == "lexical":
        legacy = client.get("/api/jobs/search", params={key: value for key, value in filters.items() if value is not None})
        assert legacy.status_code == 200, legacy.text
        assert {job["title"] for job in legacy.json()["jobs"]} == expected
    assert snapshot(db) == before


@pytest.mark.parametrize("mode", ["lexical", "semantic", "hybrid"])
def test_legacy_names_intersect_every_layer_but_source_facets_remove_only_source(skill_scope_context, mode):
    db, client, _jobs = skill_scope_context
    before = snapshot(db)
    layers = [{"client_id": "retained-root", "text_expression": "Python",
               "structured_filters": {"source_site": "jobsdb", "skills": ["Python"]}},
              {"client_id": "obsolete-refine", "text_expression": "Python",
               "structured_filters": {"skills": [MISSING_NAME]}}]
    assert_results(client, body({}, mode, layers=layers), set())
    result = assert_results(client, body({}, mode, layers=layers[:1]), {"Python primary"})
    assert {item["id"]: item["count"] for item in result["facets"]["sources"]} == {
        "jobsdb": 1, "ctgoodjobs": 1, "offertoday": 0, "manual": 0}
    assert snapshot(db) == before


@pytest.mark.parametrize("field", ["skill_ids", "technology_ids", "skill_category_ids"])
def test_explicit_unknown_codes_still_reject_instead_of_using_legacy_names(skill_scope_context, field):
    db, client, _jobs = skill_scope_context
    before = snapshot(db)
    payload = body({field: ["missing-code"], "skills": ["Python"]})
    for path in ["/api/jobs/search", "/api/jobs/search/facets", "/api/jobs/search/export",
                 "/api/internal/jobs/search", "/api/internal/jobs/search/export"]:
        response = client.post(path, json=payload)
        assert response.status_code == 422, response.text
        assert response.json()["detail"] == {"taxonomy": "skill", "codes": ["missing-code"]}
    assert snapshot(db) == before
