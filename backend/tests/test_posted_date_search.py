"""Calendar-date search compatibility on guarded, isolated PostgreSQL."""

import csv
from datetime import date, datetime
from io import StringIO
import os

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, func, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import jobs as jobs_api, retrieval as retrieval_api
from app.database import Base, get_db
from tests.db_test_helpers import bootstrap_database
from app.models import Company, Job
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.schemas.job_search import JobSearchRequestSchema
from app.search.embedding_contract import EMBEDDING_DIMENSIONS
from app.services.enrichment_run_service import EnrichmentRunService, PendingJobFilters
from app.services.retrieval_service import RetrievalService

pytestmark = pytest.mark.integration


POSTINGS = {
    "unknown": None,
    "first": datetime.min,
    "non-leap-end": datetime(2023, 2, 28, 23, 59, 59, 999999),
    "leap-before": datetime(2024, 2, 28, 23, 59, 59, 999999),
    "leap-start": datetime(2024, 2, 29),
    "leap-end": datetime(2024, 2, 29, 23, 59, 59, 999999),
    "march-start": datetime(2024, 3, 1),
    "year-end": datetime(2024, 12, 31, 23, 59, 59, 999999),
    "year-start": datetime(2025, 1, 1),
    "previous-end": datetime(2026, 10, 7, 23, 59, 59, 999999),
    "day-start": datetime(2026, 10, 8),
    "day-noon": datetime(2026, 10, 8, 12),
    "day-end": datetime(2026, 10, 8, 23, 59, 59, 999999),
    "next-start": datetime(2026, 10, 9),
    "last": datetime.max,
}
WINDOWS = [({}, set(POSTINGS)),
           ({"posted_date_from": "2026-10-08", "posted_date_to": "2026-10-08"},
            {"day-start", "day-noon", "day-end"}),
           ({"posted_date_from": "2026-10-08"}, {"day-start", "day-noon", "day-end", "next-start", "last"}),
           ({"posted_date_to": "0001-01-01"}, {"first"}),
           ({"posted_date_from": "9999-12-31", "posted_date_to": "9999-12-31"}, {"last"}),
           ({"posted_date_to": "9999-12-31"}, set(POSTINGS) - {"unknown"}),
           ({"posted_date_from": "0001-01-01"}, set(POSTINGS) - {"unknown"}),
           ({"posted_date_from": "2024-02-29", "posted_date_to": "2024-02-29"}, {"leap-start", "leap-end"}),
           ({"posted_date_from": "2023-02-28", "posted_date_to": "2023-02-28"}, {"non-leap-end"}),
           ({"posted_date_from": "2024-12-31", "posted_date_to": "2025-01-01"}, {"year-end", "year-start"}),
           ({"posted_date_from": "2026-10-10", "posted_date_to": "2026-10-11"}, set())]


@pytest.fixture(scope="module")
def posted_date_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Posted-date tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture()
def posted_date_context(posted_date_engine):
    factory = sessionmaker(bind=posted_date_engine, expire_on_commit=False)
    db = factory()
    company = Company(company_id="date-company", source_site="jobsdb",
                      source_company_id="date-company", name="Calendar Company")
    jobs = {label: Job(job_id=f"date-{label}", source_site="jobsdb", source_job_id=f"date-{label}",
                       company=company, title=label, description="Calendar Python boundary evidence",
                       posted_date=posted) for label, posted in POSTINGS.items()}
    db.add_all(jobs.values())
    db.add(Job(job_id="date-deleted", source_site="jobsdb", source_job_id="date-deleted",
               company=company, title="deleted", posted_date=datetime(2026, 10, 8), is_deleted=True))
    db.flush()
    for job in jobs.values():
        db.add(JobSourceAttributeProjection(job_id=job.id, source_site="jobsdb", evidence_hash="a" * 64))
    db.commit()
    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.include_router(retrieval_api.router)

    def dependency():
        request_db = factory()
        try:
            yield request_db
        finally:
            request_db.close()

    app.dependency_overrides[get_db] = dependency

    def clear_seeded_rows():
        db.query(JobSourceAttributeProjection).delete(synchronize_session=False)
        db.query(Job).delete(synchronize_session=False)
        db.query(Company).delete(synchronize_session=False)
        db.commit()

    try:
        with TestClient(app) as client:
            yield db, client, jobs
    finally:
        clear_seeded_rows()
        db.close()


def request_body(filters, *, mode="lexical", text_expression=""):
    return {"scope": {"layers": [{"client_id": "calendar", "text_expression": text_expression,
                                  "structured_filters": filters}]},
            "retrieval_mode": mode, "page": 1, "page_size": 100, "include_facets": False}


@pytest.mark.parametrize(("filters", "expected"), WINDOWS)
def test_public_search_facets_csv_and_pending_share_calendar_dates(posted_date_context, filters, expected):
    db, client, jobs = posted_date_context
    payload = request_body(filters)
    response = client.post("/api/jobs/search", json=payload)
    assert response.status_code == 200, response.text
    result = response.json()
    assert {job["title"] for job in result["jobs"]} == expected
    assert result["total"] == len(expected)
    assert result["applied_scope"]["layers"][0]["client_id"] == "calendar"
    for field, value in filters.items():
        assert result["applied_scope"]["layers"][0]["structured_filters"][field] == value

    legacy = client.get("/api/jobs/search", params={**filters, "page_size": 100})
    assert legacy.status_code == 200, legacy.text
    assert {job["title"] for job in legacy.json()["jobs"]} == expected

    facet = client.post("/api/jobs/search/facets", json={"scope": payload["scope"], "retrieval_mode": "lexical"})
    assert facet.status_code == 200, facet.text
    assert next(item["count"] for item in facet.json()["sources"] if item["id"] == "jobsdb") == len(expected)

    exported = client.post("/api/jobs/search/export", json={"scope": payload["scope"], "retrieval_mode": "lexical"})
    assert exported.status_code == 200, exported.text
    rows = list(csv.DictReader(StringIO(exported.text)))
    assert {row["title"] for row in rows} == expected
    assert exported.headers["X-Export-Row-Count"] == str(len(expected))

    pending = PendingJobFilters(**{key: date.fromisoformat(value) for key, value in filters.items()})
    selected = EnrichmentRunService(db)._query_pending_candidates(Job.id, filters=pending).all()
    assert {row.id for row in selected} == {jobs[label].id for label in expected}


@pytest.mark.parametrize("timezone_name", ["UTC", "Asia/Hong_Kong", "America/New_York"])
@pytest.mark.parametrize(("filters", "expected"), [WINDOWS[1], WINDOWS[4], WINDOWS[5]])
def test_stored_calendar_predicate_matches_old_filter_across_session_timezones(posted_date_context, timezone_name, filters, expected):
    db, _client, jobs = posted_date_context
    db.execute(text("SELECT set_config('TimeZone', :zone, true)"), {"zone": timezone_name})
    prior = db.query(Job.id).filter(Job.is_deleted.is_(False))
    if "posted_date_from" in filters:
        prior = prior.filter(func.date(Job.posted_date) >= date.fromisoformat(filters["posted_date_from"]))
    if "posted_date_to" in filters:
        prior = prior.filter(func.date(Job.posted_date) <= date.fromisoformat(filters["posted_date_to"]))
    scope = JobSearchRequestSchema.model_validate(request_body(filters)).scope
    current = jobs_api._build_query_from_scope(db, scope).with_entities(Job.id)
    assert {row.id for row in current} == {row.id for row in prior} == {jobs[label].id for label in expected}


class _ControlledQueryVector:
    def encode(self, _text, *, normalize_embeddings):
        assert normalize_embeddings is True
        return [1.0] + [0.0] * (EMBEDDING_DIMENSIONS - 1)


@pytest.mark.parametrize("mode", ["semantic", "hybrid"])
def test_actual_ranked_candidates_and_export_keep_layered_date_intersection(posted_date_context, mode):
    db, client, jobs = posted_date_context
    filters = {"posted_date_from": "2024-02-28", "posted_date_to": "2024-03-01"}
    payload = request_body(filters, mode=mode, text_expression="Python")
    payload["scope"]["layers"].insert(0, {"client_id": "prior", "text_expression": "",
        "structured_filters": {"posted_date_from": "2024-02-29", "posted_date_to": "2024-02-29"}})
    expected = {jobs["leap-start"].id, jobs["leap-end"].id}
    service = RetrievalService(db, query_embedding_model=_ControlledQueryVector())
    request = JobSearchRequestSchema.model_validate(payload)
    result = service.search(request)
    assert {job.id for job in result.jobs} == expected
    assert result.result_kind == "ranked"
    assert result.ranked_candidate_count == 2
    assert result.applied_scope == request.scope
    facets = service.facets(request)
    assert next(item.count for item in facets.sources if item.id == "jobsdb") == 2
    exported = service.export_csv(request)
    assert {row["title"] for row in csv.DictReader(StringIO(exported.content))} == {"leap-start", "leap-end"}

    # Public lexical pagination is the same intersection, with a stable total.
    payload["retrieval_mode"] = "lexical"
    payload["page_size"] = 1
    payload["page"] = 2
    page = client.post("/api/jobs/search", json=payload)
    assert page.status_code == 200, page.text
    assert page.json()["total"] == 2
    assert page.json()["total_pages"] == 2
    assert page.json()["jobs"][0]["title"] == "leap-start"


def test_hybrid_search_and_export_keep_mixed_stored_and_missing_dates_rankable(
    posted_date_context, monkeypatch
):
    _db, client, jobs = posted_date_context
    monkeypatch.setattr(
        RetrievalService,
        "_get_query_embedding_model",
        lambda _self: _ControlledQueryVector(),
    )
    payload = request_body({}, mode="hybrid", text_expression="Python")

    response = client.post("/internal/jobs/search", json=payload)
    assert response.status_code == 200, response.text
    result = response.json()
    assert result["total"] == len(POSTINGS)
    assert result["ranked_candidate_count"] == len(POSTINGS)
    assert {job["id"] for job in result["jobs"]} == {
        str(job.id) for job in jobs.values()
    }
    assert result["jobs"][0]["job_id"] == "date-last"

    exported = client.post("/internal/jobs/search/export", json=payload)
    assert exported.status_code == 200, exported.text
    export_rows = list(csv.DictReader(StringIO(exported.text)))
    assert {row["job_id"] for row in export_rows} == {
        job.job_id for job in jobs.values()
    }
    assert exported.headers["X-Export-Row-Count"] == str(len(POSTINGS))
