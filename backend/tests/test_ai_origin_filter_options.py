from __future__ import annotations

import os
from datetime import UTC, datetime
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import ai as ai_api, jobs as jobs_api, stats as stats_api
from app.database import Base, get_db
from app.job_intelligence.foundation import Provenance
from app.job_intelligence.enrichment_evidence import source_enrichment_input_fingerprint
from app.job_intelligence.source_attributes import (
    SourceClassificationNodeEvidence, SourceClassificationPathEvidence,
    SourceJobAttributeEvidence, SourceJobAttributes,
)
from app.models import Company, EnrichmentRun, EnrichmentRunItem, Job
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


@pytest.fixture
def database():
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(url).database or "").endswith("_test"):
        pytest.fail("AI Origin filter tests require a dedicated *_test database")
    engine = create_engine(url)
    bootstrap_database(db_engine=engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        yield factory
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture
def client(database):
    app = FastAPI()
    app.include_router(ai_api.router)
    app.include_router(jobs_api.router, prefix="/api")
    app.include_router(stats_api.router)

    def session():
        with database() as db:
            yield db

    app.dependency_overrides[get_db] = session
    with TestClient(app) as http:
        yield http


def add_source(db, source, *, paths=()):
    identity = str(uuid4())
    company = Company(company_id=identity, source_site=source, name="Origin fixture Company")
    db.add(company)
    db.flush()
    job = Job(
        job_id=f"{source}:{identity}", source_site=source, source_job_id=identity,
        company_id=company.id, title="Pathless platform engineer",
        description="Build reliable Python platforms",
        source_classification_name="Legacy scalar is not a path",
    )
    db.add(job)
    db.flush()
    SourceJobAttributes(db).project(job.id, SourceJobAttributeEvidence(
        source_site=source, classification_paths=paths, employment_labels=(),
    ))
    return job


def source_path(source, order, *nodes):
    return SourceClassificationPathEvidence(
        source_order=order, source_declared_primary=False, primary_basis=None,
        provenance=Provenance(method="origin-options-test", source_site=source,
                              evidence_refs=(), captured_at=datetime.now(UTC)),
        nodes=tuple(SourceClassificationNodeEvidence(
            source_position=position, native_depth=position,
            source_classification_id=identity, native_id=identity.split(":", 1)[1], label=label,
        ) for position, (identity, label) in enumerate(nodes)),
    )


@pytest.mark.parametrize("source", ["jobsdb", "ctgoodjobs", "offertoday"])
def test_pathless_supported_origin_is_selectable_for_the_same_pending_preview(database, client, source):
    with database() as db:
        add_source(db, source)
        db.commit()
    preview = client.post("/api/ai/pending/preview", json={
        "filters": {"source_sites": [source]}, "limit": 10,
    })
    assert preview.status_code == 200, preview.text
    assert preview.json()["matching_pending_count"] == 1
    assert preview.json()["effective_item_count"] == 1
    options = client.get("/api/ai/pending/filter-options")
    assert options.status_code == 200, options.text
    assert options.json() == {"sources": [{
        "source_site": source, "classification_paths": [], "classifications": [],
    }]}


def test_all_pending_origins_and_manual_description_readiness_share_the_http_scope(database, client):
    with database() as db:
        for source in ("jobsdb", "ctgoodjobs", "offertoday"):
            add_source(db, source)
        db.commit()
    for title, description in (("Manual ready", "Build Python"), ("Manual needs description", None)):
        saved = client.post("/api/jobs/manual", headers={"Idempotency-Key": str(uuid4())}, json={
            "title": title, "description": description,
            "company": {"mode": "new", "name": title + " Company"},
        })
        assert saved.status_code == 200, saved.text
    sources = client.get("/api/ai/pending/filter-options").json()["sources"]
    assert sources == [{"source_site": origin, "classification_paths": [], "classifications": []}
                       for origin in ("ctgoodjobs", "jobsdb", "manual", "offertoday")]
    for source in ("jobsdb", "ctgoodjobs", "offertoday", "manual"):
        preview = client.post("/api/ai/pending/preview", json={
            "filters": {"source_sites": [source]}, "limit": 10,
        })
        assert preview.status_code == 200, preview.text
        assert preview.json()["matching_pending_count"] == 1
        assert preview.json()["effective_item_count"] == 1
        assert preview.json()["excluded_item_count"] == 0


def test_paths_without_nodes_still_expose_origin_without_inventing_taxonomy(database, client):
    with database() as db:
        add_source(db, "offertoday", paths=(source_path("offertoday", 0),))
        db.commit()
    assert client.get("/api/ai/pending/filter-options").json() == {"sources": [{
        "source_site": "offertoday", "classification_paths": [], "classifications": [],
    }]}
    preview = client.post("/api/ai/pending/preview", json={
        "filters": {"source_sites": ["offertoday"]}, "limit": 10,
    })
    assert preview.json()["effective_item_count"] == 1


def test_manual_needing_description_does_not_create_an_origin_option(client):
    saved = client.post("/api/jobs/manual", headers={"Idempotency-Key": str(uuid4())}, json={
        "title": "Manual incomplete", "description": None,
        "company": {"mode": "new", "name": "Incomplete Manual Company"},
    })
    assert saved.status_code == 200, saved.text
    assert client.get("/api/ai/pending/filter-options").json() == {"sources": []}
    preview = client.post("/api/ai/pending/preview", json={"filters": {"source_sites": ["manual"]}, "limit": 10})
    assert preview.json()["effective_item_count"] == 0


def test_public_overviews_keep_manual_description_readiness_distinct_through_repair(database, client):
    with database() as db:
        add_source(db, "jobsdb")
        db.commit()
    missing_id = None
    missing_company_id = None
    for title, description in (("Manual ready", "Build Python"), ("Manual missing", "  \n ")):
        response = client.post("/api/jobs/manual", headers={"Idempotency-Key": str(uuid4())}, json={
            "title": title, "description": description,
            "company": {"mode": "new", "name": title + " Company"},
        })
        assert response.status_code == 200, response.text
        if title == "Manual missing":
            missing_id = response.json()["id"]
            missing_company_id = response.json()["company_id"]
    overview = client.get("/api/ai/overview")
    assert overview.status_code == 200, overview.text
    assert {key: overview.json()[key] for key in (
        "total_jobs", "ai_eligible_jobs", "pending_jobs", "manual_pending_jobs", "needs_job_description",
    )} == {
        "total_jobs": 3, "ai_eligible_jobs": 2, "pending_jobs": 2,
        "manual_pending_jobs": 1, "needs_job_description": 1,
    }
    stats = client.get("/api/stats/overview")
    assert stats.status_code == 200, stats.text
    assert stats.json()["pending_enrichment"] == 2
    repaired = client.patch(f"/api/jobs/manual/{missing_id}", headers={"Idempotency-Key": str(uuid4())},
                            json={"title": "Manual missing", "description": "Build Python platforms",
                                  "company": {"mode": "existing", "company_id": missing_company_id}})
    assert repaired.status_code == 200, repaired.text
    assert repaired.json()["ai_enriched_at"] is None
    assert repaired.json()["enrichment_eligibility"] == "pending"
    current = client.get("/api/ai/overview").json()
    assert current["manual_pending_jobs"] == 2
    assert current["needs_job_description"] == 0
    assert client.get("/api/stats/overview").json()["pending_enrichment"] == 3


def test_mixed_pathless_and_multi_path_jobs_preserve_source_qualified_hierarchy(database, client):
    with database() as db:
        add_source(db, "jobsdb")
        add_source(db, "jobsdb", paths=(
            source_path("jobsdb", 0, ("jobsdb:6281", "Information Technology"), ("jobsdb:6287", "Security")),
            source_path("jobsdb", 1, ("jobsdb:7000", "Engineering")),
        ))
        add_source(db, "ctgoodjobs", paths=(
            source_path("ctgoodjobs", 0, ("ctgoodjobs:021", "Information Technology"), ("ctgoodjobs:022", "Security")),
        ))
        db.commit()
    options = client.get("/api/ai/pending/filter-options").json()["sources"]
    assert [source["source_site"] for source in options] == ["ctgoodjobs", "jobsdb"]
    by_source = {source["source_site"]: source for source in options}
    assert by_source["ctgoodjobs"]["classifications"][0]["id"] == "ctgoodjobs:021"
    assert by_source["jobsdb"]["classification_paths"] == [
        {"nodes": [
            {"id": "jobsdb:6281", "name": "Information Technology", "source_position": 0},
            {"id": "jobsdb:6287", "name": "Security", "source_position": 1},
        ]},
        {"nodes": [{"id": "jobsdb:7000", "name": "Engineering", "source_position": 0}]},
    ]
    assert {item["id"] for item in by_source["jobsdb"]["classifications"]} == {"jobsdb:6281", "jobsdb:7000"}
    for filters, expected in (
        ({"source_sites": ["jobsdb"]}, 2),
        ({"source_sites": ["jobsdb"], "source_classification_ids": ["jobsdb:6281"]}, 1),
        ({"source_sites": ["jobsdb"], "source_subclassification_ids": ["ctgoodjobs:022"]}, 0),
    ):
        preview = client.post("/api/ai/pending/preview", json={"filters": filters, "limit": 10})
        assert preview.status_code == 200, preview.text
        assert preview.json()["matching_pending_count"] == expected
        assert preview.json()["effective_item_count"] == expected


@pytest.mark.parametrize("reason", ["missing_projection", "enriched", "deleted", "waiting", "pending", "running", "stopping"])
def test_nonpending_or_reserved_only_origin_is_absent_from_options_and_preview(database, client, reason):
    with database() as db:
        job = add_source(db, "jobsdb")
        if reason == "missing_projection":
            db.delete(db.get(JobSourceAttributeProjection, job.id))
        elif reason == "enriched":
            job.ai_enriched_at = datetime.now(UTC)
            db.add(JobRelatedJobsSnapshot(
                source_job_id=job.id,
                source_evidence_hash=source_enrichment_input_fingerprint(
                    job, db.get(JobSourceAttributeProjection, job.id).evidence_hash,
                ),
                model_provenance={},
            ))
        elif reason == "deleted":
            job.is_deleted = True
        else:
            run = EnrichmentRun(source_type="manual", status=reason, job_ids=[str(job.id)], total_items=1, pending_items=1)
            db.add(run)
            db.flush()
            db.add(EnrichmentRunItem(run_id=run.id, job_id=job.id, position=0, status="pending"))
        db.commit()
    assert client.get("/api/ai/pending/filter-options").json() == {"sources": []}
    preview = client.post("/api/ai/pending/preview", json={"filters": {"source_sites": ["jobsdb"]}, "limit": 10})
    assert preview.json()["matching_pending_count"] == 0
    assert preview.json()["effective_item_count"] == 0


@pytest.mark.parametrize("status", ["completed", "completed_with_failures", "cancelled"])
def test_terminal_reservation_does_not_hide_pending_origin(database, client, status):
    with database() as db:
        job = add_source(db, "jobsdb")
        run = EnrichmentRun(source_type="manual", status=status, job_ids=[str(job.id)], total_items=1, pending_items=0)
        db.add(run)
        db.flush()
        db.add(EnrichmentRunItem(run_id=run.id, job_id=job.id, position=0, status="pending"))
        db.commit()
    assert client.get("/api/ai/pending/filter-options").json()["sources"][0]["source_site"] == "jobsdb"
    preview = client.post("/api/ai/pending/preview", json={"filters": {"source_sites": ["jobsdb"]}, "limit": 10})
    assert preview.json()["effective_item_count"] == 1


def test_empty_options_and_unsupported_origin_cannot_widen_preview(client):
    assert client.get("/api/ai/pending/filter-options").json() == {"sources": []}
    preview = client.post("/api/ai/pending/preview", json={"filters": {"source_sites": ["unknown"]}, "limit": 10})
    assert preview.status_code == 422
