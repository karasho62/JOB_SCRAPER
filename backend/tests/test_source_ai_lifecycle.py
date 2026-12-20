from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import os
from threading import Event
import time
from uuid import UUID

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, delete, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import ai as ai_api, jobs as jobs_api
from app.database import Base, get_db
from app.job_intelligence.current_taxonomies.enrichment import CurrentSkillEnrichment
from app.job_intelligence.enrichment_evidence import JobEnrichmentEvidence
from app.job_intelligence.source_attributes import (
    EMPLOYMENT_TYPE_SEEDS,
    SourceJobAttributeEvidence,
    SourceJobAttributes,
)
from app.models import Company, Job
from app.models.crawl_job_listing import CrawlJobListing
from app.models.source_job_attributes import (
    EmploymentType,
    JobSourceAttributeProjection,
)
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentTaxonomyNodeRecord,
)
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.repositories.job_repository import JobRepository
from app.services.ai_enrichment_service import AIEnrichmentService
from app.services.jobsdb_detail_repair_service import JobsDBDetailRepairService
from app.services.job_detail_read_service import compose_current_job_detail
from app.services.offertoday_job_repair_service import OfferTodayJobRepairService
from app.services.related_jobs_service import RelatedJobsService
from app.services.embedding_document_builder import EmbeddingDocumentBuilder

pytestmark = pytest.mark.integration


@pytest.fixture()
def database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Source AI lifecycle tests require a dedicated *_test database")
    engine = create_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    with factory() as db:
        db.add_all(
            EmploymentType(code=code, label=label, sort_order=order)
            for code, label, order in EMPLOYMENT_TYPE_SEEDS
        )
        db.add_all(
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code=code,
                level="skill",
                labels={"en": name},
                sort_order=order,
                is_active=True,
                is_assignable=True,
            )
            for order, (code, name) in enumerate(
                [
                    ("backend.python", "Python"),
                    ("platform.kubernetes", "Kubernetes"),
                ]
            )
        )
        db.commit()
    try:
        yield factory
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def _evidence(source_site="jobsdb", **changes):
    return SourceJobAttributeEvidence(
        source_site=source_site,
        classification_paths=(),
        employment_labels=(),
        **changes,
    )


@pytest.fixture()
def client(database):
    app = FastAPI()
    app.include_router(ai_api.router)
    app.include_router(jobs_api.router, prefix="/api")

    def override_db():
        with database() as db:
            yield db

    app.dependency_overrides[get_db] = override_db
    with TestClient(app) as http:
        yield http


def _create(database, *, source_site="jobsdb", description="Build Python platforms"):
    with database() as db:
        company = Company(
            company_id="source-ai-company",
            source_site=source_site,
            source_company_id="source-ai-company",
            name="Source AI Lifecycle Company",
        )
        db.add(company)
        db.flush()
        job, _ = JobRepository().upsert_source_job(
            db,
            {
                "job_id": "source-ai-job",
                "source_site": source_site,
                "source_job_id": "source-ai-job",
                "company_id": company.id,
                "title": "Source Platform Engineer",
                "description": description,
            },
            auto_commit=False,
        )
        SourceJobAttributes(db).project(job.id, _evidence(source_site))
        job.ai_summary = "Retained source summary"
        job.experience_summary = "Retained source experience"
        job.experience_evidence = ["Retained evidence"]
        db.commit()
        return job.id


def test_source_detail_repair_candidates_are_stable_under_timestamp_ties(database):
    timestamp = datetime(2026, 10, 11, 12, 0)
    with database() as db:
        company = Company(
            company_id="repair-order-company",
            source_site="manual",
            source_company_id="repair-order-company",
            name="Repair Order Company",
        )
        db.add(company)
        db.flush()
        jobs = []
        for source_site, base_id, description in (
            ("jobsdb", 1000, "short"),
            ("offertoday", 2000, ""),
        ):
            for index in range(1, 5):
                identity = UUID(int=base_id + index)
                jobs.append(
                    Job(
                        id=identity,
                        job_id=f"{source_site}-repair-{index}",
                        source_site=source_site,
                        source_job_id=f"{source_site}-repair-{index}",
                        company_id=company.id,
                        title=f"{source_site} repair {index}",
                        description=description,
                        created_at=timestamp,
                        updated_at=timestamp,
                        is_deleted=False,
                    )
                )
            jobs.append(
                Job(
                    id=UUID(int=base_id + 5),
                    job_id=f"{source_site}-repair-deleted",
                    source_site=source_site,
                    source_job_id=f"{source_site}-repair-deleted",
                    company_id=company.id,
                    title=f"{source_site} deleted repair",
                    description=description,
                    created_at=timestamp.replace(day=12),
                    updated_at=timestamp.replace(day=12),
                    is_deleted=True,
                )
            )
        jobs.append(
            Job(
                id=UUID(int=3000),
                job_id="ctgoodjobs-repair-other-source",
                source_site="ctgoodjobs",
                source_job_id="ctgoodjobs-repair-other-source",
                company_id=company.id,
                title="Other source repair",
                description="short",
                created_at=timestamp.replace(day=13),
                updated_at=timestamp.replace(day=13),
                is_deleted=False,
            )
        )
        db.add_all(jobs)
        db.flush()

        jobsdb_service = JobsDBDetailRepairService(db)
        offertoday_service = OfferTodayJobRepairService(db)
        jobsdb_rows = jobsdb_service.list_candidate_jobs(limit=3)
        jobsdb_repair_rows = jobsdb_service.iter_repair_candidates(limit=3)
        offertoday_rows = offertoday_service.list_candidate_jobs(limit=3)
        offertoday_repair_rows = offertoday_service.iter_repair_candidates(limit=3)

    assert [job.id.int for job in jobsdb_rows] == [1004, 1003, 1002]
    assert [job.id.int for job in jobsdb_repair_rows] == [1004, 1003, 1002]
    assert [job.id.int for job in offertoday_rows] == [2004, 2003, 2002]
    assert [job.id.int for job in offertoday_repair_rows] == [2004, 2003, 2002]


def test_offertoday_latest_listing_evidence_is_stable_under_timestamp_ties(database):
    timestamp = datetime(2026, 10, 11, 12, 0)
    with database() as db:
        rows = [
            CrawlJobListing(
                id=UUID(int=4001),
                crawl_job_id=UUID(int=5001),
                source_site="offertoday",
                source_job_id="offertoday-tie",
                source_url="https://example.test/4001",
                listing_payload={"listing": 4001},
                detail_payload={"detail": 4001},
                detail_status="completed",
                detail_completed_at=timestamp,
                created_at=timestamp,
                updated_at=timestamp,
            ),
            CrawlJobListing(
                id=UUID(int=4002),
                crawl_job_id=UUID(int=5002),
                source_site="offertoday",
                source_job_id="offertoday-tie",
                source_url="https://example.test/4002",
                listing_payload={"listing": 4002},
                detail_payload={"detail": 4002},
                detail_status="completed",
                detail_completed_at=timestamp,
                created_at=timestamp,
                updated_at=timestamp,
            ),
            CrawlJobListing(
                id=UUID(int=4003),
                crawl_job_id=UUID(int=5003),
                source_site="offertoday",
                source_job_id="offertoday-tie",
                source_url="https://example.test/4003",
                listing_payload={"listing": 4003},
                detail_status="pending",
                created_at=timestamp,
                updated_at=timestamp,
            ),
            CrawlJobListing(
                id=UUID(int=4004),
                crawl_job_id=UUID(int=5004),
                source_site="offertoday",
                source_job_id="offertoday-tie",
                source_url="https://example.test/4004",
                listing_payload={"listing": 4004},
                detail_status="pending",
                created_at=timestamp,
                updated_at=timestamp,
            ),
        ]
        db.add_all(rows)
        db.flush()

        service = OfferTodayJobRepairService(db)
        latest_completed = service.get_latest_completed_listing("offertoday-tie")
        latest = service.get_latest_listing("offertoday-tie")

    assert latest_completed is not None
    assert latest_completed.id.int == 4002
    assert latest is not None
    assert latest.id.int == 4004


class _Extractor:
    def __init__(self, entered=None, release=None):
        self.entered, self.release = entered, release
        self.inputs = []

    async def extract(self, **inputs):
        self.inputs.append(inputs)
        if self.entered is not None:
            self.entered.set()
            if not self.release.wait(10):
                raise RuntimeError("Test did not release the Source extractor")
        name = "Kubernetes" if "Kubernetes" in inputs["description"] else "Python"
        return {
            "summary": f"Current {name} source summary",
            "skills": [
                {
                    "name": name,
                    "disposition": "match_existing",
                    "existing_skill": "platform.kubernetes"
                    if name == "Kubernetes"
                    else "backend.python",
                    "evidence": f"Requires {name}",
                }
            ],
            "confidence": 0.8,
            "experience": {
                "experience_level": "mid_level",
                "experience_min_years": 2,
                "experience_max_years": 4,
                "summary": "Two to four years",
                "evidence": [f"Requires {name}"],
            },
            "related_jobs": [
                {
                    "job_id": str(inputs["related_jobs_candidates"][0]["id"]),
                    "reason": f"Current {name} responsibilities",
                }
            ]
            if inputs["related_jobs_candidates"]
            else [],
        }


def _service(monkeypatch, database, extractor):
    monkeypatch.setattr("app.services.ai_enrichment_service.SessionLocal", database)
    monkeypatch.setattr(
        "app.services.ai_enrichment_service.get_llm_status", lambda _: {}
    )
    service = AIEnrichmentService()
    service.insight_extractor = extractor
    return service


def test_publish_rechecks_fingerprint_without_hydrating_unused_source_attributes(
    database, monkeypatch
):
    identity = _create(database)
    hydrated = []
    original = SourceJobAttributes.get

    def record_read(attributes, job_id):
        hydrated.append(job_id)
        return original(attributes, job_id)

    monkeypatch.setattr(SourceJobAttributes, "get", record_read)
    extractor = _Extractor()
    service = _service(monkeypatch, database, extractor)
    assert asyncio.run(service.enrich_job_id(identity))["status"] == "success"
    assert hydrated == []
    assert len(extractor.inputs) == 1
    with database() as db:
        job = db.get(Job, identity)
        expected = JobEnrichmentEvidence(db).inspect(job).enrichment_input
        snapshot = db.get(JobRelatedJobsSnapshot, identity)
        assert snapshot.source_evidence_hash == expected.input_fingerprint
        assert job.ai_summary == "Current Python source summary"


def test_source_detail_marks_retained_intelligence_stale_after_description_repair(
    database, client, monkeypatch
):
    identity = _create(database)
    extractor = _Extractor()
    service = _service(monkeypatch, database, extractor)
    assert asyncio.run(service.enrich_job_id(identity))["status"] == "success"
    original = client.get(f"/api/jobs/{identity}")
    assert original.status_code == 200
    original = original.json()
    assert original["job_intelligence_freshness"] == "current"
    assert original["ai_summary"] == "Current Python source summary"
    selection = {"filters": {"source_sites": ["jobsdb"]}, "limit": 10}
    assert client.post("/api/ai/pending/preview", json=selection).json()["effective_item_count"] == 0
    with database() as db:
        prior = _intelligence(db, identity)
        JobsDBDetailRepairService(db).apply_parsed_detail(
            db.get(Job, identity),
            {
                "description_html": "Operate Kubernetes clusters",
                "source_attribute_evidence": _evidence().to_payload(),
            },
        )
        db.commit()
    repaired = client.get(f"/api/jobs/{identity}")
    assert repaired.status_code == 200
    repaired = repaired.json()
    assert repaired["description"] == "Operate Kubernetes clusters"
    assert repaired["ai_summary"] == original["ai_summary"]
    assert repaired["ai_enriched_at"] == original["ai_enriched_at"]
    assert [skill["name"] for skill in repaired["skill_state"]["skills"]] == ["Python"]
    assert repaired["job_intelligence_freshness"] == "stale"
    preview = client.post("/api/ai/pending/preview", json=selection)
    assert preview.status_code == 200
    assert preview.json()["effective_item_count"] == 1
    assert client.get("/api/ai/pending/filter-options").json() == {"sources": [{
        "source_site": "jobsdb", "classification_paths": [], "classifications": [],
    }]}
    with database() as db:
        assert _intelligence(db, identity) == prior
    assert len(extractor.inputs) == 1
    assert asyncio.run(service.enrich_job_id(identity))["status"] == "success"
    replacement = client.get(f"/api/jobs/{identity}").json()
    assert replacement["job_intelligence_freshness"] == "current"
    assert replacement["ai_summary"] == "Current Kubernetes source summary"
    assert [skill["name"] for skill in replacement["skill_state"]["skills"]] == ["Kubernetes"]
    assert client.post("/api/ai/pending/preview", json=selection).json()["effective_item_count"] == 0


@pytest.mark.parametrize("source", ["jobsdb", "ctgoodjobs", "offertoday"])
@pytest.mark.parametrize("mutation", ["title", "description_tail", "role", "attributes", "metadata", "identical"])
def test_source_detail_and_pending_selection_share_complete_input_freshness(
    database, client, monkeypatch, source, mutation
):
    description = 'Build Python platforms. "香港\\路径"\n\t' * 110
    identity = _create(database, source_site=source, description=description)
    with database() as db:
        job = db.get(Job, identity)
        job.title = '工程師 "Python" / 日本語 🚀'
        job.source_classification_name = '科技\n平台'
        job.source_subclassification_name = '研发\\服務'
        db.commit()
    extractor = _Extractor()
    service = _service(monkeypatch, database, extractor)
    assert asyncio.run(service.enrich_job_id(identity))["status"] == "success"
    selection = {"filters": {"source_sites": [source]}, "limit": 1}
    assert client.get(f"/api/jobs/{identity}").json()["job_intelligence_freshness"] == "current"
    assert client.post("/api/ai/pending/preview", json=selection).json()["effective_item_count"] == 0
    with database() as db:
        job = db.get(Job, identity)
        prior = _intelligence(db, identity)
        if mutation == "attributes":
            SourceJobAttributes(db).project(identity, _evidence(source, work_arrangements=("Remote",)))
        else:
            changes = {
                "title": {"title": '工程師 "Kubernetes"'},
                "description_tail": {"description": description + "Requires Kubernetes"},
                "role": {"source_subclassification_name": "Accounting"},
                "metadata": {"location": "Updated location", "salary_min": 35000},
                "identical": {"description": description},
            }[mutation]
            for field, value in changes.items():
                setattr(job, field, value)
        db.commit()
    detail = client.get(f"/api/jobs/{identity}").json()
    stale = mutation not in {"metadata", "identical"}
    assert detail["job_intelligence_freshness"] == ("stale" if stale else "current")
    assert detail["enrichment_eligibility"] == ("stale" if stale else "current")
    preview = client.post("/api/ai/pending/preview", json=selection)
    assert preview.status_code == 200, preview.text
    assert preview.json()["matching_pending_count"] == int(stale)
    assert preview.json()["effective_item_count"] == int(stale)
    with database() as db:
        assert _intelligence(db, identity) == prior
    assert len(extractor.inputs) == 1


@pytest.mark.parametrize("marker", ["historical_hash", "missing_snapshot", "missing_attributes"])
def test_source_detail_does_not_claim_unverifiable_intelligence_current(
    database, client, monkeypatch, marker
):
    identity = _create(database)
    extractor = _Extractor()
    service = _service(monkeypatch, database, extractor)
    assert asyncio.run(service.enrich_job_id(identity))["status"] == "success"
    with database() as db:
        if marker == "historical_hash":
            db.get(JobRelatedJobsSnapshot, identity).source_evidence_hash = SourceJobAttributes(db).get(identity).evidence_hash
        elif marker == "missing_snapshot":
            db.delete(db.get(JobRelatedJobsSnapshot, identity))
        else:
            db.delete(db.get(JobSourceAttributeProjection, identity))
        db.commit()
    detail = client.get(f"/api/jobs/{identity}").json()
    assert detail["job_intelligence_freshness"] == "stale"
    assert detail["ai_summary"] == "Current Python source summary"
    preview = client.post("/api/ai/pending/preview", json={"filters": {"source_sites": ["jobsdb"]}, "limit": 1})
    assert preview.json()["effective_item_count"] == (0 if marker == "missing_attributes" else 1)
    assert len(extractor.inputs) == 1


def test_source_repair_during_generation_discards_old_description_response(
    database, monkeypatch
):
    identity = _create(database)
    entered, release = Event(), Event()
    service = _service(monkeypatch, database, _Extractor(entered, release))
    with database() as db:
        original_hash = SourceJobAttributes(db).get(identity).evidence_hash
    with ThreadPoolExecutor(max_workers=1) as executor:
        work = executor.submit(lambda: asyncio.run(service.enrich_job_id(identity)))
        try:
            assert entered.wait(5)
            with database() as db:
                JobsDBDetailRepairService(db).apply_parsed_detail(
                    db.get(Job, identity),
                    {
                        "description_html": "Operate Kubernetes clusters",
                        "source_attribute_evidence": _evidence().to_payload(),
                    },
                )
                db.commit()
                assert (
                    SourceJobAttributes(db).get(identity).evidence_hash == original_hash
                )
        finally:
            release.set()
        result = work.result(timeout=5)
    assert result["status"] == "error"
    assert result["error_code"] == "job_evidence_changed"
    with database() as db:
        job = db.get(Job, identity)
        assert job.description == "Operate Kubernetes clusters"
        assert job.ai_summary == "Retained source summary"
        assert job.ai_enriched_at is None
        assert job.experience_summary == "Retained source experience"
        assert job.experience_evidence == ["Retained evidence"]


def _seed_related(database, identity):
    with database() as db:
        source = db.get(Job, identity)
        target = Job(
            job_id="source-ai-related",
            source_site="jobsdb",
            source_job_id="related",
            company_id=source.company_id,
            title="Related Platform Engineer",
            description="Build Python platforms and Kubernetes clusters",
        )
        db.add(target)
        db.commit()
        return target.id


def test_source_snapshot_reads_require_current_description_not_just_attributes(
    database, monkeypatch
):
    identity = _create(database)
    target = _seed_related(database, identity)
    extractor = _Extractor()
    service = _service(monkeypatch, database, extractor)
    assert asyncio.run(service.enrich_job_id(identity))["status"] == "success"
    with database() as db:
        source_hash = SourceJobAttributes(db).get(identity).evidence_hash
        snapshot_hash = db.get(JobRelatedJobsSnapshot, identity).source_evidence_hash
        ranked = RelatedJobsService(db).recommend_for_job(identity)
        assert ranked["result_source"] == "ai_ranked"
        assert ranked["recommendations"][0]["id"] == target
        JobRepository().upsert_source_job(
            db,
            {
                "source_site": "jobsdb",
                "source_job_id": "source-ai-job",
                "description": "Operate Kubernetes clusters",
            },
            auto_commit=False,
        )
        db.commit()
        assert SourceJobAttributes(db).get(identity).evidence_hash == source_hash
    with database() as db:
        assert (
            db.get(JobRelatedJobsSnapshot, identity).source_evidence_hash
            == snapshot_hash
        )
        fallback = RelatedJobsService(db).recommend_for_job(identity)
        assert fallback["result_source"] == "similarity"
        # Stale AI explanations are excluded. The same title can still be
        # independently recommended by the current lexical fallback.
        match, = fallback["recommendations"]
        assert match["id"] == target and match["combined_score"] > 0
        assert not match.get("reason")
    assert len(extractor.inputs) == 1


def _intelligence(db, identity):
    job = db.get(Job, identity)
    snapshot = db.get(JobRelatedJobsSnapshot, identity)
    return {
        "summary": job.ai_summary,
        "enriched_at": job.ai_enriched_at,
        "experience": (
            job.experience_level,
            job.experience_min_years,
            job.experience_max_years,
            job.experience_summary,
            job.experience_evidence,
        ),
        "skills": [
            (row.skill_code, row.provenance)
            for row in db.query(CurrentJobSkillAssignment)
            .filter_by(job_id=identity)
            .all()
        ],
        "mentions": [
            (row.id, row.skill_code, row.status, row.provenance)
            for row in db.query(CurrentJobSkillMention).filter_by(job_id=identity).all()
        ],
        "snapshot": (
            snapshot.source_evidence_hash,
            snapshot.updated_at,
            snapshot.completed_at,
            snapshot.model_provenance,
        ),
        "related": [
            (row.target_job_id, row.position, row.reason)
            for row in db.query(JobRelatedJobsSnapshotItem)
            .filter_by(source_job_id=identity)
            .all()
        ],
    }


@pytest.mark.parametrize("source_site", ["jobsdb", "ctgoodjobs", "offertoday"])
@pytest.mark.parametrize(
    "changes",
    [
        {"title": "Updated Platform Engineer"},
        {"description": "Operate Kubernetes clusters"},
        {"description": None},
        {"description": "Build Python platforms"},
        {"location": "Updated location", "salary_min": 35000},
    ],
)
def test_source_upsert_fences_every_output_but_allows_current_input(
    database,
    monkeypatch,
    source_site,
    changes,
):
    identity = _create(database, source_site=source_site)
    _seed_related(database, identity)
    service = _service(monkeypatch, database, _Extractor())
    assert asyncio.run(service.enrich_job_id(identity))["status"] == "success"
    with database() as db:
        prior = _intelligence(db, identity)
        attribute_hash = SourceJobAttributes(db).get(identity).evidence_hash
        assert prior["skills"][0][1]["job_evidence_hash"] == prior["snapshot"][0]
        assert prior["snapshot"][0] != attribute_hash
    entered, release = Event(), Event()
    service.insight_extractor = _Extractor(entered, release)
    with ThreadPoolExecutor(max_workers=1) as executor:
        work = executor.submit(lambda: asyncio.run(service.enrich_job_id(identity)))
        try:
            assert entered.wait(5)
            with database() as db:
                JobRepository().upsert_source_job(
                    db,
                    {
                        "source_site": source_site,
                        "source_job_id": "source-ai-job",
                        **changes,
                    },
                    auto_commit=False,
                )
                db.commit()
        finally:
            release.set()
        result = work.result(timeout=5)
    changed_input = (
        "title" in changes
        or changes.get("description", "Build Python platforms")
        != "Build Python platforms"
    )
    with database() as db:
        job = db.get(Job, identity)
        for field, value in changes.items():
            assert getattr(job, field) == value
        assert SourceJobAttributes(db).get(identity).evidence_hash == attribute_hash
        if changed_input:
            assert result["error_code"] == "job_evidence_changed"
            assert _intelligence(db, identity) == prior
        else:
            assert result["status"] == "success"
            assert job.ai_enriched_at > prior["enriched_at"]
            assert (
                db.get(JobRelatedJobsSnapshot, identity).source_evidence_hash
                == prior["snapshot"][0]
            )


def test_source_ai_uses_full_description_beyond_search_document_limit(
    database, monkeypatch
):
    description = "Build Python platforms. " * 110
    identity = _create(database, description=description)
    entered, release = Event(), Event()
    service = _service(monkeypatch, database, _Extractor(entered, release))
    with ThreadPoolExecutor(max_workers=1) as executor:
        work = executor.submit(lambda: asyncio.run(service.enrich_job_id(identity)))
        try:
            assert entered.wait(5)
            with database() as db:
                job = db.get(Job, identity)
                document = EmbeddingDocumentBuilder().build_for_job(job)
                JobRepository().upsert_source_job(
                    db,
                    {
                        "source_site": "jobsdb",
                        "source_job_id": "source-ai-job",
                        "description": description + "Requires Kubernetes",
                    },
                    auto_commit=False,
                )
                assert (
                    EmbeddingDocumentBuilder().build_for_job(job).document_hash
                    == document.document_hash
                )
                db.commit()
        finally:
            release.set()
        assert work.result(timeout=5)["error_code"] == "job_evidence_changed"


@pytest.mark.parametrize(
    "mutation", [
        "attributes", "missing_attributes", "soft_delete", "physical_delete",
        "legacy_role", "origin",
    ]
)
def test_source_response_discards_changed_or_missing_evidence(
    database, monkeypatch, mutation
):
    identity = _create(database)
    entered, release = Event(), Event()
    service = _service(monkeypatch, database, _Extractor(entered, release))
    with ThreadPoolExecutor(max_workers=1) as executor:
        work = executor.submit(lambda: asyncio.run(service.enrich_job_id(identity)))
        try:
            assert entered.wait(5)
            with database() as db:
                job = db.query(Job).filter_by(id=identity).with_for_update().one()
                if mutation == "attributes":
                    SourceJobAttributes(db).project(
                        identity, _evidence(work_arrangements=("Remote",))
                    )
                elif mutation == "missing_attributes":
                    db.execute(
                        delete(JobSourceAttributeProjection).where(
                            JobSourceAttributeProjection.job_id == identity
                        )
                    )
                elif mutation == "soft_delete":
                    job.is_deleted = True
                elif mutation == "legacy_role":
                    # Simulate a retained legacy fact being corrected outside
                    # the retired source-attribute scalar writer.
                    job.source_subclassification_name = "Accounting"
                elif mutation == "origin":
                    job.source_site = "ctgoodjobs"
                else:
                    db.execute(delete(Job).where(Job.id == identity))
                db.commit()
        finally:
            release.set()
        result = work.result(timeout=5)
    assert result["status"] == "error"
    assert result["error_code"] == "job_evidence_changed"
    with database() as db:
        assert db.query(CurrentJobSkillMention).count() == 0
        assert db.query(JobRelatedJobsSnapshot).count() == 0
        job = db.get(Job, identity)
        if job:
            assert job.ai_summary == "Retained source summary"
            assert job.ai_enriched_at is None


def test_source_capture_and_snapshot_read_refresh_preloaded_facts_and_projection(
    database, monkeypatch
):
    identity = _create(database)
    _seed_related(database, identity)
    extractor = _Extractor()
    service = _service(monkeypatch, database, extractor)
    with database() as db:
        preloaded = db.get(Job, identity)
        projection = db.get(JobSourceAttributeProjection, identity)
        prior_hash = projection.evidence_hash
        with database() as writer:
            JobRepository().upsert_source_job(
                writer,
                {
                    "source_site": "jobsdb",
                    "source_job_id": "source-ai-job",
                    "title": "Current Platform Role",
                    "description": "Operate Kubernetes clusters",
                },
                auto_commit=False,
            )
            SourceJobAttributes(writer).project(
                identity, _evidence(work_arrangements=("Remote",))
            )
            writer.commit()
        assert preloaded.title == "Source Platform Engineer"
        assert projection.evidence_hash == prior_hash
        assert asyncio.run(service.enrich_job(preloaded, db))["status"] == "success"
        assert extractor.inputs[0]["title"] == "Current Platform Role"
        assert extractor.inputs[0]["description"] == "Operate Kubernetes clusters"
        captured = (
            JobEnrichmentEvidence(db)
            .inspect(preloaded)
            .enrichment_input.input_fingerprint
        )
        assert db.get(JobRelatedJobsSnapshot, identity).source_evidence_hash == captured
        assert projection.evidence_hash != prior_hash
        db.commit()
        assert asyncio.run(service.enrich_job(preloaded, db))["status"] == "success"
        assert (
            RelatedJobsService(db).recommend_for_job(identity)["result_source"]
            == "ai_ranked"
        )
        with database() as writer:
            JobRepository().upsert_source_job(
                writer,
                {
                    "source_site": "jobsdb",
                    "source_job_id": "source-ai-job",
                    "title": "Newer title",
                },
                auto_commit=False,
            )
            writer.commit()
        assert preloaded.title == "Current Platform Role"
        detail = compose_current_job_detail(db, preloaded)
        assert detail.title == "Newer title"
        assert detail.job_intelligence_freshness == "stale"
        assert (
            RelatedJobsService(db).recommend_for_job(identity)["result_source"]
            == "similarity"
        )
        assert preloaded.title == "Newer title"


@pytest.mark.parametrize(
    "mutation", ["historical_hash", "attributes", "missing_attributes", "metadata"]
)
def test_source_snapshot_requires_verifiable_current_input(
    database, monkeypatch, mutation
):
    identity = _create(database)
    target = _seed_related(database, identity)
    extractor = _Extractor()
    service = _service(monkeypatch, database, extractor)
    assert asyncio.run(service.enrich_job_id(identity))["status"] == "success"
    with database() as db:
        snapshot = db.get(JobRelatedJobsSnapshot, identity)
        saved_time = snapshot.updated_at
        if mutation == "historical_hash":
            snapshot.source_evidence_hash = (
                SourceJobAttributes(db).get(identity).evidence_hash
            )
        elif mutation == "attributes":
            SourceJobAttributes(db).project(
                identity, _evidence(work_arrangements=("Remote",))
            )
        elif mutation == "missing_attributes":
            db.execute(
                delete(JobSourceAttributeProjection).where(
                    JobSourceAttributeProjection.job_id == identity
                )
            )
        else:
            JobRepository().upsert_source_job(
                db,
                {
                    "source_site": "jobsdb",
                    "source_job_id": "source-ai-job",
                    "location": "New location",
                },
                auto_commit=False,
            )
        db.commit()
        assert RelatedJobsService(db).recommend_for_job(identity)["result_source"] == (
            "ai_ranked" if mutation == "metadata" else "similarity"
        )
        assert db.query(JobRelatedJobsSnapshotItem).one().target_job_id == target
        if mutation != "historical_hash":
            assert db.get(JobRelatedJobsSnapshot, identity).updated_at == saved_time
    assert len(extractor.inputs) == 1


def test_source_upsert_waits_for_guarded_ai_publication_transaction(
    database, monkeypatch
):
    identity = _create(database)
    publishing, release = Event(), Event()

    class PausedSkillPublication(CurrentSkillEnrichment):
        def replace_job_skills(self, **values):
            publishing.set()
            if not release.wait(10):
                raise RuntimeError("Test did not release Source publication")
            return super().replace_job_skills(**values)

    service = _service(monkeypatch, database, _Extractor())
    monkeypatch.setattr(
        "app.services.ai_enrichment_service.CurrentSkillEnrichment",
        PausedSkillPublication,
    )

    def edit():
        with database() as db:
            JobRepository().upsert_source_job(
                db,
                {
                    "source_site": "jobsdb",
                    "source_job_id": "source-ai-job",
                    "description": "Operate Kubernetes clusters",
                },
                auto_commit=False,
            )
            db.commit()

    with ThreadPoolExecutor(max_workers=2) as executor:
        work = executor.submit(lambda: asyncio.run(service.enrich_job_id(identity)))
        try:
            assert publishing.wait(5)
            writer = executor.submit(edit)
            deadline = time.monotonic() + 3
            blocked = False
            while time.monotonic() < deadline:
                with database() as db:
                    blocked = bool(
                        db.execute(
                            text(
                                "SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
                                "AND wait_event_type = 'Lock' AND cardinality(pg_blocking_pids(pid)) > 0"
                            )
                        ).first()
                    )
                if blocked:
                    break
                time.sleep(0.02)
            assert blocked, "Source writer did not wait for guarded AI publication"
        finally:
            release.set()
        assert work.result(timeout=5)["status"] == "success"
        writer.result(timeout=5)
    with database() as db:
        job = db.get(Job, identity)
        assert job.description == "Operate Kubernetes clusters"
        assert job.ai_summary == "Current Python source summary"
        assert db.get(JobRelatedJobsSnapshot, identity).source_evidence_hash != (
            JobEnrichmentEvidence(db).inspect(job).enrichment_input.input_fingerprint
        )


@pytest.mark.parametrize("source", ["jobsdb", "ctgoodjobs", "hkstp"])
def test_repeat_collection_only_invalidates_enrichment_for_different_evidence(
    database, client, monkeypatch, source,
):
    from datetime import UTC

    from app.job_intelligence.foundation import Provenance
    from app.job_intelligence.source_attributes import SourceEmploymentLabelEvidence
    from app.workflows.ingest_service import JobIngestService

    identity = _create(database, source_site=source)
    ingest = JobIngestService(session_factory=database)

    def observe(day, *, contract=False):
        label = SourceEmploymentLabelEvidence(
            source_order=0, raw_label="Contract" if contract else "Full-time",
            raw_code=None, normalized_lookup_key=None,
            mapped_type_code="contract" if contract else "full_time",
            mapping_id=None, provenance=Provenance(
                method="detail", source_site=source,
                evidence_refs=({"source_job_id": "source-ai-job"},),
                captured_at=datetime(2026, 9, day, tzinfo=UTC),
            ),
        )
        evidence = SourceJobAttributeEvidence(
            source_site=source, classification_paths=(), employment_labels=(label,),
        )
        with database() as db:
            ingest.project_source_attributes(
                db, db.get(Job, identity), {"source_attribute_evidence": evidence.to_payload()},
            )
            db.commit()
            return SourceJobAttributes(db).get(identity)

    original = observe(1)
    extractor = _Extractor()
    service = _service(monkeypatch, database, extractor)
    assert asyncio.run(service.enrich_job_id(identity))["status"] == "success"
    selection = {"filters": {"source_sites": [source]}, "limit": 1}
    for day in (2, 9, 17):
        assert observe(day) == original
        assert client.get(f"/api/jobs/{identity}").json()["job_intelligence_freshness"] == "current"
        assert client.post("/api/ai/pending/preview", json=selection).json()["effective_item_count"] == 0
    changed = observe(18, contract=True)
    assert changed.evidence_hash != original.evidence_hash
    assert changed.source_employment_labels[0].provenance["captured_at"].startswith("2026-09-18")
    assert client.get(f"/api/jobs/{identity}").json()["job_intelligence_freshness"] == "stale"
    assert client.post("/api/ai/pending/preview", json=selection).json()["effective_item_count"] == 1
    assert len(extractor.inputs) == 1


def test_verified_labour_department_order_keeps_ai_current_across_rotating_links(
    database, client, monkeypatch,
):
    from uuid import uuid4

    from app.models.crawl_job import CrawlJob
    from app.sources.connectors.base import JobDetailData
    from app.workflows.generic_source_flows import _ingest_generic_detail

    site = "jobs_gov_hk"
    order = "23-26-0123456"
    prefix = "https://www1.jobs.gov.hk/0/en/jobseeker/jobCard/?order="
    observed_urls = []

    def observe(marker, *, page=1, contract=False, order_raw=order + " EN"):
        url = f"{prefix}{marker * 59}%3D&from=joblist&page={page}"
        observed_urls.append(url)
        batch, owner, listing = uuid4(), uuid4(), uuid4()
        with database.begin() as db:
            db.add_all([
                CrawlJob(
                    id=batch, source_site=site, status="completed", trigger_type="manual",
                    request_payload={"crawl_phase": "listing"},
                ),
                CrawlJob(
                    id=owner, source_site=site, status="running", trigger_type="manual",
                    request_payload={"crawl_phase": "detail", "skip_existing": True},
                ),
                CrawlJobListing(
                    id=listing, crawl_job_id=batch, source_site=site, source_job_id=order,
                    source_url=url, detail_status="running", last_detail_crawl_job_id=owner,
                    listing_payload={"source_job_id": order, "title": "Python engineer", "source_url": url},
                ),
            ])
        _ingest_generic_detail(
            source_site=site,
            detail=JobDetailData(
                source_job_id=order, source_url=url, title="Python engineer", company_name="Example",
                description="Build Python services and support internal automation.",
                source_classification_id=site + ":jobtype_5", source_classification_name="Technology",
                employment_type="Contract" if contract else "Full-time",
                raw_data={"order_no": order, "order_no_raw": order_raw},
            ),
            crawl_job_id=str(owner), listing_id=str(listing), listing_ids=[str(listing)],
            session_factory=database, sync_buffer=None,
        )
        with database() as db:
            job = db.query(Job).one()
            assert job.raw_data["source_url"] == observed_urls[0]
            assert db.get(CrawlJobListing, listing).source_url == url
            return job.id, SourceJobAttributes(db).get(job.id)

    identity, initial = observe("a")
    extractor = _Extractor()
    service = _service(monkeypatch, database, extractor)
    assert asyncio.run(service.enrich_job_id(identity))["status"] == "success"
    selection = {"filters": {"source_sites": [site]}, "limit": 1}
    for marker in ("b", "c"):
        assert observe(marker) == (identity, initial)
        assert client.get(f"/api/jobs/{identity}").json()["job_intelligence_freshness"] == "current"
        assert client.post("/api/ai/pending/preview", json=selection).json()["effective_item_count"] == 0
    _, changed = observe("d", contract=True)
    assert changed.evidence_hash != initial.evidence_hash
    assert changed.source_employment_labels[0].provenance["evidence_refs"][0]["source_url"] == observed_urls[-1]
    assert client.get(f"/api/jobs/{identity}").json()["job_intelligence_freshness"] == "stale"
    assert client.post("/api/ai/pending/preview", json=selection).json()["effective_item_count"] == 1
    assert len(extractor.inputs) == 1
    _, moved = observe("e", contract=True, page=2)
    assert moved.evidence_hash != changed.evidence_hash
    _, unverified = observe("f", contract=True, page=2, order_raw="")
    assert unverified.evidence_hash != moved.evidence_hash
