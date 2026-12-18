from __future__ import annotations

import csv
import asyncio
from concurrent.futures import ThreadPoolExecutor
from threading import Event
import time
from io import StringIO
import os
from uuid import UUID

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import jobs as jobs_api
from app.api import ai as ai_api
from app.api import retrieval as retrieval_api
from app.database import Base, get_db
from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.models import Job
from app.models.source_job_attributes import EmploymentType
from app.services.manual_job_intake import ManualJobIntake
from app.schemas.job import ManualJobCreateSchema
from app.search.embedding_contract import EMBEDDING_DIMENSIONS
from app.models.manual_job import ManualJobEvidence
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentTaxonomyNodeRecord,
)
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.services.ai_enrichment_service import AIEnrichmentService
from app.services.enrichment_run_service import EnrichmentRunService
from app.job_intelligence.current_taxonomies.enrichment import CurrentSkillEnrichment
from app.services.related_jobs_service import RelatedJobsService


class _EmbeddingModel:
    def encode(self, text, *, normalize_embeddings):
        return ([0.0, 1.0] if "Kubernetes" in text else [1.0, 0.0]) + [0.0] * (
            EMBEDDING_DIMENSIONS - 2
        )


@pytest.fixture()
def database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Manual Job lifecycle tests require a dedicated *_test database")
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
        db.commit()
    try:
        yield factory
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture()
def client(database):
    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.include_router(ai_api.router)
    app.include_router(retrieval_api.router, prefix="/api")

    def session():
        with database() as db:
            yield db

    app.dependency_overrides[get_db] = session
    with TestClient(app) as http:
        yield http


def _command(**changes):
    return {
        "company": {"mode": "new", "name": "Manual Lifecycle Company"},
        "title": "Manual Platform Engineer",
        "description": "Build reliable Python platforms",
        "employment_type_codes": ["full_time"],
        **changes,
    }


def _create(client, command=None):
    response = client.post(
        "/api/jobs/manual",
        json=command or _command(),
        headers={"Idempotency-Key": "manual-create"},
    )
    assert response.status_code == 200, response.text
    return response.json()


@pytest.mark.integration
def test_manual_create_detail_and_edit_never_invent_an_original_source_url(client):
    created = _create(client)
    assert created["original_job_url"] is None
    assert client.get(f"/api/jobs/{created['id']}").json()["original_job_url"] is None
    updated = client.patch(
        f"/api/jobs/manual/{created['id']}",
        json=_command(
            company={"mode": "existing", "company_id": created["company_id"]}
        ),
        headers={"Idempotency-Key": "manual-update"},
    )
    assert updated.status_code == 200, updated.text
    assert updated.json()["original_job_url"] is None


@pytest.mark.integration
def test_manual_write_sync_holds_no_post_commit_reads(client, database, monkeypatch):
    engine = database.kw["bind"]
    database.configure(expire_on_commit=True)
    observed = []

    def sync(db, key):
        observed.append((str(key), db.in_transaction(), engine.pool.checkedout()))
        return True

    monkeypatch.setattr("app.api.jobs_routes.manual.sync_job_id_best_effort", sync)
    created = _create(client)
    response = client.patch(
        f"/api/jobs/manual/{created['id']}",
        json=_command(
            company={"mode": "existing", "company_id": created["company_id"]},
            title="Updated Job",
        ),
        headers={"Idempotency-Key": "manual-edit-free-connection"},
    )
    assert response.status_code == 200, response.text
    assert response.json()["title"] == "Updated Job"
    assert observed == [(created["id"], False, 0)] * 2


@pytest.mark.integration
def test_manual_entry_can_be_filtered_counted_and_exported(client, database):
    created = _create(client)
    with database() as db:
        db.add(
            Job(
                job_id="collected-control",
                source_site="jobsdb",
                source_job_id="collected-control",
                title="Collected Control",
                description="Python platforms",
                company_id=UUID(created["company_id"]),
            )
        )
        db.commit()
    request = {
        "scope": {
            "layers": [
                {
                    "client_id": "manual-origin",
                    "structured_filters": {"source_site": "manual"},
                }
            ]
        }
    }
    search = client.post("/api/jobs/search", json=request)
    assert search.status_code == 200, search.text
    assert [job["id"] for job in search.json()["jobs"]] == [created["id"]]
    assert search.json()["layer_summaries"][0]["label"] == "Source: Manual Entry"
    sources = client.post("/api/jobs/search/facets", json=request).json()["sources"]
    assert next(option for option in sources if option["id"] == "manual")["count"] == 1
    assert (
        next(option for option in sources if option["id"] == "manual")["label"]
        == "Manual Entry"
    )
    legacy = client.get("/api/jobs/search", params={"source_site": "manual"})
    assert legacy.status_code == 200, legacy.text
    assert [job["id"] for job in legacy.json()["jobs"]] == [created["id"]]
    exported = client.post("/api/jobs/search/export", json=request)
    assert exported.status_code == 200, exported.text
    rows = list(csv.DictReader(StringIO(exported.content.decode("utf-8-sig"))))
    assert len(rows) == 1
    assert rows[0]["job_id"] == created["job_id"]
    assert rows[0]["original_job_url"] == ""


@pytest.mark.integration
@pytest.mark.parametrize("mode", ["lexical", "semantic", "hybrid"])
def test_public_csv_exact_limit_and_retrieval_fallback_metadata(client, database, monkeypatch, mode):
    import httpx
    from sqlalchemy import insert
    from app.models import Company
    from app.services.retrieval_client import RetrievalClient

    # Public proxy and internal export both use the real guarded PG session.
    monkeypatch.setattr(jobs_api, "RetrievalClient", lambda **kwargs: RetrievalClient(
        base_url="http://testserver", transport=httpx.ASGITransport(app=client.app)
    ))
    with database() as db:
        company = Company(company_id="csv-boundary-company", source_site="jobsdb",
                          source_company_id="csv-boundary-company", name='平台 "Company",\nSecond line')
        db.add(company)
        db.flush()
        db.execute(insert(Job), [{
            "job_id": f"csv-boundary-{index:05d}", "source_site": "jobsdb",
            "source_job_id": f"csv-boundary-{index:05d}", "company_id": company.id,
            "title": '平台 "Lead",\nEngineer' if index == 0 else f"Boundary {index}",
            "description": "Boundary Python descriptions", "is_deleted": False,
        } for index in range(10000)])
        db.commit()
        company_id = company.id
    request = {"scope": {"layers": []}, "retrieval_mode": mode, "page": 2, "page_size": 24, "include_facets": False}
    search = client.post("/api/jobs/search", json=request)
    assert search.status_code == 200, search.text
    assert search.json()["total"] == 10000
    assert search.json()["export_max_rows"] == 10000
    exported = client.post("/api/jobs/search/export", json=request)
    assert exported.status_code == 200, exported.text
    assert exported.headers["x-export-row-count"] == "10000"
    assert exported.headers["content-type"] == "text/csv; charset=utf-8"
    assert exported.headers["content-disposition"] == 'attachment; filename="job-search-export.csv"'
    records = list(csv.DictReader(StringIO(exported.content.decode("utf-8"))))
    assert len(records) == 10000  # Every page, regardless of page=2/size=24.
    special = next(row for row in records if row["job_id"] == "csv-boundary-00000")
    assert special["title"] == '平台 "Lead",\nEngineer'
    assert special["company_name"] == '平台 "Company",\nSecond line'
    with database() as db:
        db.add(Job(job_id="csv-boundary-extra", source_site="jobsdb",
                   source_job_id="csv-boundary-extra", company_id=company_id,
                   title="Collection grew", description="Boundary Python descriptions"))
        db.commit()
    rejected = client.post("/api/jobs/search/export", json=request)
    assert rejected.status_code == 422
    assert rejected.json()["detail"]["code"] == "job_search_export_too_large"
    assert rejected.json()["detail"]["details"] == {"max_rows": 10000, "total": 10001}
    assert "x-export-row-count" not in rejected.headers
    # Count can change after a successful list; actual serialized rows win.
    with database() as db:
        db.query(Job).filter(Job.job_id != "csv-boundary-00000").update({Job.is_deleted: True})
        db.commit()
    narrowed = client.post("/api/jobs/search/export", json=request)
    assert narrowed.status_code == 200
    assert narrowed.headers["x-export-row-count"] == "1"
    assert len(list(csv.DictReader(StringIO(narrowed.text)))) == 1


@pytest.mark.integration
def test_export_rechecks_materialized_rows_when_count_was_outdated(client, database, monkeypatch):
    _create(client)
    build = jobs_api._build_export_rows
    def grew(query):
        rows = build(query)
        return rows * 10001
    monkeypatch.setattr(jobs_api, "_build_export_rows", grew)
    rejected = client.post("/api/jobs/search/export", json={"scope": {"layers": []}})
    assert rejected.status_code == 422
    assert rejected.json()["detail"]["details"] == {"max_rows": 10000, "total": 10001}


@pytest.mark.integration
def test_public_search_counts_survivors_on_out_of_range_and_empty_pages(client, database):
    created = _create(client)
    with database() as db:
        rows = [
            Job(
                job_id=f"page-cohort-{index}",
                source_site="jobsdb",
                source_job_id=f"page-cohort-{index}",
                title=f"Page Cohort Role {index}",
                description="Pagination survivor cohort",
                company_id=UUID(created["company_id"]),
            )
            for index in range(3)
        ]
        db.add_all(rows)
        db.commit()
        identities = [row.id for row in rows]
    request = {
        "scope": {"layers": [{
            "client_id": "page-cohort",
            "text_expression": "Pagination survivor cohort",
            "structured_filters": {"source_site": "jobsdb"},
        }]},
        "retrieval_mode": "lexical",
        "page": 2,
        "page_size": 2,
        "include_facets": False,
    }
    initial = client.post("/api/jobs/search", json=request)
    assert initial.status_code == 200, initial.text
    assert initial.json()["total"] == 3
    assert initial.json()["total_pages"] == 2
    assert len(initial.json()["jobs"]) == 1
    with database() as db:
        for identity in identities[1:]:
            db.get(Job, identity).is_deleted = True
        db.commit()
    out_of_range = client.post("/api/jobs/search", json=request)
    assert out_of_range.status_code == 200, out_of_range.text
    assert out_of_range.json()["jobs"] == []
    assert out_of_range.json()["page"] == 2
    assert out_of_range.json()["total"] == 1
    assert out_of_range.json()["total_pages"] == 1
    recovered = client.post("/api/jobs/search", json={**request, "page": 1})
    assert recovered.status_code == 200, recovered.text
    assert [row["id"] for row in recovered.json()["jobs"]] == [str(identities[0])]
    assert recovered.json()["applied_scope"] == initial.json()["applied_scope"]
    exported = client.post("/api/jobs/search/export", json=request)
    assert exported.status_code == 200, exported.text
    records = list(csv.DictReader(StringIO(exported.content.decode("utf-8-sig"))))
    assert [row["job_id"] for row in records] == ["page-cohort-0"]
    with database() as db:
        db.get(Job, identities[0]).is_deleted = True
        db.commit()
    empty = client.post("/api/jobs/search", json=request)
    assert empty.status_code == 200, empty.text
    assert empty.json()["jobs"] == []
    assert empty.json()["total"] == 0
    assert empty.json()["total_pages"] == 0


@pytest.mark.parametrize(
    ("source", "identity", "expected"),
    [
        ("jobsdb", "123", "https://hk.jobsdb.com/job/123"),
        ("ctgoodjobs", "ctgoodjobs:123", "https://jobs.ctgoodjobs.hk/job/123"),
        ("offertoday", "offertoday:123", "https://www.offertoday.com/hk/job/123"),
        ("manual", "manual:123", None),
    ],
)
def test_original_job_url_contract_is_shared_by_model_and_export(
    source, identity, expected
):
    job = Job(source_site=source, job_id=identity)
    assert job.original_job_url == expected
    assert jobs_api._build_original_job_url(job) == (expected or "")


@pytest.mark.integration
def test_manual_description_edits_persist_idempotently(client, database):
    created = _create(client)
    identity = UUID(created["id"])
    assert _create(client)["id"] == created["id"]
    command = _command(
        company={"mode": "existing", "company_id": created["company_id"]},
        description="Operate Kubernetes clusters",
    )
    headers = {"Idempotency-Key": "edit-description"}
    assert (
        client.patch(
            f"/api/jobs/manual/{identity}", json=command, headers=headers
        ).status_code
        == 200
    )
    assert (
        client.patch(
            f"/api/jobs/manual/{identity}", json=command, headers=headers
        ).status_code
        == 200
    )
    assert (
        client.patch(
            f"/api/jobs/manual/{identity}",
            json={**command, "title": "Updated Title"},
            headers={"Idempotency-Key": "edit-title"},
        ).status_code
        == 200
    )
    with database() as db:
        job = db.get(Job, identity)
        assert job.description == "Operate Kubernetes clusters"
        assert job.title == "Updated Title"


@pytest.mark.integration
def test_projection_event_rolls_back_with_the_manual_edit(client, database):
    created = _create(client)
    identity = UUID(created["id"])
    with database() as db:
        command = ManualJobCreateSchema.model_validate(
            _command(
                company={"mode": "existing", "company_id": created["company_id"]},
                description="Uncommitted replacement",
            )
        )
        ManualJobIntake(db).update(identity, command, idempotency_key="rollback-edit")
        db.rollback()
        assert db.get(Job, identity).description == "Build reliable Python platforms"


@pytest.mark.integration
def test_related_jobs_require_the_current_manual_evidence(client, database):
    created = _create(client)
    identity = UUID(created["id"])
    with database() as db:
        target = Job(
            job_id="related-target",
            source_site="jobsdb",
            source_job_id="related-target",
            title="Related Platform Job",
            company_id=UUID(created["company_id"]),
        )
        db.add(target)
        db.flush()
        evidence = db.get(ManualJobEvidence, identity)
        service = RelatedJobsService(db)
        service.replace_snapshot(
            source_job_id=identity,
            source_evidence_hash=evidence.evidence_hash,
            model_provenance={},
            selections=[
                {"job_id": str(target.id), "reason": "Similar platform work."},
            ],
        )
        db.commit()
        assert service.recommend_for_job(identity)["result_source"] == "ai_ranked"
    command = _command(
        company={"mode": "existing", "company_id": created["company_id"]}
    )
    assert (
        client.patch(
            f"/api/jobs/manual/{identity}",
            json=command,
            headers={"Idempotency-Key": "same-evidence"},
        ).status_code
        == 200
    )
    with database() as db:
        assert (
            RelatedJobsService(db).recommend_for_job(identity)["result_source"]
            == "ai_ranked"
        )
    assert (
        client.patch(
            f"/api/jobs/manual/{identity}",
            json={**command, "title": "Different Role"},
            headers={"Idempotency-Key": "new-evidence"},
        ).status_code
        == 200
    )
    with database() as db:
        assert RelatedJobsService(db).recommend_for_job(identity) == {
            "result_source": "similarity",
            "recommendations": [],
        }


class _ManualInsightExtractor:
    def __init__(self, entered=None, release=None):
        self.entered = entered
        self.release = release
        self.inputs = []

    async def extract(self, **inputs):
        self.inputs.append(inputs)
        if self.entered is not None:
            self.entered.set()
            if not self.release.wait(10):
                raise RuntimeError("Test did not release the insight extractor")
        kubernetes = "Kubernetes" in inputs["description"]
        name = "Kubernetes" if kubernetes else "Python"
        code = "platform.kubernetes" if kubernetes else "backend.python"
        return {
            "summary": f"Fresh {name} summary",
            "skills": [{
                "name": name, "disposition": "match_existing",
                "existing_skill": code, "evidence": f"Requires {name}",
            }],
            "confidence": 0.8,
            "experience": {
                "experience_level": "mid_level", "experience_min_years": 2,
                "experience_max_years": 4, "summary": "Two to four years",
                "evidence": ["Experience requirement"],
            },
            "related_jobs": [],
        }


def _seed_manual_intelligence(database, identity):
    with database() as db:
        db.add_all([
            CurrentTaxonomyNodeRecord(
                taxonomy="skill", code=code, level="skill", labels={"en": name},
                sort_order=order, is_active=True, is_assignable=True,
            )
            for order, (code, name) in enumerate([
                ("backend.python", "Python"), ("platform.kubernetes", "Kubernetes"),
            ])
        ])
        db.flush()
        job = db.get(Job, identity)
        job.ai_summary = "Retained summary"
        job.experience_summary = "Retained experience"
        job.experience_level = "senior"
        job.experience_evidence = ["Retained experience evidence"]
        evidence = db.get(ManualJobEvidence, identity)
        CurrentSkillEnrichment(db).replace_job_skills(
            job_id=identity, extracted_skills=[{
                "name": "Python", "disposition": "match_existing",
                "existing_skill": "backend.python", "evidence": "Prior evidence",
            }], confidence=0.8,
            provenance={"job_evidence_hash": evidence.evidence_hash},
        )
        target = Job(
            job_id="retained-related-target", source_site="jobsdb",
            source_job_id="retained-related-target", company_id=job.company_id,
            title="Retained Related Job", description="Python platform work",
        )
        db.add(target)
        db.flush()
        RelatedJobsService(db).replace_snapshot(
            source_job_id=identity, source_evidence_hash=evidence.evidence_hash,
            model_provenance={"name": "retained-model"}, selections=[{
                "job_id": str(target.id), "reason": "Retained related reason",
            }],
        )
        db.commit()
        return (
            db.query(CurrentJobSkillMention).one().id,
            db.get(JobRelatedJobsSnapshot, identity).updated_at,
            evidence.evidence_hash,
            target.id,
        )


@pytest.mark.integration
@pytest.mark.parametrize("changes", [
    {"description": "Operate Kubernetes clusters", "experience_min_years": 7,
     "experience_max_years": 9},
    {"experience_min_years": 7, "experience_max_years": 9},
    {"title": "Updated Manual Role"},
    {"description": None},
    {},
])
def test_manual_ai_response_is_fenced_by_current_evidence(
    client, database, monkeypatch, changes,
):
    created = _create(client)
    identity = UUID(created["id"])
    prior_mention, prior_snapshot_time, prior_hash, prior_target = (
        _seed_manual_intelligence(database, identity)
    )
    entered, release = Event(), Event()
    extractor = _ManualInsightExtractor(entered, release)
    monkeypatch.setattr("app.services.ai_enrichment_service.SessionLocal", database)
    monkeypatch.setattr("app.services.ai_enrichment_service.get_llm_status", lambda _: {})
    service = AIEnrichmentService()
    service.insight_extractor = extractor
    with ThreadPoolExecutor(max_workers=1) as executor:
        enrichment = executor.submit(lambda: asyncio.run(service.enrich_job_id(identity)))
        try:
            assert entered.wait(5)
            # This HTTP edit must commit while the provider remains paused.
            edited = client.patch(
                f"/api/jobs/manual/{identity}",
                json=_command(
                    company={"mode": "existing", "company_id": created["company_id"]},
                    **changes,
                ),
                headers={"Idempotency-Key": "edit-during-insight"},
            )
            assert edited.status_code == 200, edited.text
        finally:
            release.set()
        result = enrichment.result(timeout=5)
    detail = client.get(f"/api/jobs/{identity}").json()
    with database() as db:
        job = db.get(Job, identity)
        evidence = db.get(ManualJobEvidence, identity)
        assignments = db.query(CurrentJobSkillAssignment).filter_by(job_id=identity).all()
        snapshot = db.get(JobRelatedJobsSnapshot, identity)
        if changes:
            assert result["status"] == "error"
            assert result["error_code"] == "job_evidence_changed"
            assert job.ai_summary == "Retained summary"
            assert job.ai_enriched_at is None
            assert job.experience_summary == "Retained experience"
            assert job.experience_level == "senior"
            assert job.experience_evidence == ["Retained experience evidence"]
            assert job.experience_min_years == changes.get("experience_min_years")
            assert job.experience_max_years == changes.get("experience_max_years")
            assert evidence.enriched_evidence_hash is None
            mention = db.query(CurrentJobSkillMention).one()
            assert mention.id == prior_mention
            assert mention.status == "active"
            assert mention.skill_code == "backend.python"
            assert mention.provenance == {"job_evidence_hash": prior_hash}
            assert [row.skill_code for row in assignments] == ["backend.python"]
            assert assignments[0].provenance == {"job_evidence_hash": prior_hash}
            assert snapshot.updated_at == prior_snapshot_time
            assert snapshot.source_evidence_hash == prior_hash
            assert snapshot.model_provenance == {"name": "retained-model"}
            related = db.query(JobRelatedJobsSnapshotItem).one()
            assert (related.target_job_id, related.position, related.reason) == (
                prior_target, 0, "Retained related reason",
            )
            assert detail["ai_summary"] == "Retained summary"
            assert detail["experience_min_years"] == changes.get("experience_min_years")
        else:
            assert result["status"] == "success"
            assert job.ai_summary == "Fresh Python summary"
            assert job.ai_enriched_at is not None
            assert (job.experience_min_years, job.experience_max_years) == (2, 4)
            assert job.experience_level == "mid_level"
            assert job.experience_summary == "Two to four years"
            assert job.experience_evidence == ["Experience requirement"]
            assert evidence.enriched_evidence_hash == evidence.evidence_hash
            assert [row.skill_code for row in assignments] == ["backend.python"]
            assert assignments[0].provenance["job_evidence_hash"] == evidence.evidence_hash
            assert snapshot.source_evidence_hash == evidence.evidence_hash
            assert snapshot.model_provenance == {}
            assert db.query(JobRelatedJobsSnapshotItem).count() == 0


@pytest.mark.integration
def test_manual_ai_capture_refreshes_preloaded_facts_and_authority(
    client, database, monkeypatch,
):
    created = _create(client)
    identity = UUID(created["id"])
    _seed_manual_intelligence(database, identity)
    monkeypatch.setattr("app.services.ai_enrichment_service.get_llm_status", lambda _: {})
    extractor = _ManualInsightExtractor()
    service = AIEnrichmentService()
    service.insight_extractor = extractor
    with database() as db:
        preloaded = db.get(Job, identity)
        assert preloaded.title == "Manual Platform Engineer"
        edited = client.patch(
            f"/api/jobs/manual/{identity}", json=_command(
                company={"mode": "existing", "company_id": created["company_id"]},
                title="Current Role", description="Operate Kubernetes clusters",
                experience_min_years=7, experience_max_years=9,
            ), headers={"Idempotency-Key": "edit-before-capture"},
        )
        assert edited.status_code == 200, edited.text
        result = asyncio.run(service.enrich_job(preloaded, db))
    assert result["status"] == "success"
    assert extractor.inputs[0]["title"] == "Current Role"
    assert extractor.inputs[0]["description"] == "Operate Kubernetes clusters"
    detail = client.get(f"/api/jobs/{identity}").json()
    assert detail["ai_summary"] == "Fresh Kubernetes summary"
    assert detail["experience_min_years"] == 7
    assert detail["experience_max_years"] == 9


@pytest.mark.integration
def test_manual_ai_run_reports_superseded_response_and_retries_current_facts(
    client, database, monkeypatch,
):
    created = _create(client)
    identity = UUID(created["id"])
    _seed_manual_intelligence(database, identity)
    monkeypatch.setattr(ai_api, "ensure_profile_runtime_ready", lambda _: None)
    monkeypatch.setattr("app.services.ai_enrichment_service.SessionLocal", database)
    monkeypatch.setattr("app.services.ai_enrichment_service.get_llm_status", lambda _: {})
    response = client.post("/api/ai/runs", json={"all_pending_acknowledged": True})
    assert response.status_code == 200, response.text
    run_id = response.json()["id"]
    entered, release = Event(), Event()
    service = AIEnrichmentService()
    service.insight_extractor = _ManualInsightExtractor(entered, release)

    def execute(identity):
        with database() as db:
            return asyncio.run(EnrichmentRunService(db).execute_run(
                identity, enrichment_service=service,
            )).status

    with ThreadPoolExecutor(max_workers=1) as executor:
        execution = executor.submit(execute, run_id)
        try:
            assert entered.wait(5)
            edit = client.patch(
                f"/api/jobs/manual/{identity}", json=_command(
                    company={"mode": "existing", "company_id": created["company_id"]},
                    description="Operate Kubernetes clusters", experience_min_years=7,
                    experience_max_years=9,
                ), headers={"Idempotency-Key": "edit-during-run"},
            )
            assert edit.status_code == 200, edit.text
        finally:
            release.set()
        assert execution.result(timeout=5) == "completed_with_failures"
    items = client.get(f"/api/ai/runs/{run_id}/items").json()["items"]
    assert items[0]["status"] == "failed"
    assert items[0]["error_code"] == "job_evidence_changed"
    retry = client.post(f"/api/ai/runs/{run_id}/retry-failed")
    assert retry.status_code == 200, retry.text
    service.insight_extractor = _ManualInsightExtractor()
    assert execute(retry.json()["id"]) == "completed"
    detail = client.get(f"/api/jobs/{identity}").json()
    assert detail["ai_summary"] == "Fresh Kubernetes summary"
    assert detail["experience_min_years"] == 7
    assert detail["experience_max_years"] == 9
    with database() as db:
        evidence = db.get(ManualJobEvidence, identity)
        assert evidence.enriched_evidence_hash == evidence.evidence_hash
        assignments = db.query(CurrentJobSkillAssignment).filter_by(job_id=identity).all()
        assert [row.skill_code for row in assignments] == ["platform.kubernetes"]
        assert assignments[0].provenance["job_evidence_hash"] == evidence.evidence_hash
        assert db.get(JobRelatedJobsSnapshot, identity).source_evidence_hash == evidence.evidence_hash


@pytest.mark.integration
def test_manual_edit_waits_for_guarded_ai_publication_transaction(
    client, database, monkeypatch,
):
    created = _create(client)
    identity = UUID(created["id"])
    _seed_manual_intelligence(database, identity)
    publishing, release = Event(), Event()

    class PausedSkillPublication(CurrentSkillEnrichment):
        def replace_job_skills(self, **values):
            publishing.set()
            if not release.wait(10):
                raise RuntimeError("Test did not release the publication transaction")
            return super().replace_job_skills(**values)

    monkeypatch.setattr("app.services.ai_enrichment_service.SessionLocal", database)
    monkeypatch.setattr("app.services.ai_enrichment_service.get_llm_status", lambda _: {})
    monkeypatch.setattr(
        "app.services.ai_enrichment_service.CurrentSkillEnrichment",
        PausedSkillPublication,
    )
    service = AIEnrichmentService()
    service.insight_extractor = _ManualInsightExtractor()
    with ThreadPoolExecutor(max_workers=2) as executor:
        enrichment = executor.submit(lambda: asyncio.run(service.enrich_job_id(identity)))
        try:
            assert publishing.wait(5)
            edit = executor.submit(lambda: client.patch(
                f"/api/jobs/manual/{identity}", json=_command(
                    company={"mode": "existing", "company_id": created["company_id"]},
                    description="Operate Kubernetes clusters",
                    experience_min_years=7, experience_max_years=9,
                ), headers={"Idempotency-Key": "edit-during-publication"},
            ))
            deadline = time.monotonic() + 3
            blocked = False
            while time.monotonic() < deadline:
                with database() as db:
                    blocked = bool(db.execute(text(
                        "SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
                        "AND wait_event_type = 'Lock' AND cardinality(pg_blocking_pids(pid)) > 0"
                    )).first())
                if blocked:
                    break
                time.sleep(0.02)
            assert blocked, "Manual edit did not wait for guarded AI publication"
        finally:
            release.set()
        assert enrichment.result(timeout=5)["status"] == "success"
        assert edit.result(timeout=5).status_code == 200
    detail = client.get(f"/api/jobs/{identity}").json()
    assert detail["experience_min_years"] == 7
    assert detail["experience_max_years"] == 9
    with database() as db:
        evidence = db.get(ManualJobEvidence, identity)
        assert evidence.enriched_evidence_hash != evidence.evidence_hash
        assert db.get(JobRelatedJobsSnapshot, identity).source_evidence_hash != evidence.evidence_hash
