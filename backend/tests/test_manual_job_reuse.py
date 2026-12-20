"""Manual exact reuse must never fall back to a model, including after restart."""
from __future__ import annotations

import asyncio
from datetime import UTC, timedelta
import os
from threading import Event
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, inspect, select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.job_intelligence.enrichment_evidence import source_enrichment_input_fingerprint
from app.models import JobAutomation, JobReservation, RunMeasurement
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.company import Company
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment as Assignment,
    CurrentJobSkillMention as Mention,
    CurrentSkillCandidate,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord as Node,
)
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot as Snapshot, JobRelatedJobsSnapshotItem
from app.models.source_job_attributes import JobSourceAttributeProjection as Projection
from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
from app.services import ai_enrichment_service as ai, job_automation, job_reuse
from app.services.enrichment_run_service import ActiveEnrichmentRunError, EnrichmentRunService
from app.workflows import enrichment_flows
from scripts import manual_job_reuse
from tests.db_test_helpers import bootstrap_database
from tests.test_ai_enrichment_runs import make_job
from tests.test_issue360_ai_enrichment_optimization import _make_sqlite_db
from tests.test_job_automation import Dispatcher

TEXT = ("Design and deploy Python APIs using PostgreSQL for our internal services in Hong Kong. " * 3).strip()


def seed(factory):
    with factory.begin() as db:
        company = Company(company_id="co", name="Company", source_site="jobsdb", source_company_id="co")
        db.add_all([company, AppRuntimeSettings(ai_enrichment_run_concurrency=3), Node(
            taxonomy="skill", code="backend.python", level="skill", labels={"en": "Python"},
            sort_order=1, is_assignable=True, is_active=True,
        )])
        db.flush()
        donor, target = (make_job(db, company, job_id=str(uuid4()), enriched=flag) for flag in (True, False))
        for job in (donor, target):
            job.title = "Python Developer"
            job.description = TEXT
            job.source_enrichment_input_hash = source_enrichment_input_fingerprint(job, "0"*64)
        donor.ai_summary = "Develop Python services."
        donor.experience_level = "senior_level"
        donor.experience_min_years = 5
        donor.experience_max_years = 8
        donor.experience_summary = "5-8 years backend engineering."
        donor.experience_evidence = ["5+ years Python"]
        db.add(Assignment(job_id=donor.id, skill_code="backend.python", taxonomy="skill",
                          source="ai-extraction", confidence=0.95, provenance={}, mention_count=1))
        snapshot = db.get(Snapshot, donor.id)
        snapshot.source_evidence_hash = donor.source_enrichment_input_hash
        snapshot.model_provenance = {"provider": "custom", "name": "verified-model"}
        return donor.id, target.id


@pytest.fixture
def pair(monkeypatch):
    engine, factory = _make_sqlite_db(*[model.__table__ for model in (
        Company, Job, Projection, ManualJobEvidence, Snapshot, JobRelatedJobsSnapshotItem,
        AppRuntimeSettings, EnrichmentRun, EnrichmentRunItem, RunMeasurement, JobAutomation, JobReservation,
        Node, CurrentTaxonomyAliasRecord, CurrentSkillCandidate, Assignment, Mention,
    )])
    donor, target = seed(factory)
    calls: list[bool] = []

    def forbidden(*args, **kwargs):
        calls.append(True)
        raise AssertionError("tried to invoke a provider")

    monkeypatch.setattr(ai, "SessionLocal", factory)
    monkeypatch.setattr(manual_job_reuse, "SessionLocal", factory)
    monkeypatch.setattr(ai.JobRecommendationService, "recommend_for_job", lambda *a, **k: [])
    monkeypatch.setattr("app.search.meilisearch_service.get_meilisearch_service",
                        lambda: SimpleNamespace(embedding_backend="onnx"))
    monkeypatch.setattr("app.ai.llm_client.resolve_current_llm_runtime", forbidden)
    monkeypatch.setattr(enrichment_flows, "_resolve_batch_adapter", forbidden)
    monkeypatch.setattr(ai.JobInsightExtractor, "extract_with_runtime", forbidden)
    monkeypatch.setattr(ai.JobInsightExtractor, "extract", forbidden)
    monkeypatch.setattr(ai, "get_ai_enrichment_service", forbidden)
    yield factory, donor, target
    engine.dispose()
    assert not calls


def claim(factory):
    with factory.begin() as db:
        run = job_reuse.create_run(EnrichmentRunService(db), limit=2)
        assert run is not None and run.execution_mode == "interactive" and run.total_items == 1
        return run.id


async def execute(factory, key):
    syncs = []
    buffer = BatchedMeilisearchSyncBuffer(
        batch_size=50, manages_own_session=True, sync_fn=lambda _, batch: syncs.extend(batch),
    )
    with factory() as db:
        run = await EnrichmentRunService(db).execute_run(
            key, enrichment_service=object(), meilisearch_sync_buffer=buffer,
        )
        return run.status, syncs


@pytest.mark.asyncio
async def test_preview_claim_dispatch_execute_and_duplicate_delivery(pair):
    factory, donor, target = pair
    sender = Dispatcher()
    with factory() as db:
        deletes = []

        @event.listens_for(db.get_bind(), "before_cursor_execute")
        def track_deletion(_conn, _cursor, statement, *_):
            if statement.lstrip().upper().startswith("DELETE"):
                deletes.append(statement)

        service = EnrichmentRunService(db, prefect_orchestrator=sender)
        assert not job_reuse.preview(service, limit=2, sites=["ctgoodjobs"])
        assert [r.target for r in job_reuse.preview(service, limit=2)] == [target]
        with pytest.raises(ValueError):
            job_reuse.preview(service, limit=101)
        with pytest.raises(ValueError):
            job_reuse.preview(service, limit=2, sites=["manual"])
        db.rollback()
        key = claim(factory)
        assert not job_reuse.preview(service, limit=2)
        db.rollback()
        assert service.request_run_execution(key)
        assert sender.keys == [(key, 0)]
        with pytest.raises(ActiveEnrichmentRunError):
            job_reuse.create_run(service, limit=1)

    assert await execute(factory, key) == ("completed", [target])
    assert await execute(factory, key) == ("completed", [])
    assert not deletes
    with factory() as db:
        original, copied = db.get(Job, donor), db.get(Job, target)
        assert copied.ai_summary == original.ai_summary and copied.ai_enriched_at
        assert copied.experience_evidence == original.experience_evidence
        assert copied.experience_min_years == 5
        snapshot = db.get(Snapshot, target)
        assert snapshot.model_provenance == {"provider": "reuse", "name": "exact-content-reuse"}
        assert snapshot.source_evidence_hash == copied.source_enrichment_input_hash
        assert db.scalar(select(Assignment.skill_code).where(Assignment.job_id == target)) == "backend.python"
        assert db.get(Snapshot, donor).model_provenance["provider"] == "custom"
        assert not job_reuse.preview(EnrichmentRunService(db), limit=2)


@pytest.mark.parametrize("change", [
    "salary", "operator", "classification", "source_projection", "donor_projection", "skill",
    "changed_body", "snapshot", "deleted", "mock", "missing_plan", "unknown_source", "wrong_donor",
])
@pytest.mark.asyncio
async def test_contention_or_changed_evidence_excludes_without_overwriting(pair, change):
    factory, donor, target = pair
    key = claim(factory)
    with factory.begin() as db:
        recipient, run = db.get(Job, target), db.get(EnrichmentRun, key)
        if change == "salary":
            recipient.salary_min = 1000
        elif change == "operator":
            recipient.experience_summary = "Keep this"
        elif change == "classification":
            recipient.source_classification_id = "another"
        elif change in {"source_projection", "donor_projection"}:
            job_id = target if change == "source_projection" else donor
            db.scalar(select(Projection).where(Projection.job_id == job_id)).evidence_hash = "b"*64
        elif change == "skill":
            db.scalar(select(Assignment)).source = "operator"
        elif change == "changed_body":
            db.get(Job, donor).description = TEXT.lower()
        elif change == "snapshot":
            db.get(Snapshot, donor).source_evidence_hash = "a"*64
        elif change == "deleted":
            db.get(Job, donor).is_deleted = True
        elif change == "mock":
            db.get(Snapshot, donor).model_provenance = {"provider": "custom", "name": "Mock-LLM"}
        elif change == "missing_plan":
            run.run_snapshot = None
        elif change == "unknown_source":
            run.source_type = "manual_pending"
        elif change == "wrong_donor":
            run.run_snapshot = {"exact_reuse": {str(target): {"donor": "invalid"}}}
    assert await execute(factory, key) == ("completed_with_exclusions", [])
    with factory() as db:
        current = db.get(Job, target)
        assert current.ai_enriched_at is None and db.get(Snapshot, target) is None
        assert current.experience_summary == ("Keep this" if change == "operator" else None)
        assert db.scalar(select(EnrichmentRunItem.status)) == "excluded"


@pytest.mark.asyncio
async def test_worker_loses_local_index_and_retry_remains_operator_only(pair, monkeypatch):
    factory, _, target = pair
    key = claim(factory)
    monkeypatch.setattr("app.search.meilisearch_service.get_meilisearch_service",
                        lambda: SimpleNamespace(embedding_backend="remote"))
    assert await execute(factory, key) == ("completed_with_failures", [])
    with factory() as db:
        assert db.get(Job, target).ai_enriched_at is None
        with pytest.raises(ValueError, match="without generation"):
            EnrichmentRunService(db).create_retry_run_from_failed_items(key)


def test_batch_redispatch_refuses_before_adapter_resolution(pair):
    factory, _, target = pair
    key = claim(factory)
    with factory.begin() as db:
        db.get(EnrichmentRun, key).execution_mode = "batch"
    with pytest.raises(ValueError, match="cannot submit"):
        enrichment_flows._prepare_submission(factory, key, False, None)
    with factory() as db:
        assert db.get(Job, target).ai_enriched_at is None and db.get(EnrichmentRun, key).status == "failed"


def test_cli_preview_and_release_lock(pair, monkeypatch, tmp_path, capsys):
    factory, _, _ = pair
    monkeypatch.delenv("NAS_DISPATCH_DIR", raising=False)
    assert manual_job_reuse.main(["--source", "jobsdb"]) == 0
    assert '"preview": 1' in capsys.readouterr().out
    with pytest.raises(SystemExit):
        manual_job_reuse.main(["--apply"])
    monkeypatch.setenv("NAS_DISPATCH_DIR", str(tmp_path))
    (tmp_path / ".release-maintenance").touch()
    with pytest.raises(SystemExit):
        manual_job_reuse.main(["--apply"])
    with factory() as db:
        assert db.scalar(select(EnrichmentRun)) is None
    (tmp_path / ".release-maintenance").unlink()
    sender = Dispatcher()
    monkeypatch.setattr(manual_job_reuse, "EnrichmentRunService",
                        lambda db: EnrichmentRunService(db, prefect_orchestrator=sender))
    assert manual_job_reuse.main(["--apply", "--limit", "1"]) == 0
    assert len(sender.keys) == 1


@pytest.mark.asyncio
async def test_recover_only_the_original_exact_items_when_automatic_jobs_are_off(pair):
    factory, _, target = pair
    key, sender = claim(factory), Dispatcher()
    sender.missing_ack = True
    assert job_automation.tick(factory, orchestrator=sender) == "delivery_pending"
    with factory() as db:
        first = EnrichmentRunService(db)
        first.execution_flow_run_id = "original"
        run, work = first._prepare_execution(key, claim=True)
        stamp = run.started_at.replace(tzinfo=UTC) + timedelta(minutes=4)
        item, _ = work[0][0]
        assert first._update_item_started(key, item, "Python")
    sender.state = "NOT_FOUND"
    assert job_automation.tick(factory, now=stamp, orchestrator=sender) == "busy"
    sender.state = "CRASHED"
    sender.missing_ack = False
    assert job_automation.tick(factory, now=stamp, orchestrator=sender) == "dispatched"
    assert sender.keys == [(key, 0), (key, 1)]
    with factory() as db:
        stale = EnrichmentRunService(db)
        stale.execution_flow_run_id = "original"
        assert stale._prepare_execution(key, claim=True)[1] is None
        assert stale._update_item_finished(key, item, {"status": "success"}) is None
    assert await execute(factory, key) == ("completed", [target])
    assert job_automation.tick(factory, orchestrator=sender) == "disabled"
    with factory() as db:
        assert db.get(EnrichmentRunItem, item).attempt_count == 2
        assert db.get(EnrichmentRun, key).completed_items == 1
        assert db.scalar(select(JobReservation)) is None
        assert db.scalar(select(JobAutomation)) is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_postgres_operator_edit_during_preparation_wins(monkeypatch):
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires isolated PostgreSQL")
    assert (make_url(url).database or "").endswith("_test")
    engine = create_engine(url)
    assert not inspect(engine).get_table_names()
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    bootstrap_database(db_engine=engine)
    entered, resume = Event(), Event()
    original = job_reuse.lock_match

    def before_lock(*args):
        entered.set()
        assert resume.wait(10)
        return original(*args)

    monkeypatch.setattr(ai, "SessionLocal", factory)
    monkeypatch.setattr(ai.JobRecommendationService, "recommend_for_job", lambda *a, **k: [])
    monkeypatch.setattr("app.search.meilisearch_service.get_meilisearch_service",
                        lambda: SimpleNamespace(embedding_backend="onnx"))
    monkeypatch.setattr(job_reuse, "lock_match", before_lock)
    try:
        donor, target = seed(factory)
        key = claim(factory)
        task = asyncio.create_task(execute(factory, key))
        try:
            assert await asyncio.to_thread(entered.wait, 10)
            with factory.begin() as db:
                db.get(Job, target).experience_summary = "Operator edit"
        finally:
            resume.set()
        assert await task == ("completed_with_exclusions", [])
        with factory() as db:
            assert db.get(Job, target).experience_summary == "Operator edit"
            assert db.get(Snapshot, target) is None and db.get(Snapshot, donor)
        assert engine.pool.checkedout() == 0
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()
