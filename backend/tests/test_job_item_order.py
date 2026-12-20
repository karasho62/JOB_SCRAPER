"""Scheduling hints can defer duplicate postings but never approve reuse."""
from __future__ import annotations

import asyncio
from collections import Counter
import os
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, inspect, select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.database import Base, runtime_table_names
from app.models import RunMeasurement
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.company import Company
from app.models.current_taxonomy import CurrentJobSkillAssignment, CurrentTaxonomyNodeRecord
from app.models.enrichment_run import EnrichmentRunItem
from app.models.job import Job
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
from app.services import ai_enrichment_service as ai
from app.services.enrichment_run_service import EnrichmentRunService
from app.services.job_item_order import JobItemOrder, pending_items
from scripts.benchmark_job_enrichment import DESCRIPTION, SUMMARY, FixedExtractor
from tests.db_test_helpers import bootstrap_database
from tests.test_ai_enrichment_runs import make_job
from tests.test_issue360_ai_enrichment_optimization import _make_sqlite_db


@pytest.mark.asyncio
async def test_ready_work_passes_deferred_copies_and_all_waiters_wake():
    entries = [(str(i), uuid4()) for i in range(6)]
    order = JobItemOrder(entries, {"1": "0", "2": "0", "3": "0", "5": "4"})
    assert await order.take() == entries[0]
    assert await order.take() == entries[4]
    waiters = [asyncio.create_task(order.take()) for _ in range(5)]
    await asyncio.sleep(0)
    assert all(not task.done() for task in waiters)
    order.finish("0", published=False)
    await asyncio.sleep(0)
    assert [t.result() for t in waiters if t.done()] == [entries[1]]
    order.finish("1", published=True)
    order.finish("4", published=True)
    finished = await asyncio.wait_for(asyncio.gather(*waiters), 2)
    assert set(finished) == {None, entries[1], entries[2], entries[3], entries[5]}
    assert await order.take() is None


def test_only_identical_supported_jobs_share_a_leader():
    from app.models.enrichment_run import EnrichmentRun
    from app.models.source_job_attributes import JobSourceAttributeProjection

    engine, factory = _make_sqlite_db(*[m.__table__ for m in (
        Company, Job, JobSourceAttributeProjection, EnrichmentRun, EnrichmentRunItem,
    )])
    try:
        with factory.begin() as db:
            company = Company(company_id="co", name="Example", source_site="jobsdb", source_company_id="co")
            db.add(company)
            db.flush()
            ids = []
            for diff in (
                {}, {}, {"source_site": "ctgoodjobs"}, {"salary_min": 1000}, {"location": "Hong Kong"},
                {"source_classification_name": "Another"}, {"description": DESCRIPTION + " changed"},
                {"description": "short"}, {"description": "short"}, {"source_site": "manual"},
                {"source_site": "manual"}, {"source_site": "social_post"}, {"source_site": "social_post"},
            ):
                job = make_job(db, company, job_id=str(uuid4()))
                job.title, job.description = "Python engineer", DESCRIPTION
                for name, value in diff.items():
                    setattr(job, name, value)
                ids.append(str(job.id))
            run = EnrichmentRunService(db)._create_run("manual_pending", ids)
            entries, after = pending_items(db, run.id, group=True)
            assert list(map(str, (key for _, key in entries))) == ids
            assert after == {entries[1][0]: entries[0][0]}
            assert pending_items(db, run.id, group=False) == (entries, {})
    finally:
        engine.dispose()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_postgres_single_generation_after_failed_first_item(monkeypatch):
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires isolated PostgreSQL")
    assert (make_url(url).database or "").endswith("_test")
    engine = create_engine(url)
    assert not inspect(engine).get_table_names()
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    bootstrap_database(db_engine=engine)
    monkeypatch.setattr(ai, "SessionLocal", factory)
    monkeypatch.setattr(ai.JobRecommendationService, "recommend_for_job", lambda *a, **k: [])
    calls: Counter[str] = Counter()
    in_flight: Counter[str] = Counter()
    changed = False
    indexed = []
    keys = []
    overlap = asyncio.Event()

    class Extractor(FixedExtractor):
        async def extract_with_runtime(self, **kwargs):
            nonlocal changed
            title = kwargs["title"]
            calls[title] += 1
            in_flight[title] += 1
            try:
                if in_flight["Copy"] and in_flight["Independent"]:
                    overlap.set()
                await asyncio.wait_for(overlap.wait(), 2)
                assert in_flight[title] == 1
                if title == "Copy" and calls[title] == 1:
                    # Change a queued posting while its leader is active.
                    with factory.begin() as db:
                        assert db.scalar(select(EnrichmentRunItem.status).where(
                            EnrichmentRunItem.job_id == keys[2],
                        )) == "pending"
                        db.get(Job, keys[2]).title = "Changed"
                    changed = True
                    raise ValueError("fixture rejection")
                return await super().extract_with_runtime(**kwargs)
            finally:
                in_flight[title] -= 1

    try:
        with factory.begin() as db:
            company = Company(company_id="co", name="Example", source_site="jobsdb", source_company_id="co")
            db.add_all([company, AppRuntimeSettings(ai_enrichment_run_concurrency=3), CurrentTaxonomyNodeRecord(
                taxonomy="skill", code="backend.python", level="skill", labels={"en": "Python"},
                sort_order=1, is_assignable=True, is_active=True,
            )])
            db.flush()
            for name in ["Copy"] * 7 + ["Independent"]:
                job = make_job(db, company, job_id=str(uuid4()))
                job.title, job.description = name, DESCRIPTION
                keys.append(job.id)
            run_id = EnrichmentRunService(db)._create_run("manual_pending", list(map(str, keys))).id

        buffer = BatchedMeilisearchSyncBuffer(
            batch_size=50, manages_own_session=True, sync_fn=lambda _, ids: indexed.extend(ids),
        )
        worker = ai.AIEnrichmentService()
        monkeypatch.setattr(worker, "insight_extractor", Extractor())
        with factory() as db:
            # Injected sessions discover their schema once before recording run metrics.
            assert RunMeasurement.__tablename__ in runtime_table_names(db)
            done = await asyncio.wait_for(EnrichmentRunService(db).execute_run(
                run_id, worker, meilisearch_sync_buffer=buffer,
            ), 10)
            assert changed and done.status == "completed_with_failures"
            assert (done.completed_items, done.failed_items) == (7, 1)
            assert calls == {"Copy": 2, "Changed": 1, "Independent": 1}
            assert len(indexed) == 7 and set(indexed) == set(keys[1:])
            assert db.get(Job, keys[0]).ai_summary is None
            assert db.get(JobRelatedJobsSnapshot, keys[0]) is None
            assert all(db.get(Job, key).ai_summary == SUMMARY for key in keys[1:])
            assert set(db.scalars(select(CurrentJobSkillAssignment.job_id))) == set(keys[1:])
            counters = db.get(RunMeasurement, ("job_ai", run_id)).counters
            assert counters["copies_deferred"] == 6 and counters["reused"] == 4
            assert counters["generated"] == 3 and counters["failed"] == 1
        assert engine.pool.checkedout() == 0
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()
