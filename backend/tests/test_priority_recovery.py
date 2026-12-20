"""Interrupt a page after its SQL insert, restart and compare the complete pipeline.

Point JOB_INTELLIGENCE_TEST_DATABASE_URL at an empty disposable PostgreSQL
*_test database. Set RUN_LOCAL_WORKSTATION_TESTS=1 with a fresh frontend build
and Playwright Chromium to exercise the operator UI, Helper and CDP as well.
All recruitment pages, Prefect acknowledgements, inference and index writes
are synthetic. The dispatch, checkpoint, publication and quota-free manual
enrichment paths use real PostgreSQL transactions.
"""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import crawl_control, crawl_jobs
from app.crawl_control.dispatch_plan_contracts import OneOffRunV1
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.crawl_control.runtime_authority import load_worker_startup_input
from app.database import Base, get_db
from app.manual_actions import live_browser_registry
from app.models import CrawlJob, CrawlJobEvent, CrawlJobListing, Job, SourceVerification
from app.models.current_taxonomy import CurrentJobSkillAssignment, CurrentTaxonomyNodeRecord
from app.models.enrichment_run import EnrichmentRunItem
from app.scraper.ctgoodjobs.category_registry import get_static_ctgoodjobs_categories
from app.scraper.manual_action import build_session_recovery_manual_action
from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
from app.services.ai_enrichment_service import AIEnrichmentService, JobRecommendationService
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.crawl_job_runtime import CrawlJobRuntime, DetailPublication
from app.services.crawl_runtime.listing_pages import ListingPageProgress
from app.services.enrichment_run_service import EnrichmentRunService, PendingJobFilters
from app.services.source_classification_registry import SourceClassificationRegistry
from app.services.source_verification import recover_one
from app.source_classifications.adapters.ctgoodjobs import CTgoodjobsSourceClassificationAdapter
from app.source_classifications.adapters.jobsdb import JobsDBSourceClassificationAdapter
from app.utils.time import utc_now
from app.workflows.prefect_runtime import PrefectOrchestrator, PrefectTriggerResult
from scripts import benchmark_job_enrichment as fixture
from scripts import ctgoodjobs_standalone_crawl as ct
from scripts import jobsdb_standalone_crawl as jobsdb
from tests.db_test_helpers import bootstrap_database


@pytest.fixture
def listing_factory():
    url = os.environ.get("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Requires an empty isolated PostgreSQL database")
    if make_url(url).get_backend_name() != "postgresql" or not (
        make_url(url).database or ""
    ).endswith("_test"):
        pytest.fail("Expected a dedicated PostgreSQL *_test database")
    engine = create_engine(url)
    bootstrap_database(db_engine=engine)
    try:
        yield sessionmaker(engine, autoflush=False)
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


pytestmark = pytest.mark.integration


class ReceiptRecorder(PrefectOrchestrator):
    def __init__(self):
        super().__init__(enabled=False)
        self.submissions = []

    def trigger_crawl_flow(self, crawl_job_id, dispatch_plan_id=None, **kwargs):
        self.submissions.append((crawl_job_id, dispatch_plan_id, kwargs.get("idempotency_suffix")))
        return PrefectTriggerResult(True, str(uuid4()))

    def resume_crawl_flow_run(self, flow_run_id, *, run_input=None):
        # A durable manual pause released the original worker.
        return False


def dispatch(factory, service, spec):
    with factory() as db:
        prepared = DispatchPlanService(db).prepare_run(
            OneOffRunV1.model_validate(spec), prepared_by="fixture"
        )
        assert prepared.confirmation_token, prepared.plan.readiness
        run = service.dispatch_prepared_plan(
            db, plan_id=prepared.plan.plan_id, confirmation_token=prepared.confirmation_token
        )
        return run.crawl_job.id


def resume_twice(factory, service, site, key, profile):
    def db_connection():
        with factory() as db:
            yield db

    app = FastAPI()
    app.include_router(crawl_jobs.router)
    app.include_router(crawl_control.router)
    app.dependency_overrides[get_db] = db_connection
    with factory.begin() as db:
        job = db.get(CrawlJob, key)
        job.updated_at = utc_now() - timedelta(hours=73)
        hold = db.get(SourceVerification, site)
        hold.opened_at = job.updated_at
        assert hold.owner_job_id == key
        seq = hold.event_sequence
        plan = job.dispatch_plan_id
    with factory() as db:
        assert service.reconcile_stale_manual_action_jobs(db) == 0
    path = f"/crawl-jobs/{key}/resume"
    body = {"expected_event_sequence": seq, "strategy": "reuse_open_browser"}
    with TestClient(app) as client, patch.object(crawl_jobs, "dispatch_service", service):
        # Missing browser, then an expired sequence. Neither can submit work.
        registry = live_browser_registry.LiveBrowserRegistry(
            storage_path=Path(profile).parent / "empty.json"
        )
        with patch.object(
            live_browser_registry, "get_live_browser_registry", return_value=registry
        ):
            closed = client.post(path, json=body)
            assert closed.status_code == 409 and "VERIFICATION_BROWSER_CLOSED" in closed.text
        assert (
            client.post(path, json={**body, "expected_event_sequence": seq + 1}).status_code == 409
        )
        with factory() as db:
            assert db.get(SourceVerification, site).phase == "paused"
            assert db.get(CrawlJob, key).status == "manual_action_required"
        if os.getenv("RUN_LOCAL_WORKSTATION_TESTS") == "1":
            from tests.priority_browser_workstation import resume_in_workstation

            resume_in_workstation(client, factory, site, profile, key, body)
        else:
            with patch("app.services.crawl_job_dispatch_service.validate_attachment") as validate:
                assert client.post(path, json=body).status_code == 200
                validate.assert_called_once()
                assert validate.call_args.args[0]["browser_profile_path"] == profile
        response = client.post(path, json=body)
        assert response.status_code == 200, response.text
        assert response.json()["id"] == str(key)
    with factory() as db:
        assert (
            db.scalar(
                select(func.count())
                .select_from(CrawlJobEvent)
                .filter_by(crawl_job_id=key, event_type="crawl.resume_requested")
            )
            == 1
        )
        startup = load_worker_startup_input(db, crawl_job_id=key, default_source_site=site)
        assert startup.listing_runtime_plan.dispatch_plan_id == plan
        assert startup.listing_runtime_plan.page_depth == 3
        assert startup.listing_runtime_plan.run_page_cap == 3
    assert service.prefect_orchestrator.submissions[-1] == (key, plan, f"resume-{seq}")


async def stage(category, key, progress, runtime, page):
    batch = (("1", "2"), ("2", "3"), ("4", "5"))[page - 1]
    cards = [
        dict(
            source_job_id=value,
            source_url=f"https://example.test/{value}",
            source_classification_id=category,
            listing_page=page,
            listing_payload={"id": value},
        )
        for value in batch
    ]
    await progress.stage(
        runtime,
        crawl_job_id=key,
        category_id=category,
        page=page,
        total_pages=3,
        payloads=cards,
        skip_existing=True,
    )


def publish(factory, service, runtime, site, key):
    detail = dispatch(
        factory,
        service,
        {
            "scope": {"source_site": site, "mode": "all"},
            "detail_settings": {
                "crawl_mode": "headless",
                "backlog_scope": {"kind": "listing_batch", "source_listing_crawl_job_id": str(key)},
                "limit": {"kind": "entire_snapshot"},
            },
        },
    )
    runtime.mark_started(crawl_job_id=detail, source_site=site)
    with factory() as db:
        startup = load_worker_startup_input(db, crawl_job_id=detail, default_source_site=site)
        plan = startup.detail_runtime_plan
        assert plan.selected_target_count == plan.selected_row_count == 5
    published = []
    indexed = []
    module = jobsdb if site == "jobsdb" else ct
    with patch.object(
        module, "sync_job_id_best_effort", side_effect=lambda _, job_id: indexed.append(job_id)
    ):
        for target in plan.targets:
            ref = target.source_job_id
            payload = dict(
                source_site=site,
                source_job_id=ref,
                title=f"Engineer {ref}",
                description=fixture.DESCRIPTION,
                salary_range=fixture.SALARY,
                company_name="Fixture Example",
                raw_data={"id": ref},
                source_attribute_evidence={
                    "source_site": site,
                    "work_arrangements": [],
                    "working_day_labels": [],
                    "classification_paths": [],
                    "employment_labels": [],
                },
            )
            runtime.mark_detail_running(listing_ids=target.listing_ids, detail_crawl_job_id=detail)
            publication = DetailPublication(
                runtime, target.listing_ids, detail, payload["raw_data"]
            )
            if site == "jobsdb":
                saved = jobsdb._persist_seek_detail_job(
                    source_site=site, source_job_id=ref, canonical=payload, publication=publication
                )
            else:
                saved = ct._persist_ctgoodjobs_job_sync(
                    canonical_job=payload, publication=publication
                )
            published.append(saved)
    assert published == indexed and len(set(published)) == 5
    runtime.mark_completed(crawl_job_id=detail, source_site=site)
    return published


async def enrich(factory, published):
    indexed = []
    buffer = BatchedMeilisearchSyncBuffer(
        batch_size=50, sync_fn=lambda _, batch: indexed.extend(batch), manages_own_session=True
    )
    extractor = fixture.FixedExtractor()
    with (
        factory() as db,
        patch("app.services.ai_enrichment_service.SessionLocal", factory),
        patch.object(JobRecommendationService, "recommend_for_job", return_value=[]),
    ):
        db.add(
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="backend.python",
                level="skill",
                labels={"en": "Python"},
                sort_order=1,
                is_assignable=True,
                is_active=True,
            )
        )
        db.commit()
        runs = EnrichmentRunService(db)
        filters = PendingJobFilters(job_ids=tuple(map(str, published)))
        batch = runs.create_manual_pending_run(filters=filters)
        assert batch and batch.total_items == 5
        run_id = str(batch.id)
        db.commit()
        svc = AIEnrichmentService()
        svc.insight_extractor = extractor
        result = await runs.execute_run(run_id, svc, meilisearch_sync_buffer=buffer)
        assert result.status == "completed" and result.completed_items == 5
        assert extractor.calls == 5 and len(indexed) == 5 and set(indexed) == set(published)
        assert runs.create_manual_pending_run(filters=filters) is None
        assert db.scalar(select(func.count()).select_from(EnrichmentRunItem)) == 5
        assert set(
            db.scalars(
                select(CurrentJobSkillAssignment.job_id).where(
                    CurrentJobSkillAssignment.skill_code == "backend.python"
                )
            )
        ) == set(published)
        return set(
            db.scalars(
                select(Job.source_job_id).where(
                    Job.ai_summary == fixture.SUMMARY,
                    Job.description == fixture.DESCRIPTION,
                    Job.salary_range == fixture.SALARY,
                    Job.experience_min_years == 5,
                )
            )
        )


@pytest.mark.parametrize(
    ("site", "category"), [("jobsdb", "jobsdb:6281"), ("ctgoodjobs", "ctgoodjobs:021")]
)
@pytest.mark.parametrize("interrupted", [False, True])
@pytest.mark.asyncio
async def test_partial_page_frozen_resume_through_publication_and_enrichment(
    listing_factory, site, category, interrupted, tmp_path
):
    factory = listing_factory
    adapter = (
        JobsDBSourceClassificationAdapter()
        if site == "jobsdb"
        else CTgoodjobsSourceClassificationAdapter(
            category_provider=get_static_ctgoodjobs_categories
        )
    )
    with factory() as db:
        SourceClassificationRegistry(db).synchronize_catalog(
            adapter.discover(), complete=True, compiler=adapter
        )
        db.commit()
    orchestrator = ReceiptRecorder()
    service = CrawlJobDispatchService(prefect_orchestrator=orchestrator)
    key = dispatch(
        factory,
        service,
        {
            "scope": {"source_site": site, "mode": "selected", "classification_ids": [category]},
            "listing_settings": {"crawl_mode": "headless", "page_depth": 3, "run_page_cap": 3},
        },
    )
    runtime = CrawlJobRuntime(db_session_factory=factory)
    runtime.mark_started(crawl_job_id=key, source_site=site)
    progress = ListingPageProgress(site)
    await stage(category, key, progress, runtime, 1)
    if interrupted:

        def interrupt(_conn, _cursor, sql, *_):
            if sql.lower().startswith("insert into crawl_job_listings"):
                raise InterruptedError("process lost after insert, before page checkpoint")

        engine = factory.kw["bind"]
        event.listen(engine, "after_cursor_execute", interrupt)
        try:
            with pytest.raises(InterruptedError):
                await stage(category, key, progress, runtime, 2)
        finally:
            event.remove(engine, "after_cursor_execute", interrupt)
        with factory() as db:
            assert (
                db.scalar(
                    select(func.count()).select_from(CrawlJobListing).filter_by(crawl_job_id=key)
                )
                == 2
            )
        profile = str(tmp_path / site)
        action = build_session_recovery_manual_action(
            source_site=site,
            stage="category_page",
            blocked_url="http://127.0.0.1:10203/2",
            classification="waf_challenge",
            resume_context={"page": 2},
        ).to_payload(
            crawl_mode="headless", browser_channel="chromium", browser_profile_path=profile
        )
        runtime.mark_manual_action_required(
            crawl_job_id=key,
            source_site=site,
            request_payload={"crawl_phase": "listing"},
            payload=action,
            error_message="fixture",
        )
        service = CrawlJobDispatchService(prefect_orchestrator=orchestrator)
        resume_twice(factory, service, site, key, profile)
        runtime = CrawlJobRuntime(db_session_factory=factory)
        runtime.mark_started(crawl_job_id=key, source_site=site)
        progress = ListingPageProgress(site)
        progress.restore(runtime, crawl_job_id=key, categories=[category], depth=3, budget=None)
        assert progress.pending_start(category, 3) == 2
    for page in (2, 3):
        await stage(category, key, progress, runtime, page)
    runtime.mark_completed(crawl_job_id=key, source_site=site)
    if interrupted:
        assert recover_one(factory, service) == "released"
        assert recover_one(factory, service) == "idle"
    with factory() as db:
        assert not db.get(SourceVerification, site)
        assert db.scalar(
            select(func.count())
            .select_from(CrawlJobEvent)
            .filter_by(crawl_job_id=key, event_type="crawl.manual_action_required")
        ) == int(interrupted)
        assert (
            db.scalar(
                select(func.count())
                .select_from(CrawlJobEvent)
                .filter_by(crawl_job_id=key, event_type="crawl.page_processed")
            )
            == 3
        )
    published = publish(factory, service, runtime, site, key)
    assert len(orchestrator.submissions) == 2 + int(interrupted)
    assert await enrich(factory, published) == set("12345")
