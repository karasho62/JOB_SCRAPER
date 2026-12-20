"""Run an isolated PostgreSQL replay of concurrent NAS workloads.

Run as `python -m scripts.benchmark_mixed_workloads` from backend in the
disposable loopback-only environment documented in benchmark_feed_imports.
The Prefect receipts, source, inference and search sink are fixtures. Dispatch
plans, source holds, quota reservations, job and employer publications use the
real services. No background schedule is registered. Compare four job-only
trials to four interleaved trials that add a manual employer batch and a
scheduled listing. The timings exclude queueing at an external orchestrator.
"""

from __future__ import annotations

import asyncio
import json
import logging
import resource
import statistics
import sys
import time
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import httpx
from sqlalchemy import func, select

from app.crawl_control.automation_contracts import AutomationConfigurationV1
from app.crawl_control.automation_service import AutomationService
from app.database import SessionLocal
from app.job_intelligence.enrichment_evidence import source_enrichment_input_fingerprint
from app.models import CrawlJob, CrawlJobListing, SourceVerification
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.company_enrichment_run import CompanyEnrichmentRun
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.services import job_automation as auto
from app.services.ai_enrichment_service import AIEnrichmentService, JobRecommendationService
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.company_enrichment_service import CompanyEnrichmentService
from app.services.source_classification_registry import SourceClassificationRegistry
from app.source_classifications.adapters.generic import GenericSourceClassificationAdapter
from app.workflows import enrichment_flows as flows
from app.workflows.crawl_flows import crawl_dispatch_flow, scheduled_automation_dispatch_flow
from app.workflows.generic_source_flows import generic_source_crawl_flow
from app.workflows.nas_control import nas_control_flow
from app.workflows.prefect_runtime import PrefectOrchestrator, PrefectTriggerResult
from scripts import benchmark_company_enrichment as companies
from scripts import benchmark_job_enrichment as jobs
from scripts.benchmark_feed_imports import sample, setup_replay

SIZE = 40
RECENT = SIZE * 7 // 10
TRIALS = (False, True, True, False, False, True, True, False)


def pause_three_sources() -> None:
    for site in ("jobsdb", "ctgoodjobs", "cyberport"):
        with SessionLocal() as db:
            job = CrawlJob(
                source_site=site,
                trigger_type="manual",
                status="running",
                request_payload={"crawl_phase": "listing"},
            )
            db.add(job)
            db.flush()
            CrawlJobRepository().record_runtime_event(
                db,
                crawl_job_id=job.id,
                status="manual_action_required",
                event_type="crawl.manual_action_required",
                payload={
                    "source_site": site,
                    "manual_action": {
                        "stage": "category_page",
                        "classification": "waf_challenge",
                        "action_type": "session_recovery",
                        "resume_context": {"page": 6, "target_index": 1},
                    },
                },
            )
    with SessionLocal() as db:
        assert db.scalar(select(func.count()).select_from(SourceVerification)) == 3


def register_fixture_rule() -> str:
    with SessionLocal() as db, patch.object(AutomationService, "_best_effort_reconcile"):
        adapter = GenericSourceClassificationAdapter("gov_csb")
        SourceClassificationRegistry(db).synchronize_catalog(
            adapter.discover(), complete=True, compiler=adapter
        )
        db.commit()
        config = AutomationConfigurationV1.model_validate(
            dict(
                name="Test listing",
                cron_expression="0 4 * * *",
                timezone="Asia/Hong_Kong",
                scope=dict(
                    source_site="gov_csb", mode="selected", classification_ids=["gov_csb:all"]
                ),
                listing_settings=dict(crawl_mode="headless", page_depth=1, run_page_cap=1),
            )
        )
        v = AutomationService(db).create(config, actor="local-fixture", initial_state="active")
        return str(v.snapshot.automation_id)


def run_crawl(key: str, trial: int) -> tuple[float, float]:
    start = time.perf_counter()
    with patch.object(
        PrefectOrchestrator,
        "trigger_crawl_flow",
        return_value=PrefectTriggerResult(True, str(uuid4())),
    ):
        r = scheduled_automation_dispatch_flow.fn(key)
    sent = time.perf_counter()
    assert r["status"] == "dispatched", r
    run_generic = generic_source_crawl_flow.fn
    data, _ = sample("gov_csb", trial * 4, 4)
    calls: list[httpx.Request] = []

    def feed(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(200, json=data)

    async def local(**kwargs):
        return await run_generic(
            **kwargs,
            client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(feed)),
            enable_pacing=False,
            sync_meilisearch=False,
        )

    with patch.object(generic_source_crawl_flow, "fn", local):
        outcome = crawl_dispatch_flow.fn(r["crawl_job_id"], r["dispatch_plan_id"])
    end = time.perf_counter()
    assert outcome["status"] == "completed", outcome
    with SessionLocal() as db:
        count = db.scalar(
            select(func.count())
            .select_from(CrawlJobListing)
            .where(CrawlJobListing.crawl_job_id == UUID(r["crawl_job_id"]))
        )
        assert count == 4 and len(calls) == 1, (count, len(calls))
    return round((sent - start) * 1000, 1), round((end - start) * 1000, 1)


def seed_job_batch(trial: int, stamp: datetime) -> list[UUID]:
    ids = jobs.seed(trial, SIZE)
    with SessionLocal.begin() as db:
        for job in db.scalars(select(Job).where(Job.source_job_id.like(f"fixture-{trial}-%"))):
            old = int(job.source_job_id.split("-")[2]) >= RECENT
            job.created_at = (stamp - timedelta(hours=168 if old else 3)).replace(tzinfo=None)
            if job.ai_enriched_at:
                evidence = db.get(JobSourceAttributeProjection, job.id)
                assert evidence is not None
                fp = source_enrichment_input_fingerprint(job, evidence.evidence_hash)
                job.source_enrichment_input_hash = fp
                db.add(
                    JobRelatedJobsSnapshot(
                        source_job_id=job.id, source_evidence_hash=fp, model_provenance={}
                    )
                )
        if trial == 0:
            runtime = db.scalar(select(AppRuntimeSettings))
            assert runtime is not None
            runtime.company_ai_enrichment_run_concurrency = 4
            auto.configure(
                db,
                auto.AutomationSettings(
                    enabled=True,
                    source_sites=["jobsdb"],
                    daily_limit=SIZE * len(TRIALS),
                    batch_size=SIZE,
                    concurrency=4,
                ),
            )
    return ids


def create_manual_batch(keys: list[str]) -> str:
    with SessionLocal.begin() as db:
        svc = CompanyEnrichmentRunService(db)
        run = svc.create_pending_run(
            mode="regenerate_existing",
            requested_limit=len(keys),
            company_ids=keys,
            web_search_enabled=False,
        )
        assert run is not None and run.total_items == len(keys) // 2
        return str(run.id)


async def exercise(
    trial: int, stamp: datetime, rule: str, employers: list[str], parallel: bool
) -> None:
    ids = seed_job_batch(trial, stamp)
    stats: dict[str, Any] = dict(trial=trial, parallel=parallel)
    jobs_sent: list[str] = []

    def dispatch(run_id, **kwargs):
        jobs_sent.append(run_id)
        return PrefectTriggerResult(True, str(uuid4()))

    with (
        patch.object(PrefectOrchestrator, "trigger_job_enrichment_flow", side_effect=dispatch),
        patch.object(auto, "utc_now", return_value=stamp),
    ):
        first = nas_control_flow.fn()
    assert first["jobs"] == "dispatched", first
    assert len(jobs_sent) == 1
    with SessionLocal() as db:
        state = auto.status(db, now=stamp)
        assert (
            state.reserved == (trial + 1) * SIZE
            and state.recent_reserved == state.reserved * 7 // 10
        )
        run = db.get(EnrichmentRun, jobs_sent[0])
        assert run is not None and set(run.job_ids) == set(map(str, ids))
        assert not db.scalar(
            select(CompanyEnrichmentRun.id).where(
                CompanyEnrichmentRun.status.in_(("pending", "running"))
            )
        )
    company_run = create_manual_batch(employers) if parallel else None
    index: list[str] = []

    def sync(batch, **kwargs):
        index.extend(batch)
        return dict(synced_count=len(batch), job_ids=batch)

    model = jobs.FixedExtractor()
    svc: Any = AIEnrichmentService()
    svc.insight_extractor = model
    other = companies.FixedModel("off")

    async def job_worker() -> None:
        start = time.perf_counter()
        r = await flows.job_enrichment_run_flow.fn(jobs_sent[0], enrichment_service=svc)
        stats.update(
            job_ms=round((time.perf_counter() - start) * 1000, 1),
            jobs=r["completed_items"],
            calls=model.calls,
        )
        assert r["status"] == "completed" and r["completed_items"] == SIZE, r

    async def company_worker() -> None:
        assert company_run is not None
        start = time.perf_counter()
        r = await flows.canonical_employer_enrichment_flow.fn(
            company_run, enrichment_service=CompanyEnrichmentService(llm=other)
        )
        stats.update(
            company_ms=round((time.perf_counter() - start) * 1000, 1),
            employers=r["completed_items"],
            company_calls=other.calls,
        )
        assert r["status"] == "completed" and r["completed_items"] == len(employers) // 2, r
        assert other.calls == r["completed_items"]

    async def crawl_worker() -> None:
        await asyncio.sleep(0.04)
        stats["dispatch_ms"], stats["crawl_ms"] = await asyncio.to_thread(run_crawl, rule, trial)
        stats["finished_during_job"] = "job_ms" not in stats

    with (
        patch.object(flows, "sync_meilisearch_task", side_effect=sync),
        patch.object(JobRecommendationService, "recommend_for_job", return_value=[]),
    ):
        if parallel:
            await asyncio.gather(job_worker(), company_worker(), crawl_worker())
        else:
            await job_worker()
    assert len(index) == SIZE and set(index) == set(map(str, ids))
    assert model.calls == 3 * SIZE // 4
    with SessionLocal() as db:
        assert db.scalar(select(func.count()).select_from(SourceVerification)) == 3
        assert (
            db.scalar(
                select(func.count())
                .select_from(Job)
                .where(
                    Job.id.in_(ids),
                    Job.ai_summary == jobs.SUMMARY,
                    Job.description == jobs.DESCRIPTION,
                )
            )
            == SIZE
        )
        # Use real elapsed time from admission, plus virtual ages. The virtual
        # Hong Kong quota day is intentionally independent of wall-clock time.
        rows = db.execute(
            select(Job.created_at, EnrichmentRunItem.completed_at, EnrichmentRun.created_at)
            .join_from(EnrichmentRunItem, Job, Job.id == EnrichmentRunItem.job_id)
            .join_from(
                EnrichmentRunItem, EnrichmentRun, EnrichmentRunItem.run_id == EnrichmentRun.id
            )
            .where(EnrichmentRun.id == jobs_sent[0], EnrichmentRunItem.status == "completed")
        ).all()
        recent_ms = [
            (end - start).total_seconds() * 1000
            for created, end, start in rows
            if created > (stamp - timedelta(days=1)).replace(tzinfo=None)
        ]
        assert len(recent_ms) == RECENT and len(rows) == SIZE
        stats.update(
            recent_completed=len(recent_ms),
            backlog_completed=len(rows) - len(recent_ms),
            recent_admission_to_completion_ms=round(statistics.median(recent_ms), 1),
            reused=SIZE - model.calls,
            peak_mib=round(
                resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                / (1024**2 if sys.platform == "darwin" else 1024),
                2,
            ),
        )
    print(json.dumps(stats), flush=True)


async def main() -> None:
    logging.disable(logging.WARNING)
    if not __debug__:
        raise SystemExit("Run this benchmark with assertions enabled")
    setup_replay()
    pause_three_sources()
    rule = register_fixture_rule()
    start = datetime.now(UTC).replace(hour=18, minute=0, second=0, microsecond=0) + timedelta(
        days=1
    )
    meta = SimpleNamespace(
        is_ready=True, config_fingerprint="fake-v1", last_tested_at=start.isoformat()
    )
    with patch.object(AIRuntimeSettingsService, "get_profile_runtime_metadata", return_value=meta):
        employers = companies.seed(12, configure_runtime=False)
        for trial, parallel in enumerate(TRIALS):
            await exercise(trial, start + timedelta(minutes=5 * trial), rule, employers, parallel)
        assert auto.tick(SessionLocal, now=start + timedelta(minutes=50)) == "daily_limit"
    with SessionLocal() as db:
        assert db.scalar(select(func.count()).select_from(CompanyEnrichmentRun)) == sum(TRIALS)
        assert db.scalar(
            select(func.count(func.distinct(EnrichmentRunItem.job_id))).where(
                EnrichmentRunItem.status == "completed"
            )
        ) == SIZE * len(TRIALS)


if __name__ == "__main__":
    asyncio.run(main())
