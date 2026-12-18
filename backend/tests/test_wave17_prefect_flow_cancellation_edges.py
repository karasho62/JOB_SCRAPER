"""Wave 17B regression tests for Prefect flow cancellation, empty-batch, and exception contracts."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.ai.batch_adapter import BatchPollStatus
from app.crawl_cancellation import CrawlOwnerChanged
from app.database import Base
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.canonical_employer import CanonicalEmployer
from app.models.company import Company
from app.models.company_enrichment_run import CompanyEnrichmentRun, CompanyEnrichmentRunItem
from app.models.crawl_job import CrawlJob
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import SOURCE_JOB_ATTRIBUTE_TABLES
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.utils.time import utc_now_naive
from app.workflows import crawl_flows, enrichment_flows


def _make_enrichment_sqlite_factory():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=(
            AppRuntimeSettings.__table__,
            CanonicalEmployer.__table__,
            Company.__table__,
            Job.__table__,
            ManualJobEvidence.__table__,
            SocialPostJobEvidence.__table__,
            JobRelatedJobsSnapshot.__table__,
            JobRelatedJobsSnapshotItem.__table__,
            CurrentTaxonomyNodeRecord.__table__,
            CurrentTaxonomyAliasRecord.__table__,
            CurrentJobSkillAssignment.__table__,
            CurrentJobSkillMention.__table__,
            CurrentSkillCandidate.__table__,
            *SOURCE_JOB_ATTRIBUTE_TABLES,
            CrawlJob.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
            CompanyEnrichmentRun.__table__,
            CompanyEnrichmentRunItem.__table__,
        ),
    )
    return engine, sessionmaker(bind=engine)


class _StrictNeverSubmitAdapter:
    provider_name = "mock-batch"
    model = "mock-model"

    def submit_batch(self, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("submit_batch must not be called for empty/all-excluded or pre-cancelled batches")


@pytest.mark.asyncio
async def test_submit_job_batch_empty_and_all_excluded_short_circuit_without_provider_call() -> None:
    engine, factory = _make_enrichment_sqlite_factory()
    try:
        with factory() as db:
            db.add(AppRuntimeSettings(ai_enrichment_run_concurrency=2))
            company = Company(
                company_id="empty-corp",
                source_site="manual",
                source_company_id="empty-corp",
                name="Empty Corp",
            )
            db.add(company)
            db.flush()

            deleted_job = Job(
                job_id="deleted-job-1",
                source_site="manual",
                source_job_id="deleted-job-1",
                title="Deleted Role",
                company_id=company.id,
                description="Should be excluded because job is deleted.",
                is_deleted=True,
            )
            db.add(deleted_job)
            db.flush()

            db.add(
                EnrichmentRun(
                    id="run-empty-17b",
                    source_type="manual",
                    status="pending",
                    execution_mode="batch",
                    job_ids=[],
                    total_items=0,
                    pending_items=0,
                )
            )
            db.add(
                EnrichmentRun(
                    id="run-excluded-17b",
                    source_type="manual",
                    status="pending",
                    execution_mode="batch",
                    job_ids=[str(deleted_job.id)],
                    total_items=1,
                    pending_items=1,
                )
            )
            db.add(
                EnrichmentRunItem(
                    id="item-deleted-17b",
                    run_id="run-excluded-17b",
                    job_id=cast(Any, deleted_job.id),
                    position=0,
                    status="pending",
                )
            )
            db.commit()

        empty_res = await enrichment_flows.submit_job_batch_enrichment_task.fn(
            "run-empty-17b",
            session_factory=factory,
            batch_adapter=_StrictNeverSubmitAdapter(),
        )
        excluded_res = await enrichment_flows.submit_job_batch_enrichment_task.fn(
            "run-excluded-17b",
            session_factory=factory,
            batch_adapter=_StrictNeverSubmitAdapter(),
        )

        assert empty_res["submitted_items"] == 0
        assert empty_res["provider_batch_id"] is None
        assert excluded_res["submitted_items"] == 0
        assert excluded_res["provider_batch_id"] is None

        with factory() as db:
            excluded_item = db.get(EnrichmentRunItem, "item-deleted-17b")
            assert excluded_item is not None
            assert excluded_item.status == "excluded"
            assert excluded_item.error_message == "job_not_found"
            excluded_run = db.get(EnrichmentRun, "run-excluded-17b")
            assert excluded_run is not None
            assert excluded_run.status != "running"
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_submit_job_batch_invalid_batch_id_fails_run_and_preserves_stopping_race() -> None:
    engine, factory = _make_enrichment_sqlite_factory()
    try:
        with factory() as db:
            db.add(AppRuntimeSettings(ai_enrichment_run_concurrency=2))
            company = Company(
                company_id="invalid-id-corp",
                source_site="manual",
                source_company_id="invalid-id-corp",
                name="Invalid ID Corp",
            )
            db.add(company)
            db.flush()
            job = Job(
                job_id="valid-job-17b",
                source_site="manual",
                source_job_id="valid-job-17b",
                title="Staff Engineer",
                company_id=company.id,
                description="Builds Python systems and PostgreSQL pipelines.",
            )
            db.add(job)
            db.flush()
            db.add(
                ManualJobEvidence(
                    job_id=job.id,
                    evidence_hash="a" * 64,
                    operator_authored_fields=["title", "description"],
                )
            )
            for run_id, item_id in (
                ("run-blank-batch-17b", "item-blank-17b"),
                ("run-oversize-batch-17b", "item-oversize-17b"),
                ("run-stopping-race-17b", "item-stopping-17b"),
                ("run-cancelled-fail-17b", "item-cancelled-fail-17b"),
            ):
                db.add(
                    EnrichmentRun(
                        id=run_id,
                        source_type="manual",
                        status="pending",
                        execution_mode="batch",
                        job_ids=[str(job.id)],
                        total_items=1,
                        pending_items=1,
                    )
                )
                db.add(
                    EnrichmentRunItem(
                        id=item_id,
                        run_id=run_id,
                        job_id=cast(Any, job.id),
                        position=0,
                        status="pending",
                    )
                )
            db.commit()

        class _BadIdAdapter:
            provider_name = "mock-batch"
            model = "mock-model"

            def __init__(self, returned_id: str) -> None:
                self._returned_id = returned_id

            def submit_batch(self, *_args: Any, **_kwargs: Any) -> dict[str, str]:
                return {"provider_batch_id": self._returned_id}

        with pytest.raises(ValueError, match="invalid batch identifier"):
            await enrichment_flows.submit_job_batch_enrichment_task.fn(
                "run-blank-batch-17b",
                session_factory=factory,
                batch_adapter=_BadIdAdapter("   "),
            )

        with pytest.raises(ValueError, match="invalid batch identifier"):
            await enrichment_flows.submit_job_batch_enrichment_task.fn(
                "run-oversize-batch-17b",
                session_factory=factory,
                batch_adapter=_BadIdAdapter("b" * 256),
            )

        with factory() as db:
            for failed_id in ("run-blank-batch-17b", "run-oversize-batch-17b"):
                failed_run = db.get(EnrichmentRun, failed_id)
                assert failed_run is not None
                assert failed_run.status == "failed"
                assert failed_run.error_message == "LLM operation failed (error_type=ValueError)"

        class _StoppingMidSubmitAdapter:
            provider_name = "mock-batch"
            model = "mock-model"

            def submit_batch(self, *_args: Any, **_kwargs: Any) -> dict[str, str]:
                with factory() as inner_db:
                    stopping = inner_db.get(EnrichmentRun, "run-stopping-race-17b")
                    assert stopping is not None
                    stopping.status = "stopping"
                    stopping.stop_requested_at = utc_now_naive()
                    inner_db.commit()
                return {"provider_batch_id": "provider-receipt-stop-17b"}

        stopped_res = await enrichment_flows.submit_job_batch_enrichment_task.fn(
            "run-stopping-race-17b",
            session_factory=factory,
            batch_adapter=_StoppingMidSubmitAdapter(),
        )
        assert stopped_res["status"] == "cancelled"
        # Receipt is preserved on the run for audit without entering running/polling state
        assert stopped_res["provider_batch_id"] == "provider-receipt-stop-17b"

        class _CancelledThenFailsAdapter:
            provider_name = "mock-batch"
            model = "mock-model"

            def submit_batch(self, *_args: Any, **_kwargs: Any) -> dict[str, str]:
                with factory() as inner_db:
                    cancelled = inner_db.get(EnrichmentRun, "run-cancelled-fail-17b")
                    assert cancelled is not None
                    cancelled.status = "cancelled"
                    inner_db.commit()
                raise RuntimeError("upstream timeout after operator cancelled")

        cancelled_res = await enrichment_flows.submit_job_batch_enrichment_task.fn(
            "run-cancelled-fail-17b",
            session_factory=factory,
            batch_adapter=_CancelledThenFailsAdapter(),
        )
        assert cancelled_res["status"] == "cancelled"
        with factory() as db:
            cancelled_run = db.get(EnrichmentRun, "run-cancelled-fail-17b")
            assert cancelled_run is not None
            assert cancelled_run.status == "cancelled"
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_poll_batch_empty_mismatch_isolation_and_finally_sync_resilience(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, factory = _make_enrichment_sqlite_factory()
    sync_calls: list[list[str]] = []

    def _forbidden_sync(job_ids: list[str], **_kwargs: Any) -> dict[str, Any]:
        sync_calls.append(job_ids)
        return {"synced_count": len(job_ids)}

    monkeypatch.setattr(enrichment_flows, "sync_meilisearch_task", _forbidden_sync)
    try:
        empty_poll = await enrichment_flows.poll_batch_enrichment_runs_flow.fn(
            session_factory=factory,
            batch_adapter=object(),
        )
        assert empty_poll == {
            "checked": 0,
            "settled_runs": [],
            "pending_runs": [],
            "settled_company_runs": [],
            "pending_company_runs": [],
            "synced_jobs": 0,
        }
        assert sync_calls == []

        now = utc_now_naive()
        with factory() as db:
            db.add(AppRuntimeSettings(ai_enrichment_run_concurrency=2))
            db.add(
                EnrichmentRun(
                    id="run-mismatch-a",
                    source_type="manual",
                    status="running",
                    execution_mode="batch",
                    provider_batch_id="batch-a",
                    job_ids=[],
                    total_items=1,
                    pending_items=1,
                    created_at=now - timedelta(seconds=10),
                )
            )
            db.add(
                EnrichmentRun(
                    id="run-expired-b",
                    source_type="manual",
                    status="running",
                    execution_mode="batch",
                    provider_batch_id="batch-b",
                    job_ids=[],
                    total_items=1,
                    pending_items=1,
                    created_at=now - timedelta(seconds=5),
                )
            )
            db.commit()

        class _MismatchAndExpiredAdapter:
            provider_name = "mock-batch"
            model = "mock-model"

            def __init__(self) -> None:
                self.polled: list[str] = []

            def poll_batch(self, batch_id: str) -> BatchPollStatus:
                self.polled.append(batch_id)
                if batch_id == "batch-a":
                    return BatchPollStatus(
                        provider="mock-batch",
                        provider_batch_id="wrong-batch-id",
                        status="completed",
                    )
                return BatchPollStatus(
                    provider="mock-batch",
                    provider_batch_id="batch-b",
                    status="expired",
                )

        adapter = _MismatchAndExpiredAdapter()
        with pytest.raises(ValueError, match="Provider returned a different batch identifier"):
            await enrichment_flows.poll_batch_enrichment_runs_flow.fn(
                session_factory=factory,
                batch_adapter=adapter,
            )

        # Even though batch-a raised a mismatch error, batch-b was still polled and settled
        assert adapter.polled == ["batch-a", "batch-b"]
        with factory() as db:
            run_a = db.get(EnrichmentRun, "run-mismatch-a")
            run_b = db.get(EnrichmentRun, "run-expired-b")
            assert run_a is not None and run_a.status == "running"
            assert run_b is not None and run_b.status == "failed"
            assert run_b.error_message == "Provider batch batch-b ended with status=expired"

        # Best-effort finally Meilisearch & company sync failures must not mask poll summary
        with factory() as db:
            company = Company(
                company_id="sync-fail-corp",
                source_site="manual",
                source_company_id="sync-fail-corp",
                name="Sync Fail Corp",
            )
            db.add(company)
            db.flush()
            job = Job(
                job_id="sync-fail-job",
                source_site="manual",
                source_job_id="sync-fail-job",
                title="Data Engineer",
                company_id=company.id,
                description="Python SQL pipelines.",
            )
            db.add(job)
            db.flush()
            job_id_str = str(job.id)
            run_a = db.get(EnrichmentRun, "run-mismatch-a")
            assert run_a is not None
            run_a.status = "completed"
            db.add(
                EnrichmentRun(
                    id="run-sync-fail-c",
                    source_type="manual",
                    status="running",
                    execution_mode="batch",
                    provider_batch_id="batch-c",
                    job_ids=[str(job.id)],
                    total_items=1,
                    pending_items=1,
                    created_at=now,
                )
            )
            db.add(
                EnrichmentRunItem(
                    id="item-sync-fail-c",
                    run_id="run-sync-fail-c",
                    job_id=cast(Any, job.id),
                    position=0,
                    status="pending",
                )
            )
            db.commit()

        def _failing_sync(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            raise RuntimeError("meilisearch unreachable")

        monkeypatch.setattr(enrichment_flows, "sync_meilisearch_task", _failing_sync)
        monkeypatch.setattr(
            enrichment_flows,
            "publish_job_batch_entry",
            lambda **_kwargs: (True, "completed", None),
        )

        class _CompletedAdapter:
            provider_name = "mock-batch"
            model = "mock-model"

            def poll_batch(self, batch_id: str) -> BatchPollStatus:
                return BatchPollStatus(
                    provider="mock-batch",
                    provider_batch_id=batch_id,
                    status="completed",
                    results=[{"custom_id": job_id_str, "ok": True}],
                )

        summary = await enrichment_flows.poll_batch_enrichment_runs_flow.fn(
            session_factory=factory,
            batch_adapter=_CompletedAdapter(),
        )
        assert summary["checked"] == 1
        assert summary["settled_runs"] == ["run-sync-fail-c"]
        assert summary["synced_jobs"] == 0
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_interactive_enrichment_flows_close_db_and_flush_on_error_and_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed_count = 0
    flushed_batches: list[list[Any]] = []
    queued_job_id = str(uuid4())

    class _FakeDb:
        def close(self) -> None:
            nonlocal closed_count
            closed_count += 1

    class _CancelledExecuteService:
        def __init__(self, _db: Any) -> None:
            pass

        async def execute_run(
            self,
            _run_id: str,
            *,
            enrichment_service: Any = None,
            meilisearch_sync_buffer: Any = None,
        ) -> Any:
            _ = enrichment_service
            if meilisearch_sync_buffer is not None:
                meilisearch_sync_buffer.add(queued_job_id)
            raise asyncio.CancelledError("operator cancelled flow")

    class _RuntimeErrorCompanyService:
        def __init__(self, _db: Any) -> None:
            pass

        async def execute_run(self, _run_id: str, *, enrichment_service: Any = None) -> Any:
            _ = enrichment_service
            raise RuntimeError("unexpected company enrichment crash")

    def _record_sync(batch: Any, **_kwargs: Any) -> dict[str, int]:
        flushed_batches.append(list(batch))
        return {"synced_count": len(batch)}

    monkeypatch.setattr(enrichment_flows, "EnrichmentRunService", _CancelledExecuteService)
    monkeypatch.setattr(enrichment_flows, "CompanyEnrichmentRunService", _RuntimeErrorCompanyService)
    monkeypatch.setattr(enrichment_flows, "sync_meilisearch_task", _record_sync)

    with pytest.raises(asyncio.CancelledError):
        await enrichment_flows.job_enrichment_run_flow.fn(
            "run-cancel-17b",
            execution_mode="interactive",
            session_factory=_FakeDb,
        )
    assert closed_count == 1
    assert flushed_batches == [[queued_job_id]]

    with pytest.raises(RuntimeError, match="unexpected company enrichment crash"):
        await enrichment_flows.canonical_employer_enrichment_flow.fn(
            "company-run-err-17b",
            execution_mode="interactive",
            session_factory=_FakeDb,
        )
    assert closed_count == 2


def test_crawl_dispatch_flow_guard_errors_owner_changed_terminal_status_and_base_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    missing_id = str(uuid4())
    closed_dbs = 0

    class _DummyDb:
        def close(self) -> None:
            nonlocal closed_dbs
            closed_dbs += 1

    monkeypatch.setattr(
        crawl_flows.CrawlJobRepository,
        "get_crawl_job_by_id",
        lambda _self, _db, _job_id: None,
    )
    with pytest.raises(ValueError, match=f"CrawlJob not found: {missing_id}"):
        crawl_flows.crawl_dispatch_flow.fn(missing_id, session_factory=_DummyDb)
    assert closed_dbs == 1

    job_id = uuid4()
    plan_id = uuid4()
    other_plan_id = uuid4()
    monkeypatch.setattr(
        crawl_flows.CrawlJobRepository,
        "get_crawl_job_by_id",
        lambda _self, _db, _job_id: SimpleNamespace(
            id=job_id, dispatch_plan_id=plan_id, status="pending"
        ),
    )
    with pytest.raises(ValueError, match="DispatchPlan mismatch"):
        crawl_flows.crawl_dispatch_flow.fn(
            str(job_id),
            dispatch_plan_id=str(other_plan_id),
            session_factory=_DummyDb,
        )
    assert closed_dbs == 2

    authority = SimpleNamespace(
        dispatch_plan=SimpleNamespace(
            plan_id=plan_id,
            content=SimpleNamespace(source_site="jobsdb", crawl_phase="listing"),
        )
    )
    monkeypatch.setattr(
        crawl_flows.DispatchPlanService,
        "load_execution_authority",
        lambda _self, _job_id: authority,
    )
    monkeypatch.setattr(crawl_flows, "_claim_flow", lambda _db, _job, _flow_run: True)

    from contextlib import contextmanager

    @contextmanager
    def _noop_cm(*_args: Any, **_kwargs: Any):
        yield "lease-owner-1"

    monkeypatch.setattr(crawl_flows, "crawl_flow_owner", _noop_cm)
    monkeypatch.setattr(crawl_flows, "browser_worker_scope", _noop_cm)

    def _raise_owner_changed(**_kwargs: Any) -> dict[str, Any]:
        raise CrawlOwnerChanged(job_id, "superseded")

    with monkeypatch.context() as mp:
        mp.setattr(crawl_flows, "_run_browser_dispatch", _raise_owner_changed)
        superseded_res = crawl_flows.crawl_dispatch_flow.fn(
            str(job_id),
            dispatch_plan_id=str(plan_id),
            session_factory=_DummyDb,
        )
    assert superseded_res == {
        "crawl_job_id": str(job_id),
        "dispatch_plan_id": str(plan_id),
        "source_site": "jobsdb",
        "crawl_phase": "listing",
        "status": "superseded",
        "skipped": True,
    }

    # Terminal pre_status returns skipped=True without invoking run_listing_task
    monkeypatch.setattr(
        crawl_flows,
        "_load_crawl_job_state",
        lambda _factory, _uuid: ("completed", None, None, None),
    )
    monkeypatch.setattr(
        crawl_flows,
        "run_listing_task",
        SimpleNamespace(
            with_options=lambda **_kw: (_ for _ in ()).throw(AssertionError("should not run task"))
        ),
    )
    terminal_res = crawl_flows._run_browser_dispatch(
        source_site="jobsdb",
        crawl_phase="listing",
        job_uuid=job_id,
        resolved_plan_id=str(plan_id),
        authority=authority,
        resolved_factory=_DummyDb,
        lease_owner="lease-1",
    )
    assert terminal_res["status"] == "completed"
    assert terminal_res["skipped"] is True

    # BaseException handler attempts _acknowledge_if_cancelling and preserves original BaseException
    states = iter(
        [
            ("running", None, None, None),
            ("cancelling", "Operator pressed stop", None, None),
        ]
    )
    monkeypatch.setattr(crawl_flows, "_load_crawl_job_state", lambda _f, _u: next(states))
    monkeypatch.setattr(
        crawl_flows,
        "run_listing_task",
        SimpleNamespace(
            with_options=lambda **_kw: (
                lambda **_call_kw: (_ for _ in ()).throw(KeyboardInterrupt("worker SIGTERM"))
            )
        ),
    )
    ack_calls: list[str] = []

    def _failing_ack(_factory: Any, _uuid: Any, *, reason: str) -> None:
        ack_calls.append(reason)
        raise RuntimeError("db unavailable during BaseException ack")

    monkeypatch.setattr(crawl_flows, "_acknowledge_if_cancelling", _failing_ack)
    with pytest.raises(KeyboardInterrupt, match="worker SIGTERM"):
        crawl_flows._run_browser_dispatch(
            source_site="jobsdb",
            crawl_phase="listing",
            job_uuid=job_id,
            resolved_plan_id=str(plan_id),
            authority=authority,
            resolved_factory=_DummyDb,
            lease_owner="lease-1",
        )
    assert ack_calls == ["Operator pressed stop"]


def test_scheduled_automation_dispatch_flow_inactive_non_dispatched_and_error_closes_db(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schedule_id = uuid4()
    closed_count = 0
    schedule_box: dict[str, Any] = {"obj": None}

    class _FakeQuery:
        def filter(self, *_args: Any, **_kwargs: Any) -> _FakeQuery:
            return self

        def one_or_none(self) -> Any:
            return schedule_box["obj"]

    class _FakeScheduleDb:
        def query(self, *_args: Any) -> _FakeQuery:
            return _FakeQuery()

        def close(self) -> None:
            nonlocal closed_count
            closed_count += 1

    inactive_res = crawl_flows.scheduled_automation_dispatch_flow.fn(
        str(schedule_id),
        session_factory=_FakeScheduleDb,
    )
    assert inactive_res == {
        "status": "skipped",
        "automation_id": str(schedule_id),
        "reason": "automation_inactive_or_missing",
    }
    assert closed_count == 1

    schedule_box["obj"] = SimpleNamespace(
        id=schedule_id,
        lifecycle_state="active",
        is_active=True,
        source_site="jobsdb",
    )
    crawl_job_id = uuid4()
    monkeypatch.setattr(
        CrawlJobDispatchService,
        "dispatch_schedule_crawl_job",
        lambda _self, _db, **_kwargs: SimpleNamespace(
            dispatch_status="skipped",
            dispatch_reason="active_job_already_running",
            crawl_job=SimpleNamespace(id=crawl_job_id),
            dispatch_plan=None,
        ),
    )
    skipped_res = crawl_flows.scheduled_automation_dispatch_flow.fn(
        str(schedule_id),
        session_factory=_FakeScheduleDb,
    )
    assert skipped_res["status"] == "skipped"
    assert skipped_res["reason"] == "active_job_already_running"
    assert skipped_res["crawl_job_id"] == str(crawl_job_id)
    assert closed_count == 2

    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("schedule dispatch DB failure")

    monkeypatch.setattr(CrawlJobDispatchService, "dispatch_schedule_crawl_job", _boom)
    with pytest.raises(RuntimeError, match="schedule dispatch DB failure"):
        crawl_flows.scheduled_automation_dispatch_flow.fn(
            str(schedule_id),
            session_factory=_FakeScheduleDb,
        )
    assert closed_count == 3
