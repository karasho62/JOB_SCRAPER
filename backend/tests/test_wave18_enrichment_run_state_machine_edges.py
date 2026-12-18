"""Wave 18D state-machine edge tests for EnrichmentRunService."""

from __future__ import annotations

from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any, NamedTuple, cast
import uuid

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.company import Company
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import SOURCE_JOB_ATTRIBUTE_TABLES
from app.services import enrichment_run_service as run_service_mod
from app.services.enrichment_run_service import (
    ORPHANED_STOPPING_GRACE_SECONDS,
    ActiveEnrichmentRunError,
    EnrichmentRunService,
    PendingJobFilters,
)
from app.utils.time import utc_now_naive
from app.workers.event_types import INGEST_ITEM_SETTLED_EVENT_TYPE


class _FakePrefectOrchestrator:
    def __init__(
        self,
        *,
        state_types: list[str | None] | None = None,
        cancel_results: list[bool | Exception] | None = None,
        trigger_results: list[bool] | None = None,
    ) -> None:
        self._state_types = list(state_types or [])
        self._cancel_results = list(cancel_results or [])
        self._trigger_results = list(trigger_results or [])
        self.cancelled_calls: list[tuple[str, str | None]] = []
        self.triggered_run_ids: list[str] = []

    def get_flow_run_state_type(self, _flow_run_id: str) -> str | None:
        if not self._state_types:
            return None
        if len(self._state_types) == 1:
            return self._state_types[0]
        return self._state_types.pop(0)

    def cancel_flow_run(self, flow_run_id: str, *, message: str | None = None) -> bool:
        self.cancelled_calls.append((flow_run_id, message))
        if not self._cancel_results:
            return True
        outcome = self._cancel_results.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def trigger_job_enrichment_flow(self, run_id: str, **_kwargs: Any) -> bool:
        self.triggered_run_ids.append(run_id)
        if not self._trigger_results:
            return True
        return self._trigger_results.pop(0)


class _StopSnapshot(NamedTuple):
    status: str
    prefect_flow_run_id: str | None
    provider_batch_id: str | None


def _make_sqlite_factory() -> sessionmaker[Any]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=(
            AppRuntimeSettings.__table__,
            Company.__table__,
            Job.__table__,
            JobRelatedJobsSnapshot.__table__,
            ManualJobEvidence.__table__,
            SocialPostJobEvidence.__table__,
            *SOURCE_JOB_ATTRIBUTE_TABLES,
            CrawlJob.__table__,
            CrawlJobEvent.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
        ),
    )
    return sessionmaker(bind=engine)


def _seed_manual_jobs(
    db: Any,
    *,
    count: int = 2,
    enriched_indices: set[int] | None = None,
    no_evidence_indices: set[int] | None = None,
) -> list[Job]:
    company = Company(
        company_id="state-machine-corp",
        source_site="manual",
        source_company_id="state-machine-corp",
        name="State Machine Corp",
    )
    db.add(company)
    db.flush()
    enriched = enriched_indices or set()
    no_evidence = no_evidence_indices or set()
    jobs: list[Job] = []
    for idx in range(count):
        ev_hash = f"{idx + 1:064d}"
        job = Job(
            job_id=f"sm-job-{idx}-{uuid.uuid4().hex[:8]}",
            source_site="manual",
            source_job_id=f"sm-job-{idx}-{uuid.uuid4().hex[:8]}",
            title=f"Systems Engineer {idx}",
            company_id=company.id,
            description="Requires 5+ years of distributed systems experience.",
            ai_enriched_at=utc_now_naive() if idx in enriched else None,
        )
        db.add(job)
        db.flush()
        if idx not in no_evidence:
            db.add(
                ManualJobEvidence(
                    job_id=job.id,
                    evidence_hash=ev_hash,
                    enriched_evidence_hash=ev_hash if idx in enriched else None,
                    operator_authored_fields=["title", "description"],
                )
            )
        jobs.append(job)
    db.flush()
    return jobs


def _seed_crawl_job(
    db: Any,
    *,
    status: str = "completed",
    metrics: dict[str, Any] | None = None,
) -> CrawlJob:
    crawl_job = CrawlJob(
        source_site="seek",
        trigger_type="manual",
        status=status,
        request_payload={},
        metrics=metrics or {},
    )
    db.add(crawl_job)
    db.flush()
    return crawl_job


def _stub_runtime_ready(monkeypatch: pytest.MonkeyPatch, *, is_ready: bool) -> None:
    class _FakeRuntimeSettingsService:
        def __init__(self, _db: Any) -> None:
            pass

        def get_profile_runtime_metadata(self, _profile: str) -> SimpleNamespace:
            return SimpleNamespace(is_ready=is_ready)

    monkeypatch.setattr(
        run_service_mod,
        "AIRuntimeSettingsService",
        _FakeRuntimeSettingsService,
    )


def test_run_creation_mode_normalization_slot_queuing_and_all_excluded_settlement() -> None:
    session_factory = _make_sqlite_factory()
    with session_factory() as db:
        jobs = _seed_manual_jobs(db, count=3, no_evidence_indices={2})
        service = EnrichmentRunService(db)

        assert EnrichmentRunService._normalize_execution_mode(None) == "interactive"
        assert EnrichmentRunService._normalize_execution_mode("  BaTcH  ") == "batch"
        with pytest.raises(ValueError, match="Unsupported execution_mode"):
            EnrichmentRunService._normalize_execution_mode("streaming")

        assert service.create_post_scrape_run_for_batch([]) is None

        first = service.create_post_scrape_run_for_batch(
            [str(jobs[0].id)], execution_mode="  BaTcH  "
        )
        assert first is not None
        assert first.status == "pending"
        assert first.execution_mode == "batch"

        queued = service.create_post_scrape_run([str(jobs[1].id)])
        assert queued.status == "waiting"

        with pytest.raises(ActiveEnrichmentRunError) as exc_info:
            service.create_manual_job_run(str(jobs[1].id))
        assert str(first.id) in str(exc_info.value)

        with pytest.raises(ActiveEnrichmentRunError):
            service.create_manual_pending_run(limit=1)

        excluded_pending = service._create_run(
            source_type="manual_pending",
            job_ids=[str(jobs[2].id)],
            initial_status="pending",
            excluded_reasons_by_job_id={str(jobs[2].id): "missing_manual_evidence"},
        )
        assert excluded_pending.status == "completed_with_exclusions"
        assert excluded_pending.pending_items == 0
        assert excluded_pending.excluded_items == 1
        assert excluded_pending.completed_at is not None

        excluded_waiting = service._create_run(
            source_type="post_scrape",
            job_ids=[str(jobs[2].id)],
            initial_status="waiting",
            excluded_reasons_by_job_id={str(jobs[2].id): "missing_manual_evidence"},
        )
        assert excluded_waiting.status == "completed_with_exclusions"
        assert excluded_waiting.completed_at is not None

        # Clear both active/promoted runs and verify empty filtered manual_pending returns None.
        assert isinstance(first.id, str)
        service.cancel_run(first.id, "Clear first active slot")
        assert isinstance(queued.id, str)
        service.cancel_run(queued.id, "Clear promoted queued slot")
        assert (
            service.create_manual_pending_run(
                filters=PendingJobFilters(source_sites=("seek",))
            )
            is None
        )


def test_crawl_auto_append_lifecycle_and_pending_gate_batch_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session_factory = _make_sqlite_factory()
    _stub_runtime_ready(monkeypatch, is_ready=True)

    with session_factory() as db:
        jobs = _seed_manual_jobs(db, count=2)
        crawl_running = _seed_crawl_job(db, status="running")
        crawl_settling = _seed_crawl_job(
            db,
            status="completed",
            metrics={
                "items_emitted": 4,
                "ingest_items_seen": 1,
                "ingest_items_failed": 1,
                "ingest_dead_lettered": 0,
            },
        )
        crawl_event_ready = _seed_crawl_job(
            db,
            status="completed",
            metrics={"items_emitted": 3, "ingest_items_seen": 1},
        )
        for idx in range(3):
            db.add(
                CrawlJobEvent(
                    crawl_job_id=crawl_event_ready.id,
                    sequence_no=idx + 1,
                    event_type=INGEST_ITEM_SETTLED_EVENT_TYPE,
                    payload={"idx": idx},
                )
            )
        db.flush()

        service = EnrichmentRunService(db)

        res1 = service.append_job_to_crawl_auto_run(
            crawl_job_id=str(crawl_running.id), job_id=str(jobs[0].id)
        )
        assert res1.action == "added"
        assert res1.run.status == "waiting"
        assert res1.run.total_items == 1
        assert res1.run.pending_items == 1

        dup = service.append_job_to_crawl_auto_run(
            crawl_job_id=str(crawl_running.id), job_id=str(jobs[0].id)
        )
        assert dup.action == "duplicate"
        assert dup.run.total_items == 1

        res2 = service.append_job_to_crawl_auto_run(
            crawl_job_id=str(crawl_running.id), job_id=str(jobs[1].id)
        )
        assert res2.action == "added"
        assert res2.run.total_items == 2
        assert res2.run.pending_items == 2
        items = service.list_run_items(str(res1.run.id))
        assert [item.position for item in items] == [0, 1]

        # Once the crawl_auto run moves past waiting/pending, new appends skip safely.
        res1.run.status = "running"
        db.flush()
        skipped = service.append_job_to_crawl_auto_run(
            crawl_job_id=str(crawl_running.id),
            job_id=str(uuid.uuid4()),
        )
        assert skipped.action == "skipped_terminal"
        assert skipped.skipped_reason == "run_status=running"
        res1.run.status = "waiting"
        db.flush()

        empty_crawl_auto = service._create_run(
            source_type="crawl_auto",
            job_ids=[],
            trigger_crawl_job_id=uuid.uuid4(),
            initial_status="waiting",
        )
        missing_crawl = service._create_run(
            source_type="crawl_auto",
            job_ids=[str(jobs[0].id)],
            trigger_crawl_job_id=uuid.uuid4(),
            initial_status="waiting",
        )
        settling_run = service._create_run(
            source_type="crawl_auto",
            job_ids=[str(jobs[0].id)],
            trigger_crawl_job_id=crawl_settling.id,
            initial_status="waiting",
        )
        event_ready_run = service._create_run(
            source_type="crawl_auto",
            job_ids=[str(jobs[0].id)],
            trigger_crawl_job_id=crawl_event_ready.id,
            initial_status="pending",
        )
        manual_waiting = service._create_run(
            source_type="post_scrape",
            job_ids=[str(jobs[1].id)],
            initial_status="waiting",
        )
        started_run = service._create_run(
            source_type="crawl_auto",
            job_ids=[str(jobs[0].id)],
            trigger_crawl_job_id=crawl_event_ready.id,
            initial_status="pending",
        )
        started_run.started_at = utc_now_naive()
        db.flush()

        runs = [
            res1.run,
            empty_crawl_auto,
            missing_crawl,
            settling_run,
            event_ready_run,
            manual_waiting,
            started_run,
        ]
        batched = service.describe_pending_gates(runs)
        for run in runs:
            assert isinstance(run.id, str)
            assert batched[run.id] == service.describe_pending_gate(run)

        assert batched[str(res1.run.id)] == {
            "reason": "waiting_for_crawl_completion",
            "crawl_job_status": "running",
        }
        assert batched[str(empty_crawl_auto.id)] == {"reason": "queued_for_execution"}
        assert batched[str(missing_crawl.id)] == {
            "reason": "waiting_for_crawl_completion",
            "crawl_job_status": "missing",
        }
        assert batched[str(settling_run.id)] == {
            "reason": "waiting_for_ingest_settle",
            "emitted_items": 4,
            "settled_items": 2,
            "crawl_job_status": "completed",
        }
        assert batched[str(event_ready_run.id)] == {"reason": "queued_for_execution"}
        assert batched[str(manual_waiting.id)] == {"reason": "queued_for_execution"}
        assert batched[str(started_run.id)] is None

        # When runtime is unready, crawl_auto runs gate on AI runtime while static runs stay queued.
        _stub_runtime_ready(monkeypatch, is_ready=False)
        unready_batched = service.describe_pending_gates(runs)
        for run in runs:
            assert isinstance(run.id, str)
            assert unready_batched[run.id] == service.describe_pending_gate(run)
        assert unready_batched[str(event_ready_run.id)] == {
            "reason": "waiting_for_ai_runtime"
        }
        assert unready_batched[str(manual_waiting.id)] == {
            "reason": "queued_for_execution"
        }


def test_promote_waiting_and_request_ready_pending_runs_skip_gated_fifo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session_factory = _make_sqlite_factory()
    _stub_runtime_ready(monkeypatch, is_ready=True)

    dispatched: list[str] = []
    dispatch_outcomes = [True, False]

    def _fake_request(_db: Any, run_id: str, _trigger: Any) -> bool:
        dispatched.append(run_id)
        if not dispatch_outcomes:
            return True
        return dispatch_outcomes.pop(0)

    monkeypatch.setattr(run_service_mod, "request_job_enrichment", _fake_request)

    with session_factory() as db:
        jobs = _seed_manual_jobs(db, count=2)
        crawl_running = _seed_crawl_job(db, status="running")
        crawl_done = _seed_crawl_job(db, status="completed", metrics={"items_emitted": 1})
        db.add(
            CrawlJobEvent(
                crawl_job_id=crawl_done.id,
                sequence_no=1,
                event_type=INGEST_ITEM_SETTLED_EVENT_TYPE,
                payload={},
            )
        )
        db.flush()

        service = EnrichmentRunService(db, prefect_orchestrator=cast(Any, _FakePrefectOrchestrator()))

        base_ts = utc_now_naive()
        gated_older = service._create_run(
            source_type="crawl_auto",
            job_ids=[str(jobs[0].id)],
            trigger_crawl_job_id=crawl_running.id,
            initial_status="waiting",
        )
        gated_older.created_at = base_ts - timedelta(minutes=3)

        ready_older = service._create_run(
            source_type="crawl_auto",
            job_ids=[str(jobs[0].id)],
            trigger_crawl_job_id=crawl_done.id,
            initial_status="waiting",
        )
        ready_older.created_at = base_ts - timedelta(minutes=2)

        ready_newer = service._create_run(
            source_type="post_scrape",
            job_ids=[str(jobs[1].id)],
            initial_status="waiting",
        )
        ready_newer.created_at = base_ts - timedelta(minutes=1)
        db.flush()

        # Occupied active slot blocks promotion and request_crawl_auto_run_if_ready.
        blocking = service._create_run(
            source_type="manual_job_create",
            job_ids=[str(jobs[1].id)],
            initial_status="stopping",
        )
        assert service.promote_next_ready_waiting_run() is None
        assert not service.request_crawl_auto_run_if_ready(str(crawl_done.id))
        assert not service.request_crawl_auto_run_if_ready(str(uuid.uuid4()))

        # Cancelling blocking run promotes ready_older directly (skipping gated_older).
        assert isinstance(blocking.id, str)
        service.cancel_run(blocking.id, "Cleared slot")
        db.refresh(ready_older)
        db.refresh(gated_older)
        assert ready_older.status == "pending"
        assert gated_older.status == "waiting"
        assert dispatched == [str(ready_older.id)]

        # Newer crawl_auto run cannot jump ahead if an older waiting run would be promoted first.
        crawl_done_2 = _seed_crawl_job(db, status="completed", metrics={"items_emitted": 1})
        db.add(
            CrawlJobEvent(
                crawl_job_id=crawl_done_2.id,
                sequence_no=1,
                event_type=INGEST_ITEM_SETTLED_EVENT_TYPE,
                payload={},
            )
        )
        later_crawl_run = service._create_run(
            source_type="crawl_auto",
            job_ids=[str(jobs[1].id)],
            trigger_crawl_job_id=crawl_done_2.id,
            initial_status="waiting",
        )
        later_crawl_run.created_at = base_ts
        ready_older.status = "completed"
        ready_older.completed_at = utc_now_naive()
        db.flush()

        # ready_newer is older than later_crawl_run so it gets promoted first -> False for crawl_done_2.
        assert not service.request_crawl_auto_run_if_ready(str(crawl_done_2.id))
        db.refresh(ready_newer)
        assert ready_newer.status == "pending"

        # Finish ready_newer so request_ready_pending_runs promotes later_crawl_run too,
        # while a pending gated run is skipped and a False dispatch isn't counted.
        ready_newer.status = "completed"
        ready_newer.completed_at = utc_now_naive()
        pending_gated = service._create_run(
            source_type="crawl_auto",
            job_ids=[str(jobs[0].id)],
            trigger_crawl_job_id=crawl_running.id,
            initial_status="pending",
        )
        assert pending_gated.status == "pending"
        db.flush()

        dispatched.clear()
        dispatch_outcomes[:] = [True, False]
        # Gated pending_gated occupies active slot (blocking later_crawl_run promotion) and is skipped.
        assert service.request_ready_pending_runs() == 0
        assert dispatched == []

        # Once pending_gated finishes, request_ready_pending_runs promotes and dispatches later_crawl_run,
        # counting only truthy request_run_execution outcomes.
        pending_gated.status = "completed"
        pending_gated.completed_at = utc_now_naive()
        db.flush()

        requested_count = service.request_ready_pending_runs()
        assert requested_count == 0  # promote used True, then pending loop consumed False
        assert dispatched == [str(later_crawl_run.id), str(later_crawl_run.id)]
        assert later_crawl_run.status == "pending"

        dispatched.clear()
        dispatch_outcomes[:] = [True]
        assert service.request_ready_pending_runs() == 1
        assert dispatched == [str(later_crawl_run.id)]


def test_request_stop_after_commit_snapshot_race_and_force_stop_error_fallback() -> None:
    session_factory = _make_sqlite_factory()
    prefect = _FakePrefectOrchestrator(
        state_types=["RUNNING", "RUNNING", "RUNNING", "FAILED"],
        cancel_results=[True],
    )
    with session_factory() as db:
        jobs = _seed_manual_jobs(db, count=3)
        service = EnrichmentRunService(db, prefect_orchestrator=cast(Any, prefect))

        assert service.request_stop("missing-run") is None

        terminal = service._create_run(
            source_type="manual_job_create",
            job_ids=[str(jobs[0].id)],
            initial_status="pending",
        )
        terminal.status = "completed"
        terminal.error_message = "already finished cleanly"
        db.flush()
        noop = service.request_stop(str(terminal.id))
        assert noop is not None
        assert noop.status == "completed"
        assert noop.error_message == "already finished cleanly"
        assert prefect.cancelled_calls == []

        # Waiting run with Prefect flow schedules cancel callback only after commit.
        waiting_run = service._create_run(
            source_type="post_scrape",
            job_ids=[str(jobs[0].id)],
            initial_status="waiting",
            prefect_flow_run_id="flow-wait-rollback",
        )
        db.commit()
        service.request_stop(str(waiting_run.id))
        assert prefect.cancelled_calls == []
        db.rollback()
        assert prefect.cancelled_calls == []

        waiting_commit = service._create_run(
            source_type="post_scrape",
            job_ids=[str(jobs[1].id)],
            initial_status="waiting",
            prefect_flow_run_id="flow-wait-commit",
        )
        db.commit()
        stopped_waiting = service.request_stop(str(waiting_commit.id))
        assert stopped_waiting is not None
        assert stopped_waiting.status == "cancelled"
        assert prefect.cancelled_calls == []
        db.commit()
        assert prefect.cancelled_calls == [("flow-wait-commit", "Stopped by operator")]

        # Snapshot mismatch during Prefect I/O aborts request_stop without mutating DB state.
        race_run = service._create_run(
            source_type="manual_job_create",
            job_ids=[str(jobs[2].id)],
            initial_status="pending",
            prefect_flow_run_id="flow-race",
        )
        race_run.status = "running"
        race_run.error_message = "original worker state"
        db.commit()

        class _RaceService(EnrichmentRunService):
            def _stop_snapshot(self, _run_id: str) -> Any:
                return _StopSnapshot(
                    status="running",
                    prefect_flow_run_id="flow-race",
                    provider_batch_id="different-batch-acquired-during-io",
                )

        race_result = _RaceService(db, prefect_orchestrator=cast(Any, prefect)).request_stop(
            str(race_run.id)
        )
        assert race_result is not None
        assert race_result.status == "running"
        assert race_result.error_message == "original worker state"

        # Force-stop on "stopping" run when cancel_flow_run raises:
        # 1st attempt: fallback terminal check returns False ("RUNNING") -> stays stopping.
        # 2nd attempt: fallback terminal check returns True ("FAILED") -> settles to cancelled.
        race_run.status = "stopping"
        race_run.stop_requested_at = utc_now_naive()
        db.commit()

        prefect._cancel_results = [RuntimeError("Prefect temporarily unreachable")]
        first_force = service.request_stop(str(race_run.id))
        assert first_force is not None
        assert first_force.status == "stopping"
        assert first_force.error_message == (
            "Worker exit unconfirmed. Waiting for the worker or Prefect to confirm."
        )
        db.commit()

        # Re-seed one more RuntimeError cancel result for the second force stop;
        # state_types now hits "FAILED" after the initial "RUNNING" check.
        prefect._cancel_results = [RuntimeError("Still failing")]
        prefect._state_types = ["RUNNING", "FAILED"]
        second_force = service.request_stop(str(race_run.id))
        assert second_force is not None
        assert second_force.status == "cancelled"
        db.commit()


def test_cancel_run_handle_cancelled_and_mark_run_failed_mixed_item_accounting() -> None:
    session_factory = _make_sqlite_factory()
    with session_factory() as db:
        jobs = _seed_manual_jobs(db, count=5)
        crawl_cancel = _seed_crawl_job(db, status="completed")
        crawl_fail = _seed_crawl_job(db, status="completed")
        service = EnrichmentRunService(db)

        # _handle_cancelled_execution only acts when locked status == "stopping".
        running_guard = service._create_run(
            source_type="manual_job_create",
            job_ids=[str(jobs[0].id)],
            initial_status="pending",
        )
        running_guard.status = "running"
        db.commit()
        service._handle_cancelled_execution(str(running_guard.id))
        db.refresh(running_guard)
        assert running_guard.status == "running"
        service._handle_cancelled_execution("missing-run")
        running_guard.status = "completed"
        running_guard.completed_at = utc_now_naive()
        db.flush()

        # cancel_run preserves completed/failed/excluded items, cancels pending/running,
        # syncs linked CrawlJob metrics, and promotes next ready waiting run.
        mixed_cancel = service._create_run(
            source_type="crawl_auto",
            job_ids=[str(job.id) for job in jobs],
            trigger_crawl_job_id=crawl_cancel.id,
            initial_status="pending",
        )
        mixed_cancel.status = "running"
        waiting_after_cancel = service._create_run(
            source_type="post_scrape",
            job_ids=[str(jobs[0].id)],
            initial_status="waiting",
        )
        db.flush()
        cancel_items = service.list_run_items(str(mixed_cancel.id))
        cancel_items[0].status = "completed"
        cancel_items[1].status = "failed"
        cancel_items[1].error_message = "upstream 400"
        cancel_items[2].status = "excluded"
        cancel_items[2].error_message = "no description"
        cancel_items[3].status = "running"
        # cancel_items[4] remains "pending"
        db.commit()

        assert service.cancel_run(str(mixed_cancel.id), "Operator cancelled") is not None
        db.commit()
        db.refresh(mixed_cancel)
        db.refresh(crawl_cancel)
        db.refresh(waiting_after_cancel)
        assert mixed_cancel.status == "cancelled"
        assert mixed_cancel.completed_items == 1
        assert mixed_cancel.failed_items == 1
        assert mixed_cancel.excluded_items == 1
        assert mixed_cancel.cancelled_items == 2
        assert mixed_cancel.pending_items == 0
        assert (crawl_cancel.metrics or {}).get("ai_completed_items") == 1
        assert (crawl_cancel.metrics or {}).get("ai_failed_items") == 1
        assert waiting_after_cancel.status == "pending"

        # Terminal cancel_run / mark_run_failed are no-ops; missing run returns None.
        assert service.cancel_run(str(mixed_cancel.id), "Ignored") is mixed_cancel
        assert service.mark_run_failed("missing-run", "err") is None
        assert service.mark_run_failed(str(mixed_cancel.id), "Ignored") is mixed_cancel

        # Finish waiting_after_cancel to clear slot, then exercise mark_run_failed on mixed items.
        waiting_after_cancel.status = "completed"
        waiting_after_cancel.completed_at = utc_now_naive()

        mixed_fail = service._create_run(
            source_type="crawl_auto",
            job_ids=[str(job.id) for job in jobs],
            trigger_crawl_job_id=crawl_fail.id,
            initial_status="pending",
        )
        mixed_fail.status = "running"
        waiting_after_fail = service._create_run(
            source_type="post_scrape",
            job_ids=[str(jobs[1].id)],
            initial_status="waiting",
        )
        db.flush()
        fail_items = service.list_run_items(str(mixed_fail.id))
        fail_items[0].status = "completed"
        fail_items[1].status = "failed"
        fail_items[1].error_message = "preserved prior failure"
        fail_items[1].started_at = None
        fail_items[1].completed_at = None
        fail_items[2].status = "excluded"
        fail_items[3].status = "running"
        fail_items[4].status = "running"
        db.flush()

        # Add an earlier pending item? Reassign item 2 to excluded, test 2 running items for monotonic timestamps.
        failed_result = service.mark_run_failed(str(mixed_fail.id), "Worker crashed")
        assert failed_result is not None
        assert failed_result.status == "completed_with_failures"
        assert failed_result.completed_items == 1
        assert failed_result.failed_items == 3
        assert failed_result.excluded_items == 1
        assert failed_result.pending_items == 0
        db.refresh(fail_items[1])
        db.refresh(fail_items[3])
        db.refresh(fail_items[4])
        assert fail_items[1].error_message == "preserved prior failure"
        assert fail_items[1].started_at is not None
        assert fail_items[1].completed_at is not None
        t3 = cast(datetime, fail_items[3].completed_at)
        t4 = cast(datetime, fail_items[4].completed_at)
        assert t4 > t3
        assert failed_result.completed_at == t4
        db.refresh(waiting_after_fail)
        assert waiting_after_fail.status == "pending"

        # mark_run_failed on "stopping" delegates to _finalize_stopping_run -> cancelled.
        waiting_after_fail.status = "stopping"
        db.flush()
        delegated = service.mark_run_failed(
            str(waiting_after_fail.id), "Aborted while stopping"
        )
        assert delegated is not None
        assert delegated.status == "cancelled"
        assert delegated.error_message == "Aborted while stopping"

        # mark_run_failed with 0 completed, 0 failed, and >=1 excluded -> completed_with_exclusions.
        exclusions_only = service._create_run(
            source_type="manual_job_create",
            job_ids=[str(jobs[0].id)],
            initial_status="pending",
        )
        exclusions_only.status = "running"
        db.flush()
        only_item = service.list_run_items(str(exclusions_only.id))[0]
        only_item.status = "excluded"
        db.flush()
        settled_excl = service.mark_run_failed(str(exclusions_only.id), "Empty finish")
        assert settled_excl is not None
        assert settled_excl.status == "completed_with_exclusions"


def test_reconcile_stopping_orphans_and_retry_eligibility_and_dedup() -> None:
    session_factory = _make_sqlite_factory()
    prefect = _FakePrefectOrchestrator(state_types=["RUNNING", "CRASHED"])
    with session_factory() as db:
        jobs = _seed_manual_jobs(db, count=4, enriched_indices={2})
        service = EnrichmentRunService(db, prefect_orchestrator=cast(Any, prefect))

        # Fresh unattached stopping run stays stopping and blocks retry creation.
        fresh_stopping = service._create_run(
            source_type="manual_job_create",
            job_ids=[str(jobs[0].id)],
            initial_status="pending",
        )
        fresh_stopping.status = "stopping"
        fresh_stopping.stop_requested_at = utc_now_naive()
        db.commit()
        assert service.reconcile_terminal_stopping_runs() == 0

        # Original failed run containing duplicate job_0 (positions 0 and 3),
        # reserved job_1, already-enriched job_2, and eligible job_3.
        original = service._create_run(
            source_type="manual_pending",
            job_ids=[
                str(jobs[0].id),
                str(jobs[1].id),
                str(jobs[2].id),
                str(jobs[0].id),
                str(jobs[3].id),
            ],
            initial_status="pending",
            execution_mode="batch",
        )
        original.status = "failed"
        original.completed_at = utc_now_naive()
        for item in service.list_run_items(str(original.id)):
            item.status = "failed"

        # Separate gated crawl_auto waiting run reserving jobs[1] without promoting into active slot.
        crawl_reserving = _seed_crawl_job(db, status="running")
        reserving_waiting = service._create_run(
            source_type="crawl_auto",
            job_ids=[str(jobs[1].id)],
            trigger_crawl_job_id=crawl_reserving.id,
            initial_status="waiting",
        )
        assert reserving_waiting.status == "waiting"
        db.commit()

        with pytest.raises(ActiveEnrichmentRunError):
            service.create_retry_run_from_failed_items(str(original.id))

        # Age fresh_stopping past grace period -> _require_active_slot reconciles it and unblocks retry!
        fresh_stopping.stop_requested_at = utc_now_naive() - timedelta(
            seconds=ORPHANED_STOPPING_GRACE_SECONDS + 15
        )
        db.commit()

        retry = service.create_retry_run_from_failed_items(str(original.id))
        assert retry is not None
        assert retry.source_type == "retry_failed"
        assert retry.execution_mode == "batch"
        # Deduplicated job_0 first, then job_3; job_1 reserved & job_2 enriched excluded.
        assert retry.job_ids == [str(jobs[0].id), str(jobs[3].id)]
        assert retry.total_items == 2
        retry.status = "completed"
        retry.completed_at = utc_now_naive()

        # Run with failed items whose jobs are all ineligible raises specific ValueError.
        ineligible_only = service._create_run(
            source_type="manual_pending",
            job_ids=[str(jobs[1].id), str(jobs[2].id)],
            initial_status="pending",
        )
        ineligible_only.status = "failed"
        for item in service.list_run_items(str(ineligible_only.id)):
            item.status = "failed"
        db.commit()
        with pytest.raises(ValueError, match="no remaining eligible failed items to retry"):
            service.create_retry_run_from_failed_items(str(ineligible_only.id))

        # Run with zero failed items raises "no failed items to retry".
        no_failures = service._create_run(
            source_type="manual_pending",
            job_ids=[str(jobs[0].id)],
            initial_status="pending",
        )
        no_failures.status = "completed"
        for item in service.list_run_items(str(no_failures.id)):
            item.status = "completed"
        db.commit()
        with pytest.raises(ValueError, match="has no failed items to retry"):
            service.create_retry_run_from_failed_items(str(no_failures.id))

        # Mixed reconcile pass:
        # - attached stopping flow with RUNNING -> untouched
        # - attached stopping flow with CRASHED -> cancelled
        # - terminal "completed" run with lingering "pending" item -> item settled to "failed"
        attached_running = service._create_run(
            source_type="manual_job_create",
            job_ids=[str(jobs[0].id)],
            initial_status="pending",
            prefect_flow_run_id="flow-still-running",
        )
        attached_running.status = "stopping"
        attached_crashed = service._create_run(
            source_type="manual_job_create",
            job_ids=[str(jobs[3].id)],
            initial_status="pending",
            prefect_flow_run_id="flow-crashed",
        )
        attached_crashed.status = "stopping"
        orphaned_terminal = service._create_run(
            source_type="manual_job_create",
            job_ids=[str(jobs[0].id)],
            initial_status="pending",
        )
        orphaned_terminal.status = "completed"
        orphaned_terminal.completed_at = utc_now_naive()
        db.commit()

        settled = service.reconcile_terminal_stopping_runs()
        assert settled == 2
        db.refresh(attached_running)
        db.refresh(attached_crashed)
        db.refresh(orphaned_terminal)
        assert attached_running.status == "stopping"
        assert attached_crashed.status == "cancelled"
        orphaned_item = service.list_run_items(str(orphaned_terminal.id))[0]
        assert orphaned_item.status == "failed"
        assert orphaned_item.error_message == "Run finished with unsettled item"
