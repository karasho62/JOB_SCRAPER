"""Tests for Job AI Enrichment stop lifecycle, zombie reconciliation, and 10,000 run limit."""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any, cast
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api.ai import (
    CreateRunRequest,
    EnrichRequest,
    MAX_PENDING_RUN_LIMIT,
    PendingSelectionRequest,
)
from app.database import Base
from app.job_intelligence.enrichment_evidence import JobEnrichmentEvidence
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.company import Company
from app.models.crawl_job import CrawlJob
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import (
    JobSourceAttributeProjection,
    SOURCE_JOB_ATTRIBUTE_TABLES,
)
from app.services.enrichment_run_service import (
    ActiveEnrichmentRunError,
    EnrichmentRunService,
)


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


class FakePrefectOrchestrator:
    def __init__(
        self,
        *,
        states: dict[str, str | None] | None = None,
        cancel_returns: bool = True,
        enabled: bool = True,
    ) -> None:
        self.enabled = enabled
        self.states = dict(states or {})
        self.cancel_returns = cancel_returns
        self.cancel_calls: list[tuple[str, str]] = []

    def get_flow_run_state_type(self, flow_run_id: str | None) -> str | None:
        if not flow_run_id or not self.enabled:
            return None
        return self.states.get(str(flow_run_id))

    def cancel_flow_run(self, flow_run_id: str | None, *, message: str = "") -> bool:
        if not flow_run_id or not self.enabled:
            return False
        self.cancel_calls.append((str(flow_run_id), message))
        return self.cancel_returns


@pytest.fixture
def sqlite_factory():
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
            ManualJobEvidence.__table__,
            SocialPostJobEvidence.__table__,
            *SOURCE_JOB_ATTRIBUTE_TABLES,
            CrawlJob.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
        ),
    )
    factory = sessionmaker(bind=engine)
    try:
        yield factory
    finally:
        engine.dispose()


def _seed_jobs(db, count: int = 3) -> list[Job]:
    prefix = uuid4().hex[:8]
    company = Company(
        company_id=f"stop-test-corp-{prefix}",
        source_site="manual",
        source_company_id=f"stop-test-corp-{prefix}",
        name="Stop Test Corp",
    )
    db.add(company)
    if db.query(AppRuntimeSettings).first() is None:
        db.add(AppRuntimeSettings(ai_enrichment_run_concurrency=2))
    db.flush()

    jobs: list[Job] = []
    for idx in range(count):
        job = Job(
            job_id=f"manual-stop-{prefix}-{idx}",
            source_site="manual",
            source_job_id=f"manual-stop-{prefix}-{idx}",
            title=f"Engineer {idx}",
            description="Python FastAPI backend engineering role",
            company_id=company.id,
        )
        db.add(job)
        db.flush()
        db.add(
            ManualJobEvidence(
                job_id=job.id,
                evidence_hash=f"{idx:064d}",
                operator_authored_fields=["title", "description"],
            )
        )
        jobs.append(job)
    db.flush()
    return jobs


def _seed_run(
    db,
    jobs: list[Job],
    *,
    run_id: str | None = None,
    status: str = "running",
    item_statuses: list[str] | None = None,
    execution_mode: str = "interactive",
    prefect_flow_run_id: str | None = None,
    provider_batch_id: str | None = None,
) -> EnrichmentRun:
    statuses = item_statuses or ["pending"] * len(jobs)
    run = EnrichmentRun(
        id=run_id or str(uuid4()),
        source_type="manual_pending",
        status=status,
        execution_mode=execution_mode,
        prefect_flow_run_id=prefect_flow_run_id,
        provider_batch_id=provider_batch_id,
        job_ids=[str(j.id) for j in jobs],
        total_items=len(jobs),
        pending_items=sum(1 for s in statuses if s == "pending"),
        completed_items=sum(1 for s in statuses if s == "completed"),
        failed_items=sum(1 for s in statuses if s == "failed"),
        cancelled_items=sum(1 for s in statuses if s == "cancelled"),
        excluded_items=sum(1 for s in statuses if s == "excluded"),
        started_at=datetime(2026, 12, 6, 5, 0, 0) if status != "pending" else None,
        current_job_title=jobs[0].title if "running" in statuses else None,
    )
    db.add(run)
    db.flush()
    for pos, (job, item_status) in enumerate(zip(jobs, statuses, strict=True)):
        db.add(
            EnrichmentRunItem(
                run_id=run.id,
                job_id=cast(Any, job.id),
                position=pos,
                status=item_status,
                started_at=datetime(2026, 12, 6, 5, 1, 0)
                if item_status != "pending"
                else None,
                completed_at=datetime(2026, 12, 6, 5, 2, 0)
                if item_status in {"completed", "failed", "cancelled", "excluded"}
                else None,
            )
        )
    db.commit()
    return run


def test_pending_run_limit_allows_10000_and_rejects_above():
    assert MAX_PENDING_RUN_LIMIT == 10000

    req = CreateRunRequest(limit=10000, all_pending_acknowledged=True)
    assert req.limit == 10000
    preview = PendingSelectionRequest(limit=10000, all_pending_acknowledged=True)
    assert preview.limit == 10000
    enrich = EnrichRequest(limit=10000, all_pending_acknowledged=True)
    assert enrich.limit == 10000

    with pytest.raises(ValidationError):
        CreateRunRequest(limit=10001, all_pending_acknowledged=True)
    with pytest.raises(ValidationError):
        PendingSelectionRequest(limit=10001, all_pending_acknowledged=True)


def test_finalize_stopping_run_cancels_lingering_running_and_pending_items(
    sqlite_factory,
):
    with sqlite_factory() as db:
        jobs = _seed_jobs(db, count=4)
        run = _seed_run(
            db,
            jobs,
            status="stopping",
            item_statuses=["completed", "failed", "running", "pending"],
        )
        service = EnrichmentRunService(db)
        finalized = service._finalize_stopping_run(run)
        db.commit()

        assert finalized.status == "cancelled"
        assert finalized.pending_items == 0
        assert finalized.completed_items == 1
        assert finalized.failed_items == 1
        assert finalized.cancelled_items == 2
        assert finalized.current_job_title is None
        assert finalized.completed_at is not None
        assert [item.status for item in service.list_run_items(run.id)] == [
            "completed",
            "failed",
            "cancelled",
            "cancelled",
        ]


def test_request_stop_is_cooperative_first_then_force_stops_and_settles_terminal_flow(
    sqlite_factory,
):
    with sqlite_factory() as db:
        jobs = _seed_jobs(db, count=3)
        run = _seed_run(
            db,
            jobs,
            status="running",
            item_statuses=["completed", "running", "pending"],
            prefect_flow_run_id="pf-interactive-1",
        )
        prefect = FakePrefectOrchestrator(
            states={"pf-interactive-1": "RUNNING"},
            cancel_returns=True,
        )
        service = EnrichmentRunService(db, prefect_orchestrator=prefect)

        # 1st stop: cooperative stop (does NOT immediately SIGTERM live worker)
        first = service.request_stop(run.id)
        db.commit()
        assert first is not None
        assert first.status == "stopping"
        assert prefect.cancel_calls == []

        # 2nd stop while Prefect flow is still RUNNING: sends cancel_flow_run
        second = service.request_stop(run.id)
        db.commit()
        assert second is not None
        assert second.status == "stopping"
        assert len(prefect.cancel_calls) == 1
        assert prefect.cancel_calls[0][0] == "pf-interactive-1"

        # Once Prefect reports CANCELLED, clicking Stop settles immediately
        prefect.states["pf-interactive-1"] = "CANCELLED"
        third = service.request_stop(run.id)
        db.commit()
        assert third is not None
        assert third.status == "cancelled"
        assert third.pending_items == 0
        assert third.completed_items == 1
        assert third.cancelled_items == 2
        assert third.current_job_title is None
        assert [item.status for item in service.list_run_items(run.id)] == [
            "completed",
            "cancelled",
            "cancelled",
        ]


@pytest.mark.parametrize("outcome", ["unreachable", "rejected", "accepted", "already_stopped", "now_stopped"])
def test_force_stop_waits_for_confirmed_exit_without_holding_a_connection(sqlite_factory, outcome):
    with sqlite_factory() as db:
        run = _seed_run(db, _seed_jobs(db, 2), status="stopping",
                        item_statuses=["running", "pending"], prefect_flow_run_id="flow")
        key = run.id
        connections = []

        class Prefect:
            cancelled = False

            def get_flow_run_state_type(self, flow_id):
                connections.append(db.in_transaction())
                if outcome == "unreachable":
                    raise TimeoutError
                if outcome == "already_stopped" or (self.cancelled and outcome == "now_stopped"):
                    return "CANCELLED"
                return "RUNNING"

            def cancel_flow_run(self, flow_id, *, message):
                connections.append(db.in_transaction())
                self.cancelled = True
                if outcome == "unreachable":
                    raise TimeoutError
                return outcome == "accepted"

        prefect = Prefect()
        service = EnrichmentRunService(db, prefect_orchestrator=prefect)
        result = service.request_stop(key)
        db.commit()
        assert connections and not any(connections)
        assert prefect.cancelled == (outcome != "already_stopped")
        if outcome in ("already_stopped", "now_stopped"):
            assert result.status == "cancelled" and result.cancelled_items == 2
        else:
            assert result.status == "stopping"
            assert [item.status for item in service.list_run_items(key)] == ["running", "pending"]
            assert service.get_active_run().id == key
            if outcome != "accepted":
                assert "unconfirmed" in result.error_message.lower()


@pytest.mark.parametrize("trigger", ["running", "stopping", "force", "slot"])
def test_late_prefect_reply_cannot_stop_a_replacement_run(sqlite_factory, trigger):
    with sqlite_factory() as db:
        status = "running" if trigger == "running" else "stopping"
        key = _seed_run(db, _seed_jobs(db, 1), status=status,
                        item_statuses=["running"], prefect_flow_run_id="flow-1").id
        connections = []

        def replace():
            with sqlite_factory.begin() as other:
                other.get(EnrichmentRun, key).prefect_flow_run_id = "flow-2"

        class Prefect:
            cancelled = False

            def get_flow_run_state_type(self, flow_id):
                connections.append(db.in_transaction())
                if trigger == "force":
                    return "CANCELLED" if self.cancelled else "RUNNING"
                replace()
                return "FAILED"

            def cancel_flow_run(self, flow_id, *, message):
                connections.append(db.in_transaction())
                self.cancelled = True
                replace()
                return False

        service = EnrichmentRunService(db, prefect_orchestrator=Prefect())
        if trigger == "slot":
            with pytest.raises(ActiveEnrichmentRunError):
                service._require_active_slot()
        else:
            service.request_stop(key)
        db.commit()
        assert connections and not any(connections)
        run = service.get_run(key)
        assert run.status == status and run.prefect_flow_run_id == "flow-2"
        assert service.list_run_items(key)[0].status == "running"


@pytest.mark.parametrize("transaction", ["implicit", "flushed", "explicit"])
def test_terminal_reconciliation_keeps_caller_transactions_intact(sqlite_factory, transaction):
    with sqlite_factory() as db:
        key = _seed_run(db, _seed_jobs(db, 1), status="stopping",
                        item_statuses=["running"], prefect_flow_run_id="flow").id
        db.commit()
        if transaction == "explicit":
            db.begin()
        run = db.get(EnrichmentRun, key)
        if transaction == "flushed":
            run.error_message = "private write"
            db.flush()
        connections = []

        class Prefect:
            def get_flow_run_state_type(self, flow_id):
                connections.append(db.in_transaction())
                return "FAILED"

        service = EnrichmentRunService(db, prefect_orchestrator=Prefect())
        assert service.reconcile_terminal_stopping_runs() == int(transaction == "implicit")
        assert connections == ([False] if transaction == "implicit" else [])
        if transaction != "implicit":
            assert db.in_transaction()
            db.rollback()
            assert run.status == "stopping" and run.error_message is None


def test_worker_cannot_claim_a_cancelled_run_from_identity_map(sqlite_factory):
    with sqlite_factory() as db:
        run = _seed_run(db, _seed_jobs(db, 1), status="pending")
        key = run.id
        assert run.status == "pending"
        with sqlite_factory.begin() as other:
            other.get(EnrichmentRun, key).status = "cancelled"
        assert EnrichmentRunService(db).claim_run(key) is None
        assert run.status == "cancelled"


def test_cancel_uses_bulk_transition_and_preserves_settled_items(sqlite_factory, monkeypatch):
    with sqlite_factory() as db:
        run = _seed_run(db, _seed_jobs(db, 6), status="stopping", prefect_flow_run_id="flow",
                        item_statuses=["completed", "failed", "excluded", "running", "pending", "cancelled"])
        service = EnrichmentRunService(db, prefect_orchestrator=FakePrefectOrchestrator(states={"flow": "FAILED"}))
        items = service.list_run_items(run.id)
        started = items[3].started_at
        monkeypatch.setattr(service, "list_run_items", lambda *_: pytest.fail("loaded the entire run"))
        result = service.request_stop(run.id)
        assert result.status == "cancelled"
        assert (result.completed_items, result.failed_items, result.excluded_items, result.cancelled_items) == (1, 1, 1, 3)
        assert [item.status for item in items] == ["completed", "failed", "excluded"] + ["cancelled"] * 3
        assert items[3].started_at == started
        assert items[4].started_at == items[4].completed_at == result.completed_at
        assert items[5].error_message is None


def test_request_stop_on_submitted_batch_run_cancels_immediately(sqlite_factory):
    with sqlite_factory() as db:
        jobs = _seed_jobs(db, count=2)
        run = _seed_run(
            db,
            jobs,
            status="running",
            item_statuses=["pending", "pending"],
            execution_mode="batch",
            prefect_flow_run_id="pf-batch-submit-1",
            provider_batch_id="msgbatch_123",
        )
        prefect = FakePrefectOrchestrator(states={"pf-batch-submit-1": "COMPLETED"})
        service = EnrichmentRunService(db, prefect_orchestrator=prefect)

        stopped = service.request_stop(run.id)
        db.commit()
        assert stopped is not None
        assert stopped.status == "cancelled"
        assert stopped.pending_items == 0
        assert stopped.cancelled_items == 2


def test_reconcile_terminal_stopping_runs_and_active_slot_unblock(sqlite_factory):
    with sqlite_factory() as db:
        jobs = _seed_jobs(db, count=3)
        dead_run = _seed_run(
            db,
            jobs[:2],
            run_id="dead-stopping-run",
            status="stopping",
            item_statuses=["running", "pending"],
            prefect_flow_run_id="pf-dead-1",
        )
        prefect = FakePrefectOrchestrator(states={"pf-dead-1": "CANCELLED"})
        service = EnrichmentRunService(db, prefect_orchestrator=prefect)

        # Calling _require_active_slot auto-settles the dead stopping run instead of raising 409
        service._require_active_slot()
        db.commit()

        refreshed = service.get_run(dead_run.id)
        assert refreshed is not None
        assert refreshed.status == "cancelled"
        assert refreshed.cancelled_items == 2
        assert refreshed.pending_items == 0

    # A stopping run whose Prefect flow is STILL RUNNING must still block the active slot
    with sqlite_factory() as db:
        jobs = _seed_jobs(db, count=2)
        live_run = _seed_run(
            db,
            jobs,
            run_id="live-stopping-run",
            status="stopping",
            item_statuses=["running", "pending"],
            prefect_flow_run_id="pf-live-1",
        )
        prefect = FakePrefectOrchestrator(states={"pf-live-1": "RUNNING"})
        service = EnrichmentRunService(db, prefect_orchestrator=prefect)

        assert service.reconcile_terminal_stopping_runs() == 0
        with pytest.raises(ActiveEnrichmentRunError) as exc_info:
            service._require_active_slot()
        assert exc_info.value.run_id == live_run.id


@pytest.mark.asyncio
async def test_execute_run_cancelled_error_finalizes_stopping_run_but_preserves_running(
    sqlite_factory,
):
    # Case 1: Stop was requested (status == 'stopping') and SIGTERM/CancelledError arrives -> finalize!
    with sqlite_factory() as db:
        jobs = _seed_jobs(db, count=2)
        run = _seed_run(
            db,
            jobs,
            run_id="sigterm-stopping-run",
            status="pending",
            item_statuses=["pending", "pending"],
        )
        run_id = run.id

    entered = asyncio.Event()

    class BlockingProvider:
        async def enrich_job_id(self, _job_id):
            entered.set()
            await asyncio.Event().wait()

    with sqlite_factory() as db:
        task = asyncio.create_task(
            EnrichmentRunService(db).execute_run(run_id, BlockingProvider())
        )
        await asyncio.wait_for(entered.wait(), timeout=2)
        # Operator clicks Stop (status -> stopping), then Prefect sends SIGTERM (task.cancel)
        with sqlite_factory() as stop_db:
            EnrichmentRunService(stop_db).request_stop(run_id)
            stop_db.commit()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    with sqlite_factory() as verify_db:
        settled = verify_db.get(EnrichmentRun, run_id)
        assert settled is not None
        assert settled.status == "cancelled"
        assert settled.pending_items == 0
        assert settled.cancelled_items == 2
        assert settled.current_job_title is None
        items = (
            verify_db.query(EnrichmentRunItem)
            .filter(EnrichmentRunItem.run_id == run_id)
            .all()
        )
        assert all(item.status == "cancelled" for item in items)

    # Case 2: CancelledError WITHOUT request_stop (status == 'running') leaves run 'running'
    with sqlite_factory() as db:
        jobs2 = _seed_jobs(db, count=1)
        run2 = _seed_run(
            db,
            jobs2,
            run_id="cancel-without-stop-run",
            status="pending",
            item_statuses=["pending"],
        )
        run2_id = run2.id

    entered2 = asyncio.Event()

    class BlockingProvider2:
        async def enrich_job_id(self, _job_id):
            entered2.set()
            await asyncio.Event().wait()

    with sqlite_factory() as db:
        task2 = asyncio.create_task(
            EnrichmentRunService(db).execute_run(run2_id, BlockingProvider2())
        )
        await asyncio.wait_for(entered2.wait(), timeout=2)
        task2.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task2

    with sqlite_factory() as verify_db:
        preserved = verify_db.get(EnrichmentRun, run2_id)
        assert preserved is not None
        assert preserved.status == "running"


def test_batch_preflight_matches_single_job_inspect(sqlite_factory):
    with sqlite_factory() as db:
        company = Company(
            company_id="batch-preflight-corp",
            source_site="jobsdb",
            source_company_id="batch-preflight-corp",
            name="Batch Preflight Corp",
        )
        db.add(company)
        db.flush()

        src_ok = Job(
            job_id="src-ok",
            source_site="jobsdb",
            source_job_id="src-ok",
            title="Source OK",
            description="Valid description",
            company_id=company.id,
        )
        src_missing = Job(
            job_id="src-missing",
            source_site="jobsdb",
            source_job_id="src-missing",
            title="Source Missing Projection",
            description="Valid description",
            company_id=company.id,
        )
        manual_ok = Job(
            job_id="manual-ok",
            source_site="manual",
            source_job_id="manual-ok",
            title="Manual OK",
            description="Has desc",
            company_id=company.id,
        )
        manual_no_desc = Job(
            job_id="manual-no-desc",
            source_site="manual",
            source_job_id="manual-no-desc",
            title="Manual No Desc",
            description="   ",
            company_id=company.id,
        )
        manual_missing = Job(
            job_id="manual-missing",
            source_site="manual",
            source_job_id="manual-missing",
            title="Manual Missing",
            description="Has desc",
            company_id=company.id,
        )
        db.add_all([src_ok, src_missing, manual_ok, manual_no_desc, manual_missing])
        db.flush()

        db.add(
            JobSourceAttributeProjection(
                job_id=src_ok.id,
                source_site="jobsdb",
                evidence_hash="a" * 64,
            )
        )
        db.add(
            ManualJobEvidence(
                job_id=manual_ok.id,
                evidence_hash="b" * 64,
                operator_authored_fields=["title", "description"],
            )
        )
        db.add(
            ManualJobEvidence(
                job_id=manual_no_desc.id,
                evidence_hash="c" * 64,
                operator_authored_fields=["title"],
            )
        )
        db.commit()

        jobs = [src_ok, src_missing, manual_ok, manual_no_desc, manual_missing]
        evidence = JobEnrichmentEvidence(db)
        batch = evidence.inspect_support_batch(jobs)
        for job in jobs:
            single = evidence.inspect(job)
            assert batch[job.id] == (single.supported, single.reason)


@pytest.mark.asyncio
async def test_job_claim_is_not_committed_before_runtime_settings_are_available(
    sqlite_factory, monkeypatch
):
    with sqlite_factory() as db:
        key = _seed_run(db, _seed_jobs(db, 1), status="pending").id
        service = EnrichmentRunService(db)

        def unavailable():
            raise RuntimeError("cannot read job settings")

        monkeypatch.setattr(service, "_resolve_run_concurrency", unavailable)
        with pytest.raises(RuntimeError, match="cannot read job settings"):
            await service.execute_run(key)
        assert not db.in_transaction()
    with sqlite_factory() as db:
        run = db.get(EnrichmentRun, key)
        assert run.status == "pending" and run.started_at is None
        assert EnrichmentRunService(db).claim_run(key) is not None


@pytest.mark.asyncio
@pytest.mark.parametrize("fatal", [True, False])
async def test_provider_exception_does_not_persist_body_and_429_still_throttles(
    sqlite_factory, monkeypatch, fatal
):
    from app.services.enrichment_run_service import AdaptiveConcurrencyController

    class Provider:
        async def enrich_job_id(self, _job_id):
            error = RuntimeError("429 rate limit for private-test-job with private-api-key")
            error.abort_run = fatal
            raise error

    throttles = []
    monkeypatch.setattr(
        AdaptiveConcurrencyController, "record_transient_failure",
        lambda _self: throttles.append(True),
    )
    with sqlite_factory() as db:
        key = _seed_run(db, _seed_jobs(db, 1), status="pending").id
        service = EnrichmentRunService(db)
        if fatal:
            with pytest.raises(RuntimeError):
                await service.execute_run(key, Provider())
        else:
            await service.execute_run(key, Provider())
            assert throttles == [True]
    with sqlite_factory() as db:
        run = db.get(EnrichmentRun, key)
        assert run.failed_items == 1
        item = db.query(EnrichmentRunItem).filter_by(run_id=key).one()
        assert "RuntimeError" in item.error_message
        assert "private" not in f"{run.error_message} {item.error_message}"


@pytest.mark.asyncio
async def test_job_format_error_never_reintroduces_model_response_outside_output(
    sqlite_factory, caplog, monkeypatch
):
    from app.ai.llm_client import LLMResponseFormatError
    from app.services.ai_enrichment_service import AIEnrichmentService

    def malformed(*_args):
        raise LLMResponseFormatError(
            provider_name="fixture", extracted_text="echoed-private-value",
            raw_response='{"response":{"output":[],"instructions":"echoed-private-value"},'
                         '"metadata":{"request":"echoed-private-value"}}',
        )

    with sqlite_factory() as db:
        job = _seed_jobs(db, 1)[0]
        db.commit()
        service = AIEnrichmentService()
        monkeypatch.setattr(service, "_prepare_job", malformed)
        result = await service.enrich_job(job, db)
    assert result["status"] == "error" and "body_sha256=" in result["error"]
    assert "echoed-private-value" not in caplog.text + result["error"]


@pytest.mark.asyncio
async def test_open_provider_circuit_drains_sibling_publications_without_starting_more(sqlite_factory, monkeypatch):
    from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer

    second_entered = asyncio.Event()
    calls = []
    indexed = []

    class Provider:
        async def enrich_job_id(self, job_id):
            calls.append(job_id)
            if len(calls) == 1:
                await asyncio.wait_for(second_entered.wait(), 3)
                fault = RuntimeError("private response")
                fault.abort_run = True
                raise fault
            second_entered.set()
            await asyncio.sleep(0.06)
            return {"status": "success"}

    with sqlite_factory() as db:
        key = _seed_run(db, _seed_jobs(db, 12), status="pending").id
        service = EnrichmentRunService(db)
        monkeypatch.setattr(service, "_resolve_run_concurrency", lambda: 2)
        buffer = BatchedMeilisearchSyncBuffer(
            batch_size=50, manages_own_session=True, sync_fn=lambda _, batch: indexed.extend(batch),
        )
        with pytest.raises(RuntimeError, match="private response"):
            await service.execute_run(key, Provider(), meilisearch_sync_buffer=buffer)
    with sqlite_factory() as db:
        run = db.get(EnrichmentRun, key)
        assert len(calls) == 2 and indexed == [calls[1]]
        assert run.completed_items == 1 and run.failed_items == 11 and run.pending_items == 0
        assert "private" not in run.error_message
        items = db.query(EnrichmentRunItem).filter_by(run_id=key).all()
        assert sum(item.attempt_count for item in items) == 2
        assert [item.job_id for item in items if item.status == "completed"] == [calls[1]]


@pytest.mark.asyncio
async def test_fatal_custom_provider_releases_an_unresponsive_peer(sqlite_factory, monkeypatch):
    from app.services import enrichment_run_service as runs

    monkeypatch.setattr(runs, "EXTERNAL_ABORT_GRACE_SECONDS", 0.02)
    entered = asyncio.Event()
    calls, cleaned = [], []

    class Provider:
        async def enrich_job_id(self, job_id):
            calls.append(job_id)
            if len(calls) == 1:
                await entered.wait()
                failure = RuntimeError("fatal custom provider")
                failure.abort_run = True
                raise failure
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                cleaned.append(job_id)

    with sqlite_factory() as db:
        key = _seed_run(db, _seed_jobs(db, 4), status="pending").id
        service = EnrichmentRunService(db)
        monkeypatch.setattr(service, "_resolve_run_concurrency", lambda: 2)
        with pytest.raises(RuntimeError, match="fatal custom provider"):
            async with asyncio.timeout(3):
                await service.execute_run(key, Provider())
        assert len(calls) == 2 and cleaned == calls[1:]
    with sqlite_factory() as db:
        run = db.get(EnrichmentRun, key)
        assert run.status == "failed" and run.failed_items == 4 and run.pending_items == 0
        items = db.query(EnrichmentRunItem).filter_by(run_id=key).all()
        assert sum(item.attempt_count for item in items) == 2
        assert all("fatal custom provider" not in (item.error_message or "") for item in items)
