"""Real PostgreSQL run phase dispatch, serialized Session and sibling drainage."""

import asyncio
import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, Lock, get_ident

from fastapi import FastAPI
import httpx
import pytest
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import ai, companies
from app.database import Base
from app.models import Company, Job
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.company_enrichment_run import CompanyEnrichmentRun, CompanyEnrichmentRunItem
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.manual_job import ManualJobEvidence
from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.enrichment_run_service import EnrichmentRunService
from app.utils.async_work import run_sync_step
from app.workflows.prefect_runtime import PrefectOrchestrator, PrefectTriggerResult

pytestmark = pytest.mark.integration


PHASES = ["claim", "preflight", "start", "finish", "final"]


@pytest.fixture
def database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("AI run dispatch requires a dedicated *_test database")
    engine = create_engine(database_url)
    assert not inspect(engine).get_table_names(), "Requires empty owned schema"
    with engine.begin() as db:
        db.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        db.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    identities = []
    with factory() as db:
        company = Company(company_id="run-owner", source_site="manual", source_company_id="run-owner", name="Run Owner")
        db.add_all([company, AppRuntimeSettings(ai_enrichment_run_concurrency=2)])
        db.flush()
        for index in range(3):
            job = Job(job_id=f"run-owner-{index}", source_site="manual", source_job_id=f"run-owner-{index}",
                      title=f"Run Role {index}", description="Python platform", company_id=company.id)
            db.add(job)
            db.flush()
            identities.append(job.id)
            db.add(ManualJobEvidence(job_id=job.id, evidence_hash=str(index + 1) * 64,
                                    operator_authored_fields=["title", "description"]))
        run = EnrichmentRunService(db)._create_run("manual_filtered", [str(identity) for identity in identities])
        run_id = run.id
        db.commit()
    try:
        yield engine, factory, identities, run_id
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.mark.parametrize("company", [False, True])
@pytest.mark.parametrize("race", ["quick_worker", "replaced", "offline"])
def test_dispatch_uses_committed_items_and_keeps_the_current_owner(database, company, race):
    engine, factory, identities, old_id = database
    model = CompanyEnrichmentRun if company else EnrichmentRun
    item_model = CompanyEnrichmentRunItem if company else EnrichmentRunItem
    calls = []

    class Prefect:
        def trigger(self, run_id, *, execution_mode):
            calls.append((run_id, execution_mode))
            assert engine.pool.checkedout() == 0
            with factory.begin() as worker:
                run = worker.get(model, run_id)
                assert run.status == "pending" and run.prefect_flow_run_id is None
                assert worker.query(item_model).filter_by(run_id=run_id).count() == 1
                if race == "offline":
                    return PrefectTriggerResult(triggered=False)
                if race == "quick_worker":
                    run.status = "completed"
                    run.completed_items = 1
                else:
                    run.prefect_flow_run_id = "other"
                return PrefectTriggerResult(triggered=True, flow_run_id="requested")

        trigger_job_enrichment_flow = trigger_company_enrichment_flow = trigger

    with factory() as db:
        if company:
            service = CompanyEnrichmentRunService(db, prefect_orchestrator=Prefect())
            run = service.create_pending_run(requested_limit=1, execution_mode="batch")
            db.commit()
            key = run.id
            result = service.dispatch_run_to_prefect(key)
        else:
            db.get(EnrichmentRun, old_id).status = "completed"
            service = EnrichmentRunService(db, prefect_orchestrator=Prefect())
            run = service._create_run("manual_filtered", [str(identities[0])], execution_mode="batch")
            key = run.id
            result = ai._publish_run_request(db, service=service, run_id=key)
        assert bool(result) == (race == "quick_worker")
        assert calls == [(key, "batch")]
    with factory() as db:
        run = db.get(model, key)
        assert run.prefect_flow_run_id == {"offline": None, "quick_worker": "requested", "replaced": "other"}[race]
        assert run.status == ("completed" if race == "quick_worker" else "pending")
        if race != "offline":
            if company:
                assert not CompanyEnrichmentRunService(db, prefect_orchestrator=Prefect()).dispatch_run_to_prefect(key)
            else:
                assert not EnrichmentRunService(db, prefect_orchestrator=Prefect()).request_run_execution(key)
            assert len(calls) == 1


@pytest.mark.parametrize("outcome", ["commit", "rollback", "savepoint_rollback", "reverted"])
def test_promoted_run_waits_for_outer_commit(database, outcome):
    engine, factory, _, run_id = database
    with factory.begin() as setup:
        setup.get(EnrichmentRun, run_id).status = "waiting"
    calls = []

    class Prefect:
        def trigger_job_enrichment_flow(self, key, *, execution_mode):
            calls.append((key, engine.pool.checkedout()))
            with factory() as worker:
                assert worker.get(EnrichmentRun, key).status == "pending"
            return PrefectTriggerResult(triggered=True, flow_run_id="promoted")

    with factory() as db:
        service = EnrichmentRunService(db, prefect_orchestrator=Prefect())
        savepoint = db.begin_nested()
        run = service.promote_next_ready_waiting_run()
        assert run.id == run_id
        assert not calls
        if outcome == "savepoint_rollback":
            savepoint.rollback()
        else:
            assert service.request_run_execution(run_id)
            savepoint.commit()
        assert not calls
        if outcome == "rollback":
            db.rollback()
        else:
            if outcome == "reverted":
                run.status = "cancelled"
            db.commit()
        db.commit()
    with factory() as db:
        assert calls == ([(run_id, 0)] if outcome == "commit" else [])
        assert db.get(EnrichmentRun, run_id).prefect_flow_run_id == ("promoted" if calls else None)


@pytest.mark.parametrize("committed", [False, True])
def test_cancel_unclaimed_flow_only_after_committing_cancellation(database, committed):
    engine, factory, _, run_id = database
    with factory.begin() as db:
        db.get(EnrichmentRun, run_id).prefect_flow_run_id = "scheduled"
    calls = []

    class Prefect:
        def cancel_flow_run(self, flow_id, *, message):
            calls.append((flow_id, engine.pool.checkedout()))
            with factory() as db:
                assert db.get(EnrichmentRun, run_id).status == "cancelled"
            return True

    with factory() as db:
        result = EnrichmentRunService(db, prefect_orchestrator=Prefect()).request_stop(run_id)
        assert result.status == "cancelled" and not calls
        db.commit() if committed else db.rollback()
        db.commit()
    assert calls == ([("scheduled", 0)] if committed else [])


def test_concurrent_company_launch_freezes_only_one_run(database, monkeypatch):
    _engine, factory, _, _run = database
    start = Barrier(2)
    triggers = []
    monkeypatch.setattr(companies, "ensure_profile_runtime_ready", lambda _scope: None)

    def trigger(self, run_id, *, execution_mode):
        triggers.append(run_id)
        return PrefectTriggerResult(triggered=True, flow_run_id="accepted")

    monkeypatch.setattr(PrefectOrchestrator, "trigger_company_enrichment_flow", trigger)

    def launch():
        with factory() as db:
            start.wait(timeout=3)
            return companies.create_company_enrichment_run(
                companies.CompanyEnrichmentRunRequest(requested_limit=1, web_search_enabled=False), db=db,
            )["id"]

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = [executor.submit(launch) for _ in range(2)]
        first, second = (result.result(timeout=5) for result in results)
    assert first == second and triggers == [first]
    with factory() as db:
        assert db.query(CompanyEnrichmentRun).count() == db.query(CompanyEnrichmentRunItem).count() == 1


class Successful:
    def __init__(self):
        self.calls = []

    async def enrich_job_id(self, identity):
        self.calls.append((identity, get_ident()))
        await asyncio.sleep(0)
        return {"status": "success", "job_id": str(identity)}


def matches(phase, statement, parameters):
    sql = statement.lower().lstrip()
    if phase == "claim":
        return sql.startswith("select") and "from enrichment_runs" in sql and "for update" in sql
    if phase == "preflight":
        return sql.startswith("select") and "from manual_job_evidence" in sql
    if phase in {"start", "finish"}:
        return sql.startswith("update enrichment_run_items ") and parameters.get("status") == ("running" if phase == "start" else "completed")
    return sql.startswith("update enrichment_runs ") and parameters.get("status") == "completed"


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", PHASES)
async def test_actual_run_sql_leaves_loop_available(database, phase):
    engine, factory, identities, run_id = database
    entered, release, expired = Event(), Event(), Event()
    threads = []
    loop_thread = get_ident()
    provider = Successful()

    def hold(_connection, _cursor, statement, parameters, _context, _many):
        if not entered.is_set() and matches(phase, statement, parameters):
            threads.append(get_ident())
            entered.set()
            if not release.wait(5.0):
                expired.set()

    app = FastAPI()

    @app.get("/ping")
    async def ping():
        return {"thread": get_ident()}

    event.listen(engine, "before_cursor_execute", hold)
    with factory() as db:
        pending = asyncio.create_task(EnrichmentRunService(db).execute_run(run_id, provider))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
            try:
                assert await asyncio.to_thread(entered.wait, 5.0)
                assert (await client.get("/ping")).json() == {"thread": loop_thread}
                assert not expired.is_set(), "Run SQL blocked async loop until hold expiry"
                assert threads[0] != loop_thread and not pending.done()
            finally:
                release.set()
                await pending
                event.remove(engine, "before_cursor_execute", hold)
    assert {identity for identity, _thread in provider.calls} == set(identities)
    assert {thread for _identity, thread in provider.calls} == {loop_thread}
    with factory() as db:
        run = db.get(EnrichmentRun, run_id)
        assert (run.status, run.completed_items, run.pending_items, run.failed_items) == ("completed", 3, 0, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", PHASES)
async def test_cancelled_run_sql_drains_before_owner_close(database, phase):
    engine, factory, _identities, run_id = database
    entered, release, expired = Event(), Event(), Event()
    threads, order = [], []
    loop_thread = get_ident()
    provider = Successful()

    def hold(_connection, _cursor, statement, parameters, _context, _many):
        if not entered.is_set() and matches(phase, statement, parameters):
            threads.append(get_ident())
            entered.set()
            if not release.wait(2):
                expired.set()
            order.append("sql-released")

    db = factory()

    async def owned():
        try:
            await EnrichmentRunService(db).execute_run(run_id, provider)
        finally:
            order.append("owner-close")
            await run_sync_step(db.close)

    event.listen(engine, "before_cursor_execute", hold)
    pending = asyncio.create_task(owned())
    try:
        assert await asyncio.to_thread(entered.wait, 2)
        assert not expired.is_set() and threads[0] != loop_thread
        pending.cancel()
        await asyncio.sleep(0.02)
        pending.cancel()
        await asyncio.sleep(0.02)
        assert not pending.done() and "owner-close" not in order
    finally:
        release.set()
        try:
            await pending
        except asyncio.CancelledError:
            pass
        event.remove(engine, "before_cursor_execute", hold)
    assert pending.cancelled() and order.index("sql-released") < order.index("owner-close")
    with factory() as persisted:
        run = persisted.get(EnrichmentRun, run_id)
        if phase in {"claim", "preflight", "start"}:
            assert run.completed_items == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["fatal", "cancel"])
async def test_all_siblings_finish_before_failure_or_owner_close(database, monkeypatch, failure):
    _engine, factory, _identities, run_id = database
    both, cleanup_release = asyncio.Event(), asyncio.Event()
    cleanup_entered = asyncio.Event()
    order, calls, tasks = [], [], []

    class Fatal(RuntimeError):
        abort_run = True

    class Provider:
        async def enrich_job_id(self, identity):
            calls.append(identity)
            tasks.append(asyncio.current_task())
            index = len(calls)
            if index == 2:
                both.set()
            try:
                await both.wait()
                if failure == "fatal" and index == 1:
                    raise Fatal("Owned fatal provider failure")
                await asyncio.Event().wait()
            finally:
                if index == 2:
                    cleanup_entered.set()
                    await cleanup_release.wait()
                    order.append("sibling-cleaned")

    db = factory()
    service = EnrichmentRunService(db)
    original = service.mark_run_failed

    def failed(*args, **kwargs):
        order.append("mark-failed")
        return original(*args, **kwargs)

    monkeypatch.setattr(service, "mark_run_failed", failed)

    async def owner():
        try:
            await service.execute_run(run_id, Provider())
        finally:
            order.append("owner-close")
            await run_sync_step(db.close)

    pending = asyncio.create_task(owner())
    try:
        await asyncio.wait_for(both.wait(), 2)
        if failure == "cancel":
            pending.cancel()
        await asyncio.wait_for(cleanup_entered.wait(), 1)
        await asyncio.sleep(0.02)
        if failure == "cancel":
            pending.cancel()
            await asyncio.sleep(0.02)
        assert not pending.done() and "mark-failed" not in order and "owner-close" not in order
    finally:
        cleanup_release.set()
        try:
            await pending
        except (Fatal, asyncio.CancelledError):
            pass
        # Old gather behavior leaves a sibling running; test cleanup owns it too.
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    assert order.index("sibling-cleaned") < order.index("owner-close")
    if failure == "fatal":
        assert order.index("sibling-cleaned") < order.index("mark-failed")
    else:
        assert pending.cancelled() and "mark-failed" not in order
        with factory() as db:
            assert db.get(EnrichmentRun, run_id).status == "running"


@pytest.mark.asyncio
async def test_parallel_providers_and_serial_run_sql(database):
    engine, factory, identities, run_id = database
    both, release = asyncio.Event(), asyncio.Event()
    calls, active, overlapped, sql_threads = [], [0], [], []
    lock = Lock()
    loop_thread = get_ident()

    class Provider:
        async def enrich_job_id(self, identity):
            calls.append(identity)
            if len(calls) == 2:
                both.set()
            await release.wait()
            return {"status": "success"}

    def before(_connection, _cursor, _statement, _parameters, _context, _many):
        with lock:
            active[0] += 1
            overlapped.append(active[0])
            sql_threads.append(get_ident())

    def after(*_args):
        with lock:
            active[0] -= 1

    with factory() as db:
        event.listen(engine, "before_cursor_execute", before)
        event.listen(engine, "after_cursor_execute", after)
        pending = asyncio.create_task(EnrichmentRunService(db).execute_run(run_id, Provider()))
        try:
            await asyncio.wait_for(both.wait(), 2)
            assert len(calls) == 2 and not pending.done()
        finally:
            release.set()
            await pending
            event.remove(engine, "before_cursor_execute", before)
            event.remove(engine, "after_cursor_execute", after)
    assert set(calls) == set(identities) and max(overlapped) == 1
    assert sql_threads and loop_thread not in sql_threads


@pytest.mark.asyncio
async def test_cooperative_stop_finishes_inflight_and_cancels_pending(database):
    _engine, factory, _identities, run_id = database
    both, release = asyncio.Event(), asyncio.Event()
    calls = []

    class Provider:
        async def enrich_job_id(self, identity):
            calls.append(identity)
            if len(calls) == 2:
                both.set()
            await release.wait()
            return {"status": "success"}

    def stop():
        with factory() as db:
            EnrichmentRunService(db).request_stop(run_id)
            db.commit()

    with factory() as db:
        pending = asyncio.create_task(EnrichmentRunService(db).execute_run(run_id, Provider()))
        try:
            await asyncio.wait_for(both.wait(), 2)
            await asyncio.to_thread(stop)
        finally:
            release.set()
            await pending
    with factory() as db:
        run = db.get(EnrichmentRun, run_id)
        assert (run.status, run.completed_items, run.cancelled_items, run.pending_items) == ("cancelled", 2, 1, 0)
        assert len(calls) == 2


@pytest.mark.asyncio
async def test_failure_exclusion_and_failed_only_retry_keep_counts(database):
    _engine, factory, identities, run_id = database
    with factory() as db:
        db.delete(db.get(ManualJobEvidence, identities[2]))
        db.commit()

    class Provider:
        async def enrich_job_id(self, identity):
            return {"status": "error", "error": "Owned item failure", "error_code": "owned_failure"} if identity == identities[1] else {"status": "success"}

    with factory() as db:
        await EnrichmentRunService(db).execute_run(run_id, Provider())
    with factory() as db:
        run = db.get(EnrichmentRun, run_id)
        assert (run.status, run.completed_items, run.failed_items, run.excluded_items) == ("completed_with_failures", 1, 1, 1)
        retry = EnrichmentRunService(db).create_retry_run_from_failed_items(run_id)
        retry_id = retry.id
        assert retry.job_ids == [str(identities[1])]
        db.commit()
    with factory() as db:
        await EnrichmentRunService(db).execute_run(retry_id, Successful())
    with factory() as db:
        assert db.get(EnrichmentRun, retry_id).status == "completed"
        assert db.query(EnrichmentRunItem).filter_by(run_id=run_id, status="failed").one().error_code == "owned_failure"

@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["fatal", "finish", "finalize"])
async def test_committed_jobs_flushed_after_aborted_run(database, monkeypatch, failure):
    engine, factory, identities, run_id = database
    entered, release = Event(), Event()
    synced, calls = [], []

    class Fatal(RuntimeError):
        abort_run = True

    class Provider:
        async def enrich_job_id(self, identity):
            if failure == "fatal" and calls:
                raise Fatal("upstream unavailable")
            calls.append(identity)
            return {"status": "success"}

    def hold(_connection, _cursor, statement, parameters, _context, _many):
        if failure != "fatal" and matches(failure, statement, parameters):
            entered.set()
            assert release.wait(5)

    buffer = BatchedMeilisearchSyncBuffer(
        batch_size=50,
        sync_fn=lambda _db, ids: synced.append((list(ids), engine.pool.checkedout())),
        manages_own_session=True,
    )
    with factory() as db:
        service = EnrichmentRunService(db)
        monkeypatch.setattr(service, "_resolve_run_concurrency", lambda: 1)
        event.listen(engine, "before_cursor_execute", hold)
        pending = asyncio.create_task(service.execute_run(
            run_id, Provider(), meilisearch_sync_buffer=buffer,
        ))
        try:
            if failure != "fatal":
                assert await asyncio.to_thread(entered.wait, 5)
                pending.cancel()
                await asyncio.sleep(0)
                release.set()
            with pytest.raises(Fatal if failure == "fatal" else asyncio.CancelledError):
                await pending
        finally:
            release.set()
            event.remove(engine, "before_cursor_execute", hold)
        assert not db.in_transaction()
    assert calls == (identities if failure == "finalize" else identities[:1])
    assert synced == [(calls, 0)]
    with factory() as db:
        completed = db.query(EnrichmentRunItem).filter_by(run_id=run_id, status="completed").count()
        assert completed == len(calls)
