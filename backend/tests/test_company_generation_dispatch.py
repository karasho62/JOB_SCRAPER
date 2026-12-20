"""Actual PostgreSQL responsiveness and ownership for Company generation."""

import asyncio
import os
from threading import Event, Lock, get_ident
from uuid import UUID

from fastapi import FastAPI
import httpx
import pytest
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import companies as companies_api
from app.database import Base, get_db
from app.models import Company, CompanyEnrichmentRun, CompanyEnrichmentRunItem
from app.models.app_runtime_settings import AppRuntimeSettings
from app.services import company_enrichment_service
from app.services.company_enrichment_service import CompanyEnrichmentService
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService

pytestmark = pytest.mark.integration


@pytest.fixture
def database(monkeypatch):
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Company dispatch requires a dedicated *_test database")
    engine = create_engine(database_url)
    assert not inspect(engine).get_table_names(), "Requires an empty owned schema"
    with engine.begin() as connection:
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    monkeypatch.setattr(company_enrichment_service, "SessionLocal", factory)
    monkeypatch.setattr(companies_api, "ensure_profile_runtime_ready", lambda _scope: None)
    with factory() as db:
        company = Company(company_id="dispatch", source_site="manual",
                          source_company_id="dispatch", name="Dispatch Company")
        db.add_all([company, AppRuntimeSettings(company_ai_enrichment_run_concurrency=2)])
        db.commit()
        identity = str(company.id)

    class LLM:
        async def generate(self, _prompt, **options):
            assert get_ident() == loop_thread[0]
            assert options == {"web_search": False}
            return "A factual generated Company description."

    loop_thread = [None]
    monkeypatch.setattr(company_enrichment_service, "get_llm_client", lambda _scope: LLM())
    app = FastAPI()
    app.include_router(companies_api.router, prefix="/api")

    def dependency():
        with factory() as db:
            yield db

    app.dependency_overrides[get_db] = dependency

    @app.get("/api/test/ping")
    async def ping():
        return {"thread": get_ident()}

    try:
        yield engine, factory, app, identity, loop_thread
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def matches_phase(phase, statement, parameters):
    sql = statement.lower().lstrip()
    if phase == "claim":
        return sql.startswith("select") and "for update" in sql
    if phase == "prompt":
        return sql.startswith("select") and "from jobs" in sql
    if phase == "publish":
        return sql.startswith("update companies ")
    if phase in {"start", "finish"}:
        return (sql.startswith("update company_enrichment_run_items ")
                and parameters.get("status") == ("running" if phase == "start" else "completed"))
    return (sql.startswith("update company_enrichment_runs ")
            and parameters.get("status") == "completed")


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["claim", "prompt", "publish", "start", "finish", "final"])
async def test_actual_company_run_sql_leaves_loop_and_reads_available(database, phase):
    engine, factory, app, identity, loop_thread = database
    loop_thread[0] = get_ident()
    with factory() as db:
        run = CompanyEnrichmentRunService(db).create_pending_run(requested_limit=1)
        db.commit()
        run_id = run.id
    entered, release, expired = Event(), Event(), Event()
    threads = []

    def hold(_connection, _cursor, statement, parameters, _context, _many):
        if not entered.is_set() and matches_phase(phase, statement, parameters):
            threads.append(get_ident())
            entered.set()
            if not release.wait(5.0):
                expired.set()

    async def _run_company_flow():
        db = factory()
        try:
            await CompanyEnrichmentRunService(db).execute_run(run_id)
        finally:
            db.close()

    event.listen(engine, "before_cursor_execute", hold)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        pending = asyncio.create_task(_run_company_flow())
        try:
            assert await asyncio.to_thread(entered.wait, 5.0), phase
            assert (await client.get("/api/test/ping")).json() == {"thread": loop_thread[0]}
            listing = await client.get("/api/companies", params={"status": "all"})
            assert listing.status_code == 200 and listing.json()["total"] == 1
            assert not expired.is_set(), "Company SQL blocked the loop until hold expiry"
            assert threads == [threads[0]] and threads[0] != loop_thread[0]
            assert not pending.done()
        finally:
            release.set()
            await pending
            event.remove(engine, "before_cursor_execute", hold)
        saved = (await client.get(f"/api/companies/{identity}")).json()
        assert saved["ai_description"] == "A factual generated Company description."
        assert saved["ai_description_updated_at"] is not None
        result = (await client.get(f"/api/companies/enrichment-runs/{run_id}")).json()
        assert result["status"] == "completed"
        assert (result["completed_items"], result["failed_items"], result["pending_items"]) == (1, 0, 0)
        with factory() as db:
            assert db.get(Company, UUID(identity)).ai_description == saved["ai_description"]


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["claim", "prompt", "publish", "start", "finish", "final"])
async def test_cancel_drains_complete_sql_phase_before_session_close(database, monkeypatch, phase):
    engine, factory, _app, _identity, loop_thread = database
    loop_thread[0] = get_ident()
    with factory() as db:
        run = CompanyEnrichmentRunService(db).create_pending_run(requested_limit=1)
        db.commit()
        run_id = run.id
    entered, release, finished = Event(), Event(), Event()
    held_session = [None]
    order = []
    session_type = factory.class_
    original_close = session_type.close

    def began(session, _transaction, connection):
        connection.info["dispatch_session"] = id(session)

    def hold(connection, _cursor, statement, parameters, _context, _many):
        if not entered.is_set() and matches_phase(phase, statement, parameters):
            assert get_ident() != loop_thread[0]
            held_session[0] = connection.info["dispatch_session"]
            order.append("sql-entered")
            entered.set()
            assert release.wait(3), "Owned SQL hold expired"

    def close(session):
        if id(session) == held_session[0]:
            assert finished.is_set(), "Session closed before complete worker phase"
            order.append("close")
        return original_close(session)

    cls, method = {
        "claim": (CompanyEnrichmentRunService, "_prepare_execution"),
        "start": (CompanyEnrichmentRunService, "_update_item_started"),
        "finish": (CompanyEnrichmentRunService, "_update_item_finished"),
        "final": (CompanyEnrichmentRunService, "_finalize_execution"),
        "prompt": (CompanyEnrichmentService, "_prepare_company_profile_input"),
        "publish": (CompanyEnrichmentService, "_publish_description"),
    }[phase]
    original = getattr(cls, method)

    def complete(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        session = self.db if isinstance(self, CompanyEnrichmentRunService) else args[1]
        if id(session) == held_session[0]:
            order.append("phase-finished")
            finished.set()
        return result

    monkeypatch.setattr(cls, method, complete)
    monkeypatch.setattr(session_type, "close", close)
    async def _run_company_flow():
        db = factory()
        try:
            await CompanyEnrichmentRunService(db).execute_run(run_id)
        finally:
            db.close()

    event.listen(session_type, "after_begin", began)
    event.listen(engine, "before_cursor_execute", hold)
    pending = asyncio.create_task(_run_company_flow())
    try:
        assert await asyncio.to_thread(entered.wait, 2)
        pending.cancel()
        await asyncio.sleep(0.02)
        pending.cancel()
        await asyncio.sleep(0.02)
        assert not pending.done() and not finished.is_set()
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await pending
        event.remove(engine, "before_cursor_execute", hold)
        event.remove(session_type, "after_begin", began)
    assert order == ["sql-entered", "phase-finished", "close"]
    with factory() as db:
        item = db.query(CompanyEnrichmentRunItem).filter_by(run_id=run_id).one()
        if phase in {"claim", "prompt", "start"}:
            assert item.status != "completed"
        else:
            # A cancelled caller still drains an in-progress write. The
            # profile and its run item now have one commit boundary.
            assert item.status == "completed"
            assert db.get(Company, item.company_id).ai_description == "A factual generated Company description."
        assert db.get(CompanyEnrichmentRun, run_id).status == ("completed" if phase == "final" else "running")


@pytest.mark.asyncio
async def test_parallel_providers_keep_run_session_sql_sequential(database, monkeypatch):
    engine, factory, _app, _identity, loop_thread = database
    loop_thread[0] = get_ident()
    with factory() as db:
        db.add(Company(company_id="second", source_site="manual", source_company_id="second", name="Second"))
        db.commit()
        run = CompanyEnrichmentRunService(db).create_pending_run(requested_limit=2)
        db.commit()
        run_id = run.id
    both_started = asyncio.Event()
    provider_release = asyncio.Event()
    calls, canceled = [], []

    class LLM:
        async def generate(self, prompt, **_options):
            assert get_ident() == loop_thread[0]
            calls.append(prompt)
            if len(calls) == 2:
                both_started.set()
            try:
                await provider_release.wait()
            except asyncio.CancelledError:
                canceled.append(prompt)
                raise
            return "A concurrently generated Company description."

    monkeypatch.setattr(company_enrichment_service, "get_llm_client", lambda _scope: LLM())
    run_session = factory()
    active, threads = set(), set()
    lock = Lock()

    def before(connection, _cursor, _statement, _params, _context, _many):
        if connection.info.get("dispatch_session") == id(run_session):
            with lock:
                assert not active, "Run Session SQL overlaps between workers"
                active.add(get_ident())
                threads.add(get_ident())

    def after(connection, _cursor, _statement, _params, _context, _many):
        if connection.info.get("dispatch_session") == id(run_session):
            with lock:
                active.remove(get_ident())

    def began(session, _transaction, connection):
        connection.info["dispatch_session"] = id(session)

    event.listen(factory.class_, "after_begin", began)
    event.listen(engine, "before_cursor_execute", before)
    event.listen(engine, "after_cursor_execute", after)
    pending = asyncio.create_task(CompanyEnrichmentRunService(run_session).execute_run(run_id))
    try:
        await asyncio.wait_for(both_started.wait(), 2)
        assert not pending.done() and len(calls) == 2
        assert threads and loop_thread[0] not in threads and not active
    finally:
        provider_release.set()
        result = await pending
        event.remove(engine, "before_cursor_execute", before)
        event.remove(engine, "after_cursor_execute", after)
        event.remove(factory.class_, "after_begin", began)
        run_session.close()
    assert result.status == "completed" and result.completed_items == 2
    assert not canceled


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["cancel", "transition"])
async def test_run_drains_sibling_providers_before_teardown(database, monkeypatch, failure):
    _engine, factory, _app, _identity, loop_thread = database
    loop_thread[0] = get_ident()
    with factory() as db:
        db.add(Company(company_id="sibling", source_site="manual", source_company_id="sibling", name="Sibling"))
        db.commit()
        run = CompanyEnrichmentRunService(db).create_pending_run(requested_limit=2)
        db.commit()
        run_id = run.id
    both = asyncio.Event()
    release_first = asyncio.Event()
    calls, exited = [], []

    class LLM:
        async def generate(self, _prompt, **_options):
            index = len(calls)
            calls.append(index)
            if len(calls) == 2:
                both.set()
            try:
                if index == 0:
                    await release_first.wait()
                    return "A saved first Company description."
                await asyncio.Event().wait()
            finally:
                exited.append(index)

    monkeypatch.setattr(company_enrichment_service, "get_llm_client", lambda _scope: LLM())
    if failure == "transition":
        def failed_transition(*_args, **_kwargs):
            raise RuntimeError("controlled failed transition")
        monkeypatch.setattr(CompanyEnrichmentRunService, "_update_item_finished", failed_transition)
    original_close = factory.class_.close

    def close(session):
        # Default item Sessions also close; the wrapper run Session closes last.
        if session is owned[0]:
            assert sorted(exited) == [0, 1]
        return original_close(session)

    async def _run_company_flow():
        try:
            await CompanyEnrichmentRunService(owned[0]).execute_run(run_id)
        finally:
            owned[0].close()

    owned = [factory()]
    monkeypatch.setattr(factory.class_, "close", close)
    pending = asyncio.create_task(_run_company_flow())
    try:
        await asyncio.wait_for(both.wait(), 2)
        if failure == "cancel":
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
        else:
            release_first.set()
            await asyncio.wait_for(pending, 2)
    finally:
        if not pending.done():
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
    assert sorted(exited) == [0, 1]
    with factory() as db:
        run = db.get(CompanyEnrichmentRun, run_id)
        assert run.completed_items == 0
        assert run.status == ("running" if failure == "cancel" else "failed")
        assert run.failed_items == (0 if failure == "cancel" else 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("phase", ["select", "prompt", "publish"])
async def test_legacy_http_generation_sql_leaves_loop_available(database, batch, phase):
    engine, _factory, app, identity, loop_thread = database
    loop_thread[0] = get_ident()
    entered, release, expired = Event(), Event(), Event()
    threads = []

    def hold(_connection, _cursor, statement, _parameters, _context, _many):
        sql = statement.lower().lstrip()
        match = ((phase == "select" and sql.startswith("select") and "from companies" in sql)
                 or (phase == "prompt" and sql.startswith("select") and "from jobs" in sql)
                 or (phase == "publish" and sql.startswith("update companies ")))
        if match and not entered.is_set():
            threads.append(get_ident())
            entered.set()
            if not release.wait(5.0):
                expired.set()

    event.listen(engine, "before_cursor_execute", hold)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        request = (client.post("/api/companies/enrich-descriptions", json={"company_ids": [identity]})
                   if batch else client.post(f"/api/companies/{identity}/enrich-description"))
        pending = asyncio.create_task(request)
        try:
            assert await asyncio.to_thread(entered.wait, 5.0)
            assert (await client.get("/api/test/ping")).json() == {"thread": loop_thread[0]}
            assert threads[0] != loop_thread[0] and not expired.is_set() and not pending.done()
        finally:
            release.set()
            result = await pending
            event.remove(engine, "before_cursor_execute", hold)
        assert result.status_code == 200
        payload = result.json()
        if batch:
            assert payload["processed_count"] == 1
            payload = payload["companies"][0]
        assert payload == {"company_id": identity, "ai_description": "A factual generated Company description."}


@pytest.mark.asyncio
async def test_failed_batch_rolls_back_previously_staged_description(database, monkeypatch):
    _engine, factory, app, identity, loop_thread = database
    loop_thread[0] = get_ident()
    with factory() as db:
        company = Company(company_id="batch-failure", source_site="manual",
                          source_company_id="batch-failure", name="Batch Failure")
        db.add(company)
        db.commit()
        second = str(company.id)

    class LLM:
        async def generate(self, prompt, **_options):
            if "Batch Failure" in prompt:
                raise RuntimeError("controlled provider failure")
            return "First staged Company description."

    monkeypatch.setattr(company_enrichment_service, "get_llm_client", lambda _scope: LLM())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                                 base_url="http://owned") as client:
        result = await client.post("/api/companies/enrich-descriptions", json={"company_ids": [identity, second]})
        assert result.status_code == 500
    with factory() as db:
        for company in db.query(Company).all():
            assert company.ai_description is None and company.ai_description_updated_at is None

@pytest.mark.asyncio
async def test_repeated_cancellation_leaves_provider_cleanup_intact(database):
    _engine, factory, _app, _identity, _loop_thread = database
    with factory() as db:
        run = CompanyEnrichmentRunService(db).create_pending_run(requested_limit=1)
        run_id = run.id
        db.commit()
    generating, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    order = []

    class Provider:
        async def enrich_company_id(self, company_id, **kwargs):
            try:
                generating.set()
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await release.wait()
                order.append("cleaned")

    with factory() as db:
        pending = asyncio.create_task(CompanyEnrichmentRunService(db).execute_run(run_id, Provider()))
        try:
            await asyncio.wait_for(generating.wait(), 3)
            pending.cancel()
            await asyncio.wait_for(cleaning.wait(), 3)
            pending.cancel()
            await asyncio.sleep(0.03)
        finally:
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await pending
    assert order == ["cleaned"]


@pytest.mark.asyncio
async def test_company_run_recovers_actual_aborted_sql_transaction(database, monkeypatch):
    _engine, factory, _app, _identity, loop_thread = database
    loop_thread[0] = get_ident()
    with factory() as db:
        service = CompanyEnrichmentRunService(db)
        run = service.create_pending_run(requested_limit=1)
        run_id = run.id
        db.commit()

        original = CompanyEnrichmentRunService._update_item_finished

        def fail_write(writer, *args, **kwargs):
            original(writer, *args, **kwargs)
            if kwargs.get("publication_identity"):
                writer.db.flush()
                writer.db.execute(text("SELECT 1 / 0"))

        monkeypatch.setattr(CompanyEnrichmentRunService, "_update_item_finished", fail_write)
        await service.execute_run(run_id)
    with factory() as db:
        run = db.get(CompanyEnrichmentRun, run_id)
        assert run.status == "failed"
        assert run.failed_items == 1
        assert db.query(CompanyEnrichmentRunItem).filter_by(run_id=run_id).one().status == "failed"
        assert db.query(Company).one().ai_description is None


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["single", "batch", "fail_batch", "cancel_batch"])
async def test_company_generation_releases_connection_and_publishes_atomically(database, mode):
    from app.models import Job
    from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer

    engine, factory, _app, identity, _loop_thread = database
    with factory() as db:
        second = Company(company_id="another", source_site="manual",
                         source_company_id="another", name="Another Ltd")
        db.add(second)
        db.flush()
        companies = [UUID(identity), second.id]
        jobs = []
        for pos, cid in enumerate(companies):
            job = Job(company_id=cid, job_id=f"sample-{pos}", source_site="manual",
                      source_job_id=f"sample-{pos}", title="Analyst", description="Financial analysis")
            db.add(job)
            db.flush()
            jobs.append(job.id)
        db.commit()

    held, flushed = [], []

    class Provider:
        async def generate(self, prompt, **kwargs):
            held.append(engine.pool.checkedout())
            if len(held) == 2:
                if mode == "fail_batch":
                    raise RuntimeError("second response failed")
                if mode == "cancel_batch":
                    raise asyncio.CancelledError()
            return "The company provides financial services."

    buffer = BatchedMeilisearchSyncBuffer(
        batch_size=1, manages_own_session=True,
        sync_fn=lambda _db, ids: flushed.append((ids[0], engine.pool.checkedout())),
    )
    service = CompanyEnrichmentService(llm=Provider())
    with factory() as db:
        if mode == "single":
            await service.enrich_company_description(db.get(Company, companies[0]), db,
                                                     meilisearch_sync_buffer=buffer)
        else:
            work = service.enrich_company_descriptions(
                [db.get(Company, cid) for cid in companies], db, meilisearch_sync_buffer=buffer,
            )
            if mode == "batch":
                await work
            else:
                with pytest.raises(RuntimeError if mode == "fail_batch" else asyncio.CancelledError):
                    await work
        assert held == ([0] if mode == "single" else [0, 0])
        assert not db.in_transaction()
    published = {"single": 1, "batch": 2}.get(mode, 0)
    assert set(flushed) == {(job_id, 0) for job_id in jobs[:published]}
    with factory() as db:
        assert [bool(db.get(Company, cid).ai_description) for cid in companies] == [
            idx < published for idx in range(2)
        ]


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["link", "relink", "delete", "company", "employer"])
async def test_stale_company_generation_preserves_concurrent_edits(database, change):
    from app.models import CanonicalEmployer
    from sqlalchemy.orm.exc import NoResultFound

    engine, factory, _app, identity, _loop = database
    cid = UUID(identity)
    with factory() as db:
        owner = CanonicalEmployer(canonical_name="Original Ltd", normalized_key="original")
        other = CanonicalEmployer(canonical_name="Other Ltd", normalized_key="other")
        db.add_all([owner, other])
        db.flush()
        first, second = owner.id, other.id
        if change != "link":
            db.get(Company, cid).canonical_employer_id = first
        db.commit()

    def edit():
        with factory() as db:
            company = db.get(Company, cid)
            if change in ("link", "relink"):
                company.canonical_employer_id = second
            elif change == "delete":
                company.is_deleted = True
            elif change == "company":
                company.ai_description = "New company text."
            else:
                db.get(CanonicalEmployer, first).ai_description = "New employer text."
            db.commit()

    class Provider:
        async def generate(self, prompt, **kwargs):
            assert engine.pool.checkedout() == 0
            await asyncio.to_thread(edit)
            return "Stale company description."

    error = ValueError if change in ("company", "employer") else NoResultFound
    with factory() as db:
        with pytest.raises(error):
            await CompanyEnrichmentService(llm=Provider()).enrich_company_description(
                db.get(Company, cid), db, force=True,
            )
        assert not db.in_transaction()
    with factory() as db:
        row = db.get(Company, cid)
        assert row.canonical_employer_id == (second if change in ("link", "relink") else first)
        assert row.is_deleted == (change == "delete")
        assert row.ai_description == ("New company text." if change == "company" else None)
        assert db.get(CanonicalEmployer, first).ai_description == (
            "New employer text." if change == "employer" else None
        )
        assert db.get(CanonicalEmployer, second).ai_description is None


@pytest.mark.asyncio
async def test_failed_run_cannot_publish_a_late_company_response(database):
    """A failure reconciler may finish a stale worker while its provider is in flight."""
    engine, factory, _app, identity, _threads = database
    with factory() as db:
        run = CompanyEnrichmentRunService(db).create_pending_run(requested_limit=1)
        run_id = run.id
        db.commit()
    started = asyncio.Event()
    release = asyncio.Event()

    class Provider:
        async def generate(self, _prompt, **_options):
            started.set()
            await release.wait()
            return "This late response must never be published."

    with factory() as db:
        task = asyncio.create_task(CompanyEnrichmentRunService(db).execute_run(
            run_id, enrichment_service=CompanyEnrichmentService(llm=Provider()),
        ))
        try:
            await asyncio.wait_for(started.wait(), 5.0)
            assert engine.pool.checkedout() == 0
            with factory.begin() as other:
                ended = CompanyEnrichmentRunService(other).mark_run_failed(run_id, "worker lost")
                assert ended.status == "failed" and ended.failed_items == 1
        finally:
            release.set()
            done = await asyncio.wait_for(task, 5.0)
        assert done.status == "failed" and done.completed_items == 0
    with factory() as db:
        item = db.query(CompanyEnrichmentRunItem).filter_by(run_id=run_id).one()
        assert (item.status, item.error_message) == ("failed", "worker lost")
        company = db.get(Company, UUID(identity))
        assert company.ai_description is None
        assert company.ai_description_updated_at is None
        assert company.canonical_employer_id is None


@pytest.mark.asyncio
async def test_company_run_rejects_new_owner_before_provider_request(database):
    from app.models import CanonicalEmployer

    _engine, factory, _app, identity, _threads = database
    with factory.begin() as db:
        run_id = CompanyEnrichmentRunService(db).create_pending_run(requested_limit=1).id
    with factory.begin() as db:
        row = db.get(Company, UUID(identity))
        assert row.canonical_employer_id is None
        row.canonical_employer = CanonicalEmployer(canonical_name="New owner", normalized_key="new-owner")

    calls = []

    class Provider:
        async def generate(self, prompt, **kwargs):
            calls.append(prompt)
            return "A different employer has a different profile."

    with factory() as db:
        result = await CompanyEnrichmentRunService(db).execute_run(
            run_id, enrichment_service=CompanyEnrichmentService(llm=Provider()),
        )
        assert result.status == "failed" and result.failed_items == 1
    with factory() as db:
        assert not calls
        assert db.query(CanonicalEmployer).one().ai_description is None
        assert db.get(Company, UUID(identity)).ai_description is None


@pytest.mark.asyncio
@pytest.mark.parametrize("retry", [True, False])
async def test_company_run_profile_and_receipt_survive_or_rollback_together(database, monkeypatch, retry):
    from app.models import CanonicalEmployer

    _engine, factory, _app, identity, _threads = database
    with factory.begin() as db:
        owner = CanonicalEmployer(canonical_name="Test owner", normalized_key="test-owner")
        db.add(owner)
        db.flush()
        db.get(Company, UUID(identity)).canonical_employer_id = owner.id
        db.add(Company(company_id="mirror", source_site="manual", source_company_id="mirror",
                       name="Mirror", canonical_employer_id=owner.id))
    with factory.begin() as db:
        run_id = CompanyEnrichmentRunService(db).create_pending_run(requested_limit=1).id

    calls, writes = [], []
    body = "The employer provides engineering services in Hong Kong."

    class Provider:
        async def generate(self, prompt, **kwargs):
            calls.append(prompt)
            return body

    original = CompanyEnrichmentService._stage_description

    def inject(service, company, description, db, **kwargs):
        ids = original(service, company, description, db=db, **kwargs)

        @event.listens_for(db, "before_commit", once=True)
        def reject_first_commit(session):
            session.flush()
            writes.append(len(ids))
            assert session.query(CompanyEnrichmentRunItem).filter_by(run_id=run_id).one().status == "completed"
            if len(writes) == 1:
                if retry:
                    session.execute(text("DO $$ BEGIN RAISE EXCEPTION 'retry test' USING ERRCODE = '40001'; END $$"))
                else:
                    session.execute(text("SELECT 1 / 0"))

        return ids

    monkeypatch.setattr(CompanyEnrichmentService, "_stage_description", inject)
    with factory() as db:
        await CompanyEnrichmentRunService(db).execute_run(
            run_id, enrichment_service=CompanyEnrichmentService(llm=Provider()),
        )
    with factory() as db:
        assert len(calls) == 1
        assert writes == ([2, 2] if retry else [2])
        state = "completed" if retry else "failed"
        run = db.get(CompanyEnrichmentRun, run_id)
        assert run.status == state
        assert (run.completed_items, run.failed_items) == ((1, 0) if retry else (0, 1))
        assert db.query(CompanyEnrichmentRunItem).filter_by(run_id=run_id).one().status == state
        expected = body if retry else None
        assert db.query(CanonicalEmployer).one().ai_description == expected
        assert [row.ai_description for row in db.query(Company)] == [expected, expected]


@pytest.mark.asyncio
async def test_independent_companies_can_flush_before_the_shared_run_lock(database):
    from threading import Barrier

    engine, factory, _app, _identity, loop_thread = database
    loop_thread[0] = get_ident()
    with factory.begin() as db:
        db.add(Company(company_id="other", source_site="manual", source_company_id="other", name="Acme Labs"))
    with factory.begin() as db:
        run_id = CompanyEnrichmentRunService(db).create_pending_run(requested_limit=2).id

    arrivals = Barrier(2, timeout=5)
    connections = set()

    def overlap(connection, _cursor, statement, _parameters, _context, _many):
        if statement.lower().lstrip().startswith("update companies ") and connection not in connections:
            connections.add(connection)
            arrivals.wait()

    event.listen(engine, "before_cursor_execute", overlap)
    try:
        with factory() as db:
            done = await CompanyEnrichmentRunService(db).execute_run(run_id)
            assert done.status == "completed" and done.completed_items == 2
    finally:
        event.remove(engine, "before_cursor_execute", overlap)
    assert len(connections) == 2 and engine.pool.checkedout() == 0
