"""Real PostgreSQL read workers, cancellation and request Session lifetime."""

import asyncio
import csv
from io import StringIO
import hashlib
import os
from threading import Event, get_ident

from fastapi import FastAPI
import httpx
import pytest
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import jobs as jobs_api, retrieval as retrieval_api
from app.database import Base, get_db
from app.models import Company, Job
from app.services.retrieval_service import RetrievalService

pytestmark = pytest.mark.integration


PATHS = ["/api/jobs/search", "/api/jobs/search/export", "/internal/jobs/search", "/internal/jobs/search/export"]


def snapshot(engine):
    with engine.connect() as db:
        return {table: hashlib.sha256("\n".join(sorted(db.execute(text(
            f'SELECT row_to_json(t)::text FROM "{table}" t'
        )).scalars())).encode()).hexdigest() for table in inspect(engine).get_table_names()}


def seed(db):
    company = Company(company_id="worker-company", source_site="jobsdb",
                      source_company_id="worker-company", name="Worker Company 中文")
    db.add(company)
    db.flush()
    for index, description in enumerate(['Python 中文, "quoted"\nsecond line', 'Rust response', 'Python second response']):
        db.add(Job(job_id=f"worker-{index}", source_site="jobsdb", source_job_id=f"worker-{index}",
                   title=f"Worker Role {index}", company_id=company.id, description=description))
    db.commit()


@pytest.fixture
def database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Search ownership requires a dedicated *_test database")
    engine = create_engine(database_url)
    assert not inspect(engine).get_table_names(), "Requires fresh owned schema"
    with engine.begin() as db:
        db.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        db.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    with factory() as db:
        seed(db)
    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.include_router(retrieval_api.router)
    sessions, closes = [], []

    def dependency():
        db = factory()
        sessions.append(db)
        try:
            yield db
        finally:
            closes.append(id(db))
            db.close()

    app.dependency_overrides[get_db] = dependency

    @app.get("/api/test/ping")
    async def ping():
        return {"thread": get_ident()}

    try:
        yield engine, factory, app, sessions, closes
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def body(mode="lexical"):
    return {"scope": {"layers": []}, "retrieval_mode": mode, "page": 1, "page_size": 2, "include_facets": False}


def assert_response(response, path):
    assert response.status_code == 200, response.text
    if path.endswith("export"):
        rows = list(csv.DictReader(StringIO(response.text)))
        assert len(rows) == 3 and response.headers["x-export-row-count"] == "3"
        assert any(row["description_text"] == 'Python 中文, "quoted" second line' for row in rows)
    else:
        payload = response.json()
        assert payload["total"] == 3 and len(payload["jobs"]) == 2
        assert payload["page"] == 1 and payload["total_pages"] == 2
        assert payload["applied_scope"] == {"layers": []}


@pytest.mark.asyncio
@pytest.mark.parametrize("path,mode", [(p, m) for p in PATHS[2:] for m in ["lexical", "semantic", "hybrid"]] + [(p, "lexical") for p in PATHS[:2]])
async def test_held_actual_sql_leaves_search_api_loop_available(database, path, mode):
    engine, _factory, app, _sessions, _closes = database
    before = snapshot(engine)
    entered, release, expired = Event(), Event(), Event()
    threads = []
    loop_thread = get_ident()

    def hold(_connection, _cursor, statement, _params, _context, _many):
        if not entered.is_set() and statement.lstrip().lower().startswith("select") and "from jobs" in statement.lower():
            threads.append(get_ident())
            entered.set()
            if not release.wait(5.0):
                expired.set()

    event.listen(engine, "before_cursor_execute", hold)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        pending = asyncio.create_task(client.post(path, json=body(mode)))
        try:
            assert await asyncio.to_thread(entered.wait, 5.0)
            assert (await client.get("/api/test/ping")).json() == {"thread": loop_thread}
            assert not expired.is_set(), "Internal retrieval SQL blocked the loop until expiry"
            assert threads[0] != loop_thread and not pending.done()
        finally:
            release.set()
            response = await pending
            event.remove(engine, "before_cursor_execute", hold)
        assert_response(response, path)
    assert snapshot(engine) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("path", PATHS[2:])
@pytest.mark.parametrize("mode", ["semantic", "hybrid"])
@pytest.mark.parametrize("phase", ["sql"])
async def test_ranked_internal_model_and_sql_leave_loop_available(database, path, mode, phase):
    engine, _factory, app, _sessions, _closes = database
    before = snapshot(engine)
    entered, release, expired = Event(), Event(), Event()
    threads = []
    loop_thread = get_ident()

    def hold_phase():
        threads.append(get_ident())
        entered.set()
        if not release.wait(5.0):
            expired.set()

    def hold_sql(_connection, _cursor, statement, _params, _context, _many):
        if phase == "sql" and not entered.is_set() and "from jobs" in statement.lower():
            hold_phase()

    event.listen(engine, "before_cursor_execute", hold_sql)
    data = body(mode)
    data["scope"] = {"layers": [{"client_id": "ranked-owned", "text_expression": "Python"}]}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        pending = asyncio.create_task(client.post(path, json=data))
        try:
            assert await asyncio.to_thread(entered.wait, 5.0)
            assert (await client.get("/api/test/ping")).json() == {"thread": loop_thread}
            assert not expired.is_set() and not pending.done()
            assert threads[0] != loop_thread
        finally:
            release.set()
            response = await pending
            event.remove(engine, "before_cursor_execute", hold_sql)
    assert response.status_code == 200, response.text
    # No vector service is configured here. Both routes must honor the
    # lexical fallback instead of including the unrelated Rust vacancy.
    expected = {"Worker Role 0", "Worker Role 2"}
    if path.endswith("export"):
        assert {row["title"] for row in csv.DictReader(StringIO(response.text))} == expected
        assert response.headers["x-export-row-count"] == "2"
    else:
        payload = response.json()
        assert payload["total"] == 2
        assert {job["title"] for job in payload["jobs"]} == expected
        assert payload["result_kind"] == "ranked" and payload["result_limit"] == 1000
        assert payload["ranked_candidate_count"] == 2
        assert payload["applied_scope"]["layers"][0]["text_expression"] == "Python"
    assert snapshot(engine) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize("phase", ["sql", "projection", "projection-error"])
async def test_canceled_worker_finishes_before_dependency_close(database, monkeypatch, path, phase):
    engine, _factory, app, sessions, closes = database
    before = snapshot(engine)
    entered, release, finished = Event(), Event(), Event()
    order = []
    target, name = RetrievalService, "export_csv" if path.endswith("export") else "search"
    original = getattr(target, name)
    owner = [None]

    def complete(*args, **kwargs):
        db = args[0].db
        owner[0] = id(db)
        try:
            result = original(*args, **kwargs)
            if phase != "sql":
                entered.set()
                assert release.wait(2)
                if phase == "projection-error":
                    raise RuntimeError("Controlled late projection error")
            return result
        finally:
            order.append("worker-finished")
            finished.set()

    monkeypatch.setattr(target, name, complete)

    def hold(_connection, _cursor, statement, _params, _context, _many):
        if phase == "sql" and not entered.is_set() and "from jobs" in statement.lower():
            entered.set()
            assert release.wait(2)

    event.listen(engine, "before_cursor_execute", hold)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        pending = asyncio.create_task(client.post(path, json=body()))
        try:
            assert await asyncio.to_thread(entered.wait, 1)
            pending.cancel()
            await asyncio.sleep(0.02)
            pending.cancel()
            await asyncio.sleep(0.02)
            assert not pending.done(), "Cancellation abandoned the active worker"
            assert owner[0] not in closes, "Dependency closed Session before complete phase finished"
        finally:
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert await asyncio.to_thread(finished.wait, 2)
            event.remove(engine, "before_cursor_execute", hold)
    assert owner[0] in closes and len(sessions) == 1
    assert order == ["worker-finished"]
    assert snapshot(engine) == before
