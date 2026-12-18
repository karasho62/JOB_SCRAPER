import asyncio
import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event, get_ident

from fastapi import FastAPI
import httpx
import pytest
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.ai import llm_client
from app.api import health, settings as settings_api
from app.database import get_db
from app.models.app_runtime_settings import AppRuntimeSettings
from app.services import ai_runtime_settings_service as runtime_service
from tests.e2e.settings_readiness_smoke_api import seed_ready_profiles
from tests.e2e.settings_readiness_smoke_api import DeterministicProfileClient

pytestmark = pytest.mark.integration


@pytest.fixture()
def database(monkeypatch):
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Settings responsiveness requires a dedicated *_test database")
    engine = create_engine(database_url)
    assert not inspect(engine).get_table_names(), "Requires an empty owned schema"
    AppRuntimeSettings.__table__.create(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    monkeypatch.setattr(llm_client, "SessionLocal", factory)
    monkeypatch.setattr(runtime_service, "SessionLocal", factory)
    llm_client.reset_client()
    with factory() as db:
        seed_ready_profiles(runtime_service.AIRuntimeSettingsService(db))
        db.commit()
    app = FastAPI()
    app.include_router(settings_api.router)
    app.include_router(health.router)

    def db_override():
        with factory() as db:
            yield db

    app.dependency_overrides[get_db] = db_override

    @app.get("/api/test/ping")
    async def ping():
        return {"thread": get_ident()}

    try:
        yield engine, factory, app
    finally:
        llm_client.reset_client()
        AppRuntimeSettings.__table__.drop(engine)
        engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("path,method,sql_kind", [
    ("/api/settings/ai", "GET", "select"),
    ("/api/settings/ai", "PUT", "update"),
    ("/health", "GET", "select"),
])
async def test_slow_actual_settings_sql_leaves_api_loop_available(database, path, method, sql_kind):
    engine, factory, app = database
    entered, release, expired = Event(), Event(), Event()
    sql_threads = []
    loop_thread = get_ident()
    with factory() as db:
        before = db.execute(text("SELECT row_to_json(t)::text FROM app_runtime_settings t")).scalar_one()

    def hold(_connection, _cursor, statement, _parameters, _context, _executemany):
        if (not entered.is_set() and "app_runtime_settings" in statement.lower()
                and statement.lstrip().lower().startswith(sql_kind)):
            sql_threads.append(get_ident())
            entered.set()
            if not release.wait(5.0):
                expired.set()

    event.listen(engine, "before_cursor_execute", hold)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        request = client.put(path, json={"custom_model": "after-held-save"}) if method == "PUT" else client.get(path)
        pending = asyncio.create_task(request)
        try:
            assert await asyncio.to_thread(entered.wait, 5.0)
            ping = await client.get("/api/test/ping")
            assert ping.json() == {"thread": loop_thread}
            assert not expired.is_set(), "SQL blocked the loop until hold expiry"
            assert sql_threads == [sql_threads[0]] and sql_threads[0] != loop_thread
            assert not pending.done()
        finally:
            release.set()
            response = await pending
            event.remove(engine, "before_cursor_execute", hold)
    assert response.status_code == 200, response.text
    if path == "/health":
        assert response.json() == {"status": "healthy", "service": "backend-api"}
    else:
        payload = response.json()
        assert payload["company_runtime_status"]["is_ready"] is True
        assert payload["persisted_config"]["custom"]["model"] == (
            "after-held-save" if method == "PUT" else "settings-job-model"
        )
        assert payload["runtime_status"]["is_ready"] is (method == "GET")
    with factory() as db:
        after = db.execute(text("SELECT row_to_json(t)::text FROM app_runtime_settings t")).scalar_one()
    assert (before == after) is (method == "GET")


@pytest.mark.asyncio
async def test_probe_cache_reset_wait_does_not_block_unrelated_async_request(database, monkeypatch):
    _engine, _factory, app = database
    entered, release, expired, reset_entered = Event(), Event(), Event(), Event()
    original_reset = settings_api.reset_client

    def build(values):
        entered.set()
        if not release.wait(2):
            expired.set()
        return DeterministicProfileClient("jobs", values.custom_model, {}, [])

    def observed_reset(scope):
        reset_entered.set()
        return original_reset(scope)

    monkeypatch.setitem(llm_client.PROVIDER_REGISTRY, "custom", replace(
        llm_client.PROVIDER_REGISTRY["custom"], builder=build,
    ))
    monkeypatch.setattr(settings_api, "reset_client", observed_reset)
    monkeypatch.setattr(runtime_service.AIRuntimeSettingsService, "build_draft_client",
                        lambda _self, _scope, values: DeterministicProfileClient(
                            "jobs", values["custom_model"], {}, []))
    with ThreadPoolExecutor(max_workers=1) as pool:
        initializing = pool.submit(llm_client.get_llm_client)
        assert await asyncio.to_thread(entered.wait, 1)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
            probe = asyncio.create_task(client.post("/api/settings/ai/test", json={
                "scope": "jobs", "profile": {"llm_provider": "custom", "custom_api_key": ""},
            }))
            try:
                assert await asyncio.to_thread(reset_entered.wait, 1)
                assert (await client.get("/api/test/ping")).status_code == 200
                assert not expired.is_set() and not probe.done()
            finally:
                release.set()
                initializing.result(timeout=1)
                response = await probe
    assert response.status_code == 200, response.text
    assert response.json()["ok"] is True


def install_probe_provider(monkeypatch, scope, fail=False, calls=None):
    class Provider:
        model = "owned-probe-model"

        async def generate_json(self, _prompt):
            if calls is not None:
                calls.append(get_ident())
            if fail:
                raise ValueError("Owned probe failure")
            return {"status": "ok", "items": ["alpha", "beta", "gamma"], "count": 3}

        async def generate(self, _prompt):
            if calls is not None:
                calls.append(get_ident())
            if fail:
                raise ValueError("Owned probe failure")
            return "OK"

        def supports_web_search(self):
            return False

    monkeypatch.setattr(runtime_service.AIRuntimeSettingsService, "build_draft_client",
                        lambda _self, _scope, _values: Provider())
    return {"scope": scope, "profile": {"llm_provider": "custom", "custom_api_key": ""}}


@pytest.mark.asyncio
@pytest.mark.parametrize("scope", ["jobs", "companies"])
@pytest.mark.parametrize("phase,fail", [("select", False), ("update", False), ("update", True)])
async def test_probe_sql_phases_leave_unrelated_requests_available(database, monkeypatch, scope, phase, fail):
    engine, factory, app = database
    entered, release, expired = Event(), Event(), Event()
    sql_threads, provider_calls = [], []
    loop_thread = get_ident()
    payload = install_probe_provider(monkeypatch, scope, fail, provider_calls)
    with factory() as db:
        before = runtime_service.AIRuntimeSettingsService(db).serialize_persisted_config()

    def hold(_connection, _cursor, statement, _parameters, _context, _executemany):
        if (not entered.is_set() and "app_runtime_settings" in statement.lower()
                and statement.lstrip().lower().startswith(phase)):
            sql_threads.append(get_ident())
            entered.set()
            if not release.wait(5.0):
                expired.set()

    event.listen(engine, "before_cursor_execute", hold)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        pending = asyncio.create_task(client.post("/api/settings/ai/test", json=payload))
        try:
            assert await asyncio.to_thread(entered.wait, 5.0)
            assert (await client.get("/api/test/ping")).json() == {"thread": loop_thread}
            assert not expired.is_set(), "Probe SQL blocked API loop until expiry"
            assert sql_threads[0] != loop_thread and not pending.done()
            current = await client.get("/api/settings/ai")
            assert current.status_code == 200
            assert current.json()["persisted_config"] == before
            assert provider_calls == ([] if phase == "select" else [loop_thread])
        finally:
            release.set()
            response = await pending
            event.remove(engine, "before_cursor_execute", hold)
    assert response.status_code == (422 if fail else 200), response.text
    with factory() as db:
        service = runtime_service.AIRuntimeSettingsService(db)
        assert service.serialize_persisted_config() == before
        metadata = service.get_profile_runtime_metadata(scope)
        assert metadata.last_test_status == ("failed" if fail else "passed")
        assert metadata.is_ready is not fail
        other = service.get_profile_runtime_metadata("companies" if scope == "jobs" else "jobs")
        assert other.is_ready
        if scope == "companies" and not fail:
            assert metadata.web_search_last_test_status == "unsupported"


@pytest.mark.asyncio
@pytest.mark.parametrize("phase,fail", [("select", False), ("update", False), ("update", True)])
async def test_cancelled_probe_drains_sql_before_request_session_closes(database, monkeypatch, phase, fail):
    engine, factory, app = database
    entered, release, expired, closed, returned = Event(), Event(), Event(), Event(), Event()
    events, calls = [], []
    payload = install_probe_provider(monkeypatch, "jobs", fail=fail, calls=calls)
    sessions = []
    step_name = ("_prepare_profile_probe" if phase == "select" else
                 "_record_failed_profile_probe" if fail else "_record_passed_profile_probe")
    original_step = getattr(settings_api, step_name)

    def observed_step(*args):
        try:
            return original_step(*args)
        finally:
            events.append("worker-step-finished")

    monkeypatch.setattr(settings_api, step_name, observed_step)

    def request_db():
        with factory() as db:
            sessions.append(db)
            try:
                yield db
            finally:
                events.append("close")
                closed.set()

    app.dependency_overrides[get_db] = request_db

    def hold(_connection, _cursor, statement, _parameters, _context, _executemany):
        if (not entered.is_set() and "app_runtime_settings" in statement.lower()
                and statement.lstrip().lower().startswith(phase)):
            events.append("entered")
            entered.set()
            if not release.wait(2):
                expired.set()
            events.append("worker-sql-returned")
            returned.set()

    event.listen(engine, "before_cursor_execute", hold)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        pending = asyncio.create_task(client.post("/api/settings/ai/test", json=payload))
        try:
            assert await asyncio.to_thread(entered.wait, 1)
            assert not expired.is_set(), "Probe SQL must leave loop available before cancellation"
            pending.cancel()
            await asyncio.sleep(0)
            pending.cancel()
            assert (await client.get("/api/test/ping")).status_code == 200
            assert not closed.is_set() and not pending.done() and not returned.is_set()
        finally:
            release.set()
            try:
                with pytest.raises(asyncio.CancelledError):
                    await pending
            finally:
                event.remove(engine, "before_cursor_execute", hold)
    assert not expired.is_set() and returned.is_set() and closed.is_set()
    assert events == ["entered", "worker-sql-returned", "worker-step-finished", "close"]
    assert len(sessions) == 1 and calls == ([] if phase == "select" else [get_ident()])
    with factory() as db:
        metadata = runtime_service.AIRuntimeSettingsService(db).get_profile_runtime_metadata("jobs")
        expected_model = "settings-job-model" if phase == "select" else None if fail else "owned-probe-model"
        assert metadata.last_test_model == expected_model
        assert metadata.last_test_status == ("failed" if fail else "passed")


@pytest.mark.asyncio
async def test_validation_rollback_is_dispatched_and_preserves_saved_row(database, monkeypatch):
    engine, factory, app = database
    entered, release, expired = Event(), Event(), Event()
    threads = []
    with factory() as db:
        before = db.execute(text("SELECT row_to_json(t)::text FROM app_runtime_settings t")).scalar_one()

    def validation_failure(_service, _scope, _effective):
        raise runtime_service.RuntimeSettingsValidationError([{
            "loc": ["custom_api_format"], "msg": "Owned typed validation failure",
            "type": "value_error.custom_api_format"}])

    # Exercise the existing typed-validation rollback branch after actual SQL.
    # Normal malformed profile rejection remains covered by lifecycle tests.
    monkeypatch.setattr(runtime_service.AIRuntimeSettingsService, "_validate_effective_settings", validation_failure)

    def hold(_connection):
        if not entered.is_set():
            threads.append(get_ident())
            entered.set()
            if not release.wait(5.0):
                expired.set()

    event.listen(engine, "rollback", hold)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        pending = asyncio.create_task(client.post("/api/settings/ai/test", json={
            "scope": "jobs", "profile": {"llm_provider": "custom"}}))
        try:
            assert await asyncio.to_thread(entered.wait, 5.0)
            assert (await client.get("/api/test/ping")).status_code == 200
            assert not expired.is_set() and not pending.done() and threads[0] != get_ident()
        finally:
            release.set()
            response = await pending
            event.remove(engine, "rollback", hold)
    assert response.status_code == 422
    assert any(error["type"] == "value_error.custom_api_format" for error in response.json()["detail"])
    with factory() as db:
        after = db.execute(text("SELECT row_to_json(t)::text FROM app_runtime_settings t")).scalar_one()
    assert before == after


@pytest.mark.asyncio
@pytest.mark.parametrize("scope", ["jobs", "companies"])
@pytest.mark.parametrize("first_fails", [False, True])
@pytest.mark.parametrize("concurrent", ["save", "probe", "other_scope"])
async def test_profile_probe_releases_pool_and_discards_superseded_results(
    database, monkeypatch, scope, first_fails, concurrent,
):
    engine, factory, app = database
    entered, release = asyncio.Event(), asyncio.Event()
    pool_usage, clients = [], []

    class Controlled(DeterministicProfileClient):
        async def _model_probe(self):
            pool_usage.append(engine.pool.checkedout())
            first = self is clients[0]
            if first:
                entered.set()
                await release.wait()
            if first == first_fails:
                raise ValueError("Test-only rejection")

        async def probe_web_search(self, prompt):
            pool_usage.append(engine.pool.checkedout())
            return await super().probe_web_search(prompt)

    def build(_self, scope, _values):
        pool_usage.append(engine.pool.checkedout())
        client = Controlled(scope, "owned-model", {}, [])
        clients.append(client)
        return client

    monkeypatch.setattr(runtime_service.AIRuntimeSettingsService, "build_draft_client", build)
    request = {"scope": scope, "profile": {"llm_provider": "custom", "custom_api_key": ""}}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        pending = asyncio.create_task(client.post("/api/settings/ai/test", json=request))
        try:
            await asyncio.wait_for(entered.wait(), timeout=3)
            assert engine.pool.checkedout() == 0
            if concurrent == "probe":
                response = await client.post("/api/settings/ai/test", json=request)
                assert response.status_code == (200 if first_fails else 422)
            else:
                companies = (scope == "companies") ^ (concurrent == "other_scope")
                field = "company_custom_model" if companies else "custom_model"
                response = await client.put("/api/settings/ai", json={field: "newly-saved-model"})
                assert response.status_code == 200, response.text
        finally:
            release.set()
            response = await pending
    assert pool_usage and not any(pool_usage)
    if concurrent == "other_scope":
        assert response.status_code == (422 if first_fails else 200)
        status = "failed" if first_fails else "passed"
    else:
        assert response.status_code == 409
        assert "tested" in response.json()["detail"]
        status = ("passed" if first_fails else "failed") if concurrent == "probe" else "untested"
    with factory() as db:
        service = runtime_service.AIRuntimeSettingsService(db)
        current = service.get_profile_runtime_metadata(scope)
        assert current.last_test_status == status
        assert current.is_ready is (status == "passed")
        if concurrent != "probe":
            assert getattr(service.get_or_create(), field) == "newly-saved-model"
