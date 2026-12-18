"""Actual PostgreSQL Settings HTTP contracts; external probes deterministic."""

import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event, inspect
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.ai import llm_client
from app.api import settings as settings_api
from app.database import get_db
from app.models.app_runtime_settings import AppRuntimeSettings
from app.services import ai_runtime_settings_service as runtime_service
from tests.e2e.settings_readiness_smoke_api import (
    DeterministicProfileClient,
    seed_ready_profiles,
)

pytestmark = pytest.mark.integration


@pytest.fixture()
def settings_client(monkeypatch):
    raw_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not raw_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    url = make_url(raw_url)
    if not (url.database or "").endswith("_test"):
        raise RuntimeError("Settings persistence tests require a guarded *_test DB")
    engine = create_engine(url)
    assert inspect(engine).get_table_names() == [], "Expected an empty owned test DB"
    AppRuntimeSettings.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    monkeypatch.setattr(runtime_service, "SessionLocal", factory)
    monkeypatch.setattr(llm_client, "SessionLocal", factory)
    llm_client.reset_client()
    control = {"failed_scope": None, "search_mode": "passed"}
    calls = []

    def build_client(_self, scope, values):
        key = "company_custom_model" if scope == "companies" else "custom_model"
        return DeterministicProfileClient(scope, values[key], control, calls)

    monkeypatch.setattr(runtime_service.AIRuntimeSettingsService, "build_draft_client", build_client)
    with factory() as db:
        seed_ready_profiles(runtime_service.AIRuntimeSettingsService(db))
        db.commit()

    def override_db():
        with factory() as db:
            yield db

    app = FastAPI()
    app.include_router(settings_api.router)
    app.dependency_overrides[get_db] = override_db
    try:
        with TestClient(app) as client:
            yield client, factory, control, calls
    finally:
        llm_client.reset_client()
        AppRuntimeSettings.__table__.drop(engine)
        engine.dispose()


def probe_payload(scope, model=None):
    return {
        "scope": scope,
        "profile": {
            "llm_provider": "custom",
            "custom_model": model or f"settings-{'job' if scope == 'jobs' else 'company'}-model",
            "custom_base_url": "https://settings.example.test/v1",
            "custom_api_format": "openai_chat_completions",
            "custom_api_key": "",
        },
    }


@pytest.mark.parametrize("scope", ["jobs", "companies"])
def test_failed_probe_blocks_only_its_profile_and_keeps_saved_configuration(settings_client, scope):
    client, factory, control, _calls = settings_client
    before = client.get("/api/settings/ai").json()
    control["failed_scope"] = scope
    rejected = client.post("/api/settings/ai/test", json=probe_payload(scope))
    assert rejected.status_code == 422
    after = client.get("/api/settings/ai").json()
    assert after["persisted_config"] == before["persisted_config"]
    key = "runtime_status" if scope == "jobs" else "company_runtime_status"
    other = "company_runtime_status" if scope == "jobs" else "runtime_status"
    assert after[key]["last_test_status"] == "failed"
    assert after[key]["is_ready"] is False
    assert after[key]["last_test_error"] == rejected.json()["detail"]["error_message"]
    assert after[other]["is_ready"] is True
    with factory() as db:
        with pytest.raises(runtime_service.ProfileRuntimeNotReadyError) as error:
            runtime_service.AIRuntimeSettingsService(db).ensure_profile_runtime_ready(scope)
        assert error.value.code == "profile_test_failed"
    control["failed_scope"] = None
    assert client.post("/api/settings/ai/test", json=probe_payload(scope)).status_code == 200
    assert client.get("/api/settings/ai").json()[key]["is_ready"] is True


@pytest.mark.parametrize("scope", ["jobs", "companies"])
def test_draft_probe_does_not_save_and_explicit_save_applies_its_tested_fingerprint(settings_client, scope):
    client, factory, _control, calls = settings_client
    before = client.get("/api/settings/ai").json()
    changed_model = "edited-settings-draft"
    tested = client.post("/api/settings/ai/test", json=probe_payload(scope, changed_model))
    assert tested.status_code == 200
    after_test = client.get("/api/settings/ai").json()
    assert after_test["persisted_config"] == before["persisted_config"]
    key = "runtime_status" if scope == "jobs" else "company_runtime_status"
    assert after_test[key]["requires_test"] is True
    assert after_test[key]["is_ready"] is False
    update_key = "custom_model" if scope == "jobs" else "company_custom_model"
    saved = client.put("/api/settings/ai", json={update_key: changed_model})
    assert saved.status_code == 200
    assert saved.json()[key]["is_ready"] is True
    config_key = "custom" if scope == "jobs" else "company_custom"
    assert saved.json()["persisted_config"][config_key]["model"] == changed_model
    calls_before = list(calls)
    for _ in range(3):
        assert client.get("/api/settings/ai").json()[key]["is_ready"] is True
    assert calls == calls_before
    with factory() as db:
        runtime_service.AIRuntimeSettingsService(db).ensure_profile_runtime_ready(scope)


@pytest.mark.parametrize("search_mode", ["failed", "unsupported"])
def test_company_search_warning_preserves_ordinary_readiness(settings_client, search_mode):
    client, factory, control, _calls = settings_client
    control["search_mode"] = search_mode
    result = client.post("/api/settings/ai/test", json=probe_payload("companies"))
    assert result.status_code == 200
    assert result.json()["model_check"]["ok"] is True
    assert result.json()["web_search_check"]["ok"] is False
    current = client.get("/api/settings/ai").json()["company_runtime_status"]
    assert current["is_ready"] is True
    assert current["web_search"]["available"] is False
    assert current["web_search"]["last_test_status"] == search_mode
    with factory() as db:
        runtime_service.AIRuntimeSettingsService(db).ensure_profile_runtime_ready("companies")


def test_invalid_save_preserves_both_configurations_and_runtime_state(settings_client):
    client, _factory, _control, calls = settings_client
    before = client.get("/api/settings/ai").json()
    rejected = client.put("/api/settings/ai", json={"ai_enrichment_run_concurrency": 0})
    assert rejected.status_code == 422
    after = client.get("/api/settings/ai").json()
    assert after == before
    assert calls == []


def test_settings_response_reads_once_and_reuses_only_ready_clients(settings_client, monkeypatch):
    client, factory, _control, _calls = settings_client
    engine = factory.kw["bind"]
    builds, queries = [], []

    def build(settings):
        builds.append((settings.custom_model, engine.pool.checkedout()))
        return SimpleNamespace(model=settings.custom_model)

    monkeypatch.setitem(
        llm_client.PROVIDER_REGISTRY, "custom",
        replace(llm_client.PROVIDER_REGISTRY["custom"], builder=build),
    )

    def record_sql(*_args):
        queries.append(1)

    event.listen(engine, "before_cursor_execute", record_sql)
    try:
        initial = client.get("/api/settings/ai")
        assert initial.status_code == 200
        assert len(queries) == 1
        refreshed = client.get("/api/settings/ai")
        assert refreshed.json() == initial.json()
        assert len(queries) == 2
        assert builds == [("settings-job-model", 0), ("settings-company-model", 0)]
    finally:
        event.remove(engine, "before_cursor_execute", record_sql)

    with factory.begin() as db:
        runtime_service.AIRuntimeSettingsService(db).update_settings({"custom_model": "another-model"})
    changed = client.get("/api/settings/ai").json()
    assert changed["runtime_status"]["requires_test"]
    assert not changed["runtime_status"]["active_model"]
    assert "jobs" not in llm_client._client_instances
    assert len(builds) == 2


@pytest.mark.parametrize("pause_scope", ["jobs", "companies"])
def test_delayed_settings_read_cannot_republish_a_profile_after_save(
    settings_client, monkeypatch, pause_scope,
):
    client, factory, _control, _calls = settings_client
    entered, resume = Event(), Event()
    refresh = settings_api.refresh_profile_snapshot

    def delay_once(scope, *args):
        if scope == pause_scope and not entered.is_set():
            entered.set()
            assert resume.wait(5)
        return refresh(scope, *args)

    def read():
        with factory() as db:
            return settings_api.get_ai_settings(db)

    monkeypatch.setattr(settings_api, "refresh_profile_snapshot", delay_once)
    with ThreadPoolExecutor(max_workers=1) as executor:
        delayed = executor.submit(read)
        try:
            assert entered.wait(3)
            assert factory.kw["bind"].pool.checkedout() == 0
            saved = client.put("/api/settings/ai", json={"custom_model": "changed-during-read"})
            assert saved.status_code == 200
        finally:
            resume.set()
        response = delayed.result(timeout=3)

    assert response["effective_config"]["custom"]["model"] == "changed-during-read"
    assert response["runtime_status"]["requires_test"]
    assert "jobs" not in llm_client._client_instances
    assert response["company_runtime_status"]["is_ready"]
