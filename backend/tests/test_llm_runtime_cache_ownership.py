from concurrent.futures import ThreadPoolExecutor, TimeoutError
from dataclasses import replace
from threading import Event
from types import SimpleNamespace

import pytest

from app.ai import llm_client


@pytest.fixture()
def runtime(monkeypatch):
    llm_client.reset_client()
    monkeypatch.setattr(llm_client, "_load_effective_runtime_settings", lambda scope: SimpleNamespace(
        llm_provider="custom", custom_api_key="owned-key", custom_model=scope,
    ))
    metadata = SimpleNamespace(is_ready=True, requires_test=False, last_test_status="passed",
                               last_tested_at=None, last_test_error=None,
                               last_test_fingerprint="current", last_successful_test_fingerprint="current")
    monkeypatch.setattr(llm_client, "_load_profile_metadata", lambda _scope: metadata)
    calls, entered, release = [], Event(), Event()

    def build(values):
        calls.append(values.custom_model)
        if values.custom_model == "jobs" and len(calls) == 1:
            entered.set()
            assert release.wait(2), "Cache test failed to release construction"
        return SimpleNamespace(model=values.custom_model)

    monkeypatch.setitem(llm_client.PROVIDER_REGISTRY, "custom", replace(
        llm_client.PROVIDER_REGISTRY["custom"], builder=build,
    ))
    try:
        yield calls, entered, release
    finally:
        release.set()
        llm_client.reset_client()


@pytest.mark.parametrize("scope", ["jobs", None])
def test_reset_waits_for_initialization_and_does_not_leave_its_client_cached(runtime, scope):
    _calls, entered, release = runtime
    reset_started, reset_finished = Event(), Event()

    def reset():
        reset_started.set()
        llm_client.reset_client(scope)
        reset_finished.set()

    with ThreadPoolExecutor(max_workers=3) as pool:
        initialization = pool.submit(llm_client.get_llm_client)
        assert entered.wait(5)
        clearing = pool.submit(reset)
        try:
            assert reset_started.wait(5)
            assert not reset_finished.wait(0.1), "Reset returned while initialization could republish"
            if scope is None:
                # Global reset must wait for Jobs before acquiring Companies.
                company = pool.submit(llm_client.get_llm_client, "companies").result(timeout=5)
                assert company.model == "companies"
        finally:
            release.set()
            initialization.result(timeout=5)
            clearing.result(timeout=5)
    assert "jobs" not in llm_client._client_instances
    assert "jobs" not in llm_client._active_models
    if scope is None:
        assert not llm_client._client_instances
        assert not llm_client._active_models


def test_status_waits_for_complete_refresh_instead_of_observing_partial_cache(runtime):
    _calls, entered, release = runtime
    status_started = Event()

    def read_status():
        status_started.set()
        return llm_client.get_llm_status()

    with ThreadPoolExecutor(max_workers=2) as pool:
        refresh = pool.submit(llm_client.refresh_llm_status)
        assert entered.wait(5)
        pending_status = pool.submit(read_status)
        try:
            assert status_started.wait(5)
            with pytest.raises(TimeoutError):
                pending_status.result(timeout=0.1)
        finally:
            release.set()
            refreshed = refresh.result(timeout=5)
            observed = pending_status.result(timeout=5)
    assert observed == refreshed
    assert observed["active_provider"] == "custom"
    assert observed["active_model"] == "jobs"
    assert observed["is_ready"] is True


def test_concurrent_same_profile_initialization_returns_one_cached_client(runtime):
    calls, entered, release = runtime
    second_started = Event()

    def second():
        second_started.set()
        return llm_client.get_llm_client()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(llm_client.get_llm_client)
        assert entered.wait(5)
        other = pool.submit(second)
        try:
            assert second_started.wait(5)
            with pytest.raises(TimeoutError):
                other.result(timeout=0.1)
        finally:
            release.set()
            first_client = first.result(timeout=5)
            second_client = other.result(timeout=5)
    assert first_client is second_client
    assert calls == ["jobs"]


def test_company_profile_can_initialize_while_jobs_is_held(runtime):
    calls, entered, release = runtime
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(llm_client.get_llm_client)
        assert entered.wait(5)
        try:
            company = pool.submit(llm_client.get_llm_client, "companies").result(timeout=5)
            assert company.model == "companies"
            assert not first.done()
        finally:
            release.set()
            assert first.result(timeout=5).model == "jobs"
    assert calls == ["jobs", "companies"]
