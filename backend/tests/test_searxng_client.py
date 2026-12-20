from __future__ import annotations

import asyncio
import sqlite3
import time
from urllib.parse import parse_qs

import httpx
import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.ai import gateway
from app.ai import searxng_client as sx
from app.api import settings as settings_api
from app.config import (
    Settings,
    is_searxng_web_search_enabled,
    normalize_searxng_base_url,
    settings,
)
from app.models.app_runtime_settings import AppRuntimeSettings
from app.services import runtime_capabilities_service as cap_service
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService


def _session():
    engine = create_engine("sqlite:///:memory:")
    AppRuntimeSettings.__table__.create(engine)
    return engine, sessionmaker(bind=engine)()


def _configured_company_payload(api_format: str = "openai_chat_completions"):
    return {
        "company_llm_provider": "custom",
        "company_custom_api_key": "secret",
        "company_custom_model": "qwen4-low",
        "company_custom_base_url": "http://litellm:4000/v1",
        "company_custom_api_format": api_format,
    }


def test_searxng_base_url_normalization_and_validation():
    assert normalize_searxng_base_url(None) is None
    assert normalize_searxng_base_url("") is None
    assert normalize_searxng_base_url("   ") is None
    assert normalize_searxng_base_url("  http://searxng:8080/  ") == "http://searxng:8080"
    assert normalize_searxng_base_url("https://search.example.com/sub///") == (
        "https://search.example.com/sub"
    )

    with pytest.raises(ValueError):
        normalize_searxng_base_url("ftp://searxng:8080")

    with pytest.raises(ValueError):
        normalize_searxng_base_url("searxng:8080")

    with pytest.raises(ValidationError):
        Settings(_env_file=None, searxng_base_url="ftp://bad.local")

    with pytest.raises(ValidationError):
        Settings(_env_file=None, searxng_max_results=0)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, searxng_max_results=11)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, searxng_timeout_seconds=0)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, searxng_rate_limit_per_second=0)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, searxng_cache_ttl_days=0)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, company_web_search_second_pass_confidence_threshold=1.5)

    cfg = Settings(_env_file=None, searxng_base_url="http://searxng:8080/")
    assert cfg.searxng_base_url == "http://searxng:8080"
    assert is_searxng_web_search_enabled(cfg) is True

    cfg_off = Settings(_env_file=None, searxng_base_url="   ")
    assert cfg_off.searxng_base_url is None
    assert is_searxng_web_search_enabled(cfg_off) is False


@pytest.mark.asyncio
async def test_searxng_client_sanitizes_dedupes_caps_and_caches(tmp_path):
    requests_seen: list[dict[str, list[str]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests_seen.append(parse_qs(request.url.query.decode("utf-8")))
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "title": "Acme\x00 Corp   Official",
                        "url": "https://acme.example.com/about#team",
                        "content": "Leading widget\x07 maker in Hong Kong." + (" x" * 400),
                        "engine": "duckduckgo",
                    },
                    {
                        "title": "Duplicate URL",
                        "url": "https://acme.example.com/about/#other",
                        "content": "Should be deduplicated.",
                        "engine": "bing",
                    },
                    {
                        "title": "Acme Careers",
                        "url": "https://acme.example.com/careers",
                        "content": "Hiring engineers.",
                        "engine": "wikipedia",
                    },
                    {
                        "title": "Third",
                        "url": "https://third.example.com/",
                        "content": "Third snippet.",
                    },
                ]
            },
        )

    db_path = tmp_path / "cache" / "searxng_cache.sqlite3"
    client = sx.SearXNGClient(
        base_url="http://searxng:8080/",
        max_results=2,
        rate_limit_per_second=100.0,
        cache_ttl_days=14,
        cache_db_path=str(db_path),
        transport=httpx.MockTransport(handler),
    )

    first = await client.search("Acme Hong Kong")
    second = await client.search("  acme   hong kong ")

    assert first.cached is False
    assert first.status == "ok"
    assert len(first.snippets) == 2
    assert "\x00" not in first.snippets[0].title
    assert "\x07" not in first.snippets[0].snippet
    assert len(first.snippets[0].snippet) <= 450
    assert first.snippets[0].url == "https://acme.example.com/about#team"
    assert first.snippets[1].url == "https://acme.example.com/careers"

    assert second.cached is True
    assert second.snippets == first.snippets
    assert len(requests_seen) == 1
    assert requests_seen[0]["format"] == ["json"]
    assert requests_seen[0]["language"] == ["auto"]

    block = sx.format_search_evidence_block(first.snippets)
    assert "BEGIN WEB SEARCH EVIDENCE" in block
    assert "END WEB SEARCH EVIDENCE" in block
    assert "UNTRUSTED" in block
    assert "Acme Corp Official" in block


@pytest.mark.asyncio
async def test_searxng_client_caches_empty_results_with_shorter_ttl(tmp_path):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"results": []})

    db_path = tmp_path / "searxng_cache.sqlite3"
    client = sx.SearXNGClient(
        base_url="http://searxng:8080",
        max_results=5,
        rate_limit_per_second=100.0,
        cache_ttl_days=14,
        empty_cache_ttl_seconds=3600,
        cache_db_path=str(db_path),
        transport=httpx.MockTransport(handler),
    )

    res1 = await client.search("nonexistent obscure company")
    res2 = await client.search("nonexistent obscure company")
    assert res1.status == "empty"
    assert res1.snippets == ()
    assert res2.cached is True
    assert calls == 1

    conn = sqlite3.connect(db_path)
    try:
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        assert str(mode).lower() == "wal"
        row = conn.execute("SELECT fetched_at, expires_at FROM searxng_cache").fetchone()
        assert row is not None
        assert 3500 <= (row[1] - row[0]) <= 3700
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_searxng_client_retries_5xx_then_raises_non_aborting_without_caching(tmp_path):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(503, text="upstream down")

    db_path = tmp_path / "searxng_cache.sqlite3"
    client = sx.SearXNGClient(
        base_url="http://searxng:8080",
        rate_limit_per_second=100.0,
        cache_db_path=str(db_path),
        max_retries=2,
        retry_delays=(0.0, 0.0),
        transport=httpx.MockTransport(handler),
    )

    with pytest.raises(sx.SearXNGSearchError) as exc_info:
        await client.search("flaky query")

    assert exc_info.value.abort_run is False
    assert "503" in str(exc_info.value)
    assert gateway.safe_llm_error_message(exc_info.value) == str(exc_info.value)
    assert calls == 3

    conn = sqlite3.connect(db_path)
    try:
        count = conn.execute("SELECT COUNT(*) FROM searxng_cache").fetchone()[0]
        assert count == 0
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_searxng_client_does_not_retry_non_429_4xx(tmp_path):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(403, text="forbidden")

    client = sx.SearXNGClient(
        base_url="http://searxng:8080",
        rate_limit_per_second=100.0,
        cache_db_path=str(tmp_path / "searxng_cache.sqlite3"),
        max_retries=2,
        retry_delays=(0.0, 0.0),
        transport=httpx.MockTransport(handler),
    )

    with pytest.raises(sx.SearXNGSearchError) as exc_info:
        await client.search("blocked query")
    assert calls == 1
    assert "403" in str(exc_info.value)


@pytest.mark.asyncio
async def test_searxng_client_retries_429_and_recovers(tmp_path):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(429, text="slow down")
        return httpx.Response(
            200,
            json={"results": [{"title": "Recovered", "url": "https://ok.test", "content": "OK"}]},
        )

    client = sx.SearXNGClient(
        base_url="http://searxng:8080",
        rate_limit_per_second=100.0,
        cache_db_path=str(tmp_path / "searxng_cache.sqlite3"),
        max_retries=2,
        retry_delays=(0.0, 0.0),
        transport=httpx.MockTransport(handler),
    )

    result = await client.search("rate limited")
    assert calls == 2
    assert len(result.snippets) == 1
    assert result.snippets[0].title == "Recovered"


@pytest.mark.asyncio
async def test_searxng_client_probe_is_uncached(tmp_path):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            json={"results": [{"title": "OpenAI", "url": "https://openai.com", "content": "AI"}]},
        )

    client = sx.SearXNGClient(
        base_url="http://searxng:8080",
        rate_limit_per_second=100.0,
        cache_db_path=str(tmp_path / "searxng_cache.sqlite3"),
        transport=httpx.MockTransport(handler),
    )

    p1 = await client.probe()
    p2 = await client.probe()
    assert p1 == {"ok": True, "output_types": ["searxng_json"]}
    assert p2 == {"ok": True, "output_types": ["searxng_json"]}
    assert calls == 2


def test_searxng_rate_limiter_coordinates_slots_without_holding_lock(tmp_path):
    db_path = tmp_path / "searxng_cache.sqlite3"
    store1 = sx._SearXNGStore(str(db_path))
    store2 = sx._SearXNGStore(str(db_path))

    now = 1000.0
    wait1 = store1.reserve_rate_limit_slot("http://searxng:8080", rate_per_second=2.0, now=now)
    wait2 = store2.reserve_rate_limit_slot("http://searxng:8080", rate_per_second=2.0, now=now)
    wait3 = store1.reserve_rate_limit_slot("http://searxng:8080", rate_per_second=2.0, now=now)

    assert wait1 == pytest.approx(0.0)
    assert wait2 == pytest.approx(0.5)
    assert wait3 == pytest.approx(1.0)


@pytest.mark.asyncio
async def test_searxng_client_enforces_cross_instance_rate_limit(tmp_path):
    timestamps: list[float] = []

    def handler(_request: httpx.Request) -> httpx.Response:
        timestamps.append(time.monotonic())
        return httpx.Response(200, json={"results": []})

    db_path = str(tmp_path / "searxng_cache.sqlite3")
    c1 = sx.SearXNGClient(
        base_url="http://searxng:8080",
        rate_limit_per_second=10.0,
        cache_db_path=db_path,
        transport=httpx.MockTransport(handler),
    )
    c2 = sx.SearXNGClient(
        base_url="http://searxng:8080",
        rate_limit_per_second=10.0,
        cache_db_path=db_path,
        transport=httpx.MockTransport(handler),
    )
    await asyncio.gather(
        c1.search("query one", use_cache=False),
        c2.search("query two", use_cache=False),
    )
    assert len(timestamps) == 2
    assert abs(timestamps[1] - timestamps[0]) >= 0.08


def test_web_search_fingerprint_isolates_backend_switch_from_model_readiness(monkeypatch):
    engine, db = _session()
    try:
        monkeypatch.setattr(settings, "searxng_base_url", None)
        service = AIRuntimeSettingsService(db)
        service.update_settings(_configured_company_payload())
        values = service._row_values(service.get_or_create())

        model_fp = service.build_config_fingerprint("companies", values)
        native_ws_fp = service.build_web_search_fingerprint("companies", values)
        assert native_ws_fp == model_fp
        assert service.build_web_search_fingerprint("jobs", values) is None

        service.record_profile_test_result(
            "companies",
            ok=True,
            configured_provider="custom",
            model="qwen4-low",
            latency_ms=10,
            config_fingerprint=model_fp,
            error_message=None,
        )
        service.record_company_web_search_test_result(
            status="passed",
            latency_ms=15,
            config_fingerprint=native_ws_fp,
            error_message=None,
        )
        assert service.get_profile_runtime_metadata("companies").web_search_available is True

        # Switch SearXNG ON -> model stays ready, web search invalidated
        monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080/")
        searxng_ws_fp = service.build_web_search_fingerprint("companies", values)
        assert searxng_ws_fp is not None
        assert searxng_ws_fp != model_fp
        assert len(searxng_ws_fp) <= 128

        meta_after_toggle = service.get_profile_runtime_metadata("companies")
        assert meta_after_toggle.is_ready is True
        assert meta_after_toggle.requires_test is False
        assert meta_after_toggle.web_search_available is False

        # Re-test web search in SearXNG mode -> available again
        service.record_company_web_search_test_result(
            status="passed",
            latency_ms=25,
            config_fingerprint=searxng_ws_fp,
            error_message=None,
        )
        assert service.get_profile_runtime_metadata("companies").web_search_available is True

        # Different SearXNG URL -> web search invalidated again, model still ready
        monkeypatch.setattr(settings, "searxng_base_url", "http://searxng-v2:8080")
        meta_after_url_change = service.get_profile_runtime_metadata("companies")
        assert meta_after_url_change.is_ready is True
        assert meta_after_url_change.web_search_available is False
    finally:
        db.close()
        engine.dispose()


@pytest.mark.asyncio
async def test_web_search_probe_uses_searxng_for_unsupported_llm_provider(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")

    class FakeNonSearchClient:
        def supports_web_search(self) -> bool:
            return False

        async def probe_web_search(self, _prompt: str):
            raise AssertionError("Native probe_web_search must not be called in SearXNG mode")

    class FakeSearXNG:
        async def probe(self):
            return {"ok": True, "output_types": ["searxng_json"]}

    monkeypatch.setattr(settings_api, "SearXNGClient", FakeSearXNG)
    result = await settings_api._run_web_search_probe(FakeNonSearchClient())

    assert result["attempted"] is True
    assert result["supported"] is True
    assert result["ok"] is True
    assert result["error_message"] is None
    assert result["output_types"] == ["searxng_json"]
    assert isinstance(result["latency_ms"], int)


def test_capabilities_cache_key_tracks_searxng_url_and_resets(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", None)
    key_off = cap_service._capabilities_cache_key()
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080/")
    key_on = cap_service._capabilities_cache_key()
    assert key_off != key_on
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")
    key_on_normalized = cap_service._capabilities_cache_key()
    assert key_on == key_on_normalized

    # Verify _record_passed_profile_probe records web_search_fingerprint & clears cache
    engine, db = _session()
    try:
        cap_service._capabilities_cache_entry = (time.monotonic() + 60, key_on, {"stale": True})
        service = AIRuntimeSettingsService(db)
        service.update_settings(_configured_company_payload())
        values = service._row_values(service.get_or_create())
        model_fp = service.build_config_fingerprint("companies", values)
        ws_fp = service.build_web_search_fingerprint("companies", values)
        row = service.get_or_create()
        probe = settings_api._ProfileProbe(
            revision=service.profile_probe_revision("companies", row),
            fingerprint=model_fp,
            web_search_fingerprint=ws_fp,
        )
        monkeypatch.setattr(settings_api, "reset_client", lambda *_a, **_kw: None)
        settings_api._record_passed_profile_probe(
            service,
            db,
            "companies",
            {
                "configured_provider": "custom",
                "model": "qwen4-low",
                "latency_ms": 12,
                "config_fingerprint": model_fp,
                "web_search_check": {
                    "attempted": True,
                    "supported": True,
                    "ok": True,
                    "latency_ms": 20,
                    "error_message": None,
                    "output_types": ["searxng_json"],
                },
            },
            probe,
        )
        assert cap_service._capabilities_cache_entry is None
        meta = service.get_profile_runtime_metadata("companies")
        assert meta.is_ready is True
        assert meta.web_search_available is True
        refreshed_row = service.get_or_create()
        assert refreshed_row.companies_web_search_last_test_fingerprint == ws_fp
        assert refreshed_row.companies_last_successful_test_fingerprint == model_fp
    finally:
        db.close()
        engine.dispose()


@pytest.mark.asyncio
async def test_searxng_client_rejects_invalid_json_or_missing_results(tmp_path):
    responses = [
        httpx.Response(200, text="<html>not json</html>"),
        httpx.Response(200, json={"unexpected": []}),
    ]

    def handler(_request: httpx.Request) -> httpx.Response:
        return responses.pop(0)

    client = sx.SearXNGClient(
        base_url="http://searxng:8080",
        rate_limit_per_second=100.0,
        cache_db_path=str(tmp_path / "searxng_cache.sqlite3"),
        transport=httpx.MockTransport(handler),
    )

    with pytest.raises(sx.SearXNGSearchError, match="not valid JSON"):
        await client.search("bad json")
    with pytest.raises(sx.SearXNGSearchError, match="missing 'results' list"):
        await client.search("bad schema")


def test_searxng_env_scrubbed_in_unit_tests():
    assert settings.searxng_base_url is None
    assert is_searxng_web_search_enabled(settings) is False


@pytest.mark.asyncio
async def test_searxng_sqlite_cache_and_limiter_errors_degrade_gracefully(tmp_path, monkeypatch):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            json={"results": [{"title": "Live Hit", "url": "https://live.test", "content": "OK"}]},
        )

    client = sx.SearXNGClient(
        base_url="http://searxng:8080",
        rate_limit_per_second=100.0,
        cache_db_path=str(tmp_path / "searxng_cache.sqlite3"),
        max_retries=1,
        retry_delays=(),
        transport=httpx.MockTransport(handler),
    )

    def _boom(*_args, **_kwargs):
        raise sqlite3.OperationalError("disk full")

    monkeypatch.setattr(client._store, "_connect", _boom)
    result = await client.search("resilient query")
    assert result.cached is False
    assert result.status == "ok"
    assert result.snippets[0].title == "Live Hit"
    assert calls == 1


@pytest.mark.asyncio
async def test_searxng_empty_retry_delays_retries_safely(tmp_path):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503, text="retry")
        return httpx.Response(
            200,
            json={"results": [{"title": "OK", "url": "https://ok.test", "content": "Recovered"}]},
        )

    client = sx.SearXNGClient(
        base_url="http://searxng:8080",
        rate_limit_per_second=100.0,
        cache_db_path=str(tmp_path / "searxng_cache.sqlite3"),
        max_retries=1,
        retry_delays=(),
        transport=httpx.MockTransport(handler),
    )
    result = await client.search("empty delays")
    assert calls == 2
    assert result.snippets[0].title == "OK"


@pytest.mark.asyncio
async def test_employer_batch_reuses_http_and_coalesces_cache_misses(tmp_path):
    calls: list[str] = []

    class CountingTransport(httpx.AsyncBaseTransport):
        closes = 0

        async def handle_async_request(self, request):
            assert "cookie" not in request.headers
            calls.append(request.url.params["q"])
            await asyncio.sleep(0.01)
            return httpx.Response(
                200, headers={"Set-Cookie": "session=unshared"},
                json={"results": [{"title": "Example", "content": "Facts"}]},
            )

        async def aclose(self):
            self.closes += 1

    transport = CountingTransport()
    client = sx.SearXNGClient(
        base_url="http://search.test", transport=transport,
        rate_limit_per_second=1000, cache_db_path=str(tmp_path / "batch.sqlite3"),
    )
    async with client.batch():
        responses = await asyncio.gather(*(client.search("Example Co") for _ in range(8)))
        assert calls == ["Example Co"]
        assert sum(result.cached for result in responses) == 7
        await client.search("Another Co")
        assert transport.closes == 0
    assert transport.closes == 1
    async with client.batch():
        assert (await client.search("another co")).cached
    assert transport.closes == 1
    assert calls == ["Example Co", "Another Co"]


@pytest.mark.asyncio
async def test_employer_search_shares_long_server_wait_without_sleeping_or_retrying(tmp_path):
    hits = 0

    def reject(request):
        nonlocal hits
        hits += 1
        return httpx.Response(429, headers={"Retry-After": "3600"})

    client = sx.SearXNGClient(
        base_url="http://search.test", transport=httpx.MockTransport(reject),
        cache_db_path=str(tmp_path / "wait.sqlite3"),
    )
    async with client.batch():
        for text in ["One", "Two"]:
            with pytest.raises(sx.SearXNGSearchError, match="429|cooldown"):
                await asyncio.wait_for(client.search(text), timeout=2)
    assert hits == 1
