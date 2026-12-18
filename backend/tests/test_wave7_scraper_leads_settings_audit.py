"""Wave 7 TDD regressions for CDP proxy bypass, proxy error redaction, AI URL validation, and SERP JSON shape guards."""

from __future__ import annotations

import json
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.leads.discovery import SerperBraveSerpProvider
from app.models.app_runtime_settings import AppRuntimeSettings
from app.scraper import browser_profile_recovery
from app.scraper.proxy_rotation import ProxyLease, ProxyPoolApiProvider
from app.services.ai_runtime_settings_service import (
    AIRuntimeSettingsService,
    ProfileRuntimeNotReadyError,
    RuntimeSettingsValidationError,
)


def _ai_session():
    engine = create_engine("sqlite:///:memory:")
    AppRuntimeSettings.__table__.create(engine)
    return engine, sessionmaker(bind=engine)()


def test_probe_registry_session_bypasses_http_proxy_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://proxy.invalid:3128")
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.invalid:3128")

    observed_handlers: list[type] = []
    seen_urls: list[str] = []

    class _FakeResponse:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self) -> bytes:
            return json.dumps({"Browser": "Chrome/131"}).encode("utf-8")

    class _FakeOpener:
        def open(self, url: str, timeout: float = 0.0):
            seen_urls.append(url)
            return _FakeResponse()

    def _fake_build_opener(*handlers):
        for h in handlers:
            observed_handlers.append(type(h))
        return _FakeOpener()

    monkeypatch.setattr(
        browser_profile_recovery,
        "build_opener",
        _fake_build_opener,
        raising=False,
    )
    session = SimpleNamespace(debug_port=47888)
    state = browser_profile_recovery._probe_registry_session(session)

    assert state == browser_profile_recovery.LIVENESS_LIVE
    assert seen_urls == ["http://127.0.0.1:47888/json/version"]
    assert browser_profile_recovery.ProxyHandler in observed_handlers


@pytest.mark.asyncio
async def test_proxy_pool_api_provider_redacts_credentials_in_http_errors_and_passes_timeout() -> None:
    seen_timeouts: list[object] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        seen_timeouts.append(request.extensions.get("timeout"))
        return httpx.Response(502, request=request, text="upstream error")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        pool = ProxyPoolApiProvider(
            api_base_url="http://pool_user:pool_secret@pool.internal:5010",
            get_path="/get",
            delete_path="/delete",
            client=client,
            timeout_s=12.5,
        )
        with pytest.raises(httpx.HTTPStatusError) as acquire_exc:
            await pool.acquire_lease()
        assert "pool_secret" not in str(acquire_exc.value)
        assert "pool_user" not in str(acquire_exc.value)
        assert "pool_secret" not in str(acquire_exc.value.request.url)
        assert seen_timeouts[-1] == {"connect": 12.5, "pool": 12.5, "read": 12.5, "write": 12.5}

        lease = ProxyLease(
            proxy_url="http://lease_user:lease_secret@10.0.0.1:8080",
            provider_name="pool_api",
            identity="http://***@10.0.0.1:8080",
        )
        with pytest.raises(httpx.HTTPStatusError) as quarantine_exc:
            await pool.quarantine(lease)
        err_text = str(quarantine_exc.value)
        assert "lease_secret" not in err_text
        assert "lease_user" not in err_text
        assert "pool_secret" not in err_text
        assert "lease_secret" not in str(quarantine_exc.value.request.url)
        parsed = urlsplit(str(quarantine_exc.value.request.url))
        assert parse_qs(parsed.query).get("proxy") == ["http://***@10.0.0.1:8080"]


@pytest.mark.parametrize(
    "bad_url",
    [
        "file://localhost/etc/passwd",
        "javascript://example.com/%0aalert(1)",
        "ftp://files.example.com/v1",
        "https://user:secret@api.example.com/v1",
        "https://api.example.com:99999/v1",
        "https://api.example.com:notaport/v1",
        "https://api.example.com/v1\nX-Injected: 1",
    ],
)
def test_ai_runtime_settings_rejects_unsafe_or_malformed_base_urls(bad_url: str) -> None:
    engine, db = _ai_session()
    try:
        service = AIRuntimeSettingsService(db)
        payload = {
            "llm_provider": "custom",
            "custom_api_key": "sk-test",
            "custom_model": "gpt-4o-mini",
            "custom_base_url": bad_url,
            "custom_api_format": "openai_chat_completions",
        }
        with pytest.raises(RuntimeSettingsValidationError) as exc_info:
            service.update_settings(payload)
        assert any(err["loc"] == ["custom_base_url"] for err in exc_info.value.errors)

        draft = service.draft_profile_values_from_payload("jobs", payload)
        with pytest.raises(ProfileRuntimeNotReadyError) as draft_exc:
            service.build_draft_client("jobs", draft)
        assert draft_exc.value.code == "profile_invalid_url"
    finally:
        db.close()
        engine.dispose()


def test_ai_runtime_settings_allows_local_http_and_https_endpoints() -> None:
    assert AIRuntimeSettingsService._is_valid_url("http://localhost:11434/v1") is True
    assert AIRuntimeSettingsService._is_valid_url("http://127.0.0.1:4000") is True
    assert AIRuntimeSettingsService._is_valid_url("https://api.anthropic.com") is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("provider_name", "payload"),
    [
        ("serper", ["unexpected", "list"]),
        ("serper", {"organic": "not-a-list"}),
        ("brave", None),
        ("brave", {"web": "not-a-dict"}),
        ("brave", {"web": {"results": "not-a-list"}}),
    ],
)
async def test_serper_brave_provider_handles_non_dict_or_malformed_json_shapes(
    provider_name: str,
    payload: object,
) -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=json.dumps(payload).encode("utf-8"),
            headers={"content-type": "application/json"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = SerperBraveSerpProvider(
            provider=provider_name,
            serper_api_key="serper-key",
            brave_search_api_key="brave-key",
            serp_client=client,
            hydrate_public_posts=False,
        )
        results = await provider.discover(["hiring hong kong"])
        assert results == []
