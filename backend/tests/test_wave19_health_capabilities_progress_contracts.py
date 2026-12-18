from __future__ import annotations

import asyncio
import json
import logging
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from app.api import capabilities as caps_api
from app.api import health as health_api
from app.api import progress as progress_api
from app.api.capabilities import RuntimeCapabilitiesResponse
from app.api.health import HealthDegradedResponse, HealthHealthyResponse
from app.api.progress import ScrapeProgressResponseV1
from app.scraper import proxy_rotation as proxy_mod
from app.search import meilisearch_service as meili_mod
from app.services import runtime_capabilities_service as caps_service


def test_health_endpoint_degradation_cache_isolation_and_invalidation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    app.include_router(health_api.router)
    client = TestClient(app)
    health_api.reset_health_cache()
    try:
        calls = 0

        def _healthy_status(_scope: str = "jobs") -> dict[str, Any]:
            nonlocal calls
            calls += 1
            return {"is_degraded": False, "degradation_reason": None}

        monkeypatch.setattr(health_api, "get_llm_status", _healthy_status)
        r1 = client.get("/health")
        assert r1.status_code == 200
        validated_ok = HealthHealthyResponse.model_validate(r1.json())
        assert validated_ok.status == "healthy"
        assert validated_ok.service == "backend-api"
        assert calls == 2  # jobs + companies

        # Cache hit avoids recomputation within 15s when LLM fingerprint unchanged.
        r2 = client.get("/health")
        assert r2.status_code == 200
        assert r2.json() == r1.json()
        assert calls == 2

        # Swapping get_llm_status callable invalidates _health_cache_key() immediately.
        def _degraded_status(scope: str = "jobs") -> dict[str, Any]:
            if scope == "companies":
                return {"is_degraded": True, "degradation_reason": "rate_limited"}
            return {"is_degraded": True, "degradation_reason": "api_key_invalid"}

        monkeypatch.setattr(health_api, "get_llm_status", _degraded_status)
        r3 = client.get("/health")
        assert r3.status_code == 200
        validated_deg = HealthDegradedResponse.model_validate(r3.json())
        assert validated_deg.status == "degraded"
        assert validated_deg.issues == [
            "Job LLM: api_key_invalid",
            "Company LLM: rate_limited",
        ]

        # Defensive copy: mutating cached dict returned directly must not corrupt cached response.
        direct = health_api.health_check()
        direct["issues"].append("mutated-outside")
        assert health_api.health_check()["issues"] == [
            "Job LLM: api_key_invalid",
            "Company LLM: rate_limited",
        ]
    finally:
        health_api.reset_health_cache()


def test_capabilities_degraded_dependencies_redaction_and_cache_contracts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    app.include_router(caps_api.router)
    client = TestClient(app)
    caps_service.reset_capabilities_cache()
    try:
        closed_sessions = 0

        class _BrokenAndEmptyDb:
            def execute(self, *_a: Any, **_kw: Any) -> Any:
                raise OperationalError("SELECT 1", {}, Exception("db down"))

            def query(self, *_a: Any, **_kw: Any) -> Any:
                return SimpleNamespace(
                    filter=lambda *_f: SimpleNamespace(one_or_none=lambda: None)
                )

            def close(self) -> None:
                nonlocal closed_sessions
                closed_sessions += 1

        monkeypatch.setattr(caps_service, "SessionLocal", lambda: _BrokenAndEmptyDb())

        # Case 1: DB down + Meilisearch client probe error + Prefect disabled with URL credentials + proxy summary failure.
        class _FakeMeiliFailProbe:
            def __init__(self, timeout: int = 1) -> None:
                assert timeout == 1
                self.url = "https://meili-user:meili-secret@meili.local:7700/"
                self.index_name = "jobs_v1"
                self.embedding_backend = "gemini"
                self.has_vector_support = False
                self.client = SimpleNamespace(
                    health=lambda: (_ for _ in ()).throw(TimeoutError("probe timed out"))
                )

            def is_available(self, *, force_check: bool = False) -> bool:
                return False

        monkeypatch.setattr(
            _FakeMeiliFailProbe.is_available,
            "__module__",
            "app.search.meilisearch_service",
        )
        monkeypatch.setattr(
            _FakeMeiliFailProbe.is_available,
            "__qualname__",
            "MeilisearchSyncService.is_available",
        )
        monkeypatch.setattr(meili_mod, "MeilisearchSyncService", _FakeMeiliFailProbe)
        monkeypatch.setattr(
            caps_service,
            "get_prefect_runtime_status",
            lambda: {
                "engine": "prefect",
                "enabled": False,
                "available": False,
                "running": False,
                "status": "disabled",
                "api_url": "https://prefect-user:secret@prefect.internal:4200/api/",
                "ui_url": "https://prefect-user:secret@prefect.internal:4200/",
                "work_pools": {},
                "reason": "prefect_disabled",
            },
        )
        monkeypatch.setattr(
            proxy_mod,
            "get_proxy_policy_summary",
            lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("proxy telemetry error")),
        )
        monkeypatch.setattr(caps_service.settings, "meilisearch_url", "https://meili.local:7700")

        resp = client.get("/capabilities")
        assert resp.status_code == 200
        body = resp.json()
        parsed = RuntimeCapabilitiesResponse.model_validate(body)

        # DB down keeps sources present but marks source_classifications unavailable and closes sessions.
        assert closed_sessions >= 3
        assert body["sources"]["jobsdb"]["source_classifications"] == {
            "available": False,
            "active_top_level_count": 0,
            "reason": "source_classifications_unavailable",
            "error_type": "OperationalError",
        }

        # Missing AppRuntimeSettings row degrades cleanly to profile_not_configured.
        assert parsed.ai is not None
        assert parsed.ai.jobs.available is False
        assert parsed.ai.jobs.reason == "profile_not_configured"
        assert parsed.ai.companies.web_search is not None
        assert parsed.ai.companies.web_search.available is False

        # Meilisearch failure disables semantic/hybrid/recommendations while keeping lexical available=True,
        # and redacts URL credentials cleanly.
        assert parsed.meilisearch is not None
        assert parsed.meilisearch.available is False
        assert parsed.meilisearch.reason == "meilisearch_unavailable"
        assert parsed.meilisearch.url == "https://***@meili.local:7700"
        assert parsed.search is not None
        assert parsed.search.lexical.available is True
        assert parsed.search.lexical.meilisearch_available is False
        assert parsed.search.semantic.available is False
        assert parsed.search.export.hybrid.available is False
        assert parsed.recommendations is not None
        assert parsed.recommendations.similar_jobs.available is False

        # Prefect disabled & URL credential scrubbing + manual run still allowed.
        assert parsed.orchestration is not None
        assert parsed.orchestration.api_url == "https://***@prefect.internal:4200/api"
        assert parsed.scheduler is not None
        assert parsed.scheduler.manual_run_available is True
        assert parsed.crawl_workers is not None
        assert parsed.crawl_workers.headed.available is False
        assert parsed.crawl_workers.headed.reason == "prefect_disabled"

        # Proxy policy falls back to static defaults preserving OfferToday rotating-pool prohibition.
        assert parsed.proxy_policy is not None
        assert parsed.proxy_policy.sources["offertoday"].rotating_pool_forbidden is True

        # Defensive copy: mutating cached response does not affect subsequent calls; use_cache=False works.
        cached = caps_service.build_runtime_capabilities(use_cache=True)
        cached["meilisearch"]["reason"] = "tampered"
        cached_again = caps_service.build_runtime_capabilities(use_cache=True)
        assert cached_again["meilisearch"]["reason"] == "meilisearch_unavailable"

        # Case 2: Blank meilisearch_url and constructor crash envelopes via use_cache=False.
        monkeypatch.setattr(caps_service.settings, "meilisearch_url", "")
        unconfigured = caps_service.build_runtime_capabilities(use_cache=False)
        assert unconfigured["meilisearch"] == {
            "available": False,
            "configured": False,
            "vector_support": False,
            "reason": "meilisearch_not_configured",
        }

        monkeypatch.setattr(caps_service.settings, "meilisearch_url", "http://meili.local:7700")
        monkeypatch.setattr(
            meili_mod,
            "MeilisearchSyncService",
            lambda **_kw: (_ for _ in ()).throw(ConnectionError("refused")),
        )
        ctor_err = caps_service.build_runtime_capabilities(use_cache=False)
        assert ctor_err["meilisearch"]["reason"] == "meilisearch_unavailable:ConnectionError"
    finally:
        caps_service.reset_capabilities_cache()


def test_progress_api_contract_sse_idle_close_and_error_logging(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    app = FastAPI()
    app.include_router(progress_api.router)
    client = TestClient(app, raise_server_exceptions=False)

    empty_payload = {
        "active": {},
        "all": {},
        "backlog": {},
        "has_active": False,
        "has_backlog": False,
    }
    monkeypatch.setattr(progress_api, "_collect_progress_payload", lambda: empty_payload)
    r_ok = client.get("/scrape/progress")
    assert r_ok.status_code == 200
    assert ScrapeProgressResponseV1.model_validate(r_ok.json()).has_active is False

    # DB/collector failure surfaces 500 rather than leaking partial payload.
    monkeypatch.setattr(
        progress_api,
        "_collect_progress_payload",
        lambda: (_ for _ in ()).throw(RuntimeError("db unreachable")),
    )
    assert client.get("/scrape/progress").status_code == 500

    # Summary helper handles missing/None dicts safely.
    assert progress_api._build_progress_stream_summary({}) == {
        "active_count": 0,
        "backlog_count": 0,
        "all_count": 0,
        "has_active": False,
        "has_backlog": False,
    }

    # SSE stream headers + _progress_event_generator idle auto-close and error close logging.
    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr(progress_api.asyncio, "sleep", _no_sleep)
    monkeypatch.setattr(progress_api, "_collect_progress_payload", lambda: empty_payload)

    async def _drain_idle() -> list[str]:
        chunks: list[str] = []
        async for chunk in progress_api._progress_event_generator(
            request_id="req-idle",
            client_stream_id="stream-1",
            max_idle=2,
        ):
            chunks.append(chunk)
        return chunks

    with caplog.at_level(logging.INFO):
        idle_chunks = asyncio.run(_drain_idle())
    assert len(idle_chunks) == 3  # 2 progress polls + final idle-close frame
    final_frame = json.loads(idle_chunks[-1].removeprefix("data: ").strip())
    assert final_frame == {"closed": True, "reason": "idle"}
    assert "PROGRESS_STREAM_OPEN" in caplog.text
    assert "PROGRESS_STREAM_IDLE" in caplog.text
    assert "PROGRESS_STREAM_CLOSE" in caplog.text

    # Error mid-stream still logs PROGRESS_STREAM_CLOSE reason=error in finally.
    caplog.clear()
    active_once = iter([
        {"active": {str(uuid4()): {}}, "all": {}, "backlog": {}, "has_active": True, "has_backlog": False},
    ])

    def _fail_second_poll() -> dict[str, Any]:
        nxt = next(active_once, None)
        if nxt is None:
            raise OperationalError("SELECT 1", {}, Exception("lost db"))
        return nxt

    monkeypatch.setattr(progress_api, "_collect_progress_payload", _fail_second_poll)

    async def _run_err_stream() -> None:
        async for _chunk in progress_api._progress_event_generator(
            request_id="req-err",
            client_stream_id="stream-err",
            max_idle=2,
        ):
            pass

    with caplog.at_level(logging.INFO):
        with pytest.raises(OperationalError):
            asyncio.run(_run_err_stream())
    assert "PROGRESS_STREAM_CLOSE" in caplog.text
    assert "error" in caplog.text

    # HTTP /progress/stream emits SSE headers cleanly when generator finishes after 1 frame.
    async def _one_frame_gen(**_kw: Any):
        yield f"data: {json.dumps(empty_payload)}\n\n"

    monkeypatch.setattr(progress_api, "_progress_event_generator", _one_frame_gen)
    with client.stream("GET", "/scrape/progress/stream?client_stream_id=tab-1") as stream_resp:
        assert stream_resp.status_code == 200
        assert stream_resp.headers["cache-control"] == "no-cache"
        assert stream_resp.headers["x-accel-buffering"] == "no"
        lines = [line for line in stream_resp.iter_lines() if line]
    assert json.loads(lines[0].removeprefix("data: "))["has_active"] is False
