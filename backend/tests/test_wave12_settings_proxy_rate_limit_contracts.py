"""Wave 12E unit contracts for settings lifecycle, proxy policy, retry-after, and HTTP isolation."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import settings as settings_api
from app.database import Base, get_db
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.crawl_job import CrawlJob
from app.models.scraper_pacing_settings import ScraperPacingSettings
from app.scraper.http_clients import CrawlHttpClients, crawl_http_clients, request_clients
from app.scraper.proxy_rotation import (
    InMemoryProxyHealthService,
    ProxyLease,
    ProxyLeaseUnavailableError,
    ProxySelectionPolicy,
    RotatingGatewayProxyProvider,
    SourceProxyPolicy,
    SourceProxyRuntime,
    StaticProxyProvider,
    get_proxy_policy_summary,
)
from app.scraper.retry_after import (
    RetryWindow,
    manual_retry_deadline,
    retry_after_seconds,
    server_wait_message,
)
from app.services import ai_runtime_settings_service as runtime_service
from app.services.ai_runtime_settings_service import (
    AIRuntimeSettingsService,
    ProfileRuntimeNotReadyError,
)


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_for_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


@contextmanager
def _settings_sqlite_session() -> Iterator[tuple[Session, sessionmaker[Session]]]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = (
        AppRuntimeSettings.__table__,
        ScraperPacingSettings.__table__,
        CrawlJob.__table__,
    )
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine, autocommit=False, autoflush=False)
    db = factory()
    try:
        yield db, factory
    finally:
        db.close()
        engine.dispose()


def _make_settings_test_client(factory: sessionmaker[Session]) -> TestClient:
    app = FastAPI()
    app.include_router(settings_api.router)

    def _override_db() -> Iterator[Session]:
        with factory() as db:
            yield db

    app.dependency_overrides[get_db] = _override_db
    return TestClient(app)


def test_ai_runtime_settings_readiness_gates_scope_isolation_and_unreadable_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("app.security.secret_cipher.settings.app_secret_key", "key-alpha")
    with _settings_sqlite_session() as (db, _factory):
        service = AIRuntimeSettingsService(db)

        with pytest.raises(ProfileRuntimeNotReadyError) as unconfigured_exc:
            service.ensure_profile_runtime_ready("jobs")
        assert unconfigured_exc.value.code == "profile_not_configured"

        # Configure jobs + companies custom profiles
        service.update_settings(
            {
                "llm_provider": "custom",
                "custom_base_url": "https://jobs.example.com/v1",
                "custom_model": "model-jobs-v1",
                "custom_api_key": "sk-jobs-secret-1234",
                "custom_api_format": "openai_responses",
                "company_llm_provider": "custom",
                "company_custom_base_url": "https://companies.example.com/v1",
                "company_custom_model": "model-co-v1",
                "company_custom_api_key": "sk-co-secret-5678",
                "company_custom_api_format": "openai_responses",
            }
        )
        db.commit()

        with pytest.raises(ProfileRuntimeNotReadyError) as requires_test_exc:
            service.ensure_profile_runtime_ready("jobs")
        assert requires_test_exc.value.code == "profile_requires_test"

        # Pass both probes with matching fingerprints
        jobs_fp = service.build_config_fingerprint("jobs", service._row_values(service.get_or_create()))
        co_fp = service.build_config_fingerprint(
            "companies", service._row_values(service.get_or_create())
        )
        service.record_profile_test_result(
            "jobs",
            ok=True,
            configured_provider="custom",
            model="model-jobs-v1",
            latency_ms=42,
            config_fingerprint=jobs_fp,
            error_message=None,
        )
        service.record_profile_test_result(
            "companies",
            ok=True,
            configured_provider="custom",
            model="model-co-v1",
            latency_ms=55,
            config_fingerprint=co_fp,
            error_message=None,
        )
        db.commit()

        assert service.ensure_profile_runtime_ready("jobs").custom_model == "model-jobs-v1"
        assert service.ensure_profile_runtime_ready("companies").custom_model == "model-co-v1"

        # Updating only jobs model resets jobs status to untested while preserving companies readiness & encrypted key
        prior_encrypted_key = service.get_or_create().custom_api_key
        assert prior_encrypted_key and prior_encrypted_key.startswith("enc:v1:")
        service.update_settings({"custom_model": "model-jobs-v2", "custom_api_key": None})
        db.commit()
        row = service.get_or_create()
        assert row.jobs_last_test_status == "untested"
        assert row.companies_last_test_status == "passed"
        assert row.custom_api_key == prior_encrypted_key
        assert service.ensure_profile_runtime_ready("companies").custom_model == "model-co-v1"

        # Recording a failure on an untested config still keeps requires_test=True;
        # once that fingerprint has previously passed and a subsequent re-test fails,
        # ensure_profile_runtime_ready blocks with profile_test_failed.
        new_jobs_fp = service.build_config_fingerprint("jobs", service._row_values(row))
        service.record_profile_test_result(
            "jobs",
            ok=True,
            configured_provider="custom",
            model="model-jobs-v2",
            latency_ms=30,
            config_fingerprint=new_jobs_fp,
            error_message=None,
        )
        service.record_profile_test_result(
            "jobs",
            ok=False,
            configured_provider="custom",
            model="model-jobs-v2",
            latency_ms=None,
            config_fingerprint=new_jobs_fp,
            error_message="401 invalid API key",
        )
        db.commit()
        with pytest.raises(ProfileRuntimeNotReadyError) as failed_exc:
            service.ensure_profile_runtime_ready("jobs")
        assert failed_exc.value.code == "profile_test_failed"

        # Key rotation without decryptable old secret keeps ciphertext, resets to requires_test, surfaces error
        monkeypatch.setattr("app.security.secret_cipher.settings.app_secret_key", "key-beta-rotated")
        with pytest.raises(ProfileRuntimeNotReadyError) as unreadable_exc:
            service.ensure_profile_runtime_ready("companies")
        assert unreadable_exc.value.code == "profile_requires_test"

        # Invalid web-search test status guard
        with pytest.raises(ValueError, match="Unsupported Web Search test status"):
            service.record_company_web_search_test_result(
                status="bogus",
                latency_ms=10,
                config_fingerprint=co_fp,
                error_message=None,
            )

        # Draft client builder missing-required and unsupported provider guards
        with pytest.raises(ProfileRuntimeNotReadyError) as unsupported_exc:
            service.build_draft_client("jobs", {"llm_provider": "unknown_vendor"})
        assert unsupported_exc.value.code == "profile_invalid_provider"

        with pytest.raises(ProfileRuntimeNotReadyError) as missing_req_exc:
            service.build_draft_client("jobs", {"llm_provider": "anthropic", "anthropic_model": "claude-3"})
        assert missing_req_exc.value.code == "profile_missing_settings"


def test_settings_api_ai_rollback_probe_failure_and_pacing_endpoints(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("app.security.secret_cipher.settings.app_secret_key", "api-test-key")
    with _settings_sqlite_session() as (db, factory):
        monkeypatch.setattr(runtime_service, "SessionLocal", factory)
        service = AIRuntimeSettingsService(db)
        service.update_settings(
            {
                "llm_provider": "custom",
                "custom_base_url": "https://good.example.com/v1",
                "custom_model": "good-model",
                "custom_api_key": "sk-super-secret-value",
                "custom_api_format": "openai_responses",
            }
        )
        db.commit()

        with _make_settings_test_client(factory) as client:
            # Invalid PUT rolls back cleanly without mutating persisted settings
            bad_put = client.put(
                "/api/settings/ai",
                json={"custom_base_url": "javascript:alert(1)"},
            )
            assert bad_put.status_code == 422
            after_get = client.get("/api/settings/ai")
            assert after_get.status_code == 200
            assert (
                after_get.json()["persisted_config"]["custom"]["base_url"]
                == "https://good.example.com/v1"
            )

            # Failed test probe returns 422, persists failed metadata, and never leaks API key
            def _boom_client(_self: Any, _scope: str, _values: dict[str, Any]) -> Any:
                raise RuntimeError("boom contacting sk-super-secret-value")

            monkeypatch.setattr(
                AIRuntimeSettingsService,
                "build_draft_client",
                _boom_client,
            )
            bad_test = client.post(
                "/api/settings/ai/test",
                json={"scope": "jobs", "profile": {"llm_provider": "custom"}},
            )
            assert bad_test.status_code == 422
            detail = bad_test.json()["detail"]
            assert detail["ok"] is False
            assert detail["config_fingerprint"]
            assert "sk-super-secret-value" not in detail["error_message"]

            with factory() as verify_db:
                saved = verify_db.get(AppRuntimeSettings, 1)
                assert saved is not None
                assert saved.jobs_last_test_status == "failed"

            # Scraper pacing preset, reset, budget update & unknown source 422
            monkeypatch.setattr(
                settings_api,
                "_mirror_browser_budget_to_prefect_best_effort",
                lambda _budget: None,
            )
            budget_resp = client.put(
                "/api/settings/scraper-pacing/browser-budget",
                json={"global_browser_worker_budget": 3},
            )
            assert budget_resp.status_code == 200
            assert budget_resp.json()["global_browser_worker_budget"] == 3

            polite_resp = client.post("/api/settings/scraper-pacing/jobsdb/polite-preset")
            assert polite_resp.status_code == 200
            assert polite_resp.json()["source_site"] == "jobsdb"

            balanced_resp = client.post("/api/settings/scraper-pacing/jobsdb/balanced-preset")
            assert balanced_resp.status_code == 200
            assert balanced_resp.json()["source_site"] == "jobsdb"

            reset_resp = client.post("/api/settings/scraper-pacing/jobsdb/reset")
            assert reset_resp.status_code == 200

            unknown_source = client.post("/api/settings/scraper-pacing/not_a_board/polite-preset")
            assert unknown_source.status_code == 422


def test_retry_after_parsing_manual_deadlines_and_retry_window_restore() -> None:
    now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC)
    assert retry_after_seconds(None, now=now) is None
    assert retry_after_seconds("   ", now=now) is None
    assert retry_after_seconds("45", now=now) == 45.0
    assert retry_after_seconds("9" * 500, now=now) == float("inf")
    assert retry_after_seconds("Fri, 18 Dec 2026 12:01:30 GMT", now=now) == 90.0
    assert retry_after_seconds("Fri, 18 Dec 2026 11:59:00 GMT", now=now) == 0.0
    assert retry_after_seconds("not-a-valid-header", now=now) is None

    assert manual_retry_deadline({"evidence": {}}) is None
    assert manual_retry_deadline({"evidence": {"retry_after_utc": "2026-12-18T12:05:00"}}) is None

    future_iso = (datetime.now(UTC) + timedelta(minutes=5)).isoformat()
    past_iso = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
    assert server_wait_message({"evidence": {"retry_after_utc": past_iso}}) is None
    msg = server_wait_message({"evidence": {"retry_after_utc": future_iso}})
    assert msg is not None and "Retry after " in msg

    window = RetryWindow("jobsdb")
    assert window.remaining() == 0.0
    assert window.resume_deadline() is None
    window.observe("25")
    window.defer(5.0)  # Must keep the larger 25s wait, not shrink it
    assert 20.0 <= window.remaining() <= 25.5
    persisted_deadline = window.resume_deadline()
    assert persisted_deadline is not None

    restored = RetryWindow("jobsdb")
    restored.restore_deadline(persisted_deadline)
    assert restored.remaining() > 15.0
    restored.restore_deadline("corrupt-timestamp")
    assert restored.remaining() > 15.0

    # Overflow clamp produces datetime.max instead of crashing
    window.defer(1e20)
    assert window.resume_deadline() == datetime.max.replace(tzinfo=UTC).isoformat()


async def test_proxy_policy_selection_exhaustion_quarantine_and_summary_redaction() -> None:
    # OfferToday strict bans
    with pytest.raises(ValueError, match="does not allow proxy mode 'rotating_request'"):
        SourceProxyPolicy(source_site="offertoday", mode="rotating_request")
    with pytest.raises(ValueError, match="cannot attach|rejects rotating"):
        SourceProxyPolicy(source_site="offertoday", mode="direct_or_static_only").validate_provider(
            RotatingGatewayProxyProvider(
                gateway_url_template="http://user:pass@gw.example.com:8080/r/{session_id}",
                source_site="offertoday",
            )
        )
    with pytest.raises(ValueError, match="sticky_ttl_minutes"):
        SourceProxyPolicy(source_site="jobsdb", mode="sticky_session", sticky_ttl_minutes=0)
    with pytest.raises(ValueError, match="direct mode"):
        SourceProxyPolicy(source_site="jobsdb", mode="direct").validate_provider(
            StaticProxyProvider(proxy_url="http://user:pass@proxy.example.com:8080")
        )

    class _AlternatingProvider:
        def __init__(self, leases: list[ProxyLease]) -> None:
            self._leases = leases
            self._idx = 0

        async def acquire_lease(self) -> ProxyLease:
            lease = self._leases[self._idx % len(self._leases)]
            self._idx += 1
            return lease

        async def quarantine(self, _lease: ProxyLease) -> None:
            return None

    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    health = InMemoryProxyHealthService(quarantine_minutes_challenge=15)
    non_https = ProxyLease(
        proxy_url="socks5://u:p@s1.example:1080",
        provider_name="pool",
        identity="exit-1",
        metadata={"https_capable": False},
    )
    bad_exit = ProxyLease(
        proxy_url="http://u:p@s2.example:8080",
        provider_name="pool",
        identity="exit-2",
        metadata={"https_capable": True},
    )
    good_exit = ProxyLease(
        proxy_url="http://u:p@s3.example:8080",
        provider_name="pool",
        identity="exit-3",
        metadata={"https_capable": True},
    )
    health.record_challenge(bad_exit, now=now, immediate=True)

    policy = ProxySelectionPolicy(require_https_capable=True, max_provider_attempts=4, source_site="ctgoodjobs")
    chosen = await policy.acquire_lease(_AlternatingProvider([non_https, bad_exit, good_exit]), health, now=now)
    assert chosen.identity == "exit-3"

    # Exhausting max_provider_attempts across only quarantined leases raises ProxyLeaseUnavailableError
    with pytest.raises(ProxyLeaseUnavailableError, match="CTGoodJobs"):
        await policy.acquire_lease(_AlternatingProvider([non_https, bad_exit]), health, now=now)

    # Challenge quarantine clears active sticky lease and increments quarantine metrics
    runtime = SourceProxyRuntime(
        source_site="jobsdb",
        mode="sticky_session",
        provider=StaticProxyProvider(proxy_url="http://secret_user:secret_pass@hk-proxy.example:8080", identity="hk-1"),
        health_service=health,
        clock=lambda: now,
    )
    sticky = await runtime.acquire_lease()
    assert sticky is not None and runtime.current_lease_id == sticky.lease_id
    await runtime.report_challenge(stage="detail_page", lease=sticky, immediate=True)
    assert runtime.active_sticky_lease is None
    snapshot = runtime.metrics_snapshot()
    assert snapshot["proxy_quarantined_total"] == 1
    assert snapshot["proxy_metrics_by_stage"]["detail_page"]["proxy_requests_challenge"] == 1

    # Summary redacts embedded credentials across source policies
    class _DummyCfg:
        proxy_residential_gateway_url = "http://res_user:res_pass@gw.example:9000/{session_id}"
        offertoday_proxy_mode = "direct_or_static_only"
        offertoday_static_proxy_url = "http://ot_user:ot_pass@hk.example:8080?token=xyz"
        ctgoodjobs_proxy_mode = "rotating_request"
        ctgoodjobs_proxy_enabled = True
        ctgoodjobs_proxy_provider = "pool_api"
        ctgoodjobs_proxy_pool_api_base_url = "http://pool_u:pool_p@pool.internal:8000/api?key=1"
        jobsdb_proxy_mode = "sticky_session"

    summary = get_proxy_policy_summary(_DummyCfg(), runtimes={"jobsdb": runtime}, now=now)
    ot_endpoint = summary["offertoday"]["endpoint"]
    assert ot_endpoint and "ot_pass" not in ot_endpoint and not parse_qs(urlsplit(ot_endpoint).query)
    ct_endpoint = summary["ctgoodjobs"]["endpoint"]
    assert ct_endpoint and "pool_p" not in ct_endpoint


async def test_crawl_http_clients_isolation_and_contextvar_scoping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9999")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9999")

    outer_registry = request_clients()
    with crawl_http_clients():
        scoped = request_clients()
        assert scoped is not outer_registry
        client = await scoped.create(timeout=5.0)
        try:
            assert client.trust_env is False
        finally:
            await client.aclose()

        explicit_client = await scoped.create(trust_env=True, timeout=5.0)
        try:
            assert explicit_client.trust_env is True
        finally:
            await explicit_client.aclose()

    assert request_clients() is not scoped
    assert isinstance(CrawlHttpClients(), CrawlHttpClients)
