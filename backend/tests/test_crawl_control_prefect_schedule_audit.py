from __future__ import annotations

import json
from types import SimpleNamespace
from uuid import uuid4

import httpx
from pydantic import ValidationError
import pytest

from app.crawl_control.automation_contracts import AutomationConfigurationV1
from app.crawl_control.contracts import AuthoredCrawlScopeV1, ListingSettingsV1
from app.workflows import schedule_sync
from app.workflows.prefect_runtime import PrefectOrchestrator


def test_prefect_orchestrator_default_client_disables_trust_env_under_socks_proxy(
    monkeypatch,
):
    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:7890")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:7890")

    orch = PrefectOrchestrator(api_url="http://prefect.local/api", enabled=True)
    client = orch._client()
    try:
        assert client.trust_env is False
    finally:
        client.close()


@pytest.mark.parametrize(
    "bad_api_url",
    ["http://exa mple.com:bad/api", "bad url\n"],
)
def test_prefect_runtime_and_schedule_sync_handle_invalid_url_gracefully(bad_api_url):
    orch = PrefectOrchestrator(api_url=bad_api_url, enabled=True)

    status_payload = orch.get_runtime_status()
    assert status_payload["available"] is False
    assert status_payload["status"] == "unreachable"

    assert orch.request_flow_cancellation("flow-1", message="cancel") is None
    assert orch.get_flow_run_state_type("flow-1") is None
    assert orch.pause_crawl_flow_run("flow-1") is False
    assert orch.request_crawl_resume("flow-1") is None
    assert orch.sync_browser_worker_concurrency_limit(4) is False

    fake_automation = SimpleNamespace(
        id=uuid4(),
        source_site="jobsdb",
        cron_expression="0 * * * *",
        timezone="UTC",
        lifecycle_state="active",
        is_active=True,
    )
    sync_summary = schedule_sync.sync_schedule_deployment(
        fake_automation, orchestrator=orch
    )
    assert sync_summary["synced"] is False
    assert "prefect_sync_failed:" in str(sync_summary["reason"])

    assert schedule_sync.remove_schedule_deployment(uuid4(), orchestrator=orch) is False

    social_summary = schedule_sync.sync_social_capture_schedule(
        SimpleNamespace(schedule_enabled=True, cron_expression="0 * * * *", timezone="UTC"),
        orchestrator=orch,
    )
    assert social_summary["synced"] is False
    assert "prefect_sync_failed:" in str(social_summary["reason"])


def test_prefect_runtime_and_schedule_sync_tolerate_non_dict_json_responses():
    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/health"):
            return httpx.Response(200, json={"ok": True})
        if request.url.path.endswith("/work_pools/filter"):
            return httpx.Response(200, json=["unexpected-string", {"name": "default", "status": "READY", "is_paused": False}])
        return httpx.Response(200, json=["not-a-dict"])

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    orch = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        http_client=client,
    )
    try:
        runtime_status = orch.get_runtime_status()
        assert runtime_status["available"] is True
        assert runtime_status["work_pools"]["default"]["available"] is True

        fake_automation = SimpleNamespace(
            id=uuid4(),
            source_site="jobsdb",
            cron_expression="0 * * * *",
            timezone="UTC",
            lifecycle_state="active",
            is_active=True,
        )
        sync_res = schedule_sync.sync_schedule_deployment(
            fake_automation, orchestrator=orch
        )
        assert sync_res["synced"] is False
        assert sync_res["reason"] == "deployment_id_missing"
        assert (
            schedule_sync.remove_schedule_deployment(uuid4(), orchestrator=orch)
            is False
        )
        social_res = schedule_sync.sync_social_capture_schedule(
            SimpleNamespace(schedule_enabled=True, cron_expression="0 * * * *", timezone="UTC"),
            orchestrator=orch,
        )
        assert social_res["synced"] is False
        assert social_res["reason"] == "deployment_id_missing"
    finally:
        client.close()


def test_sync_browser_worker_concurrency_limit_recovers_from_404_then_409_create_race():
    calls: list[tuple[str, dict | None]] = []
    patch_attempts = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal patch_attempts
        body = json.loads(request.content.decode()) if request.content else None
        calls.append((request.method, body))
        if request.method == "PATCH":
            patch_attempts += 1
            if patch_attempts == 1:
                return httpx.Response(404, json={"detail": "not found"})
            return httpx.Response(200, json={"name": "browser-workers", "limit": 6})
        if request.method == "POST":
            return httpx.Response(409, json={"detail": "already exists"})
        raise AssertionError(f"Unexpected method: {request.method}")

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    orch = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        http_client=client,
    )
    try:
        assert orch.sync_browser_worker_concurrency_limit(6) is True
        assert [method for method, _ in calls] == ["PATCH", "POST", "PATCH"]
        assert calls[-1][1] == {"limit": 6, "active": True}
    finally:
        client.close()


def test_cron_and_timezone_validation_handles_empty_and_padded_inputs():
    tz = schedule_sync.validate_cron_expression("  0 9 * * 1-5  ", " Asia/Hong_Kong ")
    assert str(tz) == "Asia/Hong_Kong"

    with pytest.raises(ValueError, match="Invalid timezone"):
        schedule_sync.validate_cron_expression("0 9 * * 1-5", "")
    with pytest.raises(ValueError, match="Invalid timezone"):
        schedule_sync.validate_cron_expression("0 9 * * 1-5", "   ")

    cfg = AutomationConfigurationV1(
        name="  JobsDB Daily  ",
        cron_expression="  0 9 * * 1-5  ",
        timezone=" Asia/Hong_Kong ",
        scope=AuthoredCrawlScopeV1(source_site="jobsdb", mode="all"),
        listing_settings=ListingSettingsV1(
            crawl_mode="headless",
            page_depth=2,
            run_page_cap=50,
        ),
    )
    assert cfg.cron_expression == "0 9 * * 1-5"
    assert cfg.timezone == "Asia/Hong_Kong"

    with pytest.raises(ValidationError):
        AutomationConfigurationV1(
            name="Blank Cron",
            cron_expression="         ",
            timezone="UTC",
            scope=AuthoredCrawlScopeV1(source_site="jobsdb", mode="all"),
            listing_settings=ListingSettingsV1(
                crawl_mode="headless",
                page_depth=2,
                run_page_cap=50,
            ),
        )
