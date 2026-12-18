"""Wave 15G regression tests for Prefect deployment races and retry/timeout guards (Refs #606)."""

from __future__ import annotations

import json
import logging
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest

from app.workflows.prefect_runtime import PrefectOrchestrator
from app.workflows.schedule_sync import (
    build_schedule_deployment_name,
    remove_schedule_deployment,
    sync_schedule_deployment,
)


def _dummy_schedule() -> Any:
    return cast(
        Any,
        SimpleNamespace(
            id=uuid4(),
            source_site="jobsdb",
            cron_expression="0 9 * * *",
            timezone="Asia/Hong_Kong",
            lifecycle_state="active",
            is_active=True,
        ),
    )


def test_sync_schedule_deployment_recovers_from_409_create_race() -> None:
    schedule = _dummy_schedule()
    slug = build_schedule_deployment_name(schedule.id)
    calls: list[tuple[str, str]] = []
    target_get_count = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal target_get_count
        calls.append((request.method, request.url.path))
        if request.method == "GET" and request.url.path.endswith(f"/{slug}"):
            target_get_count += 1
            if target_get_count == 1:
                return httpx.Response(404)
            return httpx.Response(
                200,
                json={"id": "dep-raced-123", "name": slug, "flow_id": "flow-sched"},
            )
        if request.method == "GET" and request.url.path.endswith("/scheduled-automation-dispatch"):
            return httpx.Response(
                200,
                json={
                    "id": "dep-base",
                    "name": "scheduled-automation-dispatch",
                    "flow_id": "flow-sched",
                    "work_pool_name": "default",
                },
            )
        if request.method == "POST" and request.url.path.endswith("/deployments/"):
            return httpx.Response(409, json={"detail": "Deployment already exists"})
        if request.method == "PATCH" and request.url.path.endswith("/deployments/dep-raced-123"):
            body = json.loads(request.content.decode("utf-8"))
            assert body["paused"] is False
            assert body["parameters"] == {"automation_id": str(schedule.id)}
            assert len(body["schedules"]) == 1
            return httpx.Response(200, json={"id": "dep-raced-123"})
        raise AssertionError(f"Unexpected Prefect call: {request.method} {request.url.path}")

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    orchestrator = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        http_client=client,
    )
    try:
        summary = sync_schedule_deployment(schedule, orchestrator=orchestrator)
    finally:
        client.close()

    assert summary["synced"] is True
    assert summary["reason"] is None
    assert target_get_count == 2
    assert any(method == "PATCH" and path.endswith("/dep-raced-123") for method, path in calls)


def test_sync_schedule_deployment_reports_missing_id_if_409_refetch_404() -> None:
    schedule = _dummy_schedule()
    slug = build_schedule_deployment_name(schedule.id)

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith(f"/{slug}"):
            return httpx.Response(404)
        if request.method == "GET" and request.url.path.endswith("/scheduled-automation-dispatch"):
            return httpx.Response(
                200,
                json={"id": "dep-base", "name": "scheduled-automation-dispatch", "flow_id": "flow-sched"},
            )
        if request.method == "POST" and request.url.path.endswith("/deployments/"):
            return httpx.Response(409)
        raise AssertionError(f"Unexpected call: {request.method} {request.url.path}")

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    orchestrator = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        http_client=client,
    )
    try:
        summary = sync_schedule_deployment(schedule, orchestrator=orchestrator)
    finally:
        client.close()

    assert summary["synced"] is False
    assert summary["reason"] == "deployment_id_missing"


def test_remove_schedule_deployment_treats_404_delete_as_idempotent_success() -> None:
    automation_id = uuid4()
    slug = build_schedule_deployment_name(automation_id)

    def _handler_404(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith(f"/{slug}"):
            return httpx.Response(200, json={"id": "dep-gone"})
        if request.method == "DELETE" and request.url.path.endswith("/deployments/dep-gone"):
            return httpx.Response(404)
        raise AssertionError(f"Unexpected call: {request.method} {request.url.path}")

    client_404 = httpx.Client(transport=httpx.MockTransport(_handler_404))
    orch_404 = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        http_client=client_404,
    )
    try:
        assert remove_schedule_deployment(automation_id, orchestrator=orch_404) is True
    finally:
        client_404.close()

    def _handler_500(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith(f"/{slug}"):
            return httpx.Response(200, json={"id": "dep-err"})
        if request.method == "DELETE":
            return httpx.Response(500)
        raise AssertionError(f"Unexpected call: {request.method} {request.url.path}")

    client_500 = httpx.Client(transport=httpx.MockTransport(_handler_500))
    orch_500 = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        http_client=client_500,
    )
    try:
        assert remove_schedule_deployment(automation_id, orchestrator=orch_500) is False
    finally:
        client_500.close()


@pytest.mark.parametrize("bad_timeout", [0.0, -3.5, float("nan"), float("inf")])
def test_prefect_orchestrator_falls_back_on_non_positive_or_non_finite_timeout(
    bad_timeout: float,
) -> None:
    orchestrator = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        timeout_seconds=bad_timeout,
    )
    assert orchestrator.timeout_seconds == 2.0
    owned = orchestrator._client()
    owned.close()

    valid = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        timeout_seconds=4.5,
    )
    assert valid.timeout_seconds == 4.5
    valid_client = valid._client()
    valid_client.close()


def test_sync_browser_worker_concurrency_limit_logs_warning_on_unexpected_status(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="internal server error")

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    orchestrator = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        http_client=client,
    )
    try:
        with caplog.at_level(logging.WARNING, logger="app.workflows.prefect_runtime"):
            synced = orchestrator.sync_browser_worker_concurrency_limit(3)
    finally:
        client.close()

    assert synced is False
    assert any("status=500" in rec.message for rec in caplog.records)
