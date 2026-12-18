"""Unit tests for Wave 10G crawl_control and AI circuit-breaker/timeout edge cases."""

from __future__ import annotations

import asyncio
import math
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.ai.gateway import (
    GatewayLLMClient,
    LLMUpstreamError,
    _extract_retry_after_seconds,
    _resolve_positive_timeout,
    _resolve_positive_token_budget,
)
from app.ai.system_one import (
    ChoiceQuestion,
    NativeSystemOneClient,
    SystemOneRequest,
)
from app.crawl_control.errors import (
    CrawlTaskNotFoundError,
    DispatchPlanStaleError,
    FailedAttentionRevisionConflictError,
    FailedAttentionStateInvalidError,
)
from app.crawl_control.failed_run_attention import (
    FAILED_ATTENTION_DISMISSED_EVENT_TYPE,
    FAILED_RUN_EVENT_TYPE,
    FailedAttentionState,
    FailedRunAttentionService,
    project_failed_attention_state,
)
from app.crawl_control.runtime_authority import (
    _resolve_expected_source_site,
    load_worker_startup_input,
)
from app.database import Base
from app.models.crawl_job import CrawlJob, CrawlJobEvent


def _crawl_session_factory() -> sessionmaker[Any]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[CrawlJob.__table__, CrawlJobEvent.__table__],
    )
    return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_project_failed_attention_state_handles_malformed_and_retriggered_failures() -> None:
    events = [
        SimpleNamespace(event_type=FAILED_RUN_EVENT_TYPE, sequence_no=2, payload={}),
        SimpleNamespace(
            event_type=FAILED_ATTENTION_DISMISSED_EVENT_TYPE,
            sequence_no=3,
            payload="not-a-dict",
        ),
        SimpleNamespace(
            event_type=FAILED_ATTENTION_DISMISSED_EVENT_TYPE,
            sequence_no=4,
            payload={"failure_event_sequence": None},
        ),
        SimpleNamespace(
            event_type=FAILED_ATTENTION_DISMISSED_EVENT_TYPE,
            sequence_no=5,
            payload={"failure_event_sequence": "not-an-int"},
        ),
        SimpleNamespace(
            event_type=FAILED_ATTENTION_DISMISSED_EVENT_TYPE,
            sequence_no=6,
            payload={"failure_event_sequence": 2},
        ),
    ]
    assert project_failed_attention_state(events) == FailedAttentionState(
        failure_event_sequence=2,
        dismissed=True,
    )

    events_with_newer_failure = [
        *events,
        SimpleNamespace(event_type=FAILED_RUN_EVENT_TYPE, sequence_no=9, payload={}),
    ]
    assert project_failed_attention_state(events_with_newer_failure) == FailedAttentionState(
        failure_event_sequence=9,
        dismissed=False,
    )


def test_failed_run_attention_dismiss_guards_and_idempotent_replay() -> None:
    factory = _crawl_session_factory()
    service = FailedRunAttentionService()
    missing_id = uuid4()
    running_id = uuid4()
    failed_id = uuid4()

    with factory() as db:
        with pytest.raises(CrawlTaskNotFoundError):
            service.dismiss(db, crawl_job_id=missing_id, expected_failure_event_sequence=1)

        db.add(
            CrawlJob(
                id=cast(Any, running_id),
                source_site="jobsdb",
                trigger_type="manual",
                status="running",
                request_payload={},
            )
        )
        db.add(
            CrawlJob(
                id=cast(Any, failed_id),
                source_site="jobsdb",
                trigger_type="manual",
                status="failed",
                request_payload={},
            )
        )
        db.flush()
        db.add(
            CrawlJobEvent(
                crawl_job_id=cast(Any, failed_id),
                sequence_no=4,
                event_type=FAILED_RUN_EVENT_TYPE,
                payload={"error": "timeout"},
            )
        )
        db.commit()

        with pytest.raises(FailedAttentionStateInvalidError):
            service.dismiss(db, crawl_job_id=running_id, expected_failure_event_sequence=1)

        with pytest.raises(FailedAttentionRevisionConflictError):
            service.dismiss(db, crawl_job_id=failed_id, expected_failure_event_sequence=3)

        first = service.dismiss(
            db,
            crawl_job_id=failed_id,
            expected_failure_event_sequence=4,
            actor="qa-operator",
        )
        assert first.replayed is False
        assert first.failure_event_sequence == 4
        assert first.dismissal_event_sequence == 5

        replayed = service.dismiss(
            db,
            crawl_job_id=failed_id,
            expected_failure_event_sequence=4,
            actor="qa-operator",
        )
        assert replayed.replayed is True
        assert replayed.dismissal_event_sequence == 5


def test_runtime_authority_source_resolution_and_missing_authority_guards() -> None:
    assert (
        _resolve_expected_source_site(
            crawl_job_source_site="  ",
            default_source_site="JobsDB",
        )
        == "jobsdb"
    )
    assert (
        _resolve_expected_source_site(
            crawl_job_source_site="jobstreet_sg",
            default_source_site="jobsdb",
        )
        == "jobstreet_sg"
    )
    assert (
        _resolve_expected_source_site(
            crawl_job_source_site="ctgoodjobs",
            default_source_site="jobsdb",
            allowed_source_sites=("jobsdb", "linkedin"),
        )
        == "jobsdb"
    )
    assert (
        _resolve_expected_source_site(
            crawl_job_source_site="linkedin",
            default_source_site="jobsdb",
            allowed_source_sites=("jobsdb", "linkedin"),
        )
        == "linkedin"
    )

    factory = _crawl_session_factory()
    missing_id = uuid4()
    no_auth_id = uuid4()
    with factory() as db:
        allowed_missing = load_worker_startup_input(
            db,
            crawl_job_id=missing_id,
            default_source_site="jobsdb",
            allow_missing=True,
        )
        assert allowed_missing.source_site == "jobsdb"
        assert allowed_missing.has_execution_authority is False

        with pytest.raises(DispatchPlanStaleError, match="no longer exists") as exc_missing:
            load_worker_startup_input(
                db,
                crawl_job_id=missing_id,
                default_source_site="jobsdb",
                allow_missing=False,
            )
        assert exc_missing.value.context["reason"] == "crawl_job_missing"

        db.add(
            CrawlJob(
                id=cast(Any, no_auth_id),
                source_site="jobsdb",
                trigger_type="manual",
                status="running",
                request_payload={},
                dispatch_plan_id=None,
                dispatch_plan_fingerprint=None,
            )
        )
        db.commit()

        with pytest.raises(DispatchPlanStaleError, match="execution authority") as exc_no_auth:
            load_worker_startup_input(
                db,
                crawl_job_id=no_auth_id,
                default_source_site="jobsdb",
            )
        assert exc_no_auth.value.context["reason"] == "execution_authority_missing"


def test_gateway_timeout_budget_and_retry_after_bounds() -> None:
    assert _resolve_positive_timeout(None, 30.0) == 30.0
    assert _resolve_positive_timeout(12, 30.0) == 12.0
    for invalid_timeout in (True, False, 0, -5.0, float("nan"), float("inf"), "10"):
        with pytest.raises(ValueError, match="positive finite number"):
            _resolve_positive_timeout(invalid_timeout, 30.0)

    assert _resolve_positive_token_budget(None, 512) == 512
    assert _resolve_positive_token_budget(256, 512) == 256
    for invalid_budget in (True, False, 0, -1, 1.5, "256"):
        with pytest.raises(ValueError, match="positive integer"):
            _resolve_positive_token_budget(invalid_budget, 512)

    assert _extract_retry_after_seconds(cast(Exception, SimpleNamespace(retry_after_seconds=0.05))) == 0.5
    assert _extract_retry_after_seconds(cast(Exception, SimpleNamespace(retry_after_seconds=90.0))) == 30.0
    assert _extract_retry_after_seconds(cast(Exception, SimpleNamespace(retry_after_seconds=True))) is None
    assert (
        _extract_retry_after_seconds(
            cast(
                Exception,
                SimpleNamespace(response=SimpleNamespace(headers={"Retry-After": "4.5"})),
            )
        )
        == 4.5
    )
    assert (
        _extract_retry_after_seconds(
            cast(
                Exception,
                SimpleNamespace(response=SimpleNamespace(headers={"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"})),
            )
        )
        is None
    )


def test_gateway_auth_circuit_half_open_single_flight_and_reset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 100.0
    monkeypatch.setattr("app.ai.gateway.time.monotonic", lambda: now)

    client = GatewayLLMClient(
        provider="custom",
        model="test-model",
        api_key="synthetic-key",
        api_base="https://llm.example.test/v1",
        auth_circuit_threshold=2,
        auth_circuit_cooldown_seconds=15.0,
    )

    err_1 = client._record_auth_failure(
        LLMUpstreamError("auth 1", provider_name="custom", retryable=False, status_code=401)
    )
    assert err_1.abort_run is False

    err_2 = client._record_auth_failure(
        LLMUpstreamError("auth 2", provider_name="custom", retryable=False, status_code=403)
    )
    assert err_2.abort_run is True

    # Open before cooldown expires.
    with pytest.raises(LLMUpstreamError, match="circuit breaker open") as open_exc:
        client._check_auth_circuit()
    assert open_exc.value.abort_run is True

    # Cooldown elapses -> first caller acquires half-open probe; concurrent caller fails fast.
    now = 120.0
    assert client._check_auth_circuit() is True
    with pytest.raises(LLMUpstreamError, match="half-open probe already in flight") as inflight_exc:
        client._check_auth_circuit()
    assert inflight_exc.value.abort_run is True

    # Releasing probe without auth failure leaves circuit non-inflight (threshold - 1);
    # a single subsequent auth failure immediately re-opens the circuit.
    client._release_auth_probe()
    assert client._check_auth_circuit() is False
    reopened = client._record_auth_failure(
        LLMUpstreamError("auth 3", provider_name="custom", retryable=False, status_code=401)
    )
    assert reopened.abort_run is True
    with pytest.raises(LLMUpstreamError, match="circuit breaker open"):
        client._check_auth_circuit()

    client.reset_circuit_breaker()
    assert client._check_auth_circuit() is False


def test_system_one_client_retries_timeouts_and_honors_429_retry_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleep_calls: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleep_calls.append(delay)

    monkeypatch.setattr("app.ai.system_one.asyncio.sleep", fake_sleep)
    req = SystemOneRequest(
        state={"title": "Backend Engineer"},
        model="sys1-test",
        questions={"fit": ChoiceQuestion(criteria={"yes": "fit", "no": "not fit"})},
    )

    async def _run_cases() -> None:
        # 1. Timeout exhaustion returns error_code="timeout" after bounded retries.
        timeout_client = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _request: (_ for _ in ()).throw(httpx.ReadTimeout("timed out"))
            )
        )
        async with NativeSystemOneClient(
            endpoint="https://sys1.example.test/eval",
            api_key="synthetic-key",
            http_client=timeout_client,
            timeout_seconds=1.5,
            retry_delays=(0.1, 0.2),
        ) as s1:
            timeout_res = await s1.evaluate(req)
        assert timeout_res.status == "unavailable"
        assert timeout_res.error_code == "timeout"
        assert sleep_calls == [0.1, 0.2]

        # 2. InvalidURL fails immediately without sleeping/retrying.
        sleep_calls.clear()
        invalid_url_client = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _request: (_ for _ in ()).throw(httpx.InvalidURL("bad url"))
            )
        )
        async with NativeSystemOneClient(
            endpoint="https://sys1.example.test/eval",
            api_key="synthetic-key",
            http_client=invalid_url_client,
            retry_delays=(0.1, 0.2),
        ) as s1:
            invalid_url_res = await s1.evaluate(req)
        assert invalid_url_res.status == "unavailable"
        assert invalid_url_res.error_code == "transport_error"
        assert sleep_calls == []

        # 3. 429 honors Retry-After >= retry_delay, then invalid JSON returns status="invalid".
        attempts = 0

        def handler(_request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                return httpx.Response(429, headers={"Retry-After": "1.25"}, json={"error": "rate"})
            return httpx.Response(200, text="not-json", headers={"content-type": "text/plain"})

        retry_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        async with NativeSystemOneClient(
            endpoint="https://sys1.example.test/eval",
            api_key="synthetic-key",
            http_client=retry_client,
            retry_delays=(0.1,),
        ) as s1:
            bad_json_res = await s1.evaluate(req)
        assert math.isclose(sleep_calls[0], 1.25)
        assert bad_json_res.status == "invalid"
        assert bad_json_res.error_code == "invalid_json"

    asyncio.run(_run_cases())
