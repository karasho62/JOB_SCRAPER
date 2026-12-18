"""Regression tests for System One, Batch adapters, and Gateway resilience hardening."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from app.ai import gateway
from app.ai.batch_adapter import AnthropicBatchAdapter, GeminiBatchAdapter
from app.ai.gateway import (
    GatewayLLMClient,
    LLMResponseShapeError,
    LLMUpstreamError,
    OpenAIResponsesClient,
)
from app.ai.schemas import JobInsightOutput
from app.ai.system_one import (
    ChoiceQuestion,
    NativeSystemOneClient,
    NoulQuestion,
    ScoreAnswer,
    ScoreQuestion,
    SystemOneRequest,
)


class _AsyncNoop:
    def __await__(self):
        if False:
            yield None


def _sample_system_one_request() -> SystemOneRequest:
    return SystemOneRequest(
        state={"job_title": "Staff Backend Engineer"},
        model="sys1-eval",
        questions={
            "is_backend": NoulQuestion(instructions="Is this a backend role?"),
            "seniority": ChoiceQuestion(criteria={"senior": "5+ years", "junior": "<2 years"}),
            "fit": ScoreQuestion(criteria=["weak", "good", "strong"]),
        },
    )


@pytest.mark.asyncio
async def test_system_one_context_manager_and_valid_round_trip() -> None:
    observed_timeouts: list[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        observed_timeouts.append(request.extensions.get("timeout"))
        return httpx.Response(
            200,
            json={
                "id": "req-1",
                "model": "sys1-eval",
                "provider": "system_one",
                "answers": {
                    "is_backend": {"type": "noul", "noul": 0.94},
                    "seniority": {
                        "type": "choice",
                        "choice": "senior",
                        "confidence": 0.88,
                        "probabilities": {"senior": 0.88, "junior": 0.12},
                    },
                    "fit": {
                        "type": "score",
                        "score": 2.0,
                        "confidence": 0.81,
                        "legend": {"0": "weak", "1": "good", "2": "strong"},
                        "probabilities": {"0": 0.05, "1": 0.25, "2": 0.7},
                    },
                },
                "usage": {"input_tokens": 120, "output_tokens": 35, "cost": 0.001},
            },
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    async with NativeSystemOneClient(
        endpoint="https://sys1.example/evaluate",
        api_key="sys1-key",
        http_client=http_client,
        timeout_seconds=12.5,
        retry_delays=(),
    ) as client:
        result = await client.evaluate(_sample_system_one_request())

    assert http_client.is_closed is True
    assert result.status == "answered"
    assert result.request_id == "req-1"
    fit_answer = result.answers["fit"]
    assert isinstance(fit_answer, ScoreAnswer)
    assert fit_answer.legend[2] == "strong"
    assert observed_timeouts[0]["read"] == 12.5


def test_system_one_rejects_invalid_timeout_seconds() -> None:
    http_client = httpx.AsyncClient()
    for bad_timeout in (0, -1.5, float("nan"), float("inf"), True):
        with pytest.raises(ValueError, match="timeout_seconds"):
            NativeSystemOneClient(
                endpoint="https://sys1.example/evaluate",
                api_key="sys1-key",
                http_client=http_client,
                timeout_seconds=bad_timeout,
            )


@pytest.mark.asyncio
async def test_system_one_timeout_and_retry_classification(monkeypatch) -> None:
    sleep_delays: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleep_delays.append(delay)

    monkeypatch.setattr("app.ai.system_one.asyncio.sleep", fake_sleep)

    attempts = 0

    def flaky_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "1.5"})
        return httpx.Response(
            200,
            json={
                "model": "sys1-eval",
                "answers": {
                    "is_backend": {"type": "noul", "noul": 0.9},
                    "seniority": {
                        "type": "choice",
                        "choice": "senior",
                        "confidence": 0.9,
                        "probabilities": {"senior": 0.9},
                    },
                    "fit": {
                        "type": "score",
                        "score": 1.0,
                        "confidence": 0.9,
                        "legend": {"1": "good"},
                        "probabilities": {"1": 0.9},
                    },
                },
                "usage": {"input_tokens": 10, "output_tokens": 5},
            },
        )

    client = NativeSystemOneClient(
        endpoint="https://sys1.example/evaluate",
        api_key="sys1-key",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(flaky_handler)),
        retry_delays=(0.1,),
    )
    recovered = await client.evaluate(_sample_system_one_request())
    await client.aclose()
    assert recovered.status == "answered"
    assert attempts == 2
    assert sleep_delays == [1.5]

    # Exhausted ReadTimeout classifies as error_code="timeout".
    def timeout_handler(_request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("read timed out")

    timeout_client = NativeSystemOneClient(
        endpoint="https://sys1.example/evaluate",
        api_key="sys1-key",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(timeout_handler)),
        retry_delays=(0.05,),
    )
    timed_out = await timeout_client.evaluate(_sample_system_one_request())
    await timeout_client.aclose()
    assert timed_out.status == "unavailable"
    assert timed_out.error_code == "timeout"

    # Non-retryable 403 fails immediately without sleeping.
    sleep_delays.clear()
    auth_calls = 0

    def forbidden_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal auth_calls
        auth_calls += 1
        return httpx.Response(403)

    forbidden_client = NativeSystemOneClient(
        endpoint="https://sys1.example/evaluate",
        api_key="sys1-key",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(forbidden_handler)),
        retry_delays=(0.5,),
    )
    forbidden = await forbidden_client.evaluate(_sample_system_one_request())
    await forbidden_client.aclose()
    assert forbidden.status == "unavailable"
    assert forbidden.error_code == "http_403"
    assert auth_calls == 1
    assert sleep_delays == []


@pytest.mark.asyncio
async def test_system_one_rejects_non_finite_score_infinity() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        body = (
            '{"model":"sys1-eval","answers":{'
            '"is_backend":{"type":"noul","noul":0.5},'
            '"seniority":{"type":"choice","choice":"senior","confidence":0.8,"probabilities":{"senior":0.8}},'
            '"fit":{"type":"score","score":1e999,"confidence":0.8,"legend":{"1":"good"},"probabilities":{"1":0.8}}'
            '},"usage":{"input_tokens":10,"output_tokens":5}}'
        )
        return httpx.Response(200, content=body.encode("utf-8"), headers={"content-type": "application/json"})

    client = NativeSystemOneClient(
        endpoint="https://sys1.example/evaluate",
        api_key="sys1-key",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        retry_delays=(),
    )
    result = await client.evaluate(_sample_system_one_request())
    await client.aclose()
    assert result.status == "invalid"
    assert result.error_code == "invalid_response"


@pytest.mark.asyncio
async def test_gemini_batch_retries_transient_submit_without_reupload_and_redacts_key(
    monkeypatch,
) -> None:
    sleep_delays: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleep_delays.append(delay)

    monkeypatch.setattr(gateway.asyncio, "sleep", fake_sleep)

    upload_calls = 0
    submit_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal upload_calls, submit_calls
        if request.url.path.endswith("/upload/v1beta/files"):
            upload_calls += 1
            if upload_calls == 1:
                return httpx.Response(503, json={"error": {"message": "busy"}})
            return httpx.Response(200, json={"file": {"name": "files/up-1"}})
        if request.url.path.endswith(":batchGenerateContent"):
            submit_calls += 1
            if submit_calls == 1:
                return httpx.Response(429, headers={"Retry-After": "4"})
            return httpx.Response(200, json={"name": "batches/gem-99"})
        return httpx.Response(404)

    adapter = GeminiBatchAdapter(
        api_key="gem-super-secret",
        http_client_factory=lambda: httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        ),
    )
    from app.ai.batch_adapter import BatchRequestItem

    submitted = await adapter.submit_batch(
        [BatchRequestItem(custom_id="job-1", user_prompt="Analyze")]
    )
    assert submitted.provider_batch_id == "batches/gem-99"
    assert upload_calls == 2
    assert submit_calls == 2
    assert sleep_delays == [0.5, 4.0]

    # Exhausted timeout wraps cleanly without leaking ?key=gem-super-secret
    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout(f"timeout fetching {request.url}", request=request)

    timeout_adapter = GeminiBatchAdapter(
        api_key="gem-super-secret",
        http_client_factory=lambda: httpx.AsyncClient(
            transport=httpx.MockTransport(timeout_handler)
        ),
    )
    with pytest.raises(LLMUpstreamError) as exc_info:
        await timeout_adapter.poll_batch("batches/gem-99")
    assert exc_info.value.retryable is True
    assert "gem-super-secret" not in str(exc_info.value)


@pytest.mark.asyncio
async def test_batch_adapters_reject_malformed_json_envelopes_and_malformed_jsonl_shapes() -> None:
    gem_bad_json = GeminiBatchAdapter(
        api_key="gem-key",
        http_client_factory=lambda: httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, text="<html>bad gateway</html>")
            )
        ),
    )
    with pytest.raises(LLMResponseShapeError, match="invalid JSON"):
        await gem_bad_json.poll_batch("batches/1")

    ant_bad_shape = AnthropicBatchAdapter(
        api_key="ant-key",
        http_client_factory=lambda: httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, json=["unexpected-list"])
            )
        ),
    )
    with pytest.raises(LLMResponseShapeError, match="not a JSON object"):
        await ant_bad_shape.poll_batch("msgbatch_1")

    # Per-item malformed nested shapes should not crash parse_jsonl_results.
    gem_items = gem_bad_json.parse_jsonl_results(
        "\n".join(
            [
                json.dumps({"key": "j1", "response": ["not-a-dict"]}),
                json.dumps({"key": "j2", "response": {"candidates": [{"content": None}]}}),
            ]
        ),
        output_type=JobInsightOutput,
    )
    assert [item.ok for item in gem_items] == [False, False]
    assert [item.custom_id for item in gem_items] == ["j1", "j2"]

    ant_items = ant_bad_shape.parse_jsonl_results(
        "\n".join(
            [
                json.dumps({"custom_id": "a1", "result": "unexpected-string"}),
                json.dumps(
                    {
                        "custom_id": "a2",
                        "result": {
                            "type": "succeeded",
                            "message": {
                                "content": "unexpected-string",
                                "usage": {"cache_read_input_tokens": 55},
                            },
                        },
                    }
                ),
            ]
        ),
        output_type=None,
    )
    assert ant_items[0].ok is False
    assert ant_items[1].ok is False
    assert ant_items[1].error_message == "Anthropic batch item returned empty content"
    assert ant_items[1].cache_read_input_tokens == 55


@pytest.mark.asyncio
async def test_gateway_auth_circuit_breaker_serializes_single_half_open_probe(
    monkeypatch,
) -> None:
    clock = [100.0]
    monkeypatch.setattr(gateway.time, "monotonic", lambda: clock[0])

    probe_started = asyncio.Event()
    allow_probe_finish = asyncio.Event()
    upstream_calls = 0

    class _PermissionDeniedError(Exception):
        def __init__(self) -> None:
            super().__init__("Forbidden")
            self.status_code = 403

    async def fake_acompletion(**_kwargs):
        nonlocal upstream_calls
        upstream_calls += 1
        if upstream_calls <= 3:
            raise _PermissionDeniedError()
        probe_started.set()
        await allow_probe_finish.wait()
        return {"choices": [{"message": {"content": "probe-ok"}}]}

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    client = GatewayLLMClient(
        provider="gemini",
        model="gemini-2.5-flash",
        api_key="bad-key",
        auth_circuit_threshold=3,
        auth_circuit_cooldown_seconds=60.0,
    )

    for _ in range(3):
        with pytest.raises(LLMUpstreamError):
            await client.generate("Ping")
    assert upstream_calls == 3

    # Advance past cooldown: launch 5 concurrent callers. Only ONE probe should hit upstream.
    clock[0] += 61.0

    async def _attempt():
        try:
            return await client.generate("Ping")
        except LLMUpstreamError as exc:
            return exc

    first_task = asyncio.create_task(_attempt())
    await probe_started.wait()
    dogpile_results = await asyncio.gather(*[_attempt() for _ in range(4)])
    allow_probe_finish.set()
    first_result = await first_task

    assert first_result == "probe-ok"
    assert upstream_calls == 4
    assert all(isinstance(item, LLMUpstreamError) and item.abort_run for item in dogpile_results)
    # Circuit is now closed after the successful probe.
    assert await client.generate("Ping") == "probe-ok"
    assert upstream_calls == 5


@pytest.mark.asyncio
async def test_gateway_half_open_probe_slot_released_on_non_auth_failure(
    monkeypatch,
) -> None:
    clock = [100.0]
    monkeypatch.setattr(gateway.time, "monotonic", lambda: clock[0])

    class _PermissionDeniedError(Exception):
        def __init__(self) -> None:
            super().__init__("Forbidden")
            self.status_code = 403

    calls = 0

    async def fake_acompletion(**_kwargs):
        nonlocal calls
        calls += 1
        if calls <= 3:
            raise _PermissionDeniedError()
        if calls == 4:
            raise ValueError("unexpected local non-retryable failure")
        return {"choices": [{"message": {"content": "recovered"}}]}

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    client = GatewayLLMClient(
        provider="gemini",
        model="gemini-2.5-flash",
        api_key="k",
        auth_circuit_threshold=3,
        auth_circuit_cooldown_seconds=60.0,
    )
    for _ in range(3):
        with pytest.raises(LLMUpstreamError):
            await client.generate("Ping")

    clock[0] += 61.0
    # Half-open probe hits non-auth failure -> must NOT leave _auth_circuit_probe_in_flight stuck.
    with pytest.raises(LLMUpstreamError) as non_auth_exc:
        await client.generate("Ping")
    assert non_auth_exc.value.abort_run is False

    assert await client.generate("Ping") == "recovered"
    assert calls == 5


@pytest.mark.asyncio
async def test_responses_client_honors_timeout_max_tokens_and_error_envelopes(
    monkeypatch,
) -> None:
    observed: list[dict[str, Any]] = []

    class _FakeHttpClient:
        def __init__(self, *, timeout: float) -> None:
            observed.append({"timeout": timeout})

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_exc):
            return None

        async def post(self, url: str, *, headers: dict[str, str], json: dict):
            observed[-1]["payload"] = json
            req = httpx.Request("POST", url)
            if json["input"] == "auth_err":
                return httpx.Response(
                    200,
                    json={"error": {"code": "invalid_api_key", "message": "bad key"}},
                    request=req,
                )
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": [{"type": "output_text", "text": "hello blocks"}]
                            }
                        }
                    ]
                },
                request=req,
            )

    monkeypatch.setattr(
        gateway,
        "_import_httpx",
        lambda: SimpleNamespace(AsyncClient=_FakeHttpClient),
    )

    client = OpenAIResponsesClient("secret", "gpt-5", "https://relay.example/v1")
    text = await client.complete_messages(
        [{"role": "user", "content": "hi"}],
        timeout=17.5,
        max_tokens=1024,
        max_output_tokens=None,
    )
    assert text == "hello blocks"
    assert observed[0]["timeout"] == 17.5
    assert observed[0]["payload"]["max_output_tokens"] == 1024

    with pytest.raises(LLMUpstreamError) as err:
        await client.complete_messages([{"role": "user", "content": "auth_err"}])
    assert err.value.abort_run is True
    assert len(observed) == 2

    with pytest.raises(ValueError, match="timeout"):
        await client.complete_messages([{"role": "user", "content": "hi"}], timeout=0)
    with pytest.raises(ValueError, match="max_tokens"):
        await client.complete_messages([{"role": "user", "content": "hi"}], max_tokens=-5)


@pytest.mark.asyncio
async def test_gateway_unsupported_temperature_stays_omitted_across_retries(
    monkeypatch,
) -> None:
    seen_kwargs: list[dict[str, object]] = []
    monkeypatch.setattr(gateway.asyncio, "sleep", lambda _delay: _AsyncNoop())

    class _UnsupportedParamsError(Exception):
        pass

    async def fake_acompletion(**kwargs):
        seen_kwargs.append(dict(kwargs))
        if len(seen_kwargs) == 1:
            raise _UnsupportedParamsError("temperature is not supported")
        if len(seen_kwargs) == 2:
            raise httpx.ReadError("transient socket drop")
        return {"choices": [{"message": {"content": "ok"}}]}

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    client = GatewayLLMClient(provider="gemini", model="gemini-2.5-flash", api_key="k")
    assert await client.generate("Ping", temperature=0.0) == "ok"
    assert "temperature" in seen_kwargs[0]
    assert "temperature" not in seen_kwargs[1]
    assert "temperature" not in seen_kwargs[2]
