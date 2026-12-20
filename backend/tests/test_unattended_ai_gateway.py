"""End-of-attempt circuit boundaries and cost telemetry, without real inference."""
import asyncio
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from types import SimpleNamespace

import httpx
import pytest

from app.ai import gateway
from app.ai.attempt_window import provider_window, record_gateway_cost, record_usage, server_wait
from app.utils.run_metrics import capture_totals


def upstream(status, headers=None):
    req = httpx.Request("POST", "https://provider.invalid")
    return httpx.HTTPStatusError(
        "private upstream response", request=req,
        response=httpx.Response(status, headers=headers or {}, request=req),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [TimeoutError(), upstream(500), upstream(503)])
async def test_exhaustion_blocks_siblings_after_three_failures(error):
    calls = 0

    async def failed():
        nonlocal calls
        calls += 1
        raise error

    with provider_window() as window, capture_totals() as totals:
        for expected in (False, False, True, True):
            with pytest.raises(gateway.LLMUpstreamError) as result:
                await gateway._call_with_retry("custom", failed, retry_delays=(0.0,))
            assert result.value.abort_run is expected
            assert "private" not in str(result.value)
        assert calls == 6 and totals.snapshot()["retries"] == 3
        assert window.blocked == "provider_unavailable"
        if isinstance(error, TimeoutError):
            assert totals.snapshot()["timeouts"] == 6
    # A separate manual run has a separate window.
    with provider_window():
        assert await gateway._call_with_retry("custom", lambda: "ok") == "ok"


@pytest.mark.asyncio
async def test_long_retry_after_drains_instead_of_shortening_or_sleeping(monkeypatch):
    calls = 0

    async def throttled():
        nonlocal calls
        calls += 1
        raise upstream(429, {"Retry-After": "120"})

    async def no_sleep(_delay):
        pytest.fail("long cooldown should yield the worker")

    monkeypatch.setattr(asyncio, "sleep", no_sleep)
    with provider_window() as window, capture_totals() as totals:
        for _ in range(2):
            with pytest.raises(gateway.LLMUpstreamError) as failure:
                await gateway._call_with_retry("custom", throttled)
            assert failure.value.abort_run
        assert calls == 1 and totals.snapshot()["throttled"] == 1
        assert window.retry_after == 120 and window.blocked == "provider_cooldown"
    future = format_datetime(datetime.now(UTC) + timedelta(minutes=2), usegmt=True)
    delay = server_wait(upstream(503, {"Retry-After": future}))
    assert delay and 115 < delay <= 120


@pytest.mark.asyncio
async def test_short_cooldown_shared_and_transient_streak_resets():
    with provider_window() as window:
        window.failed("provider_unavailable")
        window.failed("provider_unavailable")
        window.defer(0.04)
        loop = asyncio.get_running_loop()
        start = loop.time()
        seen = []
        await asyncio.gather(*(gateway._call_with_retry("custom", lambda: seen.append(loop.time())) for _ in range(2)))
        assert len(seen) == 2 and min(seen) - start >= 0.025
        assert window.failures == 0 and not window.blocked


@pytest.mark.asyncio
async def test_numeric_usage_and_temperature_fallback_do_not_record_payload(monkeypatch):
    async def call(**kwargs):
        if "temperature" in kwargs:
            raise ValueError("unsupported temperature")
        return {
            "choices": [{"message": {"content": "ok"}}],
            "usage": {"prompt_tokens": 50, "completion_tokens": 7, "prompt_tokens_details": {"cached_tokens": 39}},
        }

    monkeypatch.setattr(gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=call))
    with capture_totals() as totals, provider_window():
        client = gateway.GatewayLLMClient(provider="custom", model="demo", api_key="private")
        assert await client.generate("secret", temperature=0) == "ok"
        record_usage(SimpleNamespace(usage=SimpleNamespace(input_tokens=2, output_tokens=0)))
        record_usage({"usage": {"input_tokens": "echoed", "output_tokens": -1}})
        assert totals.snapshot() == {
            "provider_calls": 2, "initial_requests": 1, "retries": 1, "parameter_retries": 1,
            "input_tokens": 52, "output_tokens": 7, "cached_tokens": 39,
            "input_reports": 2, "output_reports": 2,
        }


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403])
async def test_unattended_provider_stops_before_the_next_auth_request(status):
    calls = 0

    async def reject():
        nonlocal calls
        calls += 1
        raise upstream(status)

    with provider_window() as window:
        window.strict_auth = True
        for _ in range(3):
            with pytest.raises(gateway.LLMUpstreamError) as error:
                await gateway._call_with_retry("custom", reject)
            assert error.value.abort_run
        assert window.blocked == "authentication"
    assert calls == 1


@pytest.mark.parametrize(
    "value",
    [True, None, -1, "", "-1", "NaN", "Infinity", "0.1, 1", "9" * 80, "1e999", "5e-10", "1_000", "USD 1"],
)
def test_ignore_malformed_or_ambiguous_cost_receipts(value):
    with capture_totals() as totals:
        record_gateway_cost({"X-LiteLLM-Response-Cost": value})
        record_gateway_cost({"x-litellm-response-cost": "1", "X-Litellm-Response-Cost": "2"})
        assert not totals.snapshot()


def test_usage_receipts_do_not_substitute_estimates_or_sdk_defaults():
    with capture_totals() as totals:
        record_usage(SimpleNamespace(
            _hidden_params={"response_cost": 999, "headers": {"secret": "private"}},
            usage=SimpleNamespace(prompt_tokens=0, completion_tokens=0),
        ), sdk_response=True)
        record_usage({"_hidden_params": {"headers": {"x-litellm-response-cost": "123"}}})
        assert not totals.snapshot()
        record_gateway_cost({"x-litellm-response-cost": "0"})
        assert totals.snapshot() == {"gateway_cost_reports": 1}
        record_gateway_cost(httpx.Headers({"X-LiteLLM-Response-Cost": "1.2345678e-3"}))
        record_usage({"usage": {"input_tokens": 0, "output_tokens": 0}})
        assert totals.snapshot() == {
            "gateway_cost_reports": 2, "gateway_cost_nanos": 1234568, "input_reports": 1, "output_reports": 1,
        }


@pytest.mark.asyncio
async def test_gateway_records_only_actual_provider_cost_headers_for_chat_and_responses(monkeypatch):
    headers = {"x-litellm-response-cost": "0.0002345", "private": "should never be stored"}

    async def chat(**kwargs):
        return SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content="ok"))],
            _hidden_params={"headers": headers, "response_cost": 500},
            usage=SimpleNamespace(prompt_tokens=22, completion_tokens=7),
        )

    async def post(*args, **kwargs):
        return httpx.Response(
            200, headers=headers,
            json={"output_text": "ok", "usage": {"input_tokens": 12, "output_tokens": 1}},
            request=httpx.Request("POST", "https://example.invalid/responses"),
        )

    monkeypatch.setattr(gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=chat))
    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    with capture_totals() as totals, provider_window():
        client = gateway.GatewayLLMClient(provider="custom", model="demo", api_key="private", api_base="https://example.invalid")
        assert await client.generate("secret") == "ok"
        await client._request_responses_text("secret", web_search=False)
        assert totals.snapshot() == {
            "gateway_cost_reports": 2, "gateway_cost_nanos": 469000, "provider_calls": 2, "initial_requests": 2,
            "input_reports": 2, "output_reports": 2, "input_tokens": 34, "output_tokens": 8,
        }


@pytest.mark.asyncio
async def test_structured_repair_and_transport_retry_count_each_adapter_request_once(monkeypatch):
    from pydantic import BaseModel

    class Result(BaseModel):
        value: int

    calls = 0

    async def chat(**kwargs):
        nonlocal calls
        assert "_retry_kind" not in kwargs
        calls += 1
        if calls == 2:
            raise upstream(503)
        text = '{"value":"invalid"}' if calls == 1 else '{"value":8}'
        return {"choices": [{"message": {"content": text}}]}

    monkeypatch.setattr(gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=chat))
    monkeypatch.setattr(gateway, "CUSTOM_RETRY_DELAYS_SECONDS", (0.0,))
    client = gateway.GatewayLLMClient(provider="custom", model="demo", api_key="private")
    with capture_totals() as totals, provider_window():
        assert (await gateway.run_structured_output(Result, "one", client=client)).value == 8
        assert (await gateway.run_structured_output(Result, "two", client=client)).value == 8
    stats = totals.snapshot()
    assert calls == stats["provider_calls"] == 4
    assert stats["retries"] == 2
    assert stats["validation_retries"] == 1
    assert stats["initial_requests"] == 2


@pytest.mark.asyncio
async def test_empty_responses_and_structured_repair_are_distinct_even_on_the_same_item(monkeypatch):
    from pydantic import BaseModel

    class Result(BaseModel):
        value: int

    replies = iter(["", '{"value":"bad"}', "", '{"value":6}'])

    async def post(*args, **kwargs):
        assert "_retry_kind" not in kwargs["json"]
        return httpx.Response(
            200, json={"output": [{"type": "message", "content": [{"type": "output_text", "text": next(replies)}]}]},
            request=httpx.Request("POST", "https://example.invalid/responses"),
        )

    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    monkeypatch.setattr(gateway, "CUSTOM_RETRY_DELAYS_SECONDS", (0.0,))
    client = gateway.GatewayLLMClient(
        provider="custom", model="demo", api_key="private", api_base="https://example.invalid",
        api_format="openai_responses",
    )
    with capture_totals() as totals, provider_window():
        assert (await gateway.run_structured_output(Result, "one", client=client)).value == 6
    assert totals.snapshot() == {
        "provider_calls": 4, "initial_requests": 1, "retries": 3,
        "validation_retries": 1, "empty_response_retries": 2,
    }


@pytest.mark.asyncio
async def test_suppressed_validation_retry_never_counts_as_an_adapter_call(monkeypatch):
    from pydantic import BaseModel

    class Result(BaseModel):
        value: int

    async def chat(**kwargs):
        window.defer(120)
        return {"choices": [{"message": {"content": '{"value":"invalid"}'}}]}

    monkeypatch.setattr(gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=chat))
    client = gateway.GatewayLLMClient(provider="custom", model="demo", api_key="private")
    with capture_totals() as totals, provider_window() as window:
        with pytest.raises(gateway.LLMUpstreamError, match="dispatch suspended"):
            await gateway.run_structured_output(Result, "one", client=client)
    assert totals.snapshot() == {"initial_requests": 1, "provider_calls": 1}
