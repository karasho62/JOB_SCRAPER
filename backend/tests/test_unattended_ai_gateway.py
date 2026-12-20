"""End-of-attempt circuit boundaries and cost telemetry, without real inference."""
import asyncio
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from types import SimpleNamespace

import httpx
import pytest

from app.ai import gateway
from app.ai.attempt_window import provider_window, record_usage, server_wait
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
            "provider_calls": 2, "input_tokens": 52, "output_tokens": 7, "cached_tokens": 39,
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
