"""Separate the cost of connecting from slow successful model generation."""

from types import SimpleNamespace

import httpx
import pytest

from app.ai import gateway
from app.ai.attempt_window import provider_window
from app.utils.run_metrics import capture_totals


@pytest.mark.asyncio
@pytest.mark.parametrize("api_format", ["openai_chat_completions", "openai_chat", "openai_responses"])
async def test_connect_budget_applies_only_to_enrichment_and_does_not_shorten_reads(monkeypatch, api_format):
    limits = []

    async def chat(**kwargs):
        limits.append(kwargs["timeout"])
        assert kwargs["num_retries"] == 0
        return {"choices": [{"message": {"content": "ok"}}]}

    async def post(self, url, **kwargs):
        limits.append(self.timeout)
        return httpx.Response(
            200, request=httpx.Request("POST", url),
            json={"output": [{"type": "message", "content": [{"type": "output_text", "text": "ok"}]}]},
        )

    monkeypatch.setattr(gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=chat))
    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    client = gateway.GatewayLLMClient(
        provider="custom", model="demo", api_key="test", api_base="https://example.invalid/v1", api_format=api_format,
    )
    with capture_totals() as totals, provider_window():
        for timeout in (300, 14.2, 5):
            assert await client.generate("example", timeout=timeout) == "ok"
        assert totals.snapshot()["provider_calls"] == 3
        assert not totals.snapshot().get("retries")
    assert await client.generate("example", timeout=300) == "ok"
    for value, connect, read in zip(limits, (10, 10, 5, 300), (300, 14.2, 5, 300), strict=True):
        assert httpx.Timeout(value).as_dict() == {"connect": connect, "read": read, "write": read, "pool": read}


@pytest.mark.asyncio
async def test_custom_search_and_inference_have_independent_read_budgets(monkeypatch):
    limits = []

    async def post(self, url, **kwargs):
        limits.append(self.timeout)
        return httpx.Response(
            200, request=httpx.Request("POST", url),
            json={"output": [{"type": "message", "content": [{"type": "output_text", "text": "ok"}]}]},
        )

    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    client = gateway.OpenAIChatCompletionsClient("private", "demo", "https://example.invalid")
    with provider_window():
        assert await client.generate("example", web_search=True) == "ok"
        assert limits[0].read == gateway.WEB_SEARCH_CUSTOM_RESPONSE_TIMEOUT_SECONDS
        assert limits[0].connect == 10
        other = gateway.GatewayLLMClient(provider="custom", model="demo", api_key="private", api_format="anthropic")
        assert other._request_timeout(50, 300) == 50
        with pytest.raises(ValueError):
            client._request_timeout(0, 300)
