"""Gemini routing through LiteLLM async gateway with controlled responses; no live calls."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from app.ai import gateway, llm_client


def _completion_response(text: str = "OK") -> dict:
    return {
        "id": "gemini-litellm",
        "model": "gemini-2.5-flash",
        "choices": [
            {
                "index": 0,
                "finish_reason": "stop",
                "message": {"role": "assistant", "content": text},
            }
        ],
    }


def _status_error(status: int, message: str = "Owned Gemini failure") -> RuntimeError:
    err = RuntimeError(message)
    err.status_code = status  # type: ignore[attr-defined]
    return err


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["generate", "generate_json"])
async def test_gemini_async_gateway_dispatch_routes_via_litellm(monkeypatch, entry):
    calls: list[dict] = []

    async def fake_acompletion(**kwargs):
        calls.append(kwargs)
        await asyncio.sleep(0)
        return _completion_response('{"status":"ok"}' if entry == "generate_json" else "OK")

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    client = llm_client.GeminiClient("owned-key", "owned-model")
    result = await getattr(client, entry)("Owned prompt")

    assert result == ({"status": "ok"} if entry == "generate_json" else "OK")
    assert len(calls) == 1
    assert calls[0]["model"] == "gemini/owned-model"
    assert calls[0]["api_key"] == "owned-key"
    expected = "Owned prompt" + (
        "\n\nRespond with valid JSON only, no markdown." if entry == "generate_json" else ""
    )
    assert calls[0]["messages"] == [{"role": "user", "content": expected}]


@pytest.mark.asyncio
async def test_distinct_gemini_clients_progress_independently(monkeypatch):
    entered = asyncio.Event()
    release = asyncio.Event()

    async def fake_acompletion(**kwargs):
        if kwargs["model"] == "gemini/held-model":
            entered.set()
            await release.wait()
        return _completion_response("OK")

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    pending = asyncio.create_task(
        llm_client.GeminiClient("owned-key", "held-model").generate("First")
    )
    try:
        await asyncio.wait_for(entered.wait(), 5)
        other = await asyncio.wait_for(
            llm_client.GeminiClient("owned-key", "other-model").generate("Other"), 5
        )
        assert other == "OK"
        assert not pending.done()
    finally:
        release.set()
        assert await pending == "OK"


@pytest.mark.asyncio
@pytest.mark.parametrize("status,attempts", [(503, 4), (400, 1)])
async def test_gemini_errors_keep_existing_retry_policy(monkeypatch, status, attempts):
    calls: list[dict] = []
    delays: list[float] = []

    async def fake_acompletion(**kwargs):
        calls.append(kwargs)
        raise _status_error(status)

    async def backoff(delay: float):
        delays.append(delay)

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )
    monkeypatch.setattr(llm_client.asyncio, "sleep", backoff)

    with pytest.raises(llm_client.LLMUpstreamError) as raised:
        await llm_client.GeminiClient("owned-key").generate("Owned prompt")

    assert len(calls) == attempts
    assert delays == (list(llm_client.RETRY_DELAYS_SECONDS) if status == 503 else [])
    assert raised.value.status_code == status
    assert raised.value.retryable is (status == 503)


@pytest.mark.asyncio
async def test_cancelled_gemini_wait_does_not_retry(monkeypatch):
    entered = asyncio.Event()
    calls: list[dict] = []

    async def fake_acompletion(**kwargs):
        calls.append(kwargs)
        entered.set()
        await asyncio.Future()

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    pending = asyncio.create_task(llm_client.GeminiClient("owned-key").generate("Owned prompt"))
    await asyncio.wait_for(entered.wait(), 5)
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_gemini_json_validation_keeps_ordinary_error(monkeypatch):
    async def fake_acompletion(**_kwargs):
        return _completion_response("not-json")

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    with pytest.raises(llm_client.LLMResponseFormatError):
        await llm_client.GeminiClient("owned-key").generate_json("Owned prompt")


@pytest.mark.asyncio
async def test_gemini_web_search_raises_capability_error(monkeypatch):
    calls: list[dict] = []

    async def fake_acompletion(**kw):
        calls.append(kw)
        return _completion_response("OK")

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    with pytest.raises(llm_client.LLMCapabilityError):
        await llm_client.GeminiClient("owned-key").generate("Owned prompt", web_search=True)
    assert calls == []
