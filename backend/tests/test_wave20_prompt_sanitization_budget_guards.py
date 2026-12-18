"""Wave 20D regression tests for AI prompt sanitization, UTF-8 surrogate safety, and token-budget bounds."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pydantic import ValidationError

from app.ai.batch_adapter import (
    AnthropicBatchAdapter,
    BatchRequestItem,
    GeminiBatchAdapter,
)
from app.ai.gateway import (
    MAX_OUTPUT_TOKEN_BUDGET,
    GatewayLLMClient,
    _resolve_positive_token_budget,
    sanitize_prompt_text,
)
from app.ai.job_insight_extractor import JobInsightExtractor


def test_sanitize_prompt_text_strips_nul_c0_and_lone_surrogates_and_truncates() -> None:
    assert sanitize_prompt_text(None, default="fallback") == "fallback"
    assert sanitize_prompt_text(True, default="fallback") == "fallback"
    assert sanitize_prompt_text(False, default="fallback") == "fallback"
    assert sanitize_prompt_text("  \x00\x07\x1b\x7f\ud800\udfff  ", default="empty") == "empty"

    dirty = "Line1\x00\x07\n\tLine2 \ud800🚀\udfff End"
    cleaned = sanitize_prompt_text(dirty)
    assert cleaned == "Line1\n\tLine2 🚀 End"
    cleaned.encode("utf-8")

    bounded = sanitize_prompt_text("Hello " * 20, max_chars=12)
    assert len(bounded) <= 12
    assert bounded == "Hello Hello"


def test_job_insight_extractor_blocks_placeholder_injection_and_bounds_inputs() -> None:
    extractor = JobInsightExtractor()
    long_title = "Senior __DESCRIPTION__ __ROLE_MODE__ \x00\ud800" + ("T" * 1200)
    unique_desc = "UNIQUE_DESC_MARKER_20D\x00\x1b\ud800 with Python\nRequirements:\n- PostgreSQL"

    prompt = extractor.build_prompt(
        title=long_title,
        description=unique_desc,
        skill_taxonomy_candidates={
            "existing_categories": ["  ", "\x00\x07", cast(Any, True)],
            "existing_technologies": [f"Tech-{idx}" for idx in range(250)],
            "existing_skills": ["python: Python \ud800\x00"],
            "review_only_terms": ["  "],
            "suppressed_review_terms": [],
            "role_mode": "technical_heavy __TITLE__",
            "role_mode_guidance": "\x00" + ("G" * 1500),
        },
        related_jobs_candidates=[
            {
                "id": "rel-1",
                "title": "Peer \ud800\x00 " + ("R" * 900),
                "company_name": "\x00\x07  ",
                "location": "Hong Kong\x1b",
            }
        ],
    )

    # Valid UTF-8 with no NUL, control bell/escape, or lone surrogates
    prompt.encode("utf-8")
    assert "\x00" not in prompt
    assert "\x1b" not in prompt

    # Literal __DESCRIPTION__ inside title was NOT re-expanded with the description body
    assert prompt.count("UNIQUE_DESC_MARKER_20D") == 1
    assert "Senior __DESCRIPTION__ __ROLE_MODE__" in prompt
    assert "T" * 600 not in prompt
    assert "G" * 1001 not in prompt

    # Whitespace/control/bool-only candidate lists collapse cleanly to "- None"
    assert extractor._format_candidates(["  ", "\x00\x07", cast(Any, True)]) == "- None"
    # Candidate list capped cleanly at _CANDIDATE_LIST_LIMIT (200)
    tech_section = extractor._format_candidates([f"Tech-{idx}" for idx in range(250)])
    assert len(tech_section.splitlines()) == extractor._CANDIDATE_LIST_LIMIT

    # None/bool titles fall back safely rather than emitting literal "None"/"True"
    fallback_prompt = extractor.build_prompt(
        title=cast(Any, None),
        description="   \x00\ud800  ",
    )
    assert "Job Title: Untitled role" in fallback_prompt
    assert "No description" in fallback_prompt


def test_batch_request_item_and_payload_builders_guard_budgets_and_utf8() -> None:
    for bad_budget in (True, False, 0, -10):
        with pytest.raises(ValidationError):
            BatchRequestItem(
                custom_id="job-1",
                user_prompt="Analyze job",
                max_tokens=cast(Any, bad_budget),
            )

    for bad_id in ("   ", "\x00\ud800\t"):
        with pytest.raises(ValidationError):
            BatchRequestItem(custom_id=bad_id, user_prompt="Analyze job")

    for bad_prompt in ("   ", "\x00\x07\ud800\n"):
        with pytest.raises(ValidationError):
            BatchRequestItem(custom_id="job-1", user_prompt=bad_prompt)

    clamped = BatchRequestItem(
        custom_id="job-1\x00\ud800",
        user_prompt="Analyze\ud800 this\x00 posting",
        system_prompt="  \x00\ud800  ",
        max_tokens=10_000_000,
    )
    assert clamped.custom_id == "job-1"
    assert clamped.user_prompt == "Analyze this posting"
    assert clamped.system_prompt is None
    assert clamped.max_tokens == MAX_OUTPUT_TOKEN_BUDGET

    raw_constructed = BatchRequestItem.model_construct(
        custom_id="job-raw\ud800\x00",
        user_prompt="Raw\ud800\x00 prompt",
        system_prompt="Sys\ud800\x00",
        max_tokens=999_999,
        metadata={},
    )

    gemini_jsonl = GeminiBatchAdapter(api_key="test").build_payload(
        [raw_constructed],
        shared_system_prompt="Shared\ud800\x00 prompt",
    )
    gemini_jsonl.encode("utf-8")
    parsed_line = json.loads(gemini_jsonl)
    assert parsed_line["key"] == "job-raw"
    assert parsed_line["request"]["generationConfig"]["maxOutputTokens"] == MAX_OUTPUT_TOKEN_BUDGET

    anthropic_payload = AnthropicBatchAdapter(api_key="test").build_payload(
        [raw_constructed],
        shared_system_prompt="Shared\ud800\x00 prompt",
    )
    json.dumps(anthropic_payload, ensure_ascii=False).encode("utf-8")
    req = anthropic_payload["requests"][0]
    assert req["custom_id"] == "job-raw"
    assert req["params"]["max_tokens"] == MAX_OUTPUT_TOKEN_BUDGET
    assert req["params"]["messages"][0]["content"] == "Raw prompt"


@pytest.mark.asyncio
async def test_gateway_token_budget_ceiling_and_outbound_message_sanitization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert _resolve_positive_token_budget(10_000_000, 4096) == MAX_OUTPUT_TOKEN_BUDGET
    assert _resolve_positive_token_budget(None, 999_999) == MAX_OUTPUT_TOKEN_BUDGET

    captured_calls: list[dict[str, Any]] = []

    class _FakeLitellm:
        async def acompletion(self, **kwargs: Any) -> Any:
            captured_calls.append(kwargs)
            return SimpleNamespace(
                choices=[SimpleNamespace(message=SimpleNamespace(content='{"ok": true}'))]
            )

    monkeypatch.setattr("app.ai.gateway._import_litellm", lambda: _FakeLitellm())

    client = GatewayLLMClient(
        provider="custom",
        model="gpt-test",
        api_key="sk-test",
        api_base="https://example.invalid/v1",
        api_format="openai_chat_completions",
    )
    result = await client.complete_messages(
        [
            {"role": "system", "content": "System\x00\ud800 rules"},
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Extract\x07\ud800 skills"},
                ],
            },
        ],
        max_tokens=5_000_000,
    )
    assert result == '{"ok": true}'
    assert len(captured_calls) == 1
    call = captured_calls[0]
    assert call["max_tokens"] == MAX_OUTPUT_TOKEN_BUDGET
    assert call["messages"][0]["content"] == "System rules"
    assert call["messages"][1]["content"][0]["text"] == "Extract skills"
    json.dumps(call["messages"], ensure_ascii=False).encode("utf-8")

    # Also check openai_responses path sanitization & max_output_tokens ceiling
    captured_responses: list[dict[str, Any]] = []

    class _FakeHttpxResp:
        status_code = 200
        headers: dict[str, str] = {}
        text = json.dumps({"output_text": "clean ok"})

        def raise_for_status(self) -> None:
            return None

    class _FakeAsyncClient:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> _FakeAsyncClient:
            return self

        async def __aexit__(self, *_args: Any) -> None:
            return None

        async def post(self, _url: str, *, headers: Any, json: dict[str, Any]) -> Any:
            _ = headers
            captured_responses.append(json)
            return _FakeHttpxResp()

    monkeypatch.setattr(
        "app.ai.gateway._import_httpx",
        lambda: SimpleNamespace(AsyncClient=_FakeAsyncClient),
    )

    resp_client = GatewayLLMClient(
        provider="custom",
        model="gpt-resp",
        api_key="sk-test",
        api_base="https://example.invalid/v1",
        api_format="openai_responses",
    )
    resp_text = await resp_client._request_responses_text(
        "Hello\x00\ud800 world",
        max_output_tokens=2_000_000,
    )
    assert resp_text == json.dumps({"output_text": "clean ok"})
    assert captured_responses[0]["input"] == "Hello world"
    assert captured_responses[0]["max_output_tokens"] == MAX_OUTPUT_TOKEN_BUDGET
