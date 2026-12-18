"""Wave 14F unit tests for AI gateway recovery, prompt builders, and schema edge contracts."""

from __future__ import annotations

import json
from typing import Any

import pytest
from pydantic import BaseModel

from app.ai.gateway import (
    LLMCapabilityError,
    LLMResponseFormatError,
    MockClient,
    _consume_image_kwargs,
    _consume_web_search_flag,
    _extract_json_payload,
    resolve_gateway_model_config,
    run_structured_output,
)
from app.ai.job_insight_extractor import JobInsightExtractor
from app.ai.schemas import (
    JobInsightOutput,
    JobsProbeOutput,
    extract_experience_years_from_description,
    extract_explicit_experience_years,
    normalize_company_description_text,
    resolve_experience_bounds,
)
from app.services.ai_runtime_settings_service import EffectiveAIRuntimeSettings


class _DummyOutput(BaseModel):
    title: str
    url: str = "https://example.com"


def test_gateway_json_payload_recovery_preserves_urls_truncation_wrappers_and_rejects_noise() -> None:
    # Preserves // inside string URLs while stripping outside JS comments, trailing commas, and unclosed braces
    noisy = """
    Here is your output:
    ```json
    {
      // model commentary
      "insight": {
        "title": "Staff /* keep */ Engineer",
        "url": "https://jobs.example.com/a//b", /* inline comment */
      }
    ```
    """
    extracted = _extract_json_payload(
        noisy,
        provider_name="custom",
        output_type=_DummyOutput,
    )
    assert extracted == {
        "title": "Staff /* keep */ Engineer",
        "url": "https://jobs.example.com/a//b",
    }

    # Wrapper key NOT matching output_type fields stays intact; unmatched list/scalar payload fails closed
    with pytest.raises(LLMResponseFormatError) as empty_exc:
        _extract_json_payload("not json at all", provider_name="gemini")
    assert empty_exc.value.provider_name == "gemini"

    with pytest.raises(LLMResponseFormatError):
        _extract_json_payload('["a", "b"]', provider_name="anthropic")


def test_gateway_capability_guards_and_model_config_resolution() -> None:
    kw_ws = {"web_search": True, "other": 1}
    with pytest.raises(LLMCapabilityError, match="does not support web_search"):
        _consume_web_search_flag(kw_ws, provider_name="mock", supported=False)
    assert kw_ws == {"other": 1}

    kw_img_bad = {"image_base64": "abc", "image_media_type": "image/jpeg"}
    with pytest.raises(LLMCapabilityError, match="does not support image-assisted"):
        _consume_image_kwargs(kw_img_bad, provider_name="zhipu", supported=False)

    assert _consume_image_kwargs({"image_base64": "   "}, provider_name="gemini", supported=True) is None
    assert _consume_image_kwargs(
        {"image_base64": "aGVsbG8=", "image_media_type": ""},
        provider_name="gemini",
        supported=True,
    ) == {"image_base64": "aGVsbG8=", "image_media_type": "image/png"}

    def _effective(**overrides: Any) -> EffectiveAIRuntimeSettings:
        base: dict[str, Any] = {
            "llm_provider": "mock",
            "ai_enrichment_run_concurrency": 2,
            "anthropic_api_key": None,
            "anthropic_model": None,
            "anthropic_base_url": None,
            "gemini_api_key": None,
            "gemini_model": None,
            "custom_api_key": None,
            "custom_model": None,
            "custom_base_url": None,
            "custom_api_format": None,
            "zhipu_api_key": None,
        }
        base.update(overrides)
        return EffectiveAIRuntimeSettings(**base)

    assert resolve_gateway_model_config(_effective(llm_provider="mock")).litellm_model == "mock"

    with pytest.raises(ValueError, match="gemini_api_key"):
        resolve_gateway_model_config(_effective(llm_provider="gemini", gemini_model="gemini-2.5-flash"))

    with pytest.raises(ValueError, match="Unsupported LLM provider"):
        resolve_gateway_model_config(_effective(llm_provider="unknown_vendor"))

    custom_openai = resolve_gateway_model_config(
        _effective(
            llm_provider="custom",
            custom_api_format="openai_responses",
            custom_model="gpt-5",
            custom_api_key="sk-test",
            custom_base_url="https://api.example.com/v1/",
        )
    )
    assert custom_openai.api_base == "https://api.example.com/v1"
    assert custom_openai.api_format == "openai_responses"


async def test_run_structured_output_retry_exhaustion_domain_validator_and_client_guards() -> None:
    class _NoJsonClient:
        pass

    with pytest.raises(LLMCapabilityError, match="does not support structured JSON output"):
        await run_structured_output(JobsProbeOutput, "ping", client=_NoJsonClient())

    # Stateful complete_messages fake: fails validation until max_retries is exhausted
    calls: list[int] = []

    class _AlwaysInvalidCompleteClient:
        _error_provider_name = "custom"
        provider = "custom"
        api_base = "https://example.com/v1"
        api_format = "openai_chat_completions"

        async def complete_messages(self, _messages: Any, **_kwargs: Any) -> str:
            calls.append(1)
            return json.dumps({"status": "not_ok_missing_fields"})

    with pytest.raises(LLMResponseFormatError) as retry_exc:
        await run_structured_output(
            _DummyOutput,
            "extract title",
            client=_AlwaysInvalidCompleteClient(),
            max_retries=1,
        )
    assert retry_exc.value.provider_name == "custom"
    assert len(calls) == 2

    # Custom domain validator exception propagates cleanly when retries are exhausted
    class _ValidShapeCompleteClient:
        _error_provider_name = "custom"
        provider = "custom"
        api_base = "https://example.com/v1"
        api_format = "openai_chat_completions"

        async def complete_messages(self, _messages: Any, **_kwargs: Any) -> str:
            return json.dumps({"title": "Rejected Role"})

    def _reject_title(_out: _DummyOutput) -> _DummyOutput | None:
        raise ValueError("domain_rejected_title")

    with pytest.raises(ValueError, match="domain_rejected_title"):
        await run_structured_output(
            _DummyOutput,
            "extract title",
            client=_ValidShapeCompleteClient(),
            validator=_reject_title,
            max_retries=1,
        )

    # Built-in MockClient probe succeeds without external HTTP
    probe_out = await run_structured_output(
        JobsProbeOutput,
        'probe items=["alpha", "beta", "gamma"]',
        client=MockClient(),
    )
    assert probe_out.status == "ok"
    assert probe_out.items == ["alpha", "beta", "gamma"]
    assert probe_out.count == 3


def test_job_insight_extractor_prompt_builder_truncation_and_confidence_nan_guard() -> None:
    extractor = JobInsightExtractor()
    assert extractor._coerce_confidence(float("nan")) is None
    assert extractor._coerce_confidence(float("inf")) is None
    assert extractor._coerce_confidence("NaN") is None
    assert extractor._coerce_confidence(True) is None
    assert extractor._coerce_confidence(-0.5) == 0.0
    assert extractor._coerce_confidence(1.7) == 1.0
    assert extractor._coerce_confidence("0.82") == 0.82

    # Empty description fallback & long-description Requirements section preservation
    assert extractor._build_description_context("   ") == "No description"

    prefix_filler = "Overview " + ("x " * 1400)
    req_section = "\n\nRequirements:\n- Minimum 5 years Python experience\n- PostgreSQL & Prefect\n\n"
    middle_filler = "Culture " + ("y " * 1400)
    tail_note = "\n\nApply with portfolio link."
    prompt = extractor.build_prompt(
        title="Principal Backend Engineer",
        description=prefix_filler + req_section + middle_filler + tail_note,
        skill_taxonomy_candidates={
            "existing_categories": ["Engineering"],
            "existing_technologies": ["Python"],
            "existing_skills": ["python: Python"],
            "review_only_terms": ["Leadership"],
            "suppressed_review_terms": ["Synergy"],
            "role_mode": "technical_heavy",
            "role_mode_guidance": "Prefer concrete stack skills.",
        },
        related_jobs_candidates=[
            {
                "job_id": "11111111-1111-1111-1111-111111111111",
                "title": "Senior Python Engineer",
                "company_name": "Acme HK",
                "location": "Hong Kong",
            }
        ],
    )
    assert "Principal Backend Engineer" in prompt
    assert "Requirements:" in prompt
    assert "Minimum 5 years Python experience" in prompt
    assert "__TITLE__" not in prompt
    assert "__DESCRIPTION__" not in prompt


def test_schemas_experience_year_extraction_company_description_and_insight_validators() -> None:
    # Non-career calendar/founding years must not leak as career years
    assert extract_explicit_experience_years("Established since 2015 with 20 years of history") is None
    assert extract_explicit_experience_years("Up to 4 years of relevant experience") == (0, 4)
    assert extract_explicit_experience_years("3-5 years of backend experience") == (3, 5)
    assert extract_explicit_experience_years("At least 7 years experience in Java") == (7, None)

    desc = (
        "About Us:\n20 years serving Asia.\n\n"
        "Requirements:\n- At least 6 years of architecture experience.\n"
    )
    assert extract_experience_years_from_description(desc) == (6, None)

    assert resolve_experience_bounds("not_specified", 3, 5) == (None, None, "unspecified")
    assert resolve_experience_bounds("mid", None, None, summary="4-6 years experience") == (
        4,
        6,
        "text",
    )
    assert resolve_experience_bounds("senior", None, None, description=desc) == (6, None, "text")
    default_bounds = resolve_experience_bounds("entry", None, None)
    assert default_bounds[2] == "seniority_default"

    with pytest.raises(ValueError, match="empty company description"):
        normalize_company_description_text("   \n  ")
    with pytest.raises(ValueError, match="process narration"):
        normalize_company_description_text(
            "I am checking the official company website and then I'll condense it."
        )
    assert (
        normalize_company_description_text("Visit [Acme](https://acme.example) in HK.")
        == "Visit Acme in HK."
    )

    insight = JobInsightOutput.model_validate(
        {
            "summary": "Lead Python API architecture.",
            "skills": '["Python", "FastAPI"]',
            "experience": "null",
            "related_jobs": "none",
        }
    )
    assert [s.name for s in insight.skills] == ["Python", "FastAPI"]
    assert insight.experience.experience_level == "not_specified"
    assert insight.related_jobs == []
