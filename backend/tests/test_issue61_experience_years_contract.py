"""Regression tests for Issue #61: searchable experience bounds for all specified levels."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from app.ai import gateway
from app.ai.batch_adapter import AnthropicBatchAdapter
from app.ai.gateway import GeminiClient
from app.ai.job_insight_extractor import JobInsightExtractor, JobInsightValidationError
from app.ai.schemas import (
    SENIORITY_DEFAULT_EXPERIENCE_BOUNDS,
    JobInsightExperienceOutput,
    JobInsightOutput,
    extract_experience_years_from_description,
    extract_explicit_experience_years,
)


def _base_insight(experience: dict) -> dict:
    return {
        "summary": "Lead SAP delivery programs across APAC.",
        "skills": [],
        "experience": experience,
        "related_jobs": [],
        "confidence": 0.9,
    }


@pytest.mark.parametrize(
    ("level", "expected_bounds"),
    list(SENIORITY_DEFAULT_EXPERIENCE_BOUNDS.items()),
)
def test_job_insight_experience_populates_canonical_seniority_bounds_when_missing(
    level: str, expected_bounds: tuple[int, int | None]
) -> None:
    exp = JobInsightExperienceOutput.model_validate(
        {
            "experience_level": level,
            "experience_min_years": None,
            "experience_max_years": None,
            "summary": "Seniority inferred from role title.",
            "evidence": ["Lead responsibilities"],
        }
    )
    assert (exp.experience_min_years, exp.experience_max_years) == expected_bounds
    dumped = exp.to_experience_dict()
    assert (dumped["experience_min_years"], dumped["experience_max_years"]) == expected_bounds


def test_not_specified_keeps_null_bounds_and_explicit_bounds_are_never_overwritten() -> None:
    unspecified = JobInsightExperienceOutput.model_validate(
        {
            "experience_level": "not_specified",
            "experience_min_years": 3,
            "experience_max_years": 5,
            "summary": None,
            "evidence": [],
        }
    )
    assert (unspecified.experience_min_years, unspecified.experience_max_years) == (None, None)

    explicit = JobInsightExperienceOutput.model_validate(
        {
            "experience_level": "lead_level",
            "experience_min_years": 4,
            "experience_max_years": 6,
            "summary": "4-6 years leading SAP teams",
            "evidence": ["4-6 years"],
        }
    )
    assert (explicit.experience_min_years, explicit.experience_max_years) == (4, 6)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("At least 6 years of backend engineering", (6, None)),
        ("Minimum 4-7 years in SAP delivery", (4, 7)),
        ("8+ yrs enterprise architecture experience", (8, None)),
        ("具有5年或以上相關工作經驗", (5, None)),
        ("3至5年系統開發經驗", (3, 5)),
        ("Founded in 2015 with over 10 years of history", None),
        ("Requires a 4-year bachelor degree in CS", None),
    ],
)
def test_extract_explicit_experience_years_handles_real_patterns_and_avoids_false_positives(
    text: str, expected: tuple[int, int | None] | None
) -> None:
    assert extract_explicit_experience_years(text) == expected


@pytest.mark.asyncio
async def test_gateway_extractor_upgrades_seniority_default_from_description_years(
    monkeypatch,
) -> None:
    async def fake_acompletion(**_kwargs):
        return {
            "id": "resp-61",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": json.dumps(
                            _base_insight(
                                {
                                    "experience_level": "lead_level",
                                    "experience_min_years": None,
                                    "experience_max_years": None,
                                    "summary": "Lead level SAP role.",
                                    "evidence": ["SAP Project Management Lead"],
                                }
                            )
                        ),
                    },
                }
            ],
        }

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )
    extractor = JobInsightExtractor()
    extractor.llm = GeminiClient("test-key", "gemini-2.5-flash")

    with_explicit_desc = await extractor.extract(
        title="SAP Project Management Lead - Accenture",
        description=(
            "Founded in 1989 with 35 years of history.\n"
            "Requirements: Minimum 9 years of SAP project management experience."
        ),
    )
    assert with_explicit_desc["experience"]["experience_level"] == "lead_level"
    assert with_explicit_desc["experience"]["experience_min_years"] == 9
    assert with_explicit_desc["experience"]["experience_max_years"] is None

    without_explicit_desc = await extractor.extract(
        title="SAP Project Management Lead - Accenture",
        description="Lead complex SAP S/4HANA transformation programs across APAC.",
    )
    assert without_explicit_desc["experience"]["experience_level"] == "lead_level"
    assert without_explicit_desc["experience"]["experience_min_years"] == 7
    assert without_explicit_desc["experience"]["experience_max_years"] is None


@pytest.mark.asyncio
async def test_legacy_generate_json_extractor_and_batch_adapter_resolve_experience_bounds() -> None:
    class _Double:
        async def generate_json(self, _prompt: str):
            return _base_insight(
                {
                    "experience_level": "senior_level",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": "Senior engineer.",
                    "evidence": ["Senior role"],
                }
            )

    extractor = JobInsightExtractor()
    extractor.llm = _Double()
    insight = await extractor.extract(
        title="Senior Software Engineer",
        description="At least 6 years of Python and PostgreSQL experience required.",
    )
    assert insight["experience"]["experience_min_years"] == 6
    assert insight["experience"]["experience_max_years"] is None

    adapter = AnthropicBatchAdapter(api_key="sk-ant", model="claude-3-5-sonnet-20241022")
    settled = adapter.settle_item_text(
        "job-61",
        json.dumps(
            _base_insight(
                {
                    "experience_level": "lead_level",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": "Lead level.",
                    "evidence": ["Project Lead"],
                }
            )
        ),
        output_type=JobInsightOutput,
    )
    assert settled.ok is True
    assert isinstance(settled.parsed_output, JobInsightOutput)
    assert settled.parsed_output.experience.experience_min_years == 7
    assert settled.parsed_output.experience.experience_max_years is None


def test_validate_result_rejects_specified_level_without_any_year_bound() -> None:
    with pytest.raises(JobInsightValidationError, match="experience bounds are required"):
        JobInsightExtractor().validate_result(
            _base_insight(
                {
                    "experience_level": "lead_level",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": "Lead level",
                    "evidence": ["Lead"],
                }
            ),
            skill_taxonomy_candidates={},
            related_jobs_candidates=[],
        )


def test_extract_experience_years_from_description_requires_experience_hint() -> None:
    assert (
        extract_experience_years_from_description(
            "Over 20 years of market leadership.\nMust have 4-6 years of FastAPI experience."
        )
        == (4, 6)
    )
