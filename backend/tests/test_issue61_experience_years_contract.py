"""Regression tests for Issue #61: searchable experience bounds for all specified levels."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any, cast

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
        ("Bachelor's degree in Computer Science with 5+ years of relevant experience", (5, None)),
        ("Degree holder with 3-5 years' working experience", (3, 5)),
        ("5 years' relevant experience in audit", (5, None)),
        ("5 years of SAP project management experience", (5, None)),
        ("5 years+ experience in cloud infrastructure", (5, None)),
        ("5 年以上相關工作經驗", (5, None)),
        ("5年以上系统开发经验", (5, None)),
        ("Up to 3 years of experience in QA", (0, 3)),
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


def test_extract_experience_years_from_description_handles_requirements_bullets_and_simplified_chinese() -> None:
    assert (
        extract_experience_years_from_description(
            "About us:\nOver 20 years of market leadership.\n\n"
            "Requirements:\n- 6+ years in SAP delivery\n- Strong communication"
        )
        == (6, None)
    )
    assert (
        extract_experience_years_from_description(
            "职位要求：\n- 至少4年后端开发经验"
        )
        == (4, None)
    )


@pytest.mark.asyncio
async def test_gateway_extractor_upgrades_bare_seniority_default_from_description_years(
    monkeypatch,
) -> None:
    async def fake_acompletion(**_kwargs):
        return {
            "id": "resp-61-default",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": json.dumps(
                            _base_insight(
                                {
                                    "experience_level": "lead_level",
                                    "experience_min_years": 7,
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

    upgraded = await extractor.extract(
        title="SAP Project Management Lead - Accenture",
        description="Requirements:\n- Minimum 9 years in SAP project delivery",
    )
    assert upgraded["experience"]["experience_min_years"] == 9
    assert upgraded["experience"]["experience_max_years"] is None


def test_batch_publish_repairs_seniority_default_using_job_description_and_reuse_fixes_historical_donor() -> None:
    from uuid import uuid4

    from sqlalchemy import create_engine
    from sqlalchemy.dialects.postgresql import UUID as PG_UUID
    from sqlalchemy.ext.compiler import compiles
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool

    from app.database import Base
    from app.models import Company, Job
    from app.models.current_taxonomy import CurrentJobSkillAssignment
    from app.services.ai_enrichment_service import AIEnrichmentService
    from app.utils.time import utc_now
    from app.workflows.enrichment_batch_items import publish_job_batch_entry

    @compiles(PG_UUID, "sqlite")
    def _compile_uuid(_type, _compiler, **_kwargs):
        return "CHAR(32)"

    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            Company.__table__,
            Job.__table__,
            CurrentJobSkillAssignment.__table__,
        ],
    )
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    try:
        with factory() as db:
            co = Company(
                company_id="co-61",
                source_site="jobsdb",
                source_company_id="co-61",
                name="Accenture",
            )
            db.add(co)
            db.flush()
            batch_job = Job(
                id=cast(Any, uuid4()),
                job_id="jobsdb:61-batch",
                source_site="jobsdb",
                source_job_id="61-batch",
                company_id=co.id,
                title="SAP Project Management Lead",
                description="Requirements:\n- Minimum 9 years of SAP project management experience.",
            )
            donor_job = Job(
                id=cast(Any, uuid4()),
                job_id="jobsdb:61-donor",
                source_site="jobsdb",
                source_job_id="61-donor",
                company_id=co.id,
                title="SAP Lead Consultant",
                description=(
                    "Lead enterprise SAP S/4HANA transformation engagements across APAC regions "
                    "and manage cross-functional delivery streams with senior stakeholders."
                ),
                ai_enriched_at=utc_now(),
                ai_summary="Lead enterprise SAP S/4HANA programs.",
                experience_level="lead_level",
                experience_min_years=None,
                experience_max_years=None,
            )
            target_job = Job(
                id=cast(Any, uuid4()),
                job_id="jobsdb:61-target",
                source_site="jobsdb",
                source_job_id="61-target",
                company_id=co.id,
                title="SAP Lead Consultant",
                description=donor_job.description,
            )
            db.add_all([batch_job, donor_job, target_job])
            db.flush()
            db.add(
                CurrentJobSkillAssignment(
                    job_id=cast(Any, donor_job.id),
                    skill_code="enterprise.sap",
                    source="ai-extraction",
                    confidence=cast(Any, 0.9),
                )
            )
            db.commit()
            batch_job_id = batch_job.id
            target_job_id = target_job.id

        ok, status, err = publish_job_batch_entry(
            resolved_factory=factory,
            ai_service=AIEnrichmentService(),
            job_id=batch_job_id,
            parsed_output=_base_insight(
                {
                    "experience_level": "lead_level",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": "Lead level.",
                    "evidence": ["SAP Project Management Lead"],
                }
            ),
            llm_status={"active_provider": "anthropic", "active_model": "claude"},
        )
        assert (ok, status, err) == (True, "completed", None)
        with factory() as db:
            saved = db.get(Job, batch_job_id)
            assert saved is not None
            assert saved.experience_min_years == 9
            assert saved.experience_max_years is None

            target = db.get(Job, target_job_id)
            assert target is not None
            reused = AIEnrichmentService()._find_reusable_enrichment(
                db,
                job_id=cast(Any, target.id),
                enrichment_input=cast(Any, SimpleNamespace(origin="jobsdb")),
                inputs={
                    "title": target.title,
                    "description": target.description,
                    "skill_taxonomy_candidates": {
                        "assignable_skill_codes": ["enterprise.sap"],
                        "existing_skills": ["enterprise.sap: SAP"],
                    },
                    "related_jobs_candidates": [],
                },
            )
            assert reused is not None
            _donor_id, reused_insight, _llm = reused
            assert reused_insight["experience"]["experience_level"] == "lead_level"
            assert reused_insight["experience"]["experience_min_years"] == 7
            assert reused_insight["experience"]["experience_max_years"] is None
    finally:
        engine.dispose()
