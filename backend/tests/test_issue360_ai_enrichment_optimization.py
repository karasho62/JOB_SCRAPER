"""Unit tests for Issue #360 Slice 3: AI Enrichment Speed + Quality Overhaul."""

from __future__ import annotations

import asyncio
import inspect
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel
from sqlalchemy import create_engine, event
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.ai import gateway
from app.ai.gateway import (
    DEFAULT_ANTHROPIC_HEADERS,
    AnthropicClient,
    GeminiClient,
    LLMResponseFormatError,
    resolve_gateway_model_config,
    run_structured_output,
)
from app.ai.job_insight_extractor import (
    JobInsightExtractor,
    JobInsightValidationError,
)
from app.database import Base
from app.job_intelligence.current_taxonomies import enrichment as skill_enrichment_mod
from app.job_intelligence.current_taxonomies.enrichment import CurrentSkillEnrichment
from app.job_intelligence.current_taxonomies.skill_curation import (
    resolve_skill_curation,
)
from app.models.company import Company
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.models.source_job_attributes import (
    JobSourceAttributeProjection,
    SOURCE_JOB_ATTRIBUTE_TABLES,
)
from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
from app.services import ai_enrichment_service as ai_enrichment_mod
from app.services import enrichment_run_service as run_service_mod
from app.services.ai_enrichment_service import AIEnrichmentService
from app.services.ai_runtime_settings_service import EffectiveAIRuntimeSettings
from app.services.company_enrichment_service import CompanyEnrichmentService
from app.services.enrichment_run_service import EnrichmentRunService
from app.workflows import enrichment_flows
from scripts import serve_prefect_flows


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _make_sqlite_db(*tables):
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    return engine, factory


def _litellm_reply(text: str) -> dict:
    return {
        "id": "resp-issue360",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": text}}],
    }


def _seed_large_skill_taxonomy(db, *, count: int = 160) -> None:
    """Seed categories, technologies, and `count` assignable skills plus aliases."""
    db.add_all(
        [
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="devops",
                parent_code=None,
                level="category",
                labels={"en": "DevOps"},
                sort_order=1,
                is_assignable=False,
                is_active=True,
            ),
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="devops.containers",
                parent_code="devops",
                level="technology",
                labels={"en": "Containers"},
                sort_order=2,
                is_assignable=False,
                is_active=True,
            ),
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="backend",
                parent_code=None,
                level="category",
                labels={"en": "Backend"},
                sort_order=3,
                is_assignable=False,
                is_active=True,
            ),
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="backend.languages",
                parent_code="backend",
                level="technology",
                labels={"en": "Backend Languages"},
                sort_order=4,
                is_assignable=False,
                is_active=True,
            ),
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="product",
                parent_code=None,
                level="category",
                labels={"en": "Product & Delivery"},
                sort_order=5,
                is_assignable=False,
                is_active=True,
            ),
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="product.tools",
                parent_code="product",
                level="technology",
                labels={"en": "Product Tools"},
                sort_order=6,
                is_assignable=False,
                is_active=True,
            ),
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="filler",
                parent_code=None,
                level="category",
                labels={"en": "Filler"},
                sort_order=7,
                is_assignable=False,
                is_active=True,
            ),
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="filler.misc",
                parent_code="filler",
                level="technology",
                labels={"en": "Misc"},
                sort_order=8,
                is_assignable=False,
                is_active=True,
            ),
        ]
    )
    core_skills = [
        ("devops.containers.kubernetes", "devops.containers", "Kubernetes", 10),
        ("devops.containers.docker", "devops.containers", "Docker", 11),
        ("devops.containers.helm", "devops.containers", "Helm", 12),
        ("backend.languages.python", "backend.languages", "Python", 20),
        ("backend.languages.go", "backend.languages", "Go", 21),
        ("backend.languages.c", "backend.languages", "C", 22),
        ("backend.languages.csharp", "backend.languages", "C#", 23),
        ("backend.languages.angularjs", "backend.languages", "AngularJS", 24),
        ("product.tools.jira", "product.tools", "Jira", 30),
        ("product.tools.confluence", "product.tools", "Confluence", 31),
    ]
    for code, parent_code, label, order in core_skills:
        db.add(
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code=code,
                parent_code=parent_code,
                level="skill",
                labels={"en": label},
                sort_order=order,
                is_assignable=True,
                is_active=True,
            )
        )
    for idx in range(count - len(core_skills)):
        db.add(
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code=f"filler.misc.skill_{idx:03d}",
                parent_code="filler.misc",
                level="skill",
                labels={"en": f"FillerSkill{idx:03d}"},
                sort_order=100 + idx,
                is_assignable=True,
                is_active=True,
            )
        )
    db.add_all(
        [
            CurrentTaxonomyAliasRecord(
                taxonomy="skill",
                node_code="devops.containers.kubernetes",
                alias="K8s",
                normalized_alias="k8s",
            ),
            CurrentTaxonomyAliasRecord(
                taxonomy="skill",
                node_code="backend.languages.go",
                alias="Golang",
                normalized_alias="golang",
            ),
            CurrentTaxonomyAliasRecord(
                taxonomy="skill",
                node_code="backend.languages.angularjs",
                alias="Angular JS",
                normalized_alias="angular js",
            ),
        ]
    )
    db.flush()


# ---------------------------------------------------------------------------
# 1. Skill Curation Memoization & Prompt Terms
# ---------------------------------------------------------------------------


def test_skill_curation_memoizes_tables_and_exposes_prompt_curation_terms() -> None:
    from app.job_intelligence.current_taxonomies import skill_curation

    assert hasattr(skill_curation, "get_prompt_curation_terms")
    review_terms, suppressed_terms = skill_curation.get_prompt_curation_terms()
    assert isinstance(review_terms, list) and "TCP/IP" in review_terms
    assert isinstance(suppressed_terms, list) and "large language models" in suppressed_terms

    # Mutating returned copies must not corrupt cached values.
    review_terms.append("MUTATED")
    suppressed_terms.append("MUTATED")
    review_again, suppressed_again = skill_curation.get_prompt_curation_terms()
    assert "MUTATED" not in review_again
    assert "MUTATED" not in suppressed_again

    # Memoized resolution still classifies generic, alias, and suppressed terms.
    generic = resolve_skill_curation("Data Governance")
    assert generic is not None and generic.kind == "generic"
    suppressed = resolve_skill_curation("Large Language Models")
    assert suppressed is not None and suppressed.kind == "reject"
    assert hasattr(skill_curation, "_get_generic_tags_map")
    assert hasattr(skill_curation._get_generic_tags_map, "cache_info")


# ---------------------------------------------------------------------------
# 2. Skill Taxonomy Caching, Smart Pre-Filtering & Unresolved Upgrade
# ---------------------------------------------------------------------------


def test_prompt_normalizes_each_job_once_without_caching_job_text(monkeypatch) -> None:
    engine, factory = _make_sqlite_db(
        CurrentTaxonomyNodeRecord.__table__, CurrentTaxonomyAliasRecord.__table__,
    )
    try:
        with factory() as db:
            _seed_large_skill_taxonomy(db, count=160)
            db.commit()
            service = CurrentSkillEnrichment(db)
            terms = [f"Suppressed {i}" for i in range(30)]
            monkeypatch.setattr(
                skill_enrichment_mod, "get_prompt_curation_terms", lambda: ([], terms)
            )
            normalizer = skill_enrichment_mod._normalize_job_scan_text
            scans = []

            def scan(text):
                scans.append(text)
                return normalizer(text)

            monkeypatch.setattr(skill_enrichment_mod, "_normalize_job_scan_text", scan)
            for role in ("technical_heavy", "product_ba_support"):
                first = service.build_skill_prompt(
                    role_mode=role, job_text="K8s and Suppressed 29", max_candidate_skills=12,
                )
                second = service.build_skill_prompt(
                    role_mode=role, job_text="Python and Suppressed 28", max_candidate_skills=12,
                )
                assert cast(list[str], first["suppressed_review_terms"])[:2] == ["Suppressed 2", "Suppressed 29"]
                assert cast(list[str], second["suppressed_review_terms"])[:2] == ["Suppressed 2", "Suppressed 28"]
                assert first["existing_skills"] != second["existing_skills"]
            assert scans == ["K8s and Suppressed 29", "Python and Suppressed 28"] * 2
            assert not any(text in repr(service._get_taxonomy_snapshot()) for text in scans)
    finally:
        engine.dispose()


def test_skill_matches_equal_exhaustive_scan_for_overlaps_and_boundaries() -> None:
    engine, factory = _make_sqlite_db(
        CurrentTaxonomyNodeRecord.__table__, CurrentTaxonomyAliasRecord.__table__,
    )
    try:
        with factory() as db:
            _seed_large_skill_taxonomy(db, count=160)
            db.commit()
            service = CurrentSkillEnrichment(db)
            snapshot = service._get_taxonomy_snapshot()
            phrases = [
                "", "C", "C#", "Golang, Google, go+ and .go", "C + +",
                "AngularJS .NET, 後端 Ｐｙｔｈｏｎ", "backend.languages.csharp",
                "K8s Docker docker.helm / Google Cloud", "Ｋ８Ｓ", "angularjsangularjs",
                "Go-go goC#.c++", "前端框架", "!!!",
                *snapshot.exact_skill_map,
            ]
            for phrase in phrases:
                text = skill_enrichment_mod._normalize_job_scan_text(phrase)
                codes = {
                    code for key, code in snapshot.exact_skill_map.items()
                    if key in text and (
                        len(key) > 3 or skill_enrichment_mod._compile_short_key_pattern(key).search(text)
                    )
                }
                assert service._match_direct_skill_codes(phrase, snapshot) == [
                    node.code for node in snapshot.skill_nodes if node.code in codes
                ]
    finally:
        engine.dispose()


def test_skill_prompt_prefiltering_includes_guidance_direct_hits_siblings_and_full_maps() -> None:
    engine, factory = _make_sqlite_db(
        CurrentTaxonomyNodeRecord.__table__,
        CurrentTaxonomyAliasRecord.__table__,
    )
    try:
        with factory() as db:
            _seed_large_skill_taxonomy(db, count=160)
            db.commit()

            enrichment = CurrentSkillEnrichment(db)
            prompt: dict[str, Any] = enrichment.build_skill_prompt(
                role_mode="technical_heavy",
                job_text="Senior Platform Engineer using K8s, Python, and C#. Experience at Google Cloud.",
                max_candidate_skills=25,
            )

            assert len(prompt["existing_skills"]) <= 25
            assert len(prompt["assignable_skill_codes"]) == 160
            assert isinstance(prompt["exact_skill_map"], dict)
            assert prompt["exact_skill_map"]["k8s"] == "devops.containers.kubernetes"
            assert prompt["exact_skill_map"]["angularjs"] == "backend.languages.angularjs"

            # Direct hits (K8s alias -> Kubernetes, Python, C#) and 2-level siblings (Docker, Helm).
            skills_text = "\n".join(prompt["existing_skills"])
            assert "devops.containers.kubernetes: Kubernetes" in skills_text
            assert "devops.containers.docker: Docker" in skills_text
            assert "devops.containers.helm: Helm" in skills_text
            assert "backend.languages.python: Python" in skills_text
            assert "backend.languages.csharp: C#" in skills_text

            # Role-mode guidance & curation lists must be populated.
            assert prompt["role_mode_guidance"]
            assert "hard technical skills" in str(prompt["role_mode_guidance"]).lower()
            assert prompt["review_only_terms"]
            assert prompt["suppressed_review_terms"]

            # Word-boundary short-term check: "Google" should NOT match short key "Go",
            # and "React" / "C#" should NOT match short key "C" as a direct hit.
            no_go_prompt: dict[str, Any] = enrichment.build_skill_prompt(
                role_mode="technical_heavy",
                job_text="Work at Google with React and C#.",
                max_candidate_skills=12,
            )
            direct_hit_codes = set(
                enrichment._match_direct_skill_codes(
                    "Work at Google with React and C#.",
                    enrichment._get_taxonomy_snapshot(),
                )
            )
            assert "backend.languages.csharp" in direct_hit_codes
            assert "backend.languages.go" not in direct_hit_codes
            assert "backend.languages.c" not in direct_hit_codes
            assert len(no_go_prompt["existing_skills"]) <= 12

            # Without job_text, preserve full skill list cleanly.
            full_prompt: dict[str, Any] = enrichment.build_skill_prompt(role_mode="product_ba_support")
            assert len(full_prompt["existing_skills"]) == 160
            assert "product / ba / support" in str(full_prompt["role_mode_guidance"]).lower()
    finally:
        engine.dispose()


def test_skill_taxonomy_cache_avoids_repeated_sql_and_isolates_distinct_engines() -> None:
    engine1, factory1 = _make_sqlite_db(
        CurrentTaxonomyNodeRecord.__table__,
        CurrentTaxonomyAliasRecord.__table__,
    )
    engine2, factory2 = _make_sqlite_db(
        CurrentTaxonomyNodeRecord.__table__,
        CurrentTaxonomyAliasRecord.__table__,
    )
    queries: list[str] = []

    def _record(_conn, _cursor, statement, _params, _ctx, _many):
        if "current_taxonomy" in statement.lower():
            queries.append(statement)

    event.listen(engine1, "before_cursor_execute", _record)
    try:
        with factory1() as db1:
            db1.add(
                CurrentTaxonomyNodeRecord(
                    taxonomy="skill",
                    code="backend.python",
                    parent_code=None,
                    level="skill",
                    labels={"en": "Python"},
                    sort_order=1,
                    is_assignable=True,
                    is_active=True,
                )
            )
            db1.commit()

            enrichment1 = CurrentSkillEnrichment(db1)
            enrichment1.build_skill_prompt(role_mode="technical_heavy")
            first_query_count = len(queries)
            assert first_query_count >= 1

            # Second call within TTL must hit cache (0 additional SQL queries).
            enrichment1.build_skill_prompt(role_mode="technical_heavy")
            assert len(queries) == first_query_count

            # Distinct SQLite engine must NEVER see engine1's cached taxonomy.
            with factory2() as db2:
                db2.add(
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="platform.kubernetes",
                        parent_code=None,
                        level="skill",
                        labels={"en": "Kubernetes"},
                        sort_order=1,
                        is_assignable=True,
                        is_active=True,
                    )
                )
                db2.commit()
                prompt2 = CurrentSkillEnrichment(db2).build_skill_prompt(
                    role_mode="technical_heavy"
                )
                assert prompt2["assignable_skill_codes"] == ["platform.kubernetes"]

            # Invalidation forces reload on next call.
            skill_enrichment_mod.invalidate_skill_taxonomy_cache()
            enrichment1.build_skill_prompt(role_mode="technical_heavy")
            assert len(queries) > first_query_count
    finally:
        event.remove(engine1, "before_cursor_execute", _record)
        engine1.dispose()
        engine2.dispose()


def test_replace_job_skills_upgrades_unresolved_exact_matches_and_curated_terms() -> None:
    engine, factory = _make_sqlite_db(
        CurrentTaxonomyNodeRecord.__table__,
        CurrentTaxonomyAliasRecord.__table__,
        CurrentJobSkillAssignment.__table__,
        CurrentSkillCandidate.__table__,
        CurrentJobSkillMention.__table__,
    )
    try:
        with factory() as db:
            _seed_large_skill_taxonomy(db, count=20)
            db.commit()

            job_id = uuid4()
            enrichment = CurrentSkillEnrichment(db)
            projection: dict[str, Any] = enrichment.replace_job_skills(
                job_id=job_id,
                extracted_skills=[
                    # Exact match (AngularJS) emitted as unresolved -> upgrade to match_existing!
                    {"name": "AngularJS", "disposition": "unresolved"},
                    # Alias match (K8s) emitted as unresolved -> upgrade to match_existing!
                    {"name": "K8s", "disposition": "unresolved"},
                    # Curated generic term emitted as unresolved -> generic_tag!
                    {"name": "Data Governance", "disposition": "unresolved"},
                    # Curated suppressed term emitted as unresolved -> rejected!
                    {"name": "Large Language Models", "disposition": "unresolved"},
                    # Genuinely novel technical term -> candidate!
                    {"name": "QuantumCompilerXYZ", "disposition": "unresolved"},
                ],
                confidence=0.9,
                provenance={"model": "test"},
            )
            db.flush()

            assigned_codes = {item["skill_code"] for item in projection["skills"]}
            assert assigned_codes == {
                "backend.languages.angularjs",
                "devops.containers.kubernetes",
            }

            mentions = {
                m.raw_name: m
                for m in db.query(CurrentJobSkillMention)
                .filter_by(job_id=job_id, status="active")
                .all()
            }
            assert mentions["AngularJS"].resolution == "match_existing"
            assert mentions["AngularJS"].skill_code == "backend.languages.angularjs"
            assert mentions["K8s"].resolution == "match_existing"
            assert mentions["K8s"].skill_code == "devops.containers.kubernetes"
            assert mentions["Data Governance"].resolution == "generic_tag"
            assert mentions["Data Governance"].generic_tag == "Data Governance"
            assert mentions["Large Language Models"].resolution == "rejected"
            assert mentions["Large Language Models"].rejection_reason == "suppressed_generic_term"
            assert mentions["QuantumCompilerXYZ"].resolution == "candidate"

            candidates = db.query(CurrentSkillCandidate).all()
            assert [c.canonical_raw_name for c in candidates] == ["QuantumCompilerXYZ"]
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 3. JobInsightExtractor Compact Payload, Deterministic Skill Repair, temp=0
# ---------------------------------------------------------------------------


def test_format_related_jobs_candidates_emits_compact_schema_only() -> None:
    extractor = JobInsightExtractor()
    cand_id = uuid4()
    formatted = extractor._format_related_jobs_candidates(
        [
            {
                "id": cand_id,
                "job_id": "jobsdb:9999",
                "origin": "jobsdb",
                "title": "Staff Backend Engineer",
                "company_name": "Acme Tech",
                "location": "Hong Kong",
                "employment_types": ["Full-time"],
                "posted_date": "2026-12-01",
                "job_intelligence_availability": {
                    "source_attributes": {"available": True},
                    "skills": {"available": True},
                },
                "semantic_score": 0.9123,
                "skill_overlap_score": 0.75,
                "freshness_score": 1.0,
                "combined_score": 0.8923,
            }
        ]
    )
    assert str(cand_id) in formatted
    assert "Staff Backend Engineer" in formatted
    assert "Acme Tech" in formatted
    assert "job_intelligence_availability" not in formatted
    assert "semantic_score" not in formatted
    assert "combined_score" not in formatted
    assert '"job_id"' not in formatted
    assert '"origin"' not in formatted


@pytest.mark.asyncio
async def test_gateway_extractor_repairs_skills_without_retry_and_uses_temperature_zero(
    monkeypatch,
) -> None:
    calls: list[dict] = []
    valid_related_id = str(uuid4())

    async def fake_acompletion(**kwargs):
        calls.append(kwargs)
        return _litellm_reply(
            json.dumps(
                {
                    "summary": "Build scalable Kubernetes and Python backend services.",
                    "skills": [
                        # Trailing-slug wrong prefix -> repairs to devops.containers.kubernetes
                        {
                            "name": "Kubernetes",
                            "disposition": "match_existing",
                            "existing_skill": "cloud.wrong.kubernetes",
                            "evidence": "Kubernetes",
                        },
                        # Display name placed into existing_skill -> repairs via exact_skill_map
                        {
                            "name": "Python",
                            "disposition": "match_existing",
                            "existing_skill": "Python",
                            "evidence": "Python",
                        },
                        # Unmappable hallucinated code -> demoted cleanly to unresolved
                        {
                            "name": "InternalMeshTool",
                            "disposition": "match_existing",
                            "existing_skill": "totally.made.up.code",
                            "evidence": "InternalMeshTool",
                        },
                        # Exact-match emitted as unresolved -> upgraded to match_existing
                        {
                            "name": "Docker",
                            "disposition": "unresolved",
                            "existing_skill": None,
                            "evidence": "Docker",
                        },
                    ],
                    "experience": {
                        "experience_level": "senior_level",
                        "experience_min_years": 5,
                        "experience_max_years": None,
                        "summary": "5+ years experience.",
                        "evidence": ["5+ years"],
                    },
                    "related_jobs": [
                        {
                            "job_id": valid_related_id,
                            "reason": "Strong backend platform overlap.",
                        }
                    ],
                    "confidence": 0.92,
                }
            )
        )

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    extractor = JobInsightExtractor()
    extractor.llm = GeminiClient("test-key", "gemini-2.5-flash")
    insight = await extractor.extract(
        title="Senior Platform Engineer",
        description="Kubernetes, Python, Docker, InternalMeshTool. 5+ years.",
        skill_taxonomy_candidates={
            "existing_skills": [
                "devops.containers.kubernetes: Kubernetes",
                "devops.containers.docker: Docker",
                "backend.languages.python: Python",
            ],
            "assignable_skill_codes": [
                "devops.containers.kubernetes",
                "devops.containers.docker",
                "backend.languages.python",
            ],
            "exact_skill_map": {
                "devops.containers.kubernetes": "devops.containers.kubernetes",
                "kubernetes": "devops.containers.kubernetes",
                "k8s": "devops.containers.kubernetes",
                "devops.containers.docker": "devops.containers.docker",
                "docker": "devops.containers.docker",
                "backend.languages.python": "backend.languages.python",
                "python": "backend.languages.python",
            },
        },
        related_jobs_candidates=[{"id": valid_related_id, "title": "Platform Engineer"}],
    )

    # Zero validation retries needed!
    assert len(calls) == 1
    assert calls[0].get("temperature") == 0.0

    by_name = {item["name"]: item for item in insight["skills"]}
    assert by_name["Kubernetes"]["disposition"] == "match_existing"
    assert by_name["Kubernetes"]["existing_skill"] == "devops.containers.kubernetes"
    assert by_name["Python"]["disposition"] == "match_existing"
    assert by_name["Python"]["existing_skill"] == "backend.languages.python"
    assert by_name["InternalMeshTool"]["disposition"] == "unresolved"
    assert "existing_skill" not in by_name["InternalMeshTool"]
    assert by_name["Docker"]["disposition"] == "match_existing"
    assert by_name["Docker"]["existing_skill"] == "devops.containers.docker"

    # Direct validate_result MUST stay strictly raising for invalid skill codes.
    with pytest.raises(JobInsightValidationError, match="not an active assignable Skill code"):
        extractor.validate_result(
            {
                "summary": "Summary",
                "skills": [
                    {
                        "name": "Fake",
                        "disposition": "match_existing",
                        "existing_skill": "totally.made.up.code",
                    }
                ],
                "experience": {
                    "experience_level": "not_specified",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": None,
                    "evidence": [],
                },
                "related_jobs": [],
            },
            skill_taxonomy_candidates={
                "assignable_skill_codes": ["backend.languages.python"]
            },
            related_jobs_candidates=[],
        )


@pytest.mark.asyncio
async def test_extract_with_runtime_accepts_preresolved_client_and_respects_override(
    monkeypatch,
) -> None:
    from app.ai import job_insight_extractor as mod

    monkeypatch.setattr(
        mod,
        "resolve_current_llm_runtime",
        lambda: pytest.fail("Should not call resolve_current_llm_runtime when pre-resolved client passed"),
    )

    class _Double:
        model = "preresolved-model"

        async def generate_json(self, _prompt):
            return {
                "summary": "Summary from pre-resolved client.",
                "skills": [],
                "experience": {
                    "experience_level": "not_specified",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": None,
                    "evidence": [],
                },
                "related_jobs": [],
                "confidence": 0.8,
            }

    extractor = JobInsightExtractor()
    captured = await extractor.extract_with_runtime(
        title="Backend Engineer",
        description="Build APIs",
        client=_Double(),
        runtime_status={"active_provider": "custom", "active_model": "preresolved-model"},
    )
    assert captured.insight["summary"] == "Summary from pre-resolved client."
    assert captured.runtime_status == {
        "active_provider": "custom",
        "active_model": "preresolved-model",
    }


# ---------------------------------------------------------------------------
# 4. Gateway Protocol Hardening (Errors, Proxy System Fold, Headers, Caching)
# ---------------------------------------------------------------------------


def test_gateway_zero_banned_substring_and_custom_anthropic_proxy_headers() -> None:
    gateway_src = inspect.getsource(gateway)
    assert "zhipu" + "ai" not in gateway_src

    proxy_settings = EffectiveAIRuntimeSettings(
        llm_provider="anthropic",
        ai_enrichment_run_concurrency=3,
        gemini_api_key=None,
        gemini_model="gemini-2.5-flash",
        anthropic_api_key="sk-proxy",
        anthropic_model="claude-sonnet-4-5",
        anthropic_base_url="https://kuaipao.ai/v1",
        custom_api_key=None,
        custom_model=None,
        custom_base_url=None,
        custom_api_format="anthropic",
        zhipu_api_key=None,
    )
    proxy_cfg = resolve_gateway_model_config(proxy_settings)
    assert proxy_cfg.extra_headers == DEFAULT_ANTHROPIC_HEADERS

    official_settings = EffectiveAIRuntimeSettings(
        llm_provider="anthropic",
        ai_enrichment_run_concurrency=3,
        gemini_api_key=None,
        gemini_model="gemini-2.5-flash",
        anthropic_api_key="sk-official",
        anthropic_model="claude-sonnet-4-5",
        anthropic_base_url="https://api.anthropic.com",
        custom_api_key=None,
        custom_model=None,
        custom_base_url=None,
        custom_api_format="anthropic",
        zhipu_api_key=None,
    )
    official_cfg = resolve_gateway_model_config(official_settings)
    assert official_cfg.extra_headers == {}


@pytest.mark.asyncio
async def test_gateway_folds_system_for_custom_anthropic_proxy_and_caches_for_official(
    monkeypatch,
) -> None:
    class _Out(BaseModel):
        answer: str

    recorded: list[dict] = []

    async def fake_acompletion(**kwargs):
        recorded.append(kwargs)
        return _litellm_reply('{"answer": "ok"}')

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    # 1) Custom Anthropic proxy -> fold system into first user message, no system role!
    proxy_client = AnthropicClient(
        "sk-proxy",
        "claude-sonnet-4-5",
        base_url="https://kuaipao.ai/v1",
    )
    assert proxy_client.extra_headers == DEFAULT_ANTHROPIC_HEADERS
    out1 = await run_structured_output(
        _Out,
        "Extract answer",
        client=proxy_client,
        system_prompt="System rule alpha",
        image_urls=["https://cdn.example.com/pic.png"],
        temperature=0.0,
    )
    assert out1.answer == "ok"
    proxy_messages = recorded[0]["messages"]
    assert all(m["role"] != "system" for m in proxy_messages)
    assert proxy_messages[0]["role"] == "user"
    assert isinstance(proxy_messages[0]["content"], list)
    text_blob = "\n".join(
        b["text"] for b in proxy_messages[0]["content"] if b.get("type") == "text"
    )
    assert "System rule alpha" in text_blob
    assert "Extract answer" in text_blob
    assert any(
        b.get("type") == "image_url"
        and b["image_url"]["url"] == "https://cdn.example.com/pic.png"
        for b in proxy_messages[0]["content"]
    )
    assert recorded[0].get("temperature") == 0.0

    # 2) Official Anthropic with cache_system_prompt=True -> keeps system block with cache_control
    official_client = AnthropicClient("sk-ant", "claude-sonnet-4-5")
    out2 = await run_structured_output(
        _Out,
        "Extract answer",
        client=official_client,
        system_prompt="Shared static taxonomy",
        cache_system_prompt=True,
    )
    assert out2.answer == "ok"
    official_messages = recorded[1]["messages"]
    assert official_messages[0]["role"] == "system"
    assert isinstance(official_messages[0]["content"], list)
    assert official_messages[0]["content"][0]["cache_control"] == {"type": "ephemeral"}


@pytest.mark.asyncio
async def test_run_structured_output_surfaces_validation_details_safely(monkeypatch) -> None:
    class _StrictOut(BaseModel):
        required_count: int

    secret_token = "SUPER_SECRET_USER_TEXT_12345"

    async def fake_acompletion(**_kwargs):
        return _litellm_reply(json.dumps({"wrong_key": secret_token}))

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    client = GeminiClient("key", "gemini-2.5-flash")
    with pytest.raises(LLMResponseFormatError) as exc_info:
        await run_structured_output(_StrictOut, "Return count", client=client, max_retries=1)

    msg = str(exc_info.value)
    assert "Raw response preview:" in msg
    assert "body_sha256=" in msg
    assert "required_count" in msg
    assert secret_token not in msg


# ---------------------------------------------------------------------------
# 5. Services & Flows Throughput (Reuse, Incremental Counters, AIMD, Batching)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ai_enrichment_service_reuses_identical_enrichment_and_defers_meili_sync(
    monkeypatch,
) -> None:
    tables = (
        Company.__table__,
        Job.__table__,
        ManualJobEvidence.__table__,
        *SOURCE_JOB_ATTRIBUTE_TABLES,
        CurrentTaxonomyNodeRecord.__table__,
        CurrentTaxonomyAliasRecord.__table__,
        CurrentJobSkillAssignment.__table__,
        CurrentSkillCandidate.__table__,
        CurrentJobSkillMention.__table__,
        JobRelatedJobsSnapshot.__table__,
        JobRelatedJobsSnapshotItem.__table__,
    )
    engine, factory = _make_sqlite_db(*tables)
    try:
        long_desc = (
            "We are hiring a Senior Python Platform Engineer to build distributed FastAPI services, "
            "PostgreSQL schemas, Docker containers, and Kubernetes deployments across Hong Kong."
        )
        with factory() as db:
            company = Company(
                company_id="reuse-co",
                source_site="jobsdb",
                source_company_id="reuse-co",
                name="Reuse Co",
            )
            db.add(company)
            db.flush()
            db.add(
                CurrentTaxonomyNodeRecord(
                    taxonomy="skill",
                    code="backend.python",
                    parent_code=None,
                    level="skill",
                    labels={"en": "Python"},
                    sort_order=1,
                    is_assignable=True,
                    is_active=True,
                )
            )
            donor = Job(
                id=cast(Any, uuid4()),
                job_id="jobsdb:donor-1",
                source_site="jobsdb",
                source_job_id="donor-1",
                company_id=company.id,
                title="Senior Python Platform Engineer",
                description=long_desc,
                ai_enriched_at=datetime.now(UTC),
                ai_summary="Build distributed FastAPI and Kubernetes services.",
                experience_level="senior_level",
                experience_min_years=5,
                experience_max_years=8,
                experience_summary="5-8 years backend engineering.",
            )
            donor.experience_evidence = ["5+ years Python"]
            target = Job(
                id=cast(Any, uuid4()),
                job_id="jobsdb:target-1",
                source_site="jobsdb",
                source_job_id="target-1",
                company_id=company.id,
                title="Senior Python Platform Engineer",
                description=long_desc,
            )
            related = Job(
                id=cast(Any, uuid4()),
                job_id="jobsdb:related-1",
                source_site="jobsdb",
                source_job_id="related-1",
                company_id=company.id,
                title="Backend Engineer",
                description="Build APIs",
            )
            db.add_all([donor, target, related])
            db.flush()
            db.add(
                JobSourceAttributeProjection(
                    job_id=target.id,
                    source_site="jobsdb",
                    evidence_hash="e" * 64,
                )
            )
            db.add(
                CurrentJobSkillAssignment(
                    job_id=cast(Any, donor.id),
                    skill_code="backend.python",
                    taxonomy="skill",
                    source="ai-extraction",
                    confidence=cast(Any, 0.95),
                    provenance={},
                    mention_count=1,
                )
            )
            db.commit()
            target_id = target.id
            related_id = related.id

        sync_calls: list[UUID] = []
        buffered_batches: list[list[UUID]] = []
        monkeypatch.setattr(
            ai_enrichment_mod,
            "sync_job_id_best_effort",
            lambda _db, jid: sync_calls.append(jid),
        )
        monkeypatch.setattr(
            "app.services.ai_enrichment_service.JobRecommendationService.recommend_for_job",
            lambda _svc, _jid, *, limit: [
                {"id": related_id, "title": "Backend Engineer", "company_name": "Reuse Co"}
            ],
        )

        class _FailIfCalledExtractor:
            async def extract_with_runtime(self, **_kw):
                raise AssertionError("LLM must not be invoked when identical enrichment is reused")

        service = AIEnrichmentService()
        service.insight_extractor = cast(Any, _FailIfCalledExtractor())
        buffer = BatchedMeilisearchSyncBuffer(
            batch_size=50,
            sync_fn=lambda _db, batch: buffered_batches.append(list(batch)),
            manages_own_session=True,
        )

        with factory() as db:
            job = db.get(Job, target_id)
            result = await service.enrich_job(
                job,
                db,
                defer_meilisearch_sync=True,
                meilisearch_sync_buffer=buffer,
                reuse_identical_enrichment=True,
            )

        assert result["status"] == "success"
        assert result.get("reused_from_job_id") == str(donor.id)
        assert sync_calls == []
        assert buffer.pending_count == 1
        buffer.flush()
        assert buffered_batches == [[target_id]]

        with factory() as db:
            saved = db.get(Job, target_id)
            assert saved.ai_summary == "Build distributed FastAPI and Kubernetes services."
            assert saved.experience_min_years == 5
            assert db.get(CurrentJobSkillAssignment, (target_id, "backend.python")) is not None
            snap_items = (
                db.query(JobRelatedJobsSnapshotItem)
                .filter_by(source_job_id=target_id)
                .all()
            )
            assert [item.target_job_id for item in snap_items] == [related_id]
    finally:
        engine.dispose()


def test_enrichment_run_incremental_counters_skip_group_by_per_item() -> None:
    engine, factory = _make_sqlite_db(
        Company.__table__,
        Job.__table__,
        EnrichmentRun.__table__,
        EnrichmentRunItem.__table__,
    )
    group_by_queries: list[str] = []

    def _spy(_conn, _cursor, statement, _params, _ctx, _many):
        sql = statement.lower()
        if "enrichment_run_items" in sql and "group by" in sql:
            group_by_queries.append(statement)

    event.listen(engine, "before_cursor_execute", _spy)
    try:
        with factory() as db:
            company = Company(
                company_id="inc-co",
                source_site="jobsdb",
                source_company_id="inc-co",
                name="Inc Co",
            )
            db.add(company)
            db.flush()
            jobs = [
                Job(
                    id=cast(Any, uuid4()),
                    job_id=f"jobsdb:inc-{i}",
                    source_site="jobsdb",
                    source_job_id=f"inc-{i}",
                    company_id=company.id,
                    title=f"Role {i}",
                )
                for i in range(3)
            ]
            db.add_all(jobs)
            db.flush()
            svc = EnrichmentRunService(db)
            run = svc._create_run("manual_pending", [str(j.id) for j in jobs], initial_status="running")
            db.commit()
            assert run.id is not None
            items = svc.list_run_items(run.id)
            assert items[0].id is not None
            assert items[1].id is not None
            assert items[2].id is not None

            group_by_queries.clear()
            svc._update_item_started(run.id, items[0].id, jobs[0].title)
            svc._update_item_finished(
                run.id,
                items[0].id,
                {"status": "success"},
                defer_meilisearch_sync=True,
            )
            svc._update_item_started(run.id, items[1].id, jobs[1].title)
            svc._update_item_finished(
                run.id,
                items[1].id,
                {"status": "error", "error": "boom"},
                defer_meilisearch_sync=True,
            )
            svc._update_item_excluded(run.id, items[2].id, "JOB_NOT_FOUND")
            assert svc._update_item_started(run.id, items[0].id, "duplicate") is None
            assert svc._update_item_finished(
                run.id, items[0].id, {"status": "error", "error": "late failure"},
            ) is None
            assert svc._update_item_finished(
                run.id, items[1].id, {"status": "success"}, defer_meilisearch_sync=True,
            ) is None
            assert svc._update_item_excluded(run.id, items[2].id, "late") is None
            assert [(item.status, item.attempt_count) for item in items] == [
                ("completed", 1), ("failed", 1), ("excluded", 0)
            ]

            assert group_by_queries == []
            refreshed = db.get(EnrichmentRun, run.id)
            assert (
                refreshed.pending_items,
                refreshed.completed_items,
                refreshed.failed_items,
                refreshed.excluded_items,
            ) == (0, 1, 1, 1)
    finally:
        event.remove(engine, "before_cursor_execute", _spy)
        engine.dispose()


@pytest.mark.asyncio
async def test_aimd_adaptive_concurrency_throttles_and_recovers() -> None:
    controller_cls = run_service_mod.AdaptiveConcurrencyController
    ctrl = controller_cls(max_concurrency=6, min_concurrency=2, success_window=3)
    assert ctrl.current_limit == 6

    ctrl.record_transient_failure()
    assert ctrl.current_limit == 3

    ctrl.record_transient_failure()
    assert ctrl.current_limit == 2

    # Never drops below min_concurrency
    ctrl.record_transient_failure()
    assert ctrl.current_limit == 2

    # Additive increase after `success_window` consecutive successes
    ctrl.record_success()
    ctrl.record_success()
    assert ctrl.current_limit == 2
    ctrl.record_success()
    assert ctrl.current_limit == 3

    # Verify slot acquisition obeys current_limit
    active = 0
    peak = 0
    ctrl2 = controller_cls(max_concurrency=4, min_concurrency=2, success_window=10)
    ctrl2.record_transient_failure()  # limit = 2

    async def work():
        nonlocal active, peak
        async with ctrl2.slot():
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.01)
            active -= 1

    await asyncio.gather(*(work() for _ in range(5)))
    assert peak == 2


@pytest.mark.asyncio
async def test_company_enrichment_supports_batched_meilisearch_sync_buffer(monkeypatch) -> None:
    engine, factory = _make_sqlite_db(Company.__table__, Job.__table__)
    try:
        with factory() as db:
            c1 = Company(
                company_id="c1",
                source_site="jobsdb",
                source_company_id="c1",
                name="Comp One",
            )
            db.add(c1)
            db.flush()
            j1 = Job(
                id=cast(Any, uuid4()),
                job_id="j1",
                source_site="jobsdb",
                source_job_id="j1",
                company_id=c1.id,
                title="Engineer",
            )
            db.add(j1)
            db.commit()
            c1_id = c1.id
            j1_id = j1.id

        legacy_sync_calls: list[UUID] = []
        monkeypatch.setattr(
            "app.search.meilisearch_service.sync_company_jobs_best_effort",
            lambda _db, cid: legacy_sync_calls.append(cid),
        )

        class _SimpleLLM:
            async def generate(self, _prompt, **_kw):
                return "Comp One builds developer software."

        flushed: list[list[UUID]] = []
        buf = BatchedMeilisearchSyncBuffer(
            batch_size=50,
            sync_fn=lambda _db, batch: flushed.append(list(batch)),
            manages_own_session=True,
        )
        svc = CompanyEnrichmentService(llm=_SimpleLLM())
        with factory() as db:
            comp = db.get(Company, c1_id)
            res = await svc.enrich_company_descriptions(
                [comp], db, meilisearch_sync_buffer=buf
            )
        assert res["processed_count"] == 1
        assert legacy_sync_calls == []
        buf.flush()
        assert flushed == [[j1_id]]
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_poll_batch_flow_fast_early_returns(monkeypatch) -> None:
    engine, factory = _make_sqlite_db(EnrichmentRun.__table__)
    try:
        monkeypatch.setattr(
            enrichment_flows,
            "_resolve_batch_adapter",
            lambda *_args, **_kwargs: pytest.fail(
                "Should not resolve adapter on empty batch poll"
            ),
        )
        res = await enrichment_flows.poll_batch_enrichment_runs_flow.fn(
            session_factory=factory
        )
        assert res == {
            "checked": 0,
            "settled_runs": [],
            "pending_runs": [],
            "settled_company_runs": [],
            "pending_company_runs": [],
            "synced_jobs": 0,
        }
    finally:
        engine.dispose()


def test_serve_prefect_flows_poll_interval_is_300s() -> None:
    deployments = serve_prefect_flows.build_deployments(work_pools=False)
    poll_dep = next(d for d in deployments if d.name == "poll-batch-enrichment-runs")
    assert poll_dep.schedules
    assert poll_dep.schedules[0].schedule.interval.total_seconds() == 300


@pytest.mark.asyncio
async def test_execute_run_caches_llm_runtime_once_and_batches_meilisearch_sync(
    monkeypatch,
    tmp_path,
) -> None:
    tables = (
        Company.__table__,
        Job.__table__,
        ManualJobEvidence.__table__,
        *SOURCE_JOB_ATTRIBUTE_TABLES,
        CurrentTaxonomyNodeRecord.__table__,
        CurrentTaxonomyAliasRecord.__table__,
        CurrentJobSkillAssignment.__table__,
        CurrentSkillCandidate.__table__,
        CurrentJobSkillMention.__table__,
        JobRelatedJobsSnapshot.__table__,
        JobRelatedJobsSnapshotItem.__table__,
        EnrichmentRun.__table__,
        EnrichmentRunItem.__table__,
    )
    db_file = tmp_path / "run_cache.db"
    engine = create_engine(
        f"sqlite:///{db_file}",
        connect_args={"check_same_thread": False, "timeout": 30},
    )
    Base.metadata.create_all(engine, tables=list(tables))
    factory = sessionmaker(
        bind=engine, autoflush=False, autocommit=False, expire_on_commit=False
    )
    try:
        with factory() as db:
            company = Company(
                company_id="run-cache-co",
                source_site="jobsdb",
                source_company_id="run-cache-co",
                name="Run Cache Co",
            )
            db.add(company)
            db.flush()
            db.add(
                CurrentTaxonomyNodeRecord(
                    taxonomy="skill",
                    code="backend.python",
                    parent_code=None,
                    level="skill",
                    labels={"en": "Python"},
                    sort_order=1,
                    is_assignable=True,
                    is_active=True,
                )
            )
            jobs = []
            for idx in range(2):
                job = Job(
                    id=cast(Any, uuid4()),
                    job_id=f"jobsdb:cache-{idx}",
                    source_site="jobsdb",
                    source_job_id=f"cache-{idx}",
                    company_id=company.id,
                    title=f"Unique Backend Role {idx}",
                    description=f"Unique Python role {idx} building APIs.",
                )
                db.add(job)
                db.flush()
                db.add(
                    JobSourceAttributeProjection(
                        job_id=job.id,
                        source_site="jobsdb",
                        evidence_hash=f"{idx}" * 64,
                    )
                )
                jobs.append(job)
            run_svc = EnrichmentRunService(db)
            run = run_svc._create_run("manual_pending", [str(j.id) for j in jobs])
            db.commit()
            assert run.id is not None
            run_id = run.id
            expected_ids = {j.id for j in jobs}

        resolve_calls = 0

        class _StaticClient:
            model = "cached-run-model"

            async def generate_json(self, _prompt):
                return {
                    "summary": "Backend engineer building Python services.",
                    "skills": [
                        {
                            "name": "Python",
                            "disposition": "match_existing",
                            "existing_skill": "backend.python",
                            "evidence": "Python",
                        }
                    ],
                    "experience": {
                        "experience_level": "mid_level",
                        "experience_min_years": 3,
                        "experience_max_years": None,
                        "summary": "3+ years.",
                        "evidence": ["3+ years"],
                    },
                    "related_jobs": [],
                    "confidence": 0.9,
                }

        def fake_resolve(scope="jobs"):
            nonlocal resolve_calls
            resolve_calls += 1
            return _StaticClient(), {
                "active_provider": "custom",
                "active_model": "cached-run-model",
            }

        per_item_sync_calls: list[UUID] = []
        post_commit_sync_calls: list[UUID] = []
        flushed_batches: list[list[UUID]] = []

        monkeypatch.setattr("app.ai.llm_client.resolve_current_llm_runtime", fake_resolve)
        monkeypatch.setattr(
            "app.ai.job_insight_extractor.resolve_current_llm_runtime", fake_resolve
        )
        monkeypatch.setattr(ai_enrichment_mod, "SessionLocal", factory)
        monkeypatch.setattr(
            ai_enrichment_mod,
            "sync_job_id_best_effort",
            lambda _db, jid: per_item_sync_calls.append(jid),
        )
        monkeypatch.setattr(
            run_service_mod,
            "schedule_post_commit_job_sync",
            lambda _db, jid: post_commit_sync_calls.append(jid),
        )
        monkeypatch.setattr(
            "app.services.ai_enrichment_service.JobRecommendationService.recommend_for_job",
            lambda *_args, **_kwargs: [],
        )

        sync_buffer = BatchedMeilisearchSyncBuffer(
            batch_size=50,
            sync_fn=lambda _db, batch: flushed_batches.append(list(batch)),
            manages_own_session=True,
        )
        ai_svc = AIEnrichmentService()
        ai_svc.insight_extractor = JobInsightExtractor()

        with factory() as db:
            run_svc = EnrichmentRunService(db)
            cast(Any, run_svc)._resolve_run_concurrency = lambda: 2
            finalized = await run_svc.execute_run(
                run_id,
                enrichment_service=ai_svc,
                meilisearch_sync_buffer=sync_buffer,
            )

        assert finalized.status == "completed"
        assert finalized.completed_items == 2
        assert resolve_calls == 1
        assert per_item_sync_calls == []
        assert post_commit_sync_calls == []
        assert len(flushed_batches) == 1
        assert set(flushed_batches[0]) == expected_ids
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_job_enrichment_run_flow_batches_sync_without_triple_syncing(
    monkeypatch,
) -> None:
    engine, factory = _make_sqlite_db(
        Company.__table__,
        Job.__table__,
        ManualJobEvidence.__table__,
        *SOURCE_JOB_ATTRIBUTE_TABLES,
        EnrichmentRun.__table__,
        EnrichmentRunItem.__table__,
    )
    try:
        with factory() as db:
            company = Company(
                company_id="flow-co",
                source_site="manual",
                source_company_id="flow-co",
                name="Flow Co",
            )
            db.add(company)
            db.flush()
            jobs = []
            for idx in range(2):
                job = Job(
                    id=cast(Any, uuid4()),
                    job_id=f"manual:flow-{idx}",
                    source_site="manual",
                    source_job_id=f"flow-{idx}",
                    company_id=company.id,
                    title=f"Flow Job {idx}",
                    description="Build systems with Python.",
                )
                db.add(job)
                db.flush()
                db.add(
                    ManualJobEvidence(
                        job_id=job.id,
                        evidence_hash=f"{idx + 1}" * 64,
                        operator_authored_fields=["title", "description"],
                    )
                )
                jobs.append(job)
            run = EnrichmentRunService(db)._create_run(
                "manual_pending", [str(j.id) for j in jobs]
            )
            db.commit()
            assert run.id is not None
            run_id = run.id
            expected_ids = {str(j.id) for j in jobs}

        sync_calls: list[list[str]] = []

        def _sync_meili(job_ids: list[str], **_kw: Any) -> dict[str, Any]:
            sync_calls.append(list(job_ids))
            return {"synced_count": len(job_ids), "job_ids": list(job_ids)}

        monkeypatch.setattr(
            enrichment_flows,
            "sync_meilisearch_task",
            _sync_meili,
        )
        monkeypatch.setattr(
            EnrichmentRunService,
            "_resolve_run_concurrency",
            lambda self: 2,
        )

        class _StubEnrichment:
            async def enrich_job_id(self, job_id):
                return {"job_id": str(job_id), "status": "success"}

        result = await enrichment_flows.job_enrichment_run_flow.fn(
            run_id,
            execution_mode="interactive",
            session_factory=factory,
            enrichment_service=_StubEnrichment(),
        )
        assert result["status"] == "completed"
        assert result["completed_items"] == 2
        assert result["meilisearch_sync"]["synced_count"] == 2
        assert len(sync_calls) == 1
        assert set(sync_calls[0]) == expected_ids
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_gateway_drops_unsupported_temperature_and_remembers_for_model(
    monkeypatch,
) -> None:
    class UnsupportedParamsError(Exception):
        pass

    recorded: list[dict] = []

    async def fake_acompletion(**kwargs):
        recorded.append(dict(kwargs))
        if "temperature" in kwargs:
            raise UnsupportedParamsError(
                "claude-haiku-5-5 does not support temperature=0.0"
            )
        return SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content='{"ok": true}'))]
        )

    monkeypatch.setattr(
        gateway,
        "_import_litellm",
        lambda: SimpleNamespace(acompletion=fake_acompletion),
    )

    client = gateway.AnthropicClient(
        api_key="test-key",
        model="claude-haiku-5-5",
        base_url="https://proxy.example.com",
    )
    first = await client.complete_messages(
        [{"role": "user", "content": "hi"}], temperature=0.0
    )
    second = await client.complete_messages(
        [{"role": "user", "content": "hi again"}], temperature=0.0
    )

    assert first == '{"ok": true}'
    assert second == '{"ok": true}'
    # First attempt passes drop_params=True with temperature=0.0, then falls back cleanly
    assert recorded[0]["temperature"] == 0.0
    assert recorded[0]["drop_params"] is True
    assert "temperature" not in recorded[1]
    # Second call remembers _omit_temperature so it never wastes a failed call again
    assert len(recorded) == 3
    assert "temperature" not in recorded[2]


@pytest.mark.parametrize("mismatch", ["salary_range", "location", "source_enrichment_input_hash", "company_id", "author"])
def test_reuse_rejects_stale_or_different_published_facts(mismatch):
    engine, factory = _make_sqlite_db(
        Company.__table__, Job.__table__, CurrentJobSkillAssignment.__table__, JobRelatedJobsSnapshot.__table__,
    )
    try:
        with factory() as db:
            companies = [
                Company(company_id=f"c{x}", source_site="jobsdb", source_company_id=str(x), name=f"Company {x}")
                for x in (1, 2)
            ]
            db.add_all(companies)
            db.flush()
            desc = "Build distributed Python services with production responsibility. " * 3
            donor, receiver = [
                Job(job_id=f"jobsdb:{x}", source_site="jobsdb", source_job_id=str(x), company_id=companies[0].id,
                    title="Engineer", description=desc, location="HK", salary_range="HKD 40000")
                for x in (1, 2)
            ]
            donor.ai_enriched_at = datetime.now(UTC)
            donor.ai_summary = "Build Python services"
            if mismatch != "author":
                setattr(donor, mismatch, companies[1].id if mismatch == "company_id" else "x" * 64)
            db.add_all([donor, receiver])
            db.flush()
            db.add(CurrentJobSkillAssignment(
                job_id=cast(Any, donor.id), skill_code="backend.python", taxonomy="skill",
                source="operator" if mismatch == "author" else "ai-extraction",
                confidence=cast(Any, 0.95), provenance={}, mention_count=1,
            ))
            db.commit()
            reuse = AIEnrichmentService()._find_reusable_enrichment(
                db, job_id=receiver.id, enrichment_input=SimpleNamespace(origin="jobsdb"),
                inputs={"title": "Engineer", "description": desc},
            )
            assert reuse is None
    finally:
        engine.dispose()
