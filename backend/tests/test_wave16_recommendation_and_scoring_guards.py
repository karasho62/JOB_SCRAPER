"""Wave 16A unit tests for recommendation, vector, and taxonomy scoring math guards."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.job_intelligence.current_taxonomies.enrichment import CurrentSkillEnrichment
from app.job_intelligence.current_taxonomies.read_model import CurrentTaxonomyReader
from app.job_intelligence.current_taxonomies.transforms import transform_skill_taxonomy
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.job import Job
from app.search.meilisearch_service import sanitize_finite_vector
from app.services.job_recommendation_service import (
    _combined_score,
    _cosine_similarity,
    _freshness_score,
    _lexical_similarity_score,
    _safe_finite_score,
    _skill_overlap_score,
)


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_for_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


def test_sanitize_finite_vector_and_cosine_reject_strings_bytes_bool_and_non_finite() -> None:
    assert sanitize_finite_vector(None) is None
    assert sanitize_finite_vector([]) is None
    assert sanitize_finite_vector("123") is None
    assert sanitize_finite_vector(b"\x01\x02") is None
    assert sanitize_finite_vector([True, 1.0]) is None
    assert sanitize_finite_vector([1.0, float("nan")]) is None
    assert sanitize_finite_vector([1.0, float("inf")]) is None
    assert sanitize_finite_vector([1, 2.5, "3.5"]) == [1.0, 2.5, 3.5]

    assert _cosine_similarity(cast(Any, "123"), cast(Any, "123")) == 0.0
    assert _cosine_similarity(cast(Any, [True, False]), cast(Any, [True, False])) == 0.0
    assert _cosine_similarity([0.0, 0.0], [1.0, 1.0]) == 0.0
    assert _cosine_similarity([1e200, 1e200], [1e200, 1e200]) == 0.0
    assert _cosine_similarity([1.0, 0.0], [0.0, 1.0]) == 0.0
    assert _cosine_similarity([3.0, 4.0], [3.0, 4.0]) == pytest.approx(1.0)


def test_recommendation_scoring_helpers_reject_bool_nan_inf_and_empty_sets() -> None:
    assert _safe_finite_score(None) == 0.0
    assert _safe_finite_score(True) == 0.0
    assert _safe_finite_score(False) == 0.0
    assert _safe_finite_score(float("nan")) == 0.0
    assert _safe_finite_score(float("-inf")) == 0.0
    assert _safe_finite_score("not-a-number") == 0.0
    assert _safe_finite_score("0.85") == 0.85

    assert _combined_score(float("nan"), float("inf"), cast(Any, True)) == 0.0
    assert _combined_score(1.0, 1.0, 1.0) == pytest.approx(1.0)

    assert _skill_overlap_score(set(), {"python"}) == 0.0
    assert _skill_overlap_score({"python", "go"}, set()) == 0.0
    assert _skill_overlap_score({"python", "go"}, {"python", "rust"}) == pytest.approx(0.5)

    now = datetime.now(UTC)
    assert _freshness_score(None) == 0.0
    assert _freshness_score(now - timedelta(days=2)) == 1.0
    assert _freshness_score(now - timedelta(days=20)) == 0.7
    assert _freshness_score(now - timedelta(days=60)) == 0.4
    assert _freshness_score(now - timedelta(days=120)) == 0.0

    src_stop_only = cast(Job, SimpleNamespace(title="in Hong Kong for HK", description="Build APIs"))
    cand_match = cast(Job, SimpleNamespace(title="Senior Engineer", description="Build APIs"))
    # All tokens are in _TITLE_STOPWORDS so empty remaining source title yields 0.0
    assert _lexical_similarity_score(src_stop_only, cand_match) == 0.0

    src_python = cast(Job, SimpleNamespace(title="Staff Python Developer", description="FastAPI SQL"))
    cand_python = cast(Job, SimpleNamespace(title="Python Developer", description=None))
    score = _lexical_similarity_score(src_python, cand_python)
    assert 0.05 <= score <= 0.99


@contextmanager
def _taxonomy_sqlite_session() -> Iterator[Session]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = (
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        CurrentTaxonomyNodeRecord.__table__,
        CurrentTaxonomyAliasRecord.__table__,
        CurrentJobSkillAssignment.__table__,
        CurrentSkillCandidate.__table__,
        CurrentJobSkillMention.__table__,
    )
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine, autocommit=False, autoflush=False)
    db = factory()
    try:
        yield db
    finally:
        db.close()
        engine.dispose()


def test_skill_enrichment_and_reader_sanitize_bool_nan_and_out_of_bounds_confidence() -> None:
    with _taxonomy_sqlite_session() as db:
        company = Company(
            id=cast(Any, uuid4()),
            company_id="jobsdb:co-16a",
            source_site="jobsdb",
            source_company_id="co-16a",
            name="Acme HK",
        )
        db.add(company)
        db.flush()
        job = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:job-16a",
            source_site="jobsdb",
            source_job_id="job-16a",
            company_id=company.id,
            title="Python Engineer",
        )
        cat = CurrentTaxonomyNodeRecord(
            taxonomy="skill",
            code="eng",
            parent_code=None,
            level="category",
            labels={"en": "Engineering"},
            sort_order=1,
            is_active=True,
            is_assignable=False,
        )
        tech = CurrentTaxonomyNodeRecord(
            taxonomy="skill",
            code="backend",
            parent_code="eng",
            level="technology",
            labels={"en": "Backend"},
            sort_order=1,
            is_active=True,
            is_assignable=False,
        )
        skill = CurrentTaxonomyNodeRecord(
            taxonomy="skill",
            code="python",
            parent_code="backend",
            level="skill",
            labels={"en": "Python"},
            sort_order=1,
            is_active=True,
            is_assignable=True,
        )
        db.add_all([job, cat, tech, skill])
        db.commit()

        enricher = CurrentSkillEnrichment(db)
        # Non-finite NaN confidence is sanitized to None rather than crashing CHECK constraint
        enricher.replace_job_skills(
            job_id=cast(Any, job.id),
            extracted_skills=["Python", "BrandNewCustomTool"],
            confidence=float("nan"),
            provenance={"source": "test"},
        )
        db.commit()

        state = CurrentTaxonomyReader(db).get_job_skills(cast(Any, job.id))
        assert len(state.skills) == 1
        assert state.skills[0].confidence is None
        assert len(state.candidate_mentions) == 1
        assert state.candidate_mentions[0].confidence is None

        # Out-of-bounds positive confidence clamps cleanly to 1.0
        enricher.replace_job_skills(
            job_id=cast(Any, job.id),
            extracted_skills=["Python"],
            confidence=1.75,
            provenance={"source": "test"},
        )
        db.commit()
        clamped_state = CurrentTaxonomyReader(db).get_job_skills(cast(Any, job.id))
        assert clamped_state.skills[0].confidence == 1.0

    # Reader also filters corrupted assignment and mention confidence values (e.g., NaN / bool) on read
    fake_job_id = uuid4()
    fake_assignment = SimpleNamespace(
        job_id=fake_job_id,
        source="llm",
        confidence=float("nan"),
        provenance={},
        mention_count=1,
    )
    fake_mention = SimpleNamespace(
        id=uuid4(),
        job_id=fake_job_id,
        raw_name="CustomGraphTool",
        normalized_key="customgraphtool",
        candidate_id=uuid4(),
        source="llm",
        confidence=True,
        provenance={},
    )
    fake_node = SimpleNamespace(code="python", labels={"en": "Python"})

    class _FakeReadDb:
        def execute(self, *_args: Any, **_kwargs: Any) -> list[Any]:
            return [(fake_assignment, fake_node)]

        def scalars(self, *_args: Any, **_kwargs: Any) -> list[Any]:
            return [fake_mention]

    fake_state = CurrentTaxonomyReader(cast(Session, _FakeReadDb())).get_job_skills(fake_job_id)
    assert fake_state.skills[0].confidence is None
    assert fake_state.candidate_mentions[0].confidence is None


def test_transform_skill_taxonomy_rejects_invalid_order_values_with_value_error() -> None:
    def _seed_with_order(order_val: Any) -> dict[str, Any]:
        return {
            "categories": [
                {
                    "code": "eng",
                    "name": "Engineering",
                    "order": order_val,
                    "technologies": [],
                }
            ]
        }

    for bad_order in (None, True, False, "abc", "", float("nan"), 1.5):
        with pytest.raises(ValueError, match="order must be a finite integer"):
            transform_skill_taxonomy(_seed_with_order(bad_order))

    ok_snapshot = transform_skill_taxonomy(_seed_with_order(1))
    assert len(ok_snapshot.nodes) == 1
    assert ok_snapshot.nodes[0].order == 1
