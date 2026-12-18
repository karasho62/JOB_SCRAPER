from __future__ import annotations

from datetime import UTC, datetime
import json
import os
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from tests.db_test_helpers import COMPANY_TABLES
from app.api import ai as ai_api
from app.api.jobs import (
    _build_export_rows,
    get_job,
)
from app.database import Base
from app.job_intelligence.foundation import Provenance
from app.job_intelligence.product_read_model import JobIntelligenceProductReadModel
from app.job_intelligence.source_attributes import (
    EMPLOYMENT_TYPE_SEEDS,
    JobsDBSourceEvidenceAdapter,
    SourceJobAttributes,
)
from app.models.company import Company
from app.models.current_taxonomy import (
    CURRENT_TAXONOMY_TABLES,
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyNodeRecord,
)
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.source_job_attributes import (
    SOURCE_JOB_ATTRIBUTE_TABLES,
    EmploymentType,
)
from app.schemas.job_intelligence_product import (
    JobIntelligenceProductFixtureSchema,
)
from app.schemas.job import JobDetailSchema
from app.schemas.recommendations import JobRecommendationSchema
from app.services.job_recommendation_service import JobRecommendationService


FIXTURE_PATH = (
    Path(__file__).parent / "fixtures" / "job_intelligence_product_surfaces.json"
)
FRONTEND_FIXTURE_PATH = (
    Path(__file__).parents[2]
    / "frontend"
    / "src"
    / "fixtures"
    / "job_intelligence_product_surfaces.json"
)
FRONTEND_DOMAIN_FIXTURE_PAIRS = tuple(
    (
        Path(__file__).parent / "fixtures" / filename,
        Path(__file__).parents[2] / "frontend" / "src" / "fixtures" / filename,
    )
    for filename in ("current_taxonomy_responses.json",)
)


@pytest.fixture
def product_contract_db():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Product response contracts require a dedicated *_test database")

    engine = create_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
    tables = (
        *COMPANY_TABLES,
        Job.__table__,
        ManualJobEvidence.__table__,
        JobRelatedJobsSnapshot.__table__,
        *SOURCE_JOB_ATTRIBUTE_TABLES,
        *CURRENT_TAXONOMY_TABLES,
    )
    Base.metadata.drop_all(engine, tables=list(reversed(tables)), checkfirst=True)
    Base.metadata.create_all(engine, tables=list(tables))
    session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)()
    session.add_all(
        EmploymentType(code=code, label=label, sort_order=sort_order)
        for code, label, sort_order in EMPLOYMENT_TYPE_SEEDS
    )
    session.commit()
    try:
        yield session
    finally:
        session.close()
        Base.metadata.drop_all(
            engine,
            tables=list(reversed(tables)),
            checkfirst=True,
        )
        engine.dispose()


def _seed_summary_state(db) -> dict[str, Any]:
    now = datetime(2026, 7, 19, 12, 0, tzinfo=UTC)
    company_one = Company(
        company_id="product-company-1",
        source_site="jobsdb",
        source_company_id="product-company-1",
        name="Product Company One",
    )
    company_two = Company(
        company_id="product-company-2",
        source_site="offertoday",
        source_company_id="product-company-2",
        name="Product Company Two",
    )
    job_one = Job(
        job_id="product-job-1",
        source_site="jobsdb",
        source_job_id="product-job-1",
        company=company_one,
        title="Product Job One",
    )
    job_two = Job(
        job_id="product-job-2",
        source_site="offertoday",
        source_job_id="product-job-2",
        company=company_two,
        title="Product Job Two",
    )
    db.add_all([job_one, job_two])
    db.flush()
    skill_candidate = CurrentSkillCandidate(
        taxonomy="skill",
        normalized_key="rust",
        canonical_raw_name="Rust",
        raw_variants=["Rust"],
        occurrence_count=1,
        distinct_job_count=1,
        evidence_summary={},
        first_seen_at=now,
        last_seen_at=now,
        created_at=now,
        updated_at=now,
    )
    db.add(skill_candidate)
    db.commit()
    return {
        "job_one_id": job_one.id,
        "skill_candidate_id": skill_candidate.id,
        "now": now,
    }


def _seed_rich_job_detail_state(db) -> dict[str, Any]:
    state = _seed_summary_state(db)
    now = state["now"]
    company = Company(
        company_id="product-company-rich",
        source_site="jobsdb",
        source_company_id="product-company-rich",
        name="Product Company Rich",
    )
    job = Job(
        job_id="product-job-rich",
        source_site="jobsdb",
        source_job_id="product-job-rich",
        company=company,
        title="Platform Engineer",
    )
    db.add(job)
    db.flush()

    source_evidence = JobsDBSourceEvidenceAdapter().extract(
        {
            "classifications": [
                {
                    "classification": {
                        "id": "6281",
                        "description": "Information Technology",
                    },
                    "subclassification": {
                        "id": "6287",
                        "description": "Developers and Programmers",
                    },
                }
            ],
            "workTypes": ["Full-time", "Permanent"],
        },
        provenance=Provenance(
            method="jobsdb-listing-payload",
            source_site="jobsdb",
            evidence_refs=(
                {
                    "kind": "listing-payload",
                    "source_job_id": "product-job-rich",
                },
            ),
            captured_at=now,
        ),
    )
    SourceJobAttributes(db).project(cast(Any, job.id), source_evidence)

    current_skill_category_code = "programming"
    current_skill_technology_code = "programming.python-ecosystem"
    current_skill_code = "python"
    db.add_all(
        [
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code=current_skill_category_code,
                parent_code=None,
                level="category",
                labels={"en": "Programming"},
                sort_order=1,
                is_assignable=False,
                is_active=True,
            ),
        ]
    )
    db.flush()
    db.add_all(
        [
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code=current_skill_technology_code,
                parent_code=current_skill_category_code,
                level="technology",
                labels={"en": "Python Ecosystem"},
                sort_order=1,
                is_assignable=False,
                is_active=True,
            ),
        ]
    )
    db.flush()
    db.add_all(
        [
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code=current_skill_code,
                parent_code=current_skill_technology_code,
                level="skill",
                labels={"en": "Python"},
                sort_order=1,
                is_assignable=True,
                is_active=True,
            ),
        ]
    )
    db.flush()

    current_matching_mention = CurrentJobSkillMention(
        job_id=cast(Any, job.id),
        taxonomy="skill",
        raw_name="Python",
        normalized_key="python",
        resolution="match_existing",
        status="active",
        skill_code=current_skill_code,
        source="ai-extraction",
        confidence=cast(Any, 0.95),
        provenance={"method": "ai-extraction"},
        evidence_hash="6" * 64,
        created_at=now,
        updated_at=now,
    )
    current_candidate_mention = CurrentJobSkillMention(
        job_id=cast(Any, job.id),
        taxonomy="skill",
        raw_name="Rust",
        normalized_key="rust",
        resolution="candidate",
        status="active",
        candidate_id=state["skill_candidate_id"],
        source="ai-extraction",
        confidence=cast(Any, 0.8),
        provenance={"method": "ai-extraction"},
        evidence_hash="7" * 64,
        created_at=now,
        updated_at=now,
    )
    current_skill_projection = CurrentJobSkillAssignment(
        job_id=cast(Any, job.id),
        skill_code=current_skill_code,
        taxonomy="skill",
        source="ai-extraction",
        confidence=cast(Any, 0.95),
        provenance={"method": "ai-extraction"},
        mention_count=1,
        updated_at=now,
    )
    db.add_all(
        [
            current_matching_mention,
            current_candidate_mention,
            current_skill_projection,
        ]
    )
    db.commit()
    return {
        **state,
        "job_id": job.id,
        "company_id": company.id,
        "current_skill_code": current_skill_code,
    }


def _seed_related_job_recommendation_state(db) -> dict[str, Any]:
    state = _seed_rich_job_detail_state(db)
    now = state["now"]
    source_job = db.get(Job, state["job_id"])
    assert source_job is not None

    candidates: list[Job] = []
    for index, (title, employment_label, _embedding_prefix) in enumerate(
        (
            ("Related Platform Engineer", "Contract", (1.0, 0.0)),
            ("Related Backend Engineer", "Temporary", (0.9, 0.1)),
        ),
        start=1,
    ):
        company = Company(
            company_id=f"related-company-{index}",
            source_site="jobsdb",
            source_company_id=f"related-company-{index}",
            name=f"Related Company {index}",
        )
        candidate = Job(
            job_id=f"related-job-{index}",
            source_site="jobsdb",
            source_job_id=f"related-job-{index}",
            company=company,
            title=title,
            employment_type=f"Legacy {employment_label}",
            posted_date=now,
        )
        db.add(candidate)
        db.flush()
        SourceJobAttributes(db).project(
            cast(Any, candidate.id),
            JobsDBSourceEvidenceAdapter().extract(
                {"workTypes": [employment_label]},
                provenance=Provenance(
                    method="jobsdb-listing-payload",
                    source_site="jobsdb",
                    evidence_refs=(
                        {
                            "kind": "listing-payload",
                            "source_job_id": candidate.job_id or "",
                        },
                    ),
                    captured_at=now,
                ),
            ),
        )
        db.add(
            CurrentJobSkillAssignment(
                job_id=cast(Any, candidate.id),
                skill_code=state["current_skill_code"],
                taxonomy="skill",
                source="ai-extraction",
                confidence=cast(Any, 0.9),
                provenance={"method": "ai-extraction"},
                mention_count=1,
                updated_at=now,
            )
        )
        candidates.append(candidate)

    db.commit()
    return {**state, "source_job_id": source_job.id, "candidates": candidates}


def test_product_surface_fixture_uses_current_backend_response_models() -> None:
    backend_payload = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    fixture = JobIntelligenceProductFixtureSchema.model_validate(backend_payload)

    if FRONTEND_FIXTURE_PATH.exists():
        assert json.loads(FRONTEND_FIXTURE_PATH.read_text(encoding="utf-8")) == (
            backend_payload
        )

    assert [item.label for item in fixture.job_search.jobs[0].employment_types] == [
        "Full-time",
        "Permanent",
    ]
    assert fixture.job_detail.skill_state is not None
    assert [skill.code for skill in fixture.job_detail.skill_state.skills] == ["python"]
    serialized = json.dumps(fixture.model_dump(mode="json"), sort_keys=True)
    assert "taxonomy_revision" not in serialized
    assert "review_item" not in serialized
    assert "governance" not in serialized.lower()
    assert [
        item.label
        for item in fixture.job_recommendations.recommendations[0].employment_types
    ] == ["Full-time", "Permanent"]


def test_related_job_contract_exposes_only_governed_job_intelligence() -> None:
    recommendation_id = uuid4()
    payload = {
        "id": recommendation_id,
        "job_id": "related-job-1",
        "title": "Platform Engineer",
        "company_name": "Governed Systems",
        "location": "Hong Kong",
        "employment_type": "Legacy Contract",
        "employment_types": [
            {"code": "full_time", "label": "Full-time", "sort_order": 1},
            {"code": "permanent", "label": "Permanent", "sort_order": 3},
        ],
        "job_intelligence_availability": {
            "source_attributes": {"available": True, "unavailable_code": None},
            "skills": {"available": True, "unavailable_code": None},
        },
        "posted_date": "2026-07-19T08:00:00+00:00",
        "semantic_score": 0.9,
        "skill_overlap_score": 0.75,
        "freshness_score": 1.0,
        "combined_score": 0.8825,
    }

    serialized = JobRecommendationSchema.model_validate(payload).model_dump(mode="json")

    assert serialized["employment_types"] == [
        {"code": "full_time", "label": "Full-time", "sort_order": 1},
        {"code": "permanent", "label": "Permanent", "sort_order": 3},
    ]
    assert serialized["job_intelligence_availability"] == {
        "source_attributes": {"available": True, "unavailable_code": None},
        "skills": {"available": True, "unavailable_code": None},
    }
    assert "employment_type" not in serialized


def test_related_job_contract_rejects_availability_data_conflicts() -> None:
    recommendation = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))[
        "job_recommendations"
    ]["recommendations"][0]

    source_unavailable = {
        **recommendation,
        "job_intelligence_availability": {
            **recommendation["job_intelligence_availability"],
            "source_attributes": {
                "available": False,
                "unavailable_code": "SOURCE_JOB_ATTRIBUTES_NOT_PROJECTED",
            },
        },
    }
    with pytest.raises(ValidationError):
        JobRecommendationSchema.model_validate(source_unavailable)


def test_manual_related_contract_retains_types_without_source_projection():
    recommendation = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))[
        "job_recommendations"
    ]["recommendations"][0]
    recommendation["origin"] = "manual_entry"
    recommendation["job_intelligence_availability"]["source_attributes"] = {
        "available": False,
        "unavailable_code": "SOURCE_JOB_ATTRIBUTES_NOT_PROJECTED",
    }
    serialized = JobRecommendationSchema.model_validate(recommendation).model_dump(
        mode="json"
    )
    assert [item["code"] for item in serialized["employment_types"]] == [
        "full_time",
        "permanent",
    ]
    assert (
        serialized["job_intelligence_availability"]["source_attributes"]["available"]
        is False
    )


@pytest.mark.integration
def test_related_job_service_batches_governed_projection_reads(
    product_contract_db,
) -> None:
    state = _seed_related_job_recommendation_state(product_contract_db)
    statements: list[str] = []

    def capture_statement(_connection, _cursor, statement, *_args):
        statements.append(" ".join(statement.lower().split()))

    bind = product_contract_db.get_bind()
    event.listen(bind, "before_cursor_execute", capture_statement)
    try:
        recommendations = JobRecommendationService(
            product_contract_db
        ).recommend_for_job(state["source_job_id"], limit=2)
    finally:
        event.remove(bind, "before_cursor_execute", capture_statement)

    assert len(recommendations) == 2
    by_job_id = {item["job_id"]: item for item in recommendations}
    assert [
        item["label"] for item in by_job_id["related-job-1"]["employment_types"]
    ] == ["Contract"]
    assert [
        item["label"] for item in by_job_id["related-job-2"]["employment_types"]
    ] == ["Temporary"]
    for recommendation in recommendations:
        assert recommendation["skill_overlap_score"] == 1.0
        assert recommendation["job_intelligence_availability"] == {
            "source_attributes": {"available": True, "unavailable_code": None},
            "skills": {"available": True, "unavailable_code": None},
        }
        assert "employment_type" not in recommendation
        JobRecommendationSchema.model_validate(recommendation)

    for projection_table in (
        "job_employment_types",
        "job_source_attribute_projections",
        "current_job_skill_assignments",
    ):
        assert sum(projection_table in statement for statement in statements) == 1


@pytest.mark.integration
def test_related_job_bulk_source_state_distinguishes_empty_from_missing_projection(
    product_contract_db,
) -> None:
    state = _seed_summary_state(product_contract_db)
    SourceJobAttributes(product_contract_db).project(
        state["job_one_id"],
        JobsDBSourceEvidenceAdapter().extract(
            {"workTypes": []},
            provenance=Provenance(
                method="jobsdb-listing-payload",
                source_site="jobsdb",
                evidence_refs=(
                    {"kind": "listing-payload", "source_job_id": "product-job-1"},
                ),
                captured_at=state["now"],
            ),
        ),
    )
    product_contract_db.commit()
    job_two_id = (
        product_contract_db.query(Job.id).filter(Job.job_id == "product-job-2").scalar()
    )

    states = JobIntelligenceProductReadModel(
        product_contract_db
    ).get_employment_type_states([state["job_one_id"], job_two_id])

    assert states[state["job_one_id"]] == {
        "employment_types": [],
        "source_attributes_availability": {
            "available": True,
            "unavailable_code": None,
        },
    }
    assert states[job_two_id] == {
        "employment_types": [],
        "source_attributes_availability": {
            "available": False,
            "unavailable_code": "SOURCE_JOB_ATTRIBUTES_NOT_PROJECTED",
        },
    }


def test_product_surface_fixture_exports_job_browser_filter_contract() -> None:
    payload = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    fixture = JobIntelligenceProductFixtureSchema.model_validate(payload)

    assert [item.code for item in fixture.job_filters.employment_types] == [
        "full_time",
        "permanent",
    ]
    assert [item.id for item in fixture.job_filters.source_classifications] == [
        "jobsdb:6281",
        "jobsdb:6287",
    ]


def test_frontend_domain_contract_fixtures_are_exact_backend_copies() -> None:
    for backend_path, frontend_path in FRONTEND_DOMAIN_FIXTURE_PAIRS:
        if not frontend_path.exists():
            continue
        assert json.loads(frontend_path.read_text(encoding="utf-8")) == json.loads(
            backend_path.read_text(encoding="utf-8")
        )


def test_job_detail_contract_rejects_missing_composed_governed_states() -> None:
    payload = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))["job_detail"]

    for required_field in (
        "skill_state",
        "job_intelligence_availability",
    ):
        incomplete = dict(payload)
        incomplete.pop(required_field)
        with pytest.raises(ValidationError):
            JobDetailSchema.model_validate(incomplete)


@pytest.mark.integration
def test_job_detail_composes_independent_governed_states_without_fabrication(
    product_contract_db,
) -> None:
    state = _seed_summary_state(product_contract_db)

    detail = get_job(state["job_one_id"], product_contract_db)
    payload = detail.model_dump(mode="json")

    assert payload["job_intelligence_availability"] == {
        "source_attributes": {
            "available": False,
            "unavailable_code": "SOURCE_JOB_ATTRIBUTES_NOT_PROJECTED",
        },
        "skills": {
            "available": True,
            "unavailable_code": None,
        },
    }
    assert payload["skill_state"] == {
        "job_id": str(state["job_one_id"]),
        "skills": [],
    }
    assert payload["source_classification_paths"] == []
    assert payload["employment_types"] == []
    assert payload["source_employment_labels"] == []


@pytest.mark.integration
def test_job_detail_serializes_complete_projected_source_attributes(
    product_contract_db,
) -> None:
    state = _seed_summary_state(product_contract_db)
    evidence = JobsDBSourceEvidenceAdapter().extract(
        {
            "classifications": [
                {
                    "classification": {
                        "id": "6281",
                        "description": "Information Technology",
                    },
                    "subclassification": {
                        "id": "6287",
                        "description": "Developers and Programmers",
                    },
                },
                {
                    "classification": {
                        "id": "6092",
                        "description": "Engineering",
                    }
                },
            ],
            "workTypes": ["Full-time", "Permanent"],
        },
        provenance=Provenance(
            method="jobsdb-listing-payload",
            source_site="jobsdb",
            evidence_refs=(
                {"kind": "listing-payload", "source_job_id": "product-job-1"},
            ),
            captured_at=state["now"],
        ),
    )
    SourceJobAttributes(product_contract_db).project(
        state["job_one_id"],
        evidence,
    )
    product_contract_db.commit()

    payload = get_job(state["job_one_id"], product_contract_db).model_dump(mode="json")

    assert payload["job_intelligence_availability"]["source_attributes"] == {
        "available": True,
        "unavailable_code": None,
    }
    assert [
        [node["source_classification_id"] for node in path["nodes"]]
        for path in payload["source_classification_paths"]
    ] == [
        ["jobsdb:6281", "jobsdb:6287"],
        ["jobsdb:6092"],
    ]
    assert [item["code"] for item in payload["employment_types"]] == [
        "full_time",
        "permanent",
    ]
    assert [item["raw_label"] for item in payload["source_employment_labels"]] == [
        "Full-time",
        "Permanent",
    ]


@pytest.mark.integration
def test_job_detail_uses_structured_governed_knowledge_over_legacy_evidence(
    product_contract_db,
) -> None:
    state = _seed_rich_job_detail_state(product_contract_db)

    payload = get_job(state["job_id"], product_contract_db).model_dump(mode="json")

    assert payload["job_intelligence_availability"] == {
        domain: {"available": True, "unavailable_code": None}
        for domain in (
            "source_attributes",
            "skills",
        )
    }
    assert payload["skills"] == ["Python"]
    assert [skill["code"] for skill in payload["skill_state"]["skills"]] == [
        state["current_skill_code"]
    ]
    assert "candidate_mentions" not in payload["skill_state"]
    assert "skill_candidate_mentions" not in payload
    assert "provisional_skills" not in payload
    assert "unreviewed_skill_mentions" not in payload


@pytest.mark.integration
def test_manual_job_snapshot_uses_the_same_composed_read_model(
    product_contract_db,
    monkeypatch,
) -> None:
    state = _seed_rich_job_detail_state(product_contract_db)
    snapshot_sessions = sessionmaker(
        bind=product_contract_db.get_bind(),
        autoflush=False,
        expire_on_commit=False,
    )
    monkeypatch.setattr(ai_api, "SessionLocal", snapshot_sessions)

    payload = ai_api._load_job_snapshot(state["job_id"])

    assert payload["job_intelligence_availability"] == {
        domain: {"available": True, "unavailable_code": None}
        for domain in (
            "source_attributes",
            "skills",
        )
    }
    assert payload["skills"] == ["Python"]
    assert "skill_candidate_mentions" not in payload


@pytest.mark.integration
def test_job_browser_export_reads_current_skills_without_legacy_relationships(
    product_contract_db,
) -> None:
    state = _seed_rich_job_detail_state(product_contract_db)
    query = (
        product_contract_db.query(Job, Company)
        .join(Company, Company.id == Job.company_id)
        .filter(Job.id == state["job_id"])
    )

    rows = _build_export_rows(query)

    assert len(rows) == 1
    assert rows[0]["skills"] == "Python"
