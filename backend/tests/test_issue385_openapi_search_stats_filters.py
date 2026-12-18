from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api.filters import router as filters_router
from app.api.jobs import router as jobs_router
from app.api.retrieval import router as retrieval_router
from app.api.skills import router as skills_router
from app.api.stats import router as stats_router
from app.database import Base, get_db
from app.main import app
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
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
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.social_hiring import SocialHiringPost
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)


def _seed_sqlite_session():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            CompanyIndustry.__table__,
            CanonicalEmployer.__table__,
            Company.__table__,
            Job.__table__,
            ManualJobEvidence.__table__,
            JobRelatedJobsSnapshot.__table__,
            JobSourceAttributeProjection.__table__,
            EmploymentType.__table__,
            JobSourceClassificationPath.__table__,
            JobSourceClassificationPathNode.__table__,
            JobEmploymentType.__table__,
            CurrentTaxonomyNodeRecord.__table__,
            CurrentTaxonomyAliasRecord.__table__,
            CurrentJobSkillAssignment.__table__,
            CurrentJobSkillMention.__table__,
            CurrentSkillCandidate.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
            SocialHiringPost.__table__,
        ],
    )
    SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    db = SessionLocal()

    company = Company(
        company_id=f"co-{uuid4()}",
        source_site="jobsdb",
        source_company_id=f"sc-{uuid4()}",
        name="OpenAPI Co",
    )
    db.add(company)
    db.flush()

    db.add_all(
        [
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="backend",
                parent_code=None,
                level="category",
                labels={"en": "Backend"},
                sort_order=1,
                is_assignable=False,
                is_active=True,
            ),
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="languages",
                parent_code="backend",
                level="technology",
                labels={"en": "Languages"},
                sort_order=2,
                is_assignable=False,
                is_active=True,
            ),
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code="python",
                parent_code="languages",
                level="skill",
                labels={"en": "Python"},
                sort_order=3,
                is_assignable=True,
                is_active=True,
            ),
            CurrentTaxonomyAliasRecord(
                taxonomy="skill",
                node_code="python",
                alias="py",
                normalized_alias="py",
            ),
        ]
    )

    job = Job(
        job_id=f"jobsdb:{uuid4()}",
        source_site="jobsdb",
        source_job_id=f"sj-{uuid4()}",
        company_id=company.id,
        title="Backend Python Engineer",
        description="Build FastAPI services with Python.",
        ai_enriched_at=datetime.now(UTC),
        is_deleted=False,
    )
    db.add(job)
    db.flush()
    db.add(
        JobSourceAttributeProjection(
            job_id=job.id,
            source_site="jobsdb",
            evidence_hash="a" * 64,
        )
    )
    db.commit()
    return db, engine


def test_search_filters_skills_stats_and_export_openapi_schemas_are_typed():
    spec = app.openapi()
    schemas = spec["components"]["schemas"]

    json_endpoints = [
        ("get", "/api/filters/skill-categories"),
        ("get", "/api/filters/skill-technologies"),
        ("get", "/api/filters/skills"),
        ("get", "/api/skills/search"),
        ("get", "/api/skills/categories"),
        ("get", "/api/stats/overview"),
    ]
    for method, path in json_endpoints:
        content = spec["paths"][path][method]["responses"]["200"]["content"]
        assert "application/json" in content
        schema = content["application/json"]["schema"]
        assert schema != {}, f"{method.upper()} {path} still emits empty OpenAPI schema"

    assert set(schemas["SkillCategoryFilterOptionSchema"]["properties"]) == {"id", "name"}
    assert set(schemas["SkillTechnologyFilterOptionSchema"]["properties"]) == {
        "id",
        "name",
        "category_id",
    }
    assert set(schemas["SkillFilterOptionSchema"]["properties"]) == {
        "id",
        "name",
        "technology_id",
    }
    assert set(schemas["SkillSearchItemSchema"]["properties"]) == {
        "id",
        "name",
        "category",
    }
    assert set(schemas["SkillSearchResponseSchema"]["properties"]) == {"skills"}
    assert set(schemas["SkillCategoriesResponseSchema"]["properties"]) == {"categories"}
    assert set(schemas["DashboardOverviewStatsSchema"]["properties"]) == {
        "total_jobs",
        "enriched_jobs",
        "eligible_enriched_jobs",
        "ai_eligible_jobs",
        "ineligible_jobs",
        "pending_enrichment",
    }

    for path in ("/api/jobs/search/export", "/api/internal/jobs/search/export"):
        content = spec["paths"][path]["post"]["responses"]["200"]["content"]
        assert "application/json" not in content
        assert content["text/csv"]["schema"] == {"type": "string", "format": "binary"}


def test_typed_search_filters_skills_stats_and_export_runtime_payloads():
    db, engine = _seed_sqlite_session()
    test_app = FastAPI()
    test_app.include_router(filters_router, prefix="/api")
    test_app.include_router(skills_router, prefix="/api")
    test_app.include_router(stats_router)
    test_app.include_router(jobs_router, prefix="/api")
    test_app.include_router(retrieval_router, prefix="/api")

    def override_get_db():
        yield db

    test_app.dependency_overrides[get_db] = override_get_db
    try:
        with TestClient(test_app) as client:
            cats = client.get("/api/filters/skill-categories")
            assert cats.status_code == 200
            assert cats.json() == [{"id": "backend", "name": "Backend"}]

            techs = client.get("/api/filters/skill-technologies")
            assert techs.status_code == 200
            assert techs.json() == [
                {"id": "languages", "name": "Languages", "category_id": "backend"}
            ]

            skills = client.get("/api/filters/skills")
            assert skills.status_code == 200
            assert skills.json() == [
                {"id": "python", "name": "Python", "technology_id": "languages"}
            ]

            search = client.get("/api/skills/search", params={"q": "py"})
            assert search.status_code == 200
            assert search.json() == {
                "skills": [{"id": "python", "name": "Python", "category": "Backend"}]
            }

            skill_cats = client.get("/api/skills/categories")
            assert skill_cats.status_code == 200
            assert skill_cats.json() == {"categories": ["Backend"]}

            overview = client.get("/api/stats/overview")
            assert overview.status_code == 200
            assert set(overview.json()) == {
                "total_jobs",
                "enriched_jobs",
                "eligible_enriched_jobs",
                "ai_eligible_jobs",
                "ineligible_jobs",
                "pending_enrichment",
            }

            export_payload = {"scope": {"layers": []}, "retrieval_mode": "lexical"}
            for export_path in ("/api/jobs/search/export", "/api/internal/jobs/search/export"):
                res = client.post(export_path, json=export_payload)
                assert res.status_code == 200
                assert res.headers["content-type"].startswith("text/csv")
                assert "Backend Python Engineer" in res.text
    finally:
        test_app.dependency_overrides.pop(get_db, None)
        db.close()
        engine.dispose()
