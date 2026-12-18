from datetime import UTC, datetime
from typing import Any, cast
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import UUID as SQLAlchemyUUID
from sqlalchemy import create_engine, event
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from sqlalchemy.ext.compiler import compiles

from app.api.stats import (
    get_skill_dashboard_bucket,
    get_skill_stats,
    router,
)
from app.database import Base, get_db
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentTaxonomyNodeRecord,
)
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.source_job_attributes import JobSourceAttributeProjection


@compiles(SQLAlchemyUUID, "sqlite")
@compiles(PostgreSQLUUID, "sqlite")
def compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


@pytest.fixture
def stats_db():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def enable_foreign_keys(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    tables = (
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        ManualJobEvidence.__table__,
        JobSourceAttributeProjection.__table__,
        CurrentTaxonomyNodeRecord.__table__,
        CurrentJobSkillAssignment.__table__,
        EnrichmentRun.__table__,
        EnrichmentRunItem.__table__,
    )
    Base.metadata.create_all(engine, tables=tables)
    db = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)()
    try:
        yield db
    finally:
        db.close()
        engine.dispose()


def _company(db) -> Company:
    company = Company(
        company_id=f"company-{uuid4()}",
        source_site="jobsdb",
        source_company_id=f"source-company-{uuid4()}",
        name="Stats Test Company",
    )
    db.add(company)
    db.flush()
    return company


def _job(
    db,
    company: Company,
    *,
    enriched: bool = False,
    deleted: bool = False,
    ready: bool = False,
    source_site: str = "jobsdb",
) -> Job:
    source_id = str(uuid4())
    job = Job(
        job_id=f"{source_site}:{source_id}",
        source_site=source_site,
        source_job_id=source_id,
        company_id=company.id,
        title=f"Stats Job {source_id}",
        description="Enough evidence for a focused stats test.",
        ai_enriched_at=datetime.now(UTC) if enriched else None,
        is_deleted=deleted,
    )
    db.add(job)
    db.flush()
    if ready:
        db.add(
            JobSourceAttributeProjection(
                job_id=job.id,
                source_site=source_site,
                evidence_hash="s" * 64,
            )
        )
        db.flush()
    return job


def _node(
    taxonomy: str,
    code: str,
    label: str,
    level: str,
    *,
    parent_code: str | None = None,
    assignable: bool = False,
    active: bool = True,
) -> CurrentTaxonomyNodeRecord:
    return CurrentTaxonomyNodeRecord(
        taxonomy=taxonomy,
        code=code,
        parent_code=parent_code,
        level=level,
        labels={"en": label},
        sort_order=0,
        is_assignable=assignable,
        is_active=active,
    )


def _assign_skill(db, job: Job, code: str) -> None:
    db.add(
        CurrentJobSkillAssignment(
            job_id=cast(Any, job.id),
            taxonomy="skill",
            skill_code=code,
            source="ai_enrichment",
            provenance={"source": "stats-test"},
            mention_count=1,
        )
    )


def test_skill_stats_use_enriched_population_and_stable_codes(
    stats_db,
):
    company = _company(stats_db)
    stats_db.add_all(
        [
            _node("skill", "backend", "Backend", "skill_category"),
            _node(
                "skill",
                "languages",
                "Languages",
                "technology",
                parent_code="backend",
            ),
            _node(
                "skill",
                "java",
                "Java",
                "skill",
                parent_code="languages",
                assignable=True,
            ),
            _node(
                "skill",
                "python",
                "Python",
                "skill",
                parent_code="languages",
                assignable=True,
            ),
        ]
    )
    first = _job(stats_db, company, enriched=True)
    second = _job(stats_db, company, enriched=True)
    _job(stats_db, company, enriched=True)
    deleted = _job(stats_db, company, enriched=True, deleted=True)
    not_processed = _job(stats_db, company)
    _assign_skill(stats_db, first, "java")
    _assign_skill(stats_db, first, "python")
    _assign_skill(stats_db, second, "java")
    _assign_skill(stats_db, deleted, "python")
    _assign_skill(stats_db, not_processed, "python")

    stats_db.commit()

    payload = get_skill_stats(limit=30, category=None, db=stats_db)

    assert payload["processed_total"] == 3
    assert payload["matched_job_total"] == 2
    assert payload["match_coverage"] == 67
    assert payload["skills"] == [
        {
            "code": "java",
            "name": "Java",
            "category": "Backend",
            "count": 2,
            "prevalence": 67,
            "dashboard_bucket": "Backend",
        },
        {
            "code": "python",
            "name": "Python",
            "category": "Backend",
            "count": 1,
            "prevalence": 33,
            "dashboard_bucket": "Backend",
        },
    ]


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("Jenkins", "Platform & Cloud"),
        ("GitHub Actions", "Platform & Cloud"),
        ("Unix", "Systems & Network"),
        ("VMware", "Systems & Network"),
    ],
)
def test_skill_dashboard_bucket_is_backend_owned(name, expected):
    assert get_skill_dashboard_bucket(name, "DevOps") == expected


def test_skill_stats_reject_out_of_bounds_limits(stats_db):
    app = FastAPI()
    app.include_router(router)

    def override_db():
        yield stats_db

    app.dependency_overrides[get_db] = override_db
    client = TestClient(app)

    assert client.get("/api/stats/skills?limit=0").status_code == 422
    assert client.get("/api/stats/skills?limit=101").status_code == 422


def test_skill_stats_single_statement_avoids_governed_cte_and_preserves_coverage(stats_db):
    from sqlalchemy import event

    company = _company(stats_db)
    stats_db.add_all(
        [
            _node("skill", "backend", "Backend", "skill_category"),
            _node("skill", "devops", "DevOps", "skill_category"),
            _node("skill", "languages", "Languages", "technology", parent_code="backend"),
            _node("skill", "containers", "Containers", "technology", parent_code="devops"),
            _node("skill", "java", "Java", "skill", parent_code="languages", assignable=True),
            _node("skill", "python", "Python", "skill", parent_code="languages", assignable=True),
            _node("skill", "docker", "Docker", "skill", parent_code="containers", assignable=True),
            _node(
                "skill",
                "legacy_inactive",
                "Legacy Inactive",
                "skill",
                parent_code="languages",
                assignable=True,
                active=False,
            ),
        ]
    )
    job_1 = _job(stats_db, company, enriched=True, deleted=False)
    job_2 = _job(stats_db, company, enriched=True, deleted=False)
    job_3 = _job(stats_db, company, enriched=True, deleted=False)
    job_4 = _job(stats_db, company, enriched=False, deleted=False)
    job_5 = _job(stats_db, company, enriched=True, deleted=True)
    _assign_skill(stats_db, job_1, "java")
    _assign_skill(stats_db, job_1, "python")
    _assign_skill(stats_db, job_1, "docker")
    _assign_skill(stats_db, job_2, "java")
    _assign_skill(stats_db, job_3, "legacy_inactive")
    _assign_skill(stats_db, job_4, "java")
    _assign_skill(stats_db, job_5, "java")
    stats_db.commit()

    statements: list[str] = []

    def _capture(_conn, _cursor, sql, _params, _context, _many):
        statements.append(sql)

    event.listen(stats_db.bind, "before_cursor_execute", _capture)
    try:
        full_payload = get_skill_stats(limit=100, category=None, db=stats_db)
        filtered_payload = get_skill_stats(limit=1, category="Backend", db=stats_db)
        empty_cat_payload = get_skill_stats(limit=10, category="NonExistent", db=stats_db)
    finally:
        event.remove(stats_db.bind, "before_cursor_execute", _capture)

    assert len(statements) == 3
    for sql in statements:
        lowered = sql.lower()
        assert "governed_skills" not in lowered
        assert "count(distinct" not in lowered
        assert "exists" in lowered

    # Enriched active corpus = 3 (job_1, job_2, job_3). job_3 only has an inactive skill,
    # so matched_job_total must stay 2 across unfiltered, category-filtered, and empty views.
    assert full_payload["processed_total"] == 3
    assert full_payload["matched_job_total"] == 2
    assert [(row["code"], row["count"]) for row in full_payload["skills"]] == [
        ("java", 2),
        ("docker", 1),
        ("python", 1),
    ]
    assert filtered_payload["processed_total"] == 3
    assert filtered_payload["matched_job_total"] == 2
    assert [row["code"] for row in filtered_payload["skills"]] == ["java"]
    assert empty_cat_payload["processed_total"] == 3
    assert empty_cat_payload["matched_job_total"] == 2
    assert empty_cat_payload["skills"] == []
