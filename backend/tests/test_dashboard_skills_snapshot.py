"""Real PostgreSQL population and statement-snapshot regressions."""

from datetime import UTC, datetime
import os
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from app.api.stats import get_skill_stats, router
from app.database import Base, get_db
from app.models import Company, CurrentJobSkillAssignment, CurrentTaxonomyNodeRecord, Job
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


@pytest.fixture
def skills_db():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Skills snapshot tests require a dedicated *_test database")
    engine = create_engine(database_url)
    writer_engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    with sessionmaker(bind=engine, expire_on_commit=False)() as db:
        try:
            yield db, writer_engine
        finally:
            db.rollback()
            writer_engine.dispose()
            Base.metadata.drop_all(engine)
            engine.dispose()


def _seed(db, *, full=False):
    company = Company(company_id=str(uuid4()), source_site="manual", name="Snapshot")
    db.add(company)
    db.flush()
    for code, parent, label, level in (
        ("backend", None, "Backend", "skill_category"),
        ("languages", "backend", "Languages", "technology"),
        ("java", "languages", "Java", "skill"),
        ("python", "languages", "Python", "skill"),
        ("other", None, "Other", "skill_category"),
        ("infra", "other", "Infra", "technology"),
        ("docker", "infra", "Docker", "skill"),
    ):
        db.add(CurrentTaxonomyNodeRecord(
            taxonomy="skill", code=code, parent_code=parent, labels={"en": label},
            level=level, sort_order=0, is_active=True, is_assignable=level == "skill",
        ))
    db.flush()

    def job(codes, *, enriched=True, deleted=False):
        identity = str(uuid4())
        row = Job(
            job_id=identity, source_site="manual", source_job_id=identity,
            company_id=company.id, title="Snapshot role", description="Python Java",
            ai_enriched_at=datetime.now(UTC) if enriched else None, is_deleted=deleted,
        )
        db.add(row)
        db.flush()
        db.add_all(CurrentJobSkillAssignment(
            job_id=row.id, skill_code=code, taxonomy="skill", source="ai_enrichment",
            provenance={}, mention_count=99,
        ) for code in codes)
        return row

    first = job(["java", "python"] if full else ["java"])
    if full:
        job(["java"])
        job(["docker"])
        job([])
        job([])
        job(["python"], enriched=False)
        job(["python"], deleted=True)
    db.commit()
    return first.id


@pytest.mark.parametrize("category", [None, "", "Backend", "Other", "missing"])
@pytest.mark.parametrize("limit", [1, 100])
def test_category_and_limit_do_not_narrow_corpus_totals(skills_db, category, limit):
    db, _writer = skills_db
    _seed(db, full=True)
    payload = get_skill_stats(limit=limit, category=category, db=db)
    assert (payload["processed_total"], payload["matched_job_total"], payload["match_coverage"]) == (5, 3, 60)
    expected = [
        {"code": "java", "name": "Java", "category": "Backend", "count": 2,
         "prevalence": 40, "dashboard_bucket": "Backend"},
        {"code": "docker", "name": "Docker", "category": "Other", "count": 1,
         "prevalence": 20, "dashboard_bucket": None},
        {"code": "python", "name": "Python", "category": "Backend", "count": 1,
         "prevalence": 20, "dashboard_bucket": "Backend"},
    ]
    if category:
        expected = [row for row in expected if row["category"] == category]
    assert payload["skills"] == expected[:limit]


@pytest.mark.parametrize("invalid", ["skill", "technology", "category", "assignable"])
def test_invalid_governance_does_not_count_as_matched(skills_db, invalid):
    db, _writer = skills_db
    _seed(db)
    code = {"skill": "java", "technology": "languages", "category": "backend", "assignable": "java"}[invalid]
    node = db.get(CurrentTaxonomyNodeRecord, ("skill", code))
    if invalid == "assignable":
        node.is_assignable = False
    else:
        node.is_active = False
    db.commit()
    assert get_skill_stats(db=db) == {
        "processed_total": 1, "matched_job_total": 0, "match_coverage": 0, "skills": [],
    }


def test_empty_corpus_still_returns_one_truthful_snapshot(skills_db):
    db, _writer = skills_db
    statements = []

    def capture(_conn, _cursor, statement, _parameters, _context, _many):
        assert _context.compiled.statement.is_select
        statements.append(statement)

    event.listen(db.bind, "before_cursor_execute", capture)
    try:
        assert get_skill_stats(db=db) == {
            "processed_total": 0, "matched_job_total": 0, "match_coverage": 0, "skills": [],
        }
    finally:
        event.remove(db.bind, "before_cursor_execute", capture)
    assert len(statements) == 1


def test_assignment_identity_prevents_count_fanout_and_coverage_stays_distinct(skills_db):
    db, _writer = skills_db
    job_id = _seed(db, full=True)
    # The database enforces one assignment for each Job/Skill even when a
    # producer reports the same Skill many times or attempts a second source.
    with pytest.raises(IntegrityError) as error:
        with db.begin_nested():
            db.execute(text("""
                INSERT INTO current_job_skill_assignments
                    (job_id, skill_code, taxonomy, source, provenance, mention_count, updated_at)
                VALUES (:id, 'java', 'skill', 'operator', '{}', 100, CURRENT_TIMESTAMP)
            """), {"id": job_id})
    assert error.value.orig.pgcode == "23505"
    assert error.value.orig.diag.constraint_name == "current_job_skill_assignments_pkey"
    statements = []

    def capture(_conn, _cursor, sql, _params, _context, _many):
        statements.append(sql)

    event.listen(db.bind, "before_cursor_execute", capture)
    try:
        payload = get_skill_stats(limit=100, db=db)
    finally:
        event.remove(db.bind, "before_cursor_execute", capture)
    assert payload["processed_total"] == 5
    assert payload["matched_job_total"] == 3
    assert {row["code"]: row["count"] for row in payload["skills"]} == {
        "java": 2, "docker": 1, "python": 1,
    }
    assert len(statements) == 1
    # Per-Skill counts group assignments directly without materializing a
    # governed_skills CTE, and cross-Skill coverage uses an EXISTS semi-join
    # rather than COUNT(DISTINCT job_id) over a materialized assignment relation.
    lowered_sql = statements[0].lower()
    assert "governed_skills" not in lowered_sql
    assert "count(distinct" not in lowered_sql
    assert "exists" in lowered_sql


@pytest.mark.parametrize("change", ["deleted", "unenriched", "assignment", "parent"])
def test_committed_update_between_reads_cannot_mix_population_moments(skills_db, change):
    db, writer_engine = skills_db
    job_id = _seed(db)
    with db.bind.connect() as connection:
        assert connection.execute(text("SHOW transaction_isolation")).scalar_one() == "read committed"
    statements = []

    def write_after_first_select(_conn, _cursor, statement, _parameters, _context, _many):
        assert _context.compiled.statement.is_select
        statements.append(statement)
        if len(statements) != 1:
            return
        with writer_engine.begin() as writer:
            if change == "deleted":
                writer.execute(text("UPDATE jobs SET is_deleted=true WHERE id=:id"), {"id": job_id})
            elif change == "unenriched":
                writer.execute(text("UPDATE jobs SET ai_enriched_at=NULL WHERE id=:id"), {"id": job_id})
            elif change == "assignment":
                writer.execute(text("DELETE FROM current_job_skill_assignments WHERE job_id=:id"), {"id": job_id})
            else:
                writer.execute(text("UPDATE current_taxonomy_nodes SET is_active=false WHERE code='languages'"))

    event.listen(db.bind, "after_cursor_execute", write_after_first_select)
    try:
        before = get_skill_stats(db=db)
    finally:
        event.remove(db.bind, "after_cursor_execute", write_after_first_select)
    assert before == {
        "processed_total": 1, "matched_job_total": 1, "match_coverage": 100,
        "skills": [{"code": "java", "name": "Java", "category": "Backend", "count": 1,
                    "prevalence": 100, "dashboard_bucket": "Backend"}],
    }
    assert len(statements) == 1
    # A later request must see the committed change; no cache/isolation workaround.
    after = get_skill_stats(db=db)
    assert after == {
        "processed_total": 0 if change in ("deleted", "unenriched") else 1,
        "matched_job_total": 0, "match_coverage": 0, "skills": [],
    }


def test_public_http_schema_and_limits_on_postgresql(skills_db):
    db, _writer = skills_db
    _seed(db, full=True)
    app = FastAPI()
    app.include_router(router)

    def override_db():
        yield db

    app.dependency_overrides[get_db] = override_db
    with TestClient(app) as client:
        expected = get_skill_stats(limit=1, category="Backend", db=db)
        response = client.get("/api/stats/skills?limit=1&category=Backend")
        assert response.status_code == 200
        assert response.json() == expected
        assert client.get("/api/stats/skills?limit=0").status_code == 422
        assert client.get("/api/stats/skills?limit=101").status_code == 422
