from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import Mock
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.crawl_dispatch_plan import CRAWL_DISPATCH_PLAN_TABLES
from app.models.crawl_job import CrawlJob
from app.models.current_taxonomy import (
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.job import Job
from app.models.schedule import ScheduleExecution, ScrapeSchedule
from app.repositories.company_repository import CompanyRepository
from app.repositories.job_repository import JobRepository
from app.repositories.schedule_repository import ScheduleRepository
from app.repositories.skill_repository import SkillRepository


@compiles(PostgreSQLUUID, "sqlite")
def _compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _make_session_factory(*tables):
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine, tables=list(tables))
    return engine, sessionmaker(bind=engine)


def test_skill_repository_get_skills_by_category_uses_sql_filter_without_10k_search():
    engine, session_factory = _make_session_factory(
        CurrentTaxonomyNodeRecord.__table__,
        CurrentTaxonomyAliasRecord.__table__,
    )
    try:
        with session_factory() as db:
            db.add_all(
                [
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="cat-backend",
                        level="category",
                        parent_code=None,
                        labels={"en": "Backend Engineering"},
                        sort_order=1,
                        is_active=True,
                        is_assignable=False,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="cat-data",
                        level="category",
                        parent_code=None,
                        labels={"zh_HK": "數據工程"},
                        sort_order=2,
                        is_active=True,
                        is_assignable=False,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="cat-inactive",
                        level="category",
                        parent_code=None,
                        labels={"en": "Backend Engineering"},
                        sort_order=3,
                        is_active=False,
                        is_assignable=False,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="tech-python",
                        level="technology",
                        parent_code="cat-backend",
                        labels={"en": "Python Stack"},
                        sort_order=1,
                        is_active=True,
                        is_assignable=False,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="tech-inactive",
                        level="technology",
                        parent_code="cat-backend",
                        labels={"en": "Legacy Stack"},
                        sort_order=2,
                        is_active=False,
                        is_assignable=False,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="tech-sql",
                        level="technology",
                        parent_code="cat-data",
                        labels={"en": "SQL"},
                        sort_order=3,
                        is_active=True,
                        is_assignable=False,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="skill-fastapi",
                        level="skill",
                        parent_code="tech-python",
                        labels={"en": "FastAPI"},
                        sort_order=2,
                        is_active=True,
                        is_assignable=True,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="skill-asyncio",
                        level="skill",
                        parent_code="tech-python",
                        labels={"en": "asyncio"},
                        sort_order=1,
                        is_active=True,
                        is_assignable=True,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="skill-hidden-inactive",
                        level="skill",
                        parent_code="tech-python",
                        labels={"en": "OldSkill"},
                        sort_order=3,
                        is_active=False,
                        is_assignable=True,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="skill-hidden-unassignable",
                        level="skill",
                        parent_code="tech-python",
                        labels={"en": "GroupHeader"},
                        sort_order=4,
                        is_active=True,
                        is_assignable=False,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="skill-under-inactive-tech",
                        level="skill",
                        parent_code="tech-inactive",
                        labels={"en": "DeadTechSkill"},
                        sort_order=5,
                        is_active=True,
                        is_assignable=True,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="skill-postgres",
                        level="skill",
                        parent_code="tech-sql",
                        labels={"en": "PostgreSQL"},
                        sort_order=1,
                        is_active=True,
                        is_assignable=True,
                    ),
                    CurrentTaxonomyAliasRecord(
                        taxonomy="skill",
                        node_code="skill-fastapi",
                        alias="fastapi framework",
                        normalized_alias="fastapi framework",
                    ),
                ]
            )
            db.commit()

        statements: list[str] = []

        def _capture_sql(_conn, _cursor, statement, *_args):
            statements.append(statement)

        event.listen(engine, "before_cursor_execute", _capture_sql)
        try:
            with session_factory() as db:
                repo = SkillRepository()
                rows = repo.get_skills_by_category(db, "Backend Engineering")
                assert [(r.id, r.name, r.category_name) for r in rows] == [
                    ("skill-asyncio", "asyncio", "Backend Engineering"),
                    ("skill-fastapi", "FastAPI", "Backend Engineering"),
                ]
                zh_rows = repo.get_skills_by_category(db, "數據工程")
                assert [(r.id, r.name, r.category_name) for r in zh_rows] == [
                    ("skill-postgres", "PostgreSQL", "數據工程"),
                ]
                assert repo.get_skills_by_category(db, "Nonexistent Category") == []
        finally:
            event.remove(engine, "before_cursor_execute", _capture_sql)

        assert all(
            "current_taxonomy_aliases" not in stmt.lower() for stmt in statements
        )
        assert all("limit ?" not in stmt.lower() and "10000" not in stmt for stmt in statements)
        assert all("like" not in stmt.lower() for stmt in statements)
    finally:
        engine.dispose()


def test_job_repository_get_existing_job_ids_short_circuits_empty_and_chunks_by_500():
    engine, session_factory = _make_session_factory(
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
    )
    try:
        with session_factory() as db:
            company = Company(
                company_id="co-1",
                source_site="jobsdb",
                source_company_id="co-1",
                name="Acme",
            )
            db.add(company)
            db.flush()
            db.add_all(
                [
                    Job(
                        job_id="job-0001",
                        source_site="jobsdb",
                        source_job_id="job-0001",
                        company_id=company.id,
                        title="Active 1",
                        is_deleted=False,
                    ),
                    Job(
                        job_id="job-0501",
                        source_site="jobsdb",
                        source_job_id="job-0501",
                        company_id=company.id,
                        title="Active 501",
                        is_deleted=False,
                    ),
                    Job(
                        job_id="job-deleted",
                        source_site="jobsdb",
                        source_job_id="job-deleted",
                        company_id=company.id,
                        title="Deleted",
                        is_deleted=True,
                    ),
                ]
            )
            db.commit()

        executed: list[tuple[str, object]] = []

        def _capture(_conn, _cursor, statement, parameters, *_args):
            executed.append((statement, parameters))

        event.listen(engine, "before_cursor_execute", _capture)
        try:
            with session_factory() as db:
                repo = JobRepository()
                assert repo.get_existing_job_ids(db, []) == set()
                assert executed == []

                probe_ids = (
                    ["job-0001", "job-0001", "job-deleted"]
                    + [f"missing-{i:04d}" for i in range(1048)]
                    + ["job-0501"]
                )
                found = repo.get_existing_job_ids(db, probe_ids)
                assert found == {"job-0001", "job-0501"}
        finally:
            event.remove(engine, "before_cursor_execute", _capture)

        # 1051 unique IDs -> 3 chunks of <= 500 parameters each
        assert len(executed) == 3
    finally:
        engine.dispose()


def test_company_repository_create_company_recovers_by_company_id_before_name(monkeypatch):
    engine, session_factory = _make_session_factory(
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
    )
    try:
        with session_factory() as db:
            seeded = Company(
                company_id="compat-123",
                source_site="jobsdb",
                source_company_id="compat-123",
                name="Original Indexed Name",
            )
            db.add(seeded)
            db.commit()
            seeded_id = seeded.id

        repo = CompanyRepository()
        name_lookup_calls = 0
        original_get_by_name = repo.get_company_by_name

        def _tracked_get_by_name(db_session, name):
            nonlocal name_lookup_calls
            name_lookup_calls += 1
            return original_get_by_name(db_session, name)

        monkeypatch.setattr(repo, "get_company_by_name", _tracked_get_by_name)

        with session_factory() as db:
            # Legacy caller without source_company_id collides on unique company_id
            # with a slightly different display name.
            recovered = repo.create_company(
                db,
                {
                    "company_id": "compat-123",
                    "name": "Changed Display Name",
                },
            )
            assert recovered.id == seeded_id
            assert name_lookup_calls == 0

        # Missing company_id + non-existent name still propagates IntegrityError cleanly
        with session_factory() as db:
            with pytest.raises(IntegrityError):
                repo.create_company(
                    db,
                    {
                        "company_id": None,
                        "name": "Unrelated Name",
                    },
                )
    finally:
        engine.dispose()


def test_schedule_repository_update_execution_validates_fields_and_supports_auto_commit(
    tmp_path,
    monkeypatch,
):
    db_file = tmp_path / "schedule_repo.db"
    engine = create_engine(
        f"sqlite:///{db_file}",
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(
        engine,
        tables=[
            ScrapeSchedule.__table__,
            *CRAWL_DISPATCH_PLAN_TABLES,
            CrawlJob.__table__,
            ScheduleExecution.__table__,
        ],
    )
    session_factory = sessionmaker(bind=engine)
    try:
        with session_factory() as db:
            schedule = ScrapeSchedule(
                name="Hourly JobsDB",
                cron_expression="0 * * * *",
            )
            db.add(schedule)
            db.flush()
            repo = ScheduleRepository()
            execution = repo.create_execution(db, schedule_id=schedule.id, status="pending")
            exec_id = execution.id

        repo = ScheduleRepository()
        with session_factory() as db:
            assert repo.update_execution(db, uuid4(), {"status": "completed"}) is None

            with pytest.raises(ValueError, match="Unsupported ScheduleExecution update field"):
                repo.update_execution(
                    db, exec_id, {"status": "completed", "bogus_field": 123}
                )
            with pytest.raises(ValueError, match="Unsupported ScheduleExecution update field"):
                repo.update_execution(db, exec_id, {"id": uuid4()})

        with session_factory() as observer:
            assert observer.get(ScheduleExecution, exec_id).status == "pending"

        # auto_commit=False flushes without committing until caller commits
        with session_factory() as db:
            commit_spy = Mock(wraps=db.commit)
            monkeypatch.setattr(db, "commit", commit_spy)
            updated = repo.update_execution(
                db,
                exec_id,
                {"status": "running", "jobs_scraped": 15},
                auto_commit=False,
            )
            assert updated is not None
            assert updated.status == "running"
            assert updated.jobs_scraped == 15
            commit_spy.assert_not_called()
            with session_factory() as observer:
                assert observer.get(ScheduleExecution, exec_id).status == "pending"
            db.rollback()

        with session_factory() as observer:
            assert observer.get(ScheduleExecution, exec_id).status == "pending"

        # Default auto_commit=True preserves immediate commit for existing callers
        completed_at = datetime(2026, 12, 18, 9, 0, tzinfo=timezone.utc)
        with session_factory() as db:
            updated = repo.update_execution(
                db,
                exec_id,
                {"status": "completed", "completed_at": completed_at},
            )
            assert updated is not None
            assert updated.status == "completed"
        with session_factory() as observer:
            assert observer.get(ScheduleExecution, exec_id).status == "completed"
    finally:
        engine.dispose()
