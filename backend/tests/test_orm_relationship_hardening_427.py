from __future__ import annotations

from datetime import datetime, timezone
from uuid import uuid4

from sqlalchemy import create_engine, event, inspect
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import selectinload, sessionmaker
from sqlalchemy.pool import StaticPool

from app.crawl_control.task_control_board_service import _pages_requested
from app.database import Base
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.crawl_dispatch_plan import CRAWL_DISPATCH_PLAN_TABLES
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_run import CrawlRun
from app.models.job import Job
from app.models.schedule import ScrapeSchedule
from app.models.source_job_attributes import EmploymentType, JobEmploymentType
from app.repositories.crawl_job_repository import CrawlJobRepository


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


def test_crawl_job_and_crawl_run_avoid_bidirectional_selectin_and_detached_crash():
    assert CrawlJob.crawl_runs.property.lazy != "selectin"
    assert CrawlRun.crawl_job.property.lazy != "selectin"

    engine, session_factory = _make_session_factory(
        ScrapeSchedule.__table__,
        *CRAWL_DISPATCH_PLAN_TABLES,
        CrawlJob.__table__,
        CrawlJobEvent.__table__,
        CrawlJobExecution.__table__,
        CrawlRun.__table__,
    )
    try:
        job_id = uuid4()
        run_id = uuid4()
        with session_factory.begin() as db:
            db.add(
                CrawlJob(
                    id=job_id,
                    source_site="jobsdb",
                    trigger_type="manual",
                    status="completed",
                    request_payload={},
                    queued_at=datetime.now(timezone.utc),
                    metrics={"listing_pages_requested": 3},
                )
            )
            db.flush()
            db.add(
                CrawlRun(
                    id=run_id,
                    crawl_job_id=job_id,
                    source_site="jobsdb",
                    scrapyd_spider="jobsdb_listing",
                    status="completed",
                    pages_processed=7,
                )
            )

        statements: list[str] = []

        def capture(_connection, _cursor, statement, *_args):
            statements.append(statement)

        event.listen(engine, "before_cursor_execute", capture)
        try:
            with session_factory() as db:
                job = db.get(CrawlJob, job_id)
                assert job is not None
                assert not any("FROM crawl_runs" in sql for sql in statements)

                statements.clear()
                run = db.get(CrawlRun, run_id)
                assert run is not None
                assert not any("FROM crawl_jobs" in sql for sql in statements)
                assert not any("FROM crawl_runs" in sql for sql in statements[1:])

            # Detached job with unloaded crawl_runs must not raise DetachedInstanceError
            assert _pages_requested(job, {}) == 3

            # Explicit repository read paths preload crawl_runs cleanly
            repo = CrawlJobRepository()
            with session_factory() as db:
                rows, total = repo.list_crawl_task_page(
                    db,
                    page=1,
                    page_size=10,
                    status=None,
                    source_site=None,
                    crawl_mode=None,
                )
                assert total == 1
                assert "crawl_runs" not in inspect(rows[0]).unloaded
                assert _pages_requested(rows[0], {}) == 7

                detail_job = repo.get_crawl_job_by_id(db, job_id, include_runs=True)
                assert detail_job is not None
                assert "crawl_runs" not in inspect(detail_job).unloaded
                assert _pages_requested(detail_job, {}) == 7
        finally:
            event.remove(engine, "before_cursor_execute", capture)
    finally:
        engine.dispose()


def test_job_employment_types_avoids_n_plus_one_and_detached_instance_error():
    engine, session_factory = _make_session_factory(
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        EmploymentType.__table__,
        Job.__table__,
        JobEmploymentType.__table__,
    )
    try:
        company_id = uuid4()
        job_id = uuid4()
        with session_factory.begin() as db:
            db.add(
                Company(
                    id=company_id,
                    company_id="jobsdb-acme",
                    source_site="jobsdb",
                    name="Acme Co",
                )
            )
            db.add_all(
                [
                    EmploymentType(code="full_time", label="Full-time", sort_order=1),
                    EmploymentType(code="part_time", label="Part-time", sort_order=2),
                    EmploymentType(code="contract", label="Contract", sort_order=3),
                ]
            )
            db.flush()
            db.add(
                Job(
                    id=job_id,
                    job_id="orm-emp-1",
                    company_id=company_id,
                    source_site="jobsdb",
                    source_job_id="orm-emp-1",
                    title="Backend Engineer",
                )
            )
            db.flush()
            db.add_all(
                [
                    JobEmploymentType(
                        job_id=job_id,
                        employment_type_code="contract",
                        evidence_label_ids=[],
                        provenance={"source": "test"},
                    ),
                    JobEmploymentType(
                        job_id=job_id,
                        employment_type_code="full_time",
                        evidence_label_ids=[],
                        provenance={"source": "test"},
                    ),
                    JobEmploymentType(
                        job_id=job_id,
                        employment_type_code="part_time",
                        evidence_label_ids=[],
                        provenance={"source": "test"},
                    ),
                ]
            )

        statements: list[str] = []

        def capture(_connection, _cursor, statement, *_args):
            statements.append(statement)

        event.listen(engine, "before_cursor_execute", capture)
        try:
            # Attached Job without selectinload: at most 1 query (no N+1 per assignment)
            with session_factory() as db:
                job = db.get(Job, job_id)
                assert job is not None
                statements.clear()
                codes = [item.code for item in job.employment_types]
                assert codes == ["full_time", "part_time", "contract"]
                assert len(statements) == 1
                assert not any(
                    "FROM employment_types" in sql and "JOIN" not in sql
                    for sql in statements
                )

            # Detached Job with unloaded employment_type_assignments -> returns [] safely
            with session_factory() as db:
                detached_unloaded = db.get(Job, job_id)
                assert detached_unloaded is not None
            assert detached_unloaded.employment_types == []

            # Detached Job with preloaded employment_type_assignments -> preserves values
            with session_factory() as db:
                detached_loaded = (
                    db.query(Job)
                    .options(selectinload(Job.employment_type_assignments))
                    .filter(Job.id == job_id)
                    .one()
                )
            assert [item.code for item in detached_loaded.employment_types] == [
                "full_time",
                "part_time",
                "contract",
            ]
        finally:
            event.remove(engine, "before_cursor_execute", capture)

        # Transient Job with missing employment_type relationship object does not crash
        transient_job = Job(
            job_id="transient-1",
            source_site="jobsdb",
            source_job_id="transient-1",
            title="Transient",
        )
        transient_job.employment_type_assignments = [
            JobEmploymentType(
                employment_type_code="full_time",
                evidence_label_ids=[],
                provenance={"source": "test"},
            )
        ]
        assert transient_job.employment_types == []
    finally:
        engine.dispose()
