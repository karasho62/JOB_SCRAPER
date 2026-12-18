"""Measured PostgreSQL coverage for the active posted-date index."""

from datetime import datetime, timedelta
import os
from uuid import UUID

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from app.database import Base
from app.models import Company, Job
from tests.db_test_helpers import bootstrap_database, ensure_schema_indexes

pytestmark = pytest.mark.integration


ROW_COUNT = 25_000
SELECTIVE_START = datetime(2026, 10, 8)
SELECTIVE_END = datetime(2026, 10, 9)
EMPTY_START = datetime(2099, 1, 1)
EMPTY_END = datetime(2099, 1, 2)


@pytest.fixture(scope="module")
def posted_date_index_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Posted-date index tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        with engine.begin() as connection:
            company = Company(
                id=UUID(int=99_999),
                company_id="posted-date-index-company",
                source_site="jobsdb",
                source_company_id="posted-date-index-company",
                name="Posted-date index company",
            )
            connection.execute(
                Company.__table__.insert(),
                {
                    "id": company.id,
                    "company_id": company.company_id,
                    "source_site": company.source_site,
                "source_company_id": company.source_company_id,
                "name": company.name,
                "created_at": SELECTIVE_START,
                "updated_at": SELECTIVE_START,
                },
            )
            rows = []
            for index in range(ROW_COUNT):
                is_selective = index < 250
                rows.append(
                    {
                        "id": UUID(int=100_000 + index),
                        "job_id": f"posted-date-index-{index}",
                        "source_site": "jobsdb",
                        "source_job_id": f"posted-date-index-{index}",
                        "company_id": company.id,
                        "title": f"Posted date index {index}",
                        "description": "Posted date index benchmark",
                        "posted_date": (
                            SELECTIVE_START
                            if is_selective
                            else datetime(2025, 1, 1) + timedelta(days=index % 300)
                        ),
                        "is_deleted": is_selective and index % 50 == 0,
                        "created_at": SELECTIVE_START,
                        "updated_at": SELECTIVE_START,
                    }
                )
            connection.execute(Job.__table__.insert(), rows)
            connection.execute(text("ANALYZE jobs"))
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def _ids(engine, start, end):
    with engine.connect() as connection:
        return connection.execute(
            text(
                "SELECT id FROM jobs "
                "WHERE is_deleted IS FALSE "
                "AND posted_date >= :start AND posted_date < :end "
                "ORDER BY posted_date DESC, source_job_id ASC, id ASC"
            ),
            {"start": start, "end": end},
        ).scalars().all()


def _plan(engine, start, end):
    with engine.connect() as connection:
        return connection.execute(
            text(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
                "SELECT id FROM jobs "
                "WHERE is_deleted IS FALSE "
                "AND posted_date >= :start AND posted_date < :end "
                "ORDER BY posted_date DESC, source_job_id ASC, id ASC"
            ),
            {"start": start, "end": end},
        ).scalar_one()[0]["Plan"]


def _nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from _nodes(child)


def test_upgrade_is_idempotent_and_selective_date_reads_use_partial_index(
    posted_date_index_engine,
):
    engine = posted_date_index_engine
    before_selective = _ids(engine, SELECTIVE_START, SELECTIVE_END)
    before_empty = _ids(engine, EMPTY_START, EMPTY_END)
    with engine.begin() as connection:
        connection.execute(text("DROP INDEX IF EXISTS ix_jobs_posted_date_active"))
        connection.execute(text("ANALYZE jobs"))
    unindexed_selective_plan = _plan(engine, SELECTIVE_START, SELECTIVE_END)
    assert not any(
        node.get("Index Name") == "ix_jobs_posted_date_active"
        for node in _nodes(unindexed_selective_plan)
    )

    ensure_schema_indexes(engine)
    ensure_schema_indexes(engine)
    with engine.begin() as connection:
        connection.execute(text("ANALYZE jobs"))

    after_selective = _ids(engine, SELECTIVE_START, SELECTIVE_END)
    after_empty = _ids(engine, EMPTY_START, EMPTY_END)
    assert after_selective == before_selective
    assert after_empty == before_empty == []

    for start, end in ((SELECTIVE_START, SELECTIVE_END), (EMPTY_START, EMPTY_END)):
        plan = _plan(engine, start, end)
        assert any(
            node.get("Index Name") == "ix_jobs_posted_date_active"
            for node in _nodes(plan)
        ), plan

    with engine.connect() as connection:
        indexes = connection.execute(
            text(
                "SELECT indexname, indexdef FROM pg_indexes "
                "WHERE schemaname = 'public' AND tablename = 'jobs' "
                "AND indexname = 'ix_jobs_posted_date_active'"
            )
        ).mappings().all()
    assert len(indexes) == 1
    assert "posted_date" in indexes[0]["indexdef"]
    assert "is_deleted" in indexes[0]["indexdef"]
