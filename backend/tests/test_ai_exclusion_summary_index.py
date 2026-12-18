"""Measured PostgreSQL coverage for the AI exclusion-summary item index."""

from datetime import datetime
import json
import os
from uuid import UUID

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.models import Company, EnrichmentRun, EnrichmentRunItem, Job
from app.services.ai_exclusion_summary import derive_excluded_summary
from tests.db_test_helpers import bootstrap_database, ensure_schema_indexes

pytestmark = pytest.mark.integration


RUN_COUNT = 25
ITEMS_PER_RUN = 1_000
TARGET_RUN_ID = "ai-index-target-run"
EXCLUDED_COUNT = 250
INDEX_NAME = "ix_enrichment_run_items_excluded_run_position"


@pytest.fixture(scope="module")
def ai_exclusion_index_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("AI exclusion index tests require a dedicated *_test database")

    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        _seed(engine)
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def _seed(engine):
    timestamp = datetime(2026, 1, 1)
    company_id = UUID(int=9_000_000)
    jobs = []
    items = []
    runs = []
    for run_index in range(RUN_COUNT):
        run_id = TARGET_RUN_ID if run_index == 0 else f"ai-index-run-{run_index:03d}"
        job_ids = []
        for position in range(ITEMS_PER_RUN):
            job_id = UUID(int=10_000_000 + run_index * ITEMS_PER_RUN + position)
            job_ids.append(str(job_id))
            status = "excluded" if run_index == 0 and position < EXCLUDED_COUNT else "completed"
            jobs.append(
                {
                    "id": job_id,
                    "job_id": f"ai-exclusion-index-{run_index}-{position}",
                    "source_site": "jobsdb",
                    "source_job_id": f"ai-exclusion-index-{run_index}-{position}",
                    "company_id": company_id,
                    "title": f"AI exclusion index {run_index} {position}",
                    "description": "AI exclusion summary index fixture",
                    "is_deleted": False,
                    "created_at": timestamp,
                    "updated_at": timestamp,
                }
            )
            items.append(
                {
                    "id": f"ai-exclusion-item-{run_index}-{position}",
                    "run_id": run_id,
                    "job_id": job_id,
                    "position": position,
                    "status": status,
                    "error_message": (
                        "source_mapping_excluded" if status == "excluded" else None
                    ),
                    "attempt_count": 1,
                    "created_at": timestamp,
                }
            )
        runs.append(
            {
                "id": run_id,
                "source_type": "manual",
                "status": "completed",
                "job_ids": job_ids,
                "total_items": ITEMS_PER_RUN,
                "pending_items": 0,
                "completed_items": ITEMS_PER_RUN
                - (EXCLUDED_COUNT if run_index == 0 else 0),
                "failed_items": 0,
                "cancelled_items": 0,
                "excluded_items": EXCLUDED_COUNT if run_index == 0 else 0,
                "created_at": timestamp,
                "completed_at": datetime(2026, 1, 2),
            }
        )

    with engine.begin() as connection:
        connection.execute(
            Company.__table__.insert(),
            {
                "id": company_id,
                "company_id": "ai-exclusion-index-company",
                "source_site": "jobsdb",
                "source_company_id": "ai-exclusion-index-company",
                "name": "AI exclusion index company",
                "created_at": timestamp,
                "updated_at": timestamp,
            },
        )
        connection.execute(Job.__table__.insert(), jobs)
        connection.execute(EnrichmentRun.__table__.insert(), runs)
        connection.execute(EnrichmentRunItem.__table__.insert(), items)
        connection.execute(text("ANALYZE enrichment_run_items"))
        connection.execute(text("ANALYZE jobs"))


def _nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from _nodes(child)


def _summary_and_plan(engine):
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    statements = []

    def capture(_connection, _cursor, sql, params, _context, _many):
        if sql.lstrip().upper().startswith("SELECT") and "enrichment_run_items" in sql:
            statements.append((sql, params))

    event.listen(engine, "after_cursor_execute", capture)
    try:
        with factory() as db:
            summary = derive_excluded_summary(db, [TARGET_RUN_ID])
    finally:
        event.remove(engine, "after_cursor_execute", capture)

    plans = []
    with engine.connect() as connection:
        for sql, params in statements:
            plans.append(
                connection.exec_driver_sql(
                    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql,
                    params,
                ).scalar_one()[0]["Plan"]
            )
    return summary, plans


def test_upgrade_is_idempotent_and_summary_uses_partial_index(
    ai_exclusion_index_engine,
):
    engine = ai_exclusion_index_engine
    with engine.begin() as connection:
        connection.execute(text(f"DROP INDEX IF EXISTS {INDEX_NAME}"))
        connection.execute(text("ANALYZE enrichment_run_items"))

    before, baseline_plans = _summary_and_plan(engine)
    assert sum(group["count"] for group in before[TARGET_RUN_ID]) == EXCLUDED_COUNT
    assert not any(
        node.get("Index Name") == INDEX_NAME
        for plan in baseline_plans
        for node in _nodes(plan)
    )

    ensure_schema_indexes(engine)
    ensure_schema_indexes(engine)
    with engine.begin() as connection:
        connection.execute(text("ANALYZE enrichment_run_items"))

    after, indexed_plans = _summary_and_plan(engine)
    assert after == before
    assert any(
        node.get("Index Name") == INDEX_NAME
        for plan in indexed_plans
        for node in _nodes(plan)
    ), json.dumps(indexed_plans, default=str)

    with engine.connect() as connection:
        indexes = connection.execute(
            text(
                "SELECT indexname, indexdef FROM pg_indexes "
                "WHERE schemaname = 'public' AND tablename = 'enrichment_run_items' "
                "AND indexname = :name"
            ),
            {"name": INDEX_NAME},
        ).mappings().all()
    assert len(indexes) == 1
    assert "run_id" in indexes[0]["indexdef"]
    assert "position" in indexes[0]["indexdef"]
    assert "job_id" in indexes[0]["indexdef"]
    assert "excluded" in indexes[0]["indexdef"]
