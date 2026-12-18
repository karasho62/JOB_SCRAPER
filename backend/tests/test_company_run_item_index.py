"""Measured PostgreSQL coverage for Company run item ordering indexes."""

from datetime import datetime, timedelta
import json
import os
from uuid import UUID

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from app.database import Base
from app.models import Company, CompanyEnrichmentRun, CompanyEnrichmentRunItem
from tests.db_test_helpers import bootstrap_database, ensure_schema_indexes

pytestmark = pytest.mark.integration


TARGET_RUN_ID = "company-index-test-target"
ACTIVE_RUN_ID = "company-index-test-active"
TARGET_ITEMS = 12_000
ACTIVE_ITEMS = 4_000
OTHER_RUNS = 12
OTHER_ITEMS = 1_000
RUN_POSITION_INDEX = "ix_company_enrichment_run_items_run_position"
RUNNING_IDENTITY_INDEX = "ix_company_enrichment_run_items_running_identity"


@pytest.fixture(scope="module")
def company_run_item_index_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Company run item index tests require a dedicated *_test database")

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
    company_id = UUID(int=8_000_000)
    runs = []
    items = []

    def add_run(run_id: str, count: int, status: str, *, active=False):
        runs.append(
            {
                "id": run_id,
                "status": status,
                "total_items": count,
                "pending_items": count if active else 0,
                "completed_items": 0 if active else count,
                "failed_items": 0,
                "mode": "generate_missing",
                "requested_limit": count,
                "web_search_enabled": False,
                "started_at": timestamp if active else timestamp,
                "completed_at": None if active else timestamp + timedelta(days=1),
                "created_at": timestamp,
            }
        )

    def add_items(run_id: str, count: int, *, active=False, offset=0):
        for position in range(count):
            running = active and position == count - 1
            items.append(
                {
                    "id": f"company-index-item-{offset + position}",
                    "run_id": run_id,
                    "company_id": company_id,
                    "position": position,
                    "status": "running" if running else ("pending" if active else "completed"),
                    "started_at": timestamp + timedelta(seconds=position) if running else None,
                    "completed_at": None if active else timestamp + timedelta(days=1),
                    "created_at": timestamp + timedelta(microseconds=offset + position),
                }
            )

    add_run(TARGET_RUN_ID, TARGET_ITEMS, "completed")
    add_items(TARGET_RUN_ID, TARGET_ITEMS, offset=0)
    add_run(ACTIVE_RUN_ID, ACTIVE_ITEMS, "running", active=True)
    add_items(ACTIVE_RUN_ID, ACTIVE_ITEMS, active=True, offset=TARGET_ITEMS)
    for run_index in range(OTHER_RUNS):
        run_id = f"company-index-test-other-{run_index}"
        offset = TARGET_ITEMS + ACTIVE_ITEMS + run_index * OTHER_ITEMS
        add_run(run_id, OTHER_ITEMS, "completed")
        add_items(run_id, OTHER_ITEMS, offset=offset)

    with engine.begin() as connection:
        connection.execute(
            Company.__table__.insert(),
            {
                "id": company_id,
                "company_id": "company-run-index-test-company",
                "source_site": "manual",
                "source_company_id": "company-run-index-test-company",
                "name": "Company run index test company",
                "is_deleted": False,
                "created_at": timestamp,
                "updated_at": timestamp,
            },
        )
        connection.execute(CompanyEnrichmentRun.__table__.insert(), runs)
        connection.execute(CompanyEnrichmentRunItem.__table__.insert(), items)
        connection.execute(text("ANALYZE company_enrichment_run_items"))


def _nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from _nodes(child)


ITEM_SQL = text(
    "SELECT id, run_id, company_id, position, status, started_at, completed_at, created_at "
    "FROM company_enrichment_run_items "
    "WHERE run_id = :run_id ORDER BY position ASC, id ASC"
)
PAGE_SQL = text(
    "SELECT id, run_id, company_id, position, status, started_at, completed_at, created_at "
    "FROM company_enrichment_run_items "
    "WHERE run_id = :run_id ORDER BY position ASC, id ASC LIMIT 100 OFFSET 5000"
)
IDENTITY_SQL = text(
    "SELECT company_id FROM company_enrichment_run_items "
    "WHERE run_id = :run_id AND status = 'running' "
    "ORDER BY started_at DESC, position DESC, id DESC LIMIT 1"
)


def _explain(connection, statement, params, *, force_index=False):
    if force_index:
        # The fixture is intentionally small enough for PostgreSQL to choose a
        # sequential scan when the cache is warm. Disable that alternative only
        # while proving that each deployed index can satisfy its contract.
        connection.execute(text("SET LOCAL enable_seqscan = off"))
        connection.execute(text("SET LOCAL enable_bitmapscan = off"))
    return connection.execute(
        text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + statement.text),
        params,
    ).scalar_one()[0]


def _rows(connection, statement, params):
    return [tuple(row) for row in connection.execute(statement, params).all()]


def test_company_run_item_indexes_preserve_order_and_identity(
    company_run_item_index_engine,
):
    engine = company_run_item_index_engine
    with engine.connect() as connection:
        fresh_names = set(
            connection.execute(
                text(
                    "SELECT indexname FROM pg_indexes "
                    "WHERE schemaname = 'public' AND tablename = 'company_enrichment_run_items'"
                )
            ).scalars()
        )
    assert {RUN_POSITION_INDEX, RUNNING_IDENTITY_INDEX} <= fresh_names

    with engine.begin() as connection:
        connection.execute(text(f"DROP INDEX IF EXISTS {RUN_POSITION_INDEX}"))
        connection.execute(text(f"DROP INDEX IF EXISTS {RUNNING_IDENTITY_INDEX}"))
        connection.execute(text("ANALYZE company_enrichment_run_items"))
        baseline_rows = _rows(connection, ITEM_SQL, {"run_id": TARGET_RUN_ID})
        baseline_page = _rows(connection, PAGE_SQL, {"run_id": TARGET_RUN_ID})
        baseline_identity = _rows(connection, IDENTITY_SQL, {"run_id": ACTIVE_RUN_ID})
        baseline_plans = {
            "items": _explain(connection, ITEM_SQL, {"run_id": TARGET_RUN_ID}),
            "page": _explain(connection, PAGE_SQL, {"run_id": TARGET_RUN_ID}),
            "identity": _explain(connection, IDENTITY_SQL, {"run_id": ACTIVE_RUN_ID}),
        }

    assert len(baseline_rows) == TARGET_ITEMS
    assert len(baseline_page) == 100
    assert baseline_identity
    assert not any(
        node.get("Index Name") in {RUN_POSITION_INDEX, RUNNING_IDENTITY_INDEX}
        for plan in baseline_plans.values()
        for node in _nodes(plan["Plan"])
    )

    ensure_schema_indexes(engine)
    ensure_schema_indexes(engine)

    with engine.begin() as connection:
        connection.execute(text("ANALYZE company_enrichment_run_items"))
        indexed_rows = _rows(connection, ITEM_SQL, {"run_id": TARGET_RUN_ID})
        indexed_page = _rows(connection, PAGE_SQL, {"run_id": TARGET_RUN_ID})
        indexed_identity = _rows(connection, IDENTITY_SQL, {"run_id": ACTIVE_RUN_ID})
        indexed_plans = {
            "items": _explain(
                connection,
                ITEM_SQL,
                {"run_id": TARGET_RUN_ID},
                force_index=True,
            ),
            "page": _explain(
                connection,
                PAGE_SQL,
                {"run_id": TARGET_RUN_ID},
                force_index=True,
            ),
            "identity": _explain(
                connection,
                IDENTITY_SQL,
                {"run_id": ACTIVE_RUN_ID},
                force_index=True,
            ),
        }
        indexes = connection.execute(
            text(
                "SELECT indexname, indexdef FROM pg_indexes "
                "WHERE schemaname = 'public' AND tablename = 'company_enrichment_run_items' "
                "AND indexname IN (:run_position, :identity) ORDER BY indexname"
            ),
            {"run_position": RUN_POSITION_INDEX, "identity": RUNNING_IDENTITY_INDEX},
        ).mappings().all()

    assert indexed_rows == baseline_rows
    assert indexed_page == baseline_page
    assert indexed_identity == baseline_identity
    assert any(
        node.get("Index Name") == RUN_POSITION_INDEX
        for node in _nodes(indexed_plans["items"]["Plan"])
    ), json.dumps(indexed_plans["items"], default=str)
    assert any(
        node.get("Index Name") == RUN_POSITION_INDEX
        for node in _nodes(indexed_plans["page"]["Plan"])
    ), json.dumps(indexed_plans["page"], default=str)
    assert any(
        node.get("Index Name") == RUNNING_IDENTITY_INDEX
        for node in _nodes(indexed_plans["identity"]["Plan"])
    ), json.dumps(indexed_plans["identity"], default=str)
    assert len(indexes) == 2
    definitions = {row["indexname"]: row["indexdef"] for row in indexes}
    assert "run_id" in definitions[RUN_POSITION_INDEX]
    assert "position" in definitions[RUN_POSITION_INDEX]
    assert "company_id" in definitions[RUN_POSITION_INDEX]
    assert "started_at DESC" in definitions[RUNNING_IDENTITY_INDEX]
    assert "status" in definitions[RUNNING_IDENTITY_INDEX]
    assert "running" in definitions[RUNNING_IDENTITY_INDEX]
