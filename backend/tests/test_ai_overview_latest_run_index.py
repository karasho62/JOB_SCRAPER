"""Measured PostgreSQL coverage for the AI overview latest-run index."""

from datetime import datetime, timedelta
import hashlib
import json
import os

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from app.database import Base
from app.models import EnrichmentRun
from tests.db_test_helpers import bootstrap_database, ensure_schema_indexes

pytestmark = pytest.mark.integration


INDEX_NAME = "ix_enrichment_runs_terminal_completed"
RUN_COUNT = 90_000
TERMINAL_STATUSES = ("completed", "completed_with_failures", "completed_with_exclusions")


@pytest.fixture(scope="module")
def overview_latest_run_index_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("AI overview index tests require a dedicated *_test database")

    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        _seed(engine)
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def _seed(engine):
    start = datetime(2024, 1, 1)
    rows = []
    for index in range(RUN_COUNT):
        terminal = index % 5 != 0
        status = TERMINAL_STATUSES[index % len(TERMINAL_STATUSES)] if terminal else "running"
        completed_at = start + timedelta(seconds=index) if terminal else None
        rows.append(
            {
                "id": f"overview-index-run-{index:06d}",
                "source_type": "manual",
                "status": status,
                "job_ids": [],
                "total_items": 0,
                "pending_items": 0,
                "completed_items": 0,
                "failed_items": 0,
                "cancelled_items": 0,
                "excluded_items": 0,
                "completed_at": completed_at,
                "created_at": start + timedelta(seconds=index),
            }
        )
    # Exercise the existing created_at/id tie-break after the index is used.
    tie_time = start + timedelta(days=30)
    rows.extend(
        {
            "id": f"overview-index-tie-{suffix}",
            "source_type": "manual",
            "status": status,
            "job_ids": [],
            "total_items": 0,
            "pending_items": 0,
            "completed_items": 0,
            "failed_items": 0,
            "cancelled_items": 0,
            "excluded_items": 0,
            "completed_at": tie_time,
            "created_at": tie_time,
        }
        for suffix, status in (
            ("a", "completed"),
            ("b", "completed_with_failures"),
            ("c", "completed_with_exclusions"),
        )
    )
    with engine.begin() as connection:
        connection.execute(EnrichmentRun.__table__.insert(), rows)
        connection.execute(text("ANALYZE enrichment_runs"))


def _snapshot(engine):
    with engine.connect() as connection:
        rows = connection.execute(
            text(
                "SELECT id, status, completed_at, created_at "
                "FROM enrichment_runs ORDER BY id"
            )
        ).mappings().all()
    encoded = json.dumps(
        [
            {
                key: (value.isoformat() if hasattr(value, "isoformat") else value)
                for key, value in row.items()
            }
            for row in rows
        ],
        sort_keys=True,
    ).encode()
    return len(rows), hashlib.sha256(encoded).hexdigest()


def _plan_nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from _plan_nodes(child)


def _explain(connection):
    return connection.execute(
        text(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
            "SELECT id FROM enrichment_runs "
            "WHERE status IN ('completed', 'completed_with_failures', 'completed_with_exclusions') "
            "ORDER BY completed_at DESC, created_at DESC, id DESC LIMIT 1"
        )
    ).scalar_one()[0]


def _latest_id(engine):
    with engine.connect() as connection:
        return connection.execute(
            text(
                "SELECT id FROM enrichment_runs "
                "WHERE status IN ('completed', 'completed_with_failures', 'completed_with_exclusions') "
                "ORDER BY completed_at DESC, created_at DESC, id DESC LIMIT 1"
            )
        ).scalar_one()


def _plan_metrics(plan):
    root = plan["Plan"]
    index_nodes = [
        node for node in _plan_nodes(root) if node.get("Index Name") == INDEX_NAME
    ]
    return {
        "actual_total_ms": root.get("Actual Total Time"),
        "shared_hit_blocks": root.get("Shared Hit Blocks", 0),
        "shared_read_blocks": root.get("Shared Read Blocks", 0),
        "index_scan": index_nodes[0].get("Node Type") if index_nodes else None,
        "index_bytes": None,
    }


def test_latest_run_index_preserves_overview_selection_and_read_only_state(
    overview_latest_run_index_engine,
):
    engine = overview_latest_run_index_engine
    before = _snapshot(engine)
    assert _latest_id(engine) == "overview-index-tie-c"
    with engine.connect() as connection:
        assert INDEX_NAME in set(
            connection.execute(
                text(
                    "SELECT indexname FROM pg_indexes "
                    "WHERE schemaname = 'public' AND tablename = 'enrichment_runs'"
                )
            ).scalars()
        )

    with engine.begin() as connection:
        connection.execute(text(f"DROP INDEX IF EXISTS {INDEX_NAME}"))
        connection.execute(text("ANALYZE enrichment_runs"))
        baseline_plan = _explain(connection)
    assert not any(
        node.get("Index Name") == INDEX_NAME
        for node in _plan_nodes(baseline_plan["Plan"])
    )

    ensure_schema_indexes(engine)
    ensure_schema_indexes(engine)

    with engine.begin() as connection:
        connection.execute(text("ANALYZE enrichment_runs"))
        connection.execute(text("SET LOCAL enable_seqscan = off"))
        indexed_plan = _explain(connection)
        definition = connection.execute(
            text(
                "SELECT indexdef FROM pg_indexes "
                "WHERE schemaname = 'public' AND tablename = 'enrichment_runs' "
                "AND indexname = :index_name"
            ),
            {"index_name": INDEX_NAME},
        ).scalar_one()
        index_bytes = connection.execute(
            text("SELECT pg_relation_size(CAST(:index_name AS regclass))"),
            {"index_name": INDEX_NAME},
        ).scalar_one()

    assert any(
        node.get("Index Name") == INDEX_NAME
        for node in _plan_nodes(indexed_plan["Plan"])
    )
    assert "completed_at DESC" in definition
    assert "created_at DESC" in definition
    assert "id DESC" in definition
    assert "completed_with_exclusions" in definition
    assert _latest_id(engine) == "overview-index-tie-c"
    assert _snapshot(engine) == before
    indexed_metrics = _plan_metrics(indexed_plan)
    indexed_metrics["index_bytes"] = index_bytes
    print(json.dumps({"baseline": _plan_metrics(baseline_plan), "indexed": indexed_metrics}))
