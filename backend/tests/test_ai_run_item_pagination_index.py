"""Measured PostgreSQL coverage for the AI run-item page index."""

from datetime import datetime
import os
from uuid import UUID

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api.ai import router
from app.database import Base, get_db
from app.models import Company, EnrichmentRun, EnrichmentRunItem, Job
from tests.db_test_helpers import bootstrap_database, ensure_schema_indexes
from tests.test_salary_search_ranges import snapshot

pytestmark = pytest.mark.integration


INDEX_NAME = "ix_enrichment_run_items_run_status_position"
TARGET_RUN_ID = "ai-page-index-target"
TARGET_SIZE = 20_000
FAILED_COUNT = 250
OTHER_RUN_SIZE = 2_000


@pytest.fixture(scope="module")
def page_index_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("AI run-item index tests require JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("AI run-item index tests require a dedicated *_test database")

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
    company_id = UUID(int=92_000_000)
    jobs = []
    items = []
    runs = []
    for run_index, size in enumerate((TARGET_SIZE, OTHER_RUN_SIZE, OTHER_RUN_SIZE)):
        run_id = TARGET_RUN_ID if run_index == 0 else f"ai-page-index-other-{run_index}"
        # Keep the target page fixed. With no failures outside this one run,
        # the planner can scan the entire failed_job partial index (0016)
        # and sort it. Model prior outages in unrelated runs as well.
        failed = FAILED_COUNT if run_index == 0 else size // 2
        identities = []
        for position in range(size):
            identity = UUID(int=93_000_000 + run_index * 100_000 + position)
            identities.append(str(identity))
            jobs.append(
                {
                    "id": identity,
                    "job_id": f"ai-page-index-job-{run_index}-{position}",
                    "source_site": "jobsdb",
                    "source_job_id": f"ai-page-index-job-{run_index}-{position}",
                    "company_id": company_id,
                    "title": "AI run-item page index fixture",
                    "description": "AI run-item page index fixture",
                    "is_deleted": False,
                    "created_at": timestamp,
                    "updated_at": timestamp,
                }
            )
            status = "failed" if position < failed else "completed"
            items.append(
                {
                    "id": f"ai-page-index-item-{run_index}-{position}",
                    "run_id": run_id,
                    "job_id": identity,
                    "position": position,
                    "status": status,
                    "error_message": "fixture failure" if status == "failed" else None,
                    "attempt_count": 1,
                    "created_at": timestamp,
                }
            )
        runs.append(
            {
                "id": run_id,
                "source_type": "manual",
                "status": "completed_with_failures",
                "job_ids": identities,
                "total_items": size,
                "pending_items": 0,
                "completed_items": size - failed,
                "failed_items": failed,
                "cancelled_items": 0,
                "excluded_items": 0,
                "created_at": timestamp,
                "completed_at": datetime(2026, 1, 2),
            }
        )
    runs.append(
        {
            "id": "ai-page-index-empty",
            "source_type": "manual",
            "status": "completed",
            "job_ids": [],
            "total_items": 0,
            "pending_items": 0,
            "completed_items": 0,
            "failed_items": 0,
            "cancelled_items": 0,
            "excluded_items": 0,
            "created_at": timestamp,
            "completed_at": datetime(2026, 1, 2),
        }
    )

    with engine.begin() as connection:
        connection.execute(
            Company.__table__.insert(),
            {
                "id": company_id,
                "company_id": "ai-page-index-company",
                "source_site": "jobsdb",
                "source_company_id": "ai-page-index-company",
                "name": "AI page index company",
                "created_at": timestamp,
                "updated_at": timestamp,
            },
        )
        for start in range(0, len(jobs), 2_000):
            connection.execute(Job.__table__.insert(), jobs[start : start + 2_000])
        connection.execute(EnrichmentRun.__table__.insert(), runs)
        for start in range(0, len(items), 2_000):
            connection.execute(
                EnrichmentRunItem.__table__.insert(), items[start : start + 2_000]
            )
        connection.execute(text("ANALYZE enrichment_run_items"))


def _nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from _nodes(child)


def _page_plan(engine):
    statement = text(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
        "SELECT * FROM enrichment_run_items "
        "WHERE run_id = :run_id AND status = :status "
        "ORDER BY position ASC, id ASC OFFSET 50 LIMIT 50"
    )
    with engine.connect() as connection:
        return connection.execute(
            statement, {"run_id": TARGET_RUN_ID, "status": "failed"}
        ).scalar_one()[0]["Plan"]


@pytest.fixture()
def client(page_index_engine):
    factory = sessionmaker(bind=page_index_engine, expire_on_commit=False)
    app = FastAPI()
    app.include_router(router)

    def session():
        with factory() as db:
            yield db

    app.dependency_overrides[get_db] = session
    with TestClient(app) as http:
        yield http


def test_upgrade_is_idempotent_and_paged_reads_use_the_composite_index(
    page_index_engine, client
):
    engine = page_index_engine
    with engine.begin() as connection:
        connection.execute(text(f"DROP INDEX IF EXISTS {INDEX_NAME}"))
        connection.execute(text("ANALYZE enrichment_run_items"))
    baseline = _page_plan(engine)
    assert not any(node.get("Index Name") == INDEX_NAME for node in _nodes(baseline))

    ensure_schema_indexes(engine)
    ensure_schema_indexes(engine)
    with engine.begin() as connection:
        connection.execute(text("ANALYZE enrichment_run_items"))
    indexed = _page_plan(engine)
    assert any(node.get("Index Name") == INDEX_NAME for node in _nodes(indexed))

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
    assert all(column in indexes[0]["indexdef"] for column in ("run_id", "status", "position", "id"))

    with sessionmaker(bind=engine)() as db:
        before = snapshot(db)
    legacy = client.get(
        f"/api/ai/runs/{TARGET_RUN_ID}/items", params={"status": "failed"}
    )
    paged = client.get(
        f"/api/ai/runs/{TARGET_RUN_ID}/items",
        params={"status": "failed", "page": 2, "page_size": 50},
    )
    empty = client.get(
        "/api/ai/runs/ai-page-index-empty/items",
        params={"status": "failed", "page": 1, "page_size": 50},
    )
    missing = client.get(
        "/api/ai/runs/ai-page-index-missing/items",
        params={"status": "failed", "page": 1, "page_size": 50},
    )
    assert legacy.status_code == paged.status_code == empty.status_code == 200
    assert missing.status_code == 404
    assert len(legacy.json()["items"]) == FAILED_COUNT
    assert paged.json()["total"] == FAILED_COUNT
    assert paged.json()["page"] == 2
    assert paged.json()["page_size"] == 50
    assert paged.json()["total_pages"] == 5
    assert [item["position"] for item in paged.json()["items"]] == list(range(50, 100))
    assert empty.json() == {
        "items": [], "total": 0, "page": 1, "page_size": 50, "total_pages": 0
    }
    with sessionmaker(bind=engine)() as db:
        assert snapshot(db) == before
