"""Measured PostgreSQL coverage for Company Pending/Ready list indexes."""

from datetime import datetime, timedelta
import os
from uuid import UUID

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api.companies import router
from app.database import Base, get_db
from app.models import Company
from app.utils.company_descriptions import COMPANY_DESCRIPTION_WHITESPACE
from tests.db_test_helpers import bootstrap_database, ensure_schema_indexes
from tests.test_salary_search_ranges import snapshot

pytestmark = pytest.mark.integration


PENDING_INDEX = "ix_companies_pending_created"
READY_INDEX = "ix_companies_ready_created"
ROW_COUNT = 30_000
PAGE_SIZE = 25


@pytest.fixture(scope="module")
def company_index_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("Company list index tests require JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Company list index tests require a dedicated *_test database")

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
    rows = []
    for index in range(ROW_COUNT):
        ready = 15_000 <= index < 25_000
        deleted = index >= 25_000
        rows.append(
            {
                "id": UUID(int=10_000_000 + index),
                "company_id": f"company-list-index-{index}",
                "source_site": "jobsdb",
                "source_company_id": f"company-list-index-{index}",
                "name": f"Company list index {index}",
                "location": "Hong Kong",
                "ai_description": (
                    "saved description"
                    if ready or deleted
                    else COMPANY_DESCRIPTION_WHITESPACE
                ),
                "is_deleted": deleted,
                "created_at": timestamp + timedelta(seconds=index),
                "updated_at": timestamp + timedelta(seconds=index),
            }
        )
    with engine.begin() as connection:
        for start in range(0, len(rows), 2_000):
            connection.execute(Company.__table__.insert(), rows[start : start + 2_000])
        connection.execute(text("ANALYZE companies"))


def _nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from _nodes(child)


def _status_plan(engine, status: str, page: int):
    predicate = (
        "length(trim(coalesce(ai_description, ''), :chars)) <= 0"
        if status == "pending"
        else "length(trim(coalesce(ai_description, ''), :chars)) > 0"
    )
    statement = text(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
        "SELECT id, name, location FROM companies "
        "WHERE is_deleted IS FALSE AND "
        + predicate
        + " ORDER BY created_at DESC, id DESC OFFSET :offset LIMIT :page_size"
    )
    with engine.connect() as connection:
        return connection.execute(
            statement,
            {
                "chars": COMPANY_DESCRIPTION_WHITESPACE,
                "offset": (page - 1) * PAGE_SIZE,
                "page_size": PAGE_SIZE,
            },
        ).scalar_one()[0]["Plan"]


def _index_names(plan):
    return {
        node.get("Index Name")
        for node in _nodes(plan)
        if node.get("Index Name")
    }


@pytest.fixture()
def client(company_index_engine):
    factory = sessionmaker(bind=company_index_engine, expire_on_commit=False)
    app = FastAPI()
    app.include_router(router)

    def session():
        with factory() as db:
            yield db

    app.dependency_overrides[get_db] = session
    with TestClient(app) as http:
        yield http


def _payloads(client):
    requests = (
        {"status": "pending", "page": 1, "page_size": PAGE_SIZE, "projection": "lookup"},
        {"status": "pending", "page": 400, "page_size": PAGE_SIZE, "projection": "lookup"},
        {"status": "ready", "page": 1, "page_size": PAGE_SIZE, "projection": "lookup"},
        {"status": "all", "page": 1, "page_size": PAGE_SIZE, "projection": "lookup"},
        {"status": "ready", "page": 999, "page_size": PAGE_SIZE, "projection": "lookup"},
        {"status": "ready", "page": 1, "page_size": PAGE_SIZE, "projection": "full"},
    )
    responses = []
    for params in requests:
        response = client.get("/companies", params=params)
        assert response.status_code == 200, response.text
        responses.append(response.json())
    return responses


def test_status_indexes_preserve_api_results_and_database_snapshot(
    company_index_engine, client
):
    engine = company_index_engine
    before_payloads = _payloads(client)
    with sessionmaker(bind=engine)() as db:
        before_snapshot = snapshot(db)

    with engine.begin() as connection:
        connection.execute(text(f"DROP INDEX IF EXISTS {PENDING_INDEX}"))
        connection.execute(text(f"DROP INDEX IF EXISTS {READY_INDEX}"))
        connection.execute(text("ANALYZE companies"))
    assert PENDING_INDEX not in _index_names(_status_plan(engine, "pending", 1))
    assert READY_INDEX not in _index_names(_status_plan(engine, "ready", 1))

    ensure_schema_indexes(engine)
    ensure_schema_indexes(engine)
    with engine.begin() as connection:
        connection.execute(text("ANALYZE companies"))

    assert PENDING_INDEX in _index_names(_status_plan(engine, "pending", 1))
    assert PENDING_INDEX in _index_names(_status_plan(engine, "pending", 400))
    assert READY_INDEX in _index_names(_status_plan(engine, "ready", 1))
    assert READY_INDEX in _index_names(_status_plan(engine, "ready", 400))

    with engine.connect() as connection:
        indexes = connection.execute(
            text(
                "SELECT indexname, indexdef FROM pg_indexes "
                "WHERE schemaname = 'public' AND tablename = 'companies' "
                "AND indexname IN (:pending, :ready) ORDER BY indexname"
            ),
            {"pending": PENDING_INDEX, "ready": READY_INDEX},
        ).mappings().all()
    assert [row["indexname"] for row in indexes] == [PENDING_INDEX, READY_INDEX]
    assert all("created_at" in row["indexdef"] for row in indexes)
    assert all("created_at DESC" in row["indexdef"] for row in indexes)
    assert all("id DESC" in row["indexdef"] for row in indexes)
    assert all("is_deleted" in row["indexdef"] for row in indexes)
    assert all("ai_description" in row["indexdef"] for row in indexes)

    after_payloads = _payloads(client)
    assert after_payloads == before_payloads
    with sessionmaker(bind=engine)() as db:
        assert snapshot(db) == before_snapshot

    pending = after_payloads[0]
    ready = after_payloads[2]
    all_companies = after_payloads[3]
    full_ready = after_payloads[5]
    assert pending["total"] == 15_000
    assert ready["total"] == 10_000
    assert all_companies["total"] == 25_000
    assert all_companies["items"][0]["name"] == "Company list index 14999"
    assert all_companies["items"][-1]["name"] == "Company list index 14975"
    assert full_ready["items"][0]["ai_description"] == "saved description"
