"""Company run metadata/current identity at actual PostgreSQL handoffs."""
from datetime import datetime, timedelta
import os
from types import SimpleNamespace
from uuid import UUID

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event, update
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api import companies as companies_api
from app.database import Base, get_db
from app.models import Company, CompanyEnrichmentRun, CompanyEnrichmentRunItem
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from tests.db_test_helpers import bootstrap_database
from tests.test_salary_search_ranges import snapshot

TIME = datetime(2026, 10, 10, 10)
ALPHA, BETA = UUID(int=1), UUID(int=2)


@pytest.fixture
def company_snapshot_database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Company snapshot tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield sessionmaker(bind=engine, expire_on_commit=False)
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def seed(factory, status="running", *, items=True, identity="company-current", created_at=TIME):
    with factory() as db:
        for company_id, name in ((ALPHA, "Company Alpha"), (BETA, "Company Beta")):
            if db.get(Company, company_id) is None:
                db.add(Company(id=company_id, company_id=str(company_id), source_site="manual",
                               source_company_id=str(company_id), name=name,
                               ai_description="Retained description", ai_description_updated_at=TIME))
        run = CompanyEnrichmentRun(id=identity, status=status, total_items=2, pending_items=1,
                                   completed_items=0, failed_items=0, mode="regenerate_existing",
                                   requested_limit=10000, web_search_enabled=True, created_at=created_at,
                                   current_company_name="Company Alpha")
        db.add(run)
        db.flush()
        if items:
            db.add_all([
                CompanyEnrichmentRunItem(id=identity + "-alpha", run_id=identity, company_id=ALPHA,
                                         position=0, status="running", started_at=TIME),
                CompanyEnrichmentRunItem(id=identity + "-beta", run_id=identity, company_id=BETA,
                                         position=1, status="pending"),
            ])
        db.commit()


def client(factory):
    app = FastAPI()
    app.include_router(companies_api.router, prefix="/api")

    def session():
        with factory() as db:
            yield db

    app.dependency_overrides[get_db] = session
    return TestClient(app)


@pytest.mark.integration
@pytest.mark.parametrize("route", ["current", "company-current"])
@pytest.mark.parametrize("completion", [False, True])
def test_concurrent_commit_keeps_current_name_id_and_counts_in_one_snapshot(
    company_snapshot_database, route, completion
):
    seed(company_snapshot_database)
    engine = company_snapshot_database.kw["bind"]
    commits = []

    def transition(_conn, _cursor, statement, _params, _context, _many):
        if commits or not statement.lstrip().startswith(("SELECT", "WITH")) or "company_enrichment_runs" not in statement:
            return
        commits.append(True)
        with engine.begin() as writer:
            writer.execute(update(CompanyEnrichmentRunItem).where(
                CompanyEnrichmentRunItem.id == "company-current-alpha").values(status="completed", completed_at=TIME + timedelta(hours=1)))
            writer.execute(update(CompanyEnrichmentRunItem).where(
                CompanyEnrichmentRunItem.id == "company-current-beta").values(
                    status="completed" if completion else "running", started_at=TIME + timedelta(hours=1),
                    completed_at=TIME + timedelta(hours=2) if completion else None))
            writer.execute(update(CompanyEnrichmentRun).where(CompanyEnrichmentRun.id == "company-current").values(
                status="completed" if completion else "running", pending_items=0,
                completed_items=2 if completion else 1, current_company_name=None if completion else "Company Beta",
                completed_at=TIME + timedelta(hours=2) if completion else None))

    with client(company_snapshot_database) as http:
        event.listen(engine, "after_cursor_execute", transition)
        try:
            response = http.get(f"/api/companies/enrichment-runs/{route}")
        finally:
            event.remove(engine, "after_cursor_execute", transition)
        assert response.status_code == 200, response.text
        assert commits == [True]
        before = response.json()
        assert (before["status"], before["current_company_id"], before["current_company_name"],
                before["pending_items"], before["completed_items"]) == (
                    "running", str(ALPHA), "Company Alpha", 1, 0)
        after = http.get(f"/api/companies/enrichment-runs/{route}").json()
        assert (after["status"], after["current_company_id"], after["current_company_name"],
                after["pending_items"], after["completed_items"]) == (
                    "completed" if completion else "running", None if completion else str(BETA),
                    None if completion else "Company Beta", 0, 2 if completion else 1)


@pytest.mark.integration
@pytest.mark.parametrize("route", ["current", "company-current"])
@pytest.mark.parametrize("status", ["pending", "running", "completed", "completed_with_failures", "failed", "waiting", "unknown"])
def test_status_no_running_item_one_select_and_nonmutation(company_snapshot_database, route, status):
    seed(company_snapshot_database, status, items=False)
    with company_snapshot_database() as db:
        before = snapshot(db)
    engine = company_snapshot_database.kw["bind"]
    statements = []

    def capture(_conn, _cursor, statement, _params, _context, _many):
        if statement.lstrip().startswith(("SELECT", "WITH")):
            statements.append(statement)

    with client(company_snapshot_database) as http:
        event.listen(engine, "before_cursor_execute", capture)
        try:
            response = http.get(f"/api/companies/enrichment-runs/{route}")
        finally:
            event.remove(engine, "before_cursor_execute", capture)
    assert response.status_code == 200
    if route == "current" and status in ("waiting", "unknown"):
        assert response.json() is None
    else:
        payload = response.json()
        assert payload["status"] == status
        assert payload["current_company_id"] is payload["current_company_name"] is None
        assert payload["requested_limit"] == 10000 and payload["web_search_enabled"]
        assert payload["mode"] == "regenerate_existing"
    assert len(statements) == 1
    with company_snapshot_database() as db:
        assert snapshot(db) == before


@pytest.mark.integration
def test_current_selection_and_running_item_ties_keep_default_service_shapes(company_snapshot_database):
    seed(company_snapshot_database, identity="active-a")
    seed(company_snapshot_database, identity="active-b")
    seed(company_snapshot_database, "pending", identity="active-newer", created_at=TIME + timedelta(hours=1))
    with company_snapshot_database() as db:
        db.execute(update(CompanyEnrichmentRunItem).where(CompanyEnrichmentRunItem.id == "active-newer-beta").values(status="running", started_at=TIME))
        db.execute(update(CompanyEnrichmentRun).where(CompanyEnrichmentRun.id == "active-newer").values(current_company_name="Company Beta"))
        db.commit()
        before = snapshot(db)
        service = CompanyEnrichmentRunService(db)
        selected = service.get_current_run()
        assert isinstance(selected, CompanyEnrichmentRun) and selected.id == "active-newer"
        assert service.get_run(selected.id) is selected
    with client(company_snapshot_database) as http:
        result = http.get("/api/companies/enrichment-runs/current").json()
        assert result["id"] == "active-newer" and result["current_company_id"] == str(BETA)
        with company_snapshot_database() as db:
            assert snapshot(db) == before
            db.execute(update(CompanyEnrichmentRun).values(status="completed", completed_at=TIME))
            db.commit()
        assert http.get("/api/companies/enrichment-runs/current").json()["id"] == "active-newer"
    # Reads above do not alter the seeded state; only the explicit terminal update does.
    assert set(before) == set(Base.metadata.tables)


@pytest.mark.integration
@pytest.mark.parametrize("route, code, payload", [("current", 200, None), ("missing", 404, {"detail": "Run not found"})])
def test_empty_current_and_missing_exact(company_snapshot_database, route, code, payload):
    with client(company_snapshot_database) as http:
        response = http.get(f"/api/companies/enrichment-runs/{route}")
    assert response.status_code == code and response.json() == payload


def test_legacy_serializer_without_db_retains_existing_name_fallback():
    run = SimpleNamespace(id="legacy", status="running", total_items=1, pending_items=0,
                          completed_items=0, failed_items=0, mode="generate_missing", requested_limit=1,
                          web_search_enabled=False, started_at=None, completed_at=None,
                          current_company_name="Legacy name", error_message=None, created_at=TIME)
    result = companies_api._serialize_run(run)
    assert result["current_company_id"] is None and result["current_company_name"] == "Legacy name"


@pytest.mark.integration
@pytest.mark.parametrize("status, active", [("RUNNING", True), ("PENDING", True), (" Running ", False)])
def test_exact_read_preserves_legacy_label_case_without_trimming(company_snapshot_database, status, active):
    seed(company_snapshot_database, status)
    with client(company_snapshot_database) as http:
        result = http.get("/api/companies/enrichment-runs/company-current").json()
    assert result["status"] == status
    assert (result["current_company_id"], result["current_company_name"]) == (
        (str(ALPHA), "Company Alpha") if active else (None, None))


@pytest.mark.integration
def test_same_session_identity_map_is_preserved_without_forced_metadata_refresh(company_snapshot_database):
    seed(company_snapshot_database)
    with company_snapshot_database() as db:
        service = CompanyEnrichmentRunService(db)
        loaded = service.get_run("company-current")
        with company_snapshot_database.kw["bind"].begin() as writer:
            writer.execute(update(CompanyEnrichmentRun).where(CompanyEnrichmentRun.id == loaded.id).values(
                current_company_name="Company Beta", completed_items=1))
            writer.execute(update(CompanyEnrichmentRunItem).where(CompanyEnrichmentRunItem.id == "company-current-alpha").values(status="completed"))
            writer.execute(update(CompanyEnrichmentRunItem).where(CompanyEnrichmentRunItem.id == "company-current-beta").values(status="running", started_at=TIME))
        observed, identity = service.get_run_with_company_identity(loaded.id)
        assert observed is loaded and observed.current_company_name == "Company Alpha"
        assert identity == BETA
    with client(company_snapshot_database) as http:
        fresh = http.get("/api/companies/enrichment-runs/company-current").json()
        assert (fresh["current_company_name"], fresh["current_company_id"]) == ("Company Beta", str(BETA))


@pytest.mark.integration
def test_terminal_recency_and_final_item_id_tie(company_snapshot_database):
    seed(company_snapshot_database)
    with company_snapshot_database() as db:
        db.add(CompanyEnrichmentRunItem(id="zz-item", run_id="company-current", company_id=BETA,
                                       position=0, status="running", started_at=TIME))
        db.execute(update(CompanyEnrichmentRun).where(CompanyEnrichmentRun.id == "company-current").values(current_company_name="Company Beta"))
        db.commit()
        before = snapshot(db)
    with client(company_snapshot_database) as http:
        assert http.get("/api/companies/enrichment-runs/company-current").json()["current_company_id"] == str(BETA)
    with company_snapshot_database() as db:
        assert snapshot(db) == before
        db.execute(update(CompanyEnrichmentRun).values(status="completed", completed_at=TIME + timedelta(hours=2)))
        db.commit()
    seed(company_snapshot_database, "completed", identity="new-created", created_at=TIME + timedelta(hours=1))
    with company_snapshot_database() as db:
        db.execute(update(CompanyEnrichmentRun).where(CompanyEnrichmentRun.id == "new-created").values(completed_at=TIME + timedelta(hours=1)))
        db.commit()
    with client(company_snapshot_database) as http:
        assert http.get("/api/companies/enrichment-runs/current").json()["id"] == "company-current"
