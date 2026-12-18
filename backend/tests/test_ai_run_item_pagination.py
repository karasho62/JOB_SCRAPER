"""Public PostgreSQL run-item pages retain legacy membership and bounded reads."""

import os
from uuid import UUID

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker
from sqlalchemy.exc import InvalidRequestError

from app.api.ai import router
from app.database import Base, get_db
from app.models import Company, EnrichmentRun, EnrichmentRunItem, Job
from app.services.enrichment_run_service import EnrichmentRunService
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


def seed_history(db, size=5000):
    company = Company(company_id="paged-history-company", name="Paged history Company")
    db.add(company)
    db.flush()
    identities = [UUID(int=10000 + index) for index in range(size + 4)]
    db.add_all(
        [
            Job(
                id=identity,
                job_id=f"history-{index}",
                company_id=company.id,
                title=f"History job {index}",
                description="Owned read fixture",
            )
            for index, identity in enumerate(identities)
        ]
    )
    db.flush()
    run = EnrichmentRun(
        id="owned-paged-run",
        source_type="manual",
        status="completed_with_failures",
        job_ids=list(map(str, identities)),
        total_items=len(identities),
        pending_items=0,
        failed_items=size,
        excluded_items=3,
        completed_items=1,
    )
    empty = EnrichmentRun(
        id="owned-empty-run",
        source_type="manual",
        status="completed",
        job_ids=[],
        total_items=0,
        pending_items=0,
    )
    db.add_all([run, empty])
    db.flush()
    db.add_all(
        [
            EnrichmentRunItem(
                id=f"item-{index:06d}",
                run_id=run.id,
                job_id=identity,
                position=index // 2,
                status="failed"
                if index < size
                else "excluded"
                if index < size + 3
                else "completed",
                attempt_count=2 if index < size else 0,
                error_message="Owned historical provider failure"
                if index < size
                else None,
            )
            for index, identity in enumerate(identities)
        ]
    )
    db.commit()
    return run.id


@pytest.fixture(scope="module")
def database():
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(url).database or "").endswith("_test"):
        pytest.fail("Run item pagination requires a dedicated *_test database")
    engine = create_engine(url)
    bootstrap_database(db_engine=engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        with factory() as db:
            seed_history(db)
        yield factory
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture
def client(database):
    app = FastAPI()
    app.include_router(router)

    def session():
        with database() as db:
            yield db

    app.dependency_overrides[get_db] = session
    with TestClient(app) as http:
        yield http


def test_page_bounds_materialization_and_transport_without_changing_legacy(
    client, database
):
    path = "/api/ai/runs/owned-paged-run/items"
    legacy = client.get(path, params={"status": "failed"})
    assert legacy.status_code == 200
    assert set(legacy.json()) == {"items"}
    assert len(legacy.json()["items"]) == 5000
    statements, loaded = [], []

    def sql(_connection, _cursor, statement, *_args):
        statements.append(statement)

    def materialized(_session, instance):
        if isinstance(instance, EnrichmentRunItem):
            loaded.append(instance.id)

    engine = database.kw["bind"]
    event.listen(engine, "before_cursor_execute", sql)
    event.listen(database.class_, "loaded_as_persistent", materialized)
    try:
        response = client.get(
            path, params={"status": "failed", "page": 2, "page_size": 50}
        )
    finally:
        event.remove(engine, "before_cursor_execute", sql)
        event.remove(database.class_, "loaded_as_persistent", materialized)
    assert response.status_code == 200
    payload = response.json()
    assert len(payload["items"]) == 50
    assert payload["items"] == legacy.json()["items"][50:100]
    assert {
        key: payload[key] for key in ("total", "page", "page_size", "total_pages")
    } == {
        "total": 5000,
        "page": 2,
        "page_size": 50,
        "total_pages": 100,
    }
    assert len(statements) == 1
    assert len(loaded) == 50
    assert len(response.content) < len(legacy.content) / 50
    print(
        {
            "legacy_rows": 5000,
            "paged_rows": len(loaded),
            "legacy_bytes": len(legacy.content),
            "page_bytes": len(response.content),
            "page_statements": len(statements),
        }
    )


@pytest.mark.parametrize(
    "status,total",
    [("failed", 5000), ("excluded", 3), ("completed", 1), ("unknown", 0)],
)
def test_pages_concatenate_exact_legacy_outcome_order(client, status, total):
    path = "/api/ai/runs/owned-paged-run/items"
    legacy = client.get(path, params={"status": status}).json()["items"]
    page_size = 100 if total > 100 else 2
    pages = [
        client.get(
            path, params={"status": status, "page": page, "page_size": page_size}
        ).json()
        for page in range(1, max(1, (total + page_size - 1) // page_size) + 1)
    ]
    assert all(result["total"] == total for result in pages)
    assert [item for result in pages for item in result["items"]] == legacy


@pytest.mark.parametrize(
    "run_id,total", [("owned-paged-run", 5004), ("owned-empty-run", 0)]
)
def test_out_of_range_and_empty_remain_existing_runs(client, run_id, total):
    response = client.get(f"/api/ai/runs/{run_id}/items?page=99999&page_size=50")
    assert response.status_code == 200
    assert response.json() == {
        "items": [],
        "total": total,
        "page": 99999,
        "page_size": 50,
        "total_pages": (total + 49) // 50,
    }


def test_missing_run_is_not_a_successful_empty_page(client):
    response = client.get("/api/ai/runs/missing/items?page=1")
    assert response.status_code == 404
    assert response.json() == {"detail": "Run not found"}


@pytest.mark.parametrize(
    "query",
    ["page=0", "page=-1", "page=bad", "page=1&page_size=0", "page=1&page_size=101"],
)
def test_invalid_page_parameters_retain_validation(client, query):
    assert client.get(f"/api/ai/runs/owned-paged-run/items?{query}").status_code == 422


def test_pages_do_not_mutate_full_persisted_state(client, database):
    from tests.e2e.job_detail_evidence_smoke_api import evidence_snapshot

    extra = (
        "company_enrichment_runs",
        "company_enrichment_run_items",
        "app_runtime_settings",
    )
    with database() as db:
        before = evidence_snapshot(db, extra)
    assert len(before) == 19
    for page in (1, 2, 100, 101):
        assert (
            client.get(
                f"/api/ai/runs/owned-paged-run/items?page={page}&page_size=50"
            ).status_code
            == 200
        )
    with database() as db:
        assert evidence_snapshot(db, extra) == before


@pytest.mark.parametrize("path", ["/api/ai/runs?limit=20", "/api/ai/runs/owned-paged-run"])
def test_metadata_reads_omit_only_membership_without_loading_json(client, database, path):
    legacy = client.get(path)
    assert legacy.status_code == 200
    separator = "&" if "?" in path else "?"
    explicit = client.get(f"{path}{separator}include_job_ids=true")
    assert explicit.json() == legacy.json()
    statements, loaded_membership = [], []

    def sql(_connection, _cursor, statement, *_args):
        statements.append(statement)

    def materialized(_session, instance):
        if isinstance(instance, EnrichmentRun):
            loaded_membership.append("job_ids" in instance.__dict__)

    engine = database.kw["bind"]
    event.listen(engine, "before_cursor_execute", sql)
    event.listen(database.class_, "loaded_as_persistent", materialized)
    try:
        compact = client.get(f"{path}{separator}include_job_ids=false")
    finally:
        event.remove(engine, "before_cursor_execute", sql)
        event.remove(database.class_, "loaded_as_persistent", materialized)
    assert compact.status_code == 200
    print({"path": path, "legacy_bytes": len(legacy.content), "requested_compact_bytes": len(compact.content),
           "compact_statements": len(statements), "membership_materialized": loaded_membership})
    originals = legacy.json().get("runs", [legacy.json()])
    projections = compact.json().get("runs", [compact.json()])
    assert projections == [{k: v for k, v in run.items() if k != "job_ids"} for run in originals]
    assert any(len(run["job_ids"]) == 5004 for run in originals)
    assert loaded_membership and not any(loaded_membership)
    assert not any("enrichment_runs.job_ids" in statement for statement in statements)
    # Exactly one run read plus the existing failure/exclusion metadata reads;
    # accidental per-run deferred reads must not add SQL to this fixture.
    assert len(statements) == 4
    assert len(compact.content) < len(legacy.content) / 50
    print({"path": path, "membership_ids": 5004, "legacy_bytes": len(legacy.content),
           "compact_bytes": len(compact.content), "compact_statements": len(statements),
           "membership_materialized": loaded_membership})


@pytest.mark.parametrize("method", ["get_run", "list_runs"])
def test_default_service_read_restores_membership_after_compact(database, method):
    with database() as db:
        service = EnrichmentRunService(db)

        def read(**options):
            if method == "get_run":
                return service.get_run("owned-paged-run", **options)
            return next(run for run in service.list_runs(**options) if run.id == "owned-paged-run")

        compact = read(include_job_ids=False)
        assert "job_ids" not in compact.__dict__
        with pytest.raises(InvalidRequestError, match="raiseload"):
            _ = compact.job_ids
        full = read()
        assert full is compact
        assert len(full.job_ids) == 5004
        assert service.get_run("missing", include_job_ids=False) is None


@pytest.mark.parametrize("status", ["waiting", "pending", "running", "stopping",
                                    "completed", "completed_with_failures",
                                    "completed_with_exclusions", "failed", "cancelled"])
def test_compact_metadata_preserves_lifecycle_and_filter_contract(client, database, status):
    with database() as db:
        run = db.get(EnrichmentRun, "owned-paged-run")
        previous = run.status
        run.status = status
        db.commit()
    try:
        params = {"status": status, "source_type": "manual", "limit": 20}
        legacy = client.get("/api/ai/runs", params=params).json()["runs"]
        compact = client.get("/api/ai/runs", params={**params, "include_job_ids": False}).json()["runs"]
        assert compact == [{k: v for k, v in run.items() if k != "job_ids"} for run in legacy]
        limited = client.get("/api/ai/runs", params={**params, "limit": 1, "include_job_ids": False}).json()["runs"]
        assert limited == compact[:1]
        detail = client.get("/api/ai/runs/owned-paged-run?include_job_ids=false").json()
        assert detail == next(run for run in compact if run["id"] == "owned-paged-run")
        assert detail["status"] == status
        assert detail["failed_items"] == 5000
        assert detail["excluded_items"] == 3
        assert client.get("/api/ai/runs?source_type=not-a-source&include_job_ids=false").json() == {"runs": []}
    finally:
        with database() as db:
            db.get(EnrichmentRun, "owned-paged-run").status = previous
            db.commit()


def test_compact_empty_missing_invalid_and_monitor_contract(client):
    empty = client.get("/api/ai/runs/owned-empty-run").json()
    assert empty["job_ids"] == []
    assert client.get("/api/ai/runs/owned-empty-run?include_job_ids=false").json() == {
        k: v for k, v in empty.items() if k != "job_ids"
    }
    missing = client.get("/api/ai/runs/missing?include_job_ids=false")
    assert missing.status_code == 404
    assert missing.json() == {"detail": "Run not found"}
    for path in ("/api/ai/runs", "/api/ai/runs/owned-paged-run"):
        assert client.get(f"{path}?include_job_ids=invalid").status_code == 422
    monitor = client.get("/api/ai/runs?monitor=true").json()
    assert all("job_ids" not in run for run in monitor["runs"])
    for flag in ("true", "false"):
        assert client.get(f"/api/ai/runs?monitor=true&include_job_ids={flag}").json() == monitor


def test_compact_metadata_reads_preserve_full_persisted_state(client, database):
    from tests.e2e.job_detail_evidence_smoke_api import evidence_snapshot

    extra = ("company_enrichment_runs", "company_enrichment_run_items", "app_runtime_settings")
    with database() as db:
        before = evidence_snapshot(db, extra)
    assert len(before) == 19
    for path in ("/api/ai/runs?include_job_ids=false", "/api/ai/runs/owned-paged-run?include_job_ids=false",
                 "/api/ai/runs/owned-empty-run?include_job_ids=false"):
        assert client.get(path).status_code == 200
    with database() as db:
        assert evidence_snapshot(db, extra) == before
