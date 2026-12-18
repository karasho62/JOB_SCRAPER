"""Actual PG/HTTP exclusion summaries preserve full defaults and source facts."""

from copy import deepcopy
from datetime import datetime
from hashlib import sha256
import json
import os
from uuid import UUID

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api.ai import router
from app.database import Base, get_db
from app.models import Company, EnrichmentRun, EnrichmentRunItem, Job
from app.models.source_job_attributes import (
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from tests.db_test_helpers import bootstrap_database
from app.services.enrichment_run_service import EnrichmentRunService

pytestmark = pytest.mark.integration

RUN_ID = "owned-exclusion-run"
READS = [
    "/api/ai/runs?include_job_ids=false",
    f"/api/ai/runs/{RUN_ID}?include_job_ids=false",
    "/api/ai/runs?monitor=true",
    "/api/ai/overview",
]


def seed_exclusions(db, size):
    company = Company(company_id="exclusion-company", name="Exclusion Company 中文")
    db.add(company)
    db.flush()
    variants = ["", " \t", "\u2003"]
    identities = [UUID(int=10000 + index) for index in range(size + 1)]
    jobs = []
    for index, identity in enumerate(identities):
        source = ("jobsdb", "offertoday", "manual")[index % 3]
        jobs.append(
            Job(
                id=identity,
                job_id=f"exclusion-job-{index}",
                company_id=company.id,
                source_site=source,
                title=f"Exclusion Job {index}",
                description="Owned historical Job",
                source_classification_id=f"{source}:legacy"
                if source != "manual"
                else None,
                source_classification_name="Legacy scalar"
                if source != "manual"
                else None,
                is_deleted=index == 0 and size > 0,
            )
        )
    db.add_all(jobs)
    db.flush()
    for index, job in enumerate(jobs[:size]):
        if index % 3 == 2:
            continue
        source = job.source_site
        pad = variants[(index // 3) % len(variants)]
        path = JobSourceClassificationPath(
            id=UUID(int=20000 + index),
            job_id=job.id,
            source_site=source,
            source_order=1 if index == 0 else 0,
            path_fingerprint=sha256(f"path-{index}".encode()).hexdigest(),
            is_primary=False,
            provenance={},
        )
        path.nodes.append(
            JobSourceClassificationPathNode(
                source_site=source,
                source_position=0,
                native_depth=0,
                source_classification_id=f"{source}:platform{pad}",
                native_id="platform",
                label=f"{pad}平台 Roles{pad}",
            )
        )
        db.add(path)
        if index == 0:
            for order, position, native_id in [(0, 1, "no-root"), (2, 0, "later")]:
                extra = JobSourceClassificationPath(
                    job_id=job.id,
                    source_site=source,
                    source_order=order,
                    path_fingerprint=sha256(f"extra-{order}".encode()).hexdigest(),
                    is_primary=False,
                    provenance={},
                )
                extra.nodes.append(
                    JobSourceClassificationPathNode(
                        source_site=source,
                        source_position=position,
                        native_depth=position,
                        source_classification_id=f"{source}:{native_id}",
                        native_id=native_id,
                        label="Must not replace first available root",
                    )
                )
                db.add(extra)
    duplicate = 1 if size else 0
    db.add_all(
        [
            EnrichmentRun(
                id=RUN_ID,
                source_type="manual",
                status="completed_with_failures",
                job_ids=list(map(str, identities)),
                total_items=size + duplicate + 1,
                pending_items=0,
                failed_items=1,
                excluded_items=size + duplicate,
                created_at=datetime(2026, 10, 10),
                completed_at=datetime(2026, 10, 10, 0, 1),
            ),
            EnrichmentRun(
                id="owned-empty-exclusion-run",
                source_type="manual",
                status="completed",
                job_ids=[],
                total_items=0,
                pending_items=0,
                created_at=datetime(2026, 10, 9),
                completed_at=datetime(2026, 10, 9, 0, 1),
            ),
        ]
    )
    db.flush()
    db.add_all(
        [
            EnrichmentRunItem(
                id=f"excluded-{index:06d}",
                run_id=RUN_ID,
                job_id=identity,
                position=index,
                status="excluded",
                error_message=(None if index % 2 == 0 else "")
                if index % 3 == 2
                else "source_mapping_excluded",
            )
            for index, identity in enumerate(identities[:size])
        ]
    )
    if duplicate:
        db.add(
            EnrichmentRunItem(
                id="excluded-duplicate",
                run_id=RUN_ID,
                job_id=identities[0],
                position=0,
                status="excluded",
                error_message="source_mapping_excluded",
            )
        )
    db.add(
        EnrichmentRunItem(
            id="failed-item",
            run_id=RUN_ID,
            job_id=identities[-1],
            position=size + 1,
            status="failed",
            error_message="Owned historical failure",
        )
    )
    db.flush()


@pytest.fixture(scope="module")
def engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("AI exclusion summary tests require a dedicated *_test database")
    result = create_engine(database_url)
    bootstrap_database(db_engine=result)
    try:
        yield result
    finally:
        Base.metadata.drop_all(result)
        result.dispose()


@pytest.fixture()
def context(engine, request):
    db = sessionmaker(bind=engine, expire_on_commit=False)()
    size = getattr(request, "param", 130)
    seed_exclusions(db, size)
    db.expunge_all()
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_db] = lambda: db
    try:
        with TestClient(app) as client:
            yield db, client, size
    finally:
        db.rollback()
        db.close()


def snapshot(db):
    result = {}
    for table in Base.metadata.sorted_tables:
        quoted = db.bind.dialect.identifier_preparer.quote(table.name)
        rows = sorted(
            db.execute(
                text(f"SELECT row_to_json(t)::text FROM {quoted} AS t")
            ).scalars()
        )
        result[table.name] = {
            "rows": len(rows),
            "sha256": sha256("\n".join(rows).encode()).hexdigest(),
        }
    return result


def runs(payload):
    if "runs" in payload:
        return payload["runs"]
    if "last_completed_run" in payload:
        return [payload["last_completed_run"]] if payload["last_completed_run"] else []
    return [payload]


def without_excluded_ids(payload):
    copied = deepcopy(payload)
    for run in runs(copied):
        for detail in run["excluded_details"]:
            detail.pop("job_ids", None)
    return copied


def with_projection(path, value):
    return path + ("&" if "?" in path else "?") + f"include_excluded_job_ids={value}"


@pytest.mark.parametrize("context", [0, 130, 5000], indirect=True)
@pytest.mark.parametrize("path", READS)
def test_public_summary_keeps_facts_without_members_or_ungrouped_rows(context, path):
    db, client, size = context
    before = snapshot(db)
    legacy = client.get(path)
    assert legacy.status_code == 200, legacy.text
    explicit_full = client.get(with_projection(path, "true"))
    assert explicit_full.status_code == 200 and explicit_full.content == legacy.content
    db.expunge_all()
    statements = []

    def capture(_connection, cursor, sql, params, _context, _many):
        if sql.lstrip().upper().startswith("SELECT"):
            statements.append((sql, cursor.rowcount, params))

    event.listen(db.bind, "after_cursor_execute", capture)
    try:
        summary = client.get(with_projection(path, "false"))
    finally:
        event.remove(db.bind, "after_cursor_execute", capture)
    assert summary.status_code == 200, summary.text
    details = next(run for run in runs(summary.json()) if run["id"] == RUN_ID)[
        "excluded_details"
    ]
    print(
        json.dumps(
            {
                "path": path,
                "size": size,
                "legacy_bytes": len(legacy.content),
                "summary_bytes": len(summary.content),
                "member_ids": sum(len(d.get("job_ids", [])) for d in details),
                "excluded_select_rows": [
                    rows
                    for sql, rows, params in statements
                    if "enrichment_run_items" in sql
                    and isinstance(params, dict)
                    and "excluded" in params.values()
                ],
            }
        )
    )
    assert all("job_ids" not in detail for detail in details)
    assert summary.json() == without_excluded_ids(legacy.json())
    expected = []
    for residue, source in enumerate(("jobsdb", "offertoday", "manual")):
        count = len(range(residue, size, 3)) + (1 if residue == 0 and size else 0)
        if count:
            expected.append(
                {
                    "source_classification_id": f"{source}:platform"
                    if residue < 2
                    else None,
                    "source_classification_name": "平台 Roles" if residue < 2 else None,
                    "count": count,
                    "reason": "source_mapping_excluded"
                    if residue < 2
                    else "job_enrichment_not_supported",
                }
            )
    assert details == expected
    assert all(
        "enrichment_runs.job_ids AS" not in sql for sql, _rows, _params in statements
    )
    assert all(
        rows <= 12
        for sql, rows, params in statements
        if "enrichment_run_items" in sql
        and isinstance(params, dict)
        and "excluded" in params.values()
    )
    if size >= 5000:
        assert len(summary.content) * 20 < len(legacy.content)
    assert snapshot(db) == before


@pytest.mark.parametrize("path", READS)
def test_invalid_exclusion_projection_is_query_422(context, path):
    _db, client, _size = context
    response = client.get(with_projection(path, "unknown"))
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", "include_excluded_job_ids"]


def test_zero_exclusion_run_skips_exclusion_item_read(context):
    db, client, _size = context
    before = snapshot(db)
    db.expunge_all()
    statements = []

    def capture(_connection, cursor, sql, params, _context, _many):
        if sql.lstrip().upper().startswith("SELECT"):
            statements.append((sql, cursor.rowcount, params))

    event.listen(db.bind, "after_cursor_execute", capture)
    try:
        response = client.get(
            "/api/ai/runs/owned-empty-exclusion-run?include_job_ids=false"
        )
    finally:
        event.remove(db.bind, "after_cursor_execute", capture)

    assert response.status_code == 200, response.text
    assert response.json()["excluded_items"] == 0
    assert response.json()["excluded_details"] == []
    assert all("enrichment_run_items" not in sql for sql, _rows, _params in statements)
    assert snapshot(db) == before


def test_summary_keeps_independent_field_fallback_and_untrimmed_reasons(context):
    db, client, _size = context
    node = (
        db.query(JobSourceClassificationPathNode)
        .join(JobSourceClassificationPath)
        .filter(
            JobSourceClassificationPath.job_id == UUID(int=10000),
            JobSourceClassificationPath.source_order == 1,
            JobSourceClassificationPathNode.source_position == 0,
        )
        .one()
    )
    node.label = " \u2003\t"
    db.get(
        Job, UUID(int=10000)
    ).source_classification_name = " \u2003Scalar fallback\u2003 "
    db.get(EnrichmentRunItem, "excluded-000002").error_message = " \t"
    db.flush()
    before = snapshot(db)
    legacy = client.get(READS[1]).json()
    summary = client.get(with_projection(READS[1], "false")).json()
    assert summary == without_excluded_ids(legacy)
    assert summary["excluded_details"][0] == {
        "source_classification_id": "jobsdb:platform",
        "source_classification_name": "Scalar fallback",
        "count": 2,
        "reason": "source_mapping_excluded",
    }
    assert summary["excluded_details"][2] == {
        "source_classification_id": None,
        "source_classification_name": None,
        "count": 1,
        "reason": " \t",
    }
    assert snapshot(db) == before


def test_summary_has_deterministic_order_for_different_groups_at_tied_positions(
    context,
):
    db, client, _size = context
    db.query(EnrichmentRunItem).filter(EnrichmentRunItem.status == "excluded").update(
        {"position": 0}
    )
    db.flush()
    before = snapshot(db)
    summary = client.get(with_projection(READS[1], "false")).json()["excluded_details"]
    legacy = without_excluded_ids(client.get(READS[1]).json())["excluded_details"]
    # Legacy orders position only: compare all facts without asserting its ties.
    assert sorted(summary, key=lambda d: str(d)) == sorted(legacy, key=lambda d: str(d))
    assert [d["source_classification_id"] for d in summary] == [
        "jobsdb:platform",
        "offertoday:platform",
        None,
    ]
    assert snapshot(db) == before


@pytest.mark.parametrize("include_top", [False, True])
def test_projection_axes_and_missing_empty_scope_are_independent(context, include_top):
    db, client, _size = context
    before = snapshot(db)
    path = f"/api/ai/runs/{RUN_ID}?include_job_ids={str(include_top).lower()}"
    full = client.get(path).json()
    compact = client.get(with_projection(path, "false")).json()
    assert ("job_ids" in compact) is include_top
    assert all("job_ids" in detail for detail in full["excluded_details"])
    assert compact == without_excluded_ids(full)
    assert (
        client.get("/api/ai/runs/missing?include_excluded_job_ids=false").status_code
        == 404
    )
    assert client.get(
        "/api/ai/runs?status=unmatched&include_excluded_job_ids=false"
    ).json() == {"runs": []}
    assert snapshot(db) == before


@pytest.mark.parametrize("read", ["active", "monitor", "overview"])
def test_compact_service_reads_raise_on_unused_members_and_default_read_rehydrates(
    context, read
):
    db, _client, size = context
    if read == "active":
        db.get(EnrichmentRun, RUN_ID).status = "running"
        db.flush()
    db.expunge_all()
    before = snapshot(db)
    service = EnrichmentRunService(db)

    def selected(include=None):
        params = {} if include is None else {"include_job_ids": include}
        if read == "active":
            return service.get_active_run(**params)
        if read == "monitor":
            return service.list_runs_for_monitor(**params)[0]
        return service.get_overview(**params)["last_completed_run"]

    run = selected(False)
    assert run.id == RUN_ID and "job_ids" in inspect(run).unloaded
    with pytest.raises(InvalidRequestError, match="raiseload"):
        _ = run.job_ids
    full = selected()
    assert full is run and len(full.job_ids) == size + 1
    assert snapshot(db) == before


def test_summary_preserves_all_distinct_reasons_without_truncation(context):
    db, client, size = context
    for index in range(size):
        db.get(
            EnrichmentRunItem, f"excluded-{index:06d}"
        ).error_message = f"Owned reason {index}"
    db.get(EnrichmentRunItem, "excluded-duplicate").position = size + 2
    db.flush()
    before = snapshot(db)
    legacy = client.get(READS[1]).json()
    compact = client.get(with_projection(READS[1], "false")).json()
    assert compact == without_excluded_ids(legacy)
    assert len(compact["excluded_details"]) == size + 1
    assert sum(group["count"] for group in compact["excluded_details"]) == size + 1
    assert snapshot(db) == before


@pytest.mark.parametrize("nested_flag", ["false", "true"])
def test_active_monitor_selection_keeps_compact_sql_and_complete_group_facts(
    context, nested_flag
):
    db, client, _size = context
    db.get(EnrichmentRun, RUN_ID).status = "running"
    db.flush()
    db.expunge_all()
    before = snapshot(db)
    legacy = client.get(READS[2]).json()
    db.expunge_all()
    statements = []

    def capture(_conn, _cursor, sql, _params, _context, _many):
        statements.append(sql)

    event.listen(db.bind, "after_cursor_execute", capture)
    try:
        projected = client.get(with_projection(READS[2], nested_flag)).json()
    finally:
        event.remove(db.bind, "after_cursor_execute", capture)
    assert [run["id"] for run in projected["runs"]] == [
        RUN_ID,
        "owned-empty-exclusion-run",
    ]
    assert projected == (
        legacy if nested_flag == "true" else without_excluded_ids(legacy)
    )
    assert all("enrichment_runs.job_ids AS" not in sql for sql in statements)
    assert snapshot(db) == before
