"""Public Job Detail evidence states on isolated PostgreSQL."""

import os
import re
from uuid import UUID, uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event, inspect, select, text
from sqlalchemy.engine import make_url

from app.api import jobs as jobs_api
from app.api.internal_recommendations import get_similar_jobs_internal
from app.database import Base, build_application_session_factory, get_db
from app.job_intelligence.source_attributes import (
    reconcile_employment_type_registry,
    SourceJobAttributes,
)
from app.job_intelligence.read_state import read_job_intelligence_states
from app.models.current_taxonomy import CurrentJobSkillMention
from app.models.company import Company
from app.models.job import Job
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.services.job_detail_read_service import compose_current_job_detail
from tests.e2e.job_detail_evidence_smoke_api import (
    evidence,
    evidence_snapshot,
    manual_command,
    seed_evidence_state,
)

pytestmark = pytest.mark.integration


@pytest.fixture()
def evidence_client():
    raw_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not raw_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    url = make_url(raw_url)
    if not (url.database or "").endswith("_test"):
        raise RuntimeError("Evidence tests require a guarded *_test DB")
    engine = create_engine(url)
    assert inspect(engine).get_table_names() == [], "Expected an empty owned test DB"
    with engine.begin() as connection:
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
    Base.metadata.create_all(engine)
    with engine.begin() as connection:
        reconcile_employment_type_registry(connection, allow_unknown_codes=False)
    factory = build_application_session_factory(engine, autoflush=True)
    with factory() as db:
        identities = seed_evidence_state(db)
        db.commit()

    def override_db():
        with factory() as db:
            yield db

    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.add_api_route(
        "/api/jobs/{job_id}/similar", get_similar_jobs_internal, methods=["GET"]
    )
    app.dependency_overrides[get_db] = override_db
    try:
        with TestClient(app) as client:
            yield client, factory, identities
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def test_search_card_freshness_agrees_with_current_detail_and_reads_are_unchanged(
    evidence_client,
):
    client, factory, _ids = evidence_client
    with factory() as db:
        before = evidence_snapshot(db)
    response = client.post(
        "/api/jobs/search",
        json={
            "scope": {"layers": []},
            "retrieval_mode": "lexical",
            "include_facets": False,
        },
    )
    assert response.status_code == 200
    cards = response.json()["jobs"]
    assert len(cards) == 5
    assert {card["job_intelligence_freshness"] for card in cards} == {
        "current",
        "stale",
        "not_enriched",
    }
    for card in cards:
        detail = client.get(f"/api/jobs/{card['id']}").json()
        assert (
            card["job_intelligence_freshness"] == detail["job_intelligence_freshness"]
        )
    with factory() as db:
        assert evidence_snapshot(db) == before


@pytest.mark.parametrize("page_size", (1, 5, 24, 100))
def test_search_freshness_uses_one_bounded_scalar_read_per_page(
    evidence_client, page_size
):
    from datetime import datetime

    client, factory, ids = evidence_client
    with factory() as db:
        company_id = db.get(Job, UUID(ids["current"])).company_id
        for position in range(95):
            job = Job(
                job_id=f"freshness-page-{position}",
                source_site="jobsdb",
                source_job_id=f"freshness-page-{position}",
                company_id=company_id,
                title=f"Freshness page role {position}",
                description="Saved posting facts, no AI analysis.",
                posted_date=datetime(2030, 1, 1),
            )
            db.add(job)
            db.flush()
            SourceJobAttributes(db).project(job.id, evidence(True))
        db.commit()
        before = evidence_snapshot(db)
    engine = factory.kw["bind"]
    statements = []

    def observe(_conn, _cursor, statement, _params, _context, _many):
        statements.append(statement.lower())

    event.listen(engine, "before_cursor_execute", observe)
    try:
        response = client.post(
            "/api/jobs/search",
            json={
                "scope": {"layers": []},
                "retrieval_mode": "lexical",
                "include_facets": False,
                "page_size": page_size,
            },
        )
    finally:
        event.remove(engine, "before_cursor_execute", observe)
    assert response.status_code == 200
    cards = response.json()["jobs"]
    assert len(cards) == page_size
    assert response.json()["total"] == 100
    assert all(
        card["job_intelligence_freshness"] in {"current", "stale", "not_enriched"}
        for card in cards
    )
    marker_reads = [sql for sql in statements if "job_related_jobs_snapshots" in sql]
    assert len(marker_reads) == 1
    assert "job_source_attribute_projections" in marker_reads[0]
    assert "manual_job_evidence" in marker_reads[0]
    assert " in (" in marker_reads[0]
    assert all(sql.lstrip().startswith("select ") for sql in statements)
    assert len(statements) == 5
    with factory() as db:
        assert evidence_snapshot(db) == before


@pytest.mark.parametrize(
    "changed",
    (
        "title",
        "description",
        "source_classification_name",
        "missing_marker",
        "historical_marker",
        "missing_projection",
        "salary",
        "manual_evidence",
    ),
)
def test_search_freshness_keeps_existing_full_input_and_manual_semantics(
    evidence_client, changed
):
    from app.models.manual_job import ManualJobEvidence
    from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot

    client, factory, ids = evidence_client
    key = "manual" if changed == "manual_evidence" else "current"
    identity = UUID(ids[key])
    with factory() as db:
        job = db.get(Job, identity)
        if changed in {"title", "description", "source_classification_name"}:
            setattr(
                job, changed, f"{getattr(job, changed) or ''} changed current facts"
            )
        elif changed == "missing_marker":
            db.delete(db.get(JobRelatedJobsSnapshot, identity))
        elif changed == "historical_marker":
            db.get(JobRelatedJobsSnapshot, identity).source_evidence_hash = db.get(
                JobSourceAttributeProjection, identity
            ).evidence_hash
        elif changed == "missing_projection":
            db.delete(db.get(JobSourceAttributeProjection, identity))
        elif changed == "salary":
            job.salary_range = "Changed posting salary metadata"
        else:
            job.ai_enriched_at = job.created_at
            db.get(ManualJobEvidence, identity).enriched_evidence_hash = "f" * 64
        db.commit()
        before = evidence_snapshot(db)
    response = client.post(
        "/api/jobs/search", json={"scope": {"layers": []}, "include_facets": False}
    )
    assert response.status_code == 200
    card = next(card for card in response.json()["jobs"] if card["id"] == str(identity))
    expected = "current" if changed == "salary" else "stale"
    assert card["job_intelligence_freshness"] == expected
    assert (
        client.get(f"/api/jobs/{identity}").json()["job_intelligence_freshness"]
        == expected
    )
    with factory() as db:
        assert evidence_snapshot(db) == before


def test_bulk_freshness_uses_current_facts_despite_preloaded_job(evidence_client):
    _client, factory, ids = evidence_client
    identity = UUID(ids["current"])
    with factory() as db:
        loaded = db.get(Job, identity)
        original_title = loaded.title
        assert (
            read_job_intelligence_states(db, [identity])[identity].freshness
            == "current"
        )
        with factory() as writer:
            writer.get(Job, identity).title = "Changed after preloading"
            writer.commit()
        assert loaded.title == original_title
        before = evidence_snapshot(db)
        assert (
            read_job_intelligence_states(db, [identity])[identity].freshness == "stale"
        )
        assert loaded.title == original_title
        assert evidence_snapshot(db) == before


def test_bulk_freshness_empty_and_unavailable_ids_are_bounded(evidence_client):
    _client, factory, ids = evidence_client
    with factory() as db:
        statements = []
        engine = factory.kw["bind"]

        def observe(_conn, _cursor, statement, _params, _context, _many):
            statements.append(statement)

        event.listen(engine, "before_cursor_execute", observe)
        try:
            assert read_job_intelligence_states(db, []) == {}
            assert statements == []
            assert read_job_intelligence_states(db, [uuid4()]) == {}
            assert len(statements) == 1
        finally:
            event.remove(engine, "before_cursor_execute", observe)
        identity = UUID(ids["current"])
        db.get(Job, identity).is_deleted = True
        db.commit()
        assert read_job_intelligence_states(db, [identity]) == {}


@pytest.mark.parametrize("mode", ("lexical", "semantic", "hybrid"))
def test_retrieval_modes_share_saved_analysis_evidence(evidence_client, mode):
    from app.schemas.job_search import JobSearchRequestSchema
    from app.services.retrieval_service import RetrievalService

    client, factory, _ids = evidence_client
    with factory() as db:
        before = evidence_snapshot(db)

    class FixedQueryModel:
        def encode(self, _text, *, normalize_embeddings):
            assert normalize_embeddings is True
            return [1.0] + [0.0] * 383

    request = JobSearchRequestSchema.model_validate(
        {
            "scope": {
                "layers": [{"client_id": "freshness", "text_expression": "Evidence"}]
            },
            "retrieval_mode": mode,
            "include_facets": False,
        }
    )
    with factory() as db:
        response = RetrievalService(db, query_embedding_model=FixedQueryModel()).search(
            request
        )
        assert response.result_kind == ("exhaustive" if mode == "lexical" else "ranked")
        # All five records match on title, company or description (ADR 0006).
        assert response.total == 5
        assert len(response.jobs) == response.total
        if mode != "lexical":
            assert response.result_limit == 1000
            assert response.ranked_candidate_count == 5
        for card in response.jobs:
            detail = client.get(f"/api/jobs/{card.id}").json()
            assert (
                card.job_intelligence_freshness == detail["job_intelligence_freshness"]
            )
        assert evidence_snapshot(db) == before


def test_manual_employment_types_survive_actual_create_read_and_edit_without_source_projection(
    evidence_client,
):
    client, factory, ids = evidence_client
    payload = manual_command(ids["manual_company"])
    payload["title"] = "New structured Manual role"
    created = client.post(
        "/api/jobs/manual",
        json=payload,
        headers={"Idempotency-Key": "evidence-manual-create"},
    )
    assert created.status_code == 200
    assert [x["code"] for x in created.json()["employment_types"]] == [
        "full_time",
        "permanent",
    ]
    assert created.json()["salary_min"] == 0 and created.json()["salary_max"] == 10000
    assert (
        created.json()["experience_min_years"] == 0
        and created.json()["experience_max_years"] == 2
    )
    identity = created.json()["id"]
    assert (
        client.get(f"/api/jobs/{identity}").json()["employment_types"]
        == created.json()["employment_types"]
    )
    payload["employment_type_codes"] = ["part_time"]
    edited = client.patch(
        f"/api/jobs/manual/{identity}",
        json=payload,
        headers={"Idempotency-Key": "evidence-manual-edit"},
    )
    assert edited.status_code == 200
    assert [x["code"] for x in edited.json()["employment_types"]] == ["part_time"]
    with factory() as db:
        assert db.get(JobSourceAttributeProjection, UUID(identity)) is None


def test_candidate_only_and_stale_detail_reads_retain_evidence_without_writes(
    evidence_client,
):
    client, factory, ids = evidence_client
    with factory() as db:
        before = evidence_snapshot(db)
    current = client.get(f"/api/jobs/{ids['current']}").json()
    assert current["job_intelligence_freshness"] == "current"
    assert current["skill_state"]["skills"] == []
    assert current["job_intelligence_availability"]["skills"]["available"] is True
    assert "candidate" not in current["skill_state"] and "Unmapped Toolkit" not in str(
        current
    )
    with factory() as db:
        assert (
            len(
                db.scalars(
                    select(CurrentJobSkillMention).where(
                        CurrentJobSkillMention.job_id == UUID(ids["current"])
                    )
                ).all()
            )
            == 1
        )
    stale = client.get(f"/api/jobs/{ids['stale']}").json()
    assert stale["job_intelligence_freshness"] == "stale"
    assert stale["ai_summary"] == "Saved stale interpretation"
    assert stale["skills"] == ["Python"]
    assert "Updated saved posting evidence" in stale["description"]
    assert (
        client.get(f"/api/jobs/{ids['current']}/similar").json()["result_source"]
        == "ai_ranked"
    )
    assert client.get("/api/jobs/search").status_code == 200
    with factory() as db:
        assert evidence_snapshot(db) == before


def test_unavailable_source_attributes_are_distinct_from_available_empty_and_get_does_not_repair(
    evidence_client,
):
    client, factory, ids = evidence_client
    missing = client.get(f"/api/jobs/{ids['unavailable']}").json()
    assert (
        missing["job_intelligence_availability"]["source_attributes"]["available"]
        is False
    )
    with factory() as db:
        assert db.get(JobSourceAttributeProjection, UUID(ids["unavailable"])) is None
        SourceJobAttributes(db).project(UUID(ids["unavailable"]), evidence())
        db.commit()
    restored = client.get(f"/api/jobs/{ids['unavailable']}").json()
    assert (
        restored["job_intelligence_availability"]["source_attributes"]["available"]
        is True
    )
    assert (
        restored["source_classification_paths"] == []
        and restored["source_employment_labels"] == []
    )
    assert restored["description"] is None


def test_manual_zero_salary_and_missing_description_are_not_ai_states(evidence_client):
    client, _factory, ids = evidence_client
    manual = client.get(f"/api/jobs/{ids['manual']}").json()
    assert (
        manual["salary_min"] == 0
        and manual["salary_max"] == 10000
        and manual["salary_currency"] == "HKD"
    )
    assert manual["ai_enriched_at"] is None and manual["description"] is None
    assert (
        manual["manual_editable"] is True
        and manual["enrichment_eligibility"] == "needs_job_description"
    )
    assert (
        manual["source_classification_paths"] == []
        and manual["source_employment_labels"] == []
    )


@pytest.mark.parametrize(
    "kind",
    ("current", "stale", "peer", "unavailable", "manual", "manual_empty"),
)
def test_detail_reads_each_owned_collection_once_without_writes(
    evidence_client,
    kind,
    record_property,
):
    client, factory, ids = evidence_client
    identity = ids["manual" if kind == "manual_empty" else kind]
    if kind == "manual_empty":
        command = manual_command(ids["manual_company"])
        command["employment_type_codes"] = []
        assert (
            client.patch(
                f"/api/jobs/manual/{identity}",
                json=command,
                headers={"Idempotency-Key": "empty-manual-types-query-contract"},
            ).status_code
            == 200
        )

    with factory() as db:
        before = evidence_snapshot(db)
    statements = []
    engine = factory.kw["bind"]

    def capture_statement(_conn, _cursor, statement, _params, _context, _many):
        statements.append(statement.lower())

    event.listen(engine, "before_cursor_execute", capture_statement)
    try:
        response = client.get(f"/api/jobs/{identity}")
    finally:
        event.remove(engine, "before_cursor_execute", capture_statement)
    assert response.status_code == 200
    payload = response.json()
    with factory() as db:
        assert evidence_snapshot(db) == before
    assert statements and all(sql.lstrip().startswith("select ") for sql in statements)

    tables = (
        "job_source_classification_paths",
        "job_source_classification_path_nodes",
        "job_source_employment_labels",
        "job_employment_types",
        "employment_types",
        "job_related_jobs_snapshots",
        "job_source_attribute_projections",
        "manual_job_evidence",
        "companies",
    )
    counts = {
        table: sum(
            bool(re.search(rf"\b(?:from|join)\s+{table}\b", sql)) for sql in statements
        )
        for table in tables
    }
    record_property("detail_statement_count", len(statements))
    record_property("detail_table_read_counts", counts)
    projected = kind in ("current", "stale", "peer")
    manual = kind in ("manual", "manual_empty")
    for table in tables[:3]:
        assert counts[table] == int(projected), counts
    for table in tables[3:5]:
        assert counts[table] == int(projected or manual), counts
    # Keep the single coherent facts/marker read plus the authoritative
    # projection reader, including the missing-projection branch.
    assert counts["job_related_jobs_snapshots"] == 1, counts
    assert counts["manual_job_evidence"] == 1, counts
    assert counts["job_source_attribute_projections"] == 2, counts
    assert counts["companies"] == 1, counts
    assert (
        payload["job_intelligence_availability"]["source_attributes"]["available"]
        is projected
    )
    if kind == "manual":
        assert [item["code"] for item in payload["employment_types"]] == [
            "full_time",
            "permanent",
        ]
    elif kind == "manual_empty":
        assert payload["employment_types"] == []
    if kind in ("current", "stale"):
        assert payload["job_intelligence_freshness"] == kind
    if kind == "peer":
        assert payload["skills"] == ["Python"]
        assert [
            node["label"] for node in payload["source_classification_paths"][0]["nodes"]
        ] == ["Information Technology", "Backend / 後端工程"]


def test_detail_refreshes_preloaded_company_and_manual_type_assignments(
    evidence_client,
):
    client, factory, ids = evidence_client
    with factory() as cached:
        job = cached.get(Job, UUID(ids["manual"]))
        assert job.company.name == "Manual Evidence Company"
        assert [item.code for item in job.employment_types] == [
            "full_time",
            "permanent",
        ]
        with factory() as writer:
            company = writer.get(Company, job.company_id)
            company.name = "Updated Manual Company"
            writer.commit()
        command = manual_command(ids["manual_company"])
        command["employment_type_codes"] = ["part_time"]
        edited = client.patch(
            f"/api/jobs/manual/{job.id}",
            json=command,
            headers={"Idempotency-Key": "refresh-preloaded-manual-types"},
        )
        assert edited.status_code == 200
        before = evidence_snapshot(cached)
        payload = compose_current_job_detail(cached, job).model_dump(mode="json")
        assert payload == edited.json()
        assert payload["company_name"] == "Updated Manual Company"
        assert [item["code"] for item in payload["employment_types"]] == ["part_time"]
        assert (
            payload["job_intelligence_availability"]["source_attributes"]["available"]
            is False
        )
        assert evidence_snapshot(cached) == before


@pytest.mark.parametrize("deleted", (False, True))
def test_missing_and_deleted_detail_preserve_public_404_without_writes(
    evidence_client,
    deleted,
):
    client, factory, ids = evidence_client
    identity = UUID(ids["peer"]) if deleted else uuid4()
    with factory() as db:
        if deleted:
            db.get(Job, identity).is_deleted = True
            db.commit()
        before = evidence_snapshot(db)
    response = client.get(f"/api/jobs/{identity}")
    assert response.status_code == 404
    assert response.json() == {"detail": "Job not found"}
    with factory() as db:
        assert evidence_snapshot(db) == before


@pytest.mark.parametrize(
    "raw, expected_date, expected_status",
    [
        ({"expiry_date": 123}, None, None),
        ({"expiry_date": {"date": "2026-03-08"}}, None, None),
        ({"expiry_date": ["2026-03-08"]}, None, None),
        ({"expiry_date": True, "is_expired": False}, None, False),
        ({"expiry_date": 123, "is_expired": True}, None, True),
        ({"expiry_date": {}, "isExpired": "yes"}, None, True),
        (
            {"expiry_date": 123, "expiresAt": {"dateTimeUtc": "9999-12-31"}},
            "9999-12-31",
            False,
        ),
        ({"expiry_date": "2000-01-01", "is_expired": False}, "2000-01-01", False),
        ({"expiry_date": "9999-12-31", "is_expired": True}, "9999-12-31", True),
        ({"expiry_date": "not-a-date"}, "not-a-date", None),
        ({"expiry_date": "2026-02-30", "isExpired": "true"}, "2026-02-30", True),
        ({"expiresAt": {"dateTimeUtc": ["bad"]}}, None, None),
    ],
)
def test_malformed_expiry_metadata_keeps_public_detail_and_csv_readable(
    evidence_client,
    raw,
    expected_date,
    expected_status,
):
    import csv
    import io

    client, factory, ids = evidence_client
    with factory() as db:
        db.get(Job, UUID(ids["peer"])).raw_data = raw
        db.commit()
        before = evidence_snapshot(db)
    response = client.get(f"/api/jobs/{ids['peer']}")
    assert response.status_code == 200
    detail = response.json()
    assert detail["expiry_date"] == expected_date
    assert detail["is_expired"] is expected_status
    exported = client.post(
        "/api/jobs/search/export",
        json={"scope": {"layers": []}, "retrieval_mode": "lexical"},
    )
    assert exported.status_code == 200
    row = next(
        item
        for item in csv.DictReader(io.StringIO(exported.text))
        if item["job_id"] == "evidence-peer"
    )
    assert row["expiry_date"] == (expected_date or "")
    assert row["is_expired"] == (
        "" if expected_status is None else str(expected_status).lower()
    )
    with factory() as db:
        assert db.get(Job, UUID(ids["peer"])).raw_data == raw
        assert evidence_snapshot(db) == before


def test_manual_types_survive_actual_ai_ranked_public_response(evidence_client):
    client, factory, ids = evidence_client
    with factory() as db:
        before = evidence_snapshot(db)
    response = client.get(f"/api/jobs/{ids['current']}/similar")
    assert response.status_code == 200
    recommendation = response.json()["recommendations"][0]
    assert [item["code"] for item in recommendation["employment_types"]] == [
        "full_time",
        "permanent",
    ]
    assert recommendation["origin"] == "manual_entry"
    assert recommendation["combined_score"] is None
    assert (
        recommendation["job_intelligence_availability"]["source_attributes"][
            "available"
        ]
        is False
    )
    with factory() as db:
        assert evidence_snapshot(db) == before


def test_manual_types_survive_lexical_similarity_public_response(evidence_client):
    client, factory, ids = evidence_client
    with factory() as db:
        before = evidence_snapshot(db)
    response = client.get(f"/api/jobs/{ids['stale']}/similar")
    assert response.status_code == 200
    assert response.json()["result_source"] == "similarity"
    matches = response.json()["recommendations"]
    assert [row["combined_score"] for row in matches] == sorted(
        (row["combined_score"] for row in matches), reverse=True,
    )
    recommendation, = [row for row in matches if row["id"] == ids["manual"]]
    assert recommendation["id"] == ids["manual"]
    assert recommendation["origin"] == "manual_entry"
    assert [item["code"] for item in recommendation["employment_types"]] == [
        "full_time",
        "permanent",
    ]
    assert recommendation["combined_score"] > 0
    assert (
        recommendation["job_intelligence_availability"]["source_attributes"][
            "available"
        ]
        is False
    )
    with factory() as db:
        assert evidence_snapshot(db) == before


def test_manual_salary_types_and_experience_survive_public_search_and_csv(
    evidence_client,
):
    import csv
    import io

    client, factory, ids = evidence_client
    payload = manual_command(ids["manual_company"])
    payload.update(experience_min_years=0, experience_max_years=2)
    saved = client.patch(
        f"/api/jobs/manual/{ids['manual']}",
        json=payload,
        headers={"Idempotency-Key": "manual-product-fields-update"},
    )
    assert saved.status_code == 200
    with factory() as db:
        before = evidence_snapshot(db)
    scope = {
        "layers": [
            {
                "client_id": "manual",
                "text_expression": "",
                "structured_filters": {
                    "source_site": "manual",
                    "employment_type_codes": ["full_time"],
                    "experience_years_from": 0,
                    "experience_years_to": 2,
                },
            }
        ]
    }
    response = client.post(
        "/api/jobs/search", json={"scope": scope, "retrieval_mode": "lexical"}
    )
    assert response.status_code == 200
    job = response.json()["jobs"][0]
    assert (
        job["salary_min"] == 0
        and job["salary_max"] == 10000
        and job["salary_currency"] == "HKD"
    )
    assert job["experience_min_years"] == 0 and job["experience_max_years"] == 2
    assert [item["code"] for item in job["employment_types"]] == [
        "full_time",
        "permanent",
    ]
    exported = client.post(
        "/api/jobs/search/export", json={"scope": scope, "retrieval_mode": "lexical"}
    )
    assert exported.status_code == 200
    row = next(csv.DictReader(io.StringIO(exported.text)))
    assert (
        row["salary_min"] == "0"
        and row["salary_max"] == "10000"
        and row["salary_currency"] == "HKD"
    )
    assert row["experience_min_years"] == "0" and row["experience_max_years"] == "2"
    assert row["original_job_url"] == ""
    with factory() as db:
        assert evidence_snapshot(db) == before
