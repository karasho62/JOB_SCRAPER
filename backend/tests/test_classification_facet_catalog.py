"""Retained catalog ordering and membership contracts on real PostgreSQL."""

import csv
from io import StringIO
import os
from uuid import UUID

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.engine import make_url

from app.api import jobs as jobs_api
from app.database import Base, build_application_session_factory, get_db
from app.job_intelligence.source_attributes import SourceJobAttributes
from app.models import Company, Job
from app.models.source_job_attributes import (
    JobEmploymentType,
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from app.services.job_search_facets import JobSearchFacets
from app.schemas.job_search import JobSearchRequestSchema
from app.search.embedding_contract import EMBEDDING_DIMENSIONS
from app.search.classification_catalog import source_classification_catalog_query
from app.services.retrieval_service import RetrievalService
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def catalog_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Classification facet tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def seed_catalog(db, *, repeats=10):
    companies = {
        source: Company(company_id=f"catalog-{source}", source_site=source,
                        source_company_id=f"catalog-{source}", name=f"Catalog {source}")
        for source in ("jobsdb", "ctgoodjobs", "offertoday", "manual")
    }
    jobs = {}

    def job(key, source="jobsdb", *, deleted=False):
        row = Job(job_id=f"catalog-{key}", source_site=source,
                  source_job_id=f"catalog-{key}", company=companies[source], title=key,
                  description=f"Python catalog {key}", is_deleted=deleted)
        db.add(row)
        db.flush()
        jobs[key] = row
        if source != "manual":
            db.add(JobSourceAttributeProjection(job_id=row.id, source_site=source,
                                               evidence_hash="a" * 64))
        db.add(JobEmploymentType(job_id=row.id, employment_type_code="contract",
                                 evidence_label_ids=[], provenance={}))
        return row

    def path(owner, number, order, nodes):
        row = JobSourceClassificationPath(
            id=UUID(int=number), job_id=owner.id, source_site=owner.source_site,
            source_order=order, path_fingerprint=f"{number:064x}",
            is_primary=False, primary_basis=None, provenance={})
        db.add(row)
        db.flush()
        for position, depth, token, label in nodes:
            db.add(JobSourceClassificationPathNode(
                path_id=row.id, source_site=owner.source_site, source_position=position,
                native_depth=depth, source_classification_id=f"{owner.source_site}:{token}",
                native_id=token, label=label))

    alpha, beta = job("alpha"), job("beta")
    path(alpha, 40, 2, [(0, 0, "root", "First root"),
                        (5, 3, "shared", "Chosen child")])
    # Lower UUID loses to lower source_order. This child's metadata loses too,
    # but its label must remain in the new leaf's path context.
    path(alpha, 10, 7, [(0, 0, "other", "Later root"),
                        (2, 2, "shared", "Other child"),
                        (9, 6, "leaf", "Leaf")])
    path(beta, 30, 2, [(0, 0, "root", "Earlier UUID root"),
                       (5, 3, "shared", "Earlier UUID child")])
    path(beta, 90, 1, [(0, 8, "root", "Lowest order root")])
    for index in range(repeats):
        path(job(f"repeat-{index}"), 100 + index, 2,
             [(0, 0, "root", "First root"), (5, 3, "shared", "Chosen child")])
    path(job("offer", "offertoday"), 20, 0,
         [(0, 0, "shared", "Earlier UUID child")])
    path(job("ct", "ctgoodjobs"), 15, 0,
         [(0, 0, "shared", "Earlier UUID child")])
    path(job("deleted", deleted=True), 1, 0,
         [(0, 0, "deleted", "Deleted only"), (1, 0, "root", "Deleted winner")])
    path(job("empty"), 5, 0, [])
    job("manual", "manual")
    db.flush()
    return jobs


@pytest.fixture()
def catalog_context(catalog_engine, request):
    db = build_application_session_factory(catalog_engine, autoflush=True, expire_on_commit=False)()
    jobs = seed_catalog(db, repeats=getattr(request, "param", 10))
    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    try:
        with TestClient(app) as client:
            yield db, client, jobs
    finally:
        db.rollback()
        db.close()


def scope(*layers):
    return {"layers": [dict(client_id=f"layer-{index}", text_expression=text,
                            structured_filters=filters)
                       for index, (text, filters) in enumerate(layers or [("", {})])]}


def expected_catalog(counts):
    metadata = [
        ("ctgoodjobs:shared", "Earlier UUID child", None, "0", "Earlier UUID child"),
        ("jobsdb:root", "Lowest order root", None, "8", "Lowest order root"),
        ("jobsdb:shared", "Earlier UUID child", "jobsdb:root", "3",
         "Earlier UUID root / Earlier UUID child"),
        ("jobsdb:other", "Later root", None, "0", "Later root"),
        ("jobsdb:leaf", "Leaf", "jobsdb:shared", "6", "Later root / Other child / Leaf"),
        ("offertoday:shared", "Earlier UUID child", None, "0", "Earlier UUID child"),
    ]
    return [dict(id=identity, label=label, count=counts.get(identity, 0), order=index,
                 parent_id=parent, level=level, source=identity.split(":")[0], path=path,
                 is_selectable=True)
            for index, (identity, label, parent, level, path) in enumerate(metadata, 1)]


ALL_COUNTS = {"ctgoodjobs:shared": 1, "jobsdb:root": 12, "jobsdb:shared": 12,
              "jobsdb:other": 1, "jobsdb:leaf": 1, "offertoday:shared": 1}


@pytest.mark.parametrize("catalog_context", [10, 250], indirect=True)
@pytest.mark.parametrize("flag", [None, "true", "false"])
def test_filter_metadata_is_bounded_and_preserves_the_public_shape(catalog_context, flag):
    db, client, _jobs = catalog_context
    statements, classification_row_counts, loaded_evidence = [], [], []

    def record(_conn, cursor, statement, _parameters, _context, _many):
        statements.append(statement)
        if "job_source_classification_paths" in statement:
            classification_row_counts.append(cursor.rowcount)

    def loaded(_session, instance):
        if isinstance(instance, (JobSourceClassificationPath, JobSourceClassificationPathNode)):
            loaded_evidence.append(instance)

    event.listen(db.bind, "after_cursor_execute", record)
    event.listen(db, "loaded_as_persistent", loaded)
    try:
        response = client.get("/api/jobs/filters", params={} if flag is None else {
            "include_source_classifications": flag})
    finally:
        event.remove(db.bind, "after_cursor_execute", record)
        event.remove(db, "loaded_as_persistent", loaded)
    assert response.status_code == 200, response.text
    data = response.json()
    assert set(data) == {"locations", "regions", "location_hierarchy", "employment_types",
                         "source_classifications", "industries"}
    assert data["employment_types"] == [{"code": "contract", "label": "Contract", "order": 4}]
    assert data["locations"] == data["industries"] == []
    assert [item["region"] for item in data["location_hierarchy"]] == data["regions"]
    assert all(item["districts"] == [] for item in data["location_hierarchy"])
    assert data["regions"]
    if flag == "false":
        assert len(statements) == 2
        assert classification_row_counts == []
        assert data["source_classifications"] == []
    else:
        assert len(statements) == 3
        assert classification_row_counts == [8]
        assert loaded_evidence == []
        assert data["source_classifications"] == [
            {key: option[key] for key in ("id", "label", "source", "path")}
            for option in expected_catalog({})]


def test_filter_catalog_observes_current_labels_deletion_and_empty_evidence(catalog_context):
    db, client, jobs = catalog_context
    node = db.query(JobSourceClassificationPathNode).filter_by(
        path_id=UUID(int=30), source_classification_id="jobsdb:shared").one()
    node.label = "Current child"
    db.flush()
    current = client.get("/api/jobs/filters")
    assert current.status_code == 200, current.text
    assert current.json()["source_classifications"][2] == {
        "id": "jobsdb:shared", "label": "Current child", "source": "jobsdb",
        "path": "Earlier UUID root / Current child"}
    jobs["beta"].is_deleted = True
    db.flush()
    next_read = client.get("/api/jobs/filters")
    assert next_read.status_code == 200, next_read.text
    assert next_read.json()["source_classifications"][2] == {
        "id": "jobsdb:shared", "label": "Chosen child", "source": "jobsdb",
        "path": "First root / Chosen child"}
    for job in jobs.values():
        job.is_deleted = True
    db.flush()
    empty = client.get("/api/jobs/filters")
    assert empty.status_code == 200, empty.text
    assert empty.json()["source_classifications"] == []
    assert empty.json()["employment_types"] == []
    assert empty.json()["locations"] == []


def test_filter_full_and_light_reads_keep_location_and_employment_metadata(catalog_context):
    db, client, jobs = catalog_context
    jobs["alpha"].location = "Central"
    jobs["deleted"].location = "Deleted location"
    db.flush()
    complete = client.get("/api/jobs/filters")
    light = client.get("/api/jobs/filters", params={"include_source_classifications": "false"})
    assert complete.status_code == light.status_code == 200
    assert complete.json()["locations"] == ["Central"]
    assert {key: value for key, value in complete.json().items() if key != "source_classifications"} == {
        key: value for key, value in light.json().items() if key != "source_classifications"}
    invalid = client.get("/api/jobs/filters", params={"include_source_classifications": "invalid"})
    assert invalid.status_code == 422


def test_filter_location_options_are_distinct_and_deterministically_ordered(catalog_context):
    db, client, jobs = catalog_context
    jobs["alpha"].location = "Kowloon"
    jobs["beta"].location = "Central"
    jobs["repeat-0"].location = "New Territories"
    jobs["repeat-1"].location = "Central"
    jobs["deleted"].location = "Deleted location"
    db.flush()

    for params in ({}, {"include_source_classifications": "false"}):
        first = client.get("/api/jobs/filters", params=params)
        second = client.get("/api/jobs/filters", params=params)
        assert first.status_code == second.status_code == 200
        assert first.json()["locations"] == second.json()["locations"] == [
            "Central", "Kowloon", "New Territories"
        ]


@pytest.mark.parametrize(("applied_scope", "counts"), [
    (scope(), ALL_COUNTS),
    (scope(("alpha", {"source_site": "jobsdb", "source_classification_ids": ["jobsdb:other"]}),
           ("Python", {"source_classification_ids": ["jobsdb:shared"]})),
     {"jobsdb:root": 1, "jobsdb:shared": 1, "jobsdb:other": 1, "jobsdb:leaf": 1}),
    (scope(("no-matching-description", {}), ("", {})), {}),
    (scope(("", {"source_site": "offertoday", "source_classification_ids": ["jobsdb:shared"]})),
     {"offertoday:shared": 1}),
    (scope(("", {"source_site": "manual"})), {}),
])
def test_full_ordered_metadata_and_contextual_counts(catalog_context, applied_scope, counts):
    _db, client, _jobs = catalog_context
    for mode in ("lexical", "semantic", "hybrid"):
        response = client.post("/api/jobs/search/facets",
                               json={"scope": applied_scope, "retrieval_mode": mode})
        assert response.status_code == 200, response.text
        assert response.json()["source_classifications"] == expected_catalog(counts)


def test_public_search_detail_and_csv_keep_selected_identity(catalog_context):
    _db, client, jobs = catalog_context
    applied_scope = scope(("Python", {"source_classification_ids": ["jobsdb:shared"]}))
    request = {"scope": applied_scope, "retrieval_mode": "lexical", "page": 2,
               "page_size": 2, "include_facets": True}
    result = client.post("/api/jobs/search", json=request)
    assert result.status_code == 200, result.text
    data = result.json()
    assert data["total"] == 12
    assert data["total_pages"] == 6
    assert len(data["jobs"]) == 2
    assert data["applied_scope"]["layers"][0]["client_id"] == "layer-0"
    assert data["facets"]["source_classifications"] == expected_catalog(ALL_COUNTS)
    assert all(any(node["source_classification_id"] == "jobsdb:shared" for path in row["source_classification_paths"]
                   for node in path["nodes"]) for row in data["jobs"])

    detail = client.get(f"/api/jobs/{jobs['alpha'].id}")
    assert detail.status_code == 200, detail.text
    assert [[node["label"] for node in path["nodes"]]
            for path in detail.json()["source_classification_paths"]] == [
        ["First root", "Chosen child"], ["Later root", "Other child", "Leaf"]]
    exported = client.post("/api/jobs/search/export",
                           json={"scope": applied_scope, "retrieval_mode": "lexical"})
    assert exported.status_code == 200, exported.text
    assert exported.headers["X-Export-Row-Count"] == "12"
    rows = list(csv.DictReader(StringIO(exported.text)))
    assert {row["title"] for row in rows} == {"alpha", "beta", *(f"repeat-{i}" for i in range(10))}


def test_catalog_transfers_complete_representative_paths_in_one_read(catalog_context):
    db, _client, _jobs = catalog_context
    statements = []

    def record(_conn, _cursor, statement, _parameters, _context, _many):
        statements.append(statement)

    event.listen(db.bind, "before_cursor_execute", record)
    try:
        rows = source_classification_catalog_query(db).all()
    finally:
        event.remove(db.bind, "before_cursor_execute", record)
    assert len(statements) == 1
    assert len(rows) == 8  # Complete chosen paths, independent of 10 repeated paths.
    assert len({row.id for row in rows}) == 5
    assert [row.label for row in rows if row.id == UUID(int=10)] == [
        "Later root", "Other child", "Leaf"]


def test_next_read_observes_changed_metadata_and_deleted_winner(catalog_context):
    db, client, jobs = catalog_context
    node = db.query(JobSourceClassificationPathNode).filter_by(
        path_id=UUID(int=30), source_classification_id="jobsdb:shared").one()
    node.label = "Changed child"
    db.flush()
    request = {"scope": scope(), "retrieval_mode": "lexical"}
    changed = client.post("/api/jobs/search/facets", json=request).json()["source_classifications"]
    assert changed[2]["label"] == "Changed child"
    assert changed[2]["path"] == "Earlier UUID root / Changed child"
    jobs["beta"].is_deleted = True
    db.flush()
    fresh = client.post("/api/jobs/search/facets", json=request).json()["source_classifications"]
    assert fresh[1]["label"] == "First root"
    assert fresh[1]["level"] == "0"
    assert fresh[2]["label"] == "Chosen child"
    assert fresh[2]["path"] == "First root / Chosen child"
    assert fresh[1]["count"] == fresh[2]["count"] == 11


@pytest.mark.parametrize(("identities", "expected"), [
    (["jobsdb:shared", "jobsdb:other"], {"alpha", "beta", *(f"repeat-{i}" for i in range(10))}),
    (["jobsdb:shared", "offertoday:shared"], {"alpha", "beta", "offer", *(f"repeat-{i}" for i in range(10))}),
    (["jobsdb:other", "jobsdb:leaf"], {"alpha"}),
    (["jobsdb:root"], {"alpha", "beta", "deleted", *(f"repeat-{i}" for i in range(10))}),
    (["ctgoodjobs:shared"], {"ct"}),
    ([" jobsdb:shared ", "jobsdb:shared", ""], {"alpha", "beta", *(f"repeat-{i}" for i in range(10))}),
    (["jobsdb:absent"], set()),
    ([], None),
])
def test_membership_columns_counts_and_source_identity_without_row_fanout(catalog_context, identities, expected):
    db, _client, jobs = catalog_context
    expected = set(jobs) if expected is None else expected
    filtered = SourceJobAttributes(db).build_filters(
        db.query(Job.id, Job.title, Company.name).join(Company, Company.id == Job.company_id),
        source_classification_ids=identities,
        employment_type_codes=["contract"],
    )
    rows = filtered.all()
    assert {row.id for row in rows} == {jobs[key].id for key in expected}
    assert len(rows) == filtered.count() == len(expected)
    # Empty evidence/manual and a different Source's same token cannot match.
    # Deletion stays with callers: the root case intentionally includes deleted.


def test_membership_remains_job_scoped_when_outer_query_already_joins_paths(catalog_context):
    db, _client, jobs = catalog_context
    base = db.query(Job.id, JobSourceClassificationPath.id.label("outer_path_id")).join(
        JobSourceClassificationPath, JobSourceClassificationPath.job_id == Job.id)
    current = SourceJobAttributes(db).build_filters(base, source_classification_ids=["jobsdb:shared"])
    expected = {(jobs["alpha"].id, UUID(int=40)), (jobs["alpha"].id, UUID(int=10)),
                (jobs["beta"].id, UUID(int=30)), (jobs["beta"].id, UUID(int=90)),
                *((jobs[f"repeat-{index}"].id, UUID(int=100 + index)) for index in range(10))}
    rows = current.all()
    assert set(rows) == expected
    assert len(rows) == current.count() == 14
    # beta's root-only outer path still belongs to a Job matching elsewhere.
    assert (jobs["beta"].id, UUID(int=90)) in set(current.all())


def test_legacy_get_matches_structured_post_membership_and_page_totals(catalog_context):
    _db, client, _jobs = catalog_context
    identities = ["jobsdb:shared", "jobsdb:other", "jobsdb:shared"]
    legacy = client.get("/api/jobs/search", params={"q": "Python",
        "source_classification_ids": identities, "employment_type_codes": ["contract"],
        "page": 2, "page_size": 2})
    structured = client.post("/api/jobs/search", json={"scope": scope(("Python", {
        "source_classification_ids": identities, "employment_type_codes": ["contract"]})),
        "retrieval_mode": "lexical", "page": 2, "page_size": 2, "include_facets": True})
    assert legacy.status_code == structured.status_code == 200
    old, new = legacy.json(), structured.json()
    assert old["total"] == new["total"] == 12
    assert old["total_pages"] == new["total_pages"] == 6
    assert len(old["jobs"]) == len(new["jobs"]) == 2
    assert old["jobs"] == new["jobs"]
    assert old["facets"] is None  # Legacy GET does not request contextual facets.
    assert new["facets"]["source_classifications"] == expected_catalog(ALL_COUNTS)


@pytest.mark.parametrize(("layers", "expected"), [
    ([("", {"source_classification_ids": ["jobsdb:root"]}),
      ("", {"source_classification_ids": ["jobsdb:other"]})], {"alpha"}),
    ([("", {"source_classification_ids": ["jobsdb:root"]}),
      ("", {"source_classification_ids": ["offertoday:shared"]})], set()),
    ([("", {"source_site": "offertoday", "source_classification_ids": ["jobsdb:shared"]})], set()),
])
def test_public_layers_can_match_different_paths_without_merging_id_groups(catalog_context, layers, expected):
    _db, client, jobs = catalog_context
    applied_scope = scope(*layers)
    post = client.post("/api/jobs/search", json={"scope": applied_scope,
        "retrieval_mode": "lexical", "include_facets": False, "page": 1, "page_size": 100})
    assert post.status_code == 200, post.text
    assert post.json()["total"] == len(expected)
    assert {row["id"] for row in post.json()["jobs"]} == {str(jobs[key].id) for key in expected}
    exported = client.post("/api/jobs/search/export", json={"scope": applied_scope, "retrieval_mode": "lexical"})
    assert exported.status_code == 200, exported.text
    rows = list(csv.DictReader(StringIO(exported.text)))
    assert len(rows) == len(expected)
    assert {row["title"] for row in rows} == expected


class _MembershipQueryVector:
    def encode(self, _text, *, normalize_embeddings):
        assert normalize_embeddings is True
        return [1.0] + [0.0] * (EMBEDDING_DIMENSIONS - 1)


@pytest.mark.parametrize("mode", ["semantic", "hybrid"])
def test_ranked_candidates_export_and_facets_keep_cross_path_intersection(catalog_context, mode):
    db, _client, jobs = catalog_context
    # beta satisfies both layers on different paths but has no embedding.
    # A lexical-only fallback must not masquerade as ranked candidates.
    extra_path = JobSourceClassificationPath(
        id=UUID(int=91), job_id=jobs["beta"].id, source_site="jobsdb",
        source_order=3, path_fingerprint=f"{91:064x}",
        is_primary=False, primary_basis=None, provenance={})
    db.add(extra_path)
    db.flush()
    db.add(JobSourceClassificationPathNode(
        path_id=extra_path.id, source_site="jobsdb", source_position=7, native_depth=3,
        source_classification_id="jobsdb:other", native_id="other", label="Additional path"))
    db.flush()
    request = JobSearchRequestSchema.model_validate({"scope": scope(
        ("Python", {"source_classification_ids": ["jobsdb:root"]}),
        ("catalog", {"source_classification_ids": ["jobsdb:other"]})),
        "retrieval_mode": mode, "page": 1, "page_size": 100, "include_facets": True})
    lexical = jobs_api._build_query_from_scope(db, request.scope).enable_eagerloads(False).with_entities(Job.id)
    assert {row.id for row in lexical.all()} == {jobs["alpha"].id, jobs["beta"].id}
    service = RetrievalService(db, query_embedding_model=_MembershipQueryVector())
    result = service.search(request)
    assert result.total == result.ranked_candidate_count == 2
    assert {row.id for row in result.jobs} == {jobs["alpha"].id, jobs["beta"].id}
    assert result.applied_scope == request.scope
    assert result.facets.source_classifications == JobSearchFacets(db).build(request.scope).source_classifications
    exported = service.export_csv(request)
    rows = list(csv.DictReader(StringIO(exported.content)))
    assert {row["title"] for row in rows} == {"alpha", "beta"}
