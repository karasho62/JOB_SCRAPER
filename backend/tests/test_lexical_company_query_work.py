"""Real PostgreSQL output parity and redundant-join regressions."""

from contextlib import contextmanager
from datetime import datetime
import os

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event, inspect
from sqlalchemy.engine import make_url
from sqlalchemy.orm import joinedload, sessionmaker

from app.api import jobs as jobs_api
from app.api.job_search_parser import parse_search_expression
from app.api.jobs_routes.search import _apply_sql_text_clauses
from app.database import Base, get_db
from app.models import Company, Job
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentTaxonomyNodeRecord,
)
from app.models.source_job_attributes import JobEmploymentType
from app.schemas.job_search import JobSearchScopeSchema, JobSearchFacetsSchema
from app.services.job_search_facets import JobSearchFacets, _scope_without_fields
from tests.db_test_helpers import bootstrap_database
from tests.test_classification_facet_catalog import seed_catalog

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def lexical_engine():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Lexical query tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield engine
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture()
def lexical_context(lexical_engine):
    db = sessionmaker(bind=lexical_engine, expire_on_commit=False)()
    jobs = seed_catalog(db)
    for row in jobs.values():
        row.posted_date = datetime(2026, 10, 8, 23, 59, 59)
        row.location = "Central, Hong Kong Island"
        row.salary_min, row.salary_max, row.salary_currency = 20000, 40000, "HKD"
        row.experience_min_years, row.experience_max_years = 2, 5
        row.company.ai_description = 'Company AI, "quoted"\nsecond line'
    jobs["manual"].posted_date = None
    jobs["manual"].salary_currency = None
    for code, parent, level in [
        ("engineering", None, "category"),
        ("language", "engineering", "technology"),
        ("python", "language", "skill"),
    ]:
        db.add(
            CurrentTaxonomyNodeRecord(
                taxonomy="skill",
                code=code,
                parent_code=parent,
                level=level,
                labels={"en": code.title()},
                sort_order=0,
                is_active=True,
                is_assignable=level == "skill",
            )
        )
        db.flush()
    db.add(
        CurrentJobSkillAssignment(
            job_id=jobs["alpha"].id,
            skill_code="python",
            source="ai_enrichment",
            provenance={},
        )
    )
    db.flush()
    # Force reads to load their own objects, not the fixture's relationship state.
    db.expunge_all()
    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: db
    try:
        with TestClient(app) as client:
            yield db, client
    finally:
        db.rollback()
        db.close()


def scope(*layers):
    return JobSearchScopeSchema.model_validate(
        {
            "layers": [
                {
                    "client_id": f"layer-{index}",
                    "text_expression": text,
                    "structured_filters": filters,
                }
                for index, (text, filters) in enumerate(layers or [("", {})])
            ]
        }
    )


def original_query(db, search_scope):
    """Frozen pre-change query; do not follow the new ID/query helper."""
    query = (
        db.query(Job, Company)
        .join(Company, Job.company_id == Company.id)
        .filter(Job.is_deleted.is_(False))
        .options(joinedload(Job.company), *jobs_api._source_attribute_load_options())
    )
    for layer in search_scope.layers:
        query = _apply_sql_text_clauses(
            query, parse_search_expression(layer.text_expression)
        )
        query = jobs_api._apply_structured_filters(query, layer.structured_filters)
    return query


class OriginalFacets(JobSearchFacets):
    def build(self, search_scope):
        # Use six independent aggregate reads as the reference for the shared CTE.
        # inheriting the optimized build would make parity checks tautological.
        return JobSearchFacetsSchema(
            sources=self._source_options(search_scope),
            employment_types=self._employment_type_options(search_scope),
            source_classifications=self._source_classification_options(search_scope),
            countries=self._country_options(search_scope),
            company_industries=self._company_industry_options(search_scope),
            employer_kinds=self._employer_kind_options(search_scope),
        )

    def _candidate_job_ids(self, search_scope, *, without_fields):
        return (
            original_query(self.db, _scope_without_fields(search_scope, without_fields))
            .enable_eagerloads(False)
            .with_entities(Job.id.label("job_id"))
            .order_by(None)
            .subquery()
        )


@contextmanager
def capture_sql(db):
    statements = []

    def capture(_connection, _cursor, statement, _parameters, _context, _many):
        if statement.lstrip().upper().startswith(("SELECT", "WITH")):
            statements.append(statement)

    event.listen(db.bind, "before_cursor_execute", capture)
    try:
        yield statements
    finally:
        event.remove(db.bind, "before_cursor_execute", capture)


def test_facets_share_one_scalar_employer_join_without_materializing_companies(lexical_context):
    db, client = lexical_context
    loaded = []

    def load(_session, instance):
        loaded.append(type(instance))

    event.listen(db, "loaded_as_persistent", load)
    try:
        with capture_sql(db) as statements:
            result = client.post(
                "/api/jobs/search/facets",
                json={
                    "scope": scope().model_dump(mode="json"),
                    "retrieval_mode": "lexical",
                },
            )
    finally:
        event.remove(db, "loaded_as_persistent", load)
    assert result.status_code == 200, result.text
    candidate_reads = [sql for sql in statements if " AS job_id" in sql]
    assert len(candidate_reads) == 1
    assert candidate_reads[0].count("JOIN companies") == 1
    assert "companies.ai_description" not in candidate_reads[0]
    assert "companies.website" not in candidate_reads[0]
    assert Company not in loaded


def test_filtered_facets_share_description_and_keep_distinct_job_counts(
    lexical_context,
):
    db, _client = lexical_context
    alpha = db.query(Job).filter_by(job_id="catalog-alpha").one()
    db.add(
        JobEmploymentType(
            job_id=alpha.id,
            employment_type_code="full_time",
            evidence_label_ids=[],
            provenance={},
        )
    )
    db.flush()
    db.expunge_all()
    selected = scope(
        (
            "Python",
            {
                "source_site": "jobsdb",
                "employment_type_codes": ["contract"],
                "source_classification_ids": ["jobsdb:shared"],
            },
        )
    )
    expected = OriginalFacets(db).build(selected)
    with capture_sql(db) as statements:
        actual = JobSearchFacets(db).build(selected)
    assert actual == expected
    assert {option.id: option.count for option in actual.sources}["jobsdb"] == 12
    assert {option.id: option.count for option in actual.employment_types}[
        "full_time"
    ] == 1
    classifications = {
        option.id: option.count for option in actual.source_classifications
    }
    assert classifications["jobsdb:root"] == classifications["jobsdb:shared"] == 12
    assert len(statements) == 4
    assert sum(sql.count("jobs.description ILIKE") for sql in statements) == 1
    assert sum(sql.count("JOIN companies") for sql in statements) == 1


@pytest.mark.parametrize(
    "layers",
    [
        (),
        (("", {"source_site": "jobsdb"}),),
        (("", {"employment_type_codes": ["contract"]}),),
    ],
)
def test_unfiltered_common_scope_also_uses_one_aggregate_statement(lexical_context, layers):
    db, _client = lexical_context
    selected = scope(*layers)
    expected = OriginalFacets(db).build(selected)
    with capture_sql(db) as statements:
        actual = JobSearchFacets(db).build(selected)
    assert actual == expected
    assert len(statements) == 4
    assert sum("facet_common_jobs" in sql for sql in statements) == 1


@pytest.mark.parametrize("endpoint", ["/api/jobs/search", "/api/jobs/search/export"])
def test_result_reads_select_company_once_and_keep_source_evidence(
    lexical_context, endpoint
):
    db, client = lexical_context
    with capture_sql(db) as statements:
        result = client.post(
            endpoint,
            json={
                "scope": scope().model_dump(mode="json"),
                "retrieval_mode": "lexical",
                "page_size": 100,
                "include_facets": False,
            },
        )
    assert result.status_code == 200, result.text
    result_reads = [
        sql
        for sql in statements
        if "JOIN companies" in sql
        and "jobs.id AS jobs_id" in sql
        and not sql.startswith("SELECT count(")
    ]
    assert len(result_reads) == 1
    assert "companies_1" not in result_reads[0]
    assert result_reads[0].count("JOIN companies") == 1
    db.expunge_all()
    for job, _company in jobs_api._build_query_from_scope(db, scope()).all():
        assert "source_classification_paths" not in inspect(job).unloaded
        assert "employment_type_assignments" not in inspect(job).unloaded
        for path in job.source_classification_paths:
            assert "nodes" not in inspect(path).unloaded
        for assignment in job.employment_type_assignments:
            assert "employment_type" not in inspect(assignment).unloaded
    if endpoint.endswith("/export"):
        assert '"Company AI, ""quoted""\nsecond line"' in result.text
        assert result.headers["X-Export-Row-Count"] == "16"
    else:
        result_jobs = result.json()["jobs"]
        alpha = next(row for row in result_jobs if row["title"] == "alpha")
        assert alpha["company_name"] == "Catalog jobsdb"
        assert alpha["source_classification_paths"]
        assert [item["code"] for item in alpha["employment_types"]] == ["contract"]


SCOPES = [
    (),
    (("Python", {}),),
    (("=Python", {}),),
    (('"Python catalog"', {}),),
    (("", {"source_site": "manual"}),),
    (("", {"employment_type_codes": ["contract", "full_time"]}),),
    (("", {"source_classification_ids": ["jobsdb:shared"]}),),
    (("", {"source_classification_ids": ["jobsdb:missing"]}),),
    (("", {"posted_date_from": "2026-10-08", "posted_date_to": "2026-10-08"}),),
    (("", {"salary_min": 30000, "salary_max": 35000}),),
    (("", {"experience_years_from": 3, "experience_years_to": 4}),),
    (("", {"region": "hong_kong_island"}),),
    (("", {"skill_ids": ["python"]}),),
    (("", {"technology_ids": ["language"]}),),
    (("", {"skill_category_ids": ["engineering"]}),),
    (("", {"skills": ["Python"]}),),
    (
        ("catalog", {"source_site": "jobsdb", "employment_type_codes": ["contract"]}),
        (
            "alpha",
            {
                "source_classification_ids": ["jobsdb:shared"],
                "salary_min": 30000,
                "posted_date_to": "2026-10-08",
                "skill_ids": ["python"],
            },
        ),
    ),
    (("no-such-description", {}),),
    (("Python", {"source_site": "jobsdb"}), ("catalog", {"source_site": "manual"})),
    (
        ("Python", {"employment_type_codes": ["contract"]}),
        ("catalog", {"employment_type_codes": ["full_time"]}),
    ),
    (("Python", {"employment_type": "Contract"}),),
    (("", {"salary_min": 0, "experience_years_from": 0}),),
]


@pytest.mark.parametrize("layers", SCOPES)
def test_complete_page_facets_and_csv_match_original_query(lexical_context, layers):
    db, _client = lexical_context
    search_scope = scope(*layers)
    expected_facets = OriginalFacets(db).build(search_scope)
    assert JobSearchFacets(db).build(search_scope) == expected_facets
    for page in (1, 2, 100):
        expected = jobs_api._build_search_response(
            original_query(db, search_scope),
            page=page,
            page_size=3,
            applied_scope=search_scope,
        )
        current = jobs_api._build_search_response(
            jobs_api._build_query_from_scope(db, search_scope),
            page=page,
            page_size=3,
            applied_scope=search_scope,
        )
        assert current.model_dump(mode="json") == expected.model_dump(mode="json")
    expected_csv = jobs_api._serialize_export_rows(
        jobs_api._build_export_rows(original_query(db, search_scope))
    )
    current_csv = jobs_api._serialize_export_rows(
        jobs_api._build_export_rows(jobs_api._build_query_from_scope(db, search_scope))
    )
    assert current_csv.encode() == expected_csv.encode()


@pytest.mark.parametrize(
    "endpoint",
    ["/api/jobs/search", "/api/jobs/search/facets", "/api/jobs/search/export"],
)
def test_unknown_skill_keeps_public_validation(lexical_context, endpoint):
    _db, client = lexical_context
    result = client.post(
        endpoint,
        json={
            "scope": scope(("", {"skill_ids": ["unknown"]})).model_dump(mode="json"),
            "retrieval_mode": "lexical",
        },
    )
    assert result.status_code == 422
