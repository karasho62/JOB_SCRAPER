from datetime import datetime

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import jobs as jobs_api
from app.database import Base
from app.database import get_db
from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.models import Company, Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.source_job_attributes import EmploymentType, JobEmploymentType
from app.models.source_job_attributes import (
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from app.schemas.job_search import (
    JobSearchFiltersSchema,
    JobSearchLayerSchema,
    JobSearchRequestSchema,
    JobSearchScopeSchema,
    JobSearchFacetsSchema,
)
from app.services.job_search_facets import JobSearchFacets
from app.services import retrieval_service as retrieval_service_module


@compiles(UUID, "sqlite")
def compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _facet_session():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            Company.__table__,
            Job.__table__,
            ManualJobEvidence.__table__,
            JobRelatedJobsSnapshot.__table__,
            JobSourceAttributeProjection.__table__,
            EmploymentType.__table__,
            JobSourceClassificationPath.__table__,
            JobSourceClassificationPathNode.__table__,
            JobEmploymentType.__table__,
            CurrentTaxonomyNodeRecord.__table__,
            CurrentTaxonomyAliasRecord.__table__,
            CurrentJobSkillAssignment.__table__,
        ],
    )
    session = sessionmaker(bind=engine, expire_on_commit=False)()
    session.add_all(
        EmploymentType(code=code, label=label, sort_order=sort_order)
        for code, label, sort_order in EMPLOYMENT_TYPE_SEEDS
    )
    session.commit()
    return session, engine


def test_employment_type_facet_keeps_complete_catalog_and_excludes_itself():
    db, engine = _facet_session()
    try:
        jobsdb = Company(
            company_id="facet-company-jobsdb",
            source_site="jobsdb",
            source_company_id="facet-company-jobsdb",
            name="JobsDB Company",
        )
        offertoday = Company(
            company_id="facet-company-offertoday",
            source_site="offertoday",
            source_company_id="facet-company-offertoday",
            name="OfferToday Company",
        )
        full_time_job = Job(
            job_id="facet-full-time",
            source_site="jobsdb",
            source_job_id="facet-full-time",
            company=jobsdb,
            title="Full-time role",
        )
        part_time_job = Job(
            job_id="facet-part-time",
            source_site="offertoday",
            source_job_id="facet-part-time",
            company=offertoday,
            title="Part-time role",
        )
        db.add_all([full_time_job, part_time_job])
        db.flush()
        db.add_all(
            [
                JobEmploymentType(
                    job_id=full_time_job.id,
                    employment_type_code="full_time",
                    evidence_label_ids=[],
                    provenance={},
                ),
                JobEmploymentType(
                    job_id=part_time_job.id,
                    employment_type_code="part_time",
                    evidence_label_ids=[],
                    provenance={},
                ),
            ]
        )
        db.commit()

        scope = JobSearchScopeSchema(
            layers=[
                JobSearchLayerSchema(
                    client_id="root",
                    structured_filters=JobSearchFiltersSchema(
                        employment_type_codes=["full_time"],
                    ),
                )
            ]
        )

        facets = JobSearchFacets(db).build(scope)
        employment_types = {option.id: option for option in facets.employment_types}

        assert list(employment_types) == [
            "full_time",
            "part_time",
            "permanent",
            "contract",
            "temporary",
            "internship",
            "freelance",
        ]
        assert employment_types["full_time"].count == 1
        assert employment_types["part_time"].count == 1
        assert employment_types["contract"].count == 0
    finally:
        db.close()
        engine.dispose()


def test_source_facet_excludes_source_but_respects_other_dimensions():
    db, engine = _facet_session()
    try:
        jobs = []
        for source_site, suffix, employment_type_code in (
            ("jobsdb", "jobsdb-full-time", "full_time"),
            ("offertoday", "offertoday-full-time", "full_time"),
            ("jobsdb", "jobsdb-part-time", "part_time"),
        ):
            company = Company(
                company_id=f"facet-company-{suffix}",
                source_site=source_site,
                source_company_id=f"facet-company-{suffix}",
                name=f"Company {suffix}",
            )
            job = Job(
                job_id=f"facet-job-{suffix}",
                source_site=source_site,
                source_job_id=f"facet-job-{suffix}",
                company=company,
                title=f"Role {suffix}",
            )
            jobs.append((job, employment_type_code))
            db.add(job)
        db.flush()
        db.add_all(
            JobEmploymentType(
                job_id=job.id,
                employment_type_code=employment_type_code,
                evidence_label_ids=[],
                provenance={},
            )
            for job, employment_type_code in jobs
        )
        db.commit()

        scope = JobSearchScopeSchema(
            layers=[
                JobSearchLayerSchema(
                    client_id="root",
                    structured_filters=JobSearchFiltersSchema(
                        source_site="jobsdb",
                        employment_type_codes=["full_time"],
                    ),
                )
            ]
        )

        sources = {
            option.id: option for option in JobSearchFacets(db).build(scope).sources
        }

        assert list(sources) == ["jobsdb", "ctgoodjobs", "offertoday", "manual"]
        assert sources["jobsdb"].count == 1
        assert sources["ctgoodjobs"].count == 0
        assert sources["offertoday"].count == 1
    finally:
        db.close()
        engine.dispose()


def test_source_classification_facet_uses_retained_paths_and_distinct_job_counts():
    db, engine = _facet_session()
    try:
        company = Company(
            company_id="facet-classification-company",
            source_site="jobsdb",
            source_company_id="facet-classification-company",
            name="Classification Company",
        )
        parent_and_child_job = Job(
            job_id="facet-classification-child",
            source_site="jobsdb",
            source_job_id="facet-classification-child",
            company=company,
            title="Backend role",
        )
        parent_only_job = Job(
            job_id="facet-classification-parent",
            source_site="jobsdb",
            source_job_id="facet-classification-parent",
            company=company,
            title="Technology role",
        )
        db.add_all([parent_and_child_job, parent_only_job])
        db.flush()
        parent_and_child_path = JobSourceClassificationPath(
            job_id=parent_and_child_job.id,
            source_site="jobsdb",
            source_order=0,
            path_fingerprint="1" * 64,
            is_primary=False,
            primary_basis=None,
            provenance={},
        )
        parent_only_path = JobSourceClassificationPath(
            job_id=parent_only_job.id,
            source_site="jobsdb",
            source_order=0,
            path_fingerprint="2" * 64,
            is_primary=False,
            primary_basis=None,
            provenance={},
        )
        db.add_all([parent_and_child_path, parent_only_path])
        db.flush()
        db.add_all(
            [
                JobSourceClassificationPathNode(
                    path_id=parent_and_child_path.id,
                    source_site="jobsdb",
                    source_position=0,
                    native_depth=0,
                    source_classification_id="jobsdb:6281",
                    native_id="6281",
                    label="Information Technology",
                ),
                JobSourceClassificationPathNode(
                    path_id=parent_and_child_path.id,
                    source_site="jobsdb",
                    source_position=1,
                    native_depth=1,
                    source_classification_id="jobsdb:6287",
                    native_id="6287",
                    label="Developers and Programmers",
                ),
                JobSourceClassificationPathNode(
                    path_id=parent_only_path.id,
                    source_site="jobsdb",
                    source_position=0,
                    native_depth=0,
                    source_classification_id="jobsdb:6281",
                    native_id="6281",
                    label="Information Technology",
                ),
            ]
        )
        db.commit()

        scope = JobSearchScopeSchema(
            layers=[
                JobSearchLayerSchema(
                    client_id="root",
                    structured_filters=JobSearchFiltersSchema(
                        source_site="jobsdb",
                        source_classification_ids=["jobsdb:6287"],
                    ),
                )
            ]
        )

        options = {
            option.id: option
            for option in JobSearchFacets(db).build(scope).source_classifications
        }

        assert list(options) == ["jobsdb:6281", "jobsdb:6287"]
        assert options["jobsdb:6281"].count == 2
        assert options["jobsdb:6287"].count == 1
        assert options["jobsdb:6287"].parent_id == "jobsdb:6281"
        assert options["jobsdb:6287"].path == (
            "Information Technology / Developers and Programmers"
        )
    finally:
        db.close()
        engine.dispose()


def test_post_job_search_returns_facets_with_results_by_default():
    db, engine = _facet_session()
    try:
        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db

        response = TestClient(app).post(
            "/api/jobs/search",
            json={
                "scope": {"layers": []},
                "page": 1,
                "page_size": 20,
            },
        )

        assert response.status_code == 200
        payload = response.json()
        assert payload["jobs"] == []
        assert payload["facets"]["employment_types"][0] == {
            "id": "full_time",
            "label": "Full-time",
            "count": 0,
            "order": 1,
            "parent_id": None,
            "level": None,
            "source": None,
            "path": None,
            "is_selectable": True,
        }
    finally:
        db.close()
        engine.dispose()


def test_post_job_search_can_omit_facets_for_pagination():
    db, engine = _facet_session()
    try:
        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db

        response = TestClient(app).post(
            "/api/jobs/search",
            json={
                "scope": {"layers": []},
                "page": 1,
                "page_size": 20,
                "include_facets": False,
            },
        )

        assert response.status_code == 200
        assert response.json()["facets"] is None
    finally:
        db.close()
        engine.dispose()


def test_post_job_search_facets_returns_contextual_catalog():
    db, engine = _facet_session()
    try:
        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db

        response = TestClient(app).post(
            "/api/jobs/search/facets",
            json={
                "scope": {"layers": []},
                "retrieval_mode": "lexical",
            },
        )

        assert response.status_code == 200
        assert response.json()["employment_types"][0] == {
            "id": "full_time",
            "label": "Full-time",
            "count": 0,
            "order": 1,
            "parent_id": None,
            "level": None,
            "source": None,
            "path": None,
            "is_selectable": True,
        }
    finally:
        db.close()
        engine.dispose()


def test_post_job_search_facets_matches_search_expression_validation():
    db, engine = _facet_session()
    try:
        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db
        client = TestClient(app)
        scope = {
            "layers": [
                {
                    "client_id": "root",
                    "text_expression": '"unterminated',
                }
            ]
        }

        search_response = client.post(
            "/api/jobs/search",
            json={"scope": scope, "include_facets": False},
        )
        facets_response = client.post(
            "/api/jobs/search/facets",
            json={"scope": scope, "retrieval_mode": "lexical"},
        )

        assert facets_response.status_code == search_response.status_code == 422
        assert facets_response.json()["detail"] == search_response.json()["detail"]
    finally:
        db.close()
        engine.dispose()


def test_text_search_matches_title_company_and_description():
    db, engine = _facet_session()
    try:
        description_company = Company(
            company_id="description-search-company",
            source_site="jobsdb",
            source_company_id="description-search-company",
            name="Ordinary Company",
        )
        metadata_company = Company(
            company_id="metadata-search-company",
            source_site="jobsdb",
            source_company_id="metadata-search-company",
            name="Needle Phrase Company",
            ai_description="Needle phrase appears in Company AI text",
        )
        unrelated_company = Company(
            company_id="unrelated-search-company",
            source_site="jobsdb",
            source_company_id="unrelated-search-company",
            name="Unrelated Corp",
        )
        db.add_all(
            [
                Job(
                    job_id="description-search-match",
                    source_site="jobsdb",
                    source_job_id="description-search-match",
                    company=description_company,
                    title="Ordinary role",
                    description="Work with the needle phrase every day.",
                ),
                Job(
                    job_id="title-company-match",
                    source_site="jobsdb",
                    source_job_id="title-company-match",
                    company=metadata_company,
                    title="Needle Phrase Specialist",
                    description="Unrelated duties only.",
                ),
                Job(
                    job_id="unrelated-non-match",
                    source_site="jobsdb",
                    source_job_id="unrelated-non-match",
                    company=unrelated_company,
                    title="Unrelated role",
                    description="Other duties only.",
                ),
            ]
        )
        db.commit()

        scope = JobSearchScopeSchema(
            layers=[
                JobSearchLayerSchema(
                    client_id="root",
                    text_expression="needle",
                )
            ]
        )
        rows = jobs_api._build_query_from_scope(db, scope).all()
        assert {job.job_id for job, _company in rows} == {
            "description-search-match",
            "title-company-match",
        }
    finally:
        db.close()
        engine.dispose()


def test_execute_search_page_returns_window_total_and_preserves_empty_pages():
    db, engine = _facet_session()
    try:
        company = Company(
            company_id="window-count-company",
            source_site="jobsdb",
            source_company_id="window-count-company",
            name="Window Count Company",
        )
        db.add_all(
            [
                Job(
                    job_id="window-oldest",
                    source_site="jobsdb",
                    source_job_id="window-oldest",
                    company=company,
                    title="Oldest",
                    posted_date=datetime(2026, 7, 1),
                ),
                Job(
                    job_id="window-middle",
                    source_site="jobsdb",
                    source_job_id="window-middle",
                    company=company,
                    title="Middle",
                    posted_date=datetime(2026, 7, 2),
                ),
                Job(
                    job_id="window-newest",
                    source_site="jobsdb",
                    source_job_id="window-newest",
                    company=company,
                    title="Newest",
                    posted_date=datetime(2026, 7, 3),
                ),
            ]
        )
        db.commit()
        query = jobs_api._build_query_from_scope(
            db,
            JobSearchScopeSchema(layers=[]),
        )
        statements: list[str] = []

        def capture_statement(_connection, _cursor, statement, *_args):
            statements.append(statement)

        event.listen(engine, "before_cursor_execute", capture_statement)
        rows, total = jobs_api.execute_search_page(
            query,
            page=1,
            page_size=2,
        )
        event.remove(engine, "before_cursor_execute", capture_statement)

        assert [job.job_id for job, _company in rows] == [
            "window-newest",
            "window-middle",
        ]
        assert total == 3
        assert any("OVER" in statement.upper() for statement in statements)
        assert not any(
            "SELECT COUNT(*) AS COUNT_1" in statement.upper()
            for statement in statements
        )

        rows, total = jobs_api.execute_search_page(
            query,
            page=3,
            page_size=2,
        )
        assert rows == []
        assert total == 3

        rows, total = jobs_api.execute_search_page(
            query.order_by(Job.title.asc()),
            page=1,
            page_size=3,
            preserve_query_order=True,
        )
        assert [job.job_id for job, _company in rows] == [
            "window-middle",
            "window-newest",
            "window-oldest",
        ]
        assert total == 3

        rows, total = jobs_api.execute_search_page(
            query.filter(Job.title == "Missing"),
            page=1,
            page_size=2,
        )
        assert rows == []
        assert total == 0
    finally:
        db.close()
        engine.dispose()


def test_semantic_and_hybrid_facets_use_the_candidate_scope_without_ranking():
    db, engine = _facet_session()
    try:
        jobsdb = Company(
            company_id="facet-candidate-jobsdb",
            source_site="jobsdb",
            source_company_id="facet-candidate-jobsdb",
            name="Candidate JobsDB Company",
        )
        ctgoodjobs = Company(
            company_id="facet-candidate-ctgoodjobs",
            source_site="ctgoodjobs",
            source_company_id="facet-candidate-ctgoodjobs",
            name="Candidate CTGoodJobs Company",
        )
        db.add_all(
            [
                Job(
                    job_id="facet-platform-role",
                    source_site="jobsdb",
                    source_job_id="facet-platform-role",
                    company=jobsdb,
                    title="Platform Engineer",
                ),
                Job(
                    job_id="facet-operations-role",
                    source_site="ctgoodjobs",
                    source_job_id="facet-operations-role",
                    company=ctgoodjobs,
                    title="Operations Analyst",
                ),
            ]
        )
        db.commit()

        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db
        client = TestClient(app)

        for retrieval_mode in ("semantic", "hybrid"):
            response = client.post(
                "/api/jobs/search/facets",
                json={
                    "scope": {
                        "layers": [
                            {
                                "client_id": "root",
                                "text_expression": "platform",
                            }
                        ]
                    },
                    "retrieval_mode": retrieval_mode,
                },
            )

            assert response.status_code == 200
            counts = {
                option["id"]: option["count"] for option in response.json()["sources"]
            }
            assert counts == {
                "jobsdb": 1,
                "ctgoodjobs": 1,
                "offertoday": 0,
                "manual": 0,
            }
    finally:
        db.close()
        engine.dispose()


def test_post_job_search_applies_layered_date_and_experience_windows(monkeypatch):
    db, engine = _facet_session()
    try:
        company = Company(
            company_id="search-window-company",
            source_site="jobsdb",
            source_company_id="search-window-company",
            name="Search Window Company",
        )
        db.add_all(
            [
                Job(
                    job_id="date-boundary-unspecified",
                    source_site="jobsdb",
                    source_job_id="date-boundary-unspecified",
                    company=company,
                    title="Unspecified entry role",
                    posted_date=datetime(2026, 7, 15, 23, 59),
                    experience_level="not_specified",
                    experience_min_years=None,
                    experience_max_years=None,
                ),
                Job(
                    job_id="date-boundary-senior",
                    source_site="jobsdb",
                    source_job_id="date-boundary-senior",
                    company=company,
                    title="Senior boundary role",
                    posted_date=datetime(2026, 7, 15, 0, 1),
                    experience_level="senior",
                    experience_min_years=5,
                    experience_max_years=8,
                ),
                Job(
                    job_id="outside-date-junior",
                    source_site="jobsdb",
                    source_job_id="outside-date-junior",
                    company=company,
                    title="Junior outside date role",
                    posted_date=datetime(2026, 7, 14, 23, 59),
                    experience_level="entry",
                    experience_min_years=1,
                    experience_max_years=2,
                ),
                Job(
                    job_id="unknown-without-entry-signal",
                    source_site="jobsdb",
                    source_job_id="unknown-without-entry-signal",
                    company=company,
                    title="Unknown experience role",
                    posted_date=datetime(2026, 7, 15, 12, 0),
                    experience_level=None,
                    experience_min_years=None,
                    experience_max_years=None,
                ),
                Job(
                    job_id="wide-range-role",
                    source_site="jobsdb",
                    source_job_id="wide-range-role",
                    company=company,
                    title="Wide range role",
                    posted_date=datetime(2026, 7, 15, 12, 30),
                    experience_level="mid_level",
                    experience_min_years=1,
                    experience_max_years=5,
                    experience_evidence=["One to five years of experience"],
                ),
            ]
        )
        db.commit()

        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db
        client = TestClient(app)

        date_response = client.post(
            "/api/jobs/search",
            json={
                "scope": {
                    "layers": [
                        {
                            "client_id": "root",
                            "structured_filters": {
                                "posted_date_from": "2026-07-15",
                                "posted_date_to": "2026-07-15",
                            },
                        }
                    ]
                },
                "include_facets": False,
            },
        )
        assert date_response.status_code == 200
        assert {job["job_id"] for job in date_response.json()["jobs"]} == {
            "date-boundary-unspecified",
            "date-boundary-senior",
            "unknown-without-entry-signal",
            "wide-range-role",
        }
        senior_payload = next(
            job
            for job in date_response.json()["jobs"]
            if job["job_id"] == "date-boundary-senior"
        )
        assert senior_payload["experience_level"] == "senior"
        assert senior_payload["experience_min_years"] == 5
        assert senior_payload["experience_max_years"] == 8

        layered_response = client.post(
            "/api/jobs/search",
            json={
                "scope": {
                    "layers": [
                        {
                            "client_id": "root",
                            "structured_filters": {
                                "posted_date_from": "2026-07-15",
                                "posted_date_to": "2026-07-15",
                            },
                        },
                        {
                            "client_id": "refine-1",
                            "structured_filters": {
                                "experience_years_from": 0,
                                "experience_years_to": 1,
                            },
                        },
                    ]
                },
                "include_facets": False,
            },
        )
        assert layered_response.status_code == 200
        assert [job["job_id"] for job in layered_response.json()["jobs"]] == [
            "date-boundary-unspecified",
            "wide-range-role",
        ]

        overlap_response = client.post(
            "/api/jobs/search",
            json={
                "scope": {
                    "layers": [
                        {
                            "client_id": "root",
                            "structured_filters": {
                                "experience_years_from": 3,
                                "experience_years_to": 4,
                            },
                        }
                    ]
                },
                "include_facets": False,
            },
        )
        assert overlap_response.status_code == 200
        assert [job["job_id"] for job in overlap_response.json()["jobs"]] == [
            "wide-range-role"
        ]
        assert overlap_response.json()["jobs"][0]["experience_evidence"] == [
            "One to five years of experience"
        ]

        overlap_scope = JobSearchScopeSchema(
            layers=[
                JobSearchLayerSchema(
                    client_id="root",
                    structured_filters=JobSearchFiltersSchema(
                        experience_years_from=3,
                        experience_years_to=4,
                    ),
                )
            ]
        )
        monkeypatch.setattr(
            jobs_api,
            "_build_export_rows",
            lambda query: [job.job_id for job, _company in query.all()],
        )
        for retrieval_mode in ("lexical", "semantic", "hybrid"):
            request = JobSearchRequestSchema(
                scope=overlap_scope,
                retrieval_mode=retrieval_mode,
                include_facets=False,
            )
            service = retrieval_service_module.RetrievalService(db)
            result = service.search(request)
            assert [job.job_id for job in result.jobs] == ["wide-range-role"]
            assert service._collect_export_rows(request) == ["wide-range-role"]

        reversed_response = client.post(
            "/api/jobs/search",
            json={
                "scope": {
                    "layers": [
                        {
                            "client_id": "root",
                            "structured_filters": {
                                "experience_years_from": 4,
                                "experience_years_to": 2,
                            },
                        }
                    ]
                },
                "include_facets": False,
            },
        )
        assert reversed_response.status_code == 422
    finally:
        db.close()
        engine.dispose()


def test_reversed_posted_date_windows_are_rejected_across_search_endpoints():
    db, engine = _facet_session()
    try:
        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db
        client = TestClient(app)
        reversed_window = {
            "posted_date_from": "2026-07-16",
            "posted_date_to": "2026-07-15",
        }

        post_scope = {
            "scope": {
                "layers": [
                    {
                        "client_id": "root",
                        "structured_filters": reversed_window,
                    }
                ]
            }
        }
        for path, payload in (
            ("/api/jobs/search", {**post_scope, "include_facets": False}),
            ("/api/jobs/search/facets", post_scope),
            ("/api/jobs/search/export", post_scope),
        ):
            response = client.post(path, json=payload)
            assert response.status_code == 422
            assert (
                "posted_date_from must be on or before posted_date_to" in response.text
            )

        legacy_response = client.get(
            "/api/jobs/search",
            params={
                "posted_date_from": "2026-07-16",
                "posted_date_to": "2026-07-15",
            },
        )
        assert legacy_response.status_code == 422
        assert (
            "posted_date_from must be on or before posted_date_to"
            in legacy_response.text
        )
    finally:
        db.close()
        engine.dispose()


def test_reversed_experience_windows_are_rejected_across_search_endpoints():
    db, engine = _facet_session()
    try:
        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db
        client = TestClient(app)
        reversed_window = {
            "experience_years_from": 4,
            "experience_years_to": 2,
        }

        post_scope = {
            "scope": {
                "layers": [
                    {
                        "client_id": "root",
                        "structured_filters": reversed_window,
                    }
                ]
            }
        }
        for path, payload in (
            ("/api/jobs/search", {**post_scope, "include_facets": False}),
            ("/api/jobs/search/facets", post_scope),
            ("/api/jobs/search/export", post_scope),
        ):
            response = client.post(path, json=payload)
            assert response.status_code == 422
            assert (
                "experience_years_from must be less than or equal to experience_years_to"
                in response.text
            )

        legacy_response = client.get(
            "/api/jobs/search",
            params={
                "experience_years_from": 4,
                "experience_years_to": 2,
            },
        )
        assert legacy_response.status_code == 422
        assert (
            "experience_years_from must be less than or equal to experience_years_to"
            in legacy_response.text
        )
    finally:
        db.close()
        engine.dispose()


def test_semantic_post_uses_candidate_scope_for_facets(monkeypatch):
    captured = {}

    class _EmptyQuery:
        def order_by(self, *_args, **_kwargs):
            return self

        def limit(self, *_args, **_kwargs):
            return self

        def all(self):
            return []

    monkeypatch.setattr(
        retrieval_service_module,
        "build_lexical_query",
        lambda _db, _scope: _EmptyQuery(),
    )
    monkeypatch.setattr(
        retrieval_service_module.RetrievalService,
        "_resolve_meilisearch_service",
        lambda _self: None,
    )

    def fake_build_facets(_service, scope):
        captured["facet_scope"] = scope
        return JobSearchFacetsSchema()

    monkeypatch.setattr(JobSearchFacets, "build", fake_build_facets)

    async def fake_retrieval_api(request, *, layer_summaries):
        return retrieval_service_module.RetrievalService(object()).search(
            request,
            layer_summaries=layer_summaries,
        )

    monkeypatch.setattr(jobs_api, "_search_via_retrieval_api", fake_retrieval_api)

    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: object()
    response = TestClient(app).post(
        "/api/jobs/search",
        json={
            "scope": {
                "layers": [
                    {
                        "client_id": "root",
                        "text_expression": "jobsdb",
                        "structured_filters": {"source_site": "jobsdb"},
                    },
                    {
                        "client_id": "refine-1",
                        "text_expression": "platform engineer",
                        "structured_filters": {"employment_type_codes": ["full_time"]},
                    },
                ]
            },
            "retrieval_mode": "semantic",
            "include_facets": True,
        },
    )

    assert response.status_code == 200
    assert response.json()["applied_scope"]["layers"][-1]["text_expression"] == (
        "platform engineer"
    )
    assert captured["facet_scope"].layers[0].text_expression == "jobsdb"
    assert captured["facet_scope"].layers[-1].text_expression == ""


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {
            "jobs": [],
            "total": 0,
            "page": 1,
            "page_size": 20,
            "total_pages": 0,
            "result_kind": "unknown",
        },
    ],
)
def test_semantic_post_maps_invalid_retrieval_response(monkeypatch, payload):
    class FakeRetrievalClient:
        def __init__(self, **_kwargs):
            pass

        async def search_jobs(self, _payload):
            return payload

    monkeypatch.setattr(jobs_api, "RetrievalClient", FakeRetrievalClient)

    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: object()
    response = TestClient(app).post(
        "/api/jobs/search",
        json={"scope": {"layers": []}, "retrieval_mode": "semantic"},
    )

    assert response.status_code == 502
    assert response.json()["detail"] == {
        "code": "retrieval_api_invalid_response",
        "message": "Retrieval API returned an invalid search response",
    }


def test_semantic_post_preserves_valid_retrieval_response(monkeypatch):
    payload = {
        "jobs": [],
        "total": 0,
        "page": 1,
        "page_size": 20,
        "total_pages": 0,
        "result_kind": "ranked",
        "result_limit": 1000,
        "ranked_candidate_count": 0,
    }

    class FakeRetrievalClient:
        def __init__(self, **_kwargs):
            pass

        async def search_jobs(self, _payload):
            return payload

    monkeypatch.setattr(jobs_api, "RetrievalClient", FakeRetrievalClient)

    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: object()
    response = TestClient(app).post(
        "/api/jobs/search",
        json={"scope": {"layers": []}, "retrieval_mode": "semantic"},
    )

    assert response.status_code == 200
    response_payload = response.json()
    assert all(response_payload[key] == value for key, value in payload.items())


@pytest.mark.parametrize(
    "freshness", ("omitted", None, "current", "stale", "not_enriched", "future")
)
def test_ranked_proxy_card_freshness_is_additive_and_validated(monkeypatch, freshness):
    from uuid import uuid4

    card = {
        "id": str(uuid4()),
        "job_id": "proxy-freshness",
        "title": "Proxy freshness role",
    }
    if freshness != "omitted":
        card["job_intelligence_freshness"] = freshness
    payload = {
        "jobs": [card],
        "total": 1,
        "page": 1,
        "page_size": 20,
        "total_pages": 1,
        "result_kind": "ranked",
        "result_limit": 1000,
        "ranked_candidate_count": 1,
    }

    class FakeRetrievalClient:
        def __init__(self, **_kwargs):
            pass

        async def search_jobs(self, _payload):
            return payload

    monkeypatch.setattr(jobs_api, "RetrievalClient", FakeRetrievalClient)
    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: object()
    response = TestClient(app).post(
        "/api/jobs/search",
        json={
            "scope": {"layers": []},
            "retrieval_mode": "semantic",
        },
    )
    if freshness == "future":
        assert response.status_code == 502
        assert response.json()["detail"]["code"] == "retrieval_api_invalid_response"
    else:
        assert response.status_code == 200
        assert response.json()["jobs"][0]["job_intelligence_freshness"] == (
            None if freshness == "omitted" else freshness
        )


def test_query_embedding_model_provider_initializes_once_across_threads():
    from concurrent.futures import ThreadPoolExecutor

    calls = 0
    model = object()

    def factory():
        nonlocal calls
        calls += 1
        return model

    provider = retrieval_service_module.QueryEmbeddingModelProvider(factory=factory)
    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(lambda _index: provider.get(), range(32)))

    assert calls == 1
    assert all(result is model for result in results)


def test_raw_source_classification_codes_resolve_in_facets_filters_search_and_detail():
    from app.models.current_taxonomy import CURRENT_TAXONOMY_TABLES
    from app.models.source_classification import SourceClassification
    from app.models.source_job_attributes import SOURCE_JOB_ATTRIBUTE_TABLES
    from app.search.classification_catalog import invalidate_classification_catalog_cache
    from app.search.meilisearch_service import (
        build_source_classification_facet_entries,
        resolve_source_classification_label,
    )
    from app.services.job_detail_read_service import reset_table_existence_cache

    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            Company.__table__,
            Job.__table__,
            ManualJobEvidence.__table__,
            JobRelatedJobsSnapshot.__table__,
            *SOURCE_JOB_ATTRIBUTE_TABLES,
            *CURRENT_TAXONOMY_TABLES,
            SourceClassification.__table__,
        ],
    )
    db = sessionmaker(bind=engine, expire_on_commit=False)()
    invalidate_classification_catalog_cache(engine)
    reset_table_existence_cache()
    try:
        samples = (
            ("jobmarket_hk", "11", "Information Technology"),
            ("jobmarket_hk", "21", "Telecommunications"),
            ("recruit_hk", "26000", "Information Technology (IT)"),
            ("links_international", "3155", "Human Resources"),
        )
        jobs = []
        for idx, (source_site, native_id, _expected_label) in enumerate(samples):
            company = Company(
                company_id=f"raw-cls-co-{idx}",
                source_site=source_site,
                source_company_id=f"raw-cls-co-{idx}",
                name=f"Raw Classification Co {idx}",
            )
            db.add(company)
            db.flush()
            job = Job(
                job_id=f"{source_site}:raw-{idx}",
                source_site=source_site,
                source_job_id=f"raw-{idx}",
                company_id=company.id,
                title=f"Role {native_id}",
                description="Python role",
            )
            db.add(job)
            db.flush()
            jobs.append(job)
            db.add(
                JobSourceAttributeProjection(
                    job_id=job.id,
                    source_site=source_site,
                    evidence_hash="a" * 64,
                )
            )

            path = JobSourceClassificationPath(
                job_id=job.id,
                source_site=source_site,
                source_order=0,
                path_fingerprint=f"{idx + 1:064x}",
                is_primary=False,
                primary_basis=None,
                provenance={},
            )
            db.add(path)
            db.flush()
            db.add(
                JobSourceClassificationPathNode(
                    path_id=path.id,
                    source_site=source_site,
                    source_position=0,
                    native_depth=0,
                    source_classification_id=f"{source_site}:{native_id}",
                    native_id=native_id,
                    label=native_id,
                )
            )
            # Simulate poisoned source_classifications rows where ingest stored raw codes.
            if idx < 2:
                db.add(
                    SourceClassification(
                        source_site=source_site,
                        classification_id=f"{source_site}:{native_id}",
                        native_id=native_id,
                        label=native_id,
                        depth=0,
                        is_top_level=True,
                        is_active=True,
                        query_metadata={},
                    )
                )
        db.commit()

        for source_site, native_id, expected_label in samples:
            cls_id = f"{source_site}:{native_id}"
            assert resolve_source_classification_label(cls_id, native_id, native_id) == expected_label
            assert resolve_source_classification_label(cls_id, native_id, None) == expected_label

        entries = build_source_classification_facet_entries(db)
        by_id = {entry["id"]: entry for entry in entries}
        for source_site, native_id, expected_label in samples:
            cls_id = f"{source_site}:{native_id}"
            assert by_id[cls_id]["label"] == expected_label
            assert by_id[cls_id]["path"] == expected_label

        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db
        with TestClient(app) as client:
            filters_res = client.get("/api/jobs/filters")
            assert filters_res.status_code == 200
            filter_by_id = {
                item["id"]: item for item in filters_res.json()["source_classifications"]
            }
            for source_site, native_id, expected_label in samples:
                assert filter_by_id[f"{source_site}:{native_id}"]["label"] == expected_label

            facets_res = client.post(
                "/api/jobs/search/facets",
                json={"scope": {"layers": []}, "retrieval_mode": "lexical"},
            )
            assert facets_res.status_code == 200
            facet_by_id = {
                item["id"]: item for item in facets_res.json()["source_classifications"]
            }
            for source_site, native_id, expected_label in samples:
                assert facet_by_id[f"{source_site}:{native_id}"]["label"] == expected_label

            search_res = client.post(
                "/api/jobs/search",
                json={
                    "scope": {"layers": []},
                    "retrieval_mode": "lexical",
                    "include_facets": False,
                },
            )
            assert search_res.status_code == 200
            card_by_job_id = {item["job_id"]: item for item in search_res.json()["jobs"]}
            for job, (_source_site, _native_id, expected_label) in zip(jobs, samples, strict=False):
                node = card_by_job_id[job.job_id]["source_classification_paths"][0]["nodes"][0]
                assert node["label"] == expected_label

                detail_res = client.get(f"/api/jobs/{job.id}")
                assert detail_res.status_code == 200
                detail_node = detail_res.json()["source_classification_paths"][0]["nodes"][0]
                assert detail_node["label"] == expected_label
    finally:
        invalidate_classification_catalog_cache(engine)
        reset_table_existence_cache()
        db.close()
        engine.dispose()


def test_issue61_level_only_enriched_jobs_participate_in_experience_year_search(monkeypatch):
    from app.search.meilisearch_service import _experience_filter_expression

    db, engine = _facet_session()
    try:
        company = Company(
            company_id="co-exp-61",
            source_site="jobsdb",
            source_company_id="co-exp-61",
            name="ExpCo",
        )
        db.add(company)
        db.flush()
        db.add_all(
            [
                Job(
                    job_id="lead-level-null-bounds",
                    source_site="jobsdb",
                    source_job_id="lead-level-null-bounds",
                    company=company,
                    title="SAP Project Management Lead",
                    experience_level="lead_level",
                    experience_min_years=None,
                    experience_max_years=None,
                ),
                Job(
                    job_id="senior-level-null-bounds",
                    source_site="jobsdb",
                    source_job_id="senior-level-null-bounds",
                    company=company,
                    title="Senior Engineer",
                    experience_level="senior_level",
                    experience_min_years=None,
                    experience_max_years=None,
                ),
                Job(
                    job_id="mid-level-null-bounds",
                    source_site="jobsdb",
                    source_job_id="mid-level-null-bounds",
                    company=company,
                    title="Mid Engineer",
                    experience_level="mid_level",
                    experience_min_years=None,
                    experience_max_years=None,
                ),
                Job(
                    job_id="entry-level-null-bounds",
                    source_site="jobsdb",
                    source_job_id="entry-level-null-bounds",
                    company=company,
                    title="Entry Analyst",
                    experience_level="entry_level",
                    experience_min_years=None,
                    experience_max_years=None,
                ),
                Job(
                    job_id="not-specified-null-bounds",
                    source_site="jobsdb",
                    source_job_id="not-specified-null-bounds",
                    company=company,
                    title="Unspecified Role",
                    experience_level="not_specified",
                    experience_min_years=None,
                    experience_max_years=None,
                ),
                Job(
                    job_id="unknown-null-bounds",
                    source_site="jobsdb",
                    source_job_id="unknown-null-bounds",
                    company=company,
                    title="Unenriched Role",
                    experience_level=None,
                    experience_min_years=None,
                    experience_max_years=None,
                ),
                Job(
                    job_id="explicit-override-bounds",
                    source_site="jobsdb",
                    source_job_id="explicit-override-bounds",
                    company=company,
                    title="Explicit 2-4 Lead",
                    experience_level="lead_level",
                    experience_min_years=2,
                    experience_max_years=4,
                ),
            ]
        )
        db.commit()

        monkeypatch.setattr(
            jobs_api,
            "_build_export_rows",
            lambda query: [job.job_id for job, _company in query.all()],
        )

        cases = [
            ((0, 1), {"entry-level-null-bounds", "not-specified-null-bounds"}),
            ((3, 4), {"mid-level-null-bounds", "explicit-override-bounds"}),
            ((5, 6), {"senior-level-null-bounds", "mid-level-null-bounds"}),
            ((7, 10), {"lead-level-null-bounds", "senior-level-null-bounds"}),
            ((7, None), {"lead-level-null-bounds", "senior-level-null-bounds"}),
            (
                (0, 20),
                {
                    "lead-level-null-bounds",
                    "senior-level-null-bounds",
                    "mid-level-null-bounds",
                    "entry-level-null-bounds",
                    "not-specified-null-bounds",
                    "explicit-override-bounds",
                },
            ),
        ]

        for (years_from, years_to), expected_ids in cases:
            scope = JobSearchScopeSchema(
                layers=[
                    JobSearchLayerSchema(
                        client_id="root",
                        structured_filters=JobSearchFiltersSchema(
                            experience_years_from=years_from,
                            experience_years_to=years_to,
                        ),
                    )
                ]
            )
            for retrieval_mode in ("lexical", "semantic", "hybrid"):
                request = JobSearchRequestSchema(
                    scope=scope,
                    retrieval_mode=retrieval_mode,
                    include_facets=False,
                )
                service = retrieval_service_module.RetrievalService(db)
                result = service.search(request)
                assert {job.job_id for job in result.jobs} == expected_ids
                assert set(service._collect_export_rows(request)) == expected_ids

        meili_expr = _experience_filter_expression(7, 10)
        assert '"lead_level"' in meili_expr
        assert '"senior_level"' in meili_expr
        assert '"mid_level"' not in meili_expr
        assert '"not_specified"' not in meili_expr
    finally:
        db.close()
        engine.dispose()


def test_get_filter_options_passes_country_context_for_sg_location_hierarchy():
    db, engine = _facet_session()
    try:
        company = Company(
            company_id="co-loc-sg",
            source_site="jobstreet_sg",
            source_company_id="co-loc-sg",
            name="SG Co",
        )
        db.add(company)
        db.flush()
        db.add_all(
            [
                Job(
                    job_id="sg-admiralty",
                    source_site="jobstreet_sg",
                    source_job_id="sg-admiralty",
                    country_code="SG",
                    company=company,
                    title="SG Admiralty Role",
                    location="Admiralty",
                ),
                Job(
                    job_id="sg-city-hall",
                    source_site="jobstreet_sg",
                    source_job_id="sg-city-hall",
                    country_code="SG",
                    company=company,
                    title="SG City Hall Role",
                    location="City Hall",
                ),
                Job(
                    job_id="sg-jurong-east",
                    source_site="jobstreet_sg",
                    source_job_id="sg-jurong-east",
                    country_code="SG",
                    company=company,
                    title="SG Jurong Role",
                    location="Jurong East",
                ),
                Job(
                    job_id="hk-central-western",
                    source_site="jobsdb",
                    source_job_id="hk-central-western",
                    country_code="HK",
                    company=company,
                    title="HK Central Role",
                    location="Central and Western District",
                ),
            ]
        )
        db.commit()

        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db
        with TestClient(app) as client:
            res = client.get(
                "/api/jobs/filters",
                params={"include_source_classifications": "false"},
            )
            assert res.status_code == 200
            by_region = {
                item["region"]: set(item["districts"])
                for item in res.json()["location_hierarchy"]
            }
            assert "Admiralty" in by_region["North"]
            assert "City Hall" in by_region["Central"]
            assert "Jurong East" in by_region["West"]
            assert "Central and Western District" in by_region["Hong Kong Island"]
    finally:
        db.close()
        engine.dispose()
