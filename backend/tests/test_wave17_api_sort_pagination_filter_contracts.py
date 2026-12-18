"""Wave 17C contract tests for job search and companies sorting, tie-breakers, pagination, and multi-filters (Refs #628)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime, timedelta, timezone
from typing import Any, cast
from uuid import UUID, uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import companies as companies_api
from app.api import jobs as jobs_api
from app.data.company_industries import reconcile_company_industry_taxonomy
from app.database import Base, get_db
from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.models import CanonicalEmployer, Company, CompanyIndustry, Job
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from app.services import retrieval_service as retrieval_service_module


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


def _build_api_test_env() -> tuple[Any, sessionmaker[Session], TestClient]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            CompanyIndustry.__table__,
            CanonicalEmployer.__table__,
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
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    with factory() as db:
        reconcile_company_industry_taxonomy(db)
        db.add_all(
            [
                EmploymentType(code=code, label=label, sort_order=order)
                for code, label, order in EMPLOYMENT_TYPE_SEEDS
            ]
        )
        db.commit()

    app = FastAPI()
    app.include_router(companies_api.router, prefix="/api")
    app.include_router(jobs_api.router, prefix="/api")

    def _override_db() -> Iterator[Session]:
        with factory() as session:
            yield session

    app.dependency_overrides[get_db] = _override_db
    return engine, factory, TestClient(app)


def test_companies_list_status_ordering_tie_breakers_projections_and_pagination(
    monkeypatch: Any,
) -> None:
    monkeypatch.setattr(retrieval_service_module, "MeilisearchSyncService", lambda: None)
    engine, factory, client = _build_api_test_env()
    try:
        t_tie = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
        t_newest = datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc)
        t_oldest = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

        id_low = UUID("00000000-0000-0000-0000-000000000010")
        id_high = UUID("00000000-0000-0000-0000-000000000020")
        id_ready = UUID("00000000-0000-0000-0000-000000000030")
        id_pending_old = UUID("00000000-0000-0000-0000-000000000040")

        with factory() as db:
            db.add_all(
                [
                    Company(
                        id=cast(Any, id_low),
                        company_id="co-low",
                        source_site="jobsdb",
                        source_company_id="co-low",
                        name="Pending Low",
                        location="Hong Kong",
                        ai_description=None,
                        created_at=t_tie,
                    ),
                    Company(
                        id=cast(Any, id_high),
                        company_id="co-high",
                        source_site="jobsdb",
                        source_company_id="co-high",
                        name="Pending High",
                        location="Central",
                        ai_description="   ",
                        created_at=t_tie,
                    ),
                    Company(
                        id=cast(Any, id_pending_old),
                        company_id="co-old",
                        source_site="jobsdb",
                        source_company_id="co-old",
                        name="Pending Oldest",
                        ai_description=None,
                        created_at=t_oldest,
                    ),
                    Company(
                        id=cast(Any, id_ready),
                        company_id="co-ready",
                        source_site="jobsdb",
                        source_company_id="co-ready",
                        name="Ready Newest",
                        ai_description="Established enterprise software vendor.",
                        created_at=t_newest,
                    ),
                    Company(
                        id=cast(Any, uuid4()),
                        company_id="co-deleted",
                        source_site="jobsdb",
                        source_company_id="co-deleted",
                        name="Deleted Co",
                        ai_description=None,
                        is_deleted=True,
                        created_at=t_newest,
                    ),
                ]
            )
            db.commit()

        # Under status=all, pending companies sort before ready even when ready is newer,
        # and equal created_at rows break ties deterministically by id DESC.
        all_full = client.get("/api/companies", params={"status": "all", "page_size": 10})
        assert all_full.status_code == 200
        body = all_full.json()
        assert body["total"] == 4
        assert body["total_pages"] == 1
        assert [item["name"] for item in body["items"]] == [
            "Pending High",
            "Pending Low",
            "Pending Oldest",
            "Ready Newest",
        ]
        assert "canonical_employer_name" in body["items"][0]
        assert "linked_companies" in body["items"][0]

        # Lookup projection defaults to status=all and returns slim lookup rows without canonical metadata.
        p1 = client.get("/api/companies", params={"projection": "lookup", "page": 1, "page_size": 2})
        p2 = client.get("/api/companies", params={"projection": "lookup", "page": 2, "page_size": 2})
        p_beyond = client.get("/api/companies", params={"projection": "lookup", "page": 9, "page_size": 2})
        assert p1.status_code == 200 and p2.status_code == 200 and p_beyond.status_code == 200
        assert [item["name"] for item in p1.json()["items"]] == ["Pending High", "Pending Low"]
        assert [item["name"] for item in p2.json()["items"]] == ["Pending Oldest", "Ready Newest"]
        assert set(p1.json()["items"][0].keys()) == {"id", "name", "location"}
        assert p_beyond.json()["items"] == []
        assert p_beyond.json()["total"] == 4
        assert p_beyond.json()["total_pages"] == 2

        ready_only = client.get("/api/companies", params={"status": "ready"})
        assert ready_only.status_code == 200
        assert [item["name"] for item in ready_only.json()["items"]] == ["Ready Newest"]
    finally:
        engine.dispose()


def test_companies_list_multi_filters_like_escaping_and_country_fallback(
    monkeypatch: Any,
) -> None:
    monkeypatch.setattr(retrieval_service_module, "MeilisearchSyncService", lambda: None)
    engine, factory, client = _build_api_test_env()
    try:
        with factory() as db:
            emp_direct = CanonicalEmployer(
                id=cast(Any, uuid4()),
                canonical_name="Alpha Holdings Group",
                normalized_key="alpha holdings",
                employer_kind="direct",
                primary_industry_code="tech_enterprise_saas",
            )
            emp_agency = CanonicalEmployer(
                id=cast(Any, uuid4()),
                canonical_name="Beta Talent Recruitment",
                normalized_key="beta talent",
                employer_kind="agency",
                primary_industry_code="recruitment_staffing",
            )
            emp_sg = CanonicalEmployer(
                id=cast(Any, uuid4()),
                canonical_name="Merlion Cloud",
                normalized_key="merlion cloud",
                employer_kind="direct",
                primary_industry_code="tech_enterprise_saas",
            )
            db.add_all([emp_direct, emp_agency, emp_sg])
            db.flush()

            co_alpha_hk = Company(
                id=cast(Any, uuid4()),
                company_id="jobsdb:alpha-hk",
                source_site="jobsdb",
                source_company_id="alpha-hk",
                name="Alpha (HK) Ltd",
                canonical_employer_id=emp_direct.id,
            )
            co_alpha_sg = Company(
                id=cast(Any, uuid4()),
                company_id="jobstreet_sg:alpha-sg",
                source_site="jobstreet_sg",
                source_company_id="alpha-sg",
                name="Alpha Pte Ltd",
                canonical_employer_id=emp_direct.id,
            )
            co_agency = Company(
                id=cast(Any, uuid4()),
                company_id="jobsdb:beta-agency",
                source_site="jobsdb",
                source_company_id="beta-agency",
                name="Beta Staffing",
                canonical_employer_id=emp_agency.id,
            )
            co_literal = Company(
                id=cast(Any, uuid4()),
                company_id="jobsdb:literal-pct",
                source_site="jobsdb",
                source_company_id="literal-pct",
                name="100% Data_Ops",
                canonical_employer_id=None,
            )
            co_wildcard_decoy = Company(
                id=cast(Any, uuid4()),
                company_id="jobsdb:decoy-pct",
                source_site="jobsdb",
                source_company_id="decoy-pct",
                name="1000 DataXOps",
                canonical_employer_id=None,
            )
            co_sg_only = Company(
                id=cast(Any, uuid4()),
                company_id="jobstreet_sg:merlion",
                source_site="jobstreet_sg",
                source_company_id="merlion",
                name="Merlion SG",
                canonical_employer_id=emp_sg.id,
            )
            db.add_all([co_alpha_hk, co_alpha_sg, co_agency, co_literal, co_wildcard_decoy, co_sg_only])
            db.flush()

            db.add_all(
                [
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobsdb:j-alpha-hk",
                        source_site="jobsdb",
                        source_job_id="j-alpha-hk",
                        title="Platform Engineer",
                        company_id=co_alpha_hk.id,
                        country_code="HK",
                    ),
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobstreet_sg:j-sg",
                        source_site="jobstreet_sg",
                        source_job_id="j-sg",
                        title="SG Engineer",
                        company_id=co_sg_only.id,
                        country_code="SG",
                    ),
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobsdb:j-sg-deleted-hk",
                        source_site="jobsdb",
                        source_job_id="j-sg-deleted-hk",
                        title="Deleted HK Job",
                        company_id=co_sg_only.id,
                        country_code="HK",
                        is_deleted=True,
                    ),
                ]
            )
            db.commit()

        # Full projection searches CanonicalEmployer.canonical_name and collapses siblings; lookup matches Company.name only.
        full_canon = client.get("/api/companies", params={"q": "Alpha Holdings Group", "status": "all"})
        lookup_canon = client.get(
            "/api/companies",
            params={"q": "Alpha Holdings Group", "projection": "lookup"},
        )
        assert full_canon.status_code == 200 and lookup_canon.status_code == 200
        assert full_canon.json()["total"] == 1
        assert full_canon.json()["items"][0]["canonical_employer_name"] == "Alpha Holdings Group"
        assert lookup_canon.json()["total"] == 0

        # Literal LIKE escaping ensures '%' and '_' do not match arbitrary characters.
        literal_res = client.get("/api/companies", params={"q": "100% Data_", "status": "all"})
        assert [item["name"] for item in literal_res.json()["items"]] == ["100% Data_Ops"]

        # Direct filter includes unlinked canonical_employer_id=None and excludes agency;
        # L1 industry_code="technology_software" matches L2 descendant tech_enterprise_saas;
        # country_code="HK" matches default-HK jobsdb company without jobs while excluding SG-only company.
        combo = client.get(
            "/api/companies",
            params={
                "status": "all",
                "employer_kind": "direct",
                "industry_code": "technology_software",
                "country_code": "HK",
            },
        )
        assert combo.status_code == 200
        assert combo.json()["total"] == 1
        assert combo.json()["items"][0]["canonical_employer_name"] == "Alpha Holdings Group"

        direct_hk = client.get(
            "/api/companies",
            params={"status": "all", "employer_kind": "direct", "country_code": "HK"},
        )
        direct_hk_names = {item["name"] for item in direct_hk.json()["items"]}
        assert "100% Data_Ops" in direct_hk_names
        assert "Beta Staffing" not in direct_hk_names
        assert "Merlion SG" not in direct_hk_names
    finally:
        engine.dispose()


def test_jobs_list_and_search_sort_tie_breakers_nulls_last_and_page_boundaries(
    monkeypatch: Any,
) -> None:
    monkeypatch.setattr(retrieval_service_module, "MeilisearchSyncService", lambda: None)
    engine, factory, client = _build_api_test_env()
    try:
        t_tie = datetime(2026, 12, 5, 10, 0, tzinfo=timezone.utc)
        t_older = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
        with factory() as db:
            co = Company(
                id=cast(Any, uuid4()),
                company_id="jobsdb:co-sort",
                source_site="jobsdb",
                source_company_id="co-sort",
                name="Sort Co",
            )
            db.add(co)
            db.flush()

            db.add_all(
                [
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobsdb:30",
                        source_site="jobsdb",
                        source_job_id="30",
                        title="Role JobsDB 30",
                        company_id=co.id,
                        country_code="HK",
                        posted_date=t_tie,
                        created_at=t_tie,
                        normalized_monthly_salary_min=40000,
                        normalized_monthly_salary_max=50000,
                        experience_min_years=3,
                    ),
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="ctgoodjobs:20",
                        source_site="ctgoodjobs",
                        source_job_id="20",
                        title="Role CT 20",
                        company_id=co.id,
                        country_code="HK",
                        posted_date=t_tie,
                        created_at=t_tie,
                        normalized_monthly_salary_min=40000,
                        normalized_monthly_salary_max=50000,
                        experience_min_years=3,
                    ),
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobsdb:10",
                        source_site="jobsdb",
                        source_job_id="10",
                        title="Role JobsDB 10",
                        company_id=co.id,
                        country_code="HK",
                        posted_date=t_tie,
                        created_at=t_tie,
                        normalized_monthly_salary_min=40000,
                        normalized_monthly_salary_max=50000,
                        experience_min_years=3,
                    ),
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobsdb:40",
                        source_site="jobsdb",
                        source_job_id="40",
                        title="Role Lower Salary Older",
                        company_id=co.id,
                        country_code="HK",
                        posted_date=t_older,
                        created_at=t_older,
                        normalized_monthly_salary_min=20000,
                        normalized_monthly_salary_max=25000,
                        experience_min_years=1,
                    ),
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobsdb:50",
                        source_site="jobsdb",
                        source_job_id="50",
                        title="Role Null Sort Fields",
                        company_id=co.id,
                        country_code="HK",
                        posted_date=None,
                        created_at=t_older - timedelta(days=1),
                        normalized_monthly_salary_min=None,
                        normalized_monthly_salary_max=None,
                        experience_min_years=None,
                    ),
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobsdb:99",
                        source_site="jobsdb",
                        source_job_id="99",
                        title="Deleted Role",
                        company_id=co.id,
                        country_code="HK",
                        posted_date=t_tie + timedelta(days=1),
                        created_at=t_tie + timedelta(days=1),
                        is_deleted=True,
                    ),
                ]
            )
            db.commit()

        # GET /api/jobs excludes deleted rows and preserves tie-breakers across skip/limit.
        list_page = client.get("/api/jobs", params={"skip": 0, "limit": 3})
        assert list_page.status_code == 200
        assert [row["job_id"] for row in list_page.json()] == [
            "ctgoodjobs:20",
            "jobsdb:10",
            "jobsdb:30",
        ]
        assert client.get("/api/jobs", params={"skip": 10, "limit": 5}).json() == []

        # Consecutive pages partition cleanly with zero overlap/gaps, and beyond-last-page retains total.
        expected_desc = ["ctgoodjobs:20", "jobsdb:10", "jobsdb:30", "jobsdb:40", "jobsdb:50"]
        p1 = client.get("/api/jobs/search", params={"sort_by": "", "page": 1, "page_size": 2, "fold_duplicates": False}).json()
        p2 = client.get("/api/jobs/search", params={"sort_by": "posted_date_desc", "page": 2, "page_size": 2, "fold_duplicates": False}).json()
        p3 = client.get("/api/jobs/search", params={"sort_by": "posted_date_desc", "page": 3, "page_size": 2, "fold_duplicates": False}).json()
        p_over = client.get("/api/jobs/search", params={"sort_by": "posted_date_desc", "page": 8, "page_size": 2, "fold_duplicates": False}).json()

        seen_ids = [j["job_id"] for j in (*p1["jobs"], *p2["jobs"], *p3["jobs"])]
        assert seen_ids == expected_desc
        assert p1["total"] == 5 and p1["total_pages"] == 3
        assert p_over["jobs"] == [] and p_over["total"] == 5 and p_over["total_pages"] == 3

        # NULLS LAST holds on every ascending and descending sort key.
        for sort_key, expected_first_and_last in (
            ("posted_date_asc", ("jobsdb:40", "jobsdb:50")),
            ("salary_desc", ("ctgoodjobs:20", "jobsdb:50")),
            ("salary_asc", ("jobsdb:40", "jobsdb:50")),
            ("experience_asc", ("jobsdb:40", "jobsdb:50")),
            ("experience_desc", ("ctgoodjobs:20", "jobsdb:50")),
        ):
            res = client.get(
                "/api/jobs/search",
                params={"sort_by": sort_key, "page": 1, "page_size": 10, "fold_duplicates": False},
            )
            assert res.status_code == 200
            ids = [j["job_id"] for j in res.json()["jobs"]]
            assert (ids[0], ids[-1]) == expected_first_and_last
    finally:
        engine.dispose()


def test_jobs_search_multi_filter_intersection_multilayer_or_and_duplicate_folding(
    monkeypatch: Any,
) -> None:
    monkeypatch.setattr(retrieval_service_module, "MeilisearchSyncService", lambda: None)
    engine, factory, client = _build_api_test_env()
    try:
        with factory() as db:
            emp_direct = CanonicalEmployer(
                id=cast(Any, uuid4()),
                canonical_name="Nova Systems",
                normalized_key="nova systems",
                employer_kind="direct",
                primary_industry_code="tech_enterprise_saas",
            )
            emp_agency = CanonicalEmployer(
                id=cast(Any, uuid4()),
                canonical_name="Apex Recruiting",
                normalized_key="apex recruiting",
                employer_kind="agency",
                primary_industry_code="recruitment_staffing",
            )
            db.add_all([emp_direct, emp_agency])
            db.flush()

            co_hk_jobsdb = Company(
                id=cast(Any, uuid4()),
                company_id="jobsdb:nova-hk",
                source_site="jobsdb",
                source_company_id="nova-hk",
                name="Nova HK Ltd",
                canonical_employer_id=emp_direct.id,
            )
            co_hk_linkedin = Company(
                id=cast(Any, uuid4()),
                company_id="linkedin:nova-hk",
                source_site="linkedin",
                source_company_id="nova-hk",
                name="Nova Systems Limited",
                canonical_employer_id=emp_direct.id,
            )
            co_sg = Company(
                id=cast(Any, uuid4()),
                company_id="jobstreet_sg:nova-sg",
                source_site="jobstreet_sg",
                source_company_id="nova-sg",
                name="Nova Singapore Pte Ltd",
                canonical_employer_id=emp_direct.id,
            )
            co_agency = Company(
                id=cast(Any, uuid4()),
                company_id="jobsdb:apex",
                source_site="jobsdb",
                source_company_id="apex",
                name="Apex Recruiting",
                canonical_employer_id=emp_agency.id,
            )
            db.add_all([co_hk_jobsdb, co_hk_linkedin, co_sg, co_agency])
            db.flush()

            posted_match = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)
            posted_old = datetime(2026, 11, 1, 9, 0, tzinfo=timezone.utc)
            db.add_all(
                [
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobsdb:dup-1",
                        source_site="jobsdb",
                        source_job_id="dup-1",
                        title="Senior Backend Engineer",
                        company_id=co_hk_jobsdb.id,
                        country_code="HK",
                        posted_date=posted_match,
                        experience_min_years=4,
                        normalized_monthly_salary_min=45000,
                        normalized_monthly_salary_max=55000,
                        effective_salary_currency="HKD",
                    ),
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="linkedin:dup-2",
                        source_site="linkedin",
                        source_job_id="dup-2",
                        title="Senior Backend Engineer",
                        company_id=co_hk_linkedin.id,
                        country_code="HK",
                        posted_date=posted_match - timedelta(hours=1),
                        experience_min_years=4,
                        normalized_monthly_salary_min=45000,
                        normalized_monthly_salary_max=55000,
                        effective_salary_currency="HKD",
                    ),
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobstreet_sg:sg-1",
                        source_site="jobstreet_sg",
                        source_job_id="sg-1",
                        title="Senior Backend Engineer",
                        company_id=co_sg.id,
                        country_code="SG",
                        posted_date=posted_match - timedelta(hours=2),
                        experience_min_years=4,
                        normalized_monthly_salary_min=8000,
                        normalized_monthly_salary_max=10000,
                        effective_salary_currency="SGD",
                    ),
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobsdb:agency-1",
                        source_site="jobsdb",
                        source_job_id="agency-1",
                        title="Senior Backend Engineer",
                        company_id=co_agency.id,
                        country_code="HK",
                        posted_date=posted_match,
                        experience_min_years=4,
                        normalized_monthly_salary_min=48000,
                        normalized_monthly_salary_max=55000,
                        effective_salary_currency="HKD",
                    ),
                    Job(
                        id=cast(Any, uuid4()),
                        job_id="jobsdb:too-old",
                        source_site="jobsdb",
                        source_job_id="too-old",
                        title="Legacy Backend Engineer",
                        company_id=co_hk_jobsdb.id,
                        country_code="HK",
                        posted_date=posted_old,
                        experience_min_years=4,
                        normalized_monthly_salary_min=48000,
                        normalized_monthly_salary_max=55000,
                        effective_salary_currency="HKD",
                    ),
                ]
            )
            db.commit()

        # Multi-filter GET intersection + fold_duplicates=True collapses linkedin:dup-2 into jobsdb:dup-1.
        filtered_folded = client.get(
            "/api/jobs/search",
            params=[
                ("source_sites", "jobsdb"),
                ("source_sites", "linkedin"),
                ("country_code", "HK"),
                ("direct_employers_only", "true"),
                ("company_industry_code", "technology_software"),
                ("posted_date_from", date(2026, 12, 1).isoformat()),
                ("posted_date_to", date(2026, 12, 31).isoformat()),
                ("experience_years_from", "3"),
                ("experience_years_to", "6"),
                ("effective_salary_currency", "HKD"),
                ("salary_min", "40000"),
                ("salary_max", "60000"),
                ("fold_duplicates", "true"),
            ],
        )
        assert filtered_folded.status_code == 200
        folded_body = filtered_folded.json()
        assert [j["job_id"] for j in folded_body["jobs"]] == ["jobsdb:dup-1"]
        assert [alt["job_id"] for alt in folded_body["jobs"][0]["alternate_sources"]] == ["linkedin:dup-2"]

        # Same filters with fold_duplicates=False returns both distinct source postings.
        filtered_unfolded = client.get(
            "/api/jobs/search",
            params=[
                ("source_sites", "jobsdb"),
                ("source_sites", "linkedin"),
                ("country_code", "HK"),
                ("direct_employers_only", "true"),
                ("company_industry_code", "technology_software"),
                ("posted_date_from", date(2026, 12, 1).isoformat()),
                ("fold_duplicates", "false"),
            ],
        )
        assert [j["job_id"] for j in filtered_unfolded.json()["jobs"]] == [
            "jobsdb:dup-1",
            "linkedin:dup-2",
        ]

        # POST cumulative multi-layer intersection (direct+tech layer AND recent-date layer)
        # with fold_duplicates=True keeps HK and SG separate (different country_code never folds)
        # and populates facets.
        multi_layer = client.post(
            "/api/jobs/search",
            json={
                "scope": {
                    "layers": [
                        {
                            "client_id": "layer-direct-tech",
                            "structured_filters": {
                                "direct_employers_only": True,
                                "company_industry_code": "technology_software",
                            },
                        },
                        {
                            "client_id": "layer-recent",
                            "structured_filters": {
                                "posted_date_from": "2026-12-01",
                            },
                        },
                    ]
                },
                "include_facets": True,
                "fold_duplicates": True,
                "page": 1,
                "page_size": 10,
            },
        )
        assert multi_layer.status_code == 200
        ml_body = multi_layer.json()
        assert [j["job_id"] for j in ml_body["jobs"]] == ["jobsdb:dup-1", "jobstreet_sg:sg-1"]
        # total reports the unfolded matching row count (3) while jobs folds dup-2 onto dup-1 (2 cards).
        assert ml_body["total"] == 3
        assert ml_body["facets"] is not None
        assert len(ml_body["layer_summaries"]) == 2
        assert [alt["job_id"] for alt in ml_body["jobs"][0]["alternate_sources"]] == ["linkedin:dup-2"]
    finally:
        engine.dispose()
