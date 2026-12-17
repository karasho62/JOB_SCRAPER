"""Stage 3 Tasks 1.1–1.4 tests: Alembic 0004, source prefixing, Canonical Employers, 2-level Industry & registry."""

from __future__ import annotations

import io
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
from alembic.config import Config as AlembicConfig
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import (
    UUID,
    Boolean,
    Column,
    DateTime,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    event,
    inspect,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import app.models  # noqa: F401
from alembic import command
from app.api import companies as companies_api
from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    JobsDBQueryTargetParametersV1,
    QueryTargetSnapshotV1,
)
from app.crawl_modes import DEFAULT_CRAWL_MODE_BY_SOURCE, get_supported_crawl_modes
from app.data.company_industries import (
    COMPANY_INDUSTRY_SEEDS,
    get_industry_tree,
    is_valid_industry_code,
    reconcile_company_industry_taxonomy,
)
from app.database import Base, get_db
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.job import Job
from app.models.source_classification import SourceClassification
from app.models.source_job_attributes import (
    EmploymentType,
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceEmploymentLabel,
)
from app.repositories.company_repository import CompanyRepository
from app.scraper.manual_action import (
    default_manual_action_blocked_url,
    manual_action_source_display_name,
)
from app.services.canonical_employer_service import (
    detect_agency_kind,
    effective_job_industry_code,
    fold_suspected_cross_source_duplicates,
    normalize_employer_name,
    update_employer_classification,
)
from app.workflows.prefect_runtime import (
    DIRECT_SUPPORTED_HEADED_SOURCES as DIRECT_LAUNCH_HEADED_SOURCES,
)
from app.services.scraper_pacing_settings_service import ScraperPacingSettingsService
from app.services.source_sites import (
    ACTIVE_CRAWL_SOURCE_SITES,
    SUPPORTED_SOURCE_SITES,
    build_source_sites,
    is_supported_source_site,
    list_supported_source_sites,
)
from app.source_classifications.domain import (
    SUPPORTED_SOURCE_SITES as DOMAIN_SUPPORTED_SOURCE_SITES,
)
from app.source_classifications.domain import (
    payload_fingerprint,
)
from app.utils.job_urls import build_job_url, resolve_original_job_url
from app.utils.source_identity import (
    build_compat_company_id,
    build_compat_job_id,
    derive_source_company_id_from_compat,
    derive_source_company_id_from_raw_data,
    derive_source_job_id,
)

BACKEND_ROOT = Path(__file__).resolve().parents[1]


@compiles(PostgreSQLUUID, "sqlite")
def _compile_pg_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


@pytest.fixture()
def stage3_db():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fks(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    tables = (
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        SourceClassification.__table__,
        EmploymentType.__table__,
        JobSourceAttributeProjection.__table__,
        JobSourceClassificationPath.__table__,
        JobSourceEmploymentLabel.__table__,
    )
    Base.metadata.create_all(engine, tables=tables)
    with engine.begin() as connection:
        reconcile_company_industry_taxonomy(connection)

    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        yield engine, factory
    finally:
        engine.dispose()


@pytest.fixture()
def companies_client(stage3_db):
    _engine, factory = stage3_db
    app = FastAPI()
    app.include_router(companies_api.router, prefix="/api")

    def _override_get_db():
        with factory() as session:
            yield session

    app.dependency_overrides[get_db] = _override_get_db
    with TestClient(app) as client:
        yield client, factory


def test_hsic_v2_json_is_retired_and_two_level_bilingual_taxonomy_is_seeded(stage3_db):
    hsic_path = BACKEND_ROOT / "app" / "data" / "hsic_v2.json"
    assert not hsic_path.exists(), "Legacy 5-level hsic_v2.json must be retired (ADR-0012)"

    l1 = [seed for seed in COMPANY_INDUSTRY_SEEDS if seed.level == 1]
    l2 = [seed for seed in COMPANY_INDUSTRY_SEEDS if seed.level == 2]
    assert len(l1) == 18
    assert len(l2) == 70
    assert len({seed.code for seed in COMPANY_INDUSTRY_SEEDS}) == 88
    l1_codes = {seed.code for seed in l1}
    assert all(seed.parent_code is None for seed in l1)
    assert all(seed.parent_code in l1_codes for seed in l2)
    assert all(seed.name_en.strip() and seed.name_zh_hk.strip() for seed in COMPANY_INDUSTRY_SEEDS)

    engine, factory = stage3_db
    with engine.begin() as connection:
        second_run = reconcile_company_industry_taxonomy(connection)
    assert second_run == {"inserted": 0, "updated": 0, "total": 88}

    with factory() as db:
        tree = get_industry_tree(db)
    assert len(tree) == 18
    assert sum(len(node["children"]) for node in tree) == 70
    assert is_valid_industry_code("technology_software")
    assert is_valid_industry_code("banking_retail_commercial")
    assert not is_valid_industry_code("invalid_code_xyz")


def test_mandatory_source_prefixing_and_idempotency():
    assert build_compat_job_id("jobsdb", "12345") == "12345"
    assert build_compat_job_id("jobsdb", "jobsdb:12345") == "12345"
    assert build_compat_company_id("jobsdb", "998877") == "998877"

    for source in ("ctgoodjobs", "offertoday", "jobstreet_sg", "linkedin"):
        assert build_compat_job_id(source, "12345") == f"{source}:12345"
        assert build_compat_job_id(source, f"{source}:12345") == f"{source}:12345"
        assert build_compat_company_id(source, "998877") == f"{source}:998877"
        assert build_compat_company_id(source, f"{source}:998877") == f"{source}:998877"
        assert derive_source_job_id(source, f"{source}:12345") == "12345"
        assert derive_source_company_id_from_compat(source, f"{source}:998877") == "998877"

    assert (
        derive_source_company_id_from_raw_data(
            "jobstreet_sg", {"advertiser": {"id": "998877"}}
        )
        == "998877"
    )


def test_seek_hk_and_sg_shared_advertiser_id_avoids_collision_and_links_canonical_employer(
    stage3_db,
):
    _engine, factory = stage3_db
    repo = CompanyRepository()

    with factory() as db:
        hk_company, hk_status = repo.upsert_company(
            db,
            {
                "source_site": "jobsdb",
                "source_company_id": "998877",
                "company_id": build_compat_company_id("jobsdb", "998877"),
                "name": "DBS Bank (Hong Kong) Limited",
                "industry": "Banking & Financial Services",
                "location": "Hong Kong",
            },
        )
        sg_company, sg_status = repo.upsert_company(
            db,
            {
                "source_site": "jobstreet_sg",
                "source_company_id": "998877",
                "company_id": build_compat_company_id("jobstreet_sg", "998877"),
                "name": "DBS Bank (Singapore) Pte. Ltd.",
                "industry": "Banking",
                "location": "Singapore",
            },
        )

        assert hk_status == "created"
        assert sg_status == "created"
        assert hk_company.company_id == "998877"
        assert sg_company.company_id == "jobstreet_sg:998877"
        assert hk_company.id != sg_company.id
        assert hk_company.canonical_employer_id is not None
        assert hk_company.canonical_employer_id == sg_company.canonical_employer_id

        canonical = db.get(CanonicalEmployer, hk_company.canonical_employer_id)
        assert canonical is not None
        assert canonical.normalized_key == "dbs bank"
        assert canonical.employer_kind == "direct"

        # Jobs under the same CanonicalEmployer keep distinct country_codes and NULL bare salary_currency.
        hk_job = Job(
            job_id=build_compat_job_id("jobsdb", "555001"),
            source_site="jobsdb",
            source_job_id="555001",
            company_id=hk_company.id,
            title="Senior Software Engineer",
            country_code="HK",
        )
        sg_job = Job(
            job_id=build_compat_job_id("jobstreet_sg", "555001"),
            source_site="jobstreet_sg",
            source_job_id="555001",
            company_id=sg_company.id,
            title="Senior Software Engineer",
            country_code="SG",
            effective_salary_currency="SGD",
            currency_inferred=True,
            normalized_monthly_salary_min=7000,
            normalized_monthly_salary_max=9000,
            salary_period="monthly",
        )
        db.add_all([hk_job, sg_job])
        db.commit()

        assert hk_job.salary_currency is None
        assert sg_job.salary_currency is None
        assert hk_job.country_code == "HK"
        assert sg_job.country_code == "SG"
        assert sg_job.effective_salary_currency == "SGD"
        assert sg_job.currency_inferred is True


def test_employer_name_normalization_and_agency_detection_and_propagation_guard():
    assert normalize_employer_name("DBS Bank (Hong Kong) Limited") == "dbs bank"
    assert normalize_employer_name("DBS Bank (Singapore) Pte. Ltd.") == "dbs bank"
    assert normalize_employer_name("Shopee Hong Kong Limited") == "shopee"
    assert normalize_employer_name("Shopee Singapore Pte Ltd") == "shopee"

    for agency_name in (
        "Robert Half Hong Kong Limited",
        "Michael Page Singapore Pte Ltd",
        "Hays Specialist Recruitment",
        "Randstad Hong Kong",
        "Adecco Personnel Limited",
        "Kelly Services (Singapore) Pte Ltd",
        "PersolKelly Singapore",
        "Recruit Express Pte Ltd",
        "SearchAsia Consulting",
        "JAC Recruitment Hong Kong",
        "Morgan McKinley",
        "Apex Talent Executive Search Ltd",
        "星際人力資源顧問有限公司",
    ):
        assert detect_agency_kind(agency_name) == "agency", f"Expected agency: {agency_name}"

    assert detect_agency_kind("Acme Tech Pte Ltd", industry_hint="Staffing and Recruiting") == "agency"
    assert detect_agency_kind("DBS Bank (Hong Kong) Limited") == "direct"
    assert detect_agency_kind("Capital Group") == "direct"

    direct_employer = CanonicalEmployer(
        canonical_name="DBS Bank",
        normalized_key="dbs bank",
        employer_kind="direct",
        primary_industry_code="banking_retail_commercial",
    )
    agency_employer = CanonicalEmployer(
        canonical_name="Michael Page",
        normalized_key="michael page",
        employer_kind="agency",
        primary_industry_code="recruitment_staffing",
    )
    assert effective_job_industry_code(direct_employer) == "banking_retail_commercial"
    assert effective_job_industry_code(agency_employer) is None


def test_company_endpoints_industries_filters_and_operator_classification_override(
    companies_client, monkeypatch
):
    client, factory = companies_client
    synced_company_ids: list[uuid.UUID] = []

    monkeypatch.setattr(
        "app.search.meilisearch_service.sync_company_jobs_best_effort",
        lambda _db, company_id, **_kwargs: synced_company_ids.append(company_id),
    )

    industries_res = client.get("/api/companies/industries")
    assert industries_res.status_code == 200
    industries_payload = industries_res.json()["industries"]
    assert len(industries_payload) == 18
    assert sum(len(node["children"]) for node in industries_payload) == 70
    assert any(
        node["code"] == "technology_software" and node["name_zh_hk"] == "科技與軟件"
        for node in industries_payload
    )

    repo = CompanyRepository()
    with factory() as db:
        dbs_hk, _ = repo.upsert_company(
            db,
            {
                "source_site": "jobsdb",
                "source_company_id": "1001",
                "company_id": "1001",
                "name": "DBS Bank (Hong Kong) Limited",
                "location": "Hong Kong",
            },
        )
        dbs_sg, _ = repo.upsert_company(
            db,
            {
                "source_site": "jobstreet_sg",
                "source_company_id": "1001",
                "company_id": "jobstreet_sg:1001",
                "name": "DBS Bank (Singapore) Pte. Ltd.",
                "location": "Singapore",
            },
        )
        hays_sg, _ = repo.upsert_company(
            db,
            {
                "source_site": "jobstreet_sg",
                "source_company_id": "2002",
                "company_id": "jobstreet_sg:2002",
                "name": "Hays Specialist Recruitment Pte. Ltd.",
                "location": "Singapore",
            },
        )
        db.add_all(
            [
                Job(
                    job_id="hk-dbs-1",
                    source_site="jobsdb",
                    source_job_id="hk-dbs-1",
                    company_id=dbs_hk.id,
                    title="Platform Engineer",
                    country_code="HK",
                ),
                Job(
                    job_id="jobstreet_sg:sg-dbs-1",
                    source_site="jobstreet_sg",
                    source_job_id="sg-dbs-1",
                    company_id=dbs_sg.id,
                    title="Data Engineer",
                    country_code="SG",
                ),
                Job(
                    job_id="jobstreet_sg:sg-hays-1",
                    source_site="jobstreet_sg",
                    source_job_id="sg-hays-1",
                    company_id=hays_sg.id,
                    title="Backend Engineer (Client)",
                    country_code="SG",
                ),
            ]
        )
        db.commit()
        dbs_hk_id = dbs_hk.id
        dbs_sg_id = dbs_sg.id
        hays_sg_id = hays_sg.id

    patch_res = client.patch(
        f"/api/companies/{dbs_hk_id}/classification",
        json={
            "employer_kind": "direct",
            "primary_industry_code": "banking_retail_commercial",
        },
    )
    assert patch_res.status_code == 200
    body = patch_res.json()
    assert body["employer_kind"] == "direct"
    assert body["primary_industry_code"] == "banking_retail_commercial"
    assert body["primary_industry_label"] == "Retail & Commercial Banking"
    assert body["primary_industry_label_zh_hk"] == "零售及商業銀行"
    assert body["industry_override_by_operator"] is True
    assert body["employer_kind_override_by_operator"] is True
    assert body["grouped_sources"] == ["jobsdb", "jobstreet_sg"]
    assert body["countries"] == ["HK", "SG"]
    assert body["job_count"] == 2
    assert len(body["linked_companies"]) == 2
    assert {
        item["source_site"]: item["job_count"] for item in body["linked_companies"]
    } == {"jobsdb": 1, "jobstreet_sg": 1}
    assert set(synced_company_ids) == {dbs_hk_id, dbs_sg_id}

    # Updating DBS HK immediately reflects on DBS SG because they share one CanonicalEmployer.
    sg_detail = client.get(f"/api/companies/{dbs_sg_id}")
    assert sg_detail.status_code == 200
    assert sg_detail.json()["primary_industry_code"] == "banking_retail_commercial"

    # Reject unknown industry code and empty update payloads cleanly.
    bad_industry = client.patch(
        f"/api/companies/{dbs_hk_id}/classification",
        json={"primary_industry_code": "nonexistent_sector"},
    )
    assert bad_industry.status_code == 422

    empty_patch = client.patch(
        f"/api/companies/{dbs_hk_id}/classification",
        json={},
    )
    assert empty_patch.status_code == 422

    # Filter GET /api/companies by employer_kind, L1/L2 industry_code, and country_code.
    agencies_res = client.get(
        "/api/companies", params={"status": "all", "employer_kind": "agency"}
    )
    assert agencies_res.status_code == 200
    assert [item["id"] for item in agencies_res.json()["items"]] == [str(hays_sg_id)]

    direct_res = client.get(
        "/api/companies", params={"status": "all", "employer_kind": "direct"}
    )
    assert direct_res.status_code == 200
    assert direct_res.json()["total"] == 1
    assert {item["id"] for item in direct_res.json()["items"][0]["linked_companies"]} == {
        str(dbs_hk_id),
        str(dbs_sg_id),
    }

    l1_filter_res = client.get(
        "/api/companies",
        params={"status": "all", "industry_code": "banking_capital_markets"},
    )
    assert l1_filter_res.status_code == 200
    assert l1_filter_res.json()["total"] == 1
    assert {item["id"] for item in l1_filter_res.json()["items"][0]["linked_companies"]} == {
        str(dbs_hk_id),
        str(dbs_sg_id),
    }

    sg_filter_res = client.get(
        "/api/companies",
        params={"status": "all", "country_code": "SG"},
    )
    assert sg_filter_res.status_code == 200
    assert sg_filter_res.json()["total"] == 2
    assert {
        member["id"] for employer in sg_filter_res.json()["items"]
        for member in employer["linked_companies"] if member["country_code"] == "SG"
    } == {str(dbs_sg_id), str(hays_sg_id)}
    lookup = client.get("/api/companies", params={
        "status": "all", "employer_kind": "direct", "projection": "lookup",
    })
    assert {row["id"] for row in lookup.json()["items"]} == {str(dbs_hk_id), str(dbs_sg_id)}

    # Updating by canonical_employer_id directly also works.
    with factory() as db:
        canonical_id = uuid.UUID(body["canonical_employer_id"])
        updated_employer, _ = update_employer_classification(
            db,
            company_id_or_canonical_id=canonical_id,
            employer_kind="agency",
            trigger_search_sync=False,
        )
        assert updated_employer.employer_kind == "agency"
        assert updated_employer.employer_kind_override_by_operator is True


def test_cross_source_duplicate_folding_is_non_destructive_and_country_scoped():
    ce_id = str(uuid.uuid4())
    raw_jobs = [
        {
            "id": "1",
            "job_id": "1001",
            "source_site": "jobsdb",
            "country_code": "HK",
            "canonical_employer_id": ce_id,
            "company_name": "DBS Bank (Hong Kong) Limited",
            "title": "Senior Backend Engineer (Python)",
            "original_job_url": "https://hk.jobsdb.com/job/1001",
        },
        {
            "id": "2",
            "job_id": "ctgoodjobs:2002",
            "source_site": "ctgoodjobs",
            "country_code": "HK",
            "canonical_employer_id": ce_id,
            "company_name": "DBS Bank Ltd",
            "title": "Senior Backend Engineer - Python (Urgent)",
            "original_job_url": "https://jobs.ctgoodjobs.hk/job/2002",
        },
        {
            # Same employer & title, DIFFERENT country (SG) -> must NOT fold into HK!
            "id": "3",
            "job_id": "jobstreet_sg:3003",
            "source_site": "jobstreet_sg",
            "country_code": "SG",
            "canonical_employer_id": ce_id,
            "company_name": "DBS Bank (Singapore) Pte. Ltd.",
            "title": "Senior Backend Engineer (Python)",
            "original_job_url": "https://sg.jobstreet.com/job/3003",
        },
        {
            # Same employer & country, SAME source -> must NOT fold!
            "id": "4",
            "job_id": "1004",
            "source_site": "jobsdb",
            "country_code": "HK",
            "canonical_employer_id": ce_id,
            "company_name": "DBS Bank (Hong Kong) Limited",
            "title": "Senior Backend Engineer (Python)",
            "original_job_url": "https://hk.jobsdb.com/job/1004",
        },
        {
            # Seniority mismatch across sources -> must NOT fold!
            "id": "5",
            "job_id": "offertoday:5005",
            "source_site": "offertoday",
            "country_code": "HK",
            "canonical_employer_id": ce_id,
            "company_name": "DBS Bank (Hong Kong) Limited",
            "title": "Junior Backend Engineer (Python)",
            "original_job_url": "https://www.offertoday.com/hk/job/5005",
        },
    ]

    snapshot_before = [dict(item) for item in raw_jobs]
    folded = fold_suspected_cross_source_duplicates(raw_jobs)

    # Pure / non-destructive: original input items are untouched.
    assert raw_jobs == snapshot_before
    assert [item["job_id"] for item in folded] == [
        "1001",
        "jobstreet_sg:3003",
        "1004",
        "offertoday:5005",
    ]
    assert len(folded[0]["alternate_sources"]) == 1
    assert folded[0]["alternate_sources"][0]["source_site"] == "ctgoodjobs"
    assert folded[0]["alternate_sources"][0]["job_id"] == "ctgoodjobs:2002"
    assert folded[0]["suspected_duplicates"] == folded[0]["alternate_sources"]
    assert folded[1]["alternate_sources"] == []

    # Also accepts object/SimpleNamespace inputs.
    obj_folded = fold_suspected_cross_source_duplicates(
        [
            SimpleNamespace(
                id="a",
                job_id="1001",
                source_site="jobsdb",
                country_code="HK",
                company_name="Shopee Hong Kong Limited",
                title="Data Scientist",
                original_job_url="https://hk.jobsdb.com/job/1001",
            ),
            SimpleNamespace(
                id="b",
                job_id="offertoday:777",
                source_site="offertoday",
                country_code="HK",
                company_name="Shopee Ltd.",
                title="Data Scientist",
                original_job_url="https://www.offertoday.com/hk/job/777",
            ),
        ]
    )
    assert len(obj_folded) == 1
    assert obj_folded[0]["alternate_sources"][0]["source_site"] == "offertoday"


def test_centralized_source_registry_urls_contracts_and_widened_orm_constraints(stage3_db):
    legacy_sources = (
        "jobsdb",
        "ctgoodjobs",
        "offertoday",
        "jobstreet_sg",
        "linkedin",
    )
    assert SUPPORTED_SOURCE_SITES[:5] == legacy_sources
    assert ACTIVE_CRAWL_SOURCE_SITES[:5] == legacy_sources
    assert set(legacy_sources).issubset(SUPPORTED_SOURCE_SITES)
    assert set(legacy_sources).issubset(ACTIVE_CRAWL_SOURCE_SITES)
    assert DOMAIN_SUPPORTED_SOURCE_SITES == SUPPORTED_SOURCE_SITES
    assert list_supported_source_sites() == SUPPORTED_SOURCE_SITES
    assert is_supported_source_site("jobstreet_sg")
    assert is_supported_source_site("linkedin")
    assert not is_supported_source_site("unknown_board")
    assert "jobstreet_sg" in build_source_sites()
    assert "linkedin" in build_source_sites(include_inactive=True)
    assert DEFAULT_CRAWL_MODE_BY_SOURCE["jobstreet_sg"] == "headless"
    assert get_supported_crawl_modes("jobstreet_sg") == ("headless", "headed")
    assert "jobstreet_sg" in DIRECT_LAUNCH_HEADED_SOURCES
    assert ScraperPacingSettingsService.normalize_supported_source("jobstreet_sg") == "jobstreet_sg"
    assert manual_action_source_display_name("jobstreet_sg") == "JobStreet SG"
    assert default_manual_action_blocked_url("jobstreet_sg") == "https://sg.jobstreet.com/jobs"

    assert build_job_url("jobstreet_sg", "jobstreet_sg:12345") == "https://sg.jobstreet.com/job/12345"
    assert build_job_url("linkedin", "linkedin:98765") == "https://www.linkedin.com/jobs/view/98765"
    assert build_job_url("jobsdb", "12345") == "https://hk.jobsdb.com/job/12345"
    assert resolve_original_job_url(job_id="offertoday:abc", source_site="offertoday") == (
        "https://www.offertoday.com/hk/job/abc"
    )
    assert build_job_url("manual", "manual:1") is None

    scope = AuthoredCrawlScopeV1(
        source_site="jobstreet_sg",
        mode="selected",
        classification_ids=("jobstreet_sg:6281",),
    )
    assert scope.source_site == "jobstreet_sg"
    fp = payload_fingerprint(
        {
            "adapter": "jobstreet_sg.classification",
            "classification_id": "jobstreet_sg:6281",
            "native_id": 6281,
        }
    )
    qt = QueryTargetSnapshotV1(
        adapter="jobstreet_sg.classification",
        classification_id="jobstreet_sg:6281",
        parameters=JobsDBQueryTargetParametersV1(native_id=6281),
        query_target_fingerprint=fp,
    )
    assert qt.adapter == "jobstreet_sg.classification"

    # ORM tables enforce widened 5-source CHECK constraints.
    _engine, factory = stage3_db
    with factory() as db:
        db.add(
            SourceClassification(
                source_site="jobstreet_sg",
                classification_id="jobstreet_sg:6281",
                native_id="6281",
                label="Information & Communication Technology",
                depth=0,
                is_top_level=True,
                is_active=True,
                query_metadata={},
            )
        )
        db.add(
            SourceClassification(
                source_site="linkedin",
                classification_id="linkedin:engineering",
                native_id="engineering",
                label="Engineering",
                depth=0,
                is_top_level=True,
                is_active=True,
                query_metadata={},
            )
        )
        db.commit()

        db.add(
            SourceClassification(
                source_site="INVALID_UPPER",
                classification_id="INVALID_UPPER:1",
                native_id="1",
                label="Invalid",
                depth=0,
                is_top_level=True,
                is_active=True,
                query_metadata={},
            )
        )
        with pytest.raises(IntegrityError):
            db.commit()
        db.rollback()


def test_alembic_0004_offline_sql_ddl_and_online_sqlite_backfill():
    # 1. Verify offline PostgreSQL DDL emitted by 0003 -> 0004.
    output_buffer = io.StringIO()
    cfg = AlembicConfig(str(BACKEND_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(BACKEND_ROOT / "alembic"))
    cfg.attributes["configure_logger"] = False
    cfg.attributes["database_url"] = "postgresql://admin:dev_password@localhost:5432/jobsdb"
    cfg.attributes["output_buffer"] = output_buffer

    command.upgrade(
        cfg,
        "0003_retire_job_embeddings:0004_multi_region_employer",
        sql=True,
    )
    ddl = output_buffer.getvalue()

    assert "CREATE TABLE IF NOT EXISTS company_industries" in ddl
    assert "CREATE TABLE IF NOT EXISTS canonical_employers" in ddl
    assert "INSERT INTO company_industries" in ddl
    assert "technology_software" in ddl
    assert "banking_retail_commercial" in ddl
    assert "ALTER TABLE companies ADD COLUMN IF NOT EXISTS canonical_employer_id" in ddl
    assert "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS country_code" in ddl
    assert "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS effective_salary_currency" in ddl
    assert "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS currency_inferred" in ddl
    assert "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS normalized_monthly_salary_min" in ddl
    assert "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS normalized_monthly_salary_max" in ddl
    assert "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS salary_period" in ddl
    assert "ALTER TABLE jobs ALTER COLUMN salary_currency DROP DEFAULT" in ddl

    for constraint_name in (
        "ck_crawl_dispatch_plans_source_site",
        "ck_source_classification_source",
        "ck_job_source_attribute_projection_source",
        "ck_job_source_classification_path_source",
        "ck_job_source_employment_label_source",
    ):
        assert constraint_name in ddl
    assert "('jobsdb', 'ctgoodjobs', 'offertoday', 'jobstreet_sg', 'linkedin')" in ddl

    # 2. Verify online SQLite upgrade from a legacy pre-0004 companies+jobs schema.
    engine = create_engine("sqlite:///:memory:")
    legacy_meta = MetaData()
    legacy_companies = Table(
        "companies",
        legacy_meta,
        Column("id", UUID(as_uuid=True), primary_key=True),
        Column("company_id", String(255), nullable=False, unique=True),
        Column("source_site", String(32), nullable=False),
        Column("source_company_id", String(255), nullable=False),
        Column("name", String(255), nullable=False),
        Column("industry", String(255), nullable=True),
        Column("ai_description", Text, nullable=True),
        Column("ai_description_updated_at", DateTime(timezone=True), nullable=True),
        Column("is_deleted", Boolean, default=False),
    )
    legacy_jobs = Table(
        "jobs",
        legacy_meta,
        Column("id", UUID(as_uuid=True), primary_key=True),
        Column("job_id", String(255), nullable=False, unique=True),
        Column("source_site", String(32), nullable=False),
        Column("source_job_id", String(255), nullable=False),
        Column("company_id", UUID(as_uuid=True), nullable=False),
        Column("title", String(255), nullable=False),
        Column("salary_currency", String(10), nullable=True),
        Column("is_deleted", Boolean, default=False),
    )
    legacy_meta.create_all(engine)

    c1_id = uuid.uuid4()
    c2_id = uuid.uuid4()
    j1_id = uuid.uuid4()
    with engine.begin() as conn:
        conn.execute(
            legacy_companies.insert(),
            [
                {
                    "id": c1_id,
                    "company_id": "998877",
                    "source_site": "jobsdb",
                    "source_company_id": "998877",
                    "name": "DBS Bank (Hong Kong) Limited",
                    "industry": "Banking",
                    "ai_description": "Leading Asian bank",
                    "ai_description_updated_at": None,
                    "is_deleted": False,
                },
                {
                    "id": c2_id,
                    "company_id": "ctgoodjobs:777",
                    "source_site": "ctgoodjobs",
                    "source_company_id": "777",
                    "name": "Robert Half Hong Kong",
                    "industry": "Recruitment",
                    "ai_description": None,
                    "ai_description_updated_at": None,
                    "is_deleted": False,
                },
            ],
        )
        conn.execute(
            legacy_jobs.insert(),
            {
                "id": j1_id,
                "job_id": "legacy-job-1",
                "source_site": "jobsdb",
                "source_job_id": "legacy-job-1",
                "company_id": c1_id,
                "title": "Legacy Engineer",
                "salary_currency": "HKD",
                "is_deleted": False,
            },
        )

    with engine.begin() as conn:
        online_cfg = AlembicConfig(str(BACKEND_ROOT / "alembic.ini"))
        online_cfg.set_main_option("script_location", str(BACKEND_ROOT / "alembic"))
        online_cfg.attributes["configure_logger"] = False
        online_cfg.attributes["connection"] = conn
        command.stamp(online_cfg, "0003_retire_job_embeddings")
        command.upgrade(online_cfg, "0004_multi_region_employer")

    insp = inspect(engine)
    assert insp.has_table("company_industries")
    assert insp.has_table("canonical_employers")
    job_cols = {col["name"] for col in insp.get_columns("jobs")}
    assert {
        "country_code",
        "effective_salary_currency",
        "currency_inferred",
        "normalized_monthly_salary_min",
        "normalized_monthly_salary_max",
        "salary_period",
    } <= job_cols

    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM company_industries")).scalar_one() == 88
        assert conn.execute(text("SELECT count(*) FROM canonical_employers")).scalar_one() == 2
        assert (
            conn.execute(text("SELECT count(*) FROM companies WHERE canonical_employer_id IS NULL")).scalar_one()
            == 0
        )
        kinds = dict(
            conn.execute(
                text("SELECT normalized_key, employer_kind FROM canonical_employers")
            ).all()
        )
        assert kinds == {"dbs bank": "direct", "robert half": "agency"}
        assert (
            conn.execute(text("SELECT country_code FROM jobs")).scalar_one() == "HK"
        )
    engine.dispose()
