"""Regression tests for canonical employer, duplicate folding, L2 filtering, and query audit."""

from __future__ import annotations

from datetime import datetime, timedelta
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api.companies import router as companies_router
from app.data.company_industries import reconcile_company_industry_taxonomy
from app.database import Base, get_db
from app.models import CanonicalEmployer, Company, CompanyIndustry, Job
from app.services.canonical_employer_service import (
    fold_suspected_cross_source_duplicates,
    resolve_or_create_canonical_employer,
    update_employer_classification,
)
from app.services.company_queries import ranked_employers


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _create_sqlite_factory():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=(
            CompanyIndustry.__table__,
            CanonicalEmployer.__table__,
            Company.__table__,
            Job.__table__,
        ),
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_resolve_or_create_backfills_already_linked_company_respecting_overrides():
    engine, factory = _create_sqlite_factory()
    try:
        with factory() as db:
            reconcile_company_industry_taxonomy(db)
            company = Company(
                id=uuid4(),
                company_id="linked-co-1",
                source_site="jobsdb",
                source_company_id="linked-co-1",
                name="Acme Cloud",
                industry=None,
            )
            db.add(company)
            db.flush()
            employer = resolve_or_create_canonical_employer(db, company)
            assert employer is not None
            assert employer.employer_kind == "direct"
            assert employer.primary_industry_code is None
            assert employer.ai_description is None

            # Later evidence arrives on the already-linked Company row
            company.industry = "Software Development"
            company.ai_description = "Acme Cloud builds enterprise SaaS."
            company.ai_description_updated_at = datetime(2026, 5, 1)
            db.flush()

            updated = resolve_or_create_canonical_employer(db, company)
            assert updated is not None
            assert updated.ai_description == "Acme Cloud builds enterprise SaaS."
            assert updated.primary_industry_code == "tech_enterprise_saas"

            # Operator overrides on employer_kind & industry protect against later backfill
            updated.employer_kind_override_by_operator = True
            updated.industry_override_by_operator = True
            updated.primary_industry_code = "tech_it_services"
            db.flush()
            company.industry = "Executive Search & Staffing"
            rechecked = resolve_or_create_canonical_employer(db, company)
            assert rechecked.employer_kind == "direct"
            assert rechecked.primary_industry_code == "tech_it_services"
    finally:
        engine.dispose()


def test_fold_suspected_cross_source_duplicates_keeps_disjoint_engineering_disciplines_apart():
    jobs = [
        {
            "id": "1",
            "job_id": "jobsdb:1",
            "source_site": "jobsdb",
            "title": "Senior Frontend Software Engineer",
            "country_code": "HK",
            "company_name": "Acme Ltd",
        },
        {
            "id": "2",
            "job_id": "linkedin:2",
            "source_site": "linkedin",
            "title": "Senior Backend Software Engineer",
            "country_code": "HK",
            "company_name": "Acme Ltd",
        },
        {
            "id": "3",
            "job_id": "indeed_hk:3",
            "source_site": "indeed_hk",
            "title": "Senior Backend Software Engineer (HK)",
            "country_code": "HK",
            "company_name": "Acme Limited",
        },
        {
            "id": "4",
            "job_id": "jobsdb:4",
            "source_site": "jobsdb",
            "title": "Lead iOS Mobile Engineer",
            "country_code": "HK",
            "company_name": "Acme Ltd",
        },
        {
            "id": "5",
            "job_id": "linkedin:5",
            "source_site": "linkedin",
            "title": "Lead Android Mobile Engineer",
            "country_code": "HK",
            "company_name": "Acme Ltd",
        },
    ]

    folded = fold_suspected_cross_source_duplicates(jobs)
    assert [item["job_id"] for item in folded] == [
        "jobsdb:1",
        "linkedin:2",
        "jobsdb:4",
        "linkedin:5",
    ]
    assert [alt["job_id"] for alt in folded[1]["alternate_sources"]] == ["indeed_hk:3"]


def test_ranked_employers_null_created_at_and_classification_representative_parity():
    engine, factory = _create_sqlite_factory()
    try:
        with factory() as db:
            reconcile_company_industry_taxonomy(db)
            employer_id = uuid4()
            db.add(
                CanonicalEmployer(
                    id=employer_id,
                    canonical_name="NullSafe Global",
                    normalized_key="nullsafe global",
                    employer_kind="direct",
                    primary_industry_code="tech_enterprise_saas",
                )
            )
            db.flush()

            c_null_created = Company(
                id=uuid4(),
                company_id="null-created-pending",
                source_site="jobsdb",
                source_company_id="null-created-pending",
                name="NullSafe HK",
                canonical_employer_id=employer_id,
                created_at=None,
            )
            c_ready = Company(
                id=uuid4(),
                company_id="ready-dated",
                source_site="linkedin",
                source_company_id="ready-dated",
                name="NullSafe SG",
                ai_description="Ready sibling description",
                ai_description_updated_at=datetime(2026, 2, 1),
                canonical_employer_id=employer_id,
                created_at=datetime(2026, 1, 5),
            )
            c_solo = Company(
                id=uuid4(),
                company_id="solo-1",
                source_site="jobsdb",
                source_company_id="solo-1",
                name="Solo Firm",
                canonical_employer_id=None,
                created_at=datetime(2026, 1, 10) - timedelta(days=1),
            )
            db.add_all([c_null_created, c_ready, c_solo])
            db.commit()

            for mode in ("browse", "generate_missing", "regenerate_existing"):
                rows = db.query(ranked_employers(db, mode=mode)).all()
                assert len(rows) == 2
                assert {r.company_id for r in rows} == {c_ready.id, c_solo.id}

            # Updating via CanonicalEmployer.id returns browse representative (c_ready)
            _emp, rep_company = update_employer_classification(
                db,
                company_id_or_canonical_id=employer_id,
                primary_industry_code="tech_it_services",
                trigger_search_sync=False,
            )
            assert rep_company is not None
            assert rep_company.id == c_ready.id

            app = FastAPI()
            app.include_router(companies_router, prefix="/api")
            app.dependency_overrides[get_db] = lambda: db
            with TestClient(app) as client:
                # Mixed-case L2 industry filter still matches
                filtered = client.get(
                    "/api/companies?status=all&industry_code=%20Tech_IT_Services%20"
                )
                assert filtered.status_code == 200
                assert filtered.json()["total"] == 1
                assert filtered.json()["items"][0]["company_id"] == "ready-dated"

                # Out-of-range empty page preserves total accurately
                out_of_range = client.get(
                    "/api/companies?status=all&industry_code=tech_it_services&page=5&page_size=25"
                )
                assert out_of_range.status_code == 200
                assert out_of_range.json()["items"] == []
                assert out_of_range.json()["total"] == 1
    finally:
        engine.dispose()
