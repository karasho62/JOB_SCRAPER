"""Regression tests for Issue #396 (ranked_employers query plan) and Issue #355 (Tech L2 sub-facets)."""

from __future__ import annotations

from datetime import datetime, timedelta
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api.companies import router as companies_router
from app.data.company_industries import reconcile_company_industry_taxonomy
from app.database import Base, get_db
from app.models import CanonicalEmployer, Company, CompanyIndustry, Job
from app.services.canonical_employer_service import map_source_industry_label_to_code
from app.services.company_enrichment_service import CompanyEnrichmentService
from app.services.company_queries import ranked_employers
from app.ai.schemas import CanonicalEmployerProfileOutput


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


def test_ranked_employers_avoids_windowagg_trap_and_filters_multisource_country_and_modes():
    engine, factory = _create_sqlite_factory()
    captured_sql: list[str] = []

    def capture(_conn, _cursor, statement, _params, _context, _many):
        captured_sql.append(statement)

    try:
        with factory() as db:
            reconcile_company_industry_taxonomy(db)
            employer_id = uuid4()
            db.add(
                CanonicalEmployer(
                    id=employer_id,
                    canonical_name="Acme Global",
                    normalized_key="acme global",
                    employer_kind="direct",
                    primary_industry_code="tech_enterprise_saas",
                    ai_description=None,
                )
            )
            db.flush()

            base_time = datetime(2026, 1, 1, 0, 0, 0)
            # Older ready SG sibling (should win representative over pending HK sibling)
            c_sg = Company(
                id=uuid4(),
                company_id="jobstreet_sg:acme",
                source_site="jobstreet_sg",
                source_company_id="acme",
                name="Acme Singapore Pte Ltd",
                ai_description="Acme SG ready description",
                ai_description_updated_at=base_time + timedelta(hours=1),
                canonical_employer_id=employer_id,
                created_at=base_time,
            )
            # Newer pending HK sibling with HK job
            c_hk = Company(
                id=uuid4(),
                company_id="acme-hk",
                source_site="jobsdb",
                source_company_id="acme-hk",
                name="Acme Hong Kong Ltd",
                ai_description=None,
                canonical_employer_id=employer_id,
                created_at=base_time + timedelta(days=1),
            )
            # Standalone HK company with zero jobs (matches via SOURCE_DEFAULT_COUNTRY_CODES)
            c_standalone_hk = Company(
                id=uuid4(),
                company_id="solo-hk",
                source_site="jobsdb",
                source_company_id="solo-hk",
                name="Solo HK Co",
                ai_description=None,
                canonical_employer_id=None,
                created_at=base_time + timedelta(days=2),
            )
            # Standalone SG company with zero jobs (should not match HK)
            c_standalone_sg = Company(
                id=uuid4(),
                company_id="jobstreet_sg:solo",
                source_site="jobstreet_sg",
                source_company_id="solo",
                name="Solo SG Co",
                ai_description="Solo SG ready",
                ai_description_updated_at=base_time,
                canonical_employer_id=None,
                created_at=base_time + timedelta(days=3),
            )
            db.add_all([c_sg, c_hk, c_standalone_hk, c_standalone_sg])
            db.flush()
            db.add_all(
                [
                    Job(
                        id=uuid4(),
                        job_id="j-hk-1",
                        source_site="jobsdb",
                        source_job_id="j-hk-1",
                        title="Backend Engineer",
                        country_code="HK",
                        company_id=c_hk.id,
                    ),
                    Job(
                        id=uuid4(),
                        job_id="j-sg-1",
                        source_site="jobstreet_sg",
                        source_job_id="j-sg-1",
                        title="Platform Engineer",
                        country_code="SG",
                        company_id=c_sg.id,
                    ),
                ]
            )
            db.commit()

            # Verify PostgreSQL compiled SQL has NO WindowAgg OVER (PARTITION BY ...) trap
            pg_subquery = ranked_employers(
                db, matches=(Company.name.ilike("%Acme%"),)
            )
            pg_sql = str(
                pg_subquery.compile(dialect=postgresql.dialect())
            ).upper()
            assert "OVER (PARTITION BY" not in pg_sql
            assert "ROW_NUMBER()" not in pg_sql
            assert "NOT (EXISTS" in pg_sql or "NOT EXISTS" in pg_sql

            app = FastAPI()
            app.include_router(companies_router, prefix="/api")
            app.dependency_overrides[get_db] = lambda: db

            with TestClient(app) as client:
                event.listen(engine, "before_cursor_execute", capture)
                try:
                    res_hk = client.get(
                        "/api/companies?status=all&country_code=HK&page=1&page_size=25"
                    )
                    res_sg = client.get(
                        "/api/companies?status=all&country_code=SG&page=1&page_size=25"
                    )
                    res_cross = client.get(
                        "/api/companies?status=all&q=Hong+Kong&country_code=SG"
                    )
                finally:
                    event.remove(engine, "before_cursor_execute", capture)

                assert res_hk.status_code == 200
                hk_items = res_hk.json()["items"]
                assert [item["company_id"] for item in hk_items] == [
                    "solo-hk",
                    "jobstreet_sg:acme",
                ]
                assert res_hk.json()["total"] == 2

                assert res_sg.status_code == 200
                sg_items = res_sg.json()["items"]
                assert [item["company_id"] for item in sg_items] == [
                    "jobstreet_sg:solo",
                    "jobstreet_sg:acme",
                ]

                # Sibling cross-filter: q matches c_hk, country_code=SG matches c_sg
                assert res_cross.status_code == 200
                cross_items = res_cross.json()["items"]
                assert [item["company_id"] for item in cross_items] == [
                    "jobstreet_sg:acme"
                ]

            # Verify emitted SQL for list_companies never uses ROW_NUMBER() or OVER (PARTITION BY)
            for sql in captured_sql:
                upper = sql.upper()
                assert "ROW_NUMBER()" not in upper
                assert "OVER (PARTITION BY" not in upper

            # Verify generate_missing & regenerate_existing modes pick valid representatives
            missing_rows = db.query(ranked_employers(db, mode="generate_missing")).all()
            assert {row.company_id for row in missing_rows} == {
                c_sg.id,
                c_standalone_hk.id,
                c_standalone_sg.id,
            }
            regen_rows = db.query(ranked_employers(db, mode="regenerate_existing")).all()
            assert {row.company_id for row in regen_rows} == {
                c_sg.id,
                c_standalone_hk.id,
                c_standalone_sg.id,
            }
    finally:
        engine.dispose()


def test_technology_software_l2_subfacets_in_source_hints_and_ai_enrichment():
    assert map_source_industry_label_to_code("Software Development") == "tech_enterprise_saas"
    assert map_source_industry_label_to_code("Enterprise SaaS") == "tech_enterprise_saas"
    assert map_source_industry_label_to_code("Information Technology") == "tech_it_services"
    assert map_source_industry_label_to_code("IT Services & Consulting") == "tech_it_services"
    assert map_source_industry_label_to_code("Consumer Internet") == "tech_consumer_internet"
    assert map_source_industry_label_to_code("Developer Tools") == "tech_developer_tools"
    assert map_source_industry_label_to_code("Cybersecurity") == "tech_cybersecurity"
    assert (
        map_source_industry_label_to_code("Software Recruiting", employer_kind="agency")
        == "recruitment_staffing"
    )

    engine, factory = _create_sqlite_factory()
    try:
        with factory() as db:
            reconcile_company_industry_taxonomy(db)
            company = Company(
                id=uuid4(),
                company_id="l2-saas-co",
                source_site="jobsdb",
                source_company_id="l2-saas-co",
                name="CloudFlow Systems",
                industry="Software Development",
            )
            db.add(company)
            db.commit()

            service = CompanyEnrichmentService(llm=object())
            # LLM returns broad L1 technology_software -> refined deterministically to L2
            profile = CanonicalEmployerProfileOutput(
                ai_description="CloudFlow builds enterprise SaaS workflow automation.",
                employer_kind="direct",
                primary_industry_code="technology_software",
                confidence=0.88,
            )
            service._stage_description(company, profile, db=db)
            db.commit()
            db.refresh(company)
            assert company.canonical_employer is not None
            assert company.canonical_employer.primary_industry_code == "tech_enterprise_saas"

            # Operator override must still be respected (CONTEXT.md invariant)
            company.canonical_employer.industry_override_by_operator = True
            company.canonical_employer.primary_industry_code = "tech_it_services"
            db.commit()
            service._stage_description(company, profile, db=db)
            db.commit()
            db.refresh(company)
            assert company.canonical_employer.primary_industry_code == "tech_it_services"
    finally:
        engine.dispose()
