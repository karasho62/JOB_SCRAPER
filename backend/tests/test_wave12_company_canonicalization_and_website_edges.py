"""Wave 12G edge-case coverage for company canonicalization, website SSRF, and enrichment resolution."""

from __future__ import annotations

from datetime import datetime, timezone
import sys
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock
from uuid import UUID, uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError
import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.orm.exc import NoResultFound
from sqlalchemy.pool import StaticPool

from app.api.companies import router as companies_router
from app.company_website import normalize_company_website
from app.data.company_industries import (
    RECRUITMENT_STAFFING_L1_CODE,
    reconcile_company_industry_taxonomy,
)
from app.database import Base, get_db
from app.leads.discovery import (
    is_allowed_linkedin_post_url,
    validate_public_https_url,
)
from app.leads.promotion_service import LeadPromotionService, SOCIAL_POST_ORIGIN
from app.leads.triage_service import SocialHiringTriageService
from app.models import CanonicalEmployer, Company, CompanyIndustry, Job
from app.models.social_hiring import SocialHiringLead, SocialHiringPost
from app.schemas.company import CompanyCreateSchema
from app.schemas.job import NewCompanyChoiceSchema
from app.services.canonical_employer_service import (
    _sync_canonical_employer_jobs_best_effort,
    detect_agency_kind,
    effective_job_industry_code,
    fold_suspected_cross_source_duplicates,
    map_source_industry_label_to_code,
    normalize_employer_name,
    resolve_or_create_canonical_employer,
    update_employer_classification,
)
from app.services.company_enrichment_service import CompanyEnrichmentService
from app.services.company_queries import (
    company_profile_options,
    description_present,
    ranked_employers,
)


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _col_uuid() -> Any:
    return uuid4()


def _create_sqlite_session_factory(*, include_canonical: bool = True, include_social: bool = False):
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = []
    if include_canonical:
        tables.extend(
            [
                CompanyIndustry.__table__,
                CanonicalEmployer.__table__,
            ]
        )
    tables.extend([Company.__table__, Job.__table__])
    if include_social:
        tables.extend([SocialHiringPost.__table__, SocialHiringLead.__table__])
    Base.metadata.create_all(engine, tables=tables)
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_company_website_normalization_and_api_validation():
    assert normalize_company_website(None) is None
    assert normalize_company_website("   ") is None
    assert (
        normalize_company_website("  Acme-Tech.COM/About/?ref=1#careers ")
        == "https://acme-tech.com/About?ref=1"
    )
    assert (
        normalize_company_website("HTTP://Example.COM:8080/")
        == "http://example.com:8080"
    )
    assert (
        normalize_company_website("https://user:secret@Example.ORG/team/")
        == "https://example.org/team"
    )

    for bad_website in (
        "ftp://example.com/jobs",
        "file:///etc/passwd",
        "https:///missing-host",
        "javascript:alert(1)",
        "https://example.com:notaport",
    ):
        with pytest.raises(ValueError):
            normalize_company_website(bad_website)
        with pytest.raises(ValidationError):
            CompanyCreateSchema(name="Acme", website=bad_website)
        with pytest.raises(ValidationError):
            NewCompanyChoiceSchema(mode="new", name="Acme", website=bad_website)

    engine, factory = _create_sqlite_session_factory()
    try:
        app = FastAPI()
        app.include_router(companies_router, prefix="/api")

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        rejected = client.post(
            "/api/companies",
            json={"name": "Bad Site Co", "website": "ftp://internal.local/file"},
        )
        assert rejected.status_code == 422

        created = client.post(
            "/api/companies",
            json={
                "name": "Acme Cloud (HK) Ltd",
                "website": "AcmeCloud.IO/careers/#openings",
                "industry": "  Software Development ",
            },
        )
        assert created.status_code == 200, created.text
        payload = created.json()
        assert payload["website"] == "https://acmecloud.io/careers"

        with factory() as db:
            row = db.query(Company).filter(Company.name == "Acme Cloud (HK) Ltd").one()
            assert row.website == "https://acmecloud.io/careers"
            assert row.canonical_employer_id is not None
    finally:
        engine.dispose()


def test_public_https_website_and_linkedin_domain_ssrf_boundaries():
    assert (
        validate_public_https_url("https://careers.acme.com./jobs?p=1")
        == "https://careers.acme.com./jobs?p=1"
    )
    assert (
        validate_public_https_url("https://acme.com:443/about")
        == "https://acme.com:443/about"
    )

    with pytest.raises(ValueError, match="must be a string"):
        validate_public_https_url(None)

    for blocked_url in (
        "",
        "   ",
        "https://acme.com/path with spaces",
        "https://acme.com/\nline",
        "https://acme.com\\path",
        "http://acme.com/about",
        "https://user:pass@acme.com/about",
        "https://acme.com:8443/about",
        "https://127.0.0.1/admin",
        "https://169.254.169.254/latest/meta-data/",
        "https://[::1]/status",
        "https://[::ffff:127.0.0.1]/status",
        "https://postgres-db/query",
        "https://service.localhost/hook",
        "https://printer.local/panel",
        "https://metadata.internal/token",
        "https://reverse.arpa/host",
        "https://bad..example.com/",
        "https://.example.com/",
    ):
        with pytest.raises(ValueError):
            validate_public_https_url(blocked_url)

    assert is_allowed_linkedin_post_url("https://linkedin.com/posts/1") is True
    assert is_allowed_linkedin_post_url("https://sg.linkedin.com:443/posts/1") is True
    assert is_allowed_linkedin_post_url("https://evil-linkedin.com/posts/1") is False
    assert is_allowed_linkedin_post_url("https://linkedin.com.evil.com/posts/1") is False


def test_canonical_employer_normalization_agency_industry_and_resolution_edges():
    assert normalize_employer_name("ＡＣＭＥ　（ＨＫ）　Ｌｔｄ．") == "acme"
    assert normalize_employer_name("Nova® Tech & Co., Hong Kong Pte. Ltd.") == "nova tech and co"
    assert normalize_employer_name("星河科技股份有限公司") == "星河科技"
    assert normalize_employer_name("Limited") == "limited"
    assert normalize_employer_name("Hong Kong") == "hong kong"
    assert normalize_employer_name("有限公司") == "有限公司"
    assert normalize_employer_name("® © ---") == ""
    assert normalize_employer_name(None) == ""

    assert detect_agency_kind("Shays Bakery") == "direct"
    assert detect_agency_kind("Hays Recruitment") == "agency"
    assert detect_agency_kind("精英獵頭顧問有限公司") == "agency"
    assert detect_agency_kind("Pacific Advisory", industry_hint="職業介紹所") == "agency"

    assert (
        map_source_industry_label_to_code("Investment Banking", employer_kind="agency")
        == RECRUITMENT_STAFFING_L1_CODE
    )
    assert (
        map_source_industry_label_to_code("tech_cybersecurity", employer_kind="direct")
        == "tech_cybersecurity"
    )
    assert (
        map_source_industry_label_to_code("金融科技創新", employer_kind="direct")
        == "fintech_financial_services"
    )
    assert (
        map_source_industry_label_to_code("Unknown Buzzword", employer_kind="direct")
        is None
    )

    assert effective_job_industry_code(None) is None
    assert (
        effective_job_industry_code(
            CanonicalEmployer(
                canonical_name="Hays",
                normalized_key="hays",
                employer_kind="agency",
                primary_industry_code="banking_investment_ib",
            )
        )
        is None
    )
    assert (
        effective_job_industry_code(
            CanonicalEmployer(
                canonical_name="Acme",
                normalized_key="acme",
                employer_kind="direct",
                primary_industry_code="tech_enterprise_saas",
            )
        )
        == "tech_enterprise_saas"
    )

    # Missing canonical_employers table degrades cleanly to None.
    no_ce_engine, no_ce_factory = _create_sqlite_session_factory(include_canonical=False)
    try:
        with no_ce_factory() as db:
            legacy_co = Company(
                id=_col_uuid(),
                company_id="legacy-1",
                source_site="jobsdb",
                source_company_id="legacy-1",
                name="Legacy Co",
            )
            db.add(legacy_co)
            db.flush()
            assert resolve_or_create_canonical_employer(db, legacy_co) is None
    finally:
        no_ce_engine.dispose()

    engine, factory = _create_sqlite_session_factory(include_canonical=True)
    try:
        with factory() as db:
            # Unseeded company_industries table drops unseeded industry FK safely.
            punct_co = Company(
                id=_col_uuid(),
                company_id="punct-1",
                source_site="jobsdb",
                source_company_id="punct-1",
                name="--- ® ---",
                industry="Software Development",
            )
            db.add(punct_co)
            db.flush()
            punct_emp = resolve_or_create_canonical_employer(db, punct_co)
            assert punct_emp is not None
            assert punct_emp.normalized_key == f"company:{punct_co.id}"
            assert punct_emp.primary_industry_code is None

            reconcile_company_industry_taxonomy(db)
            first_co = Company(
                id=_col_uuid(),
                company_id="nova-hk",
                source_site="jobsdb",
                source_company_id="nova-hk",
                name="Nova Partners (HK) Ltd",
                industry="Consulting",
            )
            second_co = Company(
                id=_col_uuid(),
                company_id="nova-sg",
                source_site="jobstreet_sg",
                source_company_id="nova-sg",
                name="Nova Partners Singapore Pte Ltd",
                industry="Executive Search",
                ai_description="Nova Partners specializes in specialist hiring.",
                ai_description_updated_at=datetime(2026, 6, 1, tzinfo=timezone.utc),
            )
            db.add_all([first_co, second_co])
            db.flush()

            emp1 = resolve_or_create_canonical_employer(db, first_co)
            emp2 = resolve_or_create_canonical_employer(db, second_co)
            assert emp1 is not None and emp2 is not None
            assert emp1.id == emp2.id
            assert emp2.employer_kind == "agency"
            assert emp2.ai_description == "Nova Partners specializes in specialist hiring."
            assert emp2.primary_industry_code == "consulting_professional_services"

            # Subsequent source with older/newer description does not overwrite existing description.
            third_co = Company(
                id=_col_uuid(),
                company_id="nova-li",
                source_site="linkedin",
                source_company_id="nova-li",
                name="Nova Partners",
                ai_description="Should not overwrite",
            )
            db.add(third_co)
            db.flush()
            emp3 = resolve_or_create_canonical_employer(db, third_co)
            assert emp3 is emp2
            assert emp3.ai_description == "Nova Partners specializes in specialist hiring."
    finally:
        engine.dispose()


def test_classification_overrides_resync_resilience_and_duplicate_folding_guards(
    monkeypatch,
):
    engine, factory = _create_sqlite_session_factory(include_canonical=True)
    try:
        with factory() as db:
            reconcile_company_industry_taxonomy(db)
            deleted_co = Company(
                id=_col_uuid(),
                company_id="deleted-co",
                source_site="jobsdb",
                source_company_id="deleted-co",
                name="Deleted Co",
                is_deleted=True,
            )
            active_co = Company(
                id=_col_uuid(),
                company_id="active-co",
                source_site="jobsdb",
                source_company_id="active-co",
                name="Vertex Cloud HK",
                industry="Software Development",
            )
            db.add_all([deleted_co, active_co])
            db.flush()
            emp = resolve_or_create_canonical_employer(db, active_co, auto_commit=True)
            assert emp is not None

            with pytest.raises(LookupError):
                update_employer_classification(
                    db,
                    company_id_or_canonical_id=cast(UUID, deleted_co.id),
                    employer_kind="agency",
                    trigger_search_sync=False,
                )
            with pytest.raises(ValueError, match="employer_kind"):
                update_employer_classification(
                    db,
                    company_id_or_canonical_id=cast(UUID, emp.id),
                    employer_kind="contractor",
                    trigger_search_sync=False,
                )
            with pytest.raises(ValueError, match="Unknown company industry code"):
                update_employer_classification(
                    db,
                    company_id_or_canonical_id=cast(UUID, emp.id),
                    primary_industry_code="not_a_real_code",
                    trigger_search_sync=False,
                )

            # Clear industry via empty string via CanonicalEmployer.id; operator override protects None.
            updated_emp, resolved_co = update_employer_classification(
                db,
                company_id_or_canonical_id=cast(UUID, emp.id),
                primary_industry_code="  ",
                employer_kind="agency",
                operator_override=True,
                trigger_search_sync=False,
            )
            assert resolved_co is not None and resolved_co.id == active_co.id
            assert updated_emp.primary_industry_code is None
            assert updated_emp.industry_override_by_operator is True
            assert updated_emp.employer_kind == "agency"
            assert updated_emp.employer_kind_override_by_operator is True

            # Non-operator enrichment write cannot overwrite operator-cleared industry or kind.
            non_op_emp, _ = update_employer_classification(
                db,
                company_id_or_canonical_id=cast(UUID, active_co.id),
                primary_industry_code="tech_cybersecurity",
                employer_kind="direct",
                operator_override=False,
                trigger_search_sync=False,
            )
            assert non_op_emp.primary_industry_code is None
            assert non_op_emp.employer_kind == "agency"

            # Even without operator flag, existing primary_industry_code resists non-operator overwrite.
            updated_emp.industry_override_by_operator = False
            updated_emp.primary_industry_code = "tech_enterprise_saas"
            db.commit()
            preserved_emp, _ = update_employer_classification(
                db,
                company_id_or_canonical_id=cast(UUID, active_co.id),
                primary_industry_code="fintech_insurance",
                operator_override=False,
                trigger_search_sync=False,
            )
            assert preserved_emp.primary_industry_code == "tech_enterprise_saas"

            # _sync_canonical_employer_jobs_best_effort isolates per-company exceptions.
            db.commit()
            synced_calls: list[object] = []

            def _flaky_sync(_db, cid):
                synced_calls.append(cid)
                raise RuntimeError("meilisearch down")

            monkeypatch.setitem(
                sys.modules,
                "app.search.meilisearch_service",
                SimpleNamespace(sync_company_jobs_best_effort=_flaky_sync),
            )
            _sync_canonical_employer_jobs_best_effort(db, cast(UUID, emp.id))
            assert synced_calls == [active_co.id]
    finally:
        engine.dispose()

    # Duplicate folding guardrails
    ce_id = uuid4()
    jobs = [
        {
            "id": "j1",
            "job_id": "jobsdb:1",
            "source_site": "jobsdb",
            "title": "Senior C++ Systems Engineer",
            "country_code": "HK",
            "company_name": "Acme (HK) Ltd",
        },
        {
            "id": "j2",
            "job_id": "linkedin:2",
            "source_site": "linkedin",
            "title": "Senior C# Systems Engineer",
            "country_code": "HK",
            "company_name": "Acme Limited",
        },
        {
            "id": "j3",
            "job_id": "jobsdb:3",
            "source_site": "jobsdb",
            "title": "Backend Node.js Engineer II",
            "country_code": "HK",
            "company_name": "Acme Limited",
        },
        {
            "id": "j4",
            "job_id": "indeed_hk:4",
            "source_site": "indeed_hk",
            "title": "Backend .NET Engineer II",
            "country_code": "HK",
            "company_name": "Acme Limited",
        },
        {
            "id": "j5",
            "job_id": "linkedin:5",
            "source_site": "linkedin",
            "title": "Backend Node.js Engineer 1",
            "country_code": "HK",
            "company_name": "Acme Limited",
        },
        {
            "id": "j6",
            "job_id": "ctgoodjobs:6",
            "source_site": "ctgoodjobs",
            "title": "Backend Node.js Engineer 2",
            "country_code": "HK",
            "company_name": "Acme Hong Kong Limited",
        },
        {
            "id": "j7",
            "job_id": "jobsdb:7",
            "source_site": "jobsdb",
            "title": "Junior Data Analyst",
            "country_code": "HK",
            "canonical_employer_id": ce_id,
            "company_name": "Brand One",
        },
        {
            "id": "j8",
            "job_id": "linkedin:8",
            "source_site": "linkedin",
            "title": "Senior Data Analyst",
            "country_code": "HK",
            "canonical_employer_id": ce_id,
            "company_name": "Brand Alias",
        },
        {
            "id": "j9",
            "job_id": "indeed_hk:9",
            "source_site": "indeed_hk",
            "title": "Junior Data Analyst (HK)",
            "country_code": "HK",
            "canonical_employer_id": ce_id,
            "company_name": "Completely Different Brand",
        },
        {
            "id": "j10",
            "job_id": "jobsdb:10",
            "source_site": "jobsdb",
            "title": "Backend Node.js Engineer II",
            "country_code": "HK",
            "company_name": "Acme Limited",
        },
        {
            "id": "j11",
            "job_id": "linkedin:11",
            "source_site": "linkedin",
            "title": "",
            "country_code": "HK",
            "company_name": "Acme Limited",
        },
    ]
    folded = fold_suspected_cross_source_duplicates(jobs)
    # j6 folds into j3 (II == 2, normalized name Acme); j9 folds into j7 (shared canonical_employer_id);
    # j10 stays separate because j3 already owns source_site='jobsdb' in that cluster!
    assert [row["job_id"] for row in folded] == [
        "jobsdb:1",
        "linkedin:2",
        "jobsdb:3",
        "indeed_hk:4",
        "linkedin:5",
        "jobsdb:7",
        "linkedin:8",
        "jobsdb:10",
        "linkedin:11",
    ]
    folded_by_id = {row["job_id"]: row for row in folded}
    assert [alt["job_id"] for alt in folded_by_id["jobsdb:3"]["alternate_sources"]] == ["ctgoodjobs:6"]
    assert [alt["job_id"] for alt in folded_by_id["jobsdb:7"]["alternate_sources"]] == ["indeed_hk:9"]


@pytest.mark.asyncio
async def test_ranked_employers_enrichment_locks_and_lead_employer_resolution_edges():
    # Legacy schema without canonical_employers / company_industries tables
    legacy_engine, legacy_factory = _create_sqlite_session_factory(include_canonical=False)
    try:
        with legacy_factory() as db:
            co_ready = Company(
                id=_col_uuid(),
                company_id="leg-ready",
                source_site="jobsdb",
                source_company_id="leg-ready",
                name="Legacy Ready",
                ai_description="Ready description.",
            )
            co_missing = Company(
                id=_col_uuid(),
                company_id="leg-missing",
                source_site="jobsdb",
                source_company_id="leg-missing",
                name="Legacy Missing",
                ai_description="   ",
            )
            db.add_all([co_ready, co_missing])
            db.flush()

            assert len(company_profile_options(db)) == 1
            assert db.query(Company).filter(description_present(db)).count() == 1
            rows = db.query(ranked_employers(db, mode="browse")).all()
            assert {row.company_id: row.missing for row in rows} == {
                co_ready.id: 0,
                co_missing.id: 1,
            }
            with pytest.raises(ValueError, match="Unsupported Company Enrichment mode"):
                ranked_employers(db, mode="invalid_mode")
    finally:
        legacy_engine.dispose()

    # Multi-sibling ranked_employers intersection & deleted sibling exclusion + enrichment service + lead resolution
    engine, factory = _create_sqlite_session_factory(include_canonical=True, include_social=True)
    try:
        with factory() as db:
            reconcile_company_industry_taxonomy(db)
            ce = CanonicalEmployer(
                id=_col_uuid(),
                canonical_name="Aurora Group",
                normalized_key="aurora group",
                employer_kind="direct",
                employer_kind_override_by_operator=True,
                primary_industry_code="tech_it_services",
                industry_override_by_operator=True,
            )
            db.add(ce)
            db.flush()

            sib_a = Company(
                id=_col_uuid(),
                company_id="aur-hk",
                source_site="jobsdb",
                source_company_id="aur-hk",
                name="Aurora HK",
                location="Hong Kong",
                canonical_employer_id=ce.id,
                created_at=datetime(2026, 1, 1),
            )
            sib_b = Company(
                id=_col_uuid(),
                company_id="aur-sg",
                source_site="jobstreet_sg",
                source_company_id="aur-sg",
                name="Aurora Asia",
                location="Singapore",
                canonical_employer_id=ce.id,
                created_at=datetime(2026, 1, 2),
            )
            sib_deleted = Company(
                id=_col_uuid(),
                company_id="aur-del",
                source_site="linkedin",
                source_company_id="aur-del",
                name="Aurora Deleted Secret",
                canonical_employer_id=ce.id,
                is_deleted=True,
            )
            db.add_all([sib_a, sib_b, sib_deleted])
            db.flush()

            # Group matches across siblings (sib_a matches 'HK', sib_b matches 'Singapore'), ignores sib_deleted.
            intersected = db.query(
                ranked_employers(
                    db,
                    mode="browse",
                    matches=(
                        Company.location == "Hong Kong",
                        Company.location == "Singapore",
                    ),
                )
            ).all()
            assert len(intersected) == 1
            assert intersected[0].canonical_employer_id == ce.id

            deleted_match = db.query(
                ranked_employers(
                    db,
                    mode="browse",
                    matches=(Company.name == "Aurora Deleted Secret",),
                )
            ).all()
            assert deleted_match == []

            # _refine_l1_industry_code checks
            assert (
                CompanyEnrichmentService._refine_l1_industry_code(
                    "technology_software",
                    SimpleNamespace(industry=None, name="Guard Corp"),
                    "Builds cloud cybersecurity platform.",
                    employer_kind="direct",
                )
                == "tech_cybersecurity"
            )
            assert (
                CompanyEnrichmentService._refine_l1_industry_code(
                    "technology_software",
                    SimpleNamespace(industry=None, name="Unknown Labs"),
                    "General technology provider.",
                    employer_kind="direct",
                )
                == "technology_software"
            )
            assert (
                CompanyEnrichmentService._refine_l1_industry_code(
                    "technology_software",
                    SimpleNamespace(industry="Software", name="Cyber Recruiters"),
                    "Recruitment staffing agency.",
                    employer_kind="agency",
                )
                == "technology_software"
            )

            # Batch enrichment deduplicates prompt per canonical_employer_id, respects operator overrides, skips deleted.
            calls: list[str] = []

            class _FakeLLM:
                async def generate(self, prompt: str, **_kwargs) -> str:
                    calls.append(prompt)
                    return (
                        '{"ai_description": "Aurora Group builds managed IT systems.", '
                        '"employer_kind": "agency", '
                        '"primary_industry_code": "fintech_insurance", '
                        '"confidence": 0.9}'
                    )

            service = CompanyEnrichmentService(llm=_FakeLLM())
            batch_result = await service.enrich_company_descriptions([sib_a, sib_b], db)
            assert len(calls) == 1
            assert batch_result["processed_count"] == 2
            db.refresh(ce)
            db.refresh(sib_a)
            db.refresh(sib_b)
            db.refresh(sib_deleted)
            assert ce.ai_description == "Aurora Group builds managed IT systems."
            assert ce.employer_kind == "direct"  # protected by employer_kind_override_by_operator
            assert ce.primary_industry_code == "tech_it_services"  # protected by industry_override_by_operator
            assert sib_a.ai_description == "Aurora Group builds managed IT systems."
            assert sib_b.ai_description == "Aurora Group builds managed IT systems."
            assert sib_deleted.ai_description is None

            # Relinking company before publish raises NoResultFound.
            relinked = Company(
                id=_col_uuid(),
                company_id="relink-co",
                source_site="jobsdb",
                source_company_id="relink-co",
                name="Relink Co",
                canonical_employer_id=ce.id,
            )
            db.add(relinked)
            db.flush()
            relinked.canonical_employer_id = _col_uuid()
            with pytest.raises(NoResultFound, match="no longer belongs"):
                service._stage_description(relinked, "Fresh text description.", db=db)
            db.rollback()

            # Optimistic lock detects concurrent modification in _lock_profile_targets.
            (prepared,) = service._prepare_profiles([sib_a], db, force=True, web_search_enabled=False)
            sib_a.ai_description = "Concurrent external edit"
            db.flush()
            with pytest.raises(ValueError, match="Company description changed during generation"):
                service._lock_profile_targets(db, [prepared])
            db.rollback()

            # SocialHiringTriageService._match_employer & LeadPromotionService._resolve_or_create_company
            triage = SocialHiringTriageService(db)
            matched_co, matched_ce = triage._match_employer("Aurora Group (Hong Kong) Pte. Ltd.")
            assert matched_ce is not None and matched_ce.id == ce.id
            assert matched_co is not None and matched_co.canonical_employer_id == ce.id

            post = SocialHiringPost(
                id=_col_uuid(),
                activity_urn="urn:li:activity:999000111",
                provider="linkedin_cdp",
                post_url="https://www.linkedin.com/posts/test-1",
                raw_text="Hiring engineer",
            )
            db.add(post)
            db.flush()

            promoter = LeadPromotionService(db)

            # Empty canonical employer synthesizes social_post:canonical:<uuid>
            orphan_ce = CanonicalEmployer(
                id=_col_uuid(),
                canonical_name="Orphan Brand",
                normalized_key="orphan brand",
                employer_kind="direct",
            )
            db.add(orphan_ce)
            db.flush()
            lead_ce = SocialHiringLead(
                id=_col_uuid(),
                post_id=post.id,
                title="Role A",
                matched_canonical_employer_id=orphan_ce.id,
            )
            created_from_ce = promoter._resolve_or_create_company(lead_ce)
            assert created_from_ce.company_id == f"{SOCIAL_POST_ORIGIN}:canonical:{orphan_ce.id}"
            assert created_from_ce.canonical_employer_id == orphan_ce.id

            # Deleted compatibility slug avoids collision via :<lead.id>
            deleted_compat = Company(
                id=_col_uuid(),
                company_id=f"{SOCIAL_POST_ORIGIN}:slug collide",
                source_site=SOCIAL_POST_ORIGIN,
                source_company_id="slug collide",
                name="Slug Collide",
                is_deleted=True,
            )
            db.add(deleted_compat)
            db.flush()
            lead_slug = SocialHiringLead(
                id=_col_uuid(),
                post_id=post.id,
                title="Role B",
                company_name="Slug Collide Ltd",
            )
            created_slug = promoter._resolve_or_create_company(lead_slug)
            assert created_slug.company_id == f"{SOCIAL_POST_ORIGIN}:slug collide:{lead_slug.id}"
            assert created_slug.canonical_employer_id is not None

            # Nameless lead uses unknown-employer fallback (and avoids deleted unknown-employer)
            lead_unknown = SocialHiringLead(
                id=_col_uuid(),
                post_id=post.id,
                title="Role C",
                company_name=None,
            )
            unknown_co = promoter._resolve_or_create_company(lead_unknown)
            assert unknown_co.company_id == f"{SOCIAL_POST_ORIGIN}:unknown-employer"
            unknown_co.is_deleted = True
            db.flush()
            lead_unknown_2 = SocialHiringLead(
                id=_col_uuid(),
                post_id=post.id,
                title="Role D",
                company_name=None,
            )
            unknown_co_2 = promoter._resolve_or_create_company(lead_unknown_2)
            assert unknown_co_2.company_id == f"{SOCIAL_POST_ORIGIN}:unknown-employer:{lead_unknown_2.id}"
    finally:
        engine.dispose()

    # Keep MagicMock Session branch reference type-checked cleanly
    mock_db = MagicMock(spec=Session)
    assert isinstance(mock_db, Session)
