"""Wave 21C regression tests for canonical employer, company upsert, and promotion guards."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Iterator, cast
from uuid import UUID, uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError
import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.api.companies import router as companies_router
from app.data.company_industries import reconcile_company_industry_taxonomy
from app.database import Base, get_db
from app.leads.promotion_service import SOCIAL_POST_ORIGIN, LeadPromotionService
from app.models import CanonicalEmployer, Company, CompanyIndustry, Job
from app.repositories.company_repository import CompanyRepository
from app.schemas.company import CompanyCreateSchema
from app.services.canonical_employer_service import (
    fold_suspected_cross_source_duplicates,
    normalize_employer_name,
    resolve_or_create_canonical_employer,
    update_employer_classification,
)


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


def _create_sqlite_factory() -> tuple[Any, sessionmaker[Session]]:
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


def test_resolve_canonical_employer_whitespace_description_and_unflushed_blank_key_guards() -> None:
    assert normalize_employer_name("Nova™ Cloud (HK) Ltd") == "nova cloud"
    assert normalize_employer_name(cast(Any, True)) == ""

    engine, factory = _create_sqlite_factory()
    try:
        with factory() as db:
            reconcile_company_industry_taxonomy(db)

            # Unflushed blank/symbol-only companies with empty/whitespace company_id must get
            # distinct company:<uuid> keys from flush(), never "company:None" or "company:".
            blank_one = Company(
                company_id="",
                source_site="jobsdb",
                source_company_id="blank-1",
                name="   ",
            )
            blank_two = Company(
                company_id="   ",
                source_site="jobsdb",
                source_company_id="blank-2",
                name="® ™ ---",
            )
            db.add(blank_one)
            emp_one = resolve_or_create_canonical_employer(db, blank_one)
            db.add(blank_two)
            emp_two = resolve_or_create_canonical_employer(db, blank_two)
            assert emp_one is not None and emp_two is not None
            assert emp_one.id != emp_two.id
            assert emp_one.normalized_key == f"company:{blank_one.id}"
            assert emp_two.normalized_key == f"company:{blank_two.id}"

            # Whitespace/BOM-only descriptions must not be stored on CanonicalEmployer
            # and must not block backfill from a valid sibling description.
            sib_blank = Company(
                id=cast(Any, uuid4()),
                company_id="blank-desc-co",
                source_site="jobsdb",
                source_company_id="blank-desc-co",
                name="Aurora Cloud (HK) Ltd",
                ai_description=" \ufeff\t\n ",
                ai_description_updated_at=datetime(2026, 6, 1, tzinfo=timezone.utc),
            )
            db.add(sib_blank)
            db.flush()
            employer = resolve_or_create_canonical_employer(db, sib_blank)
            assert employer is not None
            assert employer.ai_description is None
            assert employer.ai_description_updated_at is None

            # Simulate an already-whitespace CanonicalEmployer receiving a real sibling.
            employer.ai_description = "   \u3000 "
            sib_valid = Company(
                id=cast(Any, uuid4()),
                company_id="valid-desc-co",
                source_site="linkedin",
                source_company_id="valid-desc-co",
                name="Aurora Cloud",
                ai_description="Aurora Cloud builds regional developer infrastructure.",
                ai_description_updated_at=datetime(2026, 6, 2, tzinfo=timezone.utc),
            )
            db.add(sib_valid)
            db.flush()
            backfilled = resolve_or_create_canonical_employer(db, sib_valid)
            assert backfilled is employer
            assert backfilled.ai_description == (
                "Aurora Cloud builds regional developer infrastructure."
            )
    finally:
        engine.dispose()


def test_update_employer_classification_rejects_bool_and_non_string_inputs() -> None:
    engine, factory = _create_sqlite_factory()
    try:
        with factory() as db:
            reconcile_company_industry_taxonomy(db)
            co = Company(
                id=cast(Any, uuid4()),
                company_id="class-guard-1",
                source_site="jobsdb",
                source_company_id="class-guard-1",
                name="Vertex Labs",
            )
            db.add(co)
            db.flush()
            employer = resolve_or_create_canonical_employer(db, co)
            assert employer is not None and employer.id is not None
            employer_id = cast(UUID, employer.id)

            for bad_kind in (True, False, 123, ["direct"], "unknown"):
                with pytest.raises(ValueError, match="employer_kind"):
                    update_employer_classification(
                        db,
                        company_id_or_canonical_id=employer_id,
                        employer_kind=bad_kind,
                        auto_commit=False,
                        trigger_search_sync=False,
                    )

            for bad_industry in (True, False, 42, {"code": "qa"}):
                with pytest.raises(ValueError, match="primary_industry_code"):
                    update_employer_classification(
                        db,
                        company_id_or_canonical_id=employer_id,
                        primary_industry_code=bad_industry,
                        auto_commit=False,
                        trigger_search_sync=False,
                    )

            updated, _ = update_employer_classification(
                db,
                company_id_or_canonical_id=employer_id,
                employer_kind="  AGENCY ",
                primary_industry_code="  tech_enterprise_saas ",
                auto_commit=False,
                trigger_search_sync=False,
            )
            assert updated.employer_kind == "agency"
            assert updated.primary_industry_code == "tech_enterprise_saas"

            cleared, _ = update_employer_classification(
                db,
                company_id_or_canonical_id=employer_id,
                primary_industry_code="   ",
                auto_commit=False,
                trigger_search_sync=False,
            )
            assert cleared.primary_industry_code is None
    finally:
        engine.dispose()


def test_fold_duplicates_normalizes_uuid_format_for_canonical_employer_buckets() -> None:
    ce_uuid = uuid4()
    jobs = [
        {
            "id": "1",
            "job_id": "jobsdb:1",
            "source_site": "jobsdb",
            "title": "Senior Backend Engineer",
            "country_code": "HK",
            "canonical_employer_id": ce_uuid.hex,
        },
        {
            "id": "2",
            "job_id": "linkedin:2",
            "source_site": "linkedin",
            "title": "Senior Backend Engineer (HK)",
            "country_code": "HK",
            "canonical_employer_id": f"  {str(ce_uuid).upper()}  ",
        },
        {
            "id": "3",
            "job_id": "jobstreet_sg:3",
            "source_site": "jobstreet_sg",
            "title": "Senior Backend Engineer",
            "country_code": "SG",
            "canonical_employer_id": ce_uuid,
        },
        {
            "id": "4",
            "job_id": "indeed_hk:4",
            "source_site": "indeed_hk",
            "title": "Senior Backend Engineer",
            "country_code": "HK",
            "canonical_employer_id": True,
        },
    ]

    folded = fold_suspected_cross_source_duplicates(jobs)
    # Hyphenless hex and uppercase dashed UUID fold into one HK cluster; SG and bool stay separate.
    assert [item["job_id"] for item in folded] == [
        "jobsdb:1",
        "jobstreet_sg:3",
        "indeed_hk:4",
    ]
    assert [alt["job_id"] for alt in folded[0]["alternate_sources"]] == ["linkedin:2"]

    for bad_threshold in (True, float("nan"), 0.0, 1.5):
        with pytest.raises(ValueError, match="title_similarity_threshold"):
            fold_suspected_cross_source_duplicates(
                jobs, title_similarity_threshold=cast(Any, bad_threshold)
            )


def test_company_schema_blank_id_non_str_fields_and_api_conflict_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    blank_id = CompanyCreateSchema.model_validate(
        {"name": "  Blank ID Labs  ", "company_id": "   ", "industry": "   "}
    )
    assert blank_id.company_id is None
    assert blank_id.industry is None

    for bad_payload in (
        {"name": "Acme", "company_id": True},
        {"name": "Acme", "industry": False},
        {"name": "Acme", "location": 123},
    ):
        with pytest.raises(ValidationError):
            CompanyCreateSchema.model_validate(bad_payload)

    engine, factory = _create_sqlite_factory()
    try:
        app = FastAPI()
        app.include_router(companies_router, prefix="/api")

        def override_db() -> Iterator[Session]:
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        created = client.post(
            "/api/companies",
            json={"name": "Nova AI", "company_id": "   ", "industry": "  FinTech  "},
        )
        assert created.status_code == 200, created.text
        assert created.json()["company_id"].startswith("manual:")

        # Simulate concurrent IntegrityError during commit -> clean 409 instead of 500.
        race_db = factory()
        try:
            def _raise_integrity() -> None:
                raise IntegrityError("INSERT", {}, Exception("duplicate company_id"))

            monkeypatch.setattr(race_db, "commit", _raise_integrity)

            def override_race_db() -> Iterator[Session]:
                yield race_db

            app.dependency_overrides[get_db] = override_race_db
            conflict = client.post(
                "/api/companies",
                json={"name": "Race Corp", "company_id": "manual:race-1"},
            )
            assert conflict.status_code == 409
            assert conflict.json()["detail"] == "Company already exists"
        finally:
            race_db.close()
    finally:
        engine.dispose()


def test_company_repository_upsert_protected_keys_and_lead_promotion_soft_delete_recovery() -> None:
    engine, factory = _create_sqlite_factory()
    try:
        with factory() as db:
            reconcile_company_industry_taxonomy(db)
            repo = CompanyRepository()

            created, action = repo.upsert_company(
                db,
                {
                    "company_id": "seek:hk-100",
                    "source_site": "seek",
                    "source_company_id": "hk-100",
                    "name": "Meridian Systems",
                },
            )
            assert action == "created"
            original_id = created.id
            original_ce_id = created.canonical_employer_id
            assert original_ce_id is not None

            # Protected keys in upsert_company must not soft-delete or overwrite id/canonical link,
            # while newly populated industry & ai_description backfill the linked CanonicalEmployer.
            fake_id = uuid4()
            updated, update_action = repo.upsert_company(
                db,
                {
                    "id": fake_id,
                    "is_deleted": True,
                    "canonical_employer_id": fake_id,
                    "company_id": "seek:hk-100",
                    "source_site": "seek",
                    "source_company_id": "hk-100",
                    "name": "Meridian Systems",
                    "industry": "Cybersecurity",
                    "ai_description": "Meridian Systems secures enterprise cloud workloads.",
                },
            )
            assert update_action == "updated"
            assert updated.id == original_id
            assert updated.is_deleted is False
            assert updated.canonical_employer_id == original_ce_id

            ce = db.get(CanonicalEmployer, original_ce_id)
            assert ce is not None
            assert ce.primary_industry_code == "tech_cybersecurity"
            assert ce.ai_description == "Meridian Systems secures enterprise cloud workloads."

            # Lead promotion: soft-deleted social_post:canonical:<ce_id> row must not trigger
            # IntegrityError when resolving the canonical employer company.
            orphan_ce = CanonicalEmployer(
                canonical_name="Orphaned Canonical Co",
                normalized_key="orphaned canonical co",
                employer_kind="direct",
            )
            db.add(orphan_ce)
            db.flush()
            deleted_compat = Company(
                company_id=f"{SOCIAL_POST_ORIGIN}:canonical:{orphan_ce.id}",
                source_site=SOCIAL_POST_ORIGIN,
                source_company_id=f"canonical:{orphan_ce.id}",
                name="Orphaned Canonical Co",
                is_deleted=True,
                canonical_employer_id=None,
            )
            db.add(deleted_compat)
            db.commit()

            lead_id = uuid4()
            lead_stub = SimpleNamespace(
                id=lead_id,
                matched_company_id=None,
                matched_canonical_employer_id=orphan_ce.id,
                company_name="Orphaned Canonical Co",
            )
            resolved = LeadPromotionService(db)._resolve_or_create_company(cast(Any, lead_stub))
            db.flush()
            assert resolved.id != deleted_compat.id
            assert resolved.canonical_employer_id == orphan_ce.id
            assert resolved.company_id == (
                f"{SOCIAL_POST_ORIGIN}:canonical:{orphan_ce.id}:{lead_id}"
            )
    finally:
        engine.dispose()
