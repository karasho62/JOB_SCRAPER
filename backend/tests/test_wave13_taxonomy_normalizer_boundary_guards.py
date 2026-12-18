"""Wave 13H regression tests for taxonomy and utils normalizer boundary guards."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.job_intelligence.current_taxonomies.enrichment import (
    normalize_exact_skill_key as enrichment_normalize_exact_skill_key,
    normalize_skill_text as enrichment_normalize_skill_text,
)
from app.job_intelligence.current_taxonomies.normalization import (
    normalize_exact_skill_key,
    normalize_skill_lookup_key,
    normalize_skill_text,
)
from app.job_intelligence.current_taxonomies.read_model import CurrentTaxonomyReader
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.job import Job
from app.utils.data_mapper import (
    map_ctgoodjobs_scraped_job_to_db,
    parse_listing_date,
    parse_salary_range,
)
from app.utils.location_normalizer import REGION_OTHER, normalize_location
from app.utils.salary_currency import (
    resolve_effective_salary_and_monthly,
    salary_currency_evidence,
)


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_for_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


def test_data_mapper_guards_non_string_dates_overflow_and_bool_salary_bounds() -> None:
    assert parse_listing_date(None) is None
    assert parse_listing_date("   ") is None
    assert parse_listing_date(cast(Any, 12345)) is None
    assert parse_listing_date(cast(Any, float("nan"))) is None
    assert parse_listing_date("發布於99999999個月前") is None
    assert parse_listing_date("9999999999 days ago") is None
    assert parse_listing_date("2026-12-18T10:00:00Z") is not None

    assert parse_salary_range(None) == (None, None, None)
    assert parse_salary_range("   ") == (None, None, None)
    assert parse_salary_range(cast(Any, 45000)) == (None, None, None)
    assert parse_salary_range("HK$30,000 - HK$40,000 per month") == (30000, 40000, "HKD")

    # Python isinstance(True, int) is True; ctgoodjobs mapper must ignore bool bounds
    mapped = map_ctgoodjobs_scraped_job_to_db(
        {
            "job_id": "ctg-1",
            "title": "QA Engineer",
            "salary": "HK$25,000 - HK$35,000 per month",
            "salary_min": True,
            "salary_max": False,
        },
        company_id="ctgoodjobs:co-1",
    )
    assert mapped["salary_min"] == 25000
    assert mapped["salary_max"] == 35000
    assert mapped["salary_currency"] == "HKD"


def test_salary_currency_and_location_normalizers_handle_non_finite_and_non_strings() -> None:
    assert salary_currency_evidence(cast(Any, None)) == frozenset()
    assert salary_currency_evidence(cast(Any, 123)) == frozenset()
    assert salary_currency_evidence("$30,000") == frozenset()
    assert salary_currency_evidence("HK$30,000") == frozenset({"HKD"})

    nan_proj = resolve_effective_salary_and_monthly(
        salary_label="HK$480,000 per annum",
        salary_min=cast(Any, float("nan")),
        salary_max=cast(Any, float("inf")),
        salary_currency="HKD",
        country_code="HK",
    )
    assert nan_proj.normalized_monthly_salary_min is None
    assert nan_proj.normalized_monthly_salary_max is None

    bool_neg_proj = resolve_effective_salary_and_monthly(
        salary_label="$30,000 per month",
        salary_min=cast(Any, True),
        salary_max=-5000,
        country_code="HK",
    )
    assert bool_neg_proj.normalized_monthly_salary_min is None
    assert bool_neg_proj.normalized_monthly_salary_max is None
    assert bool_neg_proj.effective_salary_currency is None

    annual_proj = resolve_effective_salary_and_monthly(
        salary_label="SGD 120,000 per annum",
        salary_min=120000,
        salary_max=144000,
        salary_currency="SGD",
        country_code="SG",
    )
    assert annual_proj.normalized_monthly_salary_min == 10000
    assert annual_proj.normalized_monthly_salary_max == 12000

    for bad_loc in (None, "", "   ", 123, {"district": "Central"}):
        loc = normalize_location(cast(Any, bad_loc), country_code="HK")
        assert loc.region == REGION_OTHER
        assert loc.district is None
        assert loc.raw == ""


def test_skill_normalization_rejects_bool_and_non_finite_floats() -> None:
    for fn in (normalize_skill_text, enrichment_normalize_skill_text):
        assert fn(None) == ""
        assert fn("") == ""
        assert fn("   ") == ""
        assert fn(True) == ""
        assert fn(False) == ""
        assert fn(float("nan")) == ""
        assert fn(float("inf")) == ""
        assert fn(float("-inf")) == ""
        assert fn("  Node\u2013JS \n") == "Node-JS"

    assert normalize_exact_skill_key(float("nan")) == ""
    assert enrichment_normalize_exact_skill_key(True) == ""
    assert normalize_exact_skill_key(" C++ ") == "c++"
    assert normalize_skill_lookup_key(float("inf")) == ""


@contextmanager
def _taxonomy_sqlite_session() -> Iterator[Session]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = (
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        CurrentTaxonomyNodeRecord.__table__,
        CurrentTaxonomyAliasRecord.__table__,
        CurrentJobSkillAssignment.__table__,
        CurrentSkillCandidate.__table__,
        CurrentJobSkillMention.__table__,
    )
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine, autocommit=False, autoflush=False)
    db = factory()
    try:
        yield db
    finally:
        db.close()
        engine.dispose()


def test_current_taxonomy_reader_drops_non_finite_candidate_confidence() -> None:
    job_id = uuid4()
    cand_id = uuid4()
    mention_id = uuid4()

    class _FakeDb:
        def execute(self, *_args: Any, **_kwargs: Any) -> list[Any]:
            return []

        def scalars(self, *_args: Any, **_kwargs: Any) -> list[Any]:
            return [
                SimpleNamespace(
                    id=mention_id,
                    job_id=job_id,
                    candidate_id=cand_id,
                    raw_name="Rustacean",
                    normalized_key="rustacean",
                    source="llm_extract",
                    confidence=float("nan"),
                    provenance={"from": "test"},
                )
            ]

    reader = CurrentTaxonomyReader(cast(Session, _FakeDb()))
    state = reader.get_job_skills(job_id)
    assert len(state.candidate_mentions) == 1
    assert state.candidate_mentions[0].confidence is None

    with _taxonomy_sqlite_session() as db:
        real_reader = CurrentTaxonomyReader(db)
        assert real_reader.resolve_assignable_codes("skill", ()) == ()
