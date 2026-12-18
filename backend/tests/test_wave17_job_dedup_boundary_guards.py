"""Wave 17A boundary tests for job dedup, source identity, fingerprint, and URL normalization (Refs #622)."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from app.job_intelligence.enrichment_evidence import source_enrichment_input_fingerprint
from app.job_intelligence.foundation.hashing import canonical_json
from app.models.job import Job
from app.services.canonical_employer_service import (
    _extract_employer_bucket,
    _normalize_job_title,
    detect_agency_kind,
    fold_suspected_cross_source_duplicates,
    normalize_employer_name,
)
from app.utils.job_urls import build_job_url, resolve_original_job_url
from app.utils.source_identity import (
    build_compat_company_id,
    build_compat_job_id,
    derive_source_company_id_from_raw_data,
    normalize_source_site,
    strip_source_prefix,
)


def test_invisible_unicode_stripped_across_employer_agency_title_and_dedup() -> None:
    assert normalize_employer_name("Acm\u200be\u00ad (HK)\ufeff Ltd") == "acme"
    assert normalize_employer_name(cast(Any, True)) == ""
    assert detect_agency_kind("Re\u200bcruitment\u200d Co") == "agency"
    assert detect_agency_kind(cast(Any, False)) == "direct"
    assert _normalize_job_title("Soft\u200bware\u00ad Engi\ufeffneer") == "software engineer"

    folded = fold_suspected_cross_source_duplicates(
        [
            {
                "id": "j1",
                "job_id": "jobsdb:1",
                "source_site": "jobsdb",
                "country_code": "HK",
                "title": "Software Engineer",
                "company_name": "Acme Ltd",
            },
            {
                "id": "j2",
                "job_id": "linkedin:2",
                "source_site": "linkedin",
                "country_code": "HK",
                "title": "Soft\u200bware\u00ad Engi\ufeffneer",
                "company_name": "Acm\u200be Limited",
            },
        ]
    )
    assert len(folded) == 1
    assert len(folded[0]["alternate_sources"]) == 1
    assert folded[0]["alternate_sources"][0]["job_id"] == "linkedin:2"


def test_duplicate_folding_normalizes_uuid_buckets_whitespace_fallbacks_and_threshold() -> None:
    shared_uuid = UUID("12345678-1234-5678-1234-567812345678")
    assert (
        _extract_employer_bucket(SimpleNamespace(canonical_employer_id=f"  {str(shared_uuid).upper()} \n"))
        == f"ce:{shared_uuid}"
    )
    assert (
        _extract_employer_bucket(SimpleNamespace(canonical_employer_id=True, company_name="Bool Co"))
        == "name:bool co"
    )

    primary = SimpleNamespace(
        id=uuid4(),
        job_id="jobsdb:101",
        source_site="   ",
        country_code="   ",
        title="Backend Platform Engineer",
        canonical_employer_id=shared_uuid,
        company=SimpleNamespace(name="Vertex Cloud", canonical_employer_id=shared_uuid),
        company_name=None,
        original_job_url="   ",
        posted_date=None,
    )
    secondary = SimpleNamespace(
        id=uuid4(),
        job_id="linkedin:202",
        source_site=" LinkedIn ",
        country_code=" hk ",
        title="Backend Platform Engineer",
        canonical_employer_id=f" {str(shared_uuid).upper()} ",
        company=None,
        company_name="Different Display Name",
        original_job_url="   ",
        posted_date=None,
    )

    folded = fold_suspected_cross_source_duplicates([primary, secondary])
    assert len(folded) == 1
    assert folded[0]["source_site"] == "jobsdb"
    assert folded[0]["country_code"] == "HK"
    assert folded[0]["original_job_url"] == "https://hk.jobsdb.com/job/101"
    alt = folded[0]["alternate_sources"][0]
    assert alt["source_site"] == "linkedin"
    assert alt["country_code"] == "HK"
    assert alt["original_job_url"] == "https://www.linkedin.com/jobs/view/202"

    for bad_threshold in (0.0, -0.5, 1.01, float("nan"), float("inf"), True):
        with pytest.raises(ValueError, match="title_similarity_threshold"):
            fold_suspected_cross_source_duplicates(
                [primary, secondary],
                title_similarity_threshold=cast(float, bad_threshold),
            )


def test_job_urls_cleans_case_malformed_urls_whitespace_sources_and_json_raw_data() -> None:
    assert (
        resolve_original_job_url(
            job_id="123456",
            source_site="jobsdb",
            raw_data='{"canonical_job_url": "  HTTPS://hk.jobsdb.com/job/123456?ref=nav  "}',
        )
        == "https://hk.jobsdb.com/job/123456?ref=nav"
    )

    for bad_url in (
        "https://",
        "https:///job/123",
        "https://hk.jobsdb.com/job/123 456",
        "https://[::1",
        123,
    ):
        assert (
            resolve_original_job_url(
                job_id="123456",
                source_site="jobsdb",
                raw_data={"canonical_job_url": bad_url},
            )
            == "https://hk.jobsdb.com/job/123456"
        )

    assert (
        resolve_original_job_url(
            job_id="123456",
            source_site="   ",
            raw_data="{invalid-json",
        )
        == "https://hk.jobsdb.com/job/123456"
    )
    assert (
        resolve_original_job_url(
            job_id="123456",
            source_site=cast(Any, True),
            raw_data=None,
        )
        == "https://hk.jobsdb.com/job/123456"
    )
    assert build_job_url("jobsdb", "jobsdb:123 456") is None
    assert build_job_url("jobsdb", "  \t  ") is None


def test_source_identity_strips_post_prefix_whitespace_and_bool_guards() -> None:
    assert normalize_source_site(True) == "jobsdb"
    assert normalize_source_site("  LinkedIn  ") == "linkedin"
    assert strip_source_prefix("jobsdb:   12345  ", "jobsdb") == "12345"
    assert strip_source_prefix(True, "jobsdb") == ""
    assert build_compat_job_id("linkedin", "linkedin:   98765  ") == "linkedin:98765"
    assert build_compat_job_id("jobsdb", "jobsdb:   ") == ""
    assert build_compat_company_id("ctgoodjobs", "CTGOODJOBS:   c-42 ") == "ctgoodjobs:c-42"

    assert derive_source_company_id_from_raw_data("jobsdb", {"company_id": True}) is None
    assert derive_source_company_id_from_raw_data("jobsdb", {"advertiser_id": 7788}) == "7788"
    assert (
        derive_source_company_id_from_raw_data(
            "jobsdb",
            {"raw_data": {"advertiser": {"id": "  adv-99  "}}},
        )
        == "adv-99"
    )


def test_enrichment_fingerprint_and_canonical_json_boundary_contracts() -> None:
    base_job = cast(
        Job,
        SimpleNamespace(
            source_site="  JobsDB ",
            source_job_id="1001",
            title="Staff Data Engineer",
            description=None,
            source_classification_name=None,
            source_subclassification_name=None,
        ),
    )
    empty_equiv_job = cast(
        Job,
        SimpleNamespace(
            source_site="jobsdb",
            source_job_id="1001",
            title="Staff Data Engineer",
            description="",
            source_classification_name="",
            source_subclassification_name="",
        ),
    )
    assert source_enrichment_input_fingerprint(base_job, "hash-1") == (
        source_enrichment_input_fingerprint(empty_equiv_job, "hash-1")
    )

    changed_desc_job = cast(
        Job,
        SimpleNamespace(
            source_site="jobsdb",
            source_job_id="1001",
            title="Staff Data Engineer",
            description="Build pipelines",
            source_classification_name="",
            source_subclassification_name="",
        ),
    )
    assert source_enrichment_input_fingerprint(base_job, "hash-1") != (
        source_enrichment_input_fingerprint(changed_desc_job, "hash-1")
    )

    with pytest.raises(ValueError):
        canonical_json({"score": float("nan")})
    with pytest.raises(TypeError, match="timezone"):
        canonical_json({"ts": datetime(2026, 12, 18, 12, 0)})
    with pytest.raises(TypeError, match="strings"):
        canonical_json({1: "bad-key"})
    assert '"ts":"2026-12-18T12:00:00+00:00"' in canonical_json(
        {"ts": datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)}
    )
