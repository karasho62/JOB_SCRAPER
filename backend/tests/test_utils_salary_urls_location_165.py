"""Regression tests for salary_currency weekly/biweekly detection, job_urls, and location_normalizer."""

from __future__ import annotations

import pytest

from app.utils.job_urls import build_job_url, resolve_original_job_url
from app.utils.location_normalizer import (
    REGION_HONG_KONG_ISLAND,
    REGION_HONG_KONG_WIDE,
    REGION_SG_WEST,
    normalize_location,
)
from app.utils.salary_currency import (
    detect_salary_period,
    resolve_effective_salary_and_monthly,
)


@pytest.mark.parametrize(
    ("label", "expected"),
    [
        ("HK$8,000 per week", "weekly"),
        ("S$2,500 /wk", "weekly"),
        ("HK$7,500/week", "weekly"),
        ("HK$6,000 weekly", "weekly"),
        ("週薪 HK$8,000", "weekly"),
        ("每週 HK$8,000", "weekly"),
        ("HK$15,000 biweekly", "biweekly"),
        ("HK$15,000 bi-weekly", "biweekly"),
        ("HK$15,000 fortnightly", "biweekly"),
        ("S$4,000 per fortnight", "biweekly"),
        ("雙週薪 HK$15,000", "biweekly"),
        ("兩週薪 HK$15,000", "biweekly"),
    ],
)
def test_detect_salary_period_weekly_and_biweekly(label: str, expected: str) -> None:
    assert detect_salary_period(label) == expected


@pytest.mark.parametrize(
    ("label", "expected_period"),
    [
        ("HK$8,000 per week", "weekly"),
        ("HK$15,000 fortnightly", "biweekly"),
        ("雙週薪 HK$15,000", "biweekly"),
    ],
)
def test_weekly_and_biweekly_salaries_do_not_project_as_monthly(
    label: str,
    expected_period: str,
) -> None:
    proj = resolve_effective_salary_and_monthly(
        salary_label=label,
        salary_min=8000,
        salary_max=10000,
        salary_currency="HKD",
        country_code="HK",
    )
    assert proj.salary_period == expected_period
    assert proj.normalized_monthly_salary_min is None
    assert proj.normalized_monthly_salary_max is None


def test_resolve_original_job_url_strips_and_validates_raw_and_prefixed_jobsdb() -> None:
    assert build_job_url("jobsdb", "jobsdb:123456") == "https://hk.jobsdb.com/job/123456"
    assert build_job_url("jobsdb", "  jobsdb:123456  ") == "https://hk.jobsdb.com/job/123456"
    assert build_job_url("jobsdb", "jobsdb:") is None
    assert build_job_url("jobsdb", "123456\r\nX-Injected: 1") is None
    assert (
        resolve_original_job_url(
            job_id="123456",
            source_site="jobsdb",
            raw_data={"canonical_job_url": "  https://hk.jobsdb.com/job/123456  "},
        )
        == "https://hk.jobsdb.com/job/123456"
    )
    assert (
        resolve_original_job_url(
            job_id="123456",
            source_site="jobsdb",
            raw_data={"canonical_job_url": "https://hk.jobsdb.com/job/123456\r\nX-Injected: 1"},
        )
        == "https://hk.jobsdb.com/job/123456"
    )
    assert (
        resolve_original_job_url(
            job_id="social_post:lead-1",
            source_site="social_post",
            raw_data={"post_url": "  https://www.linkedin.com/posts/hiring-1  "},
        )
        == "https://www.linkedin.com/posts/hiring-1"
    )
    assert (
        resolve_original_job_url(
            job_id="social_post:lead-2",
            source_site="social_post",
            raw_data={"post_url": "https://www.linkedin.com/posts/bad\nline"},
        )
        is None
    )


def test_normalize_location_splits_on_slash_and_semicolon() -> None:
    hk_slash = normalize_location("Wan Chai District / Hong Kong", country_code="HK")
    assert hk_slash.region == REGION_HONG_KONG_ISLAND
    assert hk_slash.district == "Wan Chai District"

    hk_semi = normalize_location("Central; Hong Kong Island", country_code="HK")
    assert hk_semi.region == REGION_HONG_KONG_ISLAND

    hk_multi = normalize_location("Hong Kong / Kowloon", country_code="HK")
    assert hk_multi.region != REGION_HONG_KONG_WIDE

    sg_auto = normalize_location("Jurong East / Singapore")
    assert sg_auto.country_code == "SG"
    assert sg_auto.region == REGION_SG_WEST
    assert sg_auto.district == "Jurong East"
