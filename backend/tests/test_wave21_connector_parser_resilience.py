"""Wave 21F regression tests for connector JSON-LD, CTgoodjobs, Links, JobSpy, and date parser guards."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from app.sources.connectors.agencies.links_international import _format_links_salary
from app.sources.connectors.base import format_json_ld_salary, parse_json_ld_to_detail
from app.sources.connectors.jobspy_base import _format_jobspy_salary
from app.sources.ctgoodjobs.parsers import (
    _job_posting_salary_value,
    _salary_value,
    parse_detail_page as parse_ctgoodjobs_detail_page,
)
from app.sources.jobspy import jobspy_text
from app.utils.data_mapper import parse_listing_date


def test_format_json_ld_salary_rejects_bool_nan_negative_inverted_and_supports_max_only() -> None:
    assert format_json_ld_salary(cast(Any, True)) is None
    assert format_json_ld_salary(cast(Any, False)) is None
    assert format_json_ld_salary("-5000") is None
    assert format_json_ld_salary("0") is None
    assert format_json_ld_salary("NaN") is None

    for bad_scalar in (True, False, 0, -5000, float("nan"), float("inf"), "-100", "inf"):
        assert (
            format_json_ld_salary(
                {"currency": "HKD", "value": {"@type": "QuantitativeValue", "value": bad_scalar}}
            )
            is None
        )
        assert (
            format_json_ld_salary(
                {"currency": True, "value": bad_scalar}
            )
            is None
        )

    # Inverted minValue > maxValue must return None rather than a reversed range
    assert (
        format_json_ld_salary(
            {
                "currency": "HKD",
                "value": {"minValue": 80000, "maxValue": 30000, "unitText": "MONTH"},
            }
        )
        is None
    )

    # Non-string currency / unitText ignored safely; maxValue-only formatted cleanly
    assert (
        format_json_ld_salary(
            {
                "currency": True,
                "value": {"maxValue": 55000, "unitText": "MONTH"},
            }
        )
        == "Up to 55000 per month"
    )
    assert (
        format_json_ld_salary(
            {
                "currency": "HKD",
                "value": {"minValue": 35000, "maxValue": 50000, "unitText": "MONTH"},
            }
        )
        == "HKD 35000 - 50000 per month"
    )

    detail = parse_json_ld_to_detail(
        {
            "title": "Platform Engineer",
            "description": "Build distributed crawlers.",
            "baseSalary": {"currency": "HKD", "value": {"minValue": True, "maxValue": -10}},
        },
        fallback_id="j-1",
        fallback_url="https://example.com/jobs/1",
    )
    assert detail.salary_range is None


def test_ctgoodjobs_salary_and_date_parsers_reject_bool_nan_and_fallback_to_json_ld() -> None:
    for bad in (True, False, 0, -2500, float("nan"), float("-inf"), "-10", "NaN"):
        assert _salary_value({"salaryValue": {"value": bad}}) is None
        assert _job_posting_salary_value({"baseSalary": {"value": bad}}) is None

    assert _salary_value({"salaryValue": {"value": 32000}}) == "32000"
    assert (
        _job_posting_salary_value(
            {
                "baseSalary": {
                    "@type": "MonetaryAmount",
                    "currency": "HKD",
                    "value": {"minValue": 28000, "maxValue": 38000, "unitText": "MONTH"},
                }
            }
        )
        == "HKD 28000 - 38000 per month"
    )
    assert _job_posting_salary_value({"baseSalary": "HK$30,000 - HK$40,000"}) == "HK$30,000 - HK$40,000"

    # Blank startPostDate/endPostDate fall back cleanly to JSON-LD datePosted/validThrough
    job_posting = {
        "@type": "JobPosting",
        "title": "Data Engineer",
        "datePosted": "2026-12-01",
        "validThrough": "2027-01-15",
        "baseSalary": {
            "@type": "MonetaryAmount",
            "currency": "HKD",
            "value": {"minValue": 45000, "maxValue": 60000, "unitText": "MONTH"},
        },
    }
    html = (
        "<html><head>"
        f'<script type="application/ld+json">{json.dumps(job_posting)}</script>'
        "</head><body>"
        "<script>self.__next_f.push([1,\"{\\\"jobContent\\\":{\\\"jobId\\\":\\\"99001\\\","
        "\\\"jobTitle\\\":\\\"Data Engineer\\\",\\\"startPostDate\\\":\\\"   \\\","
        "\\\"endPostDate\\\":\\\"\\\"}}\"]);</script>"
        "</body></html>"
    )
    parsed = parse_ctgoodjobs_detail_page(
        html,
        source_classification_id="ctgoodjobs:it",
        source_classification_name="IT",
        source_classification_slug="it",
        url="https://jobs.ctgoodjobs.hk/job/99001",
    )
    assert parsed["posted_date"] == "2026-12-01"
    assert parsed["expiry_date"] == "2027-01-15"
    assert parsed["salary_range"] == "HKD 45000 - 60000 per month"


def test_links_and_jobspy_salary_and_text_reject_bool_zero_and_inverted_bounds() -> None:
    assert (
        _format_links_salary({"salary_from": 60000, "salary_to": 30000, "salary_type": "MONTHLY"})
        is None
    )
    assert (
        _format_links_salary({"salary_from": 30000, "salary_to": 45000, "salary_type": "MONTHLY"})
        == "30,000 - 45,000 per month"
    )

    assert jobspy_text(True) is None
    assert jobspy_text(False) is None
    assert jobspy_text(float("nan")) is None
    assert jobspy_text("NaT") is None

    assert _format_jobspy_salary({"min_amount": 0, "max_amount": 0, "currency": "HKD"}) is None
    assert (
        _format_jobspy_salary(
            {"min_amount": 90000, "max_amount": 40000, "currency": "HKD", "interval": "monthly"}
        )
        is None
    )
    assert (
        _format_jobspy_salary(
            {"min_amount": True, "max_amount": 45000, "currency": True, "interval": "monthly"}
        )
        == "45,000 per month"
    )
    assert (
        _format_jobspy_salary(
            {"min_amount": 35000, "max_amount": 50000, "currency": "HKD", "interval": "monthly"}
        )
        == "HKD 35,000 - 50,000 per month"
    )


def test_source_calendar_dates_preserve_the_year_without_a_locale_change() -> None:
    months = (
        "January February March April May June July August "
        "September October November December"
    ).split()
    for number, month in enumerate(months, 1):
        expected = datetime(2026, number, 8)
        assert parse_listing_date(f"08 {month} 2026") == expected
        assert parse_listing_date(f" 8  {month[:3].upper()}  2026 ") == expected
    assert parse_listing_date("24 November 2026") == datetime(2026, 11, 24)
    assert parse_listing_date("8 Dec 2026") == datetime(2026, 12, 8)
    assert parse_listing_date("29 Feb 2024") == datetime(2024, 2, 29)
    for invalid in ("29 Feb 2025", "01 NotJuly 2026", "32 May 2026", "7 Jan 26", "01 Jan 2026 closed"):
        assert parse_listing_date(invalid) is None


def test_chinese_card_age_is_relative_only_for_an_explicit_unit_and_suffix() -> None:
    for value, age in (("3 天前", timedelta(days=3)), ("19 小時前", timedelta(hours=19))):
        lower = datetime.now(UTC).replace(tzinfo=None) - age
        parsed = parse_listing_date(value)
        assert parsed and lower <= parsed <= datetime.now(UTC).replace(tzinfo=None) - age
    for invalid in ("1 天", "1 天後", "999999999999999999999 天前", "招聘 2 天前"):
        assert parse_listing_date(invalid) is None


def test_parse_listing_date_handles_overflow_invalid_dates_and_iso_edge_formats() -> None:
    assert parse_listing_date(None) is None
    assert parse_listing_date(cast(Any, True)) is None
    assert parse_listing_date("   ") is None
    assert parse_listing_date("\u767c\u5e03\u65bc999999999\u500b\u6708\u524d") is None
    assert parse_listing_date("999999999 days ago") is None
    assert parse_listing_date("\u767c\u5e03\u65bc02-30") is None

    iso_dt = parse_listing_date("  2026-12-01T10:30:00Z ")
    assert iso_dt is not None
    assert iso_dt.year == 2026 and iso_dt.month == 12 and iso_dt.day == 1
    assert parse_listing_date("yesterday") is not None
