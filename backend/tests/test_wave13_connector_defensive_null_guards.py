"""Wave 13A regression tests for connector defensive null/non-finite/non-mapping guards."""

from __future__ import annotations

import json

from app.sources.connectors.agencies.adecco_hk import AdeccoHKConnector, _format_adecco_salary
from app.sources.connectors.agencies.hays import HaysHKConnector, _format_hays_date
from app.sources.connectors.agencies.robert_half import (
    _format_rh_salary,
    _positive_salary_token,
)
from app.sources.connectors.boards.moovup import (
    _format_moovup_salary,
    parse_moovup_search_payload,
)
from app.sources.connectors.boards.wellfound import parse_wellfound_listing_html


def test_hays_format_date_and_api_total_count_guard_malformed_inputs() -> None:
    assert _format_hays_date({"year": 2026, "month": 12, "day": 9}) == "2026-12-09"
    assert _format_hays_date({"year": "bad", "month": 12, "day": 9}) is None
    assert _format_hays_date({"year": True, "month": 12, "day": 9}) is None
    assert _format_hays_date({"year": 2026, "month": 13, "day": 1}) is None
    assert _format_hays_date({}) is None
    assert _format_hays_date({"year": None}) is None
    assert _format_hays_date(["2026-12-09"]) is None
    assert _format_hays_date("2026-12-09") == "2026-12-09"

    connector = HaysHKConnector()
    payload = {
        "jobs": [
            {
                "title": "Senior Go Engineer",
                "publishDate": {"year": "nope", "month": 1, "day": 2},
                "nonFilterableCustomFields": {"JobId": {"values": ["HAYS-1"]}},
            }
        ],
        "resultCount": float("nan"),
        "pageableCount": True,
        "nextPageToken": "tok-2",
    }
    res, token = connector.parse_api_jobs_payload(
        payload,
        classification_native_id="it",
        classification_label="IT",
        page=1,
    )
    assert token == "tok-2"
    assert len(res.cards) == 1
    assert res.cards[0].posted_date is None
    assert res.total_count is None

    # Explicit 0 resultCount must be preserved instead of falling back to pageableCount
    zero_res, _ = connector.parse_api_jobs_payload(
        {"jobs": [], "resultCount": 0, "pageableCount": 25},
        classification_native_id="it",
        classification_label="IT",
        page=1,
    )
    assert zero_res.total_count == 0


def test_adecco_salary_and_pagination_reject_bool_and_non_finite_values() -> None:
    assert _format_adecco_salary({"minSalary": "nan", "maxSalary": "inf"}) is None
    assert _format_adecco_salary({"minSalary": True, "salaryCurrency": "HKD"}) is None
    assert (
        _format_adecco_salary(
            {
                "minSalary": 40000,
                "maxSalary": 55000,
                "salaryCurrency": "HKD",
                "salaryTimeScale": "MONTHLY",
            }
        )
        == "HKD 40,000 - 55,000 per month"
    )

    connector = AdeccoHKConnector()
    page_res = connector.parse_listing_response(
        {
            "jobs": [
                {
                    "jobId": "ADC-1",
                    "jobTitle": "Financial Analyst",
                    "minSalary": "nan",
                    "maxSalary": float("inf"),
                }
            ],
            "pagination": {"total": float("nan"), "nextRange": float("inf")},
        },
        page=1,
        target_native_id="all",
        target_label="All Jobs",
    )
    assert len(page_res.cards) == 1
    assert page_res.cards[0].salary_range is None
    assert page_res.total_count is None
    assert page_res.has_more is False


def test_robert_half_salary_token_rejects_containers_bool_and_non_finite_floats() -> None:
    assert _positive_salary_token(True) is None
    assert _positive_salary_token({"min": 50000}) is None
    assert _positive_salary_token(["50000"]) is None
    assert _positive_salary_token("NaN") is None
    assert _positive_salary_token(float("inf")) is None
    assert _positive_salary_token("-100") is None
    assert _positive_salary_token("55,000") == "55,000"

    assert (
        _format_rh_salary(
            {
                "payrate_min": "nan",
                "payrate_max": {"bad": 1},
                "salary_currency": "HKD",
            }
        )
        is None
    )


def test_moovup_salary_and_total_count_ignore_non_finite_floats() -> None:
    assert (
        _format_moovup_salary(
            {
                "from_monthly_rate": float("nan"),
                "to_monthly_rate": float("inf"),
                "from_hourly_rate": "nan",
            }
        )
        is None
    )
    assert (
        _format_moovup_salary({"from_monthly_rate": 22000, "to_monthly_rate": 28000})
        == "HKD 22,000 - 28,000 per month"
    )

    result = parse_moovup_search_payload(
        {
            "data": {
                "job_search": {
                    "total": float("nan"),
                    "result": [
                        {
                            "_id": "mv-1",
                            "job_name": "Store Manager",
                            "from_monthly_rate": "nan",
                            "to_monthly_rate": "inf",
                            "company": {"name": "Retail HK"},
                        }
                    ],
                }
            }
        },
        page=1,
    )
    assert len(result.cards) == 1
    assert result.cards[0].salary_range is None
    assert result.total_count is None


def test_wellfound_listing_skips_non_list_highlighted_job_listings() -> None:
    next_payload = {
        "props": {
            "pageProps": {
                "apolloState": {
                    "data": {
                        "StartupResult:1": {
                            "name": "Acme Startup",
                            "highlightedJobListings": 123,
                        },
                        "JobListingSearchResult:99": {
                            "id": "99",
                            "title": "Founding Engineer",
                            "slug": "founding-engineer",
                            "locationNames": ["Hong Kong"],
                        },
                    }
                }
            }
        }
    }
    html = (
        '<html><body><script id="__NEXT_DATA__" type="application/json">'
        f"{json.dumps(next_payload)}</script></body></html>"
    )
    result = parse_wellfound_listing_html(html, page=1)
    assert len(result.cards) == 1
    assert result.cards[0].source_job_id == "99"
    assert result.cards[0].title == "Founding Engineer"
