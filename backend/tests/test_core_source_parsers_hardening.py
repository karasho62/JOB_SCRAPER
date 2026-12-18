"""Behavioral regression tests for SEEK, OfferToday, and CTgoodjobs parsers (#392)."""

from __future__ import annotations

from app.sources.ctgoodjobs.parsers import parse_category_page as parse_ctgoodjobs_category_page
from app.sources.offertoday.parsers import (
    parse_offertoday_detail_response,
    parse_offertoday_listing_response,
)
from app.sources.seek.config import JOBSTREET_SG_CONFIG
from app.sources.seek.parsers import (
    normalize_seek_apollo_job_v7,
    parse_seek_detail_redux_data,
    transform_seek_job,
)
from app.utils.data_mapper import parse_salary_range


def test_transform_seek_job_handles_null_work_arrangements_data() -> None:
    transformed = transform_seek_job(
        {
            "id": "991122",
            "title": "Platform Engineer",
            "workArrangements": {"data": None},
            "locations": None,
            "classifications": None,
        },
        site_config=JOBSTREET_SG_CONFIG,
    )

    assert transformed["external_id"] == "991122"
    assert transformed["work_arrangements"] == []


def test_parse_seek_detail_redux_data_handles_null_nested_objects() -> None:
    assert parse_seek_detail_redux_data({"jobdetails": None}, "991122") is None
    assert parse_seek_detail_redux_data({"jobdetails": {"result": None}}, "991122") is None


def test_normalize_seek_apollo_job_does_not_fabricate_default_currency() -> None:
    missing_currency = normalize_seek_apollo_job_v7(
        {
            "id": "88001",
            "title": "Backend Engineer",
            "cjs": {"salary": {"hideSalary": False}},
            "salary": {"min": 5500, "max": 7500, "period": "month"},
        },
        cache={},
        site_config=JOBSTREET_SG_CONFIG,
    )
    assert missing_currency is not None
    salary_label = missing_currency["salaryLabel"]
    assert salary_label is not None
    assert "SGD" not in salary_label
    assert "HKD" not in salary_label
    salary_min, salary_max, source_currency = parse_salary_range(salary_label)
    assert (salary_min, salary_max) == (5500, 7500)
    assert source_currency is None

    explicit_currency = normalize_seek_apollo_job_v7(
        {
            "id": "88002",
            "title": "Backend Engineer",
            "cjs": {"salary": {"hideSalary": False}},
            "salary": {"min": 5500, "max": 7500, "currency": "SGD", "period": "month"},
        },
        cache={},
        site_config=JOBSTREET_SG_CONFIG,
    )
    assert explicit_currency is not None
    assert explicit_currency["salaryLabel"] == "SGD 5,500 – 7,500 per month"
    assert parse_salary_range(explicit_currency["salaryLabel"]) == (5500, 7500, "SGD")


def test_offertoday_detail_preserves_hk_salary_prefix_and_handles_null_listing_data() -> None:
    detail = parse_offertoday_detail_response(
        {
            "code": 0,
            "data": {
                "jobId": "job-101",
                "encryptJobId": "enc-101",
                "jobName": "Software Engineer",
                "salaryDesc": "HK $25,000 - $35,000 per month",
                "jobDesc": "<p>Build systems</p>",
            },
        }
    )
    assert detail["salary_range"] == "HK $25,000 - $35,000 per month"
    assert parse_salary_range(detail["salary_range"]) == (25000, 35000, "HKD")

    assert parse_offertoday_listing_response({"data": None}) == []
    assert parse_offertoday_listing_response({"data": {"resultList": None}}) == []
    assert parse_offertoday_listing_response({"data": "unexpected"}) == []  # type: ignore[dict-item]


def test_ctgoodjobs_category_page_rejects_boolean_number_of_items() -> None:
    html = """
    <html>
      <head>
        <title>IT Jobs</title>
        <script type="application/ld+json">
          {"@type": "ItemList", "name": "IT Jobs", "numberOfItems": true, "itemListElement": []}
        </script>
      </head>
      <body></body>
    </html>
    """
    parsed = parse_ctgoodjobs_category_page(
        html,
        category_slug="it",
        source_classification_id="ctgoodjobs:10",
        source_classification_name="IT",
        page=1,
        url="https://www.ctgoodjobs.hk/jobs/it",
    )
    assert parsed["total_count"] is None
    assert "missing_number_of_items" in parsed["errors"]
