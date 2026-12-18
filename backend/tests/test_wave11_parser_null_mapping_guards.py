"""Regression tests for null/non-mapping defensive parser guards (Wave 11F, Refs #545)."""

from __future__ import annotations

import json
from types import MappingProxyType

import pytest

from app.sources.connectors.boards.wantedly import (
    parse_wantedly_detail_html,
    parse_wantedly_listing_html,
)
from app.sources.offertoday.parsers import (
    parse_offertoday_listing_response,
    parse_offertoday_listing_rows,
)


@pytest.mark.parametrize(
    "next_data_payload",
    [
        {"props": None},
        {"props": []},
        {"props": {"pageProps": None}},
        {"props": {"pageProps": "invalid"}},
        {"props": {"pageProps": {"__apollo": None}}},
        {"props": {"pageProps": {"__apollo": []}}},
        {"props": {"pageProps": {"__apollo": {"graphqlGatewayInitialState": None}}}},
    ],
)
def test_wantedly_listing_handles_null_and_non_mapping_next_data_layers(
    next_data_payload: dict[str, object],
) -> None:
    html = (
        "<html><head>"
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(next_data_payload)}</script>'
        "</head><body>"
        '<a href="/projects/987654">Backend Engineer</a>'
        "</body></html>"
    )

    result = parse_wantedly_listing_html(html)

    assert len(result.cards) == 1
    assert result.cards[0].source_job_id == "987654"
    assert result.cards[0].title == "Backend Engineer"


@pytest.mark.parametrize(
    "next_data_payload",
    [
        {"props": None},
        {"props": "bad"},
        {"props": {"pageProps": None}},
        {"props": {"pageProps": {"__apollo": None}}},
        {"props": {"pageProps": {"__apollo": 42}}},
    ],
)
def test_wantedly_detail_handles_null_and_non_mapping_next_data_layers(
    next_data_payload: dict[str, object],
) -> None:
    html = (
        "<html><head>"
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(next_data_payload)}</script>'
        '<script type="application/ld+json">'
        '{"@context":"https://schema.org","@type":"JobPosting",'
        '"url":"https://www.wantedly.com/projects/987654",'
        '"title":"Senior Platform Engineer",'
        '"description":"Build resilient crawlers and parsers.",'
        '"hiringOrganization":{"@type":"Organization","name":"Acme HK"}}'
        "</script>"
        "</head><body><main><p>Build resilient crawlers and parsers.</p></main></body></html>"
    )

    detail = parse_wantedly_detail_html(
        html,
        source_url="https://www.wantedly.com/projects/987654",
        fallback_card={
            "source_job_id": "987654",
            "source_url": "https://www.wantedly.com/projects/987654",
            "title": "Senior Platform Engineer",
        },
    )

    assert detail.source_job_id == "987654"
    assert detail.title == "Senior Platform Engineer"
    assert detail.company_name == "Acme HK"


def test_offertoday_listing_skips_non_mapping_rows_and_accepts_generic_mappings() -> None:
    valid_row = {
        "jobId": "100200",
        "encryptJobId": "abc123enc",
        "jobName": "Data Engineer",
        "companyName": "OfferToday Test Co",
        "locationDesc": "Hong Kong",
    }
    readonly_row = MappingProxyType(
        {
            "jobId": "100201",
            "encryptJobId": "def456enc",
            "jobName": "Platform Engineer",
            "companyName": "OfferToday Proxy Co",
            "locationDesc": "Central",
        }
    )

    from_response = parse_offertoday_listing_response(
        {
            "code": 0,
            "data": {
                "resultList": [
                    None,
                    "malformed-entry",
                    123,
                    ["nested-list"],
                    valid_row,
                    readonly_row,
                ]
            },
        }
    )
    from_rows = parse_offertoday_listing_rows(
        (None, 42, "bad", valid_row, readonly_row)
    )

    assert [item["job_id"] for item in from_response] == ["100200", "100201"]
    assert [item["title"] for item in from_response] == [
        "Data Engineer",
        "Platform Engineer",
    ]
    assert [item["job_id"] for item in from_rows] == ["100200", "100201"]
