"""Unit tests for Wave 11C malformed HTML/JSON and missing-field parser guards (Issue #545)."""

from __future__ import annotations

from typing import Any, cast

import pytest
from bs4 import BeautifulSoup

from app.sources.connectors.boards.jump_mingpao import (
    _active_jump_pagination_page,
    _is_disabled_next,
    extract_jump_job_id,
    parse_jump_mingpao_detail_html,
    parse_jump_mingpao_listing_html,
)
from app.sources.connectors.boards.wantedly import (
    _extract_wantedly_json_ld,
    parse_wantedly_detail_html,
    parse_wantedly_listing_html,
)
from app.sources.ctgoodjobs.parsers import (
    parse_category_page as parse_ctgoodjobs_category_page,
    parse_detail_page as parse_ctgoodjobs_detail_page,
)
from app.sources.offertoday.detail_identity import OfferTodayIdentityError
from app.sources.offertoday.parsers import (
    OfferTodayPayloadParseError,
    parse_offertoday_detail_response,
    parse_offertoday_listing_response,
)
from app.sources.seek.parsers import (
    extract_seek_redux_data,
    normalize_seek_apollo_job_v7,
    parse_seek_detail_page,
    parse_seek_search_response,
    parse_seek_total_count_text,
)


def test_seek_parsers_tolerate_malformed_html_non_dict_rows_and_corrupt_redux() -> None:
    assert extract_seek_redux_data("<html><body>no redux here</body></html>") is None
    assert extract_seek_redux_data("<script>window.SEEK_REDUX_DATA = 123;</script>") is None
    assert extract_seek_redux_data("<script>window.SEEK_REDUX_DATA = {\"a\": </script>") is None
    assert extract_seek_redux_data("<script>window.SEEK_REDUX_DATA = {bad_json};</script>") is None

    # Escaped quotes and braces inside JSON strings must not prematurely terminate extraction.
    redux_html = (
        '<script>window.SEEK_REDUX_DATA = {"note": "brace } \\"escaped\\"", "count": 2};</script>'
    )
    assert extract_seek_redux_data(redux_html) == {
        "note": 'brace } "escaped"',
        "count": 2,
    }

    search_parsed = parse_seek_search_response(
        {"data": [None, "bad-row", 42], "totalCount": 0}
    )
    assert search_parsed["source_site"] == "jobsdb"
    assert search_parsed["jobs"] == []

    assert (
        parse_seek_detail_page(
            '<script>window.SEEK_REDUX_DATA = {"jobdetails": {"result": "corrupt"}};</script>',
            job_id="12345",
        )
        is None
    )

    assert parse_seek_total_count_text(None) is None
    assert parse_seek_total_count_text("No jobs found") is None
    assert parse_seek_total_count_text("12,345 active jobs") == 12345

    assert normalize_seek_apollo_job_v7({"__ref": "JobSearchV7Job:missing"}, cache={}) is None
    assert normalize_seek_apollo_job_v7({"id": "  "}, cache={}) is None


def test_offertoday_parsers_reject_wrong_types_and_handle_missing_optional_fields() -> None:
    assert parse_offertoday_listing_response(cast(Any, "not-a-dict")) == []
    assert parse_offertoday_listing_response({"data": None}) == []
    assert parse_offertoday_listing_response({"data": {"resultList": "not-a-list"}}) == []

    with pytest.raises(OfferTodayPayloadParseError, match="must be an object"):
        parse_offertoday_detail_response({"data": "corrupt"})

    with pytest.raises(OfferTodayIdentityError):
        parse_offertoday_detail_response({"data": {}})

    with pytest.raises(OfferTodayPayloadParseError, match="addressVO must be an object"):
        parse_offertoday_detail_response(
            {
                "data": {
                    "jobId": "ot-1",
                    "encryptJobId": "enc-1",
                    "addressVO": ["not", "an", "object"],
                }
            }
        )

    with pytest.raises(OfferTodayPayloadParseError, match="benefits must be an array"):
        parse_offertoday_detail_response(
            {
                "data": {
                    "jobId": "ot-1",
                    "encryptJobId": "enc-1",
                    "benefits": "Medical insurance",
                }
            }
        )

    parsed_minimal = parse_offertoday_detail_response(
        {
            "data": {
                "jobId": "ot-2",
                "encryptJobId": "enc-2",
                "jobName": None,
                "employType": None,
                "addressVO": None,
                "benefits": None,
                "skills": None,
                "skillList": None,
                "keywords": None,
                "jobDesc": "<p>Build APIs<br/>Test edge cases</p>",
            }
        }
    )
    assert parsed_minimal["job_id"] == "ot-2"
    assert parsed_minimal["employ_type"] is None
    assert parsed_minimal["address"] == {}
    assert parsed_minimal["benefits"] == []
    assert parsed_minimal["skills"] == []
    assert "Build APIs" in parsed_minimal["description_text"]


def test_ctgoodjobs_parsers_handle_empty_html_corrupt_json_ld_and_missing_next_f() -> None:
    empty_cat = parse_ctgoodjobs_category_page(
        "<html><body></body></html>",
        category_slug="it",
        source_classification_id="ctgoodjobs:it",
        source_classification_name="IT",
        page=1,
        url="https://jobs.ctgoodjobs.hk/jobs/it",
    )
    assert "missing_item_list_json_ld" in empty_cat["errors"]
    assert "missing_title" in empty_cat["errors"]
    assert empty_cat["total_count"] is None
    assert empty_cat["job_ids"] == []

    malformed_cat_html = """
    <html>
      <head>
        <title>   </title>
        <meta name="description" content="Fallback meta desc">
        <script type="application/ld+json">{corrupt json</script>
        <script type="application/ld+json">
          {"@type": "ItemList", "numberOfItems": true, "itemListElement": [
            "bad-item",
            {"url": ""},
            {"url": "https://jobs.ctgoodjobs.hk/job/1001"},
            {"url": "https://jobs.ctgoodjobs.hk/job/1001"}
          ]}
        </script>
      </head>
      <body>
        <a href="/job/1002">Second</a>
        <a href="/job/not-digits">Ignored</a>
      </body>
    </html>
    """
    parsed_cat = parse_ctgoodjobs_category_page(
        malformed_cat_html,
        category_slug="it",
        source_classification_id="ctgoodjobs:it",
        source_classification_name="IT",
        page=2,
        url="https://jobs.ctgoodjobs.hk/jobs/it?page=2",
    )
    assert "missing_number_of_items" in parsed_cat["errors"]
    assert "missing_title" in parsed_cat["errors"]
    assert parsed_cat["description"] == "Fallback meta desc"
    assert parsed_cat["job_ids"] == ["1001", "1002"]

    malformed_detail_html = """
    <html>
      <head>
        <script type="application/ld+json">[1, {"bad": ]</script>
      </head>
      <body>
        <script>self.__next_f.push([1,"12:{invalid_json"]);</script>
      </body>
    </html>
    """
    parsed_detail = parse_ctgoodjobs_detail_page(
        malformed_detail_html,
        source_classification_id="ctgoodjobs:it",
        source_classification_name="IT",
        source_classification_slug="it",
        url="https://jobs.ctgoodjobs.hk/job/9999",
    )
    assert "missing_job_content" in parsed_detail["errors"]
    assert parsed_detail["job_id"] == "9999"
    assert parsed_detail["source_job_locations"] == []
    assert parsed_detail["field_coverage"]["required_present"] >= 3


def test_wantedly_and_jump_mingpao_parsers_handle_malformed_json_ld_and_dom_fallbacks() -> None:
    malformed_wantedly_html = """
    <html>
      <head>
        <script type="application/ld+json">{broken json</script>
        <script type="application/ld+json"></script>
      </head>
      <body>
        <a href="/projects/55123">Senior Backend Engineer</a>
        <a href="/projects/55123">Duplicate Link</a>
      </body>
    </html>
    """
    job_posting, by_id = _extract_wantedly_json_ld(malformed_wantedly_html)
    assert job_posting is None
    assert by_id == {}

    listing_res = parse_wantedly_listing_html(malformed_wantedly_html)
    assert len(listing_res.cards) == 1
    assert listing_res.cards[0].source_job_id == "55123"
    assert listing_res.cards[0].title == "Senior Backend Engineer"

    with pytest.raises(ValueError, match="missing job content"):
        parse_wantedly_detail_html(
            "<html><body><h1>404 Page Not Found</h1></body></html>",
            source_url="https://www.wantedly.com/projects/55123",
            fallback_card={"source_job_id": "55123", "title": "Fallback Title"},
        )

    detail_res = parse_wantedly_detail_html(
        '<html><head><script type="application/ld+json">{broken</script></head>'
        '<body><h1>Fallback H1 Title</h1><div class="project-description">'
        "Build and operate resilient distributed backend systems, data ingestion pipelines, "
        "and FastAPI services in Hong Kong."
        "</div></body></html>",
        source_url="https://www.wantedly.com/projects/55123",
        fallback_card={"source_job_id": "55123", "title": "Fallback Title"},
    )
    assert detail_res.source_job_id == "55123"
    assert detail_res.title == "Fallback H1 Title"
    assert detail_res.description is not None and "distributed backend systems" in detail_res.description

    soup = BeautifulSoup(
        '<ul class="pagination"><li class="active"><span>abc</span></li>'
        '<li class="disabled"><a class="next">Next</a></li></ul>',
        "html.parser",
    )
    assert _active_jump_pagination_page(soup) is None
    next_link = soup.select_one("a.next")
    assert next_link is not None
    assert _is_disabled_next(next_link) is True
    assert extract_jump_job_id("https://jump.mingpao.com/job/detail/Jobs/abc_123")
    assert extract_jump_job_id("https://jump.mingpao.com/job/detail/Jobs/J00123456") == "J00123456"

    malformed_jump_html = """
    <html>
      <head>
        <script type="application/ld+json">{"@type": "JobPosting", "title": ""}</script>
        <script type="application/ld+json">{bad json</script>
      </head>
      <body></body>
    </html>
    """
    jump_listing = parse_jump_mingpao_listing_html(malformed_jump_html, page=3)
    assert jump_listing.cards == []
    jump_detail = parse_jump_mingpao_detail_html(
        "<html><body></body></html>",
        source_url="https://jump.mingpao.com/job/detail/Jobs/J00123456",
        fallback_card={"source_job_id": "J00123456", "title": "JUMP Fallback"},
    )
    assert jump_detail.source_job_id == "J00123456"
    assert jump_detail.title == "JUMP Fallback"
