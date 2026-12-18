"""Wave 8K regression and edge-case tests for hardened HK connectors."""

from __future__ import annotations

import json

import pytest
from bs4 import BeautifulSoup

from app.sources.connectors.agencies.adecco_hk import AdeccoHKConnector
from app.sources.connectors.agencies.hays import HaysHKConnector
from app.sources.connectors.agencies.michael_page import (
    _has_next_page as michael_page_has_next_page,
)
from app.sources.connectors.agencies.morgan_mckinley import MorganMcKinleyHKConnector
from app.sources.connectors.agencies.randstad import (
    _has_next_page as randstad_has_next_page,
)
from app.sources.connectors.base import detect_waf_or_block
from app.sources.connectors.boards.jump_mingpao import parse_jump_mingpao_listing_html
from app.sources.connectors.boards.moovup import (
    parse_moovup_detail_payload,
    parse_moovup_search_payload,
)
from app.sources.connectors.boards.recruit_hk import extract_recruit_postback_payload
from app.sources.connectors.ecosystems.hkstp_careers import parse_hkstp_careers_detail
from app.sources.connectors.ecosystems.jobs_gov_hk import parse_jobs_gov_hk_listing


def test_detect_waf_or_block_classifies_cloudflare_access_denied_and_normal_html() -> None:
    cf_block = detect_waf_or_block(
        source_site="recruit_hk",
        status_code=403,
        url="https://www.recruit.com.hk/jobs",
        body="<html><title>Just a moment...</title></html>",
        headers={"CF-Mitigated": "challenge"},
    )
    assert cf_block is not None
    assert cf_block.classification == "waf_challenge"

    denied = detect_waf_or_block(
        source_site="hays",
        status_code=403,
        url="https://www.hays.com.hk/jobs",
        body="<html><title>Access Denied</title></html>",
    )
    assert denied is not None
    assert denied.classification == "access_denied"

    short_challenge = detect_waf_or_block(
        source_site="cpjobs",
        status_code=200,
        url="https://www.cpjobs.com/hk",
        body="<html><body>Checking your browser before accessing /cdn-cgi/challenge-platform</body></html>",
    )
    assert short_challenge is not None
    assert short_challenge.classification == "waf_challenge"

    ok = detect_waf_or_block(
        source_site="cpjobs",
        status_code=200,
        url="https://www.cpjobs.com/hk",
        body="<html><title>CPJobs HK</title><body><main>Software Engineer</main></body></html>",
    )
    assert ok is None


def test_recruit_hk_pager_skips_disabled_and_submit_inputs_and_requires_form() -> None:
    html = """
    <html><body>
      <form>
        <input type="hidden" name="__VIEWSTATE" value="abc123" />
        <input type="checkbox" name="remember" value="1" />
        <input type="checkbox" name="agree" value="1" checked />
        <input type="submit" name="btnSearch" value="Search" />
        <div id="pagerBottom">
          <span class="CurrentPage">1</span>
          <a class="disabled" href="javascript:__doPostBack('ctl00$Pager','99')">99</a>
          <a aria-disabled="true" href="javascript:__doPostBack('ctl00$Pager','98')">98</a>
          <a disabled href="javascript:__doPostBack('ctl00$Pager','97')">97</a>
          <a href="javascript:__doPostBack('ctl00$Pager','2')">2</a>
          <a class="next-page" href="javascript:__doPostBack('ctl00$Pager$Next','')">Next</a>
        </div>
      </form>
    </body></html>
    """
    payload_page2 = extract_recruit_postback_payload(html, target_page=2)
    assert payload_page2 == {
        "__VIEWSTATE": "abc123",
        "agree": "1",
        "__EVENTTARGET": "ctl00$Pager",
        "__EVENTARGUMENT": "2",
    }
    assert extract_recruit_postback_payload(html, target_page=99) == {
        "__VIEWSTATE": "abc123",
        "agree": "1",
        "__EVENTTARGET": "ctl00$Pager$Next",
        "__EVENTARGUMENT": "",
    }

    missing_form_html = """
    <div id="pagerBottom">
      <a href="javascript:__doPostBack('ctl00$Pager','2')">2</a>
    </div>
    """
    with pytest.raises(ValueError, match="missing its form"):
        extract_recruit_postback_payload(missing_form_html, target_page=2)


def test_randstad_and_michael_page_rel_next_hash_and_stall_guards() -> None:
    hash_next_soup = BeautifulSoup(
        '<ul class="pagination"><li class="active"><span>1</span></li></ul>'
        '<a rel="next" href="#">Next</a>',
        "html.parser",
    )
    assert randstad_has_next_page(hash_next_soup, page=1, total_count=None, card_count=1) is False
    assert michael_page_has_next_page(hash_next_soup, page=1, total_count=None, card_count=1) is False

    real_next_soup = BeautifulSoup(
        '<ul class="pagination"><li class="active"><span>2</span></li></ul>'
        '<a rel="next" href="/jobs/next-cursor">Next</a>',
        "html.parser",
    )
    assert randstad_has_next_page(real_next_soup, page=2, total_count=None, card_count=1) is True
    assert michael_page_has_next_page(real_next_soup, page=2, total_count=None, card_count=1) is True

    # Active page < requested page must stop pagination even if total_count is large.
    assert randstad_has_next_page(real_next_soup, page=3, total_count=500, card_count=20) is False
    assert michael_page_has_next_page(real_next_soup, page=3, total_count=500, card_count=20) is False


def test_adecco_hk_empty_intermediate_next_range_and_id_mismatch_guards() -> None:
    connector = AdeccoHKConnector()

    with pytest.raises(ValueError, match="empty intermediate page"):
        connector.parse_listing_response(
            {"jobs": [], "pagination": {"total": 30}},
            page=2,
            target_native_id="it",
            target_label="IT",
        )

    next_range_page = connector.parse_listing_response(
        {
            "jobs": [
                {
                    "jobId": f"AD-{idx}",
                    "jobTitle": f"Backend Engineer {idx}",
                    "jobUrl": f"/hk/job/ad-{idx}",
                }
                for idx in range(10)
            ],
            "pagination": {"nextRange": 20},
        },
        page=1,
        target_native_id="it",
        target_label="IT",
    )
    assert len(next_range_page.cards) == 10
    assert next_range_page.has_more is True
    assert next_range_page.next_page == 2

    with pytest.raises(ValueError, match="different job ID"):
        connector.parse_detail_response(
            {
                "jobId": "AD-999",
                "jobTitle": "Wrong Job",
                "jobDescription": "Detailed description",
            },
            card={"source_job_id": "AD-100", "source_url": "https://www.adecco.com.hk/job/ad-100"},
        )


def test_hays_html_fallback_extracts_apply_id_and_cleans_url() -> None:
    connector = HaysHKConnector()
    html = """
    <html><body>
      <div>
        <a href="/job-detail/lead-engineer?applyId=991122&amp;utm_source=test">Lead Engineer</a>
        <span class="location">Central, Hong Kong</span>
      </div>
    </body></html>
    """
    result = connector.parse_listing_html(
        html,
        classification_native_id="it",
        classification_label="IT",
        page=1,
    )
    assert len(result.cards) == 1
    card = result.cards[0]
    assert card.source_job_id == "991122"
    assert card.source_url == "https://www.hays.com.hk/job-detail/lead-engineer"


def test_moovup_empty_non_zero_total_error_and_detail_allowances() -> None:
    with pytest.raises(ValueError, match="no usable postings"):
        parse_moovup_search_payload(
            {"data": {"job_search": {"result": [], "total": 12}}},
            page=1,
        )

    detail = parse_moovup_detail_payload(
        {
            "data": {
                "get_jobs": [
                    {
                        "_id": "mv-42",
                        "job_name": "Data Engineer",
                        "job_description": "<p>Build ETL pipelines.</p>",
                        "company": {"_id": "co-1", "name": "MoovCo", "about": "<p>Great team.</p>"},
                        "allowances": [
                            {"name": "Meal", "description": "$50/day"},
                            {"name": "Medical"},
                        ],
                        "job_types": [
                            {"short_code": "it", "name": "Software", "category": "Technology"},
                            {"short_code": "data", "name": "Analytics", "category": "Technology"},
                        ],
                    }
                ]
            }
        }
    )
    assert detail.source_industry_label == "Technology"
    assert detail.description is not None
    assert "Meal: $50/day" in detail.description
    assert "- Medical" in detail.description
    assert "About Company:\nGreat team." in detail.description


def test_morgan_mckinley_rsc_start_zero_on_page_gt_1_stops_loop() -> None:
    connector = MorganMcKinleyHKConnector()
    payload = json.dumps(
        {
            "jobsData": {
                "numFound": 40,
                "start": 0,
                "docs": [{"its_nid": 1001, "ss_title": "Repeated Page 1 Job"}],
            }
        }
    )
    rsc_html = (
        "<html><body><script>"
        f"self.__next_f.push([1,{json.dumps('1:' + payload)}]);"
        "</script></body></html>"
    )
    result = connector.parse_listing_html(
        rsc_html,
        target_native_id="it",
        target_label="IT",
        page=2,
    )
    assert result.cards == []
    assert result.has_more is False
    assert result.next_page is None
    assert result.total_count == 40


def test_jobs_gov_hk_quickview_ord_input_hkstp_meta_dates_and_jump_short_anchor_guard() -> None:
    jobs_gov_html = """
    <div class="row item" data-jobcard="/en/jobcard/9988">
      <input id="ord_no_0" value="ORD-9988" />
      <div class="d-flex justify-content-between"><div>Senior Analyst</div></div>
      <div class="icon_salary">HK$40,000 - HK$50,000 per month</div>
      <div class="icon_address">Wan Chai</div>
    </div>
    """
    gov_result = parse_jobs_gov_hk_listing(jobs_gov_html)
    assert len(gov_result.cards) == 1
    assert gov_result.cards[0].source_job_id == "ORD-9988"

    hkstp_html = """
    <html><head>
      <meta itemprop="datePosted" content="Dec 10, 2026" />
      <meta itemprop="validThrough" content="Jan 15, 2027" />
    </head><body>
      <h1 data-careersite-propertyid="title">AI Research Engineer</h1>
      <div data-careersite-propertyid="description"><p>Train applied ML models in HKSTP.</p></div>
    </body></html>
    """
    hkstp_detail = parse_hkstp_careers_detail(
        hkstp_html,
        source_url="https://careers.hkstp.org/job/ai-research-engineer/12345",
        fallback_title="AI Research Engineer",
    )
    assert hkstp_detail.posted_date == "2026-12-10"
    assert hkstp_detail.raw_data["valid_through"] == "2027-01-15"

    jump_html = """
    <html><body>
      <a href="/job/detail/ab">AB</a>
      <a href="/job/detail/1002">Project Manager</a>
      <ul class="pagination"><li class="active"><span>1</span></li></ul>
      <a rel="next" href="/job/search/Jobs/3">Next</a>
    </body></html>
    """
    jump_result = parse_jump_mingpao_listing_html(jump_html, page=2)
    assert [card.title for card in jump_result.cards] == ["Project Manager"]
    assert jump_result.has_more is False
