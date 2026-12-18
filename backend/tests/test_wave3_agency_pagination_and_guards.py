"""Wave 3 TDD regressions for HK agency pagination loops, off-job redirects, and soft-404/empty detail guards."""

from __future__ import annotations

import re
from typing import Any

import httpx
import pytest

from app.sources.connectors.agencies.robert_half import RobertHalfHKConnector
from app.sources.connectors.agencies.robert_walters import RobertWaltersHKConnector
from app.sources.connectors.detail_identity import select_detail_posting


def _rw_card_html() -> str:
    return """
      <div class="search-result">
        <div class="search-result-title">
          <h3><a href="https://www.robertwalters.com.hk/technology/jobs/1923924-eng.html">Staff Engineer</a></h3>
        </div>
        <input data-advert-id="1923924" name="advertId" type="hidden"/>
        <div class="search-result-description">Lead platform systems in Hong Kong.</div>
      </div>
    """


def test_robert_walters_non_advancing_rel_next_disabled_and_empty_stop_pagination() -> None:
    connector = RobertWaltersHKConnector()

    same_page_next = f"""<!doctype html><html><body>
      {_rw_card_html()}
      <ul class="searchResults-pagination-list">
        <li class="searchResults-pagination-item is-active">2</li>
      </ul>
      <a rel="next" href="/jobs.html?p=2">Next</a>
    </body></html>"""
    res_same = connector.parse_listing_html(
        same_page_next,
        classification_native_id="technology",
        classification_label="Technology",
        page=2,
    )
    assert len(res_same.cards) == 1
    assert res_same.observed_page == 2
    assert res_same.has_more is False
    assert res_same.next_page is None

    backwards_next = f"""<!doctype html><html><body>
      {_rw_card_html()}
      <a rel="next" href="/jobs.html?p=1">Next</a>
    </body></html>"""
    res_back = connector.parse_listing_html(
        backwards_next,
        classification_native_id="technology",
        classification_label="Technology",
        page=2,
    )
    assert res_back.has_more is False

    disabled_next = f"""<!doctype html><html><body>
      {_rw_card_html()}
      <a class="pagination__next disabled" aria-disabled="true" href="/jobs.html?p=3">Next</a>
    </body></html>"""
    res_disabled = connector.parse_listing_html(
        disabled_next,
        classification_native_id="technology",
        classification_label="Technology",
        page=2,
    )
    assert res_disabled.has_more is False

    empty_cards = """<!doctype html><html><body>
      <a rel="next" href="/jobs.html?p=3">Next</a>
    </body></html>"""
    res_empty = connector.parse_listing_html(
        empty_cards,
        classification_native_id="technology",
        classification_label="Technology",
        page=2,
    )
    assert res_empty.has_more is False

    regressed_page = f"""<!doctype html><html><body>
      {_rw_card_html()}
      <nav class="pagination"><span aria-current="page">1</span></nav>
      <a rel="next" href="/jobs.html?p=2">Next</a>
    </body></html>"""
    res_regressed = connector.parse_listing_html(
        regressed_page,
        classification_native_id="technology",
        classification_label="Technology",
        page=2,
    )
    assert res_regressed.observed_page == 1
    assert res_regressed.has_more is False
    with pytest.raises(ValueError, match="returned page 1 when page 2 was requested"):
        res_regressed.require_page(connector.source_site, 2)


def _rh_card_html() -> str:
    return """
      <div id="joblistings">
        <rhcl-job-card job-id="67030-0013551453-hken">
          <a slot="headline" href="/hk/en/job/oracle-ba/67030-0013551453-hken">Oracle Analyst</a>
          <li data-subslot="location">Central</li>
          <li data-subslot="copy">Regional transformation project.</li>
        </rhcl-job-card>
      </div>
    """


@pytest.mark.asyncio
async def test_robert_half_next_slot_loop_disabled_empty_and_observed_page_guards() -> None:
    connector = RobertHalfHKConnector()

    same_page = f"""<!doctype html><html><body>
      {_rh_card_html()}
      <div id="jobpagination">
        <rhcl-pagination total-items="50" current-page="2">
          <a slot="next" href="/hk/en/jobs?pagenumber=2">Next</a>
        </rhcl-pagination>
      </div>
    </body></html>"""
    res_same = connector.parse_listing_html(
        same_page,
        classification_native_id="RHT",
        classification_label="Technology",
        page=2,
    )
    assert res_same.observed_page == 2
    assert res_same.has_more is False
    assert res_same.next_page is None

    disabled_slot = f"""<!doctype html><html><body>
      {_rh_card_html()}
      <div id="jobpagination">
        <rhcl-pagination total-items="50" current-page="2">
          <a slot="next" aria-disabled="true" href="/hk/en/jobs?pagenumber=3">Next</a>
        </rhcl-pagination>
      </div>
    </body></html>"""
    res_disabled = connector.parse_listing_html(
        disabled_slot,
        classification_native_id="RHT",
        classification_label="Technology",
        page=2,
    )
    assert res_disabled.has_more is False

    empty_slot = """<!doctype html><html><body>
      <div id="jobpagination">
        <rhcl-pagination total-items="50" current-page="2">
          <a slot="next" href="/hk/en/jobs?pagenumber=3">Next</a>
        </rhcl-pagination>
      </div>
    </body></html>"""
    res_empty = connector.parse_listing_html(
        empty_slot,
        classification_native_id="RHT",
        classification_label="Technology",
        page=2,
    )
    assert res_empty.has_more is False

    bounced_html = f"""<!doctype html><html><body>
      {_rh_card_html()}
      <div id="jobpagination">
        <rhcl-pagination total-items="50" current-page="1">
          <a slot="next" href="/hk/en/jobs?pagenumber=2">Next</a>
        </rhcl-pagination>
      </div>
    </body></html>"""

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _req: httpx.Response(200, text=bounced_html))
    ) as client:
        with pytest.raises(ValueError, match="returned page 1 when page 2 was requested"):
            await connector.fetch_listing_page(client, {"native_id": "RHT"}, page=2)


@pytest.mark.parametrize(
    ("card_url", "final_url", "pattern"),
    [
        (
            "https://www.robertwalters.com.hk/technology/jobs/head-of-engineering-901234.html",
            "https://www.robertwalters.com.hk/jobs.html",
            re.compile(r"(?:/(\d{5,})-[^/?#]+(?:\.html)?|[-_/](\d{5,})(?:\.html)?/?)$", re.I),
        ),
        (
            "https://www.robertwalters.com.hk/technology/jobs/head-of-engineering-901234.html",
            "https://www.robertwalters.com.hk/",
            re.compile(r"(?:/(\d{5,})-[^/?#]+(?:\.html)?|[-_/](\d{5,})(?:\.html)?/?)$", re.I),
        ),
        (
            "https://www.roberthalf.com/hk/en/job/oracle-ba/67030-0013551453-hken",
            "https://www.roberthalf.com/hk/en/jobs",
            re.compile(r"/([0-9]+-[0-9]+-[a-z]{2,6})/?$", re.I),
        ),
    ],
)
def test_select_detail_posting_rejects_off_job_redirect_without_json_ld(
    card_url: str,
    final_url: str,
    pattern: re.Pattern[str],
) -> None:
    html = "<!doctype html><html><body><h1>Browse Jobs</h1></body></html>"
    with pytest.raises(ValueError, match="redirected"):
        select_detail_posting(
            html,
            card={"source_job_id": "901234", "source_url": card_url, "title": "Engineer"},
            source_url=final_url,
            url_pattern=pattern,
        )


def test_select_detail_posting_allows_same_job_slug_redirect() -> None:
    pattern = re.compile(r"(?:/(\d{5,})-[^/?#]+(?:\.html)?|[-_/](\d{5,})(?:\.html)?/?)$", re.I)
    html = """<!doctype html><html><body>
      <script type="application/ld+json">
        {"@type": "JobPosting", "title": "Staff Engineer", "url": "https://www.robertwalters.com.hk/technology/jobs/901234-staff-eng.html"}
      </script>
    </body></html>"""
    posting = select_detail_posting(
        html,
        card={
            "source_job_id": "901234",
            "source_url": "https://www.robertwalters.com.hk/technology/jobs/901234-old-title.html",
            "title": "Staff Engineer",
        },
        source_url="https://www.robertwalters.com.hk/technology/jobs/901234-staff-eng.html",
        url_pattern=pattern,
    )
    assert posting is not None
    assert posting["title"] == "Staff Engineer"


def test_robert_walters_and_robert_half_reject_soft_404_off_job_and_empty_detail() -> None:
    rw = RobertWaltersHKConnector()
    rw_card = {
        "source_job_id": "1923924",
        "source_url": "https://www.robertwalters.com.hk/technology/jobs/1923924-eng.html",
        "title": "Staff Engineer",
        "description": "Listing snippet should not mask soft-404.",
    }
    soft_404_html = """<!doctype html><html>
      <head><title>Job No Longer Available | Robert Walters</title></head>
      <body><h1>Sorry, this job is no longer available</h1><p>Please search other roles.</p></body>
    </html>"""
    with pytest.raises(ValueError, match="unavailable|soft|expired|404"):
        rw.parse_detail_html(soft_404_html, card=rw_card, source_url=rw_card["source_url"])

    with pytest.raises(ValueError, match="redirected"):
        rw.parse_detail_html(
            "<html><body><h1>All Jobs</h1></body></html>",
            card=rw_card,
            source_url="https://www.robertwalters.com.hk/jobs.html",
        )

    with pytest.raises(ValueError, match="description"):
        rw.parse_detail_html(
            "<html><body><h1>Staff Engineer</h1></body></html>",
            card={**rw_card, "description": ""},
            source_url=rw_card["source_url"],
        )

    rh = RobertHalfHKConnector()
    rh_card = {
        "source_job_id": "67030-0013551453-hken",
        "source_url": "https://www.roberthalf.com/hk/en/job/oracle-ba/67030-0013551453-hken",
        "title": "Oracle Analyst",
        "description": "Listing snippet should not mask soft-404.",
    }
    rh_soft_404 = """<!doctype html><html>
      <head><title>404 - Page not found</title></head>
      <body><h1>Page not found</h1><p>This position has been filled and is no longer available.</p></body>
    </html>"""
    with pytest.raises(ValueError, match="unavailable|soft|expired|404"):
        rh.parse_detail_html(rh_soft_404, card=rh_card, source_url=rh_card["source_url"])

    with pytest.raises(ValueError, match="redirected"):
        rh.parse_detail_html(
            "<html><body><h1>Browse Jobs</h1></body></html>",
            card=rh_card,
            source_url="https://www.roberthalf.com/hk/en/jobs",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [404, 410])
async def test_robert_walters_browser_404_410_surfaces_http_status_error(status_code: int) -> None:
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

    class _FakePage:
        def __init__(self, url: str) -> None:
            self.url = url

        async def content(self) -> str:
            return f"<html><body><h1>{status_code} Not Found</h1></body></html>"

        async def wait_for_selector(self, *_args: Any, **_kwargs: Any) -> None:
            raise AssertionError("should not wait for selector on >=400 responses")

    runner = GenericBrowserSourceRunner(source_site="robert_walters")
    page = _FakePage("https://www.robertwalters.com.hk/technology/jobs/1923924-eng.html")
    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        await runner._read_and_validate_page(
            page,
            url=page.url,
            status_code=status_code,
            wait_selector=".job-description",
            wait_ms=0,
        )
    assert exc_info.value.response.status_code == status_code


def test_agency_salary_currency_and_employment_type_context_compliance() -> None:
    from app.sources.connectors.agencies.adecco_hk import _format_adecco_salary
    from app.sources.connectors.agencies.hays import _format_hays_salary
    from app.sources.connectors.agencies.robert_half import (
        _format_rh_salary,
        _normalize_employment_type,
    )

    # CONTEXT.md: missing currency or bare '$' must never assume 'HKD'.
    assert (
        _format_adecco_salary({"minsalary": 50000, "maxsalary": 70000, "salaryTimeScale": "PERMONTH"})
        == "50,000 - 70,000 per month"
    )
    assert (
        _format_adecco_salary(
            {
                "minsalary": 50000,
                "maxsalary": 70000,
                "salaryCurrencySymbol": "$",
                "salaryTimeScale": "PERMONTH",
            }
        )
        == "$ 50,000 - 70,000 per month"
    )

    assert (
        _format_hays_salary(
            {
                "compensationAmountMin": {"units": 60000},
                "compensationAmountMax": {"units": 80000},
            }
        )
        == "60,000 - 80,000"
    )
    assert (
        _format_hays_salary(
            {
                "compensationAmountMin": {"units": "NaN"},
                "compensationAmountMax": {"units": 0},
            }
        )
        is None
    )

    assert (
        _format_rh_salary(
            {"payrate_min": "45000", "payrate_max": "55000", "payrate_period": "Monthly"}
        )
        == "45000 - 55000 / Monthly"
    )
    assert _format_rh_salary({"payrate_min": "0", "payrate_max": "0", "salary_currency": "HKD"}) is None

    assert _normalize_employment_type("FULL_TIME") == "Full-time"
    assert _normalize_employment_type("part-time") == "Part-time"
    assert _normalize_employment_type("contractor") == "Contract"
    assert _normalize_employment_type("intern") == "Internship"
