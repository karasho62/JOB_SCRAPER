"""Offline unit tests for Slice B: 10 Hong Kong Job Board connectors (Issue #351)."""

from __future__ import annotations

import json
import math
from typing import Any, Mapping, cast

import httpx
import pytest

from app.sources.connectors import get_connector
from app.sources.connectors.base import SourceBlockedError
from app.sources.connectors.boards import (
    CPJobsConnector,
    EFinancialCareersConnector,
    GlassdoorHKConnector,
    IndeedHKConnector,
    JobMarketHKConnector,
    JumpMingPaoConnector,
    MoovupConnector,
    RecruitHKConnector,
    WantedlyHKConnector,
    WellfoundHKConnector,
)
from app.sources.connectors.boards.cpjobs import (
    parse_cpjobs_detail_html,
    parse_cpjobs_listing_html,
)
from app.sources.connectors.boards.efinancialcareers import (
    parse_efinancialcareers_detail_html,
    parse_efinancialcareers_search_payload,
)
from app.sources.connectors.boards.glassdoor_hk import parse_glassdoor_hk_rows
from app.sources.connectors.boards.indeed_hk import parse_indeed_hk_rows
from app.sources.connectors.boards.jobmarket_hk import (
    parse_jobmarket_hk_detail_payload,
    parse_jobmarket_hk_search_payload,
)
from app.sources.connectors.boards.jump_mingpao import (
    parse_jump_mingpao_detail_html,
    parse_jump_mingpao_listing_html,
)
from app.sources.connectors.boards.moovup import (
    parse_moovup_detail_payload,
    parse_moovup_search_payload,
)
from app.sources.connectors.boards.recruit_hk import (
    extract_recruit_postback_payload,
    parse_recruit_hk_detail_html,
    parse_recruit_hk_listing_html,
)
from app.sources.connectors.boards.wantedly import (
    parse_wantedly_detail_html,
    parse_wantedly_listing_html,
)
from app.sources.connectors.boards.wellfound import (
    parse_wellfound_detail_html,
    parse_wellfound_listing_html,
)
from app.sources.connectors.browser_runner import BrowserFetchResult
from app.sources.contracts import build_generic_canonical_job

ALL_BOARD_KEYS = (
    "indeed_hk",
    "glassdoor_hk",
    "efinancialcareers",
    "cpjobs",
    "jobmarket_hk",
    "recruit_hk",
    "moovup",
    "wantedly",
    "jump_mingpao",
    "wellfound",
)

CLOUDFLARE_CHALLENGE_HTML = """<!doctype html>
<html>
<head><title>Just a moment...</title></head>
<body><div id="cf-browser-verification">Checking your browser</div></body>
</html>"""


class _FakeBrowserRunner:
    def __init__(self, responses: dict[str, BrowserFetchResult]) -> None:
        self.responses = responses
        self.requested_urls: list[str] = []

    async def fetch_page(
        self,
        url: str,
        *,
        wait_selector: str | None = None,
        wait_ms: int = 1200,
    ) -> BrowserFetchResult:
        del wait_selector, wait_ms
        self.requested_urls.append(url)
        if url in self.responses:
            return self.responses[url]
        for key, result in self.responses.items():
            if key in url:
                return result
        return BrowserFetchResult(html="<html><body>Not found</body></html>", final_url=url, status_code=404)


def _mock_client(handler: Any) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


# ---------------------------------------------------------------------------
# 0. Registry & Category Contract Checks
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("source_key", ALL_BOARD_KEYS)
def test_board_connector_registry_and_categories(source_key: str) -> None:
    connector = get_connector(source_key)
    assert connector.source_site == source_key
    categories = connector.categories()
    assert len(categories) >= 5
    native_ids = [cat.native_id for cat in categories]
    assert len(native_ids) == len(set(native_ids)), f"Duplicate native_id in {source_key}"
    assert all(cat.label.strip() for cat in categories)
    assert all(cat.country_code == "HK" for cat in categories)


# ---------------------------------------------------------------------------
# 1 & 2. Indeed HK & Glassdoor HK (JobSpySourceConnector)
# ---------------------------------------------------------------------------


async def test_indeed_hk_connector_listing_hydration_and_canonical() -> None:
    calls: list[dict[str, Any]] = []

    def fake_scrape_jobs(**kwargs: Any) -> list[dict[str, Any]]:
        calls.append(kwargs)
        return [
            {
                "id": "in-abc12345",
                "title": "Senior Python Engineer",
                "company": "FinTech HK Limited",
                "location": "Central, Hong Kong",
                "job_url": "https://hk.indeed.com/viewjob?jk=abc12345",
                "job_url_direct": "https://careers.fintech.hk/jobs/1",
                "description": "Build low-latency Python services in Hong Kong.",
                "min_amount": 65000.0,
                "max_amount": 85000.0,
                "currency": "HKD",
                "interval": "monthly",
                "job_type": "fulltime",
                "date_posted": "2026-12-04",
                "is_remote": True,
                "company_industry": "Financial Services",
            },
            {
                "id": math.nan,
                "title": "Backend Engineer",
                "company": "CloudPay HK",
                "location": math.nan,
                "job_url": "https://hk.indeed.com/viewjob?jk=xyz999",
                "description": "Scale payment APIs.",
                "min_amount": math.nan,
                "max_amount": math.nan,
                "is_remote": False,
            },
        ]

    connector = IndeedHKConnector(scrape_fn=fake_scrape_jobs)
    assert connector.source_site == "indeed_hk"
    assert connector.jobspy_site == "indeed"

    # Pure helper check
    parsed_cards = parse_indeed_hk_rows(cast(list[Mapping[str, Any]], fake_scrape_jobs()))
    assert len(parsed_cards) == 2
    assert parsed_cards[0].source_job_id == "abc12345"
    assert parsed_cards[1].source_job_id == "xyz999"

    async with _mock_client(lambda req: httpx.Response(200)) as client:
        page = await connector.fetch_listing_page(
            client,
            {"native_id": "it_tech", "classification_id": "indeed_hk:it_tech", "classification_name": "Technology & IT"},
            page=1,
        )
        assert len(page.cards) == 2
        assert page.has_more is False
        assert calls[-1]["site_name"] == ["indeed"]
        assert calls[-1]["country_indeed"] == "Hong Kong"

        first_payload = page.cards[0].to_listing_payload()
        detail = await connector.fetch_job_detail(client, first_payload)
        assert detail.source_job_id == "abc12345"
        assert detail.salary_range == "HKD 65,000 - 85,000 per month"
        assert detail.work_arrangement == "Remote"

        canonical = build_generic_canonical_job("indeed_hk", detail.to_parsed_job())
        assert canonical.source_site == "indeed_hk"
        assert canonical.source_job_id == "abc12345"
        assert canonical.company_name == "FinTech HK Limited"


async def test_glassdoor_hk_connector_and_block_handling() -> None:
    def fake_scrape_jobs(**kwargs: Any) -> list[dict[str, Any]]:
        assert kwargs["site_name"] == ["glassdoor"]
        assert kwargs["offset"] == 25
        return [
            {
                "id": "gd-100998877",
                "title": "Quantitative Analyst",
                "company": "Pacific Quant Partners",
                "location": "Hong Kong",
                "job_url": "https://www.glassdoor.com.hk/job-listing/j?jl=100998877",
                "description": "Statistical arbitrage modeling and Python backtesting.",
                "min_amount": 900000,
                "max_amount": 1300000,
                "currency": "HKD",
                "interval": "yearly",
                "job_type": "fulltime",
                "date_posted": "2026-12-03",
                "is_remote": False,
            }
        ]

    connector = GlassdoorHKConnector(scrape_fn=fake_scrape_jobs)
    assert connector.source_site == "glassdoor_hk"
    assert connector.jobspy_site == "glassdoor"

    cards = parse_glassdoor_hk_rows(
        cast(list[Mapping[str, Any]], fake_scrape_jobs(site_name=["glassdoor"], offset=25))
    )
    assert cards[0].source_job_id == "100998877"

    async with _mock_client(lambda req: httpx.Response(200)) as client:
        page = await connector.fetch_listing_page(
            client,
            {"native_id": "banking_finance", "classification_name": "Banking & Finance"},
            page=2,
        )
        assert len(page.cards) == 1
        detail = await connector.fetch_job_detail(client, page.cards[0].to_listing_payload())
        canonical = build_generic_canonical_job("glassdoor_hk", detail.to_parsed_job())
        assert canonical.source_site == "glassdoor_hk"
        assert canonical.source_job_id == "100998877"
        assert canonical.salary_range == "HKD 900,000 - 1,300,000 per annum"

    def blocked_scrape(**kwargs: Any) -> list[dict[str, Any]]:
        del kwargs
        raise RuntimeError("HTTP 403 Cloudflare challenge blocked request")

    blocked_connector = GlassdoorHKConnector(scrape_fn=blocked_scrape)
    async with _mock_client(lambda req: httpx.Response(200)) as client:
        with pytest.raises(SourceBlockedError) as exc_info:
            await blocked_connector.fetch_listing_page(client, {"native_id": "all_hk"}, page=1)
        assert exc_info.value.source_site == "glassdoor_hk"


# ---------------------------------------------------------------------------
# 3. eFinancialCareers HK
# ---------------------------------------------------------------------------


async def test_efinancialcareers_connector_listing_detail_and_waf() -> None:
    search_json = {
        "data": [
            {
                "id": "MN19Tx5boNqK4l1E",
                "jobId": "24835140",
                "detailsPageUrl": "/jobs-Hong_Kong-Hong_Kong-C_Developer.id24835140",
                "title": "C++ Developer (Quant Trading)",
                "companyName": "Sanderson-iKas",
                "jobLocation": {"displayName": "Hong Kong", "city": "Hong Kong", "country": "Hong Kong"},
                "salary": "HKD1200000 - HKD2500000 per annum",
                "employmentType": "Full time",
                "positionType": "Permanent",
                "workArrangementType": "In-Office",
                "postedDate": "2026-12-05T06:10:41.233Z",
                "sectors": ["INFORMATION_TECHNOLOGY/ARCHITECTURE_AND_DESIGN"],
                "description": "<p>Build ultra-low latency C++ trading infrastructure.</p>",
            }
        ],
        "meta": {"currentPage": 1, "pageSize": 20, "pageCount": 5, "totalResults": 95},
    }
    detail_html = """<!doctype html><html><head>
    <script type="application/ld+json">{
      "@context": "https://schema.org",
      "@type": "JobPosting",
      "title": "C++ Developer (Quant Trading) | Hong Kong, HK | In-Office",
      "identifier": {"@type": "PropertyValue", "value": "24835140"},
      "url": "https://www.efinancialcareers.hk/jobs-Hong_Kong-Hong_Kong-C_Developer.id24835140",
      "datePosted": "2026-12-05T06:10:41.233Z",
      "employmentType": "FULL_TIME",
      "hiringOrganization": {"@type": "Organization", "name": "Sanderson-iKas"},
      "jobLocation": {"@type": "Place", "address": {"addressLocality": "Hong Kong", "addressCountry": "HK"}},
      "description": "<p>Full mission-critical trading platform responsibilities and C++20 skills.</p>"
    }</script>
    </head><body><h1>C++ Developer</h1></body></html>"""

    # Pure parsers
    parsed_page = parse_efinancialcareers_search_payload(
        search_json,
        page=1,
        classification_id="efinancialcareers:INFORMATION_TECHNOLOGY",
        classification_name="Technology",
    )
    assert len(parsed_page.cards) == 1
    assert parsed_page.has_more is True
    assert parsed_page.next_page == 2
    assert parsed_page.total_count == 95
    assert parsed_page.cards[0].source_job_id == "24835140"

    parsed_detail = parse_efinancialcareers_detail_html(
        detail_html,
        source_url=parsed_page.cards[0].source_url,
        fallback_card=parsed_page.cards[0].to_listing_payload(),
    )
    assert parsed_detail.title == "C++ Developer (Quant Trading)"
    assert parsed_detail.salary_range == "HKD1200000 - HKD2500000 per annum"
    assert parsed_detail.work_arrangement == "In-Office"
    assert "C++20 skills" in (parsed_detail.description or "")

    captured_params: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if "job-search-api.efinancialcareers.com" in str(request.url):
            captured_params.update(dict(request.url.params))
            return httpx.Response(200, json=search_json)
        return httpx.Response(200, text=detail_html)

    connector = EFinancialCareersConnector()
    async with _mock_client(handler) as client:
        page = await connector.fetch_listing_page(
            client,
            {"native_id": "INFORMATION_TECHNOLOGY", "classification_name": "Technology"},
            page=1,
        )
        assert captured_params["filters.sectors"] == "INFORMATION_TECHNOLOGY"
        assert captured_params["countryCode"] == "HK"
        detail = await connector.fetch_job_detail(client, page.cards[0].to_listing_payload())
        canonical = build_generic_canonical_job("efinancialcareers", detail.to_parsed_job())
        assert canonical.source_site == "efinancialcareers"
        assert canonical.source_job_id == "24835140"
        assert canonical.source_classification_id == "efinancialcareers:INFORMATION_TECHNOLOGY"

    async with _mock_client(
        lambda req: httpx.Response(403, text=CLOUDFLARE_CHALLENGE_HTML, headers={"cf-mitigated": "challenge"})
    ) as blocked_client:
        with pytest.raises(SourceBlockedError):
            await connector.fetch_listing_page(blocked_client, {"native_id": "all_hk"}, page=1)


def test_efinancialcareers_detail_parser_rejects_maintenance_banner_headings() -> None:
    maintenance_html = """<!doctype html><html><body>
      <header><h1>Scheduled Maintenance</h1></header>
      <p>We are upgrading our platform.</p>
    </body></html>"""
    parsed = parse_efinancialcareers_detail_html(
        maintenance_html,
        source_url="https://www.efinancialcareers.hk/jobs-Hong_Kong-VP_IT.id24976308",
        fallback_card={
            "source_job_id": "24976308",
            "title": "Vice President, IT Infrastructure",
            "description": "<p>Manage Linux & Storage.</p>",
        },
    )
    assert parsed.title == "Vice President, IT Infrastructure"
    assert "Manage Linux & Storage." in (parsed.description or "")

    scoped_html = """<!doctype html><html><body>
      <div class="site-banner"><h1>Under Maintenance</h1></div>
      <main><h1 data-testid="job-title">Market Data Engineer | Hong Kong, HK | In-Office</h1></main>
    </body></html>"""
    scoped = parse_efinancialcareers_detail_html(
        scoped_html,
        source_url="https://www.efinancialcareers.hk/jobs-Hong_Kong-Market_Data.id25007303",
        fallback_card={"source_job_id": "25007303", "title": ""},
    )
    assert scoped.title == "Market Data Engineer"

    denied_html = """<!doctype html><html><body><h1>Access Denied</h1></body></html>"""
    denied = parse_efinancialcareers_detail_html(
        denied_html,
        source_url="https://www.efinancialcareers.hk/jobs-Hong_Kong-Quant.id25029341",
        fallback_card={"source_job_id": "25029341", "title": "Electronic Trading Senior Software Engineer"},
    )
    assert denied.title == "Electronic Trading Senior Software Engineer"


# ---------------------------------------------------------------------------
# 4. cpjobs HK
# ---------------------------------------------------------------------------


async def test_cpjobs_connector_listing_detail_and_waf() -> None:
    listing_html = """<!doctype html><html><body>
      <a href="/hk/en/job/cl-technical-services-ltd-4285382">Quick Preview</a>
      <a href="/hk/en/job/cl-technical-services-ltd-4285382">
        <div>
          <h3>Application Architect (Kowloon City, over $60K)</h3>
          <p>CL Technical Services Ltd.</p>
          <p><span>Kowloon City</span></p>
          <div>
            <span>Information Technology</span>
            <span>Full Time</span>
            <span>1 day ago</span>
          </div>
        </div>
      </a>
      <a href="/hk/en/job/senior-java-backend-developer-4285435">
        <div>
          <h3>Senior Java Backend Developer</h3>
          <p>Pacific Digital Bank</p>
          <p><span>Quarry Bay</span></p>
          <div>
            <span>Published 5/12/2026</span>
            <span>Information Technology</span>
            <span>Full Time</span>
          </div>
        </div>
      </a>
      <a rel="next" href="/hk/en/industry/information-technology-jobs?page=2">Next →</a>
    </body></html>"""

    detail_html = """<!doctype html><html><head>
    <script type="application/ld+json">[{
      "@context": "https://schema.org",
      "@type": "JobPosting",
      "title": "Application Architect (Kowloon City, over $60K)",
      "description": "<p><strong>Job Duties:</strong></p><ul><li>Lead enterprise architecture review.</li></ul>",
      "datePosted": "2026-12-04",
      "employmentType": "FULL_TIME",
      "hiringOrganization": {"@type": "Organization", "name": "CL Technical Services Ltd."},
      "jobLocation": {"@type": "Place", "address": {"addressLocality": "Kowloon City", "addressCountry": "HK"}},
      "baseSalary": {"@type": "MonetaryAmount", "currency": "HKD", "value": {"minValue": 60000, "maxValue": 75000, "unitText": "MONTH"}}
    }]</script>
    </head><body><h1>Application Architect</h1></body></html>"""

    parsed_page = parse_cpjobs_listing_html(
        listing_html,
        page=1,
        classification_id="cpjobs:information-technology-jobs",
        classification_name="Information Technology",
    )
    assert len(parsed_page.cards) == 2
    assert parsed_page.has_more is True
    assert parsed_page.next_page == 2
    assert parsed_page.cards[0].source_job_id == "4285382"
    assert parsed_page.cards[0].title == "Application Architect (Kowloon City, over $60K)"
    assert parsed_page.cards[0].company_name == "CL Technical Services Ltd."
    assert parsed_page.cards[0].location == "Kowloon City"
    assert parsed_page.cards[0].employment_type == "Full Time"
    assert parsed_page.cards[0].posted_date == "1 day ago"
    assert parsed_page.cards[1].posted_date == "Published 5/12/2026"
    assert parsed_page.cards[1].source_industry_label == "Information Technology"

    parsed_detail = parse_cpjobs_detail_html(
        detail_html,
        source_url=parsed_page.cards[0].source_url,
        fallback_card=parsed_page.cards[0].to_listing_payload(),
    )
    assert parsed_detail.salary_range == "HKD 60000 - 75000 per month"
    assert "enterprise architecture review" in (parsed_detail.description or "")

    connector = CPJobsConnector()

    def handler(request: httpx.Request) -> httpx.Response:
        if "/hk/en/job/" in str(request.url):
            return httpx.Response(200, text=detail_html)
        return httpx.Response(200, text=listing_html)

    async with _mock_client(handler) as client:
        page = await connector.fetch_listing_page(
            client,
            {"native_id": "information-technology-jobs", "classification_name": "Information Technology"},
            page=1,
        )
        detail = await connector.fetch_job_detail(client, page.cards[0].to_listing_payload())
        canonical = build_generic_canonical_job("cpjobs", detail.to_parsed_job())
        assert canonical.source_site == "cpjobs"
        assert canonical.source_job_id == "4285382"
        assert canonical.company_name == "CL Technical Services Ltd."

    async with _mock_client(lambda req: httpx.Response(403, text=CLOUDFLARE_CHALLENGE_HTML)) as blocked_client:
        with pytest.raises(SourceBlockedError):
            await connector.fetch_listing_page(blocked_client, {"native_id": "all_hk"}, page=1)


# ---------------------------------------------------------------------------
# 5. JobMarket HK
# ---------------------------------------------------------------------------


async def test_jobmarket_hk_connector_listing_detail_and_waf() -> None:
    item_payload = {
        "_id": "6afe7092f53e1cd7fbba255b",
        "jobTitle": "Senior Wealth Planning Manager",
        "jobMarketRef": "OL04004452",
        "shortId": 4004452,
        "postStartDate": "2026-12-03T16:00:00.000Z",
        "jobDesc1": "<p>Manage HNW client portfolios in Hong Kong.</p>",
        "jobDesc2": "<ul><li>IIQE Papers 1, 3, 5 preferred.</li></ul>",
        "jobIndustry": "4",
        "workplace": "hybrid",
        "employmentTypeList": ["full-time"],
        "salaryFrom": 35000,
        "salaryTo": 55000,
        "salaryType": "M",
        "careerLevel": "middle",
        "qualificationID": "bachelor-degree",
        "minimumYearExperience": 2,
        "company": {
            "_id": "6a30e0ef5d5bc7303861a194",
            "companyDisplayName": "AXA China Region Insurance Company Limited",
            "companyAddress": "Tsim Sha Tsui, Kowloon",
        },
    }
    search_payload = {"code": 200, "success": True, "data": [item_payload]}
    search_headers = {
        "x-pagination-current-page": "1",
        "x-pagination-last-page": "12",
        "x-pagination-total": "180",
    }
    detail_payload = {"code": 200, "success": True, "data": item_payload}

    parsed_page = parse_jobmarket_hk_search_payload(
        search_payload,
        headers=search_headers,
        page=1,
        classification_id="jobmarket_hk:4",
        classification_name="Banking / Finance / Investment",
    )
    assert len(parsed_page.cards) == 1
    assert parsed_page.has_more is True
    assert parsed_page.next_page == 2
    assert parsed_page.total_count == 180
    assert parsed_page.cards[0].salary_range == "HKD 35,000 - 55,000 per month"
    assert parsed_page.cards[0].work_arrangement == "Hybrid"
    assert parsed_page.cards[0].source_industry_label == "Banking / Finance / Investment"

    parsed_detail = parse_jobmarket_hk_detail_payload(
        detail_payload,
        fallback_card=parsed_page.cards[0].to_listing_payload(),
    )
    assert parsed_detail.company_name == "AXA China Region Insurance Company Limited"
    assert "IIQE Papers" in (parsed_detail.description or "")

    captured_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_urls.append(str(request.url))
        if "/api/app/jobs/search/es" in str(request.url):
            return httpx.Response(200, json=search_payload, headers=search_headers)
        return httpx.Response(200, json=detail_payload)

    connector = JobMarketHKConnector()
    async with _mock_client(handler) as client:
        page = await connector.fetch_listing_page(
            client,
            {"native_id": "4", "classification_name": "Banking / Finance / Investment"},
            page=1,
        )
        assert "jobIndustry%5B%5D=4" in captured_urls[0] or "jobIndustry[]=4" in captured_urls[0]
        detail = await connector.fetch_job_detail(client, page.cards[0].to_listing_payload())
        canonical = build_generic_canonical_job("jobmarket_hk", detail.to_parsed_job())
        assert canonical.source_site == "jobmarket_hk"
        assert canonical.source_job_id == "6afe7092f53e1cd7fbba255b"
        assert canonical.source_url == "https://www.jobmarket.com.hk/en/Jobs/Details/6afe7092f53e1cd7fbba255b"

    async with _mock_client(lambda req: httpx.Response(429, text="Rate limited")) as blocked_client:
        with pytest.raises(SourceBlockedError):
            await connector.fetch_listing_page(blocked_client, {"native_id": "all_hk"}, page=1)


# ---------------------------------------------------------------------------
# 6. Recruit.com.hk (ASP.NET PostBack + Lenient JSON-LD)
# ---------------------------------------------------------------------------


async def test_recruit_hk_connector_postback_and_lenient_json_ld() -> None:
    page1_html = """<!doctype html><html><body>
      <form method="post" action="/job-category/it/26000">
        <input type="hidden" name="__VIEWSTATE" value="STATE_PAGE_1" />
        <input type="hidden" name="__EVENTVALIDATION" value="VALID_1" />
        <div class="result-count">325</div>
        <table>
          <tr class="box JobGrid" id="L0605401170">
            <td class="title-company-col">
              <a class="title" href="/job-detail/public-bank-hong-kong-limited/compliance-manager/L0605401170">Deputy Compliance Manager</a>
              <a class="company" href="/company/public-bank">Public Bank (Hong Kong) Limited</a>
            </td>
            <td class="edu-col">Bachelor</td>
            <td class="salary-col">--</td>
            <td class="exp-col">5</td>
            <td class="post-date-col">2026-12-05</td>
          </tr>
        </table>
        <span id="pagerBottom">
          <span class="CurrentPage">1</span>
          <a class="PageNumber" href="javascript:__doPostBack('pagerBottom$ctl01$ctl01','')">2</a>
          <a class="next-page PageNumber" href="javascript:__doPostBack('pagerBottom$ctl02$ctl00','')">Next</a>
        </span>
      </form>
    </body></html>"""

    page2_html = """<!doctype html><html><body>
      <form method="post" action="/job-category/it/26000">
        <input type="hidden" name="__VIEWSTATE" value="STATE_PAGE_2" />
        <table>
          <tr class="box JobGrid" id="L0608736491">
            <td class="title-company-col">
              <a class="title" href="/job-detail/acme-hk/software-engineer/L0608736491">Software Engineer</a>
              <a class="company" href="/company/acme">Acme HK Ltd</a>
            </td>
            <td class="edu-col">Degree</td>
            <td class="salary-col">HK$40,000 - $50,000</td>
            <td class="exp-col">3</td>
            <td class="post-date-col">2026-12-04</td>
          </tr>
        </table>
        <span id="pagerBottom">
          <a class="next-page PageNumber" disabled="disabled">Next</a>
        </span>
      </form>
    </body></html>"""

    # Intentionally contains literal raw newlines inside JSON-LD description (real Recruit.com.hk quirk!)
    detail_html = (
        '<!doctype html><html><head><script type="application/ld+json">{\n'
        '  "@context": "http://schema.org",\n'
        '  "@type": "JobPosting",\n'
        '  "title": "Deputy Compliance Manager",\n'
        '  "industry": "Banking / Finance / Securities",\n'
        '  "occupationalCategory": "Compliance",\n'
        '  "url": "https://www.recruit.com.hk/job-detail/public-bank-hong-kong-limited/compliance-manager/L0605401170",\n'
        '  "datePosted": "2026-12-05T00:00:00+08:00",\n'
        '  "employmentType": ["FULL_TIME"],\n'
        '  "baseSalary": {"@type": "MonetaryAmount", "currency": "HKD", "value": {"@type": "QuantitativeValue", "value": "N/A", "unitText": "MONTH"}},\n'
        '  "hiringOrganization": {"@type": "Organization", "name": "Public Bank (Hong Kong) Limited"},\n'
        '  "jobLocation": [{"@type": "Place", "address": {"streetAddress": "Central", "addressLocality": "Hong Kong"}}],\n'
        '  "description": "<ul>\r\n<li>Assist in HKMA compliance monitoring.</li>\r\n<li>Review AML policies.</li></ul>"\n'
        "}</script></head><body></body></html>"
    )

    p1 = parse_recruit_hk_listing_html(page1_html, page=1, classification_id="recruit_hk:11000")
    assert len(p1.cards) == 1
    assert p1.cards[0].source_job_id == "L0605401170"
    assert p1.cards[0].salary_range is None
    assert p1.total_count == 325
    assert p1.has_more is True

    postback = extract_recruit_postback_payload(page1_html, target_page=2)
    assert postback is not None
    assert postback["__VIEWSTATE"] == "STATE_PAGE_1"
    assert postback["__EVENTTARGET"] == "pagerBottom$ctl01$ctl01"

    parsed_detail = parse_recruit_hk_detail_html(
        detail_html,
        source_url=p1.cards[0].source_url,
        fallback_card=p1.cards[0].to_listing_payload(),
    )
    assert parsed_detail.salary_range is None  # N/A cleaned out
    assert parsed_detail.location == "Central, Hong Kong"
    assert "HKMA compliance monitoring" in (parsed_detail.description or "")

    post_bodies: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if "/job-detail/" in str(request.url):
            return httpx.Response(200, text=detail_html)
        if request.method == "POST":
            post_bodies.append(request.content.decode("utf-8"))
            return httpx.Response(200, text=page2_html)
        return httpx.Response(200, text=page1_html)

    connector = RecruitHKConnector()
    async with _mock_client(handler) as client:
        res1 = await connector.fetch_listing_page(client, {"native_id": "11000"}, page=1)
        res2 = await connector.fetch_listing_page(client, {"native_id": "11000"}, page=2)
        assert res1.cards[0].source_job_id == "L0605401170"
        assert res2.cards[0].source_job_id == "L0608736491"
        assert res2.cards[0].salary_range == "HK$40,000 - $50,000"
        assert res2.has_more is False
        assert post_bodies and "STATE_PAGE_1" in post_bodies[0]

        detail = await connector.fetch_job_detail(client, res1.cards[0].to_listing_payload())
        canonical = build_generic_canonical_job("recruit_hk", detail.to_parsed_job())
        assert canonical.source_site == "recruit_hk"
        assert canonical.source_job_id == "L0605401170"

    async with _mock_client(lambda req: httpx.Response(403, text=CLOUDFLARE_CHALLENGE_HTML)) as blocked_client:
        with pytest.raises(SourceBlockedError):
            await connector.fetch_listing_page(blocked_client, {"native_id": "26000"}, page=1)


# ---------------------------------------------------------------------------
# 7. Moovup HK (Anonymous Token + GraphQL)
# ---------------------------------------------------------------------------


async def test_moovup_connector_graphql_token_refresh_and_waf() -> None:
    search_resp = {
        "data": {
            "job_search": {
                "total": 45,
                "result": [
                    {
                        "_id": "c33e12cf-5bbb-40a5-83f9-2b485c40ff6b",
                        "job_name": "國際採購專員",
                        "employment": "FullTime",
                        "from_hourly_rate": None,
                        "to_hourly_rate": None,
                        "from_monthly_rate": 20000.0,
                        "to_monthly_rate": 30000.0,
                        "address": [{"district_name": "Kwai Chung", "district_short_code": "000030"}],
                        "company": {"name": "Mooyi International Holding Limited"},
                        "slug": [
                            {"locale": "en", "value": "full-time-procurement-specialist-in-kwai-chung"},
                            {"locale": "zh-hant", "value": "全職-國際採購專員-葵涌"},
                        ],
                    },
                    {
                        "_id": "a6f3d306-cabc-4a56-b377-35070eae8d2d",
                        "job_name": "Event Promoter",
                        "employment": "Temp",
                        "from_hourly_rate": 70.0,
                        "to_hourly_rate": 85.0,
                        "from_monthly_rate": None,
                        "to_monthly_rate": None,
                        "address": [{"district_name": "Wan Chai"}],
                        "company": {"name": "Event Co HK"},
                        "slug": [],
                    },
                ],
            }
        }
    }
    detail_resp = {
        "data": {
            "get_jobs": [
                {
                    "_id": "c33e12cf-5bbb-40a5-83f9-2b485c40ff6b",
                    "published_at": "2026-12-02T03:20:45Z",
                    "job_name": "國際採購專員",
                    "job_description": "負責公司海外業務的日常採購跟進及供應商管理。",
                    "employment": "FullTime",
                    "from_monthly_rate": 20000.0,
                    "to_monthly_rate": 30000.0,
                    "address": [{"address": "永恆工業大廈", "district_name": "Kwai Chung"}],
                    "company": {
                        "_id": "comp-56e52",
                        "name": "Mooyi International Holding Limited",
                        "about": "Global food supply chain distributor in Hong Kong.",
                    },
                    "job_types": [{"category": "Office", "name": "Procurement", "short_code": "cb"}],
                    "allowances": [{"name": "Meal Allowance", "description": "HK$50/day"}],
                    "slug": [{"locale": "en", "value": "full-time-procurement-specialist-in-kwai-chung"}],
                }
            ]
        }
    }

    parsed_page = parse_moovup_search_payload(search_resp, page=1, page_size=20)
    assert len(parsed_page.cards) == 2
    assert parsed_page.has_more is True
    assert parsed_page.total_count == 45
    assert parsed_page.cards[0].salary_range == "HKD 20,000 - 30,000 per month"
    assert parsed_page.cards[1].salary_range == "HKD 70 - 85 per hour"
    assert parsed_page.cards[0].source_url == (
        "https://moovup.com/hk/en/job/full-time-procurement-specialist-in-kwai-chung/"
        "c33e12cf-5bbb-40a5-83f9-2b485c40ff6b/"
    )

    parsed_detail = parse_moovup_detail_payload(
        detail_resp,
        fallback_card=parsed_page.cards[0].to_listing_payload(),
    )
    assert "Meal Allowance: HK$50/day" in (parsed_detail.description or "")
    assert "Global food supply chain" in (parsed_detail.description or "")

    token_fetches = 0
    graphql_attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal token_fetches, graphql_attempts
        if str(request.url).endswith("/create-anonymous"):
            token_fetches += 1
            return httpx.Response(200, json={"access_token": f"tok-{token_fetches}"})
        body = json.loads(request.content.decode("utf-8"))
        graphql_attempts += 1
        # Simulate expired cached token once to verify clean auto-refresh
        if request.headers.get("Authorization") == "Bearer expired-tok":
            return httpx.Response(401, json={"errors": [{"message": "Unauthorized"}]})
        if "get_jobs" in body.get("query", ""):
            return httpx.Response(200, json=detail_resp)
        return httpx.Response(200, json=search_resp)

    connector = MoovupConnector(anonymous_token="expired-tok")
    async with _mock_client(handler) as client:
        page = await connector.fetch_listing_page(
            client,
            {"native_id": "full_time", "classification_name": "Full-Time Jobs"},
            page=1,
        )
        assert token_fetches == 1
        assert graphql_attempts == 2
        detail = await connector.fetch_job_detail(client, page.cards[0].to_listing_payload())
        canonical = build_generic_canonical_job("moovup", detail.to_parsed_job())
        assert canonical.source_site == "moovup"
        assert canonical.source_job_id == "c33e12cf-5bbb-40a5-83f9-2b485c40ff6b"
        assert canonical.employment_type == "Full-time"

    async with _mock_client(
        lambda req: httpx.Response(403, text=CLOUDFLARE_CHALLENGE_HTML)
    ) as blocked_client:
        with pytest.raises(SourceBlockedError):
            await MoovupConnector().fetch_listing_page(blocked_client, {"native_id": "all_hk"}, page=1)


# ---------------------------------------------------------------------------
# 8. Wantedly HK
# ---------------------------------------------------------------------------


async def test_wantedly_hk_connector_next_data_detail_graph_and_waf() -> None:
    next_data = {
        "props": {
            "pageProps": {
                "__apollo": {
                    "graphqlGatewayInitialState": {
                        "ROOT_QUERY": {
                            "projectIndexPageJobPostIndex": {
                                'searchedJobPostsUsingOffset({"input":{"pageNumber":1,"pageSize":10}})': {
                                    "totalCount": 26,
                                    "jobPosts": [
                                        {"jobPost": {"__ref": 'JobPost:{"id":"1115482"}'}},
                                    ],
                                }
                            }
                        },
                        'JobPost:{"id":"1115482"}': {
                            "id": "1115482",
                            "title": "Cross-border Tech Product Director (Hong Kong & Tokyo)",
                            "publishedAt": "2026-12-01T09:00:00Z",
                            "occupationName": "Project Manager",
                            "hiringTypes": [{"key": "mid_career"}],
                            "featureTags": [{"key": "full_remote", "label": "Remote OK"}],
                            "detailDescription": {
                                "plainBody": "Lead Hong Kong and APAC creative tech collaborations."
                            },
                            "company": {"__ref": 'Company:{"id":"9001"}'},
                        },
                        'Company:{"id":"9001"}': {
                            "id": "9001",
                            "name": "Loftwork Asia HK",
                        },
                    }
                }
            }
        }
    }
    listing_html = (
        f'<!doctype html><html><body>'
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(next_data)}</script>'
        f"</body></html>"
    )
    detail_ld = {
        "@context": "https://schema.org",
        "@graph": [
            {
                "@type": "Organization",
                "@id": "https://www.wantedly.com/companies/loftwork#organization",
                "name": "Loftwork Asia HK",
            },
            {
                "@type": "JobPosting",
                "@id": "https://www.wantedly.com/projects/1115482#jobposting",
                "identifier": "1115482",
                "title": "Project Manager",
                "description": "Full project scope for Hong Kong product innovation.",
                "datePosted": "2026-12-01T09:00:00Z",
                "employmentType": "FULL_TIME",
                "occupationalCategory": "Product Management",
                "hiringOrganization": {
                    "@id": "https://www.wantedly.com/companies/loftwork#organization"
                },
                "jobLocation": {
                    "@type": "Place",
                    "address": {"addressLocality": "Hong Kong", "addressCountry": "HK"},
                },
                "url": "https://www.wantedly.com/projects/1115482",
            },
        ],
    }
    detail_html = (
        f'<!doctype html><html><head>'
        f'<script type="application/ld+json">{json.dumps(detail_ld)}</script>'
        f"</head><body></body></html>"
    )

    parsed_page = parse_wantedly_listing_html(
        listing_html,
        page=1,
        classification_id="wantedly:all_hk",
        classification_name="All Hong Kong (English)",
    )
    assert len(parsed_page.cards) == 1
    assert parsed_page.total_count == 26
    assert parsed_page.has_more is True
    assert parsed_page.cards[0].source_job_id == "1115482"
    assert parsed_page.cards[0].company_name == "Loftwork Asia HK"
    assert parsed_page.cards[0].work_arrangement == "Remote"
    assert parsed_page.cards[0].source_industry_label is None
    assert parsed_page.cards[0].raw_data["occupation_name"] == "Project Manager"

    parsed_detail = parse_wantedly_detail_html(
        detail_html,
        source_url=parsed_page.cards[0].source_url,
        fallback_card=parsed_page.cards[0].to_listing_payload(),
    )
    assert parsed_detail.company_name == "Loftwork Asia HK"
    assert parsed_detail.source_industry_label is None
    assert parsed_detail.title == "Cross-border Tech Product Director (Hong Kong & Tokyo)"
    assert "Lead Hong Kong and APAC creative tech collaborations" in (parsed_detail.description or "")

    captured_params: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if "/projects/1115482" in str(request.url):
            return httpx.Response(200, text=detail_html)
        captured_params.update(dict(request.url.params))
        return httpx.Response(200, text=listing_html)

    connector = WantedlyHKConnector()
    async with _mock_client(handler) as client:
        page = await connector.fetch_listing_page(
            client,
            {"native_id": "jp__engineering", "classification_name": "Engineering"},
            page=1,
        )
        assert captured_params["new"] == "true"
        assert captured_params["occupationTypes"] == "jp__engineering"
        detail = await connector.fetch_job_detail(client, page.cards[0].to_listing_payload())
        canonical = build_generic_canonical_job("wantedly", detail.to_parsed_job())
        assert canonical.source_site == "wantedly"
        assert canonical.source_job_id == "1115482"

    async with _mock_client(lambda req: httpx.Response(403, text=CLOUDFLARE_CHALLENGE_HTML)) as blocked_client:
        with pytest.raises(SourceBlockedError):
            await connector.fetch_listing_page(blocked_client, {"native_id": "all_hk"}, page=1)


# ---------------------------------------------------------------------------
# 9. JUMP (Ming Pao) — Browser-backed + WAF/Turnstile safety
# ---------------------------------------------------------------------------


async def test_jump_mingpao_browser_connector_and_cloudflare_block() -> None:
    listing_html = """<!doctype html><html><body>
      <div class="job-item">
        <a href="/job/detail/Jobs/987654">Registered Social Worker (Youth Services)</a>
        <span class="company-name">Hong Kong Youth Association</span>
        <span class="location">Wan Chai</span>
        <span class="salary">HK$32,000 - $42,000</span>
        <span class="employment-type">Full-time</span>
        <time class="post-date">2026-12-04</time>
      </div>
      <a rel="next" href="/job/search/Jobs/2?Keyword=Social+Worker">Next</a>
    </body></html>"""

    detail_html = """<!doctype html><html><body>
      <h1>Registered Social Worker (Youth Services)</h1>
      <div class="company-name">Hong Kong Youth Association</div>
      <div class="job-location">Wan Chai, Hong Kong</div>
      <div class="job-salary">HK$32,000 - $42,000 per month</div>
      <div class="job-description">
        <p>Provide casework, group work, and community outreach programs for youths in Hong Kong. Registered Social Worker (RSW) required.</p>
      </div>
    </body></html>"""

    parsed_page = parse_jump_mingpao_listing_html(
        listing_html,
        page=1,
        classification_id="jump_mingpao:social_welfare",
        classification_name="Social Services & NGO",
    )
    assert len(parsed_page.cards) == 1
    assert parsed_page.has_more is True
    assert parsed_page.cards[0].source_job_id == "987654"
    assert parsed_page.cards[0].company_name == "Hong Kong Youth Association"

    # Real JUMP URLs carry a channel number before the alphanumeric job code
    from app.sources.connectors.boards.jump_mingpao import extract_jump_job_id

    assert (
        extract_jump_job_id(
            "https://jump.mingpao.com/job/detail/Jobs/2/HS26100181/Wardens-for-Student-Boarding-House"
        )
        == "HS26100181"
    )
    assert (
        extract_jump_job_id(
            "https://jump.mingpao.com/job/detail/Jobs/2/ED26100999/Teacher"
        )
        == "ED26100999"
    )

    parsed_detail = parse_jump_mingpao_detail_html(
        detail_html,
        source_url=parsed_page.cards[0].source_url,
        fallback_card=parsed_page.cards[0].to_listing_payload(),
    )
    assert "Registered Social Worker (RSW)" in (parsed_detail.description or "")

    # Real JUMP detail layout: company in h1.cn_wrap, title in .color_position h1, body in siblings
    live_detail_html = """<!doctype html><html><body>
      <h1 class="h3 cn_wrap">保良局馮晴紀念小學</h1>
      <div class="col-xs-12">
        <div class="col-xs-9 txt_12px">Post Date: 05 Dec 2026 Functions: Education Types: Full-time Education: Bachelor Degree Salary: HK$35,000 Location: Tseung Kwan O Website: -</div>
        <div class="col-xs-12 margin1em0"><div class="color_position"><h1 class="h3">數學科助理小學學位代課教師</h1></div></div>
        <p>代課日期：2027 年 5 月 14 日至 2027 年 7 月 31 日</p>
        <div class="margin1em0 pull-left">有意應徵者請附詳細履歷，致函將軍澳培成路 2 號保良局馮晴紀念小學校長收。</div>
      </div>
    </body></html>"""
    live_detail = parse_jump_mingpao_detail_html(
        live_detail_html,
        source_url="https://jump.mingpao.com/job/detail/Jobs/2/HS26100251/teacher",
    )
    assert live_detail.source_job_id == "HS26100251"
    assert live_detail.title == "數學科助理小學學位代課教師"
    assert live_detail.company_name == "保良局馮晴紀念小學"
    assert live_detail.location == "Tseung Kwan O"
    assert live_detail.salary_range == "HK$35,000"
    assert live_detail.posted_date == "05 Dec 2026"
    assert "代課日期" in (live_detail.description or "")
    assert "保良局馮晴紀念小學" in (live_detail.description or "")

    fake_browser = _FakeBrowserRunner(
        {
            "/job/search/Jobs/2": BrowserFetchResult(
                html=listing_html,
                final_url="https://jump.mingpao.com/job/search/Jobs/2?Keyword=Social+Worker",
                status_code=200,
            ),
            "/job/detail/Jobs/987654": BrowserFetchResult(
                html=detail_html,
                final_url="https://jump.mingpao.com/job/detail/Jobs/987654",
                status_code=200,
            ),
        }
    )

    connector = JumpMingPaoConnector()
    async with _mock_client(lambda req: httpx.Response(500)) as client:
        page = await connector.fetch_listing_page(
            client,
            {"native_id": "social_welfare", "classification_name": "Social Services & NGO"},
            page=2,
            browser_runner=fake_browser,
        )
        assert "/job/search/Jobs/2" in fake_browser.requested_urls[0]
        assert "Keyword=Social+Worker" in fake_browser.requested_urls[0]
        detail = await connector.fetch_job_detail(
            client,
            page.cards[0].to_listing_payload(),
            browser_runner=fake_browser,
        )
        canonical = build_generic_canonical_job("jump_mingpao", detail.to_parsed_job())
        assert canonical.source_site == "jump_mingpao"
        assert canonical.source_job_id == "987654"

    # Cloudflare Turnstile challenge via browser_runner raises SourceBlockedError cleanly!
    blocked_browser = _FakeBrowserRunner(
        {
            "jump.mingpao.com": BrowserFetchResult(
                html=CLOUDFLARE_CHALLENGE_HTML,
                final_url="https://jump.mingpao.com/job/search/Jobs",
                status_code=403,
            )
        }
    )
    async with _mock_client(lambda req: httpx.Response(500)) as client:
        with pytest.raises(SourceBlockedError) as exc_info:
            await connector.fetch_listing_page(
                client,
                {"native_id": "all_hk"},
                page=1,
                browser_runner=blocked_browser,
            )
        assert exc_info.value.source_site == "jump_mingpao"
        assert exc_info.value.classification == "waf_challenge"


# ---------------------------------------------------------------------------
# 10. Wellfound HK — Browser-backed + __NEXT_DATA__ Apollo + JSON-LD + WAF
# ---------------------------------------------------------------------------


async def test_wellfound_hk_browser_connector_apollo_detail_and_waf() -> None:
    next_data = {
        "props": {
            "pageProps": {
                "apolloState": {
                    "data": {
                        "ROOT_QUERY": {
                            "talent": {"totalCount": 60, "pageInfo": {"hasNextPage": True}}
                        },
                        "StartupResult:11212187": {
                            "__typename": "StartupResult",
                            "id": "11212187",
                            "name": "basil & friends",
                            "slug": "basilfriends",
                            "highConcept": "Engineering autonomous AI digital twins",
                            "companySize": "SIZE_1_10",
                            "highlightedJobListings": [
                                {"__ref": "JobListingSearchResult:4688482"}
                            ],
                        },
                        "JobListingSearchResult:4688482": {
                            "__typename": "JobListingSearchResult",
                            "id": "4688482",
                            "title": "Founding AI Engineer, Generative Digital Twins",
                            "slug": "founding-ai-engineer-generative-digital-twins",
                            "compensation": "$60k – $120k • 0.5% – 3.0%",
                            "jobType": "full-time",
                            "liveStartAt": 1796066039,
                            "locationNames": ["Hong Kong"],
                            "primaryRoleTitle": "Software Engineer",
                            "remote": True,
                            "remoteConfig": {"kind": "ONSITE_OR_REMOTE"},
                            "yearsExperienceMin": 3,
                            "yearsExperienceMax": None,
                        },
                    }
                }
            }
        }
    }
    listing_html = (
        f'<!doctype html><html><body>'
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(next_data)}</script>'
        f"</body></html>"
    )
    detail_html = """<!doctype html><html><head>
    <script type="application/ld+json">{
      "@context": "http://schema.org/",
      "@type": "JobPosting",
      "title": "Founding AI Engineer, Generative Digital Twins",
      "identifier": {"@type": "PropertyValue", "value": "4688482"},
      "employmentType": "FULL_TIME",
      "industry": "Hardware, Artificial Intelligence",
      "datePosted": "2026-12-01",
      "hiringOrganization": {"@type": "Organization", "name": "basil & friends"},
      "jobLocation": {"@type": "Place", "address": {"addressCountry": "Hong Kong"}},
      "description": "<p>Build multimodal generative AI models with PyTorch in Hong Kong.</p>"
    }</script>
    </head><body><h1>Founding AI Engineer</h1></body></html>"""

    parsed_page = parse_wellfound_listing_html(
        listing_html,
        page=1,
        classification_id="wellfound:software_engineer",
        classification_name="Software Engineer",
    )
    assert len(parsed_page.cards) == 1
    assert parsed_page.has_more is True
    assert parsed_page.total_count == 60
    card = parsed_page.cards[0]
    assert card.source_job_id == "4688482"
    assert card.company_name == "basil & friends"
    assert card.salary_range == "$60k – $120k • 0.5% – 3.0%"
    assert card.work_arrangement == "Hybrid / Remote"
    assert card.source_url == (
        "https://wellfound.com/jobs/4688482-founding-ai-engineer-generative-digital-twins"
    )
    assert card.posted_date is not None and card.posted_date.startswith("2026-")

    parsed_detail = parse_wellfound_detail_html(
        detail_html,
        source_url=card.source_url,
        fallback_card=card.to_listing_payload(),
    )
    assert "PyTorch" in (parsed_detail.description or "")
    assert parsed_detail.source_industry_label == "Hardware, Artificial Intelligence"

    fake_browser = _FakeBrowserRunner(
        {
            "/role/l/software-engineer/hong-kong": BrowserFetchResult(
                html=listing_html,
                final_url="https://wellfound.com/role/l/software-engineer/hong-kong?page=2",
                status_code=200,
            ),
            "/jobs/4688482": BrowserFetchResult(
                html=detail_html,
                final_url=card.source_url,
                status_code=200,
            ),
        }
    )

    connector = WellfoundHKConnector()
    async with _mock_client(lambda req: httpx.Response(500)) as client:
        page = await connector.fetch_listing_page(
            client,
            {"native_id": "software_engineer", "classification_name": "Software Engineer"},
            page=2,
            browser_runner=fake_browser,
        )
        assert fake_browser.requested_urls[0] == (
            "https://wellfound.com/role/l/software-engineer/hong-kong?page=2"
        )
        detail = await connector.fetch_job_detail(
            client,
            page.cards[0].to_listing_payload(),
            browser_runner=fake_browser,
        )
        canonical = build_generic_canonical_job("wellfound", detail.to_parsed_job())
        assert canonical.source_site == "wellfound"
        assert canonical.source_job_id == "4688482"
        assert canonical.company_name == "basil & friends"

    blocked_browser = _FakeBrowserRunner(
        {
            "wellfound.com": BrowserFetchResult(
                html=CLOUDFLARE_CHALLENGE_HTML,
                final_url="https://wellfound.com/location/hong-kong",
                status_code=403,
            )
        }
    )
    async with _mock_client(lambda req: httpx.Response(500)) as client:
        with pytest.raises(SourceBlockedError) as exc_info:
            await connector.fetch_listing_page(
                client,
                {"native_id": "all_hk"},
                page=1,
                browser_runner=blocked_browser,
            )
        assert exc_info.value.source_site == "wellfound"
        assert exc_info.value.classification == "waf_challenge"


@pytest.mark.asyncio
@pytest.mark.parametrize("stalled", [False, True])
async def test_recruit_navigation_uses_real_postback_destination_for_deep_resume(stalled):
    from urllib.parse import parse_qs

    calls = []
    connector = RecruitHKConnector()

    def serve(request):
        key = request.headers["x-test"]
        page = 1
        if request.method == "POST":
            values = parse_qs(request.content.decode())
            owner, previous = values["__VIEWSTATE"][0].split("-")
            assert owner == key
            assert values["__EVENTTARGET"] == ["next"]
            page = int(previous) + (0 if stalled else 1)
        calls.append((key, page))
        html = f"""<form><input name="__VIEWSTATE" value="{key}-{page}">
            <table><tr class="JobGrid" id="L012345678{page}"><td>
              <a class="title" href="/job-detail/qa/L012345678{page}">QA page {page}</a>
            </td></tr></table><span id="pagerBottom"><span class="CurrentPage">{page}</span>
              <a class="next-page" href="javascript:__doPostBack('next','')">Next</a>
            </span></form>"""
        return httpx.Response(200, text=html)

    def client(key):
        return httpx.AsyncClient(transport=httpx.MockTransport(serve), headers={"X-Test": key})

    async with client("a") as a, client("b") as b:
        assert (await connector.fetch_listing_page(a, {}, 1)).cards[0].title == "QA page 1"
        if stalled:
            with pytest.raises(ValueError, match="returned page 1 when page 2 was requested"):
                await connector.fetch_listing_page(b, {}, 3)
            assert calls == [("a", 1), ("b", 1), ("b", 1)]
        else:
            resume = await connector.fetch_listing_page(b, {}, 13)
            assert resume.cards[0].title == "QA page 13"
            assert (await connector.fetch_listing_page(a, {}, 2)).cards[0].title == "QA page 2"
            assert calls == [("a", 1), *(("b", n) for n in range(1, 14)), ("a", 2)]


@pytest.mark.parametrize("payload", [
    {"data": None},
    {"data": {"job_search": {}}},
    {"data": {"job_search": {"result": [], "total": 4}}},
    {"data": {"job_search": {"result": [{"job_name": "No ID"}]}}},
    {"errors": [{"message": "private details"}], "data": {"job_search": {"result": []}}},
])
def test_moovup_broken_search_does_not_end_pagination(payload):
    with pytest.raises(ValueError, match="Moovup") as failure:
        parse_moovup_search_payload(payload)
    assert "private details" not in str(failure.value)


def test_moovup_end_and_duplicate_counts_use_raw_slots():
    assert not parse_moovup_search_payload({"job_search": {"result": [], "total": 0}}).has_more
    job = {"_id": "one", "job_name": "QA"}
    result = parse_moovup_search_payload({"job_search": {"result": [job, job]}}, page_size=2)
    assert len(result.cards) == 1 and result.has_more
    last = parse_moovup_search_payload(
        {"job_search": {"result": [job, job], "total": 2}}, page_size=2,
    )
    assert len(last.cards) == 1 and not last.has_more


@pytest.mark.parametrize("jobs", [None, [], [{}], [{"_id": "other", "job_name": "QA"}], [{"_id": "one"}]])
def test_moovup_never_publishes_an_unconfirmed_detail_from_listing_fields(jobs):
    card = {"source_job_id": "one", "title": "Listing only", "description": "Preview"}
    with pytest.raises(ValueError, match="Moovup"):
        parse_moovup_detail_payload({"data": {"get_jobs": jobs}}, fallback_card=card)
    result = parse_moovup_detail_payload(
        {"data": {"get_jobs": [{"_id": "other"}, {"_id": "one", "job_name": "Confirmed"}]}},
        fallback_card=card,
    )
    assert (result.source_job_id, result.title) == ("one", "Confirmed")


async def test_moovup_different_workers_do_not_share_anonymous_session_state():
    calls = []

    def handle(request):
        worker = request.headers["x-test"]
        if request.url.path.endswith("create-anonymous"):
            calls.append(worker)
            return httpx.Response(200, json={"access_token": f"test-{worker}"})
        assert request.headers["authorization"] == f"Bearer test-{worker}"
        return httpx.Response(200, json={"data": {"job_search": {"result": [], "total": 0}}})

    def client(worker):
        return httpx.AsyncClient(transport=httpx.MockTransport(handle), headers={"x-test": worker})

    connector = MoovupConnector()
    async with client("first") as first, client("second") as second:
        for worker in (first, second, first, second):
            assert not (await connector.fetch_listing_page(worker, {}, page=1)).cards
    assert calls == ["first", "second"]


# ---------------------------------------------------------------------------
# 11. Issue #391 Regressions: Board Identity, Pagination & Salary Bounds
# ---------------------------------------------------------------------------


async def test_wantedly_authoritative_empty_search_observed_page_redirect_and_detail_identity() -> None:
    # Authoritative empty searchedJobPosts must NOT fall back to footer anchors or unrelated JobPost:*
    empty_next_data = {
        "props": {
            "pageProps": {
                "__apollo": {
                    "graphqlGatewayInitialState": {
                        "ROOT_QUERY": {
                            "projectIndexPageJobPostIndex": {
                                'searchedJobPostsUsingOffset({"input":{"pageNumber":1,"pageSize":10}})': {
                                    "totalCount": 0,
                                    "jobPosts": [],
                                }
                            }
                        },
                        'JobPost:{"id":"999"}': {"id": "999", "title": "Recommended Footer Job"},
                    }
                }
            }
        }
    }
    empty_html = (
        f'<html><body><script id="__NEXT_DATA__" type="application/json">{json.dumps(empty_next_data)}</script>'
        f'<a href="/projects/888">Related Project Link</a></body></html>'
    )
    empty_res = parse_wantedly_listing_html(empty_html, page=1)
    assert empty_res.cards == []
    assert empty_res.has_more is False

    # Stale pageNumber=1 when page=2 was requested -> ValueError
    with pytest.raises(ValueError, match="returned page 1 when page 2 was requested"):
        parse_wantedly_listing_html(empty_html, page=2)

    # Server redirect from ?page=2 back to /projects (no page=2) returns empty cleanly
    connector = WantedlyHKConnector()

    def redirect_handler(request: httpx.Request) -> httpx.Response:
        if "page=2" in str(request.url):
            return httpx.Response(
                302,
                headers={"Location": "https://www.wantedly.com/projects?new=true"},
            )
        return httpx.Response(200, text=empty_html)

    async with _mock_client(redirect_handler) as client:
        p2 = await connector.fetch_listing_page(client, {"native_id": "all_hk"}, page=2)
    assert p2.cards == []
    assert p2.has_more is False

    # Detail Apollo matches requested fallback_id instead of grabbing an unrelated recommended JobPost:*
    detail_next_data = {
        "props": {
            "pageProps": {
                "__apollo": {
                    "graphqlGatewayInitialState": {
                        'JobPost:{"id":"111"}': {"id": "111", "title": "Recommended Other Job"},
                        'JobPost:{"id":"222"}': {
                            "id": "222",
                            "title": "Requested Backend Engineer",
                            "detailDescription": {"plainBody": "Build scalable APIs in HK."},
                        },
                    }
                }
            }
        }
    }
    detail_html = f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(detail_next_data)}</script>'
    detail = parse_wantedly_detail_html(
        detail_html,
        source_url="https://www.wantedly.com/projects/222",
        fallback_card={"source_job_id": "222", "title": "Requested Backend Engineer"},
    )
    assert detail.title == "Requested Backend Engineer"
    assert "scalable APIs" in (detail.description or "")

    # Error/404 page without job content raises ValueError
    with pytest.raises(ValueError, match="missing job content"):
        parse_wantedly_detail_html(
            "<html><body><h1>404 Not Found</h1></body></html>",
            source_url="https://www.wantedly.com/projects/222",
            fallback_card={"source_job_id": "222", "title": "Fallback"},
        )


async def test_cpjobs_absolute_links_disabled_next_redirect_and_error_detail() -> None:
    listing_html = """<!doctype html><html><body>
      <a href="https://www.cpjobs.com/hk/en/job/absolute-role-5551234">
        <h3>Platform Engineer</h3>
        <p>Cloud Co</p>
        <p><span>Central</span></p>
      </a>
      <a rel="next" aria-disabled="true" href="/hk/en/jobs?page=2">Next</a>
      <a href="/hk/en/jobs?page=20">20</a>
    </body></html>"""
    parsed = parse_cpjobs_listing_html(listing_html, page=1)
    assert len(parsed.cards) == 1
    assert parsed.cards[0].source_job_id == "5551234"
    assert parsed.has_more is False

    clamped_html = """<!doctype html><html><body>
      <a href="/hk/en/job/role-1"><h3>Role</h3></a>
      <ul class="pagination"><li class="active"><span>1</span></li></ul>
    </body></html>"""
    with pytest.raises(ValueError, match="returned page 1 when page 2 was requested"):
        parse_cpjobs_listing_html(clamped_html, page=2)

    connector = CPJobsConnector()

    def redirect_handler(req: httpx.Request) -> httpx.Response:
        if "page=2" in str(req.url):
            return httpx.Response(
                302,
                headers={"Location": "https://www.cpjobs.com/hk/en/jobs"},
            )
        return httpx.Response(200, text=listing_html)

    async with _mock_client(redirect_handler) as client:
        p2 = await connector.fetch_listing_page(client, {"native_id": "all_hk"}, page=2)
    assert p2.cards == []
    assert p2.has_more is False

    with pytest.raises(ValueError, match="missing job content"):
        parse_cpjobs_detail_html(
            "<html><body><h1>Scheduled Maintenance</h1></body></html>",
            source_url="https://www.cpjobs.com/hk/en/job/role-5551234",
            fallback_card={"source_job_id": "5551234", "title": "Platform Engineer"},
        )


def test_jump_mingpao_full_salary_range_and_disabled_next_guard() -> None:
    html = """<!doctype html><html><body>
      <div class="job-item">
        <a href="/job/detail/Jobs/2/IT26001/dev">Backend Developer</a>
        <span>Salary: $28,000 - $38,000 per month</span>
      </div>
      <ul class="pagination">
        <li class="next disabled"><a class="next" aria-disabled="true" href="#">Next</a></li>
      </ul>
    </body></html>"""
    parsed = parse_jump_mingpao_listing_html(html, page=1)
    assert len(parsed.cards) == 1
    assert parsed.cards[0].salary_range == "$28,000 - $38,000 per month"
    assert parsed.has_more is False


def test_board_salary_formatters_drop_zero_inverted_and_negotiable_sentinels() -> None:
    jm_zero = parse_jobmarket_hk_search_payload(
        {"data": [{"_id": "jm1", "jobTitle": "Ops", "salaryFrom": 0, "salaryTo": 0}]}
    )
    assert jm_zero.cards[0].salary_range is None

    jm_half = parse_jobmarket_hk_search_payload(
        {"data": [{"_id": "jm2", "jobTitle": "Ops", "salaryFrom": 35000, "salaryTo": 0, "salaryType": "M"}]}
    )
    assert jm_half.cards[0].salary_range == "HKD 35,000 per month"

    jm_inv = parse_jobmarket_hk_search_payload(
        {"data": [{"_id": "jm3", "jobTitle": "Ops", "salaryFrom": 50000, "salaryTo": 30000}]}
    )
    assert jm_inv.cards[0].salary_range is None

    mv_zero = parse_moovup_search_payload(
        {"data": {"job_search": {"total": 1, "result": [{"_id": "mv1", "job_name": "Clerk", "from_monthly_rate": 0, "to_monthly_rate": 0}]}}}
    )
    assert mv_zero.cards[0].salary_range is None

    mv_half = parse_moovup_search_payload(
        {"data": {"job_search": {"total": 1, "result": [{"_id": "mv2", "job_name": "Clerk", "from_monthly_rate": 18000, "to_monthly_rate": 0}]}}}
    )
    assert mv_half.cards[0].salary_range == "HKD 18,000 per month"

    efc_zero = parse_efinancialcareers_search_payload(
        {"data": [{"jobId": "101", "detailsPageUrl": "/j.id101", "title": "Quant", "minSalary": 0, "maxSalary": 0, "salaryCurrency": "HKD"}], "meta": {"currentPage": 1, "pageCount": 1}}
    )
    assert efc_zero.cards[0].salary_range is None

    recruit_neg = parse_recruit_hk_detail_html(
        '<script type="application/ld+json">{"@type":"JobPosting","title":"Analyst","description":"Financial analyst role in Hong Kong.","baseSalary":{"@type":"MonetaryAmount","currency":"HKD","value":{"value":"Negotiable","unitText":"MONTH"}}}</script>',
        source_url="https://www.recruit.com.hk/job-detail/co/analyst/L123",
        fallback_card={"source_job_id": "L123", "title": "Analyst"},
    )
    assert recruit_neg.salary_range is None


# ---------------------------------------------------------------------------
# 12. Issue #418 Regressions: 404/410 Terminal, Empty Description & Block Guards
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("status_code", [404, 410])
async def test_recruit_hk_and_wellfound_detail_404_410_terminal_classification(
    status_code: int,
) -> None:
    from uuid import uuid4

    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool

    from app.database import Base
    from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
    from app.models.crawl_job import CrawlJob
    from app.models.crawl_job_listing import CrawlJobListing
    from app.models.source_job_attributes import EmploymentType
    from app.workflows.generic_source_flows import generic_source_crawl_flow

    recruit = RecruitHKConnector()
    async with _mock_client(lambda _req: httpx.Response(status_code, text="Gone")) as client:
        with pytest.raises(httpx.HTTPStatusError) as exc_info:
            await recruit.fetch_job_detail(
                client,
                {
                    "source_job_id": "L0605401170",
                    "source_url": "https://www.recruit.com.hk/job-detail/co/role/L0605401170",
                },
            )
        assert exc_info.value.response.status_code == status_code

    # Wellfound raises HTTPStatusError(404/410) through GenericBrowserSourceRunner._read_and_validate_page
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

    class _Fake404Page:
        url = "https://wellfound.com/jobs/4688482-role"

        async def content(self) -> str:
            return "<html><head><title>404 Not Found</title></head><body>Gone</body></html>"

    runner = GenericBrowserSourceRunner(source_site="wellfound")
    with pytest.raises(httpx.HTTPStatusError) as wf_exc:
        await runner._read_and_validate_page(
            _Fake404Page(),
            url="https://wellfound.com/jobs/4688482-role",
            status_code=status_code,
            wait_selector=".missing",
            wait_ms=0,
        )
    assert wf_exc.value.response.status_code == status_code

    # End-to-end generic_source_crawl_flow detail phase marks 404/410 as terminal_unavailable
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    sqlite_safe_tables = [
        table
        for table in Base.metadata.sorted_tables
        if not any("~" in str(getattr(c, "sqltext", "")) for c in table.constraints)
    ]
    Base.metadata.create_all(bind=engine, tables=sqlite_safe_tables)
    factory = sessionmaker(bind=engine, autocommit=False, autoflush=False)
    db = factory()
    try:
        for code, label, sort_order in EMPLOYMENT_TYPE_SEEDS:
            db.add(EmploymentType(code=code, label=label, sort_order=sort_order))
        crawl_id = uuid4()
        db.add(
            CrawlJob(
                id=cast(Any, crawl_id),
                source_site="recruit_hk",
                request_payload={"crawl_phase": "detail"},
                status="running",
                trigger_type="manual",
            )
        )
        db.add(
            CrawlJobListing(
                crawl_job_id=cast(Any, crawl_id),
                source_site="recruit_hk",
                source_job_id="L0605401170",
                source_url="https://www.recruit.com.hk/job-detail/co/role/L0605401170",
                listing_page=1,
                listing_rank=1,
                listing_payload={
                    "source_job_id": "L0605401170",
                    "source_url": "https://www.recruit.com.hk/job-detail/co/role/L0605401170",
                    "title": "Engineer",
                },
                detail_status="pending",
            )
        )
        db.commit()

        summary = await generic_source_crawl_flow.fn(
            source_site="recruit_hk",
            crawl_phase="detail",
            crawl_job_id=str(crawl_id),
            session_factory=factory,
            sync_meilisearch=False,
            connector=recruit,
            client_factory=lambda: _mock_client(lambda _req: httpx.Response(status_code, text="Gone")),
            enable_pacing=False,
        )
        assert summary["jobs_failed"] == 0
        db.expire_all()
        listing_row = db.query(CrawlJobListing).one()
        assert listing_row.detail_status == "terminal_unavailable"
    finally:
        db.close()
        engine.dispose()


def test_wellfound_and_recruit_detail_block_redirect_and_empty_description_guards() -> None:
    large_datadome = (
        "<html><head><title>Wellfound</title></head><body>"
        "<script src='https://geo.captcha-delivery.com/captcha/'></script>"
        + ("x" * 18_000)
        + "</body></html>"
    )
    with pytest.raises(SourceBlockedError):
        parse_wellfound_listing_html(large_datadome, page=1)
    with pytest.raises(SourceBlockedError):
        parse_wellfound_detail_html(
            large_datadome,
            source_url="https://wellfound.com/jobs/4688482-ai",
            fallback_card={"source_job_id": "4688482", "title": "AI Engineer"},
        )
    with pytest.raises(SourceBlockedError):
        parse_recruit_hk_detail_html(
            large_datadome,
            source_url="https://www.recruit.com.hk/job-detail/co/ai/L123",
            fallback_card={"source_job_id": "L123", "title": "AI Engineer"},
        )

    # Off-job redirect (e.g. /jobs/4688482 -> /login or /404) must fail before HTML fallback
    with pytest.raises(ValueError, match="redirected away"):
        parse_wellfound_detail_html(
            "<html><body><h1>Log in to Wellfound</h1></body></html>",
            source_url="https://wellfound.com/login",
            fallback_card={
                "source_job_id": "4688482",
                "source_url": "https://wellfound.com/jobs/4688482-ai",
                "title": "AI Engineer",
            },
        )
    with pytest.raises(ValueError, match="redirected away"):
        parse_recruit_hk_detail_html(
            "<html><body><h1>Error</h1></body></html>",
            source_url="https://www.recruit.com.hk/error.aspx",
            fallback_card={
                "source_job_id": "L123",
                "source_url": "https://www.recruit.com.hk/job-detail/co/ai/L123",
                "title": "AI Engineer",
            },
        )

    # Soft-404 <main> must not be harvested as a valid job description
    soft_404_wf = (
        "<html><body><main><h1>404 - Page Not Found</h1>"
        "<p>This job is no longer available. Browse other startup roles in Hong Kong today.</p>"
        "</main></body></html>"
    )
    with pytest.raises(ValueError, match="unavailable or expired"):
        parse_wellfound_detail_html(
            soft_404_wf,
            source_url="https://wellfound.com/jobs/4688482-ai",
            fallback_card={"source_job_id": "4688482", "title": "AI Engineer"},
        )

    soft_404_recruit = (
        "<html><body><main><h2>This job advertisement has expired</h2>"
        "<p>Sorry, this job advertisement has expired or been removed by the employer.</p>"
        "</main></body></html>"
    )
    with pytest.raises(ValueError, match="unavailable or expired"):
        parse_recruit_hk_detail_html(
            soft_404_recruit,
            source_url="https://www.recruit.com.hk/job-detail/co/ai/L123",
            fallback_card={"source_job_id": "L123", "title": "AI Engineer"},
        )

    # Empty JSON-LD description with no fallback description must raise ValueError
    empty_ld = '<script type="application/ld+json">{"@type":"JobPosting","title":"AI","description":""}</script>'
    with pytest.raises(ValueError, match="empty description"):
        parse_wellfound_detail_html(
            empty_ld,
            source_url="https://wellfound.com/jobs/4688482-ai",
            fallback_card={"source_job_id": "4688482", "title": "AI"},
        )
    with pytest.raises(ValueError, match="empty description"):
        parse_recruit_hk_detail_html(
            empty_ld,
            source_url="https://www.recruit.com.hk/job-detail/co/ai/L123",
            fallback_card={"source_job_id": "L123", "title": "AI"},
        )


async def test_indeed_and_glassdoor_empty_description_blocked_rows_pagination_and_url_fallback() -> None:
    indeed = IndeedHKConnector()
    glassdoor = GlassdoorHKConnector()

    # Empty description sets has_full_detail=False and refuses feed hydration; missing job_url uses base_job_url
    empty_desc_rows: list[Mapping[str, Any]] = [
        {"id": "in-no-desc-1", "title": "Backend Engineer", "company": "Co A", "description": math.nan},
    ]
    indeed_cards = indeed.parse_jobspy_rows(empty_desc_rows)
    assert len(indeed_cards) == 1
    assert indeed_cards[0].source_url == "https://hk.indeed.com/viewjob?jk=no-desc-1"
    assert indeed_cards[0].has_full_detail is False
    assert indeed.hydrate_detail_from_listing(indeed_cards[0].to_listing_payload()) is None

    gd_cards = glassdoor.parse_jobspy_rows(
        [{"id": "gd-999", "title": "Quant", "company": "Fund B", "description": ""}]
    )
    assert gd_cards[0].source_url == "https://www.glassdoor.com.hk/job-listing/j?jl=999"
    assert gd_cards[0].has_full_detail is False
    assert glassdoor.hydrate_detail_from_listing(gd_cards[0].to_listing_payload()) is None

    # Blocked challenge text in JobSpy row or payload raises SourceBlockedError
    with pytest.raises(SourceBlockedError):
        indeed.parse_jobspy_rows(
            [{"id": "in-1", "title": "Just a moment...", "description": "Verify you are human"}]
        )
    with pytest.raises(SourceBlockedError):
        glassdoor.hydrate_detail_from_listing(
            {"source_job_id": "gd-1", "title": "Role", "description": "Attention Required! | Cloudflare"}
        )

    # Indeed pagination has_more=True on full page (25 rows), False on empty, RuntimeError masks proxy secrets
    full_page = [
        {
            "id": f"in-{idx}",
            "title": f"Engineer {idx}",
            "company": "HK Tech",
            "job_url": f"https://hk.indeed.com/viewjob?jk={idx}",
            "description": "Build distributed systems.",
        }
        for idx in range(25)
    ]
    full_indeed = IndeedHKConnector(scrape_fn=lambda **_kw: full_page)
    async with _mock_client(lambda _r: httpx.Response(200)) as client:
        page1 = await full_indeed.fetch_listing_page(client, {"native_id": "all_hk"}, page=1)
        assert len(page1.cards) == 25
        assert page1.has_more is True
        assert page1.next_page == 2

    blocked_indeed = IndeedHKConnector(
        scrape_fn=lambda **_kw: (_ for _ in ()).throw(RuntimeError("HTTP 429 rate limited"))
    )
    secret_fail_indeed = IndeedHKConnector(
        scrape_fn=lambda **_kw: (_ for _ in ()).throw(
            RuntimeError("Connection failed via http://user:secretpass@proxy.internal:8080")
        )
    )
    unusable_indeed = IndeedHKConnector(scrape_fn=lambda **_kw: [{"title": None}])
    async with _mock_client(lambda _r: httpx.Response(200)) as client:
        with pytest.raises(SourceBlockedError):
            await blocked_indeed.fetch_listing_page(client, {"native_id": "all_hk"}, page=1)
        with pytest.raises(RuntimeError) as secret_exc:
            await secret_fail_indeed.fetch_listing_page(client, {"native_id": "all_hk"}, page=1)
        assert "secretpass" not in str(secret_exc.value)
        with pytest.raises(ValueError, match="no usable postings"):
            await unusable_indeed.fetch_listing_page(client, {"native_id": "all_hk"}, page=1)


@pytest.mark.asyncio
async def test_jobspy_normalizes_requests_transport_errors_and_redacts_proxy_credentials():
    import requests
    from app.sources.connectors.boards.indeed_hk import IndeedHKConnector

    for raw_exc, expected_cls in (
        (
            requests.exceptions.ReadTimeout("timed out via http://user:secret@10.0.0.1:8080"),
            httpx.ReadTimeout,
        ),
        (
            requests.exceptions.ProxyError("proxy http://user:secret@10.0.0.1:8080 refused"),
            httpx.ProxyError,
        ),
        (
            requests.exceptions.ConnectionError("reset by http://user:secret@10.0.0.1:8080"),
            httpx.ConnectError,
        ),
    ):

        def failing_scrape(exc: Exception = raw_exc, **_kwargs: Any) -> list[dict[str, Any]]:
            raise exc

        connector = IndeedHKConnector(scrape_fn=failing_scrape)
        async with httpx.AsyncClient() as client:
            with pytest.raises(expected_cls) as exc_info:
                await connector.fetch_listing_page(client, {"native_id": "it_tech"}, page=1)
        assert "secret" not in str(exc_info.value)
        assert "10.0.0.1" not in str(exc_info.value)


def test_board_connectors_preserve_classification_paths_employment_labels_and_partial_resilience() -> None:
    import json

    # 1. cpjobs: multi-badge Source Employment Label order + occupationalCategory path
    cp_html = """<!doctype html><html><body>
      <a href="/hk/en/job/python-lead-9911">
        <h3>Python Lead</h3>
        <p>Alpha Tech</p><p>Central</p>
        <span>Information Technology</span>
        <span>Full-time</span>
        <span>Contract</span>
      </a>
    </body></html>"""
    cp_page = parse_cpjobs_listing_html(
        cp_html,
        page=1,
        classification_id="cpjobs:it",
        classification_name="Information Technology",
    )
    assert cp_page.cards[0].employment_type == "Full-time, Contract"
    cp_detail = parse_cpjobs_detail_html(
        """<script type="application/ld+json">{
            "@type":"JobPosting","title":"Python Lead",
            "url":"https://www.cpjobs.com/hk/en/job/python-lead-9911",
            "occupationalCategory":"Software Engineering",
            "description":"<p>Own Python systems.</p>"
        }</script>""",
        source_url=cp_page.cards[0].source_url,
        fallback_card=cp_page.cards[0].to_listing_payload(),
    )
    cp_canonical = build_generic_canonical_job("cpjobs", cp_detail.to_parsed_job())
    cp_ev = cp_canonical.source_attribute_evidence or {}
    assert [e["raw_label"] for e in cp_ev["employment_labels"]] == ["Full-time", "Contract"]
    assert [n["label"] for p in cp_ev["classification_paths"] for n in p["nodes"]] == [
        "Information Technology",
        "Software Engineering",
    ]
    assert all(p["source_declared_primary"] is False for p in cp_ev["classification_paths"])

    # 2. efinancialcareers: list employmentType isn't stringified + sectors retained as paths
    efc_page = parse_efinancialcareers_search_payload(
        {
            "data": [
                {
                    "jobId": "24999999",
                    "detailsPageUrl": "/jobs-HK-Role.id24999999",
                    "title": "Quant Engineer",
                    "employmentType": ["FULL_TIME", "PERMANENT"],
                    "positionType": "Contract",
                    "sectors": ["INFORMATION_TECHNOLOGY/FINTECH", "BANKING/QUANT"],
                }
            ],
            "meta": {"currentPage": 1, "pageCount": 1},
        },
        classification_id="efinancialcareers:it",
        classification_name="IT",
    )
    assert efc_page.cards[0].employment_type == "FULL_TIME, PERMANENT, Contract"
    efc_detail = parse_efinancialcareers_detail_html(
        "<html><body><h1>Quant Engineer</h1><div class='job-description'>C++ systems.</div></body></html>",
        source_url=efc_page.cards[0].source_url,
        fallback_card=efc_page.cards[0].to_listing_payload(),
    )
    efc_ev = build_generic_canonical_job("efinancialcareers", efc_detail.to_parsed_job()).source_attribute_evidence or {}
    assert [e["raw_label"] for e in efc_ev["employment_labels"]] == ["FULL_TIME", "PERMANENT", "Contract"]
    assert len(efc_ev["classification_paths"]) == 3

    # 3. jump_mingpao: Functions + Types parsed & malformed JSON-LD/HTML items don't abort valid cards
    jump_listing = parse_jump_mingpao_listing_html(
        """<html><body>
          <script type="application/ld+json">[
            {"@type":"JobPosting","title":"","url":"https://jump.mingpao.com/job/detail/Jobs/j-bad"},
            {"@type":"JobPosting","title":"Valid LD","url":"https://jump.mingpao.com/job/detail/Jobs/j-101","baseSalary":{"@type":"MonetaryAmount","value":{"minValue":"NaN"}},"description":"Good role."}
          ]</script>
          <div class="job-item"><span>Malformed card missing anchor</span></div>
          <div class="job-item"><a href="/job/detail/Jobs/j-102">Backup HTML Role</a></div>
        </body></html>""",
        classification_id="jump_mingpao:it",
        classification_name="IT",
    )
    assert [c.source_job_id for c in jump_listing.cards] == ["j-101", "j-102"]

    jump_detail = parse_jump_mingpao_detail_html(
        """<html><body>
          <div class="margin1em0"><h1 class="cn_wrap">Acme Co</h1><div class="color_position"><h1>Analyst</h1></div></div>
          <div class="col-xs-9 txt_12px">Post Date: 2026-12-10 Functions: IT / Software, Engineering Types: Full-time, Permanent Location: Central</div>
          <div class="job-description">Analyze data pipelines.</div>
        </body></html>""",
        source_url="https://jump.mingpao.com/job/detail/Jobs/j-102",
        fallback_card={"source_job_id": "j-102", "title": "Analyst", "source_classification_id": "jump_mingpao:all", "source_classification_name": "All"},
    )
    jump_ev = build_generic_canonical_job("jump_mingpao", jump_detail.to_parsed_job()).source_attribute_evidence or {}
    assert [e["raw_label"] for e in jump_ev["employment_labels"]] == ["Full-time", "Permanent"]
    assert [n["label"] for p in jump_ev["classification_paths"] for n in p["nodes"]] == [
        "All",
        "IT / Software",
        "Engineering",
    ]

    # 4. moovup: non-numeric salary doesn't crash + raw "fulltime" + job_types paths preserved
    mv_page = parse_moovup_search_payload(
        {
            "data": {
                "job_search": {
                    "total": 2,
                    "result": [
                        {"_id": "mv-bad-sal", "job_name": "Barista", "from_monthly_rate": "Negotiable", "employment": "fulltime"},
                        {"_id": "mv-good", "job_name": "Chef", "from_monthly_rate": 22000, "employment": "parttime"},
                    ],
                }
            }
        },
        classification_id="moovup:all",
        classification_name="All",
    )
    assert [c.source_job_id for c in mv_page.cards] == ["mv-bad-sal", "mv-good"]
    assert mv_page.cards[0].salary_range is None
    mv_detail = parse_moovup_detail_payload(
        {
            "data": {
                "get_jobs": [
                    {
                        "_id": "mv-bad-sal",
                        "job_name": "Barista",
                        "job_description": "<p>Make coffee.</p>",
                        "employment": "fulltime",
                        "job_types": [{"short_code": "fb_barista", "name": "Barista", "category": "F&B"}],
                    }
                ]
            }
        },
        fallback_card=mv_page.cards[0].to_listing_payload(),
    )
    mv_ev = build_generic_canonical_job("moovup", mv_detail.to_parsed_job()).source_attribute_evidence or {}
    assert mv_ev["employment_labels"][0]["raw_label"] == "fulltime"
    assert mv_ev["employment_labels"][0]["mapped_type_code"] == "full_time"
    assert [n["native_id"] for p in mv_ev["classification_paths"] for n in p["nodes"]] == ["all", "fb_barista"]

    # 5. wantedly: detail Apollo hiringTypes + occupationName preserved even on direct detail crawl
    w_next = {
        "props": {
            "pageProps": {
                "__apollo": {
                    "graphqlGatewayInitialState": {
                        "JobPost:555": {
                            "id": "555",
                            "title": "Backend Engineer",
                            "occupationName": "Engineering",
                            "hiringTypes": [{"key": "mid_career"}, {"key": "freelance"}],
                            "detailDescription": {"plainBody": "Build scalable services."},
                        }
                    }
                }
            }
        }
    }
    w_detail = parse_wantedly_detail_html(
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(w_next)}</script>',
        source_url="https://www.wantedly.com/projects/555",
        fallback_card={"source_job_id": "555", "source_classification_id": "wantedly:all_hk", "source_classification_name": "All"},
    )
    w_ev = build_generic_canonical_job("wantedly", w_detail.to_parsed_job()).source_attribute_evidence or {}
    assert [e["raw_label"] for e in w_ev["employment_labels"]] == ["mid_career", "freelance"]
    assert [n["label"] for p in w_ev["classification_paths"] for n in p["nodes"]] == ["All", "Engineering"]
