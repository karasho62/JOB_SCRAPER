"""Offline unit tests for Stage 9 Slice D — Expanded 5 HK Recruitment Agency connectors."""

from __future__ import annotations

import json
from typing import Any, cast
from urllib.parse import parse_qs

import httpx
import pytest

from app.source_classifications.adapters.generic import GenericSourceClassificationAdapter
from app.sources.connectors import get_connector
from app.sources.connectors.agencies.adecco_hk import AdeccoHKConnector
from app.sources.connectors.agencies.ambition_hk import AmbitionHKConnector
from app.sources.connectors.agencies.links_international import LinksInternationalConnector
from app.sources.connectors.agencies.morgan_mckinley import MorganMcKinleyHKConnector
from app.sources.connectors.agencies.morgan_philips import MorganPhilipsHKConnector
from app.sources.connectors.base import SourceBlockedError
from app.sources.contracts import build_generic_canonical_job, build_generic_company_data

EXPECTED_AGENCIES: list[tuple[str, type, str]] = [
    ("adecco_hk", AdeccoHKConnector, "Adecco"),
    ("ambition_hk", AmbitionHKConnector, "Ambition"),
    ("morgan_mckinley", MorganMcKinleyHKConnector, "Morgan McKinley"),
    ("morgan_philips", MorganPhilipsHKConnector, "Morgan Philips"),
    ("links_international", LinksInternationalConnector, "Links International"),
]


def _make_async_client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def _assert_adr0012_detail(
    *,
    source_site: str,
    canonical_brand: str,
    detail: Any,
    expected_sector: str | None = None,
) -> None:
    assert detail.company_name == canonical_brand
    assert detail.source_industry_label is None
    assert "source_industry_label" not in detail.raw_data
    assert detail.raw_data["agency_brand"] == canonical_brand
    assert detail.raw_data["agency_source"] == source_site
    assert detail.raw_data["source_company_id"] == "agency"
    if expected_sector:
        assert detail.source_classification_name == expected_sector
        assert detail.raw_data.get("agency_sector") == expected_sector

    canonical_job = build_generic_canonical_job(source_site, detail.to_parsed_job())
    assert canonical_job.company_name == canonical_brand
    company_data = build_generic_company_data(canonical_job)
    assert company_data["name"] == canonical_brand
    assert company_data["source_company_id"] == "agency"
    assert company_data["industry"] is None


# ---------------------------------------------------------------------------
# Registry & Classification Adapter Discovery
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("source_site,cls,brand", EXPECTED_AGENCIES)
def test_registry_and_adapter_discovery(
    source_site: str,
    cls: type,
    brand: str,
) -> None:
    connector = get_connector(source_site)
    assert isinstance(connector, cls)
    assert connector.source_site == source_site
    assert cast(Any, connector).resolved_agency_name() == brand

    cats = connector.categories()
    assert len(cats) >= 8
    assert all(cat.native_id and cat.label for cat in cats)

    adapter = GenericSourceClassificationAdapter(source_site)
    catalog = adapter.discover()
    assert catalog.source_site == source_site
    assert len(catalog.nodes) == len(cats)
    assert catalog.nodes[0].classification_id == f"{source_site}:{cats[0].native_id}"


# ---------------------------------------------------------------------------
# 1. Adecco HK
# ---------------------------------------------------------------------------


async def test_adecco_hk_listing_pagination_and_detail() -> None:
    seen_requests: list[tuple[str, str, dict[str, Any] | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body_json = json.loads(request.content.decode("utf-8")) if request.content else None
        seen_requests.append((request.method, str(request.url), body_json))

        if request.url.path == "/api/data/jobs/summarized":
            assert body_json is not None
            offset = int(body_json["range"])
            if offset == 0:
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "jobId": "JN-122026-218333",
                                "jobTitle": "AI Product Manager",
                                "cisJobId": "cis-001",
                                "contractTypeTitle": "Permanent",
                                "employmentTypeTitle": "Full Time",
                                "minsalary": 55000,
                                "maxsalary": 75000,
                                "salaryCurrency": "HKD",
                                "salaryTimeScaleID": "PERMONTH",
                                "jobLocation": "Hong Kong, Central",
                                "postedDate": "2026-12-03T07:27:33Z",
                                "isRemote": True,
                                "jobSubCategoryId": "ADCAPACCAT014",
                                "jobSubCategoryTitle": "IT",
                                "externalReference": "JN-122026-218333",
                                "recruiterName": "Eve Tang",
                                "jobDescriptionUrl": (
                                    "https://www.adecco.com/en-hk/jobs/"
                                    "ai-product-manager-hong-kong/jn-122026-218333"
                                ),
                            }
                        ],
                        "pagination": {"nextRange": 10, "total": 15},
                    },
                )
            return httpx.Response(
                200,
                json={
                    "jobs": [
                        {
                            "jobId": "JN-122026-218400",
                            "jobTitle": "Cloud Architect",
                            "contractTypeTitle": "Contract",
                            "employmentTypeTitle": "Full Time",
                            "minsalary": 0,
                            "maxsalary": 0,
                            "cityName": "Wanchai",
                            "stateName": "Hong Kong Island",
                            "postedDate": "2026-12-04T09:00:00Z",
                            "isRemote": False,
                            "jobSubCategoryId": "ADCAPACCAT014",
                            "jobSubCategoryTitle": "IT",
                            "externalReference": "JN-122026-218400",
                            "recruiterName": "Isabella Kuan",
                            "jobDescriptionUrl": (
                                "/en-hk/jobs/cloud-architect/jn-122026-218400"
                            ),
                        }
                    ],
                    "pagination": {"nextRange": 20, "total": 11},
                },
            )

        if "/api/data/jobs/job-description-details/JN-122026-218333/" in request.url.path:
            return httpx.Response(
                200,
                json={
                    "jobId": "JN-122026-218333",
                    "jobName": "AI Product Manager",
                    "location": "Wanchai, Wan Chai District",
                    "contractTypeTitle": "Permanent",
                    "employmentTypeTitle": "Full Time",
                    "minsalary": 60000,
                    "maxsalary": 80000,
                    "salaryCurrency": "HKD",
                    "salaryTimeScaleID": "PERMONTH",
                    "jobSubCategoryID": "ADCAPACCAT014",
                    "jobSubCategoryTitle": "IT",
                    "industryTypeTitle": "Financial Services Client Sector",
                    "companyName": "Confidential Client Bank",
                    "externalReference": "JN-122026-218333",
                    "recruiterName": "Eve Tang",
                    "recruiterEmail": "eve.tang@adecco.com",
                    "postedDate": "2026-12-03T07:27:33Z",
                    "isRemote": True,
                    "jobDescription": "<p>Lead AI roadmap for HK enterprise platform.</p><ul><li>Own delivery</li></ul>",
                    "jobDescriptionUrl": (
                        "https://www.adecco.com/en-hk/jobs/"
                        "ai-product-manager-hong-kong/jn-122026-218333"
                    ),
                },
            )
        return httpx.Response(404)

    connector = AdeccoHKConnector()
    target = {"native_id": "ADCAPACCAT014", "classification_name": "IT"}

    async with _make_async_client(handler) as client:
        page1 = await connector.fetch_listing_page(client, target, page=1)
        assert len(page1.cards) == 1
        assert page1.has_more is True
        assert page1.next_page == 2
        assert page1.total_count == 15

        card = page1.cards[0]
        assert card.source_job_id == "JN-122026-218333"
        assert card.company_name == "Adecco"
        assert card.source_industry_label is None
        assert card.source_classification_id == "adecco_hk:ADCAPACCAT014"
        assert card.source_classification_name == "IT"
        assert card.salary_range == "HKD 55,000 - 75,000 per month"
        assert card.employment_type == "Permanent, Full Time"
        assert card.work_arrangement == "Remote"
        assert card.raw_data["job_ref"] == "JN-122026-218333"
        assert card.raw_data["consultant_name"] == "Eve Tang"
        assert card.raw_data["agency_sector"] == "IT"

        page2 = await connector.fetch_listing_page(client, target, page=2)
        assert len(page2.cards) == 1
        assert page2.has_more is False
        assert page2.next_page is None
        assert page2.cards[0].location == "Wanchai, Hong Kong Island"
        assert page2.cards[0].salary_range is None

        detail = await connector.fetch_job_detail(client, card.to_listing_payload())
        assert detail.title == "AI Product Manager"
        assert "Lead AI roadmap for HK enterprise platform." in (detail.description or "")
        assert detail.salary_range == "HKD 60,000 - 80,000 per month"
        assert detail.raw_data["job_ref"] == "JN-122026-218333"
        assert detail.raw_data["consultant_name"] == "Eve Tang"
        assert detail.raw_data["consultant_email"] == "eve.tang@adecco.com"
        _assert_adr0012_detail(
            source_site="adecco_hk",
            canonical_brand="Adecco",
            detail=detail,
            expected_sector="IT",
        )

    assert seen_requests[0][2] is not None
    assert seen_requests[1][2] is not None
    assert seen_requests[0][2]["queryString"] == "&fq=JobCategoryId:ADCAPACCAT014"
    assert seen_requests[0][2]["range"] == 0
    assert seen_requests[1][2]["range"] == 10


# ---------------------------------------------------------------------------
# 2. Ambition HK
# ---------------------------------------------------------------------------


async def test_ambition_hk_listing_pagination_and_detail() -> None:
    listing_html_p1 = """
    <html><body>
      <div class="col-sm-12 main-result-info-panel">
        <div class="job-details">
          <div class="job-title">
            <a href="/job/ai-project-manager-6104373">AI Project Manager</a>
          </div>
          <ul class="job-info">
            <li class="results-job-location">Hong Kong</li>
            <li class="results-salary">HK$40000 - HK$65000 per month</li>
            <li class="results-posted-at">Posted about 12 hours ago</li>
          </ul>
          <p class="job-description">Lead GenAI and data analytics tools across trading desks.</p>
        </div>
      </div>
      <nav class="pagination">
        <a rel="next" href="/jobs/ambtech?page=2">Next</a>
      </nav>
    </body></html>
    """
    listing_html_p2 = """
    <html><body>
      <div class="job-details">
        <div class="job-title">
          <a href="/job/senior-python-engineer-6104999">Senior Python Engineer</a>
        </div>
        <ul class="job-info">
          <li class="results-job-location">Kowloon</li>
        </ul>
      </div>
    </body></html>
    """
    detail_html = """
    <html><body>
      <h1 class="job-title h1">AI Project Manager</h1>
      <div class="job-details">
        <dl>
          <dd class="flex-item date-posted"><span class="date-posted">Posted </span>01 December 2026</dd>
          <dd class="flex-item job-salary"><span>Salary</span>HK$40000 - HK$65000 per month</dd>
          <dd class="flex-item job-location"><span>Location</span>Hong Kong</dd>
          <dd class="flex-item job-type"><span>Job type</span><a href="/jobs/contract">Contract</a></dd>
          <dd class="flex-item discipline"><span>Discipline</span><a href="/jobs/ambtech">AmbTech</a></dd>
          <dd class="flex-item job-ref"><span>Reference</span>561300_1796096701</dd>
        </dl>
      </div>
      <div class="job-description">
        <p>Lead the delivery of GenAI and data analytics tools across trading desks.</p>
        <ul><li>Own lifecycle delivery</li></ul>
      </div>
      <div class="consultant consultant__card">
        <div class="consultant--info">
          <a class="item cons-name" href="/consultants/darren-hui"><h5>Darren Hui</h5></a>
          <ul class="consultant--links">
            <li><a href="mailto:?subject=Share">Share</a></li>
            <li><a href="mailto:darren.hui@ambtech.com">Email</a></li>
          </ul>
        </div>
      </div>
    </body></html>
    """

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/jobs/ambtech":
            if request.url.params.get("page") == "2":
                return httpx.Response(200, text=listing_html_p2)
            return httpx.Response(200, text=listing_html_p1)
        if request.url.path == "/job/ai-project-manager-6104373":
            return httpx.Response(200, text=detail_html)
        return httpx.Response(404)

    connector = AmbitionHKConnector()
    target = {
        "native_id": "ambtech",
        "classification_name": "AmbTech",
        "url_path": "/jobs/ambtech",
    }

    async with _make_async_client(handler) as client:
        page1 = await connector.fetch_listing_page(client, target, page=1)
        assert len(page1.cards) == 1
        assert page1.has_more is True
        assert page1.next_page == 2
        card = page1.cards[0]
        assert card.source_job_id == "6104373"
        assert card.source_url == "https://www.ambition.com.hk/job/ai-project-manager-6104373"
        assert card.company_name == "Ambition"
        assert card.source_industry_label is None
        assert card.source_classification_id == "ambition_hk:ambtech"
        assert card.posted_date == "about 12 hours ago"

        page2 = await connector.fetch_listing_page(client, target, page=2)
        assert len(page2.cards) == 1
        assert page2.has_more is False
        assert page2.cards[0].source_job_id == "6104999"

        detail = await connector.fetch_job_detail(client, card.to_listing_payload())
        assert detail.title == "AI Project Manager"
        assert detail.posted_date == "01 December 2026"
        assert detail.employment_type == "Contract"
        assert detail.salary_range == "HK$40000 - HK$65000 per month"
        assert "Own lifecycle delivery" in (detail.description or "")
        assert detail.raw_data["job_ref"] == "561300_1796096701"
        assert detail.raw_data["consultant_name"] == "Darren Hui"
        assert detail.raw_data["consultant_email"] == "darren.hui@ambtech.com"
        _assert_adr0012_detail(
            source_site="ambition_hk",
            canonical_brand="Ambition",
            detail=detail,
            expected_sector="AmbTech",
        )


async def test_ambition_hk_raises_source_blocked_on_aws_waf_202() -> None:
    aws_waf_html = (
        "<!DOCTYPE html><html><head><title></title>"
        '<script src="https://token.awswaf.com/challenge.js"></script></head>'
        '<body><div id="challenge-container"></div></body></html>'
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            202,
            text=aws_waf_html,
            headers={"x-amzn-waf-action": "challenge"},
        )

    connector = AmbitionHKConnector()
    async with _make_async_client(handler) as client:
        with pytest.raises(SourceBlockedError) as exc_info:
            await connector.fetch_listing_page(client, {"native_id": "all"}, page=1)
        assert exc_info.value.source_site == "ambition_hk"
        assert exc_info.value.classification == "waf_challenge"
        assert exc_info.value.http_status == 202


# ---------------------------------------------------------------------------
# 3. Morgan McKinley HK
# ---------------------------------------------------------------------------


def _wrap_rsc_chunk(payload: str) -> str:
    return f"<script>self.__next_f.push([1,{json.dumps(payload)}])</script>"


async def test_morgan_mckinley_hk_rsc_listing_and_detail() -> None:
    jobs_payload = json.dumps(
        {
            "jobsData": {
                "numFound": 35,
                "start": 0,
                "docs": [
                    {
                        "ss_job_type": "Contract",
                        "bs_field_hide_salary": False,
                        "ss_field_jobref": "JN -092025-1988210",
                        "ss_job_salary": "HK$71k -80k pm",
                        "its_nid": 1106637,
                        "ss_consultant_email": "ikwan@morganmckinley.com",
                        "ds_created": "2026-12-02T06:06:54Z",
                        "id": "5vouam-jobs_index-entity:node/1106637:en",
                        "ss_job_description": "$1e",
                        "ss_title": "IT Project Manager",
                        "ss_job_city": "Hong Kong Island",
                    }
                ],
            }
        }
    )
    listing_html = (
        "<html><body>"
        + _wrap_rsc_chunk("1e:T52,<p><strong>Key Responsibilities:</strong> Lead application projects.</p>")
        + _wrap_rsc_chunk(f'19:["$","$L1d",null,{jobs_payload}]')
        + "</body></html>"
    )
    detail_rsc = json.dumps(
        {
            "ss_consultant_full_name": "Ivy Kwan",
            "ss_consultant_email": "ikwan@morganmckinley.com",
            "ss_consultant_job_title": "Operations Director",
            "ss_field_jobref": "JN -092025-1988210",
            "sm_job_category_parent": ["Technology"],
            "sm_job_category_list": ["Technology", "Technology > Project Management"],
            "ss_job_salary": "HK$71k -80k pm",
            "ss_job_city": "Hong Kong Island",
            "ss_job_type": "Contract",
        }
    )
    detail_ld = json.dumps(
        {
            "@context": "http://schema.org/",
            "@type": "JobPosting",
            "title": "IT Project Manager",
            "description": "<p>Lead application projects end-to-end across HK banking teams.</p>",
            "datePosted": "2026-12-02T06:06:54Z",
            "employmentType": "CONTRACTOR",
            "hiringOrganization": {"@type": "Organization", "name": "Some Client Bank"},
            "industry": "Banking Client Industry",
        }
    )
    detail_html = (
        f'<html><head><script type="application/ld+json">{detail_ld}</script></head>'
        f"<body>{_wrap_rsc_chunk(detail_rsc)}</body></html>"
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/hk/jobs/discipline/technology-jobs":
            return httpx.Response(200, text=listing_html)
        if request.url.path == "/hk/jobs/hong-kong-island/it-project-manager/1106637":
            return httpx.Response(200, text=detail_html)
        return httpx.Response(404)

    connector = MorganMcKinleyHKConnector()
    target = {
        "native_id": "technology-jobs",
        "classification_name": "Technology",
        "url_path": "/hk/jobs/discipline/technology-jobs",
    }

    async with _make_async_client(handler) as client:
        page1 = await connector.fetch_listing_page(client, target, page=1)
        assert len(page1.cards) == 1
        assert page1.has_more is True
        assert page1.next_page == 2
        assert page1.total_count == 35

        card = page1.cards[0]
        assert card.source_job_id == "1106637"
        assert (
            card.source_url
            == "https://www.morganmckinley.com/hk/jobs/hong-kong-island/it-project-manager/1106637"
        )
        assert card.company_name == "Morgan McKinley"
        assert card.source_industry_label is None
        assert card.salary_range == "HK$71k -80k pm"
        assert card.employment_type == "Contract"
        assert "Lead application projects." in (card.description or "")
        assert card.raw_data["job_ref"] == "JN -092025-1988210"
        assert card.raw_data["consultant_email"] == "ikwan@morganmckinley.com"

        detail = await connector.fetch_job_detail(client, card.to_listing_payload())
        assert detail.title == "IT Project Manager"
        assert "end-to-end across HK banking teams" in (detail.description or "")
        assert detail.raw_data["consultant_name"] == "Ivy Kwan"
        assert detail.raw_data["consultant_email"] == "ikwan@morganmckinley.com"
        assert detail.raw_data["job_ref"] == "JN -092025-1988210"
        assert detail.source_classification_id == "morgan_mckinley:technology-jobs"
        _assert_adr0012_detail(
            source_site="morgan_mckinley",
            canonical_brand="Morgan McKinley",
            detail=detail,
            expected_sector="Technology",
        )


# ---------------------------------------------------------------------------
# 4. Morgan Philips HK (official successor to Hudson HK)
# ---------------------------------------------------------------------------


async def test_morgan_philips_hk_listing_pagination_and_detail() -> None:
    listing_html_p1 = """
    <html><body>
      <div class="orderBy"><h1>16 Sales &amp; Marketing jobs in Hong Kong</h1></div>
      <div class="joblistWrapper">
        <div class="row jobTitle">
          <h2><a href="/en-hk/product-manager-hong-kong-155254/">Product Manager</a></h2>
        </div>
        <div class="row jobInfo">
          <span class="bold-grey-data search-location">Hong Kong, Kowloon</span>
          <span class="bold-grey-data search-salary only-desktop">HK$60,000 - 75,000</span>
          <span class="bold-grey-data search-role">Permanent</span>
          <span class="regular-grey-data floatRight">Posted on: 04/12/2026</span>
        </div>
        <div class="row jobDescription">
          <p>JOB HIGHLIGHTS Our client, a leading medical device MNC, seeks a Product Manager.</p>
        </div>
      </div>
      <ul class="pagination">
        <li><a href="/en-hk/?jf=sales-marketing-8800&page=2">2</a></li>
      </ul>
    </body></html>
    """
    detail_ld_job = json.dumps(
        {
            "@context": "https://schema.org/",
            "@type": "JobPosting",
            "title": "Product Manager",
            "description": (
                "&lt;p&gt;Drive &amp;amp; lead portfolio growth.&lt;/p&gt;"
                "&lt;ul&gt;&lt;li&gt;Own HK launches&lt;/li&gt;&lt;/ul&gt;"
            ),
            "datePosted": "2026-12-04",
            "employmentType": "Permanent",
            "hiringOrganization": {"@type": "Organization", "name": "Medical Client Co"},
            "industry": "Pharmaceutical and Healthcare",
            "jobLocation": {
                "@type": "Place",
                "address": {"@type": "PostalAddress", "addressLocality": "Hong Kong"},
            },
        }
    )
    detail_ld_person = json.dumps(
        {
            "@context": "https://schema.org/",
            "@type": "Person",
            "name": "Bella Kong",
            "telephone": "+852 2123 7038",
        }
    )
    detail_html = f"""
    <html><head>
      <script type="application/ld+json">{detail_ld_job}</script>
      <script type="application/ld+json">{detail_ld_person}</script>
    </head><body>
      <div class="job-ad-reference">Reference: GC880945</div>
      <div class="contact-panel">
        Contact<br/>Bella Kong<br/>
        <a href="mailto:bkong@morganphilips.com">Email</a>
      </div>
    </body></html>
    """

    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        if request.url.path == "/en-hk/":
            return httpx.Response(200, text=listing_html_p1)
        if request.url.path == "/en-hk/product-manager-hong-kong-155254/":
            return httpx.Response(200, text=detail_html)
        return httpx.Response(404)

    connector = MorganPhilipsHKConnector()
    target = {"native_id": "sales-marketing-8800", "classification_name": "Sales & Marketing"}

    async with _make_async_client(handler) as client:
        page1 = await connector.fetch_listing_page(client, target, page=1)
        assert len(page1.cards) == 1
        assert page1.has_more is True
        assert page1.next_page == 2
        assert page1.total_count == 16

        card = page1.cards[0]
        assert card.source_job_id == "155254"
        assert (
            card.source_url
            == "https://jobs2.morganphilips.com/en-hk/product-manager-hong-kong-155254/"
        )
        assert card.posted_date == "2026-12-04"
        assert card.salary_range == "HK$60,000 - 75,000"
        assert card.company_name == "Morgan Philips"
        assert card.source_industry_label is None

        detail = await connector.fetch_job_detail(client, card.to_listing_payload())
        assert detail.title == "Product Manager"
        # Ensure double-escaped HTML entities in JSON-LD were cleanly decoded & stripped
        assert "<p>" not in (detail.description or "")
        assert "Drive & lead portfolio growth." in (detail.description or "")
        assert "Own HK launches" in (detail.description or "")
        assert detail.raw_data["job_ref"] == "GC880945"
        assert detail.raw_data["consultant_name"] == "Bella Kong"
        assert detail.raw_data["consultant_email"] == "bkong@morganphilips.com"
        _assert_adr0012_detail(
            source_site="morgan_philips",
            canonical_brand="Morgan Philips",
            detail=detail,
            expected_sector="Sales & Marketing",
        )

    assert "jf=sales-marketing-8800" in seen_urls[0]


# ---------------------------------------------------------------------------
# 5. Links International
# ---------------------------------------------------------------------------


async def test_links_international_csrf_ajax_pagination_and_detail() -> None:
    home_html = (
        '<html><head><meta name="csrf-token" content="csrf-tok-123"/></head>'
        "<body><form></form></body></html>"
    )
    ajax_p1 = {
        "more": True,
        "total": 18,
        "items": [
            {
                "id": 109070,
                "job_title": "HR Business Partner",
                "location": {"location_name": "Hong Kong SAR", "country": "Hong Kong"},
                "job_type": "PERMANENT",
                "employment_type": "FULL_TIME",
                "published_date": "2026-12-02T10:49:28.473Z",
                "salary_from": "600000",
                "salary_to": "780000",
                "formatted_salary_from": "HKD $600,000",
                "formatted_salary_to": "HKD $780,000",
                "salary_type": "ANNUAL",
                "public_description": "<p>Partner with regional leadership on HR strategy.</p>",
            }
        ],
        "html": (
            '<article class="job"><div class="job__title">'
            '<a href="https://jobs.linksinternational.com/job/109070/hr-business-partner">'
            "HR Business Partner</a></div></article>"
        ),
    }
    ajax_p2 = {
        "more": False,
        "total": 18,
        "items": [
            {
                "id": 109071,
                "job_title": "Payroll Specialist",
                "location": {"location_name": "Central, Hong Kong"},
                "job_type": "CONTRACT",
                "employment_type": "FULL_TIME",
                "published_date": "2026-12-01",
                "salary_from": "0.0",
                "salary_to": "0.0",
                "formatted_salary_from": "HKD $0.00",
                "formatted_salary_to": "HKD $0.00",
                "public_description": "<p>Manage HK payroll operations.</p>",
            }
        ],
        "html": "",
    }
    detail_ld = json.dumps(
        {
            "@context": "https://schema.org",
            "@type": "JobPosting",
            "title": "HR Business Partner",
            "description": "<p>Partner with leadership on HK talent and HR operations.</p>",
            "hiringOrganization": {"@type": "Organization", "name": "Confidential Healthcare Co"},
            "industry": "Healthcare",
        }
    )
    detail_html = f"""
    <html><head><script type="application/ld+json">{detail_ld}</script></head>
    <body>
      <section id="job-detail">
        <article class="job">
        <div class="job__meta">
          <table class="table">
            <tr><th id="title">Job title:</th><td>HR Business Partner</td></tr>
            <tr><th id="job_type">Job type:</th><td>Permanent</td></tr>
            <tr><th id="employment_type">Emp type:</th><td>Full-time</td></tr>
            <tr><th id="expertise">Functional Expertise:</th><td>Human Resources</td></tr>
            <tr><th>Salary:</th><td>negotiable</td></tr>
            <tr><th id="location">Location:</th><td>Hong Kong SAR</td></tr>
            <tr><th id="published_date">Job published:</th><td>2026-12-02</td></tr>
            <tr><th id="id">Job ID:</th><td>109070</td></tr>
            <tr><th id="contact_name">Contact name:</th><td>Tiffany Wong</td></tr>
            <tr><th id="phone_number">Phone number:</th><td>+85239150245</td></tr>
            <tr><th id="contact_email">Contact email:</th><td><a href="mailto:tiffany.wong@linksinternational.com">tiffany.wong@linksinternational.com</a></td></tr>
          </table>
        </div>
        <div class="job__description">
          <h3>Job Description</h3>
          <p>Partner with leadership on HK talent and HR operations.</p>
          <ul><li>Drive employee relations</li></ul>
        </div>
        </article>
        <div class="similar-jobs">
          <table class="table">
            <tr><th>Salary:</th><td>SGD $60,000.00</td></tr>
            <tr><th id="id">Job ID:</th><td>999999</td></tr>
          </table>
        </div>
      </section>
    </body></html>
    """

    home_fetches = 0
    post_forms: list[dict[str, list[str]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal home_fetches
        if request.method == "GET" and request.url.path == "/":
            home_fetches += 1
            return httpx.Response(200, text=home_html)
        if request.method == "POST" and request.url.path == "/ajax/search-jobs":
            form = parse_qs(request.content.decode("utf-8"))
            post_forms.append(form)
            assert request.headers.get("X-CSRF-TOKEN") == "csrf-tok-123"
            if form.get("page") == ["2"]:
                return httpx.Response(200, json=ajax_p2)
            return httpx.Response(200, json=ajax_p1)
        if request.url.path == "/job/109070/hr-business-partner":
            return httpx.Response(200, text=detail_html)
        return httpx.Response(404)

    connector = LinksInternationalConnector()
    target = {"native_id": "3155", "classification_name": "Human Resources"}

    async with _make_async_client(handler) as client:
        page1 = await connector.fetch_listing_page(client, target, page=1)
        assert len(page1.cards) == 1
        assert page1.has_more is True
        assert page1.next_page == 2
        assert page1.total_count == 18

        card = page1.cards[0]
        assert card.source_job_id == "109070"
        assert card.source_url == "https://jobs.linksinternational.com/job/109070/hr-business-partner"
        assert card.company_name == "Links International"
        assert card.source_industry_label is None
        assert card.salary_range == "HKD $600,000 - HKD $780,000 per annum"
        assert card.employment_type == "Permanent, Full-time"
        assert card.raw_data["job_ref"] == "109070"

        page2 = await connector.fetch_listing_page(client, target, page=2)
        assert len(page2.cards) == 1
        assert page2.has_more is False
        assert page2.cards[0].salary_range is None
        assert page2.cards[0].source_url == (
            "https://jobs.linksinternational.com/job/109071/payroll-specialist"
        )
        # CSRF token cached per AsyncClient so homepage was fetched only once
        assert home_fetches == 1
        assert post_forms[0]["functional_expertises"] == ["3155"]
        assert post_forms[0]["location"] == ["Hong Kong"]

        detail = await connector.fetch_job_detail(client, card.to_listing_payload())
        assert detail.title == "HR Business Partner"
        assert "Drive employee relations" in (detail.description or "")
        assert not (detail.description or "").startswith("Job Description")
        assert detail.salary_range == "HKD $600,000 - HKD $780,000 per annum"
        assert detail.raw_data["job_ref"] == "109070"
        assert detail.raw_data["consultant_name"] == "Tiffany Wong"
        assert detail.raw_data["consultant_email"] == "tiffany.wong@linksinternational.com"
        _assert_adr0012_detail(
            source_site="links_international",
            canonical_brand="Links International",
            detail=detail,
            expected_sector="Human Resources",
        )


# ---------------------------------------------------------------------------
# WAF / Cloudflare SourceBlockedError across all 5 expanded agencies
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("source_site,cls,_brand", EXPECTED_AGENCIES)
async def test_all_expanded_agencies_raise_source_blocked_on_waf(
    source_site: str,
    cls: type,
    _brand: str,
) -> None:
    def waf_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            403,
            text="<html><head><title>Just a moment...</title></head><body>cf-browser-verification</body></html>",
            headers={"cf-mitigated": "challenge"},
        )

    connector = cls()
    async with _make_async_client(waf_handler) as client:
        with pytest.raises(SourceBlockedError) as exc_info:
            await connector.fetch_listing_page(client, {"native_id": "all"}, page=1)
        assert exc_info.value.source_site == source_site
        assert exc_info.value.classification == "waf_challenge"
        assert exc_info.value.http_status == 403


def test_expanded_agencies_stop_on_repeated_page_one_and_stale_rel_next():
    ambition_html = """<html><body>
      <div class="job-details"><div class="job-title"><a href="/job/role-6104373">Role</a></div></div>
      <nav class="pagination">
        <span class="active">1</span>
        <a rel="next" href="/jobs/ambtech?page=2">Next</a>
      </nav>
    </body></html>"""
    amb_res = AmbitionHKConnector().parse_listing_html(
        ambition_html, page=2, target_native_id="ambtech", target_label="AmbTech"
    )
    assert amb_res.has_more is False

    mp_html = """<html><body>
      <div class="joblistWrapper"><h2><a href="/en-hk/role-155254/">Role</a></h2></div>
      <ul class="pagination">
        <li class="active"><span>1</span></li>
        <li><a href="/en-hk/?jf=it-8801&page=3">3</a></li>
      </ul>
    </body></html>"""
    mp_res = MorganPhilipsHKConnector().parse_listing_html(
        mp_html, page=2, target_native_id="it-8801", target_label="IT"
    )
    assert mp_res.has_more is False

    mm_payload = json.dumps(
        {
            "jobsData": {
                "numFound": 35,
                "start": 0,
                "docs": [{"its_nid": 1106637, "ss_title": "IT PM"}],
            }
        }
    )
    mm_html = "<html><body>" + _wrap_rsc_chunk(f'19:["$","$L1d",null,{mm_payload}]') + "</body></html>"
    mm_res = MorganMcKinleyHKConnector().parse_listing_html(
        mm_html, page=2, target_native_id="technology-jobs", target_label="Technology"
    )
    assert mm_res.cards == []
    assert mm_res.has_more is False


@pytest.mark.parametrize(
    ("connector_cls", "requested_url", "final_url"),
    [
        (
            AmbitionHKConnector,
            "https://www.ambition.com.hk/job/role-a-6104373",
            "https://www.ambition.com.hk/job/role-b-6109999",
        ),
        (
            MorganMcKinleyHKConnector,
            "https://www.morganmckinley.com/hk/jobs/hong-kong/role-a/1106637",
            "https://www.morganmckinley.com/hk/jobs/hong-kong/role-b/2209999",
        ),
        (
            MorganPhilipsHKConnector,
            "https://jobs2.morganphilips.com/en-hk/role-a-155254/",
            "https://jobs2.morganphilips.com/en-hk/role-b-999999/",
        ),
        (
            LinksInternationalConnector,
            "https://jobs.linksinternational.com/job/109070/role-a",
            "https://jobs.linksinternational.com/job/999999/role-b",
        ),
    ],
)
async def test_expanded_agencies_reject_detail_redirect_to_different_job_id(
    connector_cls, requested_url, final_url
):
    html = (
        '<html><head><script type="application/ld+json">'
        '{"@type":"JobPosting","title":"Other Role"}'
        "</script></head><body></body></html>"
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == requested_url:
            return httpx.Response(302, headers={"Location": final_url})
        return httpx.Response(200, text=html)

    connector = connector_cls()
    async with _make_async_client(handler) as client:
        with pytest.raises(ValueError, match="redirected to a different job ID"):
            await connector.fetch_job_detail(
                client,
                {
                    "source_job_id": "1",
                    "source_url": requested_url,
                    "canonical_job_url": requested_url,
                    "title": "Role A",
                },
            )


def test_adecco_offsets_and_window_guard():
    conn = AdeccoHKConnector()
    args = {"target_native_id": "all", "target_label": "All", "page": 2}
    jobs = [{"jobTitle": f"Analyst {i}", "jobId": str(i)} for i in range(11, 22)]
    data = {"jobs": jobs[:10], "pagination": {"offset": 10, "total": 21}}
    result = conn.parse_listing_response(data, **args)
    assert result.observed_page == 2 and result.next_page == 3
    assert [c.source_job_id for c in result.cards] == [str(i) for i in range(11, 21)]
    with pytest.raises(ValueError, match="offset"):
        conn.parse_listing_response({**data, "pagination": {"offset": 0}}, **args)
    with pytest.raises(ValueError, match="window"):
        conn.parse_listing_response({**data, "jobs": jobs}, **args)


@pytest.mark.parametrize("control", [
    'href="#"', 'href="?page=2" aria-disabled="true"', 'href="?page=2" disabled', 'href="?page=1"',
])
def test_ambition_inactive_control_does_not_schedule_a_duplicate(control):
    html = ('<div class="job-details"><div class="job-title"><a href="/job/role-6104373">'
            'Role</a></div></div><nav class="pagination"><span class="active">1</span>'
            f'<a rel="next" {control}>Next</a></nav>')
    result = AmbitionHKConnector().parse_listing_html(
        html, page=1, target_native_id="ambtech", target_label="AmbTech",
    )
    assert result.observed_page == 1 and len(result.cards) == 1 and not result.has_more
    with pytest.raises(ValueError, match="returned page 1"):
        result.require_page("ambition_hk", 2)


def test_morgan_mckinley_rendered_pagination_and_malformed_stream():
    args = {"page": 1, "target_native_id": "all", "target_label": "All"}
    conn = MorganMcKinleyHKConnector()
    body = '19:["$","$L1d",null,{"jobsData":corrupt,"other":{"docs":[]}}]'
    bad = '<script>self.__next_f.push([1,' + json.dumps(body) + '])</script>'
    with pytest.raises(ValueError, match="malformed"):
        conn.parse_listing_html(bad, **args)
    link = '<a href="/hk/jobs/hong-kong/engineer/1234">Engineer</a>'
    result = conn.parse_listing_html(bad + link * 2 + '<a rel="next" href="?page=2">More</a>', **args)
    assert [x.source_job_id for x in result.cards] == ["1234"]
    assert result.next_page == 2


def test_links_preserves_unique_job_and_refuses_false_last_page():
    conn = LinksInternationalConnector()
    args = {"page": 1, "target_native_id": "all", "target_label": "All"}
    jobs = [{"id": 41, "job_title": "Consultant"}] * 2
    data = {"page": 1, "items": jobs, "total": 1, "more": False}
    result = conn.parse_listing_response(data, **args)
    assert len(result.cards) == 1 and not result.has_more
    assert result.cards[0].source_job_id == "41"
    for change in ({"total": 11}, {"more": True}, {"page": 2}, {"items": []}):
        with pytest.raises(ValueError, match="Links"):
            conn.parse_listing_response({**data, **change}, **args)
