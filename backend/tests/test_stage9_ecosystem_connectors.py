"""Unit tests for Stage 9 Slice A: 5 HK Public, Government & Tech Ecosystem connectors."""

from __future__ import annotations

import json
from typing import Any, cast

import httpx
import pytest

from app.source_classifications.adapters.generic import GenericSourceClassificationAdapter
from app.sources.connectors import get_connector
from app.sources.connectors.base import SourceBlockedError, stable_slug_id
from app.sources.connectors.browser_runner import BrowserFetchResult
from app.sources.connectors.ecosystems.cyberport import (
    CyberportConnector,
    parse_cyberport_detail,
    parse_cyberport_listing,
)
from app.sources.connectors.ecosystems.gov_csb import (
    GovCSBConnector,
    build_csb_description,
    parse_csb_feed,
)
from app.sources.connectors.ecosystems.hkstp import (
    HKSTPOpenDataConnector,
    build_hkstp_description,
    decode_hkstp_payload,
    parse_hkstp_feed,
)
from app.sources.connectors.ecosystems.hkstp_careers import (
    HKSTPCareersConnector,
    parse_hkstp_careers_detail,
    parse_hkstp_careers_listing,
)
from app.sources.connectors.ecosystems.jobs_gov_hk import (
    JobsGovHKConnector,
    parse_jobs_gov_hk_detail,
    parse_jobs_gov_hk_listing,
)
from app.sources.contracts import build_generic_canonical_job


# ---------------------------------------------------------------------------
# Fixtures (realistic snapshots of live schemas/DOM — zero network calls)
# ---------------------------------------------------------------------------

HKSTP_OPENDATA_RECORDS: list[dict[str, Any]] = [
    {
        "Job_Position": "Senior Machine Learning Engineer",
        "Job_Ref_No": "HKSTP-AI-2026-01",
        "Company_Name": "SenseCore Robotics Limited",
        "Post_Start_Date": "2026-11-15T09:00:00+00:00",
        "Post_End_Date": "2026-12-31T23:59:59+00:00",
        "Employment_Type": "Full Time, Permanent",
        "Education_Level": "Master Degree",
        "Work_Location": "Hong Kong SAR",
        "Career_Level": "Mid-Senior level",
        "Work_Experience": "5 or less",
        "Job_Industry": "Information Technology",
        "Salary": "HK$45,000 - HK$60,000",
        "Employment_Term": "N/A",
    },
    {
        "Job_Position": "Digital Marketing Assistant",
        "Job_Ref_No": None,
        "Company_Name": "MANGDANG TECHNOLOGY CO.,LIMITED",
        "Post_Start_Date": "2025-12-31T14:32:08+00:00",
        "Post_End_Date": "2026-12-30T23:59:59+00:00",
        "Employment_Type": "Full Time",
        "Education_Level": "Bachelor Degree",
        "Work_Location": "Hong Kong SAR",
        "Career_Level": "Entry level",
        "Work_Experience": "3 or less",
        "Job_Industry": "Internet / Digital / eCommerce",
        "Salary": "Not Available",
        "Employment_Term": "N/A",
    },
    {
        "Job_Position": "Bioinformatics Scientist",
        "Job_Ref_No": "DUP-007",
        "Company_Name": "Genomics BioLab Limited",
        "Post_Start_Date": "2026-10-01T08:00:00+00:00",
        "Post_End_Date": "2026-12-20T23:59:59+00:00",
        "Employment_Type": "Full Time",
        "Education_Level": "Doctoral Degree",
        "Work_Location": "Hong Kong SAR",
        "Career_Level": "Senior level",
        "Work_Experience": "5",
        "Job_Industry": "Biotechnology / Chemicals / Testing / Laboratory",
        "Salary": "Not Available",
        "Employment_Term": "Permanent",
    },
    {
        "Job_Position": "Clinical Research Associate",
        "Job_Ref_No": "DUP-007",
        "Company_Name": "Genomics BioLab Limited",
        "Post_Start_Date": "2026-10-02T08:00:00+00:00",
        "Post_End_Date": "2026-12-20T23:59:59+00:00",
        "Employment_Type": "Full Time",
        "Education_Level": "Bachelor Degree",
        "Work_Location": "Hong Kong SAR",
        "Career_Level": "Entry level",
        "Work_Experience": "2",
        "Job_Industry": "Biotechnology / Chemicals / Testing / Laboratory",
        "Salary": "Not Available",
        "Employment_Term": "N/A",
    },
]

HKSTP_CAREERS_LISTING_HTML = """
<!doctype html>
<html>
<head><title>LATEST JOBS</title></head>
<body>
  <div class="well pagination-well pagination">
    <span class="paginationLabel">Results 1 – 25 of 42</span>
  </div>
  <table id="searchresults">
    <tbody>
      <tr class="data-row">
        <td class="colTitle">
          <span class="jobTitle hidden-phone">
            <a class="jobTitle-link" href="/job/Island-East-Senior-Manager%2C-Business-Development-HK-H/1371295766/">Senior Manager, Business Development</a>
          </span>
        </td>
        <td class="colDepartment hidden-phone"><span class="jobDepartment">Business Development Division</span></td>
        <td class="colFacility hidden-phone"><span class="jobFacility">New Ventures</span></td>
        <td class="colDate hidden-phone"><span class="jobDate">4 Dec 2026</span></td>
      </tr>
      <tr class="data-row">
        <td class="colTitle">
          <span class="jobTitle hidden-phone">
            <a class="jobTitle-link" href="/job/Pak-Shek-Kok-Ecosystem-Lead-HK/1366976166/">Ecosystem Lead, AI &amp; Robotics</a>
          </span>
        </td>
        <td class="colDepartment hidden-phone"><span class="jobDepartment">Ecosystem Development Division</span></td>
        <td class="colFacility hidden-phone"><span class="jobFacility">AI Platform</span></td>
        <td class="colDate hidden-phone"><span class="jobDate">3 Dec 2026</span></td>
      </tr>
    </tbody>
  </table>
  <ul class="pagination">
    <li><a href="/go/LATEST-JOB/7846910/?q=&sortColumn=referencedate&sortDirection=desc&startrow=25">2</a></li>
  </ul>
</body>
</html>
"""

HKSTP_CAREERS_SINGLE_PAGE_HTML = """
<!doctype html>
<html>
<head><title>LATEST JOBS</title></head>
<body>
  <span class="paginationLabel">Results 1 – 2 of 2</span>
  <table>
    <tbody>
      <tr class="data-row">
        <td class="colTitle">
          <a class="jobTitle-link" href="/job/Island-East-Senior-Manager/1371295766/">Senior Manager, Business Development</a>
        </td>
        <td class="colDepartment"><span class="jobDepartment">Business Development Division</span></td>
        <td class="colFacility"><span class="jobFacility">New Ventures</span></td>
        <td class="colDate"><span class="jobDate">4 Dec 2026</span></td>
      </tr>
    </tbody>
  </table>
</body>
</html>
"""

HKSTP_CAREERS_DETAIL_HTML = """
<!doctype html>
<html>
<head><title>Senior Manager, Business Development Job Details</title></head>
<body>
  <meta itemprop="addressLocality" content="Island East" />
  <meta itemprop="addressRegion" content="HK H" />
  <meta itemprop="addressCountry" content="HK" />
  <meta itemprop="datePosted" content="Fri Dec 04 00:00:00 UTC 2026" />
  <meta itemprop="validThrough" content="Fri Dec 18 16:00:00 UTC 2026" />
  <meta itemprop="hiringOrganization" content="Hong Kong Science and Technology Parks Corporation" />
  <h1 itemprop="title" data-careersite-propertyid="title">Senior Manager, Business Development</h1>
  <span data-careersite-propertyid="date">4 Dec 2026</span>
  <span data-careersite-propertyid="customfield3">P459</span>
  <span class="jobdescription" itemprop="description" data-careersite-propertyid="description">
    <p><strong>The Position</strong></p>
    <p>Drive strategic partnerships and attract high-potential deep-tech enterprises to HKSTP.</p>
    <ul>
      <li>8+ years experience in technology business development</li>
      <li>Strong track record in Hong Kong innovation ecosystem</li>
    </ul>
  </span>
</body>
</html>
"""

JOBS_GOV_HK_LISTING_HTML = """
<!doctype html>
<html>
<head><title>Interactive Employment Service of the Labour Department &gt; Job List</title></head>
<body>
  <form action="/0/en/jobseeker/jobsearch/simple/" method="post">
    <input type="hidden" name="__RequestVerificationToken" value="tok-abc-123" />
    <input type="hidden" name="Criteria.searchByOption" value="1" />
    <input type="hidden" name="RefineSearch" value="True" />
    <select name="Criteria.jobType">
      <option value="">Job Type</option>
      <option value="5">Computer and Information Technology</option>
    </select>
    <input type="submit" name="Search" value="Search" />
  </form>
  <div class="d-none d-lg-flex">Results 1 to 20 of 205</div>
  <select id="GoToPage" name="Page">
    <option value="1">1</option>
    <option value="2">2</option>
    <option value="11">11</option>
  </select>
  <table>
    <tr><th>&nbsp;</th><th>Job Title</th><th>&nbsp;</th></tr>
    <tr class="bg-white">
      <td>1.</td>
      <td>
        <div class="container-fluid">
          <div class="row">
            <div class="col col-lg-3">
              <span class="d-flex flex-column">
                <span>Cloud Support Engineer(EA)</span>
                <span>
                  Job Order No.:
                  <a href="/0/en/jobseeker/jobCard/?order=ENC_ORDER_1&amp;from=joblist&amp;page=1">12-26-0019305</a>
                </span>
              </span>
            </div>
            <div class="col"><img src="/0/Image/common/common/ies_job_icon1.svg" /><span>04/12/2026</span></div>
            <div class="col"><img src="/0/Image/common/common/ies_job_icon2.svg" /><span>$18,000 - $22,000 per month</span></div>
            <div class="col"><img src="/0/Image/common/common/ies_job_fill_but3.svg" /><span>Kwun Tong</span></div>
            <div class="col"><img src="/0/Image/common/common/ies_job_icon3.svg" /><span>2 Year(s)</span></div>
            <div class="col"><img src="/0/Image/common/common/ies_job_icon4.svg" /><span>Higher Diploma</span></div>
          </div>
        </div>
      </td>
      <td><a class="clipItBtn" data-ordno="12-26-0019305" href="#">Clip</a></td>
    </tr>
    <tr class="bg-white">
      <td>2.</td>
      <td>
        <div class="container-fluid">
          <div class="row">
            <div class="col col-lg-3">
              <span class="d-flex flex-column">
                <span>Warehouse Picker</span>
                <span>
                  Job Order No.:
                  <a href="/0/en/jobseeker/jobCard/?order=ENC_ORDER_2&amp;from=joblist&amp;page=1">35-26-0020510</a>
                </span>
              </span>
            </div>
            <div class="col"><img src="/0/Image/common/common/ies_job_icon1.svg" /><span>04/12/2026</span></div>
            <div class="col"><img src="/0/Image/common/common/ies_job_icon2.svg" /><span>$65 per hour</span></div>
            <div class="col"><img src="/0/Image/common/common/ies_job_fill_but3.svg" /><span>Tsuen Wan</span></div>
            <div class="col"><img src="/0/Image/common/common/ies_job_icon3.svg" /><span>0 Year(s)</span></div>
            <div class="col"><img src="/0/Image/common/common/ies_job_icon4.svg" /><span>Secondary 5</span></div>
          </div>
        </div>
      </td>
      <td><a class="clipItBtn" data-ordno="35-26-0020510" href="#">Clip</a></td>
    </tr>
  </table>
</body>
</html>
"""

JOBS_GOV_HK_QUICKVIEW_HTML = """
<!doctype html>
<html>
<body>
  <div>Results 1 to 1 of 1</div>
  <select id="GoToPage"><option value="1">1</option></select>
  <div class="row item p-1 no-gutters" data-jobcard="/0/en/jobseeker/jobCard/?order=ENC_QV_1&amp;from=quickview">
    <div class="col">
      <div class="d-flex justify-content-between pb-2">
        <div>Web Programmer(EA)</div>
        <a class="clipItBtn" data-ordno="12-26-0019302" href="#"></a>
      </div>
      <div class="menu_icon icon_salary pb-2">$20,000 - $25,000 per month</div>
      <div class="menu_icon icon_address pb-2">Wan Chai</div>
    </div>
    <div class="order_no d-none"><input id="ord_no_1" type="hidden" value="12-26-0019302" /></div>
  </div>
</body>
</html>
"""

JOBS_GOV_HK_DETAIL_HTML = """
<!doctype html>
<html>
<head><title>Interactive Employment Service of the Labour Department</title></head>
<body>
  <div id="jobOrderTableContainer">
    <span id="noVac">2</span>
    <span id="ordNo">12-26-0019305 MI </span>
    <span id="postedDt">04/12/2026</span>
    <span id="jobTitle">Cloud Support Engineer(EA)</span>
    <span id="empName">ABC Cloud Services Limited</span>
    <span id="locDesc">Kwun Tong</span>
    <span id="indsDesc">Information Technology</span>
    <span id="jobRemark">Provide Level 2 AWS and Kubernetes infrastructure support for enterprise clients.</span>
    <span id="eduRemark">Higher Diploma; 2 years of experience required; Fluent English and Cantonese; AWS certification preferred</span>
    <span id="empTerm">$18,000 - $22,000 per month, with Medical Benefits, Mon to Fri: 9:00AM-6:00PM, 5 working days per week</span>
    <span id="openupRemark">Job seekers may email CV to hr@abccloud.hk quoting order number 12-26-0019305.</span>
    <span id="propRemark">-</span>
  </div>
</body>
</html>
"""

CSB_FEED_PAYLOAD: dict[str, Any] = {
    "common": [
        {
            "vacancies": [
                {
                    "jobid": 45001,
                    "jobname": "Analyst/Programmer II",
                    "deptnamejve": "Digital Policy Office",
                    "division": "Digital Infrastructure Division",
                    "iscs": "Y",
                    "pubdate": "2026-12-01",
                    "enddate": "2026-12-18 23:59:00",
                    "entrypay": "Master Pay Scale Point 16 (HK$36,685 per month) to Point 27 (HK$60,065 per month)",
                    "minpaym": 36685,
                    "ccym": "HKD$",
                    "minpayh": None,
                    "ccyh": None,
                    "minpayd": None,
                    "ccyd": None,
                    "academic": ["Bachelor Degree"],
                    "expfrom": 0,
                    "expto": None,
                    "duties": "Design, develop, and maintain government digital platforms and APIs.",
                    "entreq": "(a) A Hong Kong bachelor's degree in Computer Science or IT;\r\n(b) Level 2 in Use of Chinese and Use of English in CRE.",
                    "ernotes": "Candidates with cloud experience are preferred.",
                    "appterm": "Successful candidates will normally be appointed on civil service probationary terms for three years.",
                    "benefit": "Fringe benefits include paid leave, medical and dental benefits, and housing assistance.",
                    "appmethod": "Apply online through G.F. 340 Online Application System (https://www.csb.gov.hk).",
                    "appnotes": "(a) Candidates must be permanent residents of HKSAR.<br/>See <a href='https://www.csb.gov.hk'>CSB portal</a>.",
                    "enqaddr": "15/F, Wanchai Tower, 12 Harbour Road, Wan Chai, Hong Kong",
                    "enqtel": "2582 4567",
                    "depturl": "https://www.digitalpolicy.gov.hk",
                    "onlineformurl": "",
                },
                {
                    "jobid": 34217,
                    "jobname": "Senior Clinician (Orthodontics)",
                    "deptnamejve": "Department of Health",
                    "division": "Dental Service",
                    "iscs": "N",
                    "pubdate": "2026-08-05",
                    "enddate": "2099-12-31 23:59:00",
                    "entrypay": "",
                    "minpaym": None,
                    "ccym": None,
                    "minpayh": 796,
                    "ccyh": "HKD$",
                    "minpayd": None,
                    "ccyd": None,
                    "academic": ["Professional Qualification"],
                    "expfrom": 3,
                    "expto": None,
                    "duties": "Provide specialist orthodontic clinical services.",
                    "entreq": "Full registration under the Dentists Registration Ordinance.",
                    "ernotes": "",
                    "appterm": "Appointment on non-civil service part-time contract terms for 12 months.",
                    "benefit": "End-of-contract gratuity upon satisfactory completion.",
                    "appmethod": "Submit online via G.F. 340.",
                    "appnotes": "Non-civil service vacancies are not posts on the civil service establishment.",
                    "enqaddr": "Wan Chai, Hong Kong",
                    "enqtel": "2961 8527",
                    "depturl": "https://www.dh.gov.hk",
                    "onlineformurl": "",
                },
            ]
        },
        {"timestamp": "2026-12-05 14:15:00"},
        {"language": "en"},
    ]
}

CYBERPORT_HTML_CARDS = """
<!doctype html>
<html>
<head><title>Careers | Cyberport</title></head>
<body>
  <main>
    <div class="career-item" data-job-id="CP-2026-101">
      <h3 class="career-title"><a href="/en/about_cyberport/careers/cp-2026-101">Senior Manager, AI Ecosystem</a></h3>
      <span class="department">Hong Kong Cyberport Management Company Limited</span>
      <span class="location">Cyberport, Hong Kong</span>
      <span class="employment-type">Full-time</span>
      <time datetime="2026-12-02">2 Dec 2026</time>
    </div>
    <div class="career-item">
      <h3 class="career-title">Ref: CP-2026-102 - Cyber Security Specialist</h3>
      <span class="location">Cyberport, Hong Kong</span>
      <div class="career-description">
        Lead cloud security posture reviews, vulnerability assessments, and SOC response across Cyberport digital platforms and community infrastructure.
      </div>
    </div>
  </main>
  <nav class="pagination"><a class="next" rel="next" href="/en/about_cyberport/careers?page=2">Next</a></nav>
</body>
</html>
"""

CYBERPORT_JSONLD_LISTING_HTML = """
<!doctype html>
<html>
<head>
  <title>Careers | Cyberport</title>
  <script type="application/ld+json">
  {
    "@context": "https://schema.org",
    "@type": "ItemList",
    "itemListElement": [
      {
        "@type": "JobPosting",
        "identifier": {"@type": "PropertyValue", "value": "CP-LD-88"},
        "title": "FinTech Community Lead",
        "url": "https://www.cyberport.hk/en/about_cyberport/careers/cp-ld-88",
        "datePosted": "2026-12-03",
        "employmentType": "FULL_TIME",
        "hiringOrganization": {"@type": "Organization", "name": "Cyberport"},
        "jobLocation": {"@type": "Place", "address": {"addressLocality": "Pok Fu Lam", "addressCountry": "HK"}},
        "description": "<p>Grow Hong Kong FinTech and Web3 startup programs at Cyberport with strategic industry partners.</p>"
      }
    ]
  }
  </script>
</head>
<body><main>Cyberport Careers</main></body>
</html>
"""

CYBERPORT_DETAIL_HTML = """
<!doctype html>
<html>
<head><title>Senior Manager, AI Ecosystem | Cyberport</title></head>
<body>
  <main>
    <h1 class="career-title">Senior Manager, AI Ecosystem</h1>
    <div class="job-location">Cyberport, Hong Kong</div>
    <div class="employment-type">Full-time</div>
    <time class="posted-date" datetime="2026-12-02">2 Dec 2026</time>
    <p>Ref No.: CP-2026-101</p>
    <div class="job-description">
      <p>Spearhead AI Supercomputing Centre ecosystem adoption and startup acceleration programs.</p>
      <p>Requirements: Degree in Computer Science or Business, 8+ years in tech ecosystem development.</p>
    </div>
  </main>
</body>
</html>
"""

CLOUDFLARE_403_HTML = """
<!doctype html>
<html>
<head><title>Attention Required! | Cloudflare</title></head>
<body><h1>Sorry, you have been blocked</h1><div class="cf-browser-verification">Checking</div></body>
</html>
"""

CLOUDFLARE_CHALLENGE_200_HTML = """
<!doctype html>
<html>
<head><title>Just a moment...</title></head>
<body><script>window._cf_chl_opt = {};</script><div id="challenge-platform">Verify you are human</div></body>
</html>
"""


class _StubBrowserRunner:
    """Fake browser_runner returning pre-canned BrowserFetchResult objects."""

    def __init__(self, responses: dict[str, BrowserFetchResult]) -> None:
        self._responses = responses
        self.visited_urls: list[str] = []

    async def fetch_page(
        self,
        url: str,
        *,
        wait_selector: str | None = None,
        wait_ms: int = 1200,
    ) -> BrowserFetchResult:
        del wait_selector, wait_ms
        self.visited_urls.append(url)
        if url in self._responses:
            return self._responses[url]
        raise AssertionError(f"Unexpected browser URL: {url}")


# ---------------------------------------------------------------------------
# 0. Registry & Classification Adapter Integration
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source_site", "expected_cls", "hydrates"),
    [
        ("hkstp", HKSTPOpenDataConnector, True),
        ("hkstp_careers", HKSTPCareersConnector, False),
        ("jobs_gov_hk", JobsGovHKConnector, False),
        ("gov_csb", GovCSBConnector, True),
        ("cyberport", CyberportConnector, False),
    ],
)
def test_registry_and_classification_adapter_for_all_ecosystem_connectors(
    source_site: str,
    expected_cls: type[Any],
    hydrates: bool,
) -> None:
    connector = get_connector(source_site)
    assert isinstance(connector, expected_cls)
    assert connector.source_site == source_site
    assert connector.payload_hydrates_detail is hydrates

    cats = connector.categories()
    assert len(cats) >= 1
    native_ids = [cat.native_id for cat in cats]
    assert "all" in native_ids
    assert len(native_ids) == len(set(native_ids))

    catalog = GenericSourceClassificationAdapter(source_site).discover()
    assert catalog.source_site == source_site
    assert len(catalog.nodes) == len(cats)


# ---------------------------------------------------------------------------
# 1. HKSTPOpenDataConnector (hkstp)
# ---------------------------------------------------------------------------


def test_hkstp_decode_and_parse_handles_double_encoded_json_and_ids() -> None:
    double_encoded = json.dumps(json.dumps(HKSTP_OPENDATA_RECORDS))
    assert len(decode_hkstp_payload(double_encoded)) == 4
    assert len(decode_hkstp_payload(HKSTP_OPENDATA_RECORDS)) == 4

    result = parse_hkstp_feed(double_encoded, category_native_id="all")
    assert result.has_more is False
    assert result.next_page is None
    assert result.total_count == 4
    assert len(result.cards) == 4

    by_title = {card.title: card for card in result.cards}

    # Unique Job_Ref_No used directly
    ml_card = by_title["Senior Machine Learning Engineer"]
    assert ml_card.source_job_id == "HKSTP-AI-2026-01"
    assert ml_card.company_name == "SenseCore Robotics Limited"
    assert ml_card.salary_range == "HK$45,000 - HK$60,000"
    assert ml_card.source_industry_label == "Information Technology"
    assert ml_card.has_full_detail is True
    assert ml_card.description is not None
    assert "Mid-Senior level" in ml_card.description
    assert "Master Degree" in ml_card.description
    assert "2026-12-31" in ml_card.description
    assert "N/A" not in ml_card.description

    # Null Job_Ref_No -> deterministic stable_slug_id(company, title, post_start_date)
    mkt_card = by_title["Digital Marketing Assistant"]
    expected_slug = stable_slug_id(
        "MANGDANG TECHNOLOGY CO.,LIMITED",
        "Digital Marketing Assistant",
        "2025-12-31T14:32:08+00:00",
    )
    assert mkt_card.source_job_id == expected_slug
    assert mkt_card.salary_range is None

    # Duplicate Job_Ref_No across distinct roles -> deterministically disambiguated, none dropped
    bio_card = by_title["Bioinformatics Scientist"]
    cra_card = by_title["Clinical Research Associate"]
    assert bio_card.source_job_id.startswith("DUP-007-")
    assert cra_card.source_job_id.startswith("DUP-007-")
    assert bio_card.source_job_id != cra_card.source_job_id


def test_hkstp_industry_category_filtering_and_description_builder() -> None:
    it_result = parse_hkstp_feed(
        HKSTP_OPENDATA_RECORDS,
        category_native_id="information_technology",
    )
    assert [c.title for c in it_result.cards] == ["Senior Machine Learning Engineer"]
    assert it_result.cards[0].source_classification_id == "hkstp:information_technology"

    bio_result = parse_hkstp_feed(
        HKSTP_OPENDATA_RECORDS,
        category_native_id="biotechnology_chemicals",
    )
    assert len(bio_result.cards) == 2

    desc = build_hkstp_description(HKSTP_OPENDATA_RECORDS[0])
    assert "Senior Machine Learning Engineer at SenseCore Robotics Limited" in desc
    assert "Information Technology" in desc


async def test_hkstp_connector_fetch_hydration_canonical_and_waf() -> None:
    double_encoded_body = json.dumps(json.dumps(HKSTP_OPENDATA_RECORDS))
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        return httpx.Response(
            200,
            text=double_encoded_body,
            headers={"content-type": "text/plain; charset=utf-8"},
        )

    connector = HKSTPOpenDataConnector()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        page1 = await connector.fetch_listing_page(
            client,
            {"native_id": "all", "classification_id": "hkstp:all"},
            page=1,
        )
        page2 = await connector.fetch_listing_page(
            client,
            {"native_id": "all", "classification_id": "hkstp:all"},
            page=2,
        )
        detail = await connector.fetch_job_detail(
            client,
            page1.cards[0].to_listing_payload(),
        )

    assert len(calls) == 1  # page=2 and feed-hydrated detail make zero HTTP requests
    assert len(page1.cards) == 4
    assert page2.cards == [] and page2.has_more is False
    assert detail.source_job_id == "HKSTP-AI-2026-01"
    assert detail.description is not None

    canonical = build_generic_canonical_job("hkstp", detail.to_parsed_job())
    assert canonical.source_site == "hkstp"
    assert canonical.source_job_id == "HKSTP-AI-2026-01"
    assert canonical.company_name == "SenseCore Robotics Limited"
    assert canonical.source_classification_id == "hkstp:all"

    # WAF 403 -> SourceBlockedError
    blocked_transport = httpx.MockTransport(
        lambda req: httpx.Response(403, text=CLOUDFLARE_403_HTML)
    )
    async with httpx.AsyncClient(transport=blocked_transport) as client:
        with pytest.raises(SourceBlockedError) as exc_info:
            await connector.fetch_listing_page(client, {"native_id": "all"}, page=1)
    assert exc_info.value.source_site == "hkstp"
    assert exc_info.value.http_status == 403


# ---------------------------------------------------------------------------
# 2. HKSTPCareersConnector (hkstp_careers)
# ---------------------------------------------------------------------------


def test_hkstp_careers_parsers_listing_pagination_clamp_and_detail() -> None:
    page1 = parse_hkstp_careers_listing(
        HKSTP_CAREERS_LISTING_HTML,
        page=1,
        classification_id="hkstp_careers:all",
        classification_name="All HKSTP Corporate Jobs",
    )
    assert len(page1.cards) == 2
    assert page1.total_count == 42
    assert page1.has_more is True
    assert page1.next_page == 2
    assert page1.cards[0].source_job_id == "1371295766"
    assert page1.cards[0].posted_date == "2026-12-04"
    assert page1.cards[0].company_name == "Hong Kong Science and Technology Parks Corporation"
    assert page1.cards[0].raw_data["division"] == "Business Development Division"
    assert page1.cards[0].raw_data["team"] == "New Ventures"

    # Single-page clamping guard: requesting page=2 when SF returns "Results 1 - 2 of 2"
    clamped = parse_hkstp_careers_listing(HKSTP_CAREERS_SINGLE_PAGE_HTML, page=2)
    assert clamped.cards == []
    assert clamped.has_more is False

    detail = parse_hkstp_careers_detail(
        HKSTP_CAREERS_DETAIL_HTML,
        source_url=page1.cards[0].source_url,
        card=page1.cards[0].to_listing_payload(),
    )
    assert detail.source_job_id == "1371295766"
    assert detail.title == "Senior Manager, Business Development"
    assert detail.location == "Island East, Hong Kong"
    assert detail.posted_date == "2026-12-04"
    assert detail.raw_data["job_code"] == "P459"
    assert detail.raw_data["valid_through"] == "2026-12-18"
    assert detail.description is not None and "deep-tech enterprises" in detail.description

    canonical = build_generic_canonical_job("hkstp_careers", detail.to_parsed_job())
    assert canonical.source_site == "hkstp_careers"
    assert canonical.source_job_id == "1371295766"
    assert canonical.company_name == "Hong Kong Science and Technology Parks Corporation"


async def test_hkstp_careers_connector_fetch_pagination_division_and_waf() -> None:
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        if "/job/" in request.url.path:
            return httpx.Response(200, text=HKSTP_CAREERS_DETAIL_HTML)
        if "startrow" in request.url.params:
            return httpx.Response(200, text=HKSTP_CAREERS_SINGLE_PAGE_HTML)
        return httpx.Response(200, text=HKSTP_CAREERS_LISTING_HTML)

    connector = HKSTPCareersConnector()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        res_p2 = await connector.fetch_listing_page(
            client,
            {"native_id": "all", "classification_id": "hkstp_careers:all"},
            page=2,
        )
        res_div = await connector.fetch_listing_page(
            client,
            {
                "native_id": "ecosystem_development",
                "classification_id": "hkstp_careers:ecosystem_development",
            },
            page=1,
        )
        detail = await connector.fetch_job_detail(
            client,
            res_div.cards[0].to_listing_payload(),
        )

    assert "startrow=25" in seen_urls[0]
    assert "optionsFacetsDD_department=Ecosystem+Development+Division" in seen_urls[1]
    assert res_p2.cards == []  # The requested offset lies beyond the actual total.
    with pytest.raises(ValueError, match="returned start 1"):
        parse_hkstp_careers_listing(HKSTP_CAREERS_LISTING_HTML, page=2)
    assert len(res_div.cards) == 2
    assert detail.source_job_id == "1371295766"

    blocked_transport = httpx.MockTransport(
        lambda req: httpx.Response(403, text=CLOUDFLARE_403_HTML)
    )
    async with httpx.AsyncClient(transport=blocked_transport) as client:
        with pytest.raises(SourceBlockedError):
            await connector.fetch_listing_page(client, {"native_id": "all"}, page=1)


# ---------------------------------------------------------------------------
# 3. JobsGovHKConnector (jobs_gov_hk)
# ---------------------------------------------------------------------------


def test_jobs_gov_hk_parsers_table_quickview_and_detail() -> None:
    listing = parse_jobs_gov_hk_listing(
        JOBS_GOV_HK_LISTING_HTML,
        page=1,
        classification_id="jobs_gov_hk:jobtype_5",
        classification_name="Computer and Information Technology",
    )
    assert len(listing.cards) == 2
    assert listing.total_count == 205
    assert listing.has_more is True
    assert listing.next_page == 2

    first = listing.cards[0]
    assert first.source_job_id == "12-26-0019305"
    assert first.title == "Cloud Support Engineer(EA)"
    assert first.posted_date == "2026-12-04"
    assert first.salary_range == "$18,000 - $22,000 per month"
    assert first.location == "Kwun Tong"
    assert first.raw_data["relevant_experience"] == "2 Year(s)"
    assert first.raw_data["education_level"] == "Higher Diploma"
    assert "jobCard/?order=ENC_ORDER_1" in first.source_url

    second = listing.cards[1]
    assert second.employment_type == "Part-time"
    assert second.salary_range == "$65 per hour"

    # Quickview fallback format
    qv = parse_jobs_gov_hk_listing(JOBS_GOV_HK_QUICKVIEW_HTML, page=1)
    assert len(qv.cards) == 1
    assert qv.cards[0].source_job_id == "12-26-0019302"
    assert qv.cards[0].title == "Web Programmer(EA)"
    assert qv.has_more is False

    detail = parse_jobs_gov_hk_detail(
        JOBS_GOV_HK_DETAIL_HTML,
        source_url=first.source_url,
        card=first.to_listing_payload(),
    )
    assert detail.source_job_id == "12-26-0019305"
    assert detail.company_name == "ABC Cloud Services Limited"
    assert detail.location == "Kwun Tong"
    assert detail.source_industry_label == "Information Technology"
    assert detail.employment_type == "Full-time"
    assert detail.salary_range == "$18,000 - $22,000 per month"
    assert detail.description is not None
    assert "Kubernetes infrastructure support" in detail.description
    assert "hr@abccloud.hk" in detail.description

    canonical = build_generic_canonical_job("jobs_gov_hk", detail.to_parsed_job())
    assert canonical.source_site == "jobs_gov_hk"
    assert canonical.source_job_id == "12-26-0019305"
    assert canonical.company_name == "ABC Cloud Services Limited"


async def test_jobs_gov_hk_connector_priming_pagination_detail_and_waf() -> None:
    requests_log: list[tuple[str, str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = request.content.decode("utf-8", errors="replace")
        requests_log.append((request.method, str(request.url), body))
        if "jobCard" in request.url.path:
            return httpx.Response(200, text=JOBS_GOV_HK_DETAIL_HTML)
        if "simple" in request.url.path:
            return httpx.Response(200, text=JOBS_GOV_HK_QUICKVIEW_HTML)
        if request.url.params.get("page") == "2":
            return httpx.Response(200, text=JOBS_GOV_HK_LISTING_HTML.replace(
                "Results 1 to 20", "Results 21 to 40"
            ).replace("12-26-0019305", "12-26-0019306").replace("35-26-0020510", "35-26-0020511"))
        return httpx.Response(200, text=JOBS_GOV_HK_LISTING_HTML)

    connector = JobsGovHKConnector()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        # Filtered category primes once on page=1 (GET seed + POST simple + GET joblist?direct=False&page=1)
        p1 = await connector.fetch_listing_page(
            client,
            {"native_id": "jobtype_5", "classification_id": "jobs_gov_hk:jobtype_5"},
            page=1,
        )
        # Page 2 reuses primed session (only 1 GET joblist?direct=False&page=2)
        p2 = await connector.fetch_listing_page(
            client,
            {"native_id": "jobtype_5", "classification_id": "jobs_gov_hk:jobtype_5"},
            page=2,
        )
        detail = await connector.fetch_job_detail(client, p1.cards[0].to_listing_payload())

    assert len(p1.cards) == 2
    assert len(p2.cards) == 2
    assert {c.source_job_id for c in p1.cards}.isdisjoint(c.source_job_id for c in p2.cards)
    assert p2.observed_page == 2
    assert requests_log[0][0] == "GET"
    assert requests_log[1][0] == "POST"
    assert "Criteria.jobType=5" in requests_log[1][2]
    assert "__RequestVerificationToken=tok-abc-123" in requests_log[1][2]
    assert "direct=False" in requests_log[2][1] and "page=1" in requests_log[2][1]
    assert "direct=False" in requests_log[3][1] and "page=2" in requests_log[3][1]
    assert detail.company_name == "ABC Cloud Services Limited"

    blocked_transport = httpx.MockTransport(
        lambda req: httpx.Response(403, text=CLOUDFLARE_403_HTML)
    )
    async with httpx.AsyncClient(transport=blocked_transport) as client:
        with pytest.raises(SourceBlockedError):
            await connector.fetch_listing_page(client, {"native_id": "all"}, page=1)


# ---------------------------------------------------------------------------
# 4. GovCSBConnector (gov_csb)
# ---------------------------------------------------------------------------


def test_gov_csb_feed_parser_categories_description_and_salary() -> None:
    all_res = parse_csb_feed(CSB_FEED_PAYLOAD, category_native_id="all")
    assert len(all_res.cards) == 2
    assert all_res.has_more is False
    assert all_res.total_count == 2

    cs_res = parse_csb_feed(CSB_FEED_PAYLOAD, category_native_id="civil_service")
    assert [c.source_job_id for c in cs_res.cards] == ["45001"]
    cs_card = cs_res.cards[0]
    assert cs_card.title == "Analyst/Programmer II"
    assert cs_card.company_name == "Digital Policy Office"
    assert cs_card.source_url == "https://csboa2.csb.gov.hk/csboa/jve/JVE_003.action?jobid=45001"
    assert cs_card.source_classification_id == "gov_csb:civil_service"
    assert cs_card.has_full_detail is True
    assert "HK$36,685" in (cs_card.salary_range or "")
    assert cs_card.description is not None
    assert "Duties:" in cs_card.description
    assert "Entry Requirements:" in cs_card.description
    assert "Terms of Appointment:" in cs_card.description
    assert "How to Apply:" in cs_card.description
    assert "<a " not in cs_card.description  # HTML cleaned cleanly

    non_cs_res = parse_csb_feed(CSB_FEED_PAYLOAD, category_native_id="non_civil_service")
    assert [c.source_job_id for c in non_cs_res.cards] == ["34217"]
    ncsc = non_cs_res.cards[0]
    assert ncsc.salary_range == "HK$796 per hour"
    assert "Part-time" in (ncsc.employment_type or "")
    assert "Open until filled" in (ncsc.description or "")

    desc = build_csb_description(CSB_FEED_PAYLOAD["common"][0]["vacancies"][0])
    assert "Digital Policy Office" in desc


async def test_gov_csb_connector_fetch_hydration_canonical_and_waf() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json=CSB_FEED_PAYLOAD)

    connector = GovCSBConnector()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        page1 = await connector.fetch_listing_page(
            client,
            {"native_id": "civil_service", "classification_id": "gov_csb:civil_service"},
            page=1,
        )
        page2 = await connector.fetch_listing_page(
            client,
            {"native_id": "civil_service", "classification_id": "gov_csb:civil_service"},
            page=2,
        )
        detail = await connector.fetch_job_detail(client, page1.cards[0].to_listing_payload())

    assert calls == 1
    assert len(page1.cards) == 1
    assert page2.cards == []
    assert detail.source_job_id == "45001"

    canonical = build_generic_canonical_job("gov_csb", detail.to_parsed_job())
    assert canonical.source_site == "gov_csb"
    assert canonical.source_job_id == "45001"
    assert canonical.company_name == "Digital Policy Office"
    assert canonical.source_classification_id == "gov_csb:civil_service"

    blocked_transport = httpx.MockTransport(
        lambda req: httpx.Response(403, text=CLOUDFLARE_403_HTML)
    )
    async with httpx.AsyncClient(transport=blocked_transport) as client:
        with pytest.raises(SourceBlockedError):
            await connector.fetch_listing_page(client, {"native_id": "all"}, page=1)


# ---------------------------------------------------------------------------
# 5. CyberportConnector (cyberport — browser-backed + Cloudflare guard)
# ---------------------------------------------------------------------------


def test_cyberport_parsers_html_cards_jsonld_and_detail() -> None:
    html_res = parse_cyberport_listing(
        CYBERPORT_HTML_CARDS,
        page=1,
        classification_id="cyberport:all",
        classification_name="All Cyberport Careers",
    )
    assert len(html_res.cards) == 2
    assert html_res.has_more is True
    assert html_res.next_page == 2

    first = html_res.cards[0]
    assert first.source_job_id == "CP-2026-101"
    assert first.title == "Senior Manager, AI Ecosystem"
    assert first.has_full_detail is False
    assert first.source_url.endswith("/en/about_cyberport/careers/cp-2026-101")

    second = html_res.cards[1]
    assert second.source_job_id == "CP-2026-102"
    assert second.has_full_detail is True
    assert "cloud security posture" in (second.description or "")

    ld_res = parse_cyberport_listing(CYBERPORT_JSONLD_LISTING_HTML, page=1)
    assert len(ld_res.cards) == 1
    assert ld_res.cards[0].source_job_id == "CP-LD-88"
    assert ld_res.cards[0].title == "FinTech Community Lead"
    assert ld_res.cards[0].has_full_detail is True
    assert ld_res.has_more is False

    detail = parse_cyberport_detail(
        CYBERPORT_DETAIL_HTML,
        source_url=first.source_url,
        card=first.to_listing_payload(),
    )
    assert detail.source_job_id == "CP-2026-101"
    assert detail.title == "Senior Manager, AI Ecosystem"
    assert "AI Supercomputing Centre" in (detail.description or "")

    canonical = build_generic_canonical_job("cyberport", detail.to_parsed_job())
    assert canonical.source_site == "cyberport"
    assert canonical.source_job_id == "CP-2026-101"


async def test_cyberport_browser_runner_and_cloudflare_block_handling() -> None:
    listing_url = "https://www.cyberport.hk/en/news/career_opportunities/"
    page2_url = "https://www.cyberport.hk/en/news/career_opportunities/?page=2"
    detail_url = "https://www.cyberport.hk/en/about_cyberport/careers/cp-2026-101"

    runner = _StubBrowserRunner(
        {
            listing_url: BrowserFetchResult(
                html=CYBERPORT_HTML_CARDS,
                final_url=listing_url,
                status_code=200,
            ),
            page2_url: BrowserFetchResult(
                html=CYBERPORT_JSONLD_LISTING_HTML,
                final_url=page2_url,
                status_code=200,
            ),
            detail_url: BrowserFetchResult(
                html=CYBERPORT_DETAIL_HTML,
                final_url=detail_url,
                status_code=200,
            ),
        }
    )

    connector = CyberportConnector()
    # Transport should never be called when browser_runner is supplied.
    unused_transport = httpx.MockTransport(
        lambda req: (_ for _ in ()).throw(AssertionError("HTTP client should not be called"))
    )
    async with httpx.AsyncClient(transport=unused_transport) as client:
        p1 = await connector.fetch_listing_page(
            client,
            {"native_id": "all", "classification_id": "cyberport:all"},
            page=1,
            browser_runner=runner,
        )
        p2 = await connector.fetch_listing_page(
            client,
            {"native_id": "all", "classification_id": "cyberport:all"},
            page=2,
            browser_runner=runner,
        )
        # Card 0 fetches detail page via browser_runner
        d0 = await connector.fetch_job_detail(
            client,
            p1.cards[0].to_listing_payload(),
            browser_runner=runner,
        )
        # Card 1 has inline full detail -> hydrates directly without hitting browser_runner
        d1 = await connector.fetch_job_detail(
            client,
            p1.cards[1].to_listing_payload(),
            browser_runner=runner,
        )

    assert len(p1.cards) == 2
    assert len(p2.cards) == 1
    assert d0.source_job_id == "CP-2026-101"
    assert d1.source_job_id == "CP-2026-102"
    assert runner.visited_urls == [listing_url, page2_url, detail_url]

    # Plain HTTP Cloudflare 403 -> raises SourceBlockedError (never attempts bypass)
    cf_http_transport = httpx.MockTransport(
        lambda req: httpx.Response(
            403,
            text=CLOUDFLARE_403_HTML,
            headers={"server": "cloudflare"},
        )
    )
    async with httpx.AsyncClient(transport=cf_http_transport) as client:
        with pytest.raises(SourceBlockedError) as exc_info:
            await connector.fetch_listing_page(client, {"native_id": "all"}, page=1)
        assert exc_info.value.source_site == "cyberport"
        assert exc_info.value.http_status == 403

        smoke = await connector.smoke_target(client, {"native_id": "all"})
        assert smoke["status"] == "blocked"
        assert smoke["source_site"] == "cyberport"

    # Browser-delivered Cloudflare challenge page (HTTP 200 "Just a moment...") -> raises SourceBlockedError
    challenged_runner = _StubBrowserRunner(
        {
            listing_url: BrowserFetchResult(
                html=CLOUDFLARE_CHALLENGE_200_HTML,
                final_url=listing_url,
                status_code=200,
            )
        }
    )
    async with httpx.AsyncClient(transport=unused_transport) as client:
        with pytest.raises(SourceBlockedError) as exc_info2:
            await connector.fetch_listing_page(
                client,
                {"native_id": "all"},
                page=1,
                browser_runner=challenged_runner,
            )
        assert exc_info2.value.classification == "waf_challenge"


# ---------------------------------------------------------------------------
# 6. Issue #379 Regressions: Bare-$ Currency, Pagination & Error Pages
# ---------------------------------------------------------------------------


def test_jobs_gov_hk_bare_dollar_preserves_unknown_source_currency_and_infers_effective() -> None:
    from app.utils.data_mapper import parse_salary_range
    from app.utils.salary_currency import resolve_effective_salary_and_monthly

    listing = parse_jobs_gov_hk_listing(JOBS_GOV_HK_LISTING_HTML, page=1)
    detail = parse_jobs_gov_hk_detail(
        JOBS_GOV_HK_DETAIL_HTML,
        source_url=listing.cards[0].source_url,
        card=listing.cards[0].to_listing_payload(),
    )
    assert detail.salary_range == "$18,000 - $22,000 per month"

    salary_min, salary_max, salary_currency = parse_salary_range(detail.salary_range)
    assert (salary_min, salary_max, salary_currency) == (18000, 22000, None)

    projection = resolve_effective_salary_and_monthly(
        salary_label=detail.salary_range,
        salary_min=salary_min,
        salary_max=salary_max,
        salary_currency=salary_currency,
        source_site="jobs_gov_hk",
    )
    assert projection.salary_currency is None
    assert projection.effective_salary_currency == "HKD"
    assert projection.currency_inferred is True
    assert projection.salary_period == "monthly"
    assert projection.normalized_monthly_salary_min == 18000
    assert projection.normalized_monthly_salary_max == 22000


def test_jobs_gov_hk_pagination_guards_and_detail_error_rejection() -> None:
    clamped_html = """<!doctype html><html><body>
      <select id="GoToPage">
        <option value="1" selected="selected">1</option>
        <option value="2">2</option>
      </select>
      <div class="row item" data-jobcard="/0/en/jobseeker/jobCard/?order=ENC_1">
        <div class="d-flex justify-content-between"><div>Engineer</div></div>
      </div>
    </body></html>"""
    with pytest.raises(ValueError, match="returned page 1 when page 2 was requested"):
        parse_jobs_gov_hk_listing(clamped_html, page=2)

    empty_with_total = """<!doctype html><html><body>
      <div>Results 1 to 20 of 50</div>
      <a href="/0/en/jobseeker/joblist/?per_page=20">Next</a>
    </body></html>"""
    empty_res = parse_jobs_gov_hk_listing(empty_with_total, page=1)
    assert empty_res.cards == []
    assert empty_res.has_more is False

    # page=1 must not treat ?per_page=20 or ?page=20 as ?page=2
    substring_html = """<!doctype html><html><body>
      <div class="row item" data-jobcard="/0/en/jobseeker/jobCard/?order=ENC_1">
        <div class="d-flex justify-content-between"><div>Engineer</div></div>
      </div>
      <a href="/0/en/jobseeker/joblist/?page=20">20</a>
    </body></html>"""
    sub_res = parse_jobs_gov_hk_listing(substring_html, page=1)
    assert sub_res.has_more is False

    with pytest.raises(ValueError, match="missing job order content"):
        parse_jobs_gov_hk_detail(
            "<html><body><h1>Session Expired</h1></body></html>",
            source_url="https://www1.jobs.gov.hk/0/en/jobseeker/jobCard/?order=ENC_1",
            card={"source_job_id": "12-26-0019305", "title": "Engineer"},
        )

    wrong_order_html = (
        '<div id="jobOrderTableContainer"><span id="ordNo">99-99-9999999</span>'
        '<span id="jobTitle">Wrong Job</span></div>'
    )
    with pytest.raises(ValueError, match="returned order 99-99-9999999"):
        parse_jobs_gov_hk_detail(
            wrong_order_html,
            source_url="https://www1.jobs.gov.hk/0/en/jobseeker/jobCard/?order=ENC_1",
            card={"source_job_id": "12-26-0019305", "title": "Engineer"},
        )


def test_gov_csb_missing_currency_uses_bare_dollar_and_rejects_malformed_feeds() -> None:
    from app.utils.data_mapper import parse_salary_range
    from app.utils.salary_currency import resolve_effective_salary_and_monthly

    no_ccy_payload = {
        "common": [
            {
                "vacancies": [
                    {
                        "jobid": 55501,
                        "jobname": "Research Assistant",
                        "deptnamejve": "Innovation Commission",
                        "iscs": "N",
                        "pubdate": "2026-12-01",
                        "minpayh": 120,
                        "ccyh": None,
                    }
                ]
            }
        ]
    }
    res = parse_csb_feed(no_ccy_payload, category_native_id="all")
    assert res.cards[0].salary_range == "$120 per hour"
    s_min, s_max, s_ccy = parse_salary_range(res.cards[0].salary_range)
    assert (s_min, s_max, s_ccy) == (120, 120, None)
    proj = resolve_effective_salary_and_monthly(
        salary_label=res.cards[0].salary_range,
        salary_min=s_min,
        salary_max=s_max,
        salary_currency=s_ccy,
        source_site="gov_csb",
    )
    assert proj.effective_salary_currency == "HKD"
    assert proj.currency_inferred is True

    # Valid empty feeds remain empty
    assert parse_csb_feed({"common": [{"vacancies": []}]}).cards == []
    assert parse_csb_feed({"vacancies": []}).cards == []
    assert parse_csb_feed([]).cards == []

    # Malformed / error feeds raise ValueError instead of silent empty page
    for bad in ({}, {"error": "maintenance"}, {"common": [{"timestamp": "2026-12-01"}]}, "bad"):
        with pytest.raises(ValueError, match="gov_csb"):
            parse_csb_feed(bad)


async def test_hkstp_headers_and_malformed_payload_rejection() -> None:
    seen_headers: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append(dict(request.headers))
        return httpx.Response(200, json=[])

    connector = HKSTPOpenDataConnector()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        res = await connector.fetch_listing_page(client, {"native_id": "all"}, page=1)
    assert res.cards == []
    assert "user-agent" in seen_headers[0]
    assert "Mozilla/5.0" in seen_headers[0]["user-agent"]

    assert parse_hkstp_feed("[]").cards == []
    assert parse_hkstp_feed({"data": []}).cards == []

    for bad in ({}, {"error": "service unavailable"}, {"success": False, "data": []}, "123"):
        with pytest.raises(ValueError, match="hkstp"):
            parse_hkstp_feed(bad)


def test_hkstp_careers_empty_cards_and_detail_error_rejection() -> None:
    empty_with_bounds = """<!doctype html><html><body>
      <span class="paginationLabel">Results 1 – 25 of 42</span>
      <table><tbody></tbody></table>
    </body></html>"""
    res = parse_hkstp_careers_listing(empty_with_bounds, page=1)
    assert res.cards == []
    assert res.has_more is False

    with pytest.raises(ValueError, match="missing job content"):
        parse_hkstp_careers_detail(
            "<html><body><h1>404 Not Found</h1><p>This vacancy is no longer available.</p></body></html>",
            source_url="https://careers.hkstp.org/job/dev/1371295766/",
            card={"source_job_id": "1371295766", "title": "Engineer"},
        )


async def test_cyberport_pagination_url_stability_and_detail_error_rejection() -> None:
    # Substring page=20 / disabled next link / empty cards must not signal has_more=True
    tricky_html = """<!doctype html><html><body>
      <main>
        <div class="career-item" data-job-id="CP-1">
          <h3 class="career-title">Ref: CP-1 - AI Lead</h3>
        </div>
      </main>
      <nav class="pagination">
        <li class="disabled"><a class="next" href="#">Next</a></li>
        <a href="/en/news/career_opportunities/?per_page=20">20</a>
      </nav>
    </body></html>"""
    parsed = parse_cyberport_listing(
        tricky_html,
        page=1,
        base_url="https://www.cyberport.hk/en/news/career_opportunities/?page=2",
    )
    assert parsed.has_more is False
    assert parsed.cards[0].source_url == "https://www.cyberport.hk/en/news/career_opportunities/#CP-1"

    empty_with_next = """<!doctype html><html><body>
      <nav class="pagination"><a rel="next" href="?page=2">Next</a></nav>
    </body></html>"""
    empty_res = parse_cyberport_listing(empty_with_next, page=1)
    assert empty_res.cards == []
    assert empty_res.has_more is False

    clamped_html = """<!doctype html><html><body>
      <div class="career-item" data-job-id="CP-1"><h3 class="career-title">Role</h3></div>
      <ul class="pagination"><li class="active"><span>1</span></li></ul>
    </body></html>"""
    with pytest.raises(ValueError, match="returned page 1 when page 2 was requested"):
        parse_cyberport_listing(clamped_html, page=2)

    # Browser redirect from ?page=2 back to page 1 URL returns empty & stops pagination
    redirected_runner = _StubBrowserRunner(
        {
            "https://www.cyberport.hk/en/news/career_opportunities/?page=2": BrowserFetchResult(
                html=CYBERPORT_HTML_CARDS,
                final_url="https://www.cyberport.hk/en/news/career_opportunities/",
                status_code=200,
            )
        }
    )
    connector = CyberportConnector()
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(500))) as client:
        p2 = await connector.fetch_listing_page(
            client, {"native_id": "all"}, page=2, browser_runner=redirected_runner
        )
    assert p2.cards == []
    assert p2.has_more is False

    # Detail page without h1/description (only <title> error) must raise instead of adopting <title>
    with pytest.raises(ValueError, match="missing job content"):
        parse_cyberport_detail(
            "<html><head><title>404 Not Found | Cyberport</title></head><body><p>Missing</p></body></html>",
            source_url="https://www.cyberport.hk/en/about_cyberport/careers/cp-1",
            card={"source_job_id": "cp-1", "title": "AI Lead"},
        )


# ---------------------------------------------------------------------------
# 7. Wave 3 Regressions: Terminal 404/410, >15KB WAF, Soft-404 & Redirects
# ---------------------------------------------------------------------------


def _make_ecosystem_session_factory():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool

    from app.database import Base
    from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
    from app.models.source_job_attributes import EmploymentType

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
    with factory() as db:
        for code, label, sort_order in EMPLOYMENT_TYPE_SEEDS:
            db.add(EmploymentType(code=code, label=label, sort_order=sort_order))
        db.commit()
    return engine, factory


@pytest.mark.parametrize(
    ("source_site", "status_code"),
    [
        ("jobs_gov_hk", 404),
        ("jobs_gov_hk", 410),
        ("hkstp_careers", 404),
        ("hkstp_careers", 410),
    ],
)
async def test_ecosystem_http_detail_404_410_terminal_classification(
    source_site: str,
    status_code: int,
) -> None:
    from uuid import uuid4

    from app.models.crawl_job import CrawlJob
    from app.models.crawl_job_listing import CrawlJobListing
    from app.workflows.generic_source_flows import generic_source_crawl_flow

    engine, session_factory = _make_ecosystem_session_factory()
    try:
        job_id = uuid4()
        connector: Any
        if source_site == "jobs_gov_hk":
            connector = JobsGovHKConnector()
            rows = [
                (
                    "99-99-9999404",
                    "https://www1.jobs.gov.hk/0/en/jobseeker/jobCard/?order=GONE",
                    "Expired Role",
                ),
                (
                    "12-26-0019305",
                    "https://www1.jobs.gov.hk/0/en/jobseeker/jobCard/?order=LIVE",
                    "Cloud Support Engineer(EA)",
                ),
            ]
            ok_html = JOBS_GOV_HK_DETAIL_HTML
        else:
            connector = HKSTPCareersConnector()
            rows = [
                (
                    "9999404",
                    "https://careers.hkstp.org/job/gone/9999404/",
                    "Expired HKSTP Role",
                ),
                (
                    "1371295766",
                    "https://careers.hkstp.org/job/live/1371295766/",
                    "Senior Manager, Business Development",
                ),
            ]
            ok_html = HKSTP_CAREERS_DETAIL_HTML

        with session_factory.begin() as db:
            db.add(
                CrawlJob(
                    id=cast(Any, job_id),
                    source_site=source_site,
                    status="running",
                    trigger_type="manual",
                    request_payload={"crawl_phase": "detail"},
                )
            )
            for rank, (jid, url, title) in enumerate(rows, start=1):
                db.add(
                    CrawlJobListing(
                        id=cast(Any, uuid4()),
                        crawl_job_id=cast(Any, job_id),
                        source_site=source_site,
                        source_job_id=jid,
                        source_url=url,
                        listing_page=1,
                        listing_rank=rank,
                        detail_status="pending",
                        listing_payload={
                            "source_job_id": jid,
                            "source_url": url,
                            "title": title,
                            "has_full_detail": False,
                        },
                    )
                )

        def handler(request: httpx.Request) -> httpx.Response:
            raw_url = str(request.url)
            if "GONE" in raw_url or "9999404" in raw_url:
                return httpx.Response(status_code, text="<html><body>Not Found</body></html>")
            return httpx.Response(200, text=ok_html)

        result = await generic_source_crawl_flow.fn(
            source_site=source_site,
            crawl_phase="detail",
            crawl_job_id=str(job_id),
            session_factory=session_factory,
            connector=connector,
            client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
            sync_meilisearch=False,
            enable_pacing=False,
        )
        assert result["jobs_created"] == 1
        assert result["jobs_failed"] == 0

        with session_factory() as db:
            by_id = {
                row.source_job_id: row
                for row in db.query(CrawlJobListing).filter_by(crawl_job_id=job_id).all()
            }
            assert by_id[rows[0][0]].detail_status == "terminal_unavailable"
            assert by_id[rows[1][0]].detail_status == "completed"
    finally:
        engine.dispose()


@pytest.mark.parametrize("status_code", [404, 410])
async def test_cyberport_browser_detail_404_410_and_large_cloudflare_block(
    monkeypatch: pytest.MonkeyPatch,
    status_code: int,
) -> None:
    from types import SimpleNamespace
    from uuid import uuid4

    from app.models.crawl_job import CrawlJob
    from app.models.crawl_job_listing import CrawlJobListing
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner
    from app.workflows.generic_source_flows import generic_source_crawl_flow

    engine, session_factory = _make_ecosystem_session_factory()
    try:
        job_id = uuid4()
        gone_url = "https://www.cyberport.hk/en/about_cyberport/careers/cp-gone"
        live_url = "https://www.cyberport.hk/en/about_cyberport/careers/cp-2026-101"
        with session_factory.begin() as db:
            db.add(
                CrawlJob(
                    id=cast(Any, job_id),
                    source_site="cyberport",
                    status="running",
                    trigger_type="manual",
                    request_payload={"crawl_phase": "detail"},
                )
            )
            for rank, (jid, url, title) in enumerate(
                [("CP-GONE", gone_url, "Removed Role"), ("CP-2026-101", live_url, "AI Ecosystem")],
                start=1,
            ):
                db.add(
                    CrawlJobListing(
                        id=cast(Any, uuid4()),
                        crawl_job_id=cast(Any, job_id),
                        source_site="cyberport",
                        source_job_id=jid,
                        source_url=url,
                        listing_page=1,
                        listing_rank=rank,
                        detail_status="pending",
                        listing_payload={
                            "source_job_id": jid,
                            "source_url": url,
                            "title": title,
                            "has_full_detail": False,
                        },
                    )
                )

        class _FakePage:
            def __init__(self) -> None:
                self.url = "about:blank"

            def is_closed(self) -> bool:
                return False

            async def wait_for_selector(self, selector: str, timeout: int = 0) -> None:
                del selector, timeout

            async def goto(self, url: str, **_kwargs: Any) -> Any:
                self.url = url
                if "cp-gone" in url:
                    return SimpleNamespace(status=status_code, headers={})
                return SimpleNamespace(status=200, headers={})

            async def content(self) -> str:
                if "cp-gone" in self.url:
                    return "<html><body><h1>404 Not Found</h1></body></html>"
                return CYBERPORT_DETAIL_HTML

            async def close(self) -> None:
                pass

        class _FakeContext:
            async def new_page(self) -> _FakePage:
                return _FakePage()

            async def close(self) -> None:
                pass

        async def fake_enter(runner: GenericBrowserSourceRunner) -> GenericBrowserSourceRunner:
            runner._context = _FakeContext()
            return runner

        monkeypatch.setattr(GenericBrowserSourceRunner, "__aenter__", fake_enter)

        result = await generic_source_crawl_flow.fn(
            source_site="cyberport",
            crawl_phase="detail",
            crawl_job_id=str(job_id),
            session_factory=session_factory,
            connector=CyberportConnector(),
            sync_meilisearch=False,
            enable_pacing=False,
        )
        assert result["jobs_created"] == 1
        assert result["jobs_failed"] == 0
        with session_factory() as db:
            by_id = {
                row.source_job_id: row
                for row in db.query(CrawlJobListing).filter_by(crawl_job_id=job_id).all()
            }
            assert by_id["CP-GONE"].detail_status == "terminal_unavailable"
            assert by_id["CP-2026-101"].detail_status == "completed"
    finally:
        engine.dispose()

    # >15KB Cloudflare Turnstile interstitial bypasses detect_waf_or_block size cutoff,
    # so CyberportConnector must still raise SourceBlockedError.
    large_cf_html = (
        f"<html><head><script>{'a' * 20000}</script></head>"
        "<body><div class='cf-turnstile'></div>"
        "<script src='/cdn-cgi/challenge-platform/h/b/orchestrate/chl_page/v1'></script>"
        "</body></html>"
    )
    large_cf_runner = _StubBrowserRunner(
        {
            "https://www.cyberport.hk/en/news/career_opportunities/": BrowserFetchResult(
                html=large_cf_html,
                final_url="https://www.cyberport.hk/en/news/career_opportunities/",
                status_code=200,
            ),
            live_url: BrowserFetchResult(
                html=large_cf_html,
                final_url=live_url,
                status_code=200,
            ),
        }
    )
    connector = CyberportConnector()
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(500))) as client:
        with pytest.raises(SourceBlockedError) as list_exc:
            await connector.fetch_listing_page(
                client, {"native_id": "all"}, page=1, browser_runner=large_cf_runner
            )
        assert list_exc.value.classification == "waf_challenge"

        with pytest.raises(SourceBlockedError) as detail_exc:
            await connector.fetch_job_detail(
                client,
                {"source_job_id": "CP-2026-101", "source_url": live_url, "title": "AI"},
                browser_runner=large_cf_runner,
            )
        assert detail_exc.value.classification == "waf_challenge"


async def test_ecosystem_soft_404_hub_redirect_and_empty_description_guards() -> None:
    hub_url = "https://www.cyberport.hk/en/news/career_opportunities/"
    detail_url = "https://www.cyberport.hk/en/about_cyberport/careers/cp-expired"
    redirect_runner = _StubBrowserRunner(
        {
            detail_url: BrowserFetchResult(
                html=CYBERPORT_HTML_CARDS,
                final_url=hub_url,
                status_code=200,
            )
        }
    )
    connector = CyberportConnector()
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(500))) as client:
        with pytest.raises(ValueError, match="redirected to listing hub"):
            await connector.fetch_job_detail(
                client,
                {"source_job_id": "cp-expired", "source_url": detail_url, "title": "Expired"},
                browser_runner=redirect_runner,
            )

    with pytest.raises(ValueError, match="empty job description"):
        parse_cyberport_detail(
            "<html><body><h1>Join Cyberport</h1><p>Explore careers.</p></body></html>",
            source_url=detail_url,
            card={"source_job_id": "cp-expired", "title": "Expired"},
        )

    # HKSTP Careers: error h1 + .jobDisplay soft-404 text must raise even if card has snippet
    with pytest.raises(ValueError, match="missing job content"):
        parse_hkstp_careers_detail(
            "<html><body><h1>404 Not Found</h1><div class='jobDisplay'>Sorry, this job is no longer available.</div></body></html>",
            source_url="https://careers.hkstp.org/job/dev/999/",
            card={"source_job_id": "999", "title": "Engineer", "description": "Stale snippet"},
        )

    with pytest.raises(ValueError, match="empty job description"):
        parse_hkstp_careers_detail(
            "<html><body><h1 data-careersite-propertyid='title'>Engineer</h1></body></html>",
            source_url="https://careers.hkstp.org/job/dev/999/",
            card={"source_job_id": "999", "title": "Engineer"},
        )

    # jobs_gov_hk: empty shell table without any populated sections raises ValueError
    with pytest.raises(ValueError, match="empty job description"):
        parse_jobs_gov_hk_detail(
            "<div id='jobOrderTableContainer'><span id='ordNo'>12-26-0019305</span>"
            "<span id='jobTitle'>Cloud Support</span><span id='jobRemark'>-</span></div>",
            source_url="https://www1.jobs.gov.hk/0/en/jobseeker/jobCard/?order=ENC_1",
            card={"source_job_id": "12-26-0019305", "title": "Cloud Support"},
        )


def test_jobs_gov_hk_explicit_usd_vs_bare_dollar_currency_rules() -> None:
    from app.utils.data_mapper import parse_salary_range
    from app.utils.salary_currency import resolve_effective_salary_and_monthly

    explicit_usd_html = JOBS_GOV_HK_DETAIL_HTML.replace(
        "$18,000 - $22,000 per month",
        "US$3,000 - US$4,000 per month",
    )
    usd_detail = parse_jobs_gov_hk_detail(
        explicit_usd_html,
        source_url="https://www1.jobs.gov.hk/0/en/jobseeker/jobCard/?order=ENC_1",
        card={"source_job_id": "12-26-0019305", "title": "Cloud Support Engineer(EA)"},
    )
    assert usd_detail.salary_range == "US$3,000 - US$4,000 per month"
    usd_min, usd_max, usd_ccy = parse_salary_range(usd_detail.salary_range)
    assert (usd_min, usd_max, usd_ccy) == (3000, 4000, "USD")

    usd_proj = resolve_effective_salary_and_monthly(
        salary_label=usd_detail.salary_range,
        salary_min=usd_min,
        salary_max=usd_max,
        salary_currency=usd_ccy,
        source_site="jobs_gov_hk",
    )
    assert usd_proj.salary_currency == "USD"
    assert usd_proj.effective_salary_currency == "USD"
    assert usd_proj.currency_inferred is False

    # Bare $ hourly listing salary preserves None Source Salary Currency and infers HKD Effective
    listing = parse_jobs_gov_hk_listing(JOBS_GOV_HK_LISTING_HTML, page=1)
    hourly_card = listing.cards[1]
    assert hourly_card.salary_range == "$65 per hour"
    h_min, h_max, h_ccy = parse_salary_range(hourly_card.salary_range)
    assert (h_min, h_max, h_ccy) == (65, 65, None)
    h_proj = resolve_effective_salary_and_monthly(
        salary_label=hourly_card.salary_range,
        salary_min=h_min,
        salary_max=h_max,
        salary_currency=h_ccy,
        source_site="jobs_gov_hk",
    )
    assert h_proj.salary_currency is None
    assert h_proj.effective_salary_currency == "HKD"
    assert h_proj.currency_inferred is True


def test_ecosystem_connectors_preserve_classification_paths_employment_labels_and_partial_resilience() -> None:
    # 1. jobs_gov_hk: empTerm with Full-time + Permanent retains both Source Employment Labels + industry path
    jgh_html = JOBS_GOV_HK_DETAIL_HTML.replace(
        "Mon to Fri: 9:00AM-6:00PM",
        "Full-time, Permanent, Mon to Fri: 9:00AM-6:00PM",
    )
    jgh_detail = parse_jobs_gov_hk_detail(
        jgh_html,
        source_url="https://www1.jobs.gov.hk/0/en/jobseeker/jobCard/?order=ENC_1",
        card={
            "source_job_id": "12-26-0019305",
            "title": "Cloud Support Engineer(EA)",
            "source_classification_id": "jobs_gov_hk:all",
            "source_classification_name": "All",
        },
    )
    assert jgh_detail.employment_type == "Full-time"
    jgh_ev = build_generic_canonical_job("jobs_gov_hk", jgh_detail.to_parsed_job()).source_attribute_evidence or {}
    assert [e["raw_label"] for e in jgh_ev["employment_labels"]] == ["Full-time", "Permanent"]
    assert [n["label"] for p in jgh_ev["classification_paths"] for n in p["nodes"]] == [
        "All",
        "Information Technology",
    ]

    # 2. gov_csb: malformed non-dict item skipped cleanly + preserves both target & resolved CSB paths
    csb_feed = parse_csb_feed(
        {
            "common": [
                {
                    "vacancies": [
                        "malformed-entry",
                        {
                            "jobid": 77701,
                            "jobname": "Analyst Programmer II",
                            "deptnamejve": "OGCIO",
                            "iscs": "Y",
                            "pubdate": "2026-12-01",
                        },
                    ]
                }
            ]
        },
        category_native_id="all",
        classification_id="gov_csb:all",
        classification_name="All Government Vacancies",
    )
    assert len(csb_feed.cards) == 1
    csb_hydrated = GovCSBConnector().hydrate_detail_from_listing(csb_feed.cards[0].to_listing_payload())
    assert csb_hydrated is not None
    csb_ev = build_generic_canonical_job("gov_csb", csb_hydrated.to_parsed_job()).source_attribute_evidence or {}
    assert [n["source_classification_id"] for p in csb_ev["classification_paths"] for n in p["nodes"]] == [
        "gov_csb:all",
        "gov_csb:civil_service",
    ]
    assert [e["raw_label"] for e in csb_ev["employment_labels"]] == ["Full-time", "Civil Service"]

    # 3. hkstp: malformed non-dict record skipped cleanly + preserves Job_Industry & Employment_Type/Term
    hkstp_res = parse_hkstp_feed(
        [
            None,
            {
                **HKSTP_OPENDATA_RECORDS[0],
                "Employment_Type": "Full Time",
                "Employment_Term": "Permanent",
            },
        ],
        category_native_id="all",
        classification_id="hkstp:all",
        classification_name="All HKSTP Park Jobs",
    )
    assert len(hkstp_res.cards) == 1
    hkstp_hydrated = HKSTPOpenDataConnector().hydrate_detail_from_listing(hkstp_res.cards[0].to_listing_payload())
    assert hkstp_hydrated is not None
    hkstp_ev = build_generic_canonical_job("hkstp", hkstp_hydrated.to_parsed_job()).source_attribute_evidence or {}
    assert [e["raw_label"] for e in hkstp_ev["employment_labels"]] == ["Full Time", "Permanent"]
    assert [n["label"] for p in hkstp_ev["classification_paths"] for n in p["nodes"]] == [
        "All HKSTP Park Jobs",
        "Information Technology",
    ]

    # 4. hkstp_careers: division & team preserved in classification_paths across listing -> detail
    hc_listing = parse_hkstp_careers_listing(
        HKSTP_CAREERS_LISTING_HTML,
        page=1,
        classification_id="hkstp_careers:all",
        classification_name="All HKSTP Corporate Jobs",
    )
    hc_detail = parse_hkstp_careers_detail(
        HKSTP_CAREERS_DETAIL_HTML,
        source_url=hc_listing.cards[0].source_url,
        card=hc_listing.cards[0].to_listing_payload(),
    )
    hc_ev = build_generic_canonical_job("hkstp_careers", hc_detail.to_parsed_job()).source_attribute_evidence or {}
    assert [n["label"] for p in hc_ev["classification_paths"] for n in p["nodes"]] == [
        "All HKSTP Corporate Jobs",
        "Business Development Division",
        "New Ventures",
    ]

    # 5. cyberport: JSON-LD multi-employmentType & occupationalCategory preserved cleanly
    cp_detail = parse_cyberport_detail(
        """<script type="application/ld+json">{
            "@type":"JobPosting","title":"AI Architect",
            "url":"https://www.cyberport.hk/en/about_cyberport/careers/cp-88",
            "employmentType":["FULL_TIME","CONTRACT"],
            "occupationalCategory":"AI & Data",
            "description":"<p>Design AI supercomputing workflows.</p>"
        }</script>""",
        source_url="https://www.cyberport.hk/en/about_cyberport/careers/cp-88",
        card={
            "source_job_id": "cp-88",
            "source_classification_id": "cyberport:all",
            "source_classification_name": "All Cyberport Careers",
        },
    )
    cp_ev = build_generic_canonical_job("cyberport", cp_detail.to_parsed_job()).source_attribute_evidence or {}
    assert [e["raw_label"] for e in cp_ev["employment_labels"]] == ["FULL_TIME", "CONTRACT"]
    assert [n["label"] for p in cp_ev["classification_paths"] for n in p["nodes"]] == [
        "All Cyberport Careers",
        "AI & Data",
    ]


@pytest.mark.parametrize(
    "cls,data,filters",
    [
        (HKSTPOpenDataConnector, HKSTP_OPENDATA_RECORDS, ["all", "information_technology"]),
        (GovCSBConnector, CSB_FEED_PAYLOAD, ["all", "civil_service", "non_civil_service"]),
    ],
)
async def test_public_feed_one_download_per_run_and_one_refusal_per_run(cls, data, filters):
    import asyncio

    operations = []

    async def handle(request: httpx.Request):
        operations.append(request.method)
        await asyncio.sleep(0)
        if len(operations) == 3:
            return httpx.Response(403, text=CLOUDFLARE_403_HTML)
        return httpx.Response(200, json=data)

    instance = cls()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        for n in (1, 2, 3, 4):
            conn = instance.for_listing_run()
            results = await asyncio.gather(*[
                conn.fetch_listing_page(client, {"native_id": category}, 1)
                for category in filters
            ], return_exceptions=True)
            assert len(operations) == n
            if n == 3:
                assert all(isinstance(x, SourceBlockedError) for x in results)
                continue
            assert all(page.cards for page in results)
            assert {c.source_job_id for c in results[0].cards}.issuperset(
                c.source_job_id for page in results[1:] for c in page.cards
            )
            for page in results:
                for card in page.cards:
                    payload = card.to_listing_payload()
                    detail = conn.hydrate_detail_from_listing(payload)
                    assert detail.description and detail.company_name
                    assert conn.hydrate_detail_from_listing({**payload, "description": " "}) is None


def test_csb_dataset_count_and_validity_across_payload_shapes():
    rows = CSB_FEED_PAYLOAD["common"][0]["vacancies"]
    for shape in ({"vacancies": rows}, {"common": {"vacancies": rows}}):
        result = parse_csb_feed({**shape, "totalCount": len(rows)})
        assert result.total_count == 2
        assert result.cards[0].raw_data["valid_through"] == "2026-12-18"
        assert result.cards[1].raw_data["valid_through"] is None
        with pytest.raises(ValueError, match="total"):
            parse_csb_feed({**shape, "totalCount": 40})
    with pytest.raises(ValueError, match="publication"):
        parse_csb_feed([{**rows[0], "enddate": "2024-12-31"}])
    assert parse_csb_feed({"total": 2, "vacancies": [rows[0], rows[0]]}).total_count == 1


def test_government_result_range_and_final_page_without_selected_marker():
    with pytest.raises(ValueError, match="returned page 1"):
        parse_jobs_gov_hk_listing(JOBS_GOV_HK_LISTING_HTML, page=2)
    last = JOBS_GOV_HK_LISTING_HTML.replace("1 to 20 of 205", "201 to 205 of 205")
    page = parse_jobs_gov_hk_listing(last, page=11)
    assert page.observed_page == 11 and page.cards and not page.has_more
    with pytest.raises(ValueError, match="disagrees"):
        parse_jobs_gov_hk_listing(
            last.replace('value="2">2', 'value="2" selected>2'), page=2
        )


def test_cyberport_only_explicitly_closed_headings_are_terminal():
    from app.sources.connectors.base import VacancyExpiredError

    url = "https://www.cyberport.hk/en/news/career_opportunities/job-1"
    with pytest.raises(VacancyExpiredError, match="explicitly closed"):
        parse_cyberport_detail("<h1>This vacancy has expired.</h1>", source_url=url)
    with pytest.raises(SourceBlockedError):
        parse_cyberport_detail(CLOUDFLARE_403_HTML, source_url=url)
    card = {
        "has_full_detail": True, "description": "a" * 80 + "...", "title": "Test job",
        "source_job_id": "CP-1", "source_url": url,
    }
    assert CyberportConnector().hydrate_detail_from_listing(card) is None


def test_park_tenant_not_confused_with_corporate_employer():
    from app.sources.connectors.ecosystems.hkstp_careers import HKSTP_CAREERS_COMPANY_NAME

    tenant = parse_hkstp_feed(HKSTP_OPENDATA_RECORDS).cards[0]
    assert tenant.company_name != HKSTP_CAREERS_COMPANY_NAME
    detail = parse_hkstp_careers_detail(
        HKSTP_CAREERS_DETAIL_HTML.replace(HKSTP_CAREERS_COMPANY_NAME, "Shared portal"),
        source_url="https://careers.hkstp.org/job/Role/1371295766/",
        fallback_job_id="1371295766", fallback_title="Corporate job",
    )
    assert detail.company_name == HKSTP_CAREERS_COMPANY_NAME
    assert detail.raw_data["source_company_id"] == "hkstp-corporation"
