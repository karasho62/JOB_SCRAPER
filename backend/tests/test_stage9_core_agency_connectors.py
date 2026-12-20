"""Offline unit tests for Stage 9 Core 5 HK Recruitment Agency connectors (Issue #351, ADR-0012)."""

from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Any

import httpx
import pytest

from app.sources.connectors import get_connector
from app.sources.connectors.agencies.hays import HaysHKConnector
from app.sources.connectors.agencies.michael_page import MichaelPageHKConnector
from app.sources.connectors.agencies.randstad import RandstadHKConnector
from app.sources.connectors.agencies.robert_half import RobertHalfHKConnector
from app.sources.connectors.agencies.robert_walters import RobertWaltersHKConnector
from app.sources.connectors.base import SourceBlockedError


# ---------------------------------------------------------------------------
# Realistic HTML / JSON fixtures mirrored from live HK agency responses
# ---------------------------------------------------------------------------

MICHAEL_PAGE_LISTING_P1_HTML = """<!doctype html>
<html>
<head><title>IT jobs in Hong Kong | Michael Page</title></head>
<body>
  <span class="total-search no-of-jobs">35</span>
  <ul>
    <li class="views-row">
      <div class="job-tile search-job-tile">
        <div class="job-title" id="1850826">
          <h3>
            <a href="/job-detail/senior-python-engineer-fintech/ref/jn-122026-7159314">
              Senior Python Engineer (Hybrid)
            </a>
          </h3>
        </div>
        <div class="job-properties">
          <div class="job-location">Quarry Bay</div>
          <div class="job-contract-type">Permanent</div>
          <div class="job-salary">HK$55,000 - HK$70,000 per month</div>
        </div>
        <div class="job-summary">
          <div class="job_advert__job-summary-text">
            <p>Build scalable backend services for a fast-growing HK fintech.</p>
          </div>
        </div>
        <div class="bullet_points">
          <div class="job_advert__job-desc-bullet-points">
            <ul><li>Hybrid working arrangement</li></ul>
          </div>
        </div>
      </div>
    </li>
    <li class="views-row">
      <div class="job-tile search-job-tile">
        <div class="job-title" id="1850827">
          <h3>
            <a href="/job-detail/cloud-architect/ref/jn-122026-7159315">Cloud Architect</a>
          </h3>
        </div>
        <div class="job-properties">
          <div class="job-location">Central</div>
          <div class="job-contract-type">Contract</div>
          <div class="job-salary">HK$80,000 per month</div>
        </div>
      </div>
    </li>
  </ul>
  <nav class="pager">
    <a href="/jobs/it?page=1">Show more jobs</a>
  </nav>
</body>
</html>
"""

MICHAEL_PAGE_LISTING_P2_HTML = """<!doctype html>
<html>
<body>
  <span class="total-search no-of-jobs">35</span>
  <ul>
    <li class="views-row">
      <div class="job-tile search-job-tile">
        <div class="job-title" id="1850999">
          <h3>
            <a href="/job-detail/data-engineer/ref/jn-122026-7159999">Data Engineer</a>
          </h3>
        </div>
        <div class="job-properties">
          <div class="job-location">Kowloon</div>
          <div class="job-contract-type">Permanent</div>
        </div>
      </div>
    </li>
  </ul>
</body>
</html>
"""

MICHAEL_PAGE_DETAIL_HTML = """<!doctype html>
<html>
<head><title>Senior Python Engineer | Michael Page</title></head>
<body>
  <div class="job-title">
    <h1 class="job-apply-job-title"><span>Senior Python Engineer (Hybrid)</span></h1>
  </div>
  <div class="job-salary">HK$55,000 - HK$70,000 per month</div>
  <div class="job_advert__job-desc-bullet-points">
    <ul><li>Modern Python 3.12 + FastAPI stack</li><li>Hybrid WFH policy</li></ul>
  </div>
  <div class="job_advert__job-desc-company">
    <p>Our client is a licensed virtual bank expanding its Hong Kong engineering hub.</p>
  </div>
  <div class="job_advert__job-desc-role">
    <ul><li>Architect high-throughput APIs and data pipelines.</li></ul>
  </div>
  <div class="job_advert__job-desc-candidate">
    <ul><li>5+ years Python experience.</li></ul>
  </div>
  <div class="job_advert__job-desc-deal">
    <p>Competitive package with 20 days annual leave.</p>
  </div>
  <dl>
    <dt>Function</dt><dd>Information Technology</dd>
    <dt>Specialisation</dt><dd>Software Development</dd>
    <dt>What is your area of specialisation?</dt><dd>Banking &amp; Financial Services</dd>
    <dt>Location</dt><dd>Quarry Bay</dd>
    <dt>Job Type:</dt><dd>Permanent</dd>
    <dt>Consultant name</dt><dd>Hannah Lee</dd>
    <dt>Consultant phone</dt><dd>+852 25306110</dd>
    <dt>Job Reference</dt><dd>JN-122026-7159314</dd>
  </dl>
  <a href="mailto:hannahlee@michaelpage.com.hk">Email Hannah</a>
</body>
</html>
"""


def _build_hays_ssr_html() -> str:
    token_payload = json.dumps(
        {
            "status": "HAYS_200",
            "data": {
                "token": "fake-jwt-token",
                "userSession": "fake-session-123",
            },
        }
    )
    jobs_payload = json.dumps(
        {
            "status": "HAYS_200",
            "data": {
                "result": {
                    "resultCount": 25,
                    "nextPageToken": "NEXT_TOKEN_PAGE_2",
                    "jobs": [
                        {
                            "title": "Cyber Resilience Manager",
                            "description": "<div>Lead cyber resilience across HK banking systems.</div>",
                            "department": "Technology",
                            "employmentTypes": ["PERMANENT"],
                            "location": "HongKong",
                            "trackingUrl": "https://www.hays.com.hk/job-detail/JOB_5182277",
                            "publishDate": {"year": 2026, "month": 11, "day": 28},
                            "applicationEmails": {"emails": ["elsa.lam@hays.com.hk"]},
                            "compensationAmountMin": {"currencyCode": "HKD", "units": 75000},
                            "compensationAmountMax": {"currencyCode": "HKD", "units": 95000},
                            "filterableCustomFields": {
                                "JobRef": {"values": ["1291284"]},
                                "JobId": {"values": ["JOB_5182277"]},
                                "JobOwnerName": {"values": ["Elsa Lam"]},
                                "xCategory": {"values": ["Technology"]},
                                "xSpecialism": {"values": ["Technology"]},
                                "xIndustry": {"values": ["Banking & Financial Services"]},
                                "xLocationDescription": {"values": ["HongKong"]},
                                "CompensationType": {"values": ["monthly"]},
                                "xReleaseDate": {"values": ["2026-11-28"]},
                                "xjobType": {"values": ["P"]},
                                "FlexibleWorking": {"values": ["True"]},
                            },
                        }
                    ],
                }
            },
        }
    )
    state = {
        "https://mapi.hays.com.au/jobportalapi/ext/ns/hkg/en/jobportal/usermanagement/create/v1/token": token_payload,
        "https://mapi.hays.com.au/jobportalapi/int/s/hkg/en/jobportal/job/browse/v1/jobsv2main": jobs_payload,
    }
    encoded = (
        json.dumps(state)
        .replace("&", "&a;")
        .replace('"', "&q;")
        .replace("'", "&s;")
        .replace("<", "&l;")
        .replace(">", "&g;")
    )
    return f"""<!doctype html>
<html>
<head><title>Jobs in Hong Kong | Hays</title></head>
<body>
  <div class="job-container">
    <div class="job-descp">
      <h3>
        <a href="https://www.hays.com.hk/job-detail/cyber-resilience-manager-hongkong_1291284?applyId=JOB_5182277&amp;lang=en">
          Cyber Resilience Manager
        </a>
      </h3>
    </div>
  </div>
  <script id="serverApp-state" type="application/json">{encoded}</script>
</body>
</html>
"""


HAYS_DETAIL_HTML = """<!doctype html>
<html>
<head>
  <title>Cyber Resilience Manager | Hays</title>
  <script type="application/ld+json">
  {
    "@context": "http://schema.org",
    "@type": "JobPosting",
    "title": "Cyber Resilience Manager",
    "url": "https://www.hays.com.hk/job-detail/cyber-resilience-manager-hongkong_1291284",
    "datePosted": "2026-11-28",
    "description": "<div>Your new company</div><div>Major financial group in HK. Contact Billy Lo at billy.lo@hays.com.hk.</div> #1291284 - Elsa Lam",
    "industry": "Banking & Financial Services",
    "employmentType": "Permanent",
    "hiringOrganization": {"@type": "Organization", "name": "Hays Hong Kong"},
    "baseSalary": {
      "@type": "MonetaryAmount",
      "currency": "doller",
      "value": {"@type": "QuantitativeValue", "minValue": 75000, "maxValue": 95000, "unitText": "MONTH"}
    }
  }
  </script>
</head>
<body>
  <h1>Cyber Resilience Manager</h1>
  <div class="summary">
    <div>Job Type</div><div>Permanent</div>
    <div>Industry</div><div>Banking &amp; Financial Services</div>
    <div>Location</div><div>HongKong</div>
    <div>Specialism</div><div>Technology</div>
    <div>Ref:</div><div>1291284</div>
  </div>
</body>
</html>
"""

RANDSTAD_LISTING_P1_HTML = """<!doctype html>
<html>
<body>
  <h1 class="sortbar__count">45 jobs found for information technology</h1>
  <ul>
    <li class="cards__item" data-rs-card="true">
      <div class="cards__header">
        <h3 class="cards__title">
          <a class="cards__link" href="/jobs/assistant-digital-transformation-manager_hong-kong_47860068/">
            assistant digital transformation manager - ai / data
          </a>
        </h3>
        <button id="fav-47860068" type="button"></button>
      </div>
      <ul class="cards__meta">
        <li class="cards__meta-item">
          <svg aria-label="job type of role"><use xlink:href="#briefcase"></use></svg>permanent
        </li>
        <li class="cards__meta-item">
          <svg aria-label="renumeration indication of role"><use xlink:href="#salary"></use></svg>HK$55,000 - HK$70,000 per month
        </li>
      </ul>
      <div class="cards__description">Lead AI and data transformation initiatives in Hong Kong.</div>
      <div class="cards__footer">
        <span class="cards__date">posted 4 december 2026</span>
      </div>
    </li>
  </ul>
  <nav class="pagination">
    <a href="/jobs/s-information-technology/page-2/">2</a>
  </nav>
</body>
</html>
"""

RANDSTAD_LISTING_P2_HTML = """<!doctype html>
<html>
<body>
  <h1 class="sortbar__count">45 jobs found for information technology</h1>
  <ul>
    <li class="cards__item" data-rs-card="true">
      <h3 class="cards__title">
        <a class="cards__link" href="/jobs/cloud-security-engineer_hong-kong_47860111/">
          cloud security engineer
        </a>
      </h3>
      <ul class="cards__meta">
        <li class="cards__meta-item">
          <svg aria-label="job type of role"><use xlink:href="#briefcase"></use></svg>contract
        </li>
      </ul>
    </li>
  </ul>
</body>
</html>
"""

RANDSTAD_DETAIL_HTML = """<!doctype html>
<html>
<head>
  <script type="application/ld+json">
  {
    "@context": "http://schema.org",
    "@type": "JobPosting",
    "title": "Assistant Digital Transformation Manager - AI / Data",
    "datePosted": "2026-12-04T10:00:16+0000",
    "description": "<p>about the company. Leading regional enterprise.</p><p>about the job. Drive AI roadmap.</p>",
    "employmentType": "FULL_TIME",
    "hiringOrganization": {"@type": "Organization", "name": "Randstad Hong Kong"},
    "identifier": {"@type": "PropertyValue", "name": "Randstad Hong Kong", "value": "91M0277384_3848736154084685416"},
    "industry": "information technology",
    "baseSalary": {
      "@type": "MonetaryAmount",
      "currency": "HKD",
      "value": {"@type": "QuantitativeValue", "minValue": "55000", "maxValue": "70000", "unitText": "MONTH"}
    },
    "jobLocation": {"@type": "Place", "address": {"@type": "PostalAddress", "addressLocality": "Hong Kong", "addressCountry": "HK"}}
  }
  </script>
</head>
<body>
  <h1>assistant digital transformation manager - ai / data.</h1>
  <div class="meta-content">
    <ul class="content-block__list">
      <li class="cards__meta-item behat-location">hong kong</li>
      <li class="cards__meta-item behat-salary">HK$55,000 - HK$70,000 per month</li>
      <li class="cards__meta-item behat-jobType"><a href="/jobs/permanent/">permanent</a></li>
      <li class="cards__meta-item behat-hours">full-time</li>
    </ul>
    <ul class="meta-content__list">
      <li class="behat-specialism"><div class="text--alternative">specialism</div><a href="/jobs/s-information-technology/">information technology</a></li>
      <li class="behat-subSpecialism"><div class="text--alternative">sub specialism</div><a href="/jobs/s-information-technology/ss-data/">data &amp; ai</a></li>
      <li class="behat-referenceNumber"><div class="text--alternative">reference number</div>91M0277384_3848736154084685416</li>
    </ul>
  </div>
  <div class="person__info">
    <h3 class="person__name">adyson yau</h3>
    <ul class="contact-details">
      <li><a href="mailto:adyson.yau@randstad.com.hk?subject=ref%2091M0277384">adyson.yau@randstad.com.hk</a></li>
    </ul>
  </div>
</body>
</html>
"""

ROBERT_HALF_LISTING_P1_HTML = """<!doctype html>
<html>
<body>
  <div id="joblistings">
    <rhcl-job-card job-id="67030-0013551453-hken" variant="card">
      <a href="https://www.roberthalf.com/hk/en/job/yau-tsim-mong-district/oracle-erp-business-analyst/67030-0013551453-hken" slot="headline">
        Oracle ERP Business Analyst (Finance &amp; Procurement)
      </a>
      <ul slot="job-info">
        <li data-subslot="location">Yau Tsim Mong District, Yau Tsim Mong District</li>
        <li data-subslot="worksite">remote</li>
        <li data-subslot="type">Contract</li>
        <li data-subslot="salary">60000 - 80000 HKD / Monthly</li>
        <li data-subslot="copy">&lt;p&gt;&lt;strong&gt;The Company&lt;/strong&gt;&lt;/p&gt;&lt;p&gt;Established HK enterprise.&lt;/p&gt;</li>
        <li data-subslot="date">2026-12-04T04:14:35Z</li>
      </ul>
    </rhcl-job-card>
  </div>
  <div id="jobpagination">
    <rhcl-pagination current="1" total-items="39" variant="numbered">
      <a href="https://www.roberthalf.com/hk/en/jobs?lobid=RHT&amp;pagenumber=2" slot="next">2</a>
    </rhcl-pagination>
  </div>
</body>
</html>
"""

ROBERT_HALF_LISTING_P2_HTML = """<!doctype html>
<html>
<body>
  <div id="joblistings">
    <rhcl-job-card job-id="67010-0013559999-hken" variant="card">
      <a href="https://www.roberthalf.com/hk/en/job/central/software-architect/67010-0013559999-hken" slot="headline">
        Software Architect
      </a>
      <ul slot="job-info">
        <li data-subslot="location">Central, Hong Kong</li>
        <li data-subslot="worksite">hybrid</li>
        <li data-subslot="type">Permanent</li>
      </ul>
    </rhcl-job-card>
  </div>
  <div id="jobpagination">
    <rhcl-pagination current="2" total-items="39" variant="numbered">
      <a href="https://www.roberthalf.com/hk/en/jobs?lobid=RHT" slot="previous">1</a>
    </rhcl-pagination>
  </div>
</body>
</html>
"""

ROBERT_HALF_DETAIL_HTML = r"""<!doctype html>
<html>
<body>
  <h1>Oracle ERP Business Analyst (Finance &amp; Procurement) | Robert Half</h1>
  <script>
    aemSettings.rh_job_search.jobDetails = JSON.parse('{\x22jobDetailsResponse\x22:{\x22data\x22:{\x22jobs\x22:[{\x22unique_job_number\x22:\x2267030\u002D0013551453\u002Dhken\x22,\x22sf_jo_number\x22:\x2267030\u002D0013551453\x22,\x22jobtitle\x22:\x22Oracle ERP Business Analyst (Finance \x26 Procurement)\x22,\x22description\x22:\x22<p><span style=\\\x22text\u002Ddecoration:underline;\\\x22>The Role</span></p><p>Implement Oracle ERP in 香港.</p>\x22,\x22date_posted\x22:\x222026\u002D12\u002D04T04:14:35Z\x22,\x22lob_code\x22:\x22RHT\x22,\x22functional_role\x22:\x22Business Analyst\x22,\x22emptype\x22:\x22Contracting\x22,\x22city\x22:\x22Yau Tsim Mong District\x22,\x22stateprovince\x22:\x22Yau Tsim Mong District\x22,\x22branch\x22:\x22Hong Kong\x22,\x22industry\x22:\x22IT\x22,\x22rh_contact_email\x22:\x22Soey.Ho@roberthalf.com.hk\x22,\x22response_email\x22:\x22Soey.Ho@rhihk.aplitrak.com\x22,\x22payrate_min\x22:\x2260000\x22,\x22payrate_max\x22:\x2280000\x22,\x22payrate_period\x22:\x22Monthly\x22,\x22salary_currency\x22:\x22HKD\x22,\x22remote\x22:\x22On\u002Dsite\x22,\x22job_detail_url\x22:\x22https:\/\/www.roberthalf.com\/hk\/en\/job\/yau-tsim-mong-district\/oracle-erp-business-analyst\/67030-0013551453-hken\x22}]}}}');
  </script>
</body>
</html>
"""

ROBERT_WALTERS_LISTING_HTML = """<!doctype html>
<html>
<head><title>Technology Jobs in Hong Kong | Robert Walters</title></head>
<body>
  <div class="search-results__count">42 jobs found</div>
  <article class="job-card" data-job-id="RW-2026-901">
    <h2>
      <a class="job-card__title" href="/technology/jobs/head-of-engineering-901234.html">
        Head of Engineering
      </a>
    </h2>
    <div class="job-card__location">Central, Hong Kong</div>
    <div class="job-card__salary">HK$110,000 - HK$140,000 per month</div>
    <div class="job-card__type">Permanent</div>
    <time datetime="2026-12-03">3 Dec 2026</time>
    <p class="job-card__summary">Lead platform engineering for an international brokerage. Hybrid working.</p>
    <span class="job-ref">Ref: RW-2026-901</span>
  </article>
  <nav class="pagination">
    <a class="pagination__next" rel="next" href="/technology/jobs.html?page=2">Next</a>
  </nav>
</body>
</html>
"""

ROBERT_WALTERS_DETAIL_HTML = """<!doctype html>
<html>
<head>
  <title>Head of Engineering | Robert Walters Hong Kong</title>
  <script type="application/ld+json">
  {
    "@context": "https://schema.org",
    "@type": "JobPosting",
    "title": "Head of Engineering",
    "url": "https://www.robertwalters.com.hk/technology/jobs/head-of-engineering-901234.html",
    "datePosted": "2026-12-03",
    "description": "<p>Direct a 40-person regional engineering organization in Central.</p>",
    "industry": "Financial Services",
    "employmentType": "FULL_TIME",
    "identifier": {"@type": "PropertyValue", "value": "RW-2026-901"},
    "hiringOrganization": {"@type": "Organization", "name": "Robert Walters Hong Kong"},
    "baseSalary": {
      "@type": "MonetaryAmount",
      "currency": "HKD",
      "value": {"@type": "QuantitativeValue", "minValue": 110000, "maxValue": 140000, "unitText": "MONTH"}
    },
    "jobLocation": {"@type": "Place", "address": {"@type": "PostalAddress", "addressLocality": "Central", "addressCountry": "HK"}}
  }
  </script>
</head>
<body>
  <h1>Head of Engineering</h1>
  <div class="consultant-card">
    <h3 class="consultant-card__name">Marcus Chan</h3>
    <a href="mailto:marcus.chan@robertwalters.com.hk">Email consultant</a>
  </div>
</body>
</html>
"""

PERIMETERX_403_JSON = json.dumps(
    {
        "appId": "PXu13guDVZ",
        "jsClientSrc": "//client.perimeterx.net/PXu13guDVZ/main.min.js",
        "blockScript": "//captcha.perimeterx.net/PXu13guDVZ/captcha.js",
        "altBlockScript": "https://captcha.px-cloud.net/PXu13guDVZ/captcha.js",
    }
)

PERIMETERX_200_HTML = """<!doctype html>
<html>
<head><title>Access to this page has been denied</title></head>
<body>
  <div id="px-captcha"></div>
  <p>Press &amp; Hold to confirm you are a human (and not a bot).</p>
</body>
</html>
"""


@dataclass(frozen=True)
class _FakeBrowserFetchResult:
    html: str
    final_url: str
    status_code: int = 200


class _FakeBrowserRunner:
    def __init__(self, responses: dict[str, _FakeBrowserFetchResult]) -> None:
        self._responses = responses
        self.calls: list[tuple[str, str | None]] = []

    async def fetch_page(
        self,
        url: str,
        *,
        wait_selector: str | None = None,
    ) -> _FakeBrowserFetchResult:
        self.calls.append((url, wait_selector))
        if url in self._responses:
            return self._responses[url]
        for key, val in self._responses.items():
            if key in url:
                return val
        raise AssertionError(f"Unexpected browser URL: {url}")


# ---------------------------------------------------------------------------
# 1. Registry & ADR-0012 invariants across all 5 core agencies
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source_site", "expected_cls", "expected_brand"),
    [
        ("michael_page", MichaelPageHKConnector, "Michael Page"),
        ("hays", HaysHKConnector, "Hays"),
        ("randstad", RandstadHKConnector, "Randstad"),
        ("robert_half", RobertHalfHKConnector, "Robert Half"),
        ("robert_walters", RobertWaltersHKConnector, "Robert Walters"),
    ],
)
def test_registry_resolves_core_agency_connectors(
    source_site: str,
    expected_cls: type[Any],
    expected_brand: str,
) -> None:
    connector = get_connector(source_site)
    assert isinstance(connector, expected_cls)
    assert connector.source_site == source_site
    assert connector.resolved_agency_name() == expected_brand

    cats = connector.categories()
    assert len(cats) >= 4
    native_ids = [c.native_id for c in cats]
    assert len(native_ids) == len(set(native_ids))
    assert all(c.country_code == "HK" for c in cats)


# ---------------------------------------------------------------------------
# 2. Michael Page HK
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_michael_page_listing_pagination_and_detail() -> None:
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        if "/job-detail/" in str(request.url):
            return httpx.Response(200, text=MICHAEL_PAGE_DETAIL_HTML)
        if request.url.params.get("page") == "1":
            return httpx.Response(200, text=MICHAEL_PAGE_LISTING_P2_HTML)
        return httpx.Response(200, text=MICHAEL_PAGE_LISTING_P1_HTML)

    connector = MichaelPageHKConnector()
    target = {"native_id": "it"}

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        p1 = await connector.fetch_listing_page(client, target, page=1)
        assert len(p1.cards) == 2
        assert p1.has_more is True
        assert p1.next_page == 2
        assert p1.total_count == 35

        first = p1.cards[0]
        assert first.source_job_id == "JN-122026-7159314"
        assert first.company_name == "Michael Page"
        assert first.source_industry_label is None
        assert first.source_classification_id == "michael_page:it"
        assert first.source_classification_name == "Information Technology"
        assert first.location == "Quarry Bay"
        assert first.employment_type == "Permanent"
        assert first.salary_range == "HK$55,000 - HK$70,000 per month"
        assert first.work_arrangement == "Hybrid"
        assert first.raw_data["source_company_id"] == "agency"
        assert first.raw_data["job_ref"] == "JN-122026-7159314"
        assert first.raw_data["agency_sector"] == "Information Technology"

        p2 = await connector.fetch_listing_page(client, target, page=2)
        assert len(p2.cards) == 1
        assert p2.cards[0].source_job_id == "JN-122026-7159999"
        assert p2.has_more is False
        assert p2.next_page is None
        assert any("page=1" in u for u in seen_urls)

        detail = await connector.fetch_job_detail(client, first.to_listing_payload())
        assert detail.company_name == "Michael Page"
        assert detail.source_industry_label is None
        assert detail.source_job_id == "JN-122026-7159314"
        assert detail.source_classification_id == "michael_page:it"
        assert detail.source_classification_name == "Information Technology"
        assert detail.raw_data["source_company_id"] == "agency"
        assert detail.raw_data["job_ref"] == "JN-122026-7159314"
        assert detail.raw_data["consultant_name"] == "Hannah Lee"
        assert detail.raw_data["consultant_email"] == "hannahlee@michaelpage.com.hk"
        assert detail.raw_data["agency_sector"] == "Information Technology"
        assert detail.raw_data["client_sector"] == "Banking & Financial Services"
        assert "source_industry_label" not in detail.to_parsed_job()
        assert detail.description and "licensed virtual bank" in detail.description


# ---------------------------------------------------------------------------
# 3. Hays HK
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_hays_ssr_state_cursor_pagination_and_detail() -> None:
    posted_headers: list[dict[str, str]] = []
    posted_bodies: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and "jobsv2" in str(request.url):
            posted_headers.append(dict(request.headers))
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(
                200,
                json={
                    "status": "HAYS_200",
                    "data": {
                        "result": {
                            "resultCount": 25,
                            "nextPageToken": None,
                            "jobs": [
                                {
                                    "title": "Platform Security Architect",
                                    "description": "<p>Design cloud security controls.</p>",
                                    "trackingUrl": "https://www.hays.com.hk/job-detail/JOB_5189999",
                                    "filterableCustomFields": {
                                        "JobRef": {"values": ["1299999"]},
                                        "JobId": {"values": ["JOB_5189999"]},
                                        "JobOwnerName": {"values": ["Billy Lo"]},
                                        "xLocationDescription": {"values": ["HongKong"]},
                                        "xjobType": {"values": ["C"]},
                                    },
                                }
                            ],
                        }
                    },
                },
            )
        if "/job-detail/" in str(request.url):
            return httpx.Response(200, text=HAYS_DETAIL_HTML)
        return httpx.Response(200, text=_build_hays_ssr_html())

    connector = HaysHKConnector()
    target = {"native_id": "Technology"}

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        p1 = await connector.fetch_listing_page(client, target, page=1)
        assert len(p1.cards) == 1
        assert p1.has_more is True
        assert p1.next_page == 2
        assert p1.total_count == 25

        card = p1.cards[0]
        assert card.source_job_id == "1291284"
        assert card.source_url == "https://www.hays.com.hk/job-detail/cyber-resilience-manager-hongkong_1291284"
        assert card.company_name == "Hays"
        assert card.source_industry_label is None
        assert card.location == "Hong Kong"
        assert card.employment_type == "Permanent"
        assert card.salary_range == "HKD 75,000 - 95,000 per month"
        assert card.work_arrangement == "Hybrid"
        assert card.source_classification_id == "hays:Technology"
        assert card.source_classification_name == "Technology"
        assert card.raw_data["source_company_id"] == "agency"
        assert card.raw_data["job_ref"] == "1291284"
        assert card.raw_data["consultant_name"] == "Elsa Lam"
        assert card.raw_data["consultant_email"] == "elsa.lam@hays.com.hk"
        assert card.raw_data["agency_sector"] == "Technology"

        p2 = await connector.fetch_listing_page(client, target, page=2)
        assert len(p2.cards) == 1
        assert p2.cards[0].source_job_id == "1299999"
        assert p2.cards[0].employment_type == "Contract"
        assert p2.has_more is False
        assert posted_bodies[0]["pageToken"] == "NEXT_TOKEN_PAGE_2"
        assert posted_bodies[0]["specialismId"] == "Technology"
        assert posted_headers[0]["authorization"] == "Bearer fake-jwt-token"
        assert posted_headers[0]["x-session"] == "fake-session-123"

        detail = await connector.fetch_job_detail(client, card.to_listing_payload())
        assert detail.company_name == "Hays"
        assert detail.source_industry_label is None
        assert detail.salary_range == "HKD 75000 - 95000 per month"
        assert detail.location == "Hong Kong"
        assert detail.raw_data["source_company_id"] == "agency"
        assert detail.raw_data["job_ref"] == "1291284"
        assert detail.raw_data["consultant_name"] == "Elsa Lam"
        assert detail.raw_data["consultant_email"] == "elsa.lam@hays.com.hk"
        assert detail.raw_data["client_sector"] == "Banking & Financial Services"
        assert "source_industry_label" not in detail.to_parsed_job()


def test_hays_html_fallback_without_transfer_state() -> None:
    html = """
    <div class="job-container">
      <div class="job-descp">
        <h3><a href="https://www.hays.com.hk/job-detail/vp-legal-hongkong_1292042?applyId=JOB_5183564">VP Legal</a></h3>
        <p>Senior legal counsel role</p>
      </div>
      <p class="location"><span>HongKong</span></p>
    </div>
    """
    connector = HaysHKConnector()
    result = connector.parse_listing_html(
        html,
        classification_native_id="LegalXHRLegal",
        classification_label="Legal",
        page=1,
    )
    assert len(result.cards) == 1
    assert result.cards[0].source_job_id == "1292042"
    assert result.cards[0].company_name == "Hays"
    assert result.cards[0].location == "Hong Kong"
    assert result.cards[0].source_industry_label is None


# ---------------------------------------------------------------------------
# 4. Randstad HK
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_randstad_listing_pagination_and_detail() -> None:
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        if "_47860068" in str(request.url):
            return httpx.Response(200, text=RANDSTAD_DETAIL_HTML)
        if "/page-2/" in str(request.url):
            return httpx.Response(200, text=RANDSTAD_LISTING_P2_HTML)
        return httpx.Response(200, text=RANDSTAD_LISTING_P1_HTML)

    connector = RandstadHKConnector()
    target = {"native_id": "information_technology"}

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        p1 = await connector.fetch_listing_page(client, target, page=1)
        assert len(p1.cards) == 1
        assert p1.has_more is True
        assert p1.next_page == 2
        assert p1.total_count == 45

        card = p1.cards[0]
        assert card.source_job_id == "47860068"
        assert card.company_name == "Randstad"
        assert card.source_industry_label is None
        assert card.employment_type == "permanent"
        assert card.salary_range == "HK$55,000 - HK$70,000 per month"
        assert card.posted_date == "4 december 2026"
        assert card.source_classification_id == "randstad:information_technology"
        assert card.source_classification_name == "Information Technology"
        assert card.raw_data["source_company_id"] == "agency"
        assert card.raw_data["agency_sector"] == "Information Technology"

        p2 = await connector.fetch_listing_page(client, target, page=2)
        assert len(p2.cards) == 1
        assert p2.cards[0].source_job_id == "47860111"
        assert p2.has_more is False
        assert any("/jobs/s-information-technology/page-2/" in u for u in seen_urls)

        detail = await connector.fetch_job_detail(client, card.to_listing_payload())
        assert detail.company_name == "Randstad"
        assert detail.source_industry_label is None
        assert detail.source_job_id == "47860068"
        assert detail.title == "Assistant Digital Transformation Manager - AI / Data"
        assert detail.raw_data["source_company_id"] == "agency"
        assert detail.raw_data["job_ref"] == "91M0277384_3848736154084685416"
        assert detail.raw_data["consultant_name"] == "adyson yau"
        assert detail.raw_data["consultant_email"] == "adyson.yau@randstad.com.hk"
        assert detail.raw_data["agency_sector"] == "Information Technology"
        assert detail.raw_data["sub_specialism"] == "data & ai"
        assert "source_industry_label" not in detail.to_parsed_job()


# ---------------------------------------------------------------------------
# 5. Robert Half HK
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_robert_half_listing_pagination_and_aem_detail() -> None:
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        if "/hk/en/job/" in str(request.url):
            return httpx.Response(200, text=ROBERT_HALF_DETAIL_HTML)
        if request.url.params.get("pagenumber") == "2":
            return httpx.Response(200, text=ROBERT_HALF_LISTING_P2_HTML)
        return httpx.Response(200, text=ROBERT_HALF_LISTING_P1_HTML)

    connector = RobertHalfHKConnector()
    target = {"native_id": "RHT"}

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        p1 = await connector.fetch_listing_page(client, target, page=1)
        assert len(p1.cards) == 1
        assert p1.has_more is True
        assert p1.next_page == 2
        assert p1.total_count == 39

        card = p1.cards[0]
        assert card.source_job_id == "67030-0013551453-hken"
        assert card.company_name == "Robert Half"
        assert card.source_industry_label is None
        assert card.location == "Yau Tsim Mong District"
        assert card.work_arrangement == "Remote"
        assert card.employment_type == "Contract"
        assert card.salary_range == "60000 - 80000 HKD / Monthly"
        assert card.description and "Established HK enterprise." in card.description
        assert card.source_classification_id == "robert_half:RHT"
        assert card.source_classification_name == "Technology"
        assert card.raw_data["source_company_id"] == "agency"
        assert card.raw_data["job_ref"] == "67030-0013551453"
        assert card.raw_data["agency_sector"] == "Technology"

        p2 = await connector.fetch_listing_page(client, target, page=2)
        assert len(p2.cards) == 1
        assert p2.cards[0].work_arrangement == "Hybrid"
        assert p2.has_more is False
        assert any("lobid=RHT" in u and "pagenumber=2" in u for u in seen_urls)

        detail = await connector.fetch_job_detail(client, card.to_listing_payload())
        assert detail.company_name == "Robert Half"
        assert detail.source_industry_label is None
        assert detail.title == "Oracle ERP Business Analyst (Finance & Procurement)"
        assert detail.location == "Yau Tsim Mong District, Hong Kong"
        assert detail.employment_type == "Contract"
        assert detail.work_arrangement == "On-site"
        assert detail.description and "Implement Oracle ERP in 香港." in detail.description
        assert detail.raw_data["source_company_id"] == "agency"
        assert detail.raw_data["job_ref"] == "67030-0013551453"
        assert detail.raw_data["consultant_email"] == "Soey.Ho@roberthalf.com.hk"
        assert detail.raw_data["agency_sector"] == "Technology"
        assert detail.raw_data["client_sector"] == "IT"
        assert "source_industry_label" not in detail.to_parsed_job()


# ---------------------------------------------------------------------------
# 6. Robert Walters HK (browser-backed + PerimeterX / WAF block handling)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_robert_walters_browser_listing_and_detail() -> None:
    runner = _FakeBrowserRunner(
        {
            "https://www.robertwalters.com.hk/jobs.html?q=&specialization=tech-transformation": _FakeBrowserFetchResult(
                html=ROBERT_WALTERS_LISTING_HTML,
                final_url="https://www.robertwalters.com.hk/jobs.html?q=&specialization=tech-transformation",
            ),
            "https://www.robertwalters.com.hk/technology/jobs/head-of-engineering-901234.html": _FakeBrowserFetchResult(
                html=ROBERT_WALTERS_DETAIL_HTML,
                final_url="https://www.robertwalters.com.hk/technology/jobs/head-of-engineering-901234.html",
            ),
        }
    )
    connector = RobertWaltersHKConnector()
    target = {"native_id": "technology"}

    async with httpx.AsyncClient() as client:
        p1 = await connector.fetch_listing_page(
            client,
            target,
            page=1,
            browser_runner=runner,  # type: ignore[arg-type]
        )
        assert len(p1.cards) == 1
        assert p1.has_more is True
        assert p1.next_page == 2
        assert p1.total_count == 42

        card = p1.cards[0]
        assert card.source_job_id == "RW-2026-901"
        assert card.company_name == "Robert Walters"
        assert card.source_industry_label is None
        assert card.location == "Central, Hong Kong"
        assert card.salary_range == "HK$110,000 - HK$140,000 per month"
        assert card.employment_type == "Permanent"
        assert card.work_arrangement == "Hybrid"
        assert card.source_classification_id == "robert_walters:technology"
        assert card.source_classification_name == "Technology & Transformation"
        assert card.raw_data["source_company_id"] == "agency"
        assert card.raw_data["job_ref"] == "RW-2026-901"
        assert card.raw_data["agency_sector"] == "Technology & Transformation"

        detail = await connector.fetch_job_detail(
            client,
            card.to_listing_payload(),
            browser_runner=runner,  # type: ignore[arg-type]
        )
        assert detail.company_name == "Robert Walters"
        assert detail.source_industry_label is None
        assert detail.title == "Head of Engineering"
        assert detail.raw_data["source_company_id"] == "agency"
        assert detail.raw_data["job_ref"] == "RW-2026-901"
        assert detail.raw_data["consultant_name"] == "Marcus Chan"
        assert detail.raw_data["consultant_email"] == "marcus.chan@robertwalters.com.hk"
        assert detail.raw_data["agency_sector"] == "Technology & Transformation"
        assert detail.raw_data["client_sector"] == "Financial Services"
        assert "source_industry_label" not in detail.to_parsed_job()
        assert len(runner.calls) == 2


def test_robert_walters_json_ld_listing_fallback() -> None:
    html = """<!doctype html>
    <html>
    <head>
      <script type="application/ld+json">
      {
        "@context": "https://schema.org",
        "@type": "ItemList",
        "itemListElement": [
          {
            "@type": "JobPosting",
            "title": "VP Quantitative Risk",
            "url": "https://www.robertwalters.com.hk/banking/jobs/vp-quant-risk-556677.html",
            "identifier": "RW-556677",
            "hiringOrganization": {"@type": "Organization", "name": "Confidential Bank"},
            "industry": "Investment Banking",
            "jobLocationType": "TELECOMMUTE",
            "description": "<p>Quantitative risk role in Hong Kong.</p>"
          }
        ]
      }
      </script>
    </head>
    <body></body>
    </html>
    """
    connector = RobertWaltersHKConnector()
    result = connector.parse_listing_html(
        html,
        classification_native_id="banking_financial_services",
        classification_label="Banking & Financial Services",
        page=1,
    )
    assert len(result.cards) == 1
    card = result.cards[0]
    assert card.company_name == "Robert Walters"
    assert card.source_industry_label is None
    assert card.source_job_id == "RW-556677"
    assert card.work_arrangement == "Remote"
    assert card.raw_data["source_company_id"] == "agency"


@pytest.mark.asyncio
async def test_robert_walters_raises_source_blocked_on_perimeterx_403_json() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            403,
            text=PERIMETERX_403_JSON,
            headers={"content-type": "application/json"},
        )

    connector = RobertWaltersHKConnector()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(SourceBlockedError) as exc_info:
            await connector.fetch_listing_page(client, {"native_id": "technology"}, page=1)
        assert exc_info.value.source_site == "robert_walters"
        assert exc_info.value.http_status == 403


@pytest.mark.asyncio
async def test_robert_walters_raises_source_blocked_on_browser_perimeterx_challenge() -> None:
    runner = _FakeBrowserRunner(
        {
            "https://www.robertwalters.com.hk/jobs.html?q=&specialization=tech-transformation": _FakeBrowserFetchResult(
                html=PERIMETERX_200_HTML,
                final_url="https://www.robertwalters.com.hk/jobs.html?q=&specialization=tech-transformation",
                status_code=200,
            )
        }
    )
    connector = RobertWaltersHKConnector()
    async with httpx.AsyncClient() as client:
        with pytest.raises(SourceBlockedError) as exc_info:
            await connector.fetch_listing_page(
                client,
                {"native_id": "technology"},
                page=1,
                browser_runner=runner,  # type: ignore[arg-type]
            )
        assert exc_info.value.source_site == "robert_walters"
        assert exc_info.value.classification == "waf_challenge"


def test_robert_walters_live_aem_search_result_cards_and_pagination() -> None:
    aem_html = """<!doctype html><html><body>
      <div class="search-result">
        <div class="search-result-title">
          <h3><a href="https://www.robertwalters.com.hk/accountingfinance/jobs/financialaccounting/1923924-accountant.html">Accountant | MNC</a></h3>
        </div>
        <input data-advert-id="1923924" name="advertId" type="hidden"/>
        <div class="search-result-attributes">
          <p class="result-attrib"><span class="attribute-label">Salary:</span><span class="attribute-value">HKD30,000 - HKD35,000 per month</span></p>
          <p class="result-attrib"><span class="attribute-label">Location:</span><span class="attribute-value">Central and Western District</span></p>
          <p class="result-attrib"><span class="attribute-label">Date Posted:</span><span class="attribute-value">4 December 2026</span></p>
        </div>
        <div class="search-result-description">Reputable MNC seeking an Accountant.</div>
      </div>
      <ul class="searchResults-pagination-list">
        <li class="searchResults-pagination-item is-active">1</li>
        <li class="searchResults-pagination-item">2</li>
      </ul>
    </body></html>"""
    connector = RobertWaltersHKConnector()
    res = connector.parse_listing_html(
        aem_html,
        classification_native_id="accounting_finance",
        classification_label="Accounting & Finance",
        page=1,
    )
    assert len(res.cards) == 1
    assert res.has_more is True
    assert res.cards[0].source_job_id == "1923924"
    assert res.cards[0].salary_range == "HKD30,000 - HKD35,000 per month"
    assert res.cards[0].location == "Central and Western District"
    assert res.cards[0].posted_date == "4 December 2026"
    assert res.cards[0].company_name == "Robert Walters"
    assert res.cards[0].source_industry_label is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "connector",
    [
        MichaelPageHKConnector(),
        HaysHKConnector(),
        RandstadHKConnector(),
        RobertHalfHKConnector(),
    ],
)
async def test_http_agencies_raise_source_blocked_on_cloudflare_challenge(
    connector: Any,
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            403,
            text="<html><head><title>Just a moment...</title></head><body>cf-browser-verification</body></html>",
            headers={"cf-mitigated": "challenge"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(SourceBlockedError) as exc_info:
            await connector.fetch_listing_page(client, {"native_id": "all"}, page=1)
        assert exc_info.value.source_site == connector.source_site
        assert exc_info.value.classification == "waf_challenge"


@pytest.mark.asyncio
async def test_hays_deep_resume_uses_only_current_client_cursor_and_stops_at_end():
    connector = HaysHKConnector()
    target = {"native_id": "Technology"}
    calls = []

    def handle(request):
        key = request.headers["x-test"]
        if request.method == "GET":
            calls.append((key, 1))
            html = _build_hays_ssr_html().replace("fake-session-123", f"session-{key}")
            return httpx.Response(200, text=html)
        assert request.headers["x-session"] == f"session-{key}"
        number = int(json.loads(request.content)["pageToken"].rsplit("_", 1)[1])
        calls.append((key, number))
        return httpx.Response(200, json={"data": {"result": {
            "jobs": [{"title": f"QA page {number}", "trackingUrl": f"https://example.test/{number}"}],
            "nextPageToken": f"TOKEN_{number+1}" if number < 5 else None,
        }}})

    def client(key):
        return httpx.AsyncClient(transport=httpx.MockTransport(handle), headers={"X-Test": key})

    async with client("a") as a, client("b") as b:
        assert (await connector.fetch_listing_page(a, target, page=1)).has_more
        fourth = await connector.fetch_listing_page(b, target, page=4)
        assert fourth.cards[0].title == "QA page 4"
        assert (await connector.fetch_listing_page(a, target, page=2)).cards[0].title == "QA page 2"
        assert not (await connector.fetch_listing_page(b, target, page=5)).has_more
        assert not (await connector.fetch_listing_page(b, target, page=6)).cards
    assert calls == [("a", 1), ("b", 1), ("b", 2), ("b", 3), ("b", 4), ("a", 2), ("b", 5)]


@pytest.mark.asyncio
@pytest.mark.parametrize("broken", ["repeated", "missing_jobs"])
async def test_hays_rejects_stalled_cursor_or_broken_pagination_instead_of_empty_page(broken):
    calls = []

    def respond(request):
        if request.method == "GET":
            return httpx.Response(200, text=_build_hays_ssr_html())
        calls.append(request)
        result = {"nextPageToken": "NEXT_TOKEN_PAGE_2"}
        if broken == "repeated":
            result["jobs"] = [{"title": "QA"}]
        return httpx.Response(200, json={"data": {"result": result}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(ValueError, match="Hays pagination"):
            await HaysHKConnector().fetch_listing_page(client, {"native_id": "Technology"}, page=4)
    assert len(calls) == 1


def test_core_agencies_stop_on_non_advancing_rel_next_or_active_page():
    mp_html = """<!doctype html><html><body>
      <ul><li class="views-row"><div class="job-tile">
        <div class="job-title"><h3><a href="/job-detail/eng/ref/jn-1">Engineer</a></h3></div>
      </div></li></ul>
      <ul class="pager">
        <li class="pager__item is-active"><a href="?page=0"><span class="visually-hidden">Current page</span>1</a></li>
        <li class="pager__item--next"><a rel="next" href="/jobs/it?page=1">Next</a></li>
      </ul>
    </body></html>"""
    mp_res = MichaelPageHKConnector().parse_listing_html(
        mp_html,
        classification_native_id="it",
        classification_label="IT",
        page=2,
    )
    assert mp_res.has_more is False

    rs_html = """<!doctype html><html><body>
      <li class="cards__item"><a class="cards__link" href="/jobs/eng_12345/">Engineer</a></li>
      <ul class="pagination">
        <li class="active"><span>1</span></li>
        <li><a rel="next" href="/jobs/page-2/">Next</a></li>
      </ul>
    </body></html>"""
    rs_res = RandstadHKConnector().parse_listing_html(
        rs_html,
        classification_native_id="it",
        classification_label="IT",
        page=2,
    )
    assert rs_res.has_more is False


@pytest.mark.parametrize(
    ("connector_cls", "requested_url", "final_url", "html"),
    [
        (
            MichaelPageHKConnector,
            "https://www.michaelpage.com.hk/job-detail/role-a/ref/jn-122026-1111111",
            "https://www.michaelpage.com.hk/job-detail/role-b/ref/jn-122026-2222222",
            "<html><head><script type='application/ld+json'>{\"@type\":\"JobPosting\",\"title\":\"Other\"}</script></head></html>",
        ),
        (
            HaysHKConnector,
            "https://www.hays.com.hk/job-detail/JOB_1111111",
            "https://www.hays.com.hk/job-detail/JOB_2222222",
            "<html><head><script type='application/ld+json'>{\"@type\":\"JobPosting\",\"title\":\"Other\"}</script></head></html>",
        ),
        (
            RobertHalfHKConnector,
            "https://www.roberthalf.com/hk/en/job/central/role-a/67030-0011111111-hken",
            "https://www.roberthalf.com/hk/en/job/central/role-b/67030-0022222222-hken",
            "<html><head><script type='application/ld+json'>{\"@type\":\"JobPosting\",\"title\":\"Other\"}</script></head></html>",
        ),
    ],
)
def test_core_agencies_reject_detail_redirect_to_different_job_id(
    connector_cls, requested_url, final_url, html
):
    connector = connector_cls()
    with pytest.raises(ValueError, match="redirected to a different job ID"):
        connector.parse_detail_html(
            html,
            card={"source_job_id": "111", "source_url": requested_url, "title": "Role A"},
            source_url=final_url,
        )


def test_robert_half_aem_detail_rejects_mismatched_unique_job_number():
    aem_payload = json.dumps(
        {
            "jobDetailsResponse": {
                "data": {
                    "jobs": [
                        {
                            "unique_job_number": "67030-0022222222-hken",
                            "jobtitle": "Wrong Job",
                            "description": "<p>Different role</p>",
                        }
                    ]
                }
            }
        }
    )
    html = f"<script>aemSettings.rh_job_search.jobDetails = JSON.parse('{aem_payload}');</script>"
    with pytest.raises(ValueError, match="redirected to a different job ID"):
        RobertHalfHKConnector().parse_detail_html(
            html,
            card={
                "source_job_id": "67030-0011111111-hken",
                "source_url": "https://www.roberthalf.com/hk/en/job/central/a/67030-0011111111-hken",
                "title": "Expected Job",
            },
            source_url="https://www.roberthalf.com/hk/en/job/central/a/67030-0011111111-hken",
        )


def test_agency_counts_identity_and_card_fields_survive_optimized_parsing():
    args = {"classification_native_id": "it", "classification_label": "IT", "page": 1}
    mp = MichaelPageHKConnector().parse_listing_html(
        MICHAEL_PAGE_LISTING_P1_HTML.replace(">35<", ">Showing 1–30 of 1,024 jobs<"), **args,
    )
    assert mp.total_count == 1024 and mp.next_page == 2
    assert mp.cards[0].company_name == "Michael Page"
    rs = RandstadHKConnector().parse_listing_html(
        RANDSTAD_LISTING_P1_HTML.replace("renumeration indication of role", "pay")
        .replace("HK$", "HKD").replace("</svg>", "<path d='M0 0'/></svg>"), **args,
    )
    assert rs.total_count == 45 and rs.next_page == 2
    card = rs.cards[0]
    assert card.source_job_id == "47860068"
    assert card.salary_range and "HKD55,000" in card.salary_range
    assert card.employment_type and card.employment_type.lower() == "permanent"
    rh = RobertHalfHKConnector()
    result = rh.parse_listing_html(ROBERT_HALF_LISTING_P1_HTML, **args)
    assert result.cards[0].employment_type == "Contract"
    assert result.cards[0].salary_range == "60000 - 80000 HKD / Monthly"
    with pytest.raises(ValueError, match="different jobs"):
        rh.parse_listing_html(ROBERT_HALF_LISTING_P1_HTML.replace(
            'job-id="67030-0013551453-hken"', 'job-id="67030-0013551499-hken"'
        ), **args)


@pytest.mark.asyncio
@pytest.mark.parametrize("empty", [True, False])
async def test_hays_rejects_empty_middle_or_cursor_loop_before_publication(empty):
    calls = []

    def respond(request):
        if request.method == "GET":
            return httpx.Response(200, text=_build_hays_ssr_html())
        calls.append(json.loads(request.content)["pageToken"])
        token = "B" if len(calls) == 1 else "NEXT_TOKEN_PAGE_2"
        jobs = [] if empty else [{"title": f"Engineer {len(calls)}"}]
        return httpx.Response(200, json={"data": {"result": {"jobs": jobs, "nextPageToken": token}}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(ValueError, match="no usable jobs" if empty else "did not advance"):
            await HaysHKConnector().fetch_listing_page(client, {"native_id": "Technology"}, page=3)
    assert calls == (["NEXT_TOKEN_PAGE_2"] if empty else ["NEXT_TOKEN_PAGE_2", "B"])


@pytest.mark.asyncio
async def test_robert_walters_reuses_tab_but_rejects_unchanged_click():
    class Runner:
        def can_continue_pagination(self, base_url, page):
            return page == 2

        async def click_pagination_item(self, **kwargs):
            assert "li.job-card" in kwargs["wait_selector"]
            assert ".rw-job-card" in kwargs["wait_selector"]
            return _FakeBrowserFetchResult(
                html=ROBERT_WALTERS_LISTING_HTML.replace(
                    '<nav class="pagination">', '<nav class="pagination"><span class="active">1</span>'
                ), final_url=kwargs["base_url"],
            )

    async with httpx.AsyncClient() as client:
        with pytest.raises(ValueError, match="returned page 1"):
            await RobertWaltersHKConnector().fetch_listing_page(
                client, {"native_id": "technology"}, page=2, browser_runner=Runner(),
            )
