"""TDD regression tests for Wave 7 boards & ecosystems audit (Issue #443)."""

from __future__ import annotations

import math

import httpx
import pytest

from app.sources.connectors.base import SourceBlockedError
from app.sources.connectors.boards._evidence_helpers import (
    extract_raw_employment_tokens,
    merge_classification_paths,
)
from app.sources.connectors.boards.cpjobs import CPJobsConnector, parse_cpjobs_detail_html
from app.sources.connectors.boards.efinancialcareers import (
    EFinancialCareersConnector,
    parse_efinancialcareers_search_payload,
)
from app.sources.connectors.boards.jobmarket_hk import (
    JobMarketHKConnector,
    parse_jobmarket_hk_detail_payload,
    parse_jobmarket_hk_search_payload,
)
from app.sources.connectors.boards.moovup import parse_moovup_search_payload
from app.sources.connectors.boards.recruit_hk import (
    RecruitHKConnector,
    parse_recruit_hk_detail_html,
    parse_recruit_hk_listing_html,
)
from app.sources.connectors.boards.wantedly import (
    WantedlyHKConnector,
    parse_wantedly_listing_html,
)
from app.sources.connectors.boards.wellfound import (
    WellfoundHKConnector,
    parse_wellfound_detail_html,
    parse_wellfound_listing_html,
)
from app.sources.connectors.ecosystems.cyberport import (
    CyberportConnector,
    parse_cyberport_detail,
)
from app.sources.connectors.ecosystems.gov_csb import format_csb_salary
from app.sources.connectors.ecosystems.hkstp_careers import (
    HKSTPCareersConnector,
    parse_hkstp_careers_detail,
)
from app.sources.connectors.ecosystems.jobs_gov_hk import (
    JobsGovHKConnector,
    _infer_employment_type,
    parse_jobs_gov_hk_detail,
    parse_jobs_gov_hk_listing,
)
from app.sources.contracts import build_generic_canonical_job


def _mock_client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


# ---------------------------------------------------------------------------
# 1. SSRF / URL & path-traversal validation across boards & ecosystems
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_connectors_reject_ssrf_and_off_host_urls() -> None:
    called = False

    def handler(_req: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(200, text="<html></html>")

    async with _mock_client(handler) as client:
        for connector, bad_url in (
            (CPJobsConnector(), "http://127.0.0.1:8000/admin"),
            (CPJobsConnector(), "https://evil.example.com/hk/en/job/123"),
            (EFinancialCareersConnector(), "http://169.254.169.254/latest/meta-data"),
            (WantedlyHKConnector(), "file:///etc/passwd"),
            (HKSTPCareersConnector(), "https://localhost/job/1"),
            (JobsGovHKConnector(), "https://internal.local/jobCard/"),
            (RecruitHKConnector(), "https://evil.example/job-detail/a/b/1"),
            (WellfoundHKConnector(), "https://evil.example/jobs/1"),
            (CyberportConnector(), "https://127.0.0.1/careers/1"),
        ):
            with pytest.raises(ValueError):
                await connector.fetch_job_detail(
                    client, {"source_job_id": "1", "source_url": bad_url}
                )

        # Listing target url_path cannot escape to internal hosts
        with pytest.raises(ValueError):
            await CPJobsConnector().fetch_listing_page(
                client,
                {"native_id": "it", "url_path": "http://127.0.0.1:5432/secret"},
                page=1,
            )

        # Path-traversal source_job_id rejected before building detail URL
        with pytest.raises(ValueError):
            await JobMarketHKConnector().fetch_job_detail(
                client, {"source_job_id": "../../admin/secrets"}
            )
        with pytest.raises(ValueError):
            await WantedlyHKConnector().fetch_job_detail(
                client, {"source_job_id": "123?redirect=http://127.0.0.1"}
            )

    assert called is False


# ---------------------------------------------------------------------------
# 2. _evidence_helpers: non-ASCII Chinese labels, bool skip, case-insensitive prefix
# ---------------------------------------------------------------------------


def test_evidence_helpers_distinct_chinese_slugs_bool_and_case_prefix() -> None:
    paths = merge_classification_paths(
        "jump_mingpao",
        extra=[(None, "餐飲"), (None, "工程")],
        existing=[{"classification_id": "JUMP_MINGPAO:it_tech", "label": "IT"}],
    )
    ids = [p["classification_id"] for p in paths]
    assert len(ids) == 3
    assert len(set(ids)) == 3
    assert ids[0] == "jump_mingpao:it_tech"
    assert "jump_mingpao:unknown" not in ids

    tokens = extract_raw_employment_tokens(True, False, ["Full-time", True, "Contract"])
    assert tokens == ["Full-time", "Contract"]


# ---------------------------------------------------------------------------
# 3. eFinancialCareers: Mapping sectors & malformed/bool meta + salary
# ---------------------------------------------------------------------------


def test_efinancialcareers_handles_mapping_sectors_and_malformed_meta_bool_salary() -> None:
    page = parse_efinancialcareers_search_payload(
        {
            "data": [
                {
                    "jobId": "25000001",
                    "detailsPageUrl": "/jobs-HK-Dev.id25000001",
                    "title": "Quant Developer",
                    "minSalary": True,
                    "maxSalary": math.nan,
                    "sectors": [
                        {"code": "FINTECH", "name": "Fintech"},
                        "INFORMATION_TECHNOLOGY/AI",
                        None,
                    ],
                }
            ],
            "meta": {"currentPage": "", "pageCount": "invalid", "totalResults": True},
        },
        page=1,
        classification_id="efinancialcareers:all_hk",
        classification_name="All HK",
    )
    card = page.cards[0]
    assert card.salary_range is None
    assert card.source_industry_label == "Fintech, Information Technology"
    assert page.observed_page is None
    assert page.total_count is None
    cls_ids = [c["classification_id"] for c in card.raw_data["source_classifications"]]
    assert "efinancialcareers:FINTECH" in cls_ids
    assert not any("{" in cid for cid in cls_ids)


# ---------------------------------------------------------------------------
# 4. JobMarket HK, Recruit HK, Wellfound: evidence preservation & bool/NaN guards
# ---------------------------------------------------------------------------


def test_jobmarket_hk_preserves_evidence_and_guards_bool_nan_salary() -> None:
    page = parse_jobmarket_hk_search_payload(
        {
            "data": [
                {
                    "_id": "jm-1",
                    "jobTitle": "Cloud Engineer",
                    "jobIndustry": "11",
                    "employmentTypeList": ["full-time", "contract"],
                    "salaryFrom": True,
                    "salaryTo": float("nan"),
                }
            ]
        },
        page=1,
        classification_id="jobmarket_hk:all_hk",
        classification_name="All Hong Kong Jobs",
    )
    card = page.cards[0]
    assert card.salary_range is None
    assert card.raw_data["employment_types"] == ["full-time", "contract"]

    detail = parse_jobmarket_hk_detail_payload(
        {
            "success": True,
            "data": {
                "_id": "jm-1",
                "jobTitle": "Cloud Engineer",
                "jobIndustry": "11",
                "employmentTypeList": ["full-time", "contract"],
                "jobDesc1": "<p>Manage cloud clusters.</p>",
            },
        },
        fallback_card=card.to_listing_payload(),
    )
    ev = build_generic_canonical_job("jobmarket_hk", detail.to_parsed_job()).source_attribute_evidence or {}
    assert [e["raw_label"] for e in ev["employment_labels"]] == ["full-time", "contract"]
    assert [n["source_classification_id"] for p in ev["classification_paths"] for n in p["nodes"]] == [
        "jobmarket_hk:all_hk",
        "jobmarket_hk:11",
    ]


def test_recruit_hk_preserves_evidence_and_non_weakref_client() -> None:
    listing_html = """<html><body><table>
      <tr class="box JobGrid" id="R1001">
        <td><a class="title" href="/job-detail/co/dev/R1001">Python Dev</a></td>
      </tr>
    </table></body></html>"""
    page = parse_recruit_hk_listing_html(
        listing_html,
        classification_id="recruit_hk:26000",
        classification_name="Information Technology (IT)",
    )
    assert page.cards[0].raw_data["source_classifications"][0]["classification_id"] == "recruit_hk:26000"

    detail_html = """<html><head><script type="application/ld+json">{
      "@type": "JobPosting",
      "title": "Python Dev",
      "url": "https://www.recruit.com.hk/job-detail/co/dev/R1001",
      "employmentType": ["FULL_TIME", "PERMANENT"],
      "occupationalCategory": "Software Development",
      "description": "<p>Build backend services.</p>"
    }</script></head><body></body></html>"""
    detail = parse_recruit_hk_detail_html(
        detail_html,
        source_url="https://www.recruit.com.hk/job-detail/co/dev/R1001",
        fallback_card=page.cards[0].to_listing_payload(),
    )
    ev = build_generic_canonical_job("recruit_hk", detail.to_parsed_job()).source_attribute_evidence or {}
    assert [e["raw_label"] for e in ev["employment_labels"]] == ["FULL_TIME", "PERMANENT"]
    assert [n["label"] for p in ev["classification_paths"] for n in p["nodes"]] == [
        "Information Technology (IT)",
        "Software Development",
    ]


def test_wellfound_preserves_evidence_and_guards_bool_timestamp_pagination() -> None:
    next_payload = {
        "props": {
            "pageProps": {
                "apolloState": {
                    "data": {
                        "ROOT_QUERY": {
                            "talent": {
                                "seoLandingPageJobSearchResults": {
                                    "pageCount": True,
                                    "totalJobCount": False,
                                }
                            }
                        },
                        "StartupResult:1": {
                            "id": "1",
                            "name": "Acme AI",
                            "highlightedJobListings": [{"__ref": "JobListingSearchResult:99"}],
                        },
                        "JobListingSearchResult:99": {
                            "id": "99",
                            "slug": "ml-eng",
                            "title": "ML Engineer",
                            "jobType": "full_time",
                            "primaryRoleTitle": "Machine Learning Engineer",
                            "liveStartAt": True,
                        },
                    }
                }
            }
        }
    }
    import json

    html = f'<html><head><script id="__NEXT_DATA__" type="application/json">{json.dumps(next_payload)}</script></head></html>'
    page = parse_wellfound_listing_html(
        html,
        page=1,
        classification_id="wellfound:all_hk",
        classification_name="All HK",
    )
    assert page.total_count is None
    assert page.cards[0].posted_date is None

    detail_html = """<html><head><script type="application/ld+json">{
      "@type": "JobPosting",
      "title": "ML Engineer",
      "url": "https://wellfound.com/jobs/99-ml-eng",
      "employmentType": "FULL_TIME",
      "description": "<p>Train models at scale.</p>"
    }</script></head></html>"""
    detail = parse_wellfound_detail_html(
        detail_html,
        source_url="https://wellfound.com/jobs/99-ml-eng",
        fallback_card=page.cards[0].to_listing_payload(),
    )
    ev = build_generic_canonical_job("wellfound", detail.to_parsed_job()).source_attribute_evidence or {}
    assert [e["mapped_type_code"] for e in ev["employment_labels"]] == ["full_time", "full_time"]
    assert "FULL_TIME" in [e["raw_label"] for e in ev["employment_labels"]]
    assert [n["label"] for p in ev["classification_paths"] for n in p["nodes"]] == [
        "All HK",
        "Machine Learning Engineer",
    ]


# ---------------------------------------------------------------------------
# 5. Moovup, Wantedly, GovCSB bool pagination / salary guards
# ---------------------------------------------------------------------------


def test_moovup_wantedly_and_csb_reject_bool_and_non_positive_numbers() -> None:
    mv_page = parse_moovup_search_payload(
        {
            "data": {
                "job_search": {
                    "total": True,
                    "result": [{"_id": "mv1", "job_name": "Chef"}],
                }
            }
        }
    )
    assert mv_page.total_count is None

    w_next = {
        "props": {
            "pageProps": {
                "__apollo": {
                    "graphqlGatewayInitialState": {
                        "ROOT_QUERY": {
                            "projectIndexPageJobPostIndex": {
                                'searchedJobPosts({"pageNumber":1})': {
                                    "totalCount": True,
                                    "jobPosts": [
                                        {"jobPost": {"__ref": "JobPost:1"}}
                                    ],
                                }
                            }
                        },
                        "JobPost:1": {"id": "1", "title": "Engineer"},
                    }
                }
            }
        }
    }
    import json

    w_page = parse_wantedly_listing_html(
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(w_next)}</script>'
    )
    assert w_page.total_count is None

    assert format_csb_salary({"minpaym": True, "ccym": "HKD$"}) is None
    assert format_csb_salary({"minpaym": 0, "ccym": "HKD$"}) is None
    assert format_csb_salary({"minpaym": float("nan"), "ccym": "HKD$"}) is None


# ---------------------------------------------------------------------------
# 6. jobs_gov_hk: sentinel card salary fallback, _infer_employment_type, listing evidence
# ---------------------------------------------------------------------------


def test_jobs_gov_hk_only_matches_identical_printed_orders_and_exact_portal_links():
    from app.job_intelligence.source_attributes.recapture import ConfirmedOrder

    order = "32-26-0123456"
    prefix = "https://www1.jobs.gov.hk/0/en/jobseeker/jobCard/?order="
    old_url = prefix + "a" * 59 + "%3D&from=joblist&page=2"
    new_url = prefix + "b" * 59 + "%3D&from=joblist&page=2"
    old = {
        "source_site": "jobs_gov_hk", "order_no": order, "order_no_raw": order + " EN",
        "source_job_id": order, "source_url": old_url, "canonical_job_url": old_url,
        "title": "Engineer", "description": "Build software", "company_name": "Office",
        "source_company_id": "example", "location": "Hong Kong", "salary_range": "$44000",
    }
    current = {**old, "source_url": new_url, "canonical_job_url": new_url}
    match = ConfirmedOrder.compare(old, current)
    assert match and match.number == order and match.page == "2"
    for key in old.keys() - {"source_url", "canonical_job_url"}:
        assert ConfirmedOrder.compare(old, {**current, key: None}) is None
    for printed in ("", order + " 34-26-9999999", order + "0", "34-26-9999999", {}, True):
        assert ConfirmedOrder.compare(old, {**current, "order_no_raw": printed}) is None
    assert ConfirmedOrder.compare(old, {**current, "canonical_job_url": old_url}) is None

    def reference(url):
        return {
            "source_site": "jobs_gov_hk", "method": "source_parser", "mapping_id": "jobs_gov_hk-generic-v1",
            "evidence_refs": [{"kind": "jobs_gov_hk_job_posting", "source_job_id": order, "source_url": url}],
        }

    assert match.match_reference(reference(new_url), reference(old_url))
    assert not match.match_reference(reference(old_url), reference(new_url))
    for address in (
        old_url + "#extra", old_url + "&order=other", old_url.replace("joblist", "other"),
        old_url.replace("www1.jobs.gov.hk", "www1.jobs.gov.hk.example.test"),
        old_url.replace("https://", "http://"), old_url.replace("jobCard/", "jobCard/other/"),
        old_url.replace("order=", "order=&x="), old_url.replace("%3D", ""),
    ):
        assert not match.match_reference(reference(new_url), reference(address))
        assert ConfirmedOrder.compare(old, {**current, "source_url": address, "canonical_job_url": address}) is None
    assert not match.match_reference(reference(new_url), reference(old_url.replace("page=2", "page=7")))
    assert not match.match_reference(reference(new_url), {"evidence_refs": []})
    assert not match.match_reference({**reference(new_url), "mapping_id": "other"}, reference(old_url))


def test_jobs_gov_hk_detail_salary_sentinel_fallback_and_employment_priority() -> None:
    assert _infer_employment_type("Full-time, $65 per hour") == "Full-time"
    assert _infer_employment_type("$65 per hour") == "Part-time"
    assert _infer_employment_type("Internship, $8,000 per month") == "Internship"

    html = """<html><body><div id="jobOrderTableContainer">
      <span id="ordNo">12-26-0019305</span>
      <span id="jobTitle">Data Analyst</span>
      <span id="empName">Gov Partner</span>
      <span id="locDesc">Central</span>
      <span id="indsDesc">IT</span>
      <span id="jobRemark">Build dashboards.</span>
      <span id="eduRemark">Degree.</span>
      <span id="empTerm">Full-time, $25,000 - $30,000 per month</span>
    </div></body></html>"""
    detail = parse_jobs_gov_hk_detail(
        html,
        source_url="https://www1.jobs.gov.hk/0/en/jobseeker/jobCard/?order=1",
        card={"source_job_id": "12-26-0019305", "salary_range": "-"},
    )
    assert detail.salary_range == "$25,000 - $30,000 per month"
    assert detail.employment_type == "Full-time"

    qv_html = """<html><body>
      <div class="row item" data-jobcard="/0/en/jobseeker/jobCard/?order=ENC_1">
        <div class="d-flex justify-content-between"><div>Clerk</div></div>
        <div class="menu_icon icon_salary">$15,000 per month</div>
        <input id="ord_no_1" type="hidden" value="12-26-0019306" />
      </div>
    </body></html>"""
    qv = parse_jobs_gov_hk_listing(
        qv_html,
        classification_id="jobs_gov_hk:jobtype_3",
        classification_name="Clerk",
    )
    assert qv.cards[0].raw_data["source_classifications"][0]["classification_id"] == "jobs_gov_hk:jobtype_3"
    assert qv.cards[0].raw_data["employment_types"] == ["Full-time"]


# ---------------------------------------------------------------------------
# 7. Large WAF challenge & soft-404 parity in detail parsers
# ---------------------------------------------------------------------------


def test_detail_parsers_reject_large_waf_and_soft_404_pages() -> None:
    large_cf = "<html><body><div>Verify you are human</div>" + ("x" * 20000) + "</body></html>"
    for parser, url in (
        (parse_cpjobs_detail_html, "https://www.cpjobs.com/hk/en/job/dev-123"),
        (parse_cyberport_detail, "https://www.cyberport.hk/en/news/career_opportunities/cp-1"),
        (parse_hkstp_careers_detail, "https://careers.hkstp.org/job/Dev/123/"),
        (parse_jobs_gov_hk_detail, "https://www1.jobs.gov.hk/0/en/jobseeker/jobCard/?order=1"),
    ):
        with pytest.raises(SourceBlockedError):
            parser(large_cf, source_url=url)

    soft_404 = "<html><body><main><p>This job is no longer available and has been closed.</p></main></body></html>"
    with pytest.raises(ValueError):
        parse_hkstp_careers_detail(
            soft_404,
            source_url="https://careers.hkstp.org/job/Dev/123/",
            card={"source_job_id": "123", "title": "Dev", "description": "Old summary"},
        )
    with pytest.raises(ValueError):
        parse_cyberport_detail(
            soft_404,
            source_url="https://www.cyberport.hk/en/news/career_opportunities/cp-1",
            card={"source_job_id": "cp-1", "title": "Dev", "description": "Old summary"},
        )
