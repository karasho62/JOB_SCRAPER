"""Wave 5 TDD regressions for Source Classification Path, Source Employment Label, and detail guards in Adecco, Hays, Robert Half, and Robert Walters."""

from __future__ import annotations

from typing import Any, cast

import pytest

from app.job_intelligence.source_attributes.adapters import GenericSourceEvidenceAdapter
from app.sources.connectors.agencies.adecco_hk import AdeccoHKConnector
from app.sources.connectors.agencies.hays import HaysHKConnector
from app.sources.connectors.agencies.robert_half import RobertHalfHKConnector
from app.sources.connectors.agencies.robert_walters import RobertWaltersHKConnector


def _extract_labels(source_site: str, payload: dict[str, Any]) -> tuple[list[str], list[str]]:
    ev = GenericSourceEvidenceAdapter(source_site).extract(payload, provenance=cast(Any, "detail"))
    cls_labels = [node.label for path in ev.classification_paths for node in path.nodes]
    emp_labels = [item.raw_label for item in ev.employment_labels if item.raw_label is not None]
    return cls_labels, emp_labels


def test_adecco_hk_preserves_category_hierarchy_and_employment_labels() -> None:
    connector = AdeccoHKConnector()
    listing = connector.parse_listing_response(
        {
            "jobs": [
                {
                    "jobId": "AD-100",
                    "jobTitle": "Cloud Architect",
                    "jobCategoryId": "CAT_IT",
                    "jobCategoryTitle": "IT & Telecom",
                    "jobSubCategoryId": "SUB_CLOUD",
                    "jobSubCategoryTitle": "Cloud & Infra",
                    "contractTypeTitle": "Permanent",
                    "jobType": "Full-time",
                    "salaryCurrency": "HKD",
                    "minsalary": 80000,
                    "maxsalary": 100000,
                    "salaryTimeScale": "PERMONTH",
                }
            ],
            "pagination": {"total": 1},
        },
        target_native_id="it",
        target_label="Information Technology",
        page=1,
    )
    card_payload = listing.cards[0].to_listing_payload()
    cls_labels, emp_labels = _extract_labels("adecco_hk", card_payload)
    assert "Cloud & Infra" in cls_labels
    assert "IT & Telecom" in cls_labels
    assert emp_labels == ["Permanent", "Full-time"]

    detail = connector.parse_detail_response(
        {
            "success": True,
            "jobId": "AD-100",
            "jobName": "Cloud Architect",
            "jobDescription": "<p>Architect multi-region cloud platforms in Hong Kong.</p>",
            "jobCategoryId": "CAT_IT",
            "jobCategoryTitle": "IT & Telecom",
            "jobSubCategoryId": "SUB_CLOUD",
            "jobSubCategoryTitle": "Cloud & Infra",
            "contractTypeTitle": "Permanent",
            "employmentTypeTitle": "Full-time",
        },
        card=card_payload,
    )
    detail_cls, detail_emp = _extract_labels("adecco_hk", detail.to_parsed_job())
    assert "Cloud & Infra" in detail_cls
    assert "IT & Telecom" in detail_cls
    assert detail_emp == ["Permanent", "Full-time"]


def test_hays_preserves_multi_employment_types_classification_paths_and_soft_404_guard() -> None:
    connector = HaysHKConnector()
    listing, _next_token = connector.parse_api_jobs_payload(
        {
            "jobs": [
                {
                    "id": "H-1",
                    "title": "DevSecOps Lead",
                    "detailUrl": "https://www.hays.com.hk/job-detail/devsecops_12345?applyId=JOB_12345",
                    "employmentTypes": ["PERM", "CONTRACT"],
                    "filterableCustomFields": {
                        "xjobType": {"values": ["P"]},
                        "xCategory": {"values": ["Cyber Security"]},
                        "xSpecialism": {"values": ["TECH_SEC"]},
                        "xSubSpecialism": {"values": ["Cloud Security"]},
                    },
                }
            ],
            "nextPageToken": None,
        },
        classification_native_id="Technology",
        classification_label="Technology",
        page=1,
    )
    card_payload = listing.cards[0].to_listing_payload()
    cls_labels, emp_labels = _extract_labels("hays", card_payload)
    assert "Technology" in cls_labels
    assert "Cyber Security" in cls_labels
    assert "Cloud Security" in cls_labels
    assert emp_labels == ["Permanent", "Contract"]

    detail_html = """<!doctype html><html><head>
      <script type="application/ld+json">{
        "@type": "JobPosting",
        "title": "DevSecOps Lead",
        "description": "<p>Lead DevSecOps automation and cloud security controls.</p>",
        "employmentType": ["FULL_TIME", "CONTRACTOR"],
        "occupationalCategory": "Information Security",
        "url": "https://www.hays.com.hk/job-detail/devsecops_12345?applyId=JOB_12345"
      }</script>
    </head><body>
      <h1>DevSecOps Lead</h1>
      <div class="summary">
        <div>Specialism: Cyber Security</div>
        <div>Sub-specialism: Cloud Security</div>
        <div>Job Type: Contract</div>
      </div>
    </body></html>"""
    detail = connector.parse_detail_html(
        detail_html,
        card=card_payload,
        source_url="https://www.hays.com.hk/job-detail/devsecops_12345?applyId=JOB_12345",
    )
    detail_cls, detail_emp = _extract_labels("hays", detail.to_parsed_job())
    assert "Technology" in detail_cls
    assert "Information Security" in detail_cls
    assert "Cloud Security" in detail_cls
    assert detail_emp == ["Contract", "FULL_TIME", "CONTRACTOR", "Permanent"]

    soft_404 = """<!doctype html><html>
      <head><title>404 - Page not found</title></head>
      <body><h1>Sorry, this job is no longer available</h1></body>
    </html>"""
    with pytest.raises(ValueError, match="unavailable|soft|expired|404"):
        connector.parse_detail_html(
            soft_404,
            card={**card_payload, "description": "Snippet must not mask soft-404"},
            source_url="https://www.hays.com.hk/job-detail/devsecops_12345?applyId=JOB_12345",
        )


def test_robert_half_preserves_lob_functional_role_and_employment_labels() -> None:
    connector = RobertHalfHKConnector()
    aem_html = """<!doctype html><html><body><script>
      aemSettings.rh_job_search.jobDetails = JSON.parse('{"jobDetailsResponse":{"data":{"jobs":[{
        "unique_job_number":"67030-0013551453-hken",
        "sf_jo_number":"67030-0013551453",
        "jobtitle":"Oracle Analyst",
        "description":"<p>Implement Oracle ERP systems in Hong Kong.</p>",
        "lob_code":"RHT",
        "functional_role":"Business Analyst",
        "emptype":"Contracting",
        "job_detail_url":"https://www.roberthalf.com/hk/en/job/central/oracle-analyst/67030-0013551453-hken"
      }]}}}');
    </script></body></html>"""
    detail = connector.parse_detail_html(
        aem_html,
        card={
            "source_job_id": "67030-0013551453-hken",
            "source_url": "https://www.roberthalf.com/hk/en/job/central/oracle-analyst/67030-0013551453-hken",
            "title": "Oracle Analyst",
            "source_classification_id": "robert_half:RHT",
            "source_classification_name": "Technology",
        },
        source_url="https://www.roberthalf.com/hk/en/job/central/oracle-analyst/67030-0013551453-hken",
    )
    cls_labels, emp_labels = _extract_labels("robert_half", detail.to_parsed_job())
    assert "Technology" in cls_labels
    assert "Business Analyst" in cls_labels
    assert emp_labels == ["Contract", "Contracting"]

    empty_aem = """<!doctype html><html><body><script>
      aemSettings.rh_job_search.jobDetails = JSON.parse('{"jobDetailsResponse":{"data":{"jobs":[{
        "unique_job_number":"67030-0013551453-hken",
        "jobtitle":"Oracle Analyst"
      }]}}}');
    </script></body></html>"""
    with pytest.raises(ValueError, match="description"):
        connector.parse_detail_html(
            empty_aem,
            card={"source_job_id": "67030-0013551453-hken", "title": "Oracle Analyst"},
            source_url="https://www.roberthalf.com/hk/en/job/central/oracle-analyst/67030-0013551453-hken",
        )


def test_robert_walters_preserves_specialism_sub_specialism_and_employment_labels() -> None:
    connector = RobertWaltersHKConnector()
    listing_html = """<!doctype html><html><body>
      <div class="search-result">
        <div class="search-result-title">
          <h3><a href="https://www.robertwalters.com.hk/technology/jobs/1923924-platform.html">Platform Lead</a></h3>
        </div>
        <input data-advert-id="1923924" name="advertId" type="hidden"/>
        <div class="search-result-attributes">
          <p class="result-attrib"><span class="attribute-label">Specialism:</span><span class="attribute-value">Information Technology</span></p>
          <p class="result-attrib"><span class="attribute-label">Sub-specialism:</span><span class="attribute-value">Platform Engineering</span></p>
          <p class="result-attrib"><span class="attribute-label">Contract Type:</span><span class="attribute-value">Permanent</span></p>
          <p class="result-attrib"><span class="attribute-label">Job Type:</span><span class="attribute-value">Full-time</span></p>
        </div>
      </div>
    </body></html>"""
    listing = connector.parse_listing_html(
        listing_html,
        classification_native_id="technology",
        classification_label="Technology & Transformation",
        page=1,
    )
    card_payload = listing.cards[0].to_listing_payload()
    cls_labels, emp_labels = _extract_labels("robert_walters", card_payload)
    assert "Technology & Transformation" in cls_labels
    assert "Information Technology" in cls_labels
    assert "Platform Engineering" in cls_labels
    assert emp_labels == ["Permanent", "Full-time"]

    detail_html = """<!doctype html><html><head>
      <script type="application/ld+json">{
        "@type": "JobPosting",
        "title": "Platform Lead",
        "description": "<p>Lead reliability and Kubernetes platform teams across APAC.</p>",
        "employmentType": ["FULL_TIME", "CONTRACTOR"],
        "occupationalCategory": "Cloud Architecture",
        "url": "https://www.robertwalters.com.hk/technology/jobs/1923924-platform.html"
      }</script>
    </head><body>
      <h1>Platform Lead</h1>
      <dl>
        <dt>Specialism</dt><dd>Information Technology</dd>
        <dt>Sub-specialism</dt><dd>Platform Engineering</dd>
        <dt>Job Type</dt><dd>Permanent</dd>
      </dl>
    </body></html>"""
    detail = connector.parse_detail_html(
        detail_html,
        card=card_payload,
        source_url="https://www.robertwalters.com.hk/technology/jobs/1923924-platform.html",
    )
    detail_cls, detail_emp = _extract_labels("robert_walters", detail.to_parsed_job())
    assert "Technology & Transformation" in detail_cls
    assert "Platform Engineering" in detail_cls
    assert "Cloud Architecture" in detail_cls
    assert detail_emp == ["Permanent", "FULL_TIME", "CONTRACTOR", "Full-time"]
