"""Wave 4 TDD regressions for HK agency Source Classification Paths, Employment Labels, soft-404/empty detail, and salary currency rules."""

from __future__ import annotations

import json
from typing import Any, cast

import pytest

from app.job_intelligence.source_attributes.adapters import GenericSourceEvidenceAdapter
from app.sources.connectors.agencies.ambition_hk import AmbitionHKConnector
from app.sources.connectors.agencies.links_international import (
    LinksInternationalConnector,
    _format_links_salary,
)
from app.sources.connectors.agencies.michael_page import MichaelPageHKConnector
from app.sources.connectors.agencies.morgan_mckinley import MorganMcKinleyHKConnector
from app.sources.connectors.agencies.morgan_philips import MorganPhilipsHKConnector
from app.sources.connectors.agencies.randstad import RandstadHKConnector
from app.sources.contracts import build_generic_canonical_job


def _extract_labels(source_site: str, parsed_job: dict[str, Any]) -> tuple[list[str], list[str]]:
    ev = GenericSourceEvidenceAdapter(source_site).extract(parsed_job, provenance=cast(Any, "detail"))
    cls_labels = [
        node.label
        for path in ev.classification_paths
        for node in path.nodes
    ]
    emp_labels = [item.raw_label for item in ev.employment_labels if item.raw_label is not None]
    return cls_labels, emp_labels


def test_ambition_hk_preserves_list_employment_types_and_discipline_paths() -> None:
    connector = AmbitionHKConnector()
    html = """<!doctype html><html><head>
      <script type="application/ld+json">{
        "@type": "JobPosting",
        "title": "Cloud Architect",
        "description": "<p>Design resilient cloud systems.</p>",
        "employmentType": ["FULL_TIME", "CONTRACTOR"],
        "baseSalary": "$80,000 - $100,000 per month",
        "url": "https://www.ambition.com.hk/job/cloud-architect-123"
      }</script>
    </head><body><h1 class="job-title">Cloud Architect</h1>
      <div class="job-details"><dl>
        <dd class="discipline"><span>Discipline: </span><a href="/jobs/technology">Technology</a></dd>
      </dl></div>
    </body></html>"""
    detail = connector.parse_detail_html(
        html,
        card={
            "source_job_id": "123",
            "source_url": "https://www.ambition.com.hk/job/cloud-architect-123",
            "title": "Cloud Architect",
            "source_classification_id": "ambition_hk:banking",
            "source_classification_name": "Banking",
        },
    )
    assert detail.employment_type == "FULL_TIME, CONTRACTOR"
    cls_labels, emp_labels = _extract_labels("ambition_hk", detail.to_parsed_job())
    assert emp_labels == ["FULL_TIME", "CONTRACTOR"]
    assert "Technology" in cls_labels
    assert "Banking" in cls_labels
    canonical = build_generic_canonical_job("ambition_hk", detail.to_parsed_job())
    assert canonical.raw_data.get("source_salary_currency") is None


def test_michael_page_preserves_specialisation_and_employment_labels() -> None:
    connector = MichaelPageHKConnector()
    html = """<!doctype html><html><head>
      <script type="application/ld+json">{
        "@type": "JobPosting",
        "title": "Security Lead",
        "employmentType": ["FULL_TIME", "CONTRACTOR"],
        "url": "https://www.michaelpage.com.hk/job-detail/security-lead/ref/jn-012026-999"
      }</script>
    </head><body>
      <h1>Security Lead</h1>
      <div class="job_advert__job-desc-role"><p>Lead AppSec and cloud security.</p></div>
      <dl class="job-summary">
        <dt>Function</dt><dd>Technology</dd>
        <dt>Specialisation</dt><dd>Cyber Security</dd>
        <dt>Job Type</dt><dd>Permanent</dd>
      </dl>
    </body></html>"""
    detail = connector.parse_detail_html(
        html,
        card={
            "source_job_id": "jn-012026-999",
            "source_url": "https://www.michaelpage.com.hk/job-detail/security-lead/ref/jn-012026-999",
            "title": "Security Lead",
            "source_classification_id": "michael_page:technology",
            "source_classification_name": "Technology",
        },
        source_url="https://www.michaelpage.com.hk/job-detail/security-lead/ref/jn-012026-999",
    )
    cls_labels, emp_labels = _extract_labels("michael_page", detail.to_parsed_job())
    assert cls_labels == ["Technology", "Cyber Security"]
    assert emp_labels == ["Permanent", "FULL_TIME", "CONTRACTOR"]


def test_randstad_preserves_sub_specialism_employment_labels_and_bare_dollar_salary() -> None:
    connector = RandstadHKConnector()
    listing_html = """<!doctype html><html><body>
      <ul class="cards">
        <li class="cards__item">
          <a class="cards__link" href="https://www.randstad.com.hk/jobs/platform-eng_hk_777/">Platform Engineer</a>
          <ul class="cards__meta">
            <li class="cards__meta-item"><svg></svg>$65,000 - $85,000</li>
            <li class="cards__meta-item"><svg class="briefcase"></svg>permanent, full-time</li>
          </ul>
        </li>
      </ul>
    </body></html>"""
    listing = connector.parse_listing_html(
        listing_html,
        classification_native_id="it",
        classification_label="Information Technology",
        page=1,
    )
    assert listing.cards[0].salary_range == "$65,000 - $85,000"

    detail_html = """<!doctype html><html><head>
      <script type="application/ld+json">{
        "@type": "JobPosting",
        "title": "Platform Engineer",
        "employmentType": ["FULL_TIME"],
        "url": "https://www.randstad.com.hk/jobs/platform-eng_hk_777/"
      }</script>
    </head><body>
      <h1>Platform Engineer</h1>
      <div class="job-detail__description"><p>Build and operate resilient Kubernetes platforms across Hong Kong production clusters.</p></div>
      <ul>
        <li class="behat-jobType">permanent</li>
        <li class="behat-specialism"><a>Technology</a></li>
        <li class="behat-subSpecialism"><a>DevOps & Cloud</a></li>
      </ul>
    </body></html>"""
    detail = connector.parse_detail_html(
        detail_html,
        card=listing.cards[0].to_listing_payload(),
        source_url="https://www.randstad.com.hk/jobs/platform-eng_hk_777/",
    )
    cls_labels, emp_labels = _extract_labels("randstad", detail.to_parsed_job())
    assert "Information Technology" in cls_labels
    assert "Technology" in cls_labels
    assert "DevOps & Cloud" in cls_labels
    assert emp_labels == ["permanent", "FULL_TIME", "full-time"]


def test_links_international_preserves_list_employment_types_expertise_and_nan_guard() -> None:
    assert _format_links_salary({"salary_from": "NaN", "salary_to": "inf"}) is None

    connector = LinksInternationalConnector()
    html = """<!doctype html><html><head>
      <script type="application/ld+json">{
        "@type": "JobPosting",
        "title": "HR Business Partner",
        "employmentType": ["PERMANENT", "FULL_TIME"],
        "url": "https://linksinternational.com/job/555/hrbp"
      }</script>
    </head><body>
      <h1>HR Business Partner</h1>
      <div class="job__description"><p>Partner with Hong Kong business leaders across recruitment, talent management, and HR operations.</p></div>
      <div class="job__meta"><table>
        <tr><th>Expertise</th><td>Corporate Finance and Banking</td></tr>
      </table></div>
    </body></html>"""
    detail = connector.parse_detail_html(
        html,
        card={
            "source_job_id": "555",
            "source_url": "https://linksinternational.com/job/555/hrbp",
            "title": "HR Business Partner",
            "source_classification_id": "links_international:12",
            "source_classification_name": "HR & Admin",
        },
    )
    assert detail.employment_type == "PERMANENT, FULL_TIME"
    cls_labels, emp_labels = _extract_labels("links_international", detail.to_parsed_job())
    assert emp_labels == ["PERMANENT", "FULL_TIME"]
    assert "HR & Admin" in cls_labels
    assert "Corporate Finance and Banking" in cls_labels


def test_morgan_mckinley_preserves_multi_category_paths_and_employment_labels() -> None:
    connector = MorganMcKinleyHKConnector()
    rsc_payload = (
        '1:["$","div",null,{"ss_title":"VP Engineering","ss_job_type":"Contract",'
        '"sm_job_category_parent":["Technology > Cloud Infrastructure"],'
        '"sm_job_category_list":["Banking & Financial Services"]}]'
    )
    escaped = rsc_payload.replace('"', '\\"')
    html = f"""<!doctype html><html><head>
      <script>self.__next_f.push([1,"{escaped}"])</script>
      <script type="application/ld+json">{{
        "@type": "JobPosting",
        "title": "VP Engineering",
        "description": "<p>Lead engineering division.</p>",
        "employmentType": ["CONTRACTOR", "FULL_TIME"],
        "url": "https://www.morganmckinley.com/hk/jobs/central/vp-engineering/888"
      }}</script>
    </head><body><h1>VP Engineering</h1></body></html>"""
    detail = connector.parse_detail_html(
        html,
        card={
            "source_job_id": "888",
            "source_url": "https://www.morganmckinley.com/hk/jobs/central/vp-engineering/888",
            "title": "VP Engineering",
        },
    )
    cls_labels, emp_labels = _extract_labels("morgan_mckinley", detail.to_parsed_job())
    assert "Technology" in cls_labels
    assert "Cloud Infrastructure" in cls_labels
    assert "Banking & Financial Services" in cls_labels
    assert emp_labels == ["Contract", "CONTRACTOR", "FULL_TIME"]


def _morgan_detail(*records: dict[str, Any], split: bool = False):
    url = "https://www.morganmckinley.com/hk/jobs/central/platform-engineer/812"
    card = {"source_job_id": "812", "title": "Platform Engineer", "source_url": url}
    ld = {
        "@type": "JobPosting", **card, "url": url,
        "description": "<p>Build a platform to serve retail banking teams in Hong Kong.</p>",
    }
    data = "".join(
        f"{n:x}:" + json.dumps(["$", "div", None, record], separators=(",", ":")) + "\n"
        for n, record in enumerate(records, 1)
    )
    chunks = [data]
    if split:
        pos = data.index("Infrastructure") + 6
        chunks = [data[:pos], data[pos:]]
    html = f'<script type="application/ld+json">{json.dumps(ld)}</script>' + "".join(
        f"<script>self.__next_f.push([1,{json.dumps(chunk)}])</script>" for chunk in chunks
    )
    return MorganMcKinleyHKConnector().parse_detail_html(html, card=card)


@pytest.mark.parametrize("split", [True, False])
def test_morgan_detail_only_reads_the_jobs_own_labels_and_terms(split):
    facets = {"sm_job_category_list": {"buckets": [{"val": "Accounting", "count": 68}]}}
    other = {
        "its_nid": 721, "ss_title": "Platform Engineer", "ss_job_type": "Temp",
        "ss_job_salary": "USD 1", "ss_consultant_full_name": "Unrelated",
        "sm_job_category_parent": ["Healthcare"],
    }
    selected = {
        "its_nid": 812, "ss_title": "Platform Engineer", "ss_job_type": "Permanent",
        "ss_job_salary": "$45000", "ss_consultant_full_name": "Selected",
        "sm_job_category_parent": ["Technology"],
        "sm_job_category_list": ["Technology", "Technology > Infrastructure"],
    }
    detail = _morgan_detail(
        {"facets": facets, "relatedJobs": [other]}, {"children": ["$", {"facets": facets}]},
        {"job": selected}, split=split,
    )
    categories, types = _extract_labels("morgan_mckinley", detail.to_parsed_job())
    assert categories == ["Technology", "Infrastructure"]
    assert types == ["Permanent"]
    assert detail.salary_range == "$45000"
    assert detail.raw_data["consultant_name"] == "Selected"
    assert detail.raw_data["category_hierarchy"] == selected["sm_job_category_list"]


def test_morgan_detail_does_not_scan_forward_to_adjacent_arrays_or_coerce_facets():
    detail = _morgan_detail({"job": {
        "its_nid": "812", "sm_job_category_parent": None, "more": ["Wrong"],
        "sm_job_category_list": [{"val": "Other", "count": 47}, True, "$a", 10, "Technology"],
        "ss_job_type": {"buckets": []},
    }})
    assert detail.raw_data["category_hierarchy"] == ["Technology"]
    assert _extract_labels("morgan_mckinley", detail.to_parsed_job()) == (["Technology"], [])


def test_morgan_detail_rejects_conflicting_job_blocks_and_ignores_unmatched_legacy_terms():
    with pytest.raises(ValueError, match="job"):
        _morgan_detail({"job": {"its_nid": 722, "ss_title": "Platform Engineer"}})
    with pytest.raises(ValueError, match="job"):
        _morgan_detail(
            {"job": {"its_nid": 812, "ss_job_type": "Contract"}},
            {"job": {"its_nid": 812, "ss_job_type": "Permanent"}},
        )
    detail = _morgan_detail({"ss_title": "Another job", "ss_job_type": "Temp"})
    assert detail.employment_type is None


def test_morgan_repeated_nested_job_wins_over_other_ids_and_search_filters():
    job = {
        "its_nid": "812", "ss_title": "Platform Engineer", "ss_job_type": "Contract",
        "sm_job_category_list": ["Security", "Technology > Cloud", "Technology > Operations"],
        "sm_job_category_parent": ["Technology"],
    }
    detail = _morgan_detail(
        {"job": {**job, "its_nid": "811", "ss_job_type": "Permanent"}},
        {"children": [["$", "section", None, {"job": job}]]}, {"job": job},
        {"facets": {"sm_job_category_list": {"buckets": [{"val": "Other", "count": 47}]}}},
    )
    assert _extract_labels("morgan_mckinley", detail.to_parsed_job()) == (
        ["Technology", "Security", "Cloud", "Operations"], ["Contract"],
    )


def test_morgan_philips_preserves_occupational_category_and_employment_labels() -> None:
    connector = MorganPhilipsHKConnector()
    html = """<!doctype html><html><head>
      <script type="application/ld+json">{
        "@type": "JobPosting",
        "title": "Finance Controller",
        "description": "<p>Manage regional statutory reporting.</p>",
        "employmentType": ["FULL_TIME", "CONTRACTOR"],
        "occupationalCategory": "Corporate Finance",
        "url": "https://jobs2.morganphilips.com/en-hk/jobs/finance-controller-4321"
      }</script>
    </head><body><h1>Finance Controller</h1></body></html>"""
    detail = connector.parse_detail_html(
        html,
        card={
            "source_job_id": "4321",
            "source_url": "https://jobs2.morganphilips.com/en-hk/jobs/finance-controller-4321",
            "title": "Finance Controller",
            "source_classification_id": "morgan_philips:accounting-finance-8798",
            "source_classification_name": "Accounting & Finance",
        },
    )
    cls_labels, emp_labels = _extract_labels("morgan_philips", detail.to_parsed_job())
    assert "Accounting & Finance" in cls_labels
    assert "Corporate Finance" in cls_labels
    assert emp_labels == ["FULL_TIME", "CONTRACTOR"]


@pytest.mark.parametrize(
    ("connector", "url", "uses_source_url_kwarg"),
    [
        (AmbitionHKConnector(), "https://www.ambition.com.hk/job/expired-1", False),
        (MichaelPageHKConnector(), "https://www.michaelpage.com.hk/job-detail/expired/ref/jn-1", True),
        (RandstadHKConnector(), "https://www.randstad.com.hk/jobs/expired_hk_1/", True),
        (LinksInternationalConnector(), "https://linksinternational.com/job/1/expired", False),
        (MorganMcKinleyHKConnector(), "https://www.morganmckinley.com/hk/jobs/hk/expired/1", False),
        (MorganPhilipsHKConnector(), "https://jobs2.morganphilips.com/en-hk/jobs/expired-1111", False),
    ],
)
def test_remaining_six_agencies_reject_soft_404_and_empty_description(
    connector,
    url: str,
    uses_source_url_kwarg: bool,
) -> None:
    soft_404_html = """<!doctype html><html>
      <head><title>404 - Page not found</title></head>
      <body><h1>Sorry, this job is no longer available</h1><p>Please search other roles.</p></body>
    </html>"""
    empty_html = "<!doctype html><html><body><h1>Role Title</h1></body></html>"
    card = {
        "source_job_id": "1",
        "source_url": url,
        "title": "Role Title",
        "description": "Listing snippet must not mask soft-404.",
    }
    empty_card = {**card, "description": ""}

    if uses_source_url_kwarg:
        with pytest.raises(ValueError, match="unavailable|soft|expired|404"):
            connector.parse_detail_html(soft_404_html, card=card, source_url=url)
        with pytest.raises(ValueError, match="description"):
            connector.parse_detail_html(empty_html, card=empty_card, source_url=url)
    else:
        with pytest.raises(ValueError, match="unavailable|soft|expired|404"):
            connector.parse_detail_html(soft_404_html, card=card)
        with pytest.raises(ValueError, match="description"):
            connector.parse_detail_html(empty_html, card=empty_card)
