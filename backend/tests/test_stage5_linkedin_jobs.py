"""Stage 5 Surface A tests: LinkedIn Jobs collector, 35 f_F codes, proxy quarantine & Prefect flow."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine, event
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import app.models  # noqa: F401
from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    LinkedInQueryTargetParametersV1,
    ListingSettingsV1,
    QueryTargetSnapshotV1,
    ResolvedRunScopeV1,
    SelectedClassificationSnapshotV1,
)
from app.crawl_control.dispatch_plan_contracts import (
    DispatchPlanContentV1,
    DispatchPlanReadinessV1,
    DispatchPlanSnapshotV1,
    ExecutionAuthorityV1,
    OneOffRunV1,
    dispatch_plan_fingerprint,
)
from app.crawl_control.listing_runtime import build_listing_runtime_plan
from app.crawl_modes import (
    DEFAULT_CRAWL_MODE_BY_SOURCE,
    get_supported_crawl_modes,
    resolve_crawl_mode,
)
from app.data.company_industries import reconcile_company_industry_taxonomy
from app.database import Base
from app.job_intelligence.foundation import Provenance
from app.job_intelligence.source_attributes.adapters import (
    LinkedInSourceEvidenceAdapter,
)
from app.job_intelligence.source_attributes.rebuild import (
    _RAW_ATTRIBUTE_FIELDS_BY_SOURCE,
    _RAW_EVIDENCE_ADAPTERS_BY_SOURCE,
)
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.job import Job
from app.models.source_classification import SourceClassification
from app.models.source_job_attributes import (
    SOURCE_JOB_ATTRIBUTE_TABLES,
    EmploymentType,
    JobSourceClassificationPath,
)
from app.repositories.company_repository import CompanyRepository
from app.repositories.job_repository import JobRepository
from app.scraper.access_block import classify_public_access_evidence
from app.scraper.proxy_rotation import (
    InMemoryProxyHealthService,
    ProxyLease,
    ProxySelectionPolicy,
    SourceProxyRuntime,
    get_proxy_policy_summary,
)
from app.services.canonical_employer_service import (
    CanonicalEmployerService,
    effective_job_industry_code,
)
from app.services.source_classification_registry import (
    SourceClassificationRegistry,
    build_source_classification_adapters,
)
from app.services.source_sites import (
    ACTIVE_CRAWL_SOURCE_SITES,
    SOURCE_CATEGORY_ID_TYPES,
    SOURCE_DEFAULT_MAX_PAGES,
    SOURCE_HEADED_RUNTIME_MODES,
    SOURCE_LABELS,
    build_source_sites,
)
from app.source_classifications.adapters.linkedin import (
    LINKEDIN_JOB_FUNCTION_ADAPTER,
    LINKEDIN_JOB_FUNCTIONS,
    LinkedInSourceClassificationAdapter,
)
from app.source_classifications.domain import (
    payload_fingerprint,
    validate_compiled_catalog,
)
from app.sources.contracts import (
    build_linkedin_canonical_job,
    build_linkedin_company_data,
    build_linkedin_job_data,
)
from app.sources.linkedin import (
    GUEST_SEARCH_URL,
    LINKEDIN_GEO_IDS,
    LINKEDIN_MAX_START_OFFSET,
    LINKEDIN_TIME_RANGES,
    LinkedInAccessBlockedError,
    StalledQueryTargetTracker,
    build_linkedin_detail_url,
    build_linkedin_search_params,
    classify_linkedin_guest_response,
    fetch_linkedin_guest_html,
    fetch_linkedin_jobs_via_jobspy,
    iter_linkedin_start_offsets,
    parse_linkedin_detail_html,
    parse_linkedin_search_cards,
)
from app.utils.job_urls import build_job_url, resolve_original_job_url
from app.utils.source_identity import (
    build_compat_company_id,
    build_compat_job_id,
    derive_source_company_id_from_raw_data,
)
from app.workflows import linkedin_flows


@compiles(PostgreSQLUUID, "sqlite")
def _compile_pg_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


EXPECTED_35_LINKEDIN_F_F_CODES = {
    "acct",
    "adm",
    "advr",
    "anls",
    "art",
    "bd",
    "cnsl",
    "cust",
    "dist",
    "dsgn",
    "edu",
    "eng",
    "fin",
    "genb",
    "hcpr",
    "hr",
    "it",
    "lgl",
    "mgmt",
    "mnfc",
    "mrkt",
    "othr",
    "pr",
    "prch",
    "prdm",
    "prjm",
    "prod",
    "qa",
    "re",
    "rsch",
    "sale",
    "sci",
    "stra",
    "supl",
    "trng",
}

GOLDEN_HK_SEARCH_HTML = """
<!DOCTYPE html>
<html>
<body>
  <ul>
    <li>
      <div class="base-card base-search-card job-search-card" data-entity-urn="urn:li:jobPosting:4123456789">
        <a class="base-card__full-link" href="https://hk.linkedin.com/jobs/view/senior-backend-engineer-at-hsbc-4123456789?position=1">
          <span class="sr-only">Senior Backend Engineer</span>
        </a>
        <div class="base-search-card__info">
          <h3 class="base-search-card__title">Senior Backend Engineer</h3>
          <h4 class="base-search-card__subtitle">
            <a class="hidden-nested-link" href="https://www.linkedin.com/company/hsbc-hong-kong?trk=public_jobs">
              HSBC Hong Kong
            </a>
          </h4>
          <div class="base-search-card__metadata">
            <span class="job-search-card__location">Hong Kong SAR (Hybrid)</span>
            <span class="job-search-card__salary-info">HK$65,000 - HK$85,000 per month</span>
            <time class="job-search-card__listdate" datetime="2026-06-15">2 days ago</time>
          </div>
        </div>
      </div>
    </li>
    <li>
      <div class="base-card base-search-card job-search-card" data-entity-urn="urn:li:jobPosting:4123456790">
        <a class="base-card__full-link" href="https://hk.linkedin.com/jobs/view/cloud-architect-4123456790?position=2">
          <span class="sr-only">Cloud Architect</span>
        </a>
        <div class="base-search-card__info">
          <h3 class="base-search-card__title">Cloud Architect</h3>
          <h4 class="base-search-card__subtitle">
            <a class="hidden-nested-link" href="https://www.linkedin.com/company/michael-page-hong-kong/">
              Michael Page
            </a>
          </h4>
          <div class="base-search-card__metadata">
            <span class="job-search-card__location">Central, Hong Kong</span>
            <time class="job-search-card__listdate" datetime="2026-06-14">3 days ago</time>
          </div>
        </div>
      </div>
    </li>
  </ul>
</body>
</html>
"""

GOLDEN_SG_SEARCH_HTML = """
<!DOCTYPE html>
<html>
<body>
  <ul>
    <li>
      <div class="base-card base-search-card job-search-card" data-entity-urn="urn:li:jobPosting:5123456789">
        <a class="base-card__full-link" href="https://sg.linkedin.com/jobs/view/staff-python-engineer-5123456789">
          <span class="sr-only">Staff Python Engineer</span>
        </a>
        <div class="base-search-card__info">
          <h3 class="base-search-card__title">Staff Python Engineer</h3>
          <h4 class="base-search-card__subtitle">
            <a class="hidden-nested-link" href="https://www.linkedin.com/company/stripe-sg/">
              Stripe Singapore Pte Ltd
            </a>
          </h4>
          <div class="base-search-card__metadata">
            <span class="job-search-card__location">Singapore (Remote)</span>
            <span class="job-search-card__salary-info">S$10,000 - S$14,000 per month</span>
            <time class="job-search-card__listdate" datetime="2026-06-16">1 day ago</time>
          </div>
        </div>
      </div>
    </li>
  </ul>
</body>
</html>
"""

GOLDEN_HK_DETAIL_HTML = """
<!DOCTYPE html>
<html>
<body>
  <section class="top-card-layout" data-entity-urn="urn:li:jobPosting:4123456789">
    <h2 class="top-card-layout__title">Senior Backend Engineer</h2>
    <a class="topcard__org-name-link" href="https://www.linkedin.com/company/hsbc-hong-kong?trk=public_jobs">HSBC Hong Kong</a>
    <span class="topcard__flavor topcard__flavor--bullet">Hong Kong SAR</span>
    <span class="workplace-type">Hybrid</span>
    <div class="salary compensation__salary">HK$65,000 - HK$85,000 per month</div>
    <time datetime="2026-06-15">2 days ago</time>
  </section>
  <div class="description__text description__text--rich">
    <div class="show-more-less-html__markup">
      <p>Build high-throughput Python, FastAPI, and PostgreSQL financial platforms.</p>
    </div>
  </div>
  <ul class="description__job-criteria-list">
    <li class="description__job-criteria-item">
      <h3 class="description__job-criteria-subheader">Seniority level</h3>
      <span class="description__job-criteria-text">Mid-Senior level</span>
    </li>
    <li class="description__job-criteria-item">
      <h3 class="description__job-criteria-subheader">Employment type</h3>
      <span class="description__job-criteria-text">Full-time</span>
    </li>
    <li class="description__job-criteria-item">
      <h3 class="description__job-criteria-subheader">Job function</h3>
      <span class="description__job-criteria-text">Engineering and Information Technology</span>
    </li>
    <li class="description__job-criteria-item">
      <h3 class="description__job-criteria-subheader">Industries</h3>
      <span class="description__job-criteria-text">Financial Services</span>
    </li>
  </ul>
</body>
</html>
"""

GOLDEN_AGENCY_DETAIL_HTML = """
<!DOCTYPE html>
<html>
<body>
  <section class="top-card-layout" data-entity-urn="urn:li:jobPosting:4123456790">
    <h2 class="top-card-layout__title">Cloud Architect</h2>
    <a class="topcard__org-name-link" href="https://www.linkedin.com/company/michael-page-hong-kong/">Michael Page</a>
    <span class="topcard__flavor topcard__flavor--bullet">Central, Hong Kong</span>
  </section>
  <div class="description__text">
    <div class="show-more-less-html__markup">
      <p>Recruiting a Cloud Architect on behalf of an enterprise client.</p>
    </div>
  </div>
  <ul class="description__job-criteria-list">
    <li class="description__job-criteria-item">
      <h3 class="description__job-criteria-subheader">Employment type</h3>
      <span class="description__job-criteria-text">Contract</span>
    </li>
    <li class="description__job-criteria-item">
      <h3 class="description__job-criteria-subheader">Job function</h3>
      <span class="description__job-criteria-text">Information Technology</span>
    </li>
    <li class="description__job-criteria-item">
      <h3 class="description__job-criteria-subheader">Industries</h3>
      <span class="description__job-criteria-text">Staffing and Recruiting</span>
    </li>
  </ul>
</body>
</html>
"""

GOLDEN_SG_DETAIL_HTML = """
<!DOCTYPE html>
<html>
<body>
  <section class="top-card-layout" data-entity-urn="urn:li:jobPosting:5123456789">
    <h2 class="top-card-layout__title">Staff Python Engineer</h2>
    <a class="topcard__org-name-link" href="https://www.linkedin.com/company/stripe-sg/">Stripe Singapore Pte Ltd</a>
    <span class="topcard__flavor topcard__flavor--bullet">Singapore</span>
    <span class="workplace-type">Remote</span>
    <div class="salary compensation__salary">S$10,000 - S$14,000 per month</div>
    <time datetime="2026-06-16">1 day ago</time>
  </section>
  <div class="description__text">
    <div class="show-more-less-html__markup">
      <p>Lead core payments infrastructure engineering in Singapore.</p>
    </div>
  </div>
  <ul class="description__job-criteria-list">
    <li class="description__job-criteria-item">
      <h3 class="description__job-criteria-subheader">Employment type</h3>
      <span class="description__job-criteria-text">Full-time</span>
    </li>
    <li class="description__job-criteria-item">
      <h3 class="description__job-criteria-subheader">Job function</h3>
      <span class="description__job-criteria-text">Engineering, Information Technology, and Product Management</span>
    </li>
    <li class="description__job-criteria-item">
      <h3 class="description__job-criteria-subheader">Industries</h3>
      <span class="description__job-criteria-text">Software Development</span>
    </li>
  </ul>
</body>
</html>
"""

AUTHWALL_HTML = """
<!DOCTYPE html>
<html>
<head><title>Sign In | LinkedIn</title></head>
<body>
  <main class="authwall-join-form">
    <h1>Sign in to LinkedIn</h1>
    <form action="/uas/login-submit">Please sign in to view jobs.</form>
  </main>
</body>
</html>
"""


class _MutableClock:
    def __init__(self, initial: datetime) -> None:
        self._now = initial

    def __call__(self) -> datetime:
        return self._now

    def advance(self, *, minutes: int = 0, seconds: int = 0) -> None:
        self._now = self._now + timedelta(minutes=minutes, seconds=seconds)


class _MultiLeaseProvider:
    provider_name = "test_rotating_pool"

    def __init__(self, leases: list[ProxyLease]) -> None:
        self._leases = list(leases)
        self._cursor = 0
        self.quarantined: list[ProxyLease] = []

    async def acquire_lease(self) -> ProxyLease:
        lease = self._leases[self._cursor % len(self._leases)]
        self._cursor += 1
        return lease

    async def quarantine(self, lease: ProxyLease) -> None:
        self.quarantined.append(lease)


@pytest.fixture()
def stage5_db():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fks(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    tables = (
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        SourceClassification.__table__,
        *SOURCE_JOB_ATTRIBUTE_TABLES,
    )
    Base.metadata.create_all(engine, tables=tables)
    with engine.begin() as connection:
        reconcile_company_industry_taxonomy(connection)

    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as seed_db:
        for sort_order, (code, label) in enumerate(
            (
                ("full_time", "Full-time"),
                ("part_time", "Part-time"),
                ("permanent", "Permanent"),
                ("contract", "Contract"),
                ("temporary", "Temporary"),
                ("internship", "Internship"),
                ("freelance", "Freelance"),
            ),
            start=1,
        ):
            seed_db.add(
                EmploymentType(code=code, label=label, sort_order=sort_order)
            )
        seed_db.commit()
    try:
        yield engine, factory
    finally:
        engine.dispose()


def test_centralized_registry_crawl_modes_urls_and_source_identity():
    assert ACTIVE_CRAWL_SOURCE_SITES[:5] == (
        "jobsdb",
        "ctgoodjobs",
        "offertoday",
        "jobstreet_sg",
        "linkedin",
    )
    assert SOURCE_LABELS["linkedin"] == "LinkedIn"
    assert SOURCE_CATEGORY_ID_TYPES["linkedin"] == "string"
    assert SOURCE_DEFAULT_MAX_PAGES["linkedin"] == 39
    assert SOURCE_HEADED_RUNTIME_MODES["linkedin"] == "source_executor"

    source_sites_payload = build_source_sites()
    assert "linkedin" in source_sites_payload
    assert source_sites_payload["linkedin"]["default_max_pages"] == 39
    assert source_sites_payload["linkedin"]["supported_crawl_modes"] == ["headless"]
    assert source_sites_payload["linkedin"]["default_crawl_mode"] == "headless"

    assert DEFAULT_CRAWL_MODE_BY_SOURCE["linkedin"] == "headless"
    assert get_supported_crawl_modes("linkedin") == ("headless",)
    assert resolve_crawl_mode("linkedin", None) == "headless"
    assert resolve_crawl_mode("linkedin", "headed") == "headless"

    # URL resolution for linkedin and social_post (never falls back to JobsDB!)
    assert (
        build_job_url("linkedin", "linkedin:4123456789")
        == "https://www.linkedin.com/jobs/view/4123456789"
    )
    assert (
        resolve_original_job_url(
            job_id="social_post:lead-1",
            source_site="social_post",
            raw_data={"post_url": "https://www.linkedin.com/posts/hiring-lead-1"},
        )
        == "https://www.linkedin.com/posts/hiring-lead-1"
    )
    assert (
        resolve_original_job_url(
            job_id="social_post:lead-2",
            source_site="social_post",
            raw_data={},
        )
        is None
    )
    assert (
        resolve_original_job_url(
            job_id="social_post:lead-3",
            source_site="social_post",
            raw_data=None,
        )
        is None
    )

    # Source identity prefixing and slug extraction
    assert build_compat_job_id("linkedin", "4123456789") == "linkedin:4123456789"
    assert build_compat_company_id("linkedin", "hsbc-hong-kong") == "linkedin:hsbc-hong-kong"
    assert (
        derive_source_company_id_from_raw_data(
            "linkedin",
            {"company_slug": "hsbc-hong-kong", "company_id": "12345"},
        )
        == "hsbc-hong-kong"
    )
    assert (
        derive_source_company_id_from_raw_data(
            "linkedin",
            {"company_id": "998877"},
        )
        == "998877"
    )


def test_linkedin_35_job_function_codes_and_crawl_control_contracts(stage5_db):
    assert len(LINKEDIN_JOB_FUNCTIONS) == 35
    assert {fn.code for fn in LINKEDIN_JOB_FUNCTIONS} == EXPECTED_35_LINKEDIN_F_F_CODES

    adapter = LinkedInSourceClassificationAdapter()
    assert adapter.source_site == "linkedin"
    assert adapter.adapter == LINKEDIN_JOB_FUNCTION_ADAPTER == "linkedin.job_function"

    catalog = adapter.discover()
    assert len(catalog.nodes) == 35
    for node in catalog.nodes:
        assert node.source_site == "linkedin"
        assert node.classification_id == f"linkedin:{node.native_id}"
        assert node.depth == 0
        assert node.supports_exact is True
        assert node.queryable is True

    report = validate_compiled_catalog(catalog, adapter)
    assert report.source_site == "linkedin"
    assert report.target_count == 35

    adapters = build_source_classification_adapters()
    assert "linkedin" in adapters

    _engine, factory = stage5_db
    with factory() as db:
        sync_result = SourceClassificationRegistry(db).synchronize_catalog(
            catalog,
            complete=True,
            compiler=adapter,
        )
        db.commit()
        assert sync_result.created_count == 35
        rows = SourceClassificationRegistry(db).list_top_level("linkedin")
        assert len(rows) == 35
        assert all(row.is_top_level and row.depth == 0 for row in rows)

    # Validate LinkedInQueryTargetParametersV1, keyword sweeps, and ListingRuntimePlan
    it_node = next(n for n in catalog.nodes if n.classification_id == "linkedin:it")
    sweep_targets = adapter.compile_keyword_sweep(
        it_node,
        keywords=["Python", "FastAPI"],
        country_code="SG",
        time_range="24h",
        keyword_catalog_fingerprint="a" * 64,
    )
    assert len(sweep_targets) == 2
    snapshots = tuple(
        QueryTargetSnapshotV1.from_source_target(target) for target in sweep_targets
    )
    assert all(
        isinstance(snap.parameters, LinkedInQueryTargetParametersV1)
        and snap.parameters.function_code == "it"
        and snap.parameters.geo_id == LINKEDIN_GEO_IDS["SG"]
        and snap.parameters.country_code == "SG"
        and snap.parameters.time_range == "r86400"
        and snap.adapter == "linkedin.job_function"
        for snap in snapshots
    )

    # OneOffRunV1 accepts headless linkedin and rejects headed linkedin
    scope = AuthoredCrawlScopeV1(
        source_site="linkedin",
        mode="selected",
        classification_ids=("linkedin:it",),
    )
    one_off_headless = OneOffRunV1(
        scope=scope,
        listing_settings=ListingSettingsV1(
            crawl_mode="headless",
            page_depth=10,
            run_page_cap=39,
        ),
    )
    assert one_off_headless.listing_settings is not None

    with pytest.raises(ValidationError, match="Unsupported crawl_mode"):
        OneOffRunV1(
            scope=scope,
            listing_settings=ListingSettingsV1(
                crawl_mode="headed",
                page_depth=1,
                run_page_cap=5,
            ),
        )

    # ListingRuntimePlan validates "linkedin.job_function" adapter
    now = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
    selected_snap = SelectedClassificationSnapshotV1(
        node_key="linkedin:it",
        classification_id="linkedin:it",
        native_label="Information Technology",
        native_path=("Information Technology",),
        query_semantics_hash=it_node.query_semantics_hash,
    )
    expansion_hash = payload_fingerprint(
        [
            {
                "node_key": selected_snap.node_key,
                "classification_id": selected_snap.classification_id,
                "query_semantics_hash": selected_snap.query_semantics_hash,
            }
        ]
    )
    resolved_scope = ResolvedRunScopeV1(
        source_site="linkedin",
        authored_scope=scope,
        selected_classifications=(selected_snap,),
        classification_expansion_hash=expansion_hash,
        query_targets=snapshots,
        query_target_count=len(snapshots),
    )
    content = DispatchPlanContentV1(
        source_site="linkedin",
        crawl_phase="listing",
        trigger_kind="one_off",
        authored_scope=scope,
        resolved_scope=resolved_scope,
        listing_settings=ListingSettingsV1(
            crawl_mode="headless",
            page_depth=10,
            run_page_cap=20,
        ),
    )
    readiness = DispatchPlanReadinessV1(status="ready", checked_at=now)
    plan_id = uuid4()
    crawl_job_id = uuid4()
    expires_at = now + timedelta(minutes=30)
    fp = dispatch_plan_fingerprint(
        plan_id=plan_id,
        content=content,
        readiness=readiness,
        targets=(),
        confirmation_required=False,
        prepared_by="tester",
        prepared_at=now,
        expires_at=expires_at,
    )
    plan = DispatchPlanSnapshotV1(
        plan_id=plan_id,
        state="consumed",
        content=content,
        readiness=readiness,
        targets=(),
        detail_target_count=0,
        plan_fingerprint=fp,
        confirmation_required=False,
        prepared_by="tester",
        prepared_at=now,
        expires_at=expires_at,
        consumed_at=now,
        crawl_job_id=crawl_job_id,
    )
    runtime_plan = build_listing_runtime_plan(
        ExecutionAuthorityV1(crawl_job_id=crawl_job_id, dispatch_plan=plan),
        expected_source_site="linkedin",
    )
    assert runtime_plan.source_site == "linkedin"
    assert runtime_plan.query_target_count == 2


def test_pagination_start_975_cap_geo_time_params_and_stalled_tracker():
    assert LINKEDIN_MAX_START_OFFSET == 975
    assert LINKEDIN_GEO_IDS == {"HK": "103291313", "SG": "102454443"}
    assert LINKEDIN_TIME_RANGES == {
        "24h": "r86400",
        "7d": "r604800",
        "30d": "r2592000",
    }

    hk_params = build_linkedin_search_params(
        function_code="it",
        country_code="HK",
        time_range="7d",
        keyword="FastAPI Python",
        start=1500,
    )
    assert hk_params == {
        "geoId": "103291313",
        "f_F": "it",
        "f_TPR": "r604800",
        "keywords": "FastAPI Python",
        "start": 975,
    }

    sg_params = build_linkedin_search_params(
        function_code="eng",
        country_code="SG",
        time_range="24h",
        start=50,
    )
    assert sg_params == {
        "geoId": "102454443",
        "f_F": "eng",
        "f_TPR": "r86400",
        "start": 50,
    }

    offsets = iter_linkedin_start_offsets(max_pages=60)
    assert offsets[0] == 0
    assert offsets[-1] == 975
    assert max(offsets) == 975
    assert len(offsets) == 40
    assert 1000 not in offsets

    assert (
        build_linkedin_detail_url("linkedin:4123456789")
        == "https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/4123456789"
    )

    # Stalled Query Target rule: 3 consecutive zero-new / high-dup pages -> stalled
    tracker = StalledQueryTargetTracker(max_consecutive_stalled_pages=3)
    d1 = tracker.record_page(["1", "2", "3"])
    assert d1.is_stalled is False
    assert d1.new_ids == ("1", "2", "3")
    d2 = tracker.record_page(["1", "2", "3"])
    assert d2.is_stalled is False
    assert d2.consecutive_stalled_pages == 1
    d3 = tracker.record_page(["1", "2", "3"])
    assert d3.is_stalled is False
    assert d3.consecutive_stalled_pages == 2
    d4 = tracker.record_page(["1", "2", "3"])
    assert d4.is_stalled is True
    assert d4.consecutive_stalled_pages == 3
    assert d4.duplicate_ratio == 1.0


@pytest.mark.asyncio
async def test_429_999_and_200_authwall_stop_on_first_restriction():
    # Direct access_block HTTP 999 support
    ev_999 = classify_public_access_evidence(status_code=999, final_url=GUEST_SEARCH_URL)
    assert ev_999 is not None
    assert ev_999.classification == "ip_blocked"
    assert ev_999.status_code == 999
    assert ev_999.reason == "http_status_999"

    # Guest response classifier coverage
    ev_429 = classify_linkedin_guest_response(429, GUEST_SEARCH_URL, "", kind="search")
    assert ev_429 is not None and ev_429.classification == "ip_blocked" and ev_429.reason == "http_status_429"

    ev_li_999 = classify_linkedin_guest_response(999, GUEST_SEARCH_URL, "", kind="search")
    assert ev_li_999 is not None and ev_li_999.classification == "ip_blocked" and ev_li_999.reason == "http_status_999"

    ev_authwall_url = classify_linkedin_guest_response(
        200, "https://www.linkedin.com/authwall?trk=guest", "<html></html>", kind="search"
    )
    assert ev_authwall_url is not None and ev_authwall_url.classification == "waf_challenge" and ev_authwall_url.reason == "linkedin_authwall"

    ev_authwall_html = classify_linkedin_guest_response(
        200, GUEST_SEARCH_URL, AUTHWALL_HTML, kind="search"
    )
    assert ev_authwall_html is not None and ev_authwall_html.classification == "waf_challenge" and ev_authwall_html.reason == "linkedin_authwall"

    ev_empty = classify_linkedin_guest_response(200, GUEST_SEARCH_URL, "", kind="search")
    assert ev_empty is not None and ev_empty.classification == "content_anomaly" and ev_empty.reason == "linkedin_empty_markup"

    assert classify_linkedin_guest_response(200, GUEST_SEARCH_URL, GOLDEN_HK_SEARCH_HTML, kind="search") is None
    assert classify_linkedin_guest_response(200, build_linkedin_detail_url("4123456789"), GOLDEN_HK_DETAIL_HTML, kind="detail") is None

    # Four independent operator starts, each with only one permitted response.
    clock = _MutableClock(datetime(2026, 6, 15, 10, 0, tzinfo=UTC))
    leases = [
        ProxyLease(proxy_url="http://u1:p1@gw1.example.com:8000", provider_name="pool", identity="ip-1"),
        ProxyLease(proxy_url="http://u2:p2@gw2.example.com:8000", provider_name="pool", identity="ip-2"),
        ProxyLease(proxy_url="http://u3:p3@gw3.example.com:8000", provider_name="pool", identity="ip-3"),
        ProxyLease(proxy_url="http://u4:p4@gw4.example.com:8000", provider_name="pool", identity="ip-4"),
    ]
    provider = _MultiLeaseProvider(leases)
    health_service = InMemoryProxyHealthService(quarantine_minutes_challenge=15)
    runtime = SourceProxyRuntime(
        source_site="linkedin",
        mode="rotating_request",
        provider=provider,
        health_service=health_service,
        selection_policy=ProxySelectionPolicy(source_site="linkedin", max_provider_attempts=10),
        clock=clock,
    )

    seen_proxy_kwargs: list[dict[str, object]] = []
    call_idx = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return httpx.Response(429, text="Too Many Requests", request=request)
        if call_idx == 2:
            return httpx.Response(999, text="Request denied", request=request)
        if call_idx == 3:
            return httpx.Response(200, text=AUTHWALL_HTML, request=request)
        return httpx.Response(200, text=GOLDEN_HK_SEARCH_HTML, request=request)

    def client_factory(client_kwargs: dict[str, object]) -> httpx.AsyncClient:
        seen_proxy_kwargs.append(dict(client_kwargs))
        return httpx.AsyncClient(transport=httpx.MockTransport(handler))

    for index, expected in enumerate(("ip_blocked", "ip_blocked", "waf_challenge"), start=1):
        with pytest.raises(LinkedInAccessBlockedError) as blocked:
            await fetch_linkedin_guest_html(
                GUEST_SEARCH_URL, proxy_runtime=runtime, client_factory=client_factory, max_attempts=4,
            )
        assert blocked.value.evidence.classification == expected
        assert blocked.value.quarantined_leases == (f"ip-{index}",)
        assert blocked.value.attempts == 1 and call_idx == index

    result = await fetch_linkedin_guest_html(
        GUEST_SEARCH_URL,
        kind="search",
        params=build_linkedin_search_params(function_code="it", country_code="HK", start=0),
        proxy_runtime=runtime,
        client_factory=client_factory,
        max_attempts=4,
    )

    assert result.status_code == 200
    assert result.attempts == 1
    assert result.lease_identity == "ip-4"
    assert result.quarantined_leases == ()
    assert [lease.identity for lease in provider.quarantined] == ["ip-1", "ip-2", "ip-3"]
    assert health_service.is_quarantined("ip-1", now=clock()) is True
    assert health_service.is_quarantined("ip-2", now=clock()) is True
    assert health_service.is_quarantined("ip-3", now=clock()) is True
    assert health_service.is_quarantined("ip-4", now=clock()) is False
    assert seen_proxy_kwargs == [
        {"proxy": "http://u1:p1@gw1.example.com:8000"},
        {"proxy": "http://u2:p2@gw2.example.com:8000"},
        {"proxy": "http://u3:p3@gw3.example.com:8000"},
        {"proxy": "http://u4:p4@gw4.example.com:8000"},
    ]

    # A direct request must stop immediately too
    def always_authwall(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=AUTHWALL_HTML, request=request)

    with pytest.raises(LinkedInAccessBlockedError) as exc_info:
        await fetch_linkedin_guest_html(
            GUEST_SEARCH_URL,
            kind="search",
            proxy_runtime=SourceProxyRuntime(source_site="linkedin", mode="direct", enabled=False),
            client_factory=lambda _kw: httpx.AsyncClient(
                transport=httpx.MockTransport(always_authwall)
            ),
            max_attempts=2,
        )
    assert exc_info.value.evidence.reason == "linkedin_authwall"
    assert exc_info.value.attempts == 1


def test_parsers_contracts_evidence_collision_safety_and_industry_mapping(stage5_db):
    hk_cards = parse_linkedin_search_cards(GOLDEN_HK_SEARCH_HTML, country_code="HK")
    assert len(hk_cards) == 2
    assert hk_cards[0]["source_job_id"] == "4123456789"
    assert hk_cards[0]["company_slug"] == "hsbc-hong-kong"
    assert hk_cards[0]["country_code"] == "HK"
    assert hk_cards[0]["workplace_type"] == "Hybrid"
    assert hk_cards[0]["salary_range"] == "HK$65,000 - HK$85,000 per month"

    hk_detail = parse_linkedin_detail_html(
        GOLDEN_HK_DETAIL_HTML,
        source_job_id="4123456789",
        country_code="HK",
    )
    assert hk_detail["source_job_id"] == "4123456789"
    assert hk_detail["company_slug"] == "hsbc-hong-kong"
    assert hk_detail["employment_type"] == "Full-time"
    assert hk_detail["job_functions"] == ["Engineering", "Information Technology"]
    assert hk_detail["workplace_type"] == "Hybrid"
    assert hk_detail["source_industry_label"] == "Financial Services"

    sg_detail = parse_linkedin_detail_html(
        GOLDEN_SG_DETAIL_HTML,
        source_job_id="5123456789",
        country_code="SG",
    )
    assert sg_detail["country_code"] == "SG"
    assert sg_detail["company_slug"] == "stripe-sg"
    assert sg_detail["job_functions"] == [
        "Engineering",
        "Information Technology",
        "Product Management",
    ]
    assert sg_detail["workplace_type"] == "Remote"
    assert sg_detail["source_industry_label"] == "Software Development"

    # Contracts + salary projection + raw_data preservation
    hk_canonical = build_linkedin_canonical_job(hk_detail)
    hk_company_data = build_linkedin_company_data(hk_canonical)
    assert hk_company_data["company_id"] == "linkedin:hsbc-hong-kong"
    assert hk_company_data["industry"] == "Financial Services"

    hk_job_data = build_linkedin_job_data(hk_canonical, company_id=uuid4())
    assert hk_job_data["job_id"] == "linkedin:4123456789"
    assert hk_job_data["country_code"] == "HK"
    assert hk_job_data["effective_salary_currency"] == "HKD"
    assert hk_job_data["normalized_monthly_salary_min"] == 65000
    assert hk_job_data["normalized_monthly_salary_max"] == 85000
    assert hk_job_data["raw_data"]["source_industry_label"] == "Financial Services"
    assert hk_job_data["raw_data"]["job_functions"] == [
        "Engineering",
        "Information Technology",
    ]
    assert hk_job_data["raw_data"]["workplace_type"] == "Hybrid"

    sg_canonical = build_linkedin_canonical_job(sg_detail)
    sg_job_data = build_linkedin_job_data(sg_canonical, company_id=uuid4())
    assert sg_job_data["job_id"] == "linkedin:5123456789"
    assert sg_job_data["country_code"] == "SG"
    assert sg_job_data["effective_salary_currency"] == "SGD"
    assert sg_job_data["normalized_monthly_salary_min"] == 10000
    assert sg_job_data["normalized_monthly_salary_max"] == 14000

    # Rebuild registry + LinkedInSourceEvidenceAdapter (is_primary=False invariant!)
    assert "linkedin" in _RAW_ATTRIBUTE_FIELDS_BY_SOURCE
    assert "linkedin" in _RAW_EVIDENCE_ADAPTERS_BY_SOURCE
    evidence = LinkedInSourceEvidenceAdapter().extract(
        sg_detail,
        provenance=Provenance(
            method="source_parser",
            source_site="linkedin",
            evidence_refs=(),
            captured_at=datetime(2026, 6, 16, tzinfo=UTC),
        ),
    )
    assert [
        path.nodes[0].source_classification_id for path in evidence.classification_paths
    ] == ["linkedin:eng", "linkedin:it", "linkedin:prdm"]
    assert all(
        path.source_declared_primary is False and path.primary_basis is None
        for path in evidence.classification_paths
    )
    assert evidence.work_arrangements == ("Remote",)
    assert evidence.employment_labels[0].mapped_type_code == "full_time"

    # Collision safety vs numeric JobsDB ID + DB ingestion + CanonicalEmployer 2-level industry
    _engine, factory = stage5_db
    with factory() as db:
        jobsdb_company, _ = CompanyRepository().upsert_company(
            db,
            {
                "source_site": "jobsdb",
                "source_company_id": "hsbc-1",
                "company_id": "hsbc-1",
                "name": "HSBC",
            },
            auto_commit=False,
        )
        jobsdb_job, _ = JobRepository().upsert_source_job(
            db,
            {
                "job_id": "4123456789",
                "source_site": "jobsdb",
                "source_job_id": "4123456789",
                "company_id": jobsdb_company.id,
                "title": "JobsDB Role With Same Numeric ID",
                "description": "Existing JobsDB role",
                "country_code": "HK",
            },
            auto_commit=False,
        )
        db.commit()
        jobsdb_pk = jobsdb_job.id

    hk_ingest = linkedin_flows.ingest_linkedin_job_task.fn(
        hk_detail,
        session_factory=factory,
        sync_meilisearch=False,
    )
    sg_ingest = linkedin_flows.ingest_linkedin_job_task.fn(
        sg_detail,
        session_factory=factory,
        sync_meilisearch=False,
    )
    agency_detail = parse_linkedin_detail_html(
        GOLDEN_AGENCY_DETAIL_HTML,
        source_job_id="4123456790",
        country_code="HK",
    )
    agency_ingest = linkedin_flows.ingest_linkedin_job_task.fn(
        agency_detail,
        session_factory=factory,
        sync_meilisearch=False,
    )

    assert hk_ingest["compat_job_id"] == "linkedin:4123456789"
    assert hk_ingest["primary_industry_code"] == "fintech_financial_services"
    assert hk_ingest["employer_kind"] == "direct"
    assert sg_ingest["compat_job_id"] == "linkedin:5123456789"
    assert sg_ingest["country_code"] == "SG"
    assert sg_ingest["primary_industry_code"] == "tech_enterprise_saas"
    assert agency_ingest["employer_kind"] == "agency"
    assert agency_ingest["primary_industry_code"] == "recruitment_staffing"

    with factory() as db:
        all_jobs = db.query(Job).all()
        assert len(all_jobs) == 4
        assert {job.job_id for job in all_jobs} == {
            "4123456789",
            "linkedin:4123456789",
            "linkedin:5123456789",
            "linkedin:4123456790",
        }
        assert db.get(Job, jobsdb_pk) is not None

        # Verify JobSourceClassificationPath rows have is_primary=False!
        li_hk_job = db.query(Job).filter(Job.job_id == "linkedin:4123456789").one()
        paths = (
            db.query(JobSourceClassificationPath)
            .filter(JobSourceClassificationPath.job_id == li_hk_job.id)
            .all()
        )
        assert len(paths) == 2
        assert all(path.is_primary is False for path in paths)

        # Verify CanonicalEmployer agency does NOT propagate industry to client vacancies
        agency_company = (
            db.query(Company)
            .filter(Company.company_id == "linkedin:michael-page-hong-kong")
            .one()
        )
        agency_employer = db.get(CanonicalEmployer, agency_company.canonical_employer_id)
        assert agency_employer is not None
        assert agency_employer.employer_kind == "agency"
        assert effective_job_industry_code(agency_employer) is None

        # Verify HK HSBC JobsDB & LinkedIn share one CanonicalEmployer
        hsbc_companies = (
            db.query(Company)
            .filter(Company.source_site.in_(("jobsdb", "linkedin")), Company.name.like("HSBC%"))
            .all()
        )
        assert len(hsbc_companies) == 2
        assert hsbc_companies[0].canonical_employer_id == hsbc_companies[1].canonical_employer_id
        hsbc_employer = db.get(CanonicalEmployer, hsbc_companies[0].canonical_employer_id)
        assert hsbc_employer is not None
        assert hsbc_employer.primary_industry_code == "fintech_financial_services"
        assert CanonicalEmployerService.get_industry_labels(
            hsbc_employer.primary_industry_code
        )[0]


@pytest.mark.asyncio
async def test_linkedin_prefect_crawl_flow_end_to_end_and_jobspy_wrapper(
    stage5_db, monkeypatch
):
    _engine, factory = stage5_db
    synced_batches: list[list[str]] = []

    def fake_sync(job_ids, session_factory=None):
        del session_factory
        synced_batches.append(list(job_ids))
        return {"synced_count": len(job_ids), "job_ids": list(job_ids)}

    monkeypatch.setattr(linkedin_flows, "sync_meilisearch_task", fake_sync)

    leases = [
        ProxyLease(proxy_url="http://user:pw@li1.example.com:8000", provider_name="pool", identity="li-1"),
        ProxyLease(proxy_url="http://user:pw@li2.example.com:8000", provider_name="pool", identity="li-2"),
    ]
    provider = _MultiLeaseProvider(leases)
    runtime = SourceProxyRuntime(
        source_site="linkedin",
        mode="rotating_request",
        provider=provider,
        selection_policy=ProxySelectionPolicy(source_site="linkedin", max_provider_attempts=5),
    )

    search_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal search_calls
        url_str = str(request.url)
        if "/seeMoreJobPostings/search" in url_str:
            search_calls += 1
            if request.url.params.get("geoId") == LINKEDIN_GEO_IDS["SG"]:
                return httpx.Response(200, text=GOLDEN_SG_SEARCH_HTML, request=request)
            return httpx.Response(200, text=GOLDEN_HK_SEARCH_HTML, request=request)
        if "/jobPosting/4123456789" in url_str:
            return httpx.Response(200, text=GOLDEN_HK_DETAIL_HTML, request=request)
        if "/jobPosting/4123456790" in url_str:
            return httpx.Response(200, text=GOLDEN_AGENCY_DETAIL_HTML, request=request)
        if "/jobPosting/5123456789" in url_str:
            return httpx.Response(200, text=GOLDEN_SG_DETAIL_HTML, request=request)
        return httpx.Response(404, text="not found", request=request)

    summary = await linkedin_flows.linkedin_jobs_crawl_flow.fn(
        function_codes=("it",),
        country_codes=("HK", "SG"),
        time_range="7d",
        max_pages=5,
        proxy_runtime=runtime,
        client_factory=lambda _kw: httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        ),
        session_factory=factory,
        sync_meilisearch=True,
    )

    assert summary["status"] == "completed"
    assert summary["source_site"] == "linkedin"
    assert summary["jobs_created"] == 3
    assert summary["quarantined_leases"] == []
    assert search_calls == 8
    # Both HK and SG returned identical cards on subsequent pages -> stalled after 3 dup pages!
    assert len(summary["stalled_targets"]) == 2
    assert len(synced_batches) == 1
    assert len(synced_batches[0]) == 3

    # JobSpy wrapper normalization & start <= 975 cap
    captured_jobspy_kwargs: dict[str, object] = {}

    def fake_scrape_jobs(**kwargs):
        captured_jobspy_kwargs.update(kwargs)
        return [
            {
                "id": "li-6123456789",
                "title": "Data Engineer",
                "company": "DBS Bank",
                "company_url": "https://www.linkedin.com/company/dbs-bank/",
                "company_industry": "Banking",
                "location": "Singapore",
                "min_amount": 9000.0,
                "max_amount": 13000.0,
                "currency": "SGD",
                "interval": "monthly",
                "date_posted": "2026-06-16",
                "description": "Build modern data pipelines.",
                "job_type": "fulltime",
                "job_function": "Information Technology",
                "is_remote": True,
            }
        ]

    jobspy_rows = await fetch_linkedin_jobs_via_jobspy(
        keyword="Data Engineer",
        country_code="SG",
        function_code="it",
        offset=2000,
        proxy_runtime=SourceProxyRuntime(source_site="linkedin", mode="direct", enabled=False),
        scrape_fn=fake_scrape_jobs,
    )
    assert captured_jobspy_kwargs["offset"] == 975
    assert captured_jobspy_kwargs["location"] == "Singapore"
    assert len(jobspy_rows) == 1
    assert jobspy_rows[0]["source_job_id"] == "6123456789"
    assert jobspy_rows[0]["company_slug"] == "dbs-bank"
    assert jobspy_rows[0]["country_code"] == "SG"
    assert jobspy_rows[0]["source_industry_label"] == "Banking"
    assert jobspy_rows[0]["workplace_type"] == "Remote"


@pytest.mark.asyncio
async def test_proxy_policy_summary_redacts_credentials_and_tracks_leases():
    clock = _MutableClock(datetime(2026, 6, 15, 12, 0, tzinfo=UTC))
    li_lease_bad = ProxyLease(
        proxy_url="http://secret_user:top_secret_pw@res.example.net:9000?api_key=leak_me_not",
        provider_name="rotating_gateway",
        identity="li-bad",
    )
    li_lease_ok = ProxyLease(
        proxy_url="http://secret_user:top_secret_pw@res.example.net:9001",
        provider_name="rotating_gateway",
        identity="li-ok",
    )
    provider = _MultiLeaseProvider([li_lease_bad, li_lease_ok])
    li_runtime = SourceProxyRuntime(
        source_site="linkedin",
        mode="rotating_request",
        provider=provider,
        clock=clock,
    )
    lease_1 = await li_runtime.acquire_lease()
    assert lease_1 is not None
    await li_runtime.report_http_failure(
        stage="listing_page",
        lease=lease_1,
        status_code=999,
        immediate=True,
    )
    lease_2 = await li_runtime.acquire_lease()
    assert lease_2 is not None
    await li_runtime.report_success(stage="listing_page", lease=lease_2)

    fake_settings = SimpleNamespace(
        jobsdb_proxy_mode="direct",
        jobsdb_proxy_url=None,
        jobstreet_sg_proxy_mode="sticky_session",
        jobstreet_sg_proxy_url="http://sg_user:sg_secret_pw@sg-gw.example.net:7000?token=tok123",
        ctgoodjobs_proxy_mode="rotating_request",
        ctgoodjobs_proxy_enabled=True,
        ctgoodjobs_proxy_provider="static",
        ctgoodjobs_proxy_static_url="http://ct_user:ct_secret@ct-gw.example.net:8080",
        offertoday_proxy_mode="direct_or_static_only",
        offertoday_static_proxy_url="http://hk_user:hk_secret@hk-isp.example.net:3128",
        linkedin_proxy_mode="rotating_request",
        linkedin_proxy_url="http://secret_user:top_secret_pw@res.example.net:9000?api_key=leak_me_not",
        proxy_residential_gateway_url=None,
    )

    summary = get_proxy_policy_summary(
        settings_obj=fake_settings,
        runtimes={"linkedin": li_runtime},
        now=clock(),
    )

    assert tuple(summary.keys()) == ACTIVE_CRAWL_SOURCE_SITES
    assert tuple(summary.keys())[:5] == (
        "jobsdb",
        "ctgoodjobs",
        "offertoday",
        "jobstreet_sg",
        "linkedin",
    )
    assert summary["jobsdb"]["mode"] == "direct"
    assert summary["jobsdb"]["configured"] is False
    assert summary["jobsdb"]["endpoint"] is None

    assert summary["linkedin"]["mode"] == "rotating_request"
    assert summary["linkedin"]["allowed_modes"] == ["direct", "rotating_request"]
    assert summary["linkedin"]["configured"] is True
    assert summary["linkedin"]["endpoint"] == "http://***@res.example.net:9000"
    assert summary["linkedin"]["active_lease_count"] == 1
    assert summary["linkedin"]["quarantined_lease_count"] == 1
    assert summary["linkedin"]["quarantined_total"] == 1

    serialized = json.dumps(summary)
    for secret in (
        "secret_user",
        "top_secret_pw",
        "leak_me_not",
        "sg_user",
        "sg_secret_pw",
        "tok123",
        "ct_user",
        "ct_secret",
        "hk_user",
        "hk_secret",
    ):
        assert secret not in serialized


@pytest.mark.asyncio
async def test_fetch_linkedin_html_via_live_browser_reuses_existing_tab_without_spawning_popup(
    monkeypatch,
):
    from types import SimpleNamespace
    import playwright.async_api as pw_api
    from app.manual_actions import live_browser_registry as reg_mod
    from app.sources.linkedin.request import fetch_linkedin_html_via_live_browser

    detail_html = """
    <html><body>
      <h2 class="top-card-layout__title">Staff Engineer</h2>
      <div class="description__text"><p>Build distributed systems.</p></div>
    </body></html>
    """

    class _FakePage:
        def __init__(self, url: str, *, closed: bool = False) -> None:
            self.url = url
            self._closed = closed
            self.goto_urls: list[str] = []
            self.close_calls = 0

        def is_closed(self) -> bool:
            return self._closed

        async def goto(self, target_url: str, **_kwargs):
            self.goto_urls.append(target_url)
            self.url = target_url
            return SimpleNamespace(status=200)

        async def content(self) -> str:
            return detail_html

        async def close(self) -> None:
            self.close_calls += 1
            self._closed = True

    class _FakeContext:
        def __init__(self, pages: list[_FakePage]) -> None:
            self.pages = pages
            self.new_page_calls = 0

        async def new_page(self) -> _FakePage:
            self.new_page_calls += 1
            page = _FakePage("about:blank")
            self.pages.append(page)
            return page

    existing_tab = _FakePage("https://www.linkedin.com/jobs/view/4497144570/")
    fake_context = _FakeContext([_FakePage("edge://newtab/"), existing_tab])

    class _FakePlaywrightCM:
        async def __aenter__(self):
            async def _connect_over_cdp(_endpoint: str):
                return SimpleNamespace(contexts=[fake_context])

            return SimpleNamespace(
                chromium=SimpleNamespace(connect_over_cdp=_connect_over_cdp)
            )

        async def __aexit__(self, *_args):
            return None

    monkeypatch.setattr(
        reg_mod,
        "get_live_browser_registry",
        lambda: SimpleNamespace(
            get=lambda _profile: SimpleNamespace(debug_port=53293, status="live")
        ),
    )
    monkeypatch.setattr(pw_api, "async_playwright", lambda: _FakePlaywrightCM())

    result = await fetch_linkedin_html_via_live_browser(
        "https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/4497144571",
        kind="detail",
        profile_path="/app/.host_browser_profiles/linkedin-browser-profile",
    )
    assert result.status_code == 200
    assert fake_context.new_page_calls == 0
    assert existing_tab.close_calls == 0
    assert existing_tab.goto_urls == [
        "https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/4497144571"
    ]

    # Fallback: when no usable tab exists, creates a temporary tab and closes it cleanly.
    empty_context = _FakeContext([_FakePage("edge://newtab/")])
    fake_context = empty_context
    result_fallback = await fetch_linkedin_html_via_live_browser(
        "https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/4497144572",
        kind="detail",
        profile_path="/app/.host_browser_profiles/linkedin-browser-profile",
    )
    assert result_fallback.status_code == 200
    assert empty_context.new_page_calls == 1
    assert empty_context.pages[-1].close_calls == 1


@pytest.mark.asyncio
async def test_linkedin_legacy_resume_skips_proven_publications_but_recovers_unsaved_prefix(
    stage5_db,
):
    from app.models.company import Company
    from app.models.job import Job
    from app.sources.linkedin.request import LinkedInFetchResult
    from app.workflows import linkedin_flows

    _engine, factory = stage5_db
    with factory() as db:
        comp = Company(
            company_id="linkedin:acme",
            source_site="linkedin",
            source_company_id="acme",
            name="Acme Corp",
        )
        db.add(comp)
        db.flush()
        db.add(
            Job(
                job_id="linkedin:9003",
                source_site="linkedin",
                source_job_id="9003",
                company_id=comp.id,
                title="Already Published Role",
                is_deleted=False,
            )
        )
        db.commit()

    search_html = """
    <ul>
      <li><div class="base-card" data-entity-urn="urn:li:jobPosting:9001">
        <a class="base-card__full-link" href="https://hk.linkedin.com/jobs/view/role-1-9001">Role 1</a>
        <h3 class="base-search-card__title">Before Checkpoint</h3>
        <h4 class="base-search-card__subtitle">Acme Corp</h4>
        <span class="job-search-card__location">Hong Kong</span>
      </div></li>
      <li><div class="base-card" data-entity-urn="urn:li:jobPosting:9002">
        <a class="base-card__full-link" href="https://hk.linkedin.com/jobs/view/role-2-9002">Role 2</a>
        <h3 class="base-search-card__title">Resume Target Role</h3>
        <h4 class="base-search-card__subtitle">Acme Corp</h4>
        <span class="job-search-card__location">Hong Kong</span>
      </div></li>
      <li><div class="base-card" data-entity-urn="urn:li:jobPosting:9003">
        <a class="base-card__full-link" href="https://hk.linkedin.com/jobs/view/role-3-9003">Role 3</a>
        <h3 class="base-search-card__title">Already Published Role</h3>
        <h4 class="base-search-card__subtitle">Acme Corp</h4>
        <span class="job-search-card__location">Hong Kong</span>
      </div></li>
    </ul>
    """
    detail_html = """
    <html><body>
      <h2 class="top-card-layout__title">Resume Target Role</h2>
      <a class="topcard__org-name-link" href="https://www.linkedin.com/company/acme">Acme Corp</a>
      <span class="topcard__flavor topcard__flavor--bullet">Hong Kong</span>
      <div class="description__text"><p>Full description for 9002.</p></div>
    </body></html>
    """
    fetched_detail_urls: list[str] = []

    async def _fake_cdp(url: str, *, kind: str = "search", params=None):
        if kind == "search":
            return LinkedInFetchResult(
                url=url,
                status_code=200,
                html="" if int((params or {}).get("start", 0)) > 0 else search_html,
                lease_identity="live_browser_cdp",
                attempts=1,
                params=dict(params or {}),
            )
        fetched_detail_urls.append(url)
        return LinkedInFetchResult(
            url=url,
            status_code=200,
            html=detail_html.replace("9002", url.rsplit("/", 1)[-1]),
            lease_identity="live_browser_cdp",
            attempts=1,
        )

    res = await linkedin_flows.linkedin_jobs_crawl_flow.fn(
        query_targets=[
            {
                "classification_id": "linkedin:it",
                "parameters": {"function_code": "it", "country_code": "HK"},
            }
        ],
        max_pages=1,
        session_factory=factory,
        sync_meilisearch=False,
        resume_context={
            "resume_strategy": "reuse_open_browser",
            "target_index": 0,
            "start_offset": 0,
            "source_job_id": "9002",
        },
        cdp_fetcher=_fake_cdp,
        enforce_pacing=False,
    )
    assert res["jobs_created"] == 2
    assert res["jobs_skipped"] == 1
    assert [url.rsplit("/", 1)[-1] for url in fetched_detail_urls] == ["9001", "9002"]
    with factory() as db:
        assert {row.source_job_id for row in db.query(Job).all()} == {"9001", "9002", "9003"}


def test_job_upsert_reprojects_changed_salary_and_batch_lookup_uses_one_query(stage5_db):
    engine, factory = stage5_db
    repo = JobRepository()
    with factory() as db:
        company = Company(
            company_id="jobsdb-company", source_site="jobsdb",
            source_company_id="company", name="Example",
        )
        db.add(company)
        db.flush()
        key = {"source_site": "jobsdb", "source_job_id": "1"}
        for i in range(5):
            job, action = repo.upsert_source_job(
                db,
                {
                    **key,
                    "source_job_id": str(i),
                    "job_id": str(i),
                    "title": f"Role {i}",
                    "company_id": company.id,
                    "salary_range": "$600,000 per year",
                    "salary_min": 600000,
                    "salary_max": 600000,
                },
                auto_commit=False,
            )
            assert action == "created"
            assert job.normalized_monthly_salary_min == 50000
            assert job.effective_salary_currency == "HKD"
        db.commit()

        def update(**partial):
            job, action = repo.upsert_source_job(db, {**key, **partial}, auto_commit=False)
            assert action == "updated"
            return job

        job = update(salary_max=720000)
        assert job.normalized_monthly_salary_min == 50000
        assert job.normalized_monthly_salary_max == 60000
        job = update(salary_range="$6,000 per month", salary_min=6000, salary_max=6000)
        assert job.salary_period == "monthly"
        assert job.normalized_monthly_salary_max == 6000
        job = update(country_code="SG")
        assert job.effective_salary_currency == "SGD" and job.currency_inferred
        job = update(salary_currency="USD", salary_period="hourly")
        assert job.effective_salary_currency == "USD" and not job.currency_inferred
        assert job.normalized_monthly_salary_min is job.normalized_monthly_salary_max is None
        job = update(salary_range=None, salary_min=None, salary_max=None, salary_currency=None)
        assert job.effective_salary_currency is None
        assert job.salary_period is None
        db.commit()
    statements = []

    def observe(_conn, _cursor, sql, *_args):
        statements.append(sql.lower())

    with factory() as db:
        event.listen(engine, "before_cursor_execute", observe)
        try:
            ids = ["0", "1", "2", "3", "4", "2", " 1 ", "absent"]
            rows = repo.list_existing_jobs_by_source_ids(db, source_site="jobsdb", source_job_ids=ids)
            assert set(rows) == {str(i) for i in range(5)}
            assert all(row.source_site == "jobsdb" and row.source_job_id == key for key, row in rows.items())
            assert len(statements) == 1
            statements.clear()
            assert repo.published_source_ids(db, source_site="jobsdb", source_job_ids=ids) == set(rows)
            assert len(statements) == 1 and "raw_data" not in statements[0]
        finally:
            event.remove(engine, "before_cursor_execute", observe)


def test_repository_lookups_do_not_treat_query_failures_as_missing(stage5_db, monkeypatch):
    from sqlalchemy.exc import OperationalError

    _, factory = stage5_db
    jobs, companies = JobRepository(), CompanyRepository()
    with factory() as db:
        def fail(*_args):
            raise OperationalError("SELECT", {}, RuntimeError("read failed"))

        with monkeypatch.context() as patch:
            patch.setattr(db, "query", fail)
            for lookup in [
                lambda: jobs.get_existing_job_ids(db, ["job"]),
                lambda: jobs.get_job_by_job_id(db, "job"),
                lambda: jobs.get_job_by_source_key(db, source_site="jobsdb", source_job_id="job"),
                lambda: jobs.list_existing_jobs_by_source_ids(
                    db, source_site="jobsdb", source_job_ids=["job"],
                ),
                lambda: companies.get_company_by_source_key(
                    db, source_site="jobsdb", source_company_id="company",
                ),
                lambda: companies.get_company_by_company_id(db, "company"),
                lambda: companies.get_company_by_name(db, "Example"),
            ]:
                with pytest.raises(OperationalError, match="read failed"):
                    lookup()
            assert jobs.list_existing_jobs_by_source_ids(
                db, source_site="jobsdb", source_job_ids=["job"], raise_on_error=False,
            ) == {}
        assert db.query(Job).count() == 0
