"""Tests for Stage 9 declarative SourceSpec registry, Alembic 0010, and generic runtime."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import timedelta
from io import StringIO
from pathlib import Path
import re
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

from alembic import command
from alembic.config import Config
import httpx
import pytest
from sqlalchemy import (
    CheckConstraint,
    Column,
    MetaData,
    String,
    Table,
    create_engine,
    inspect as sa_inspect,
    text,
)
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.crawl_control.contracts import (
    GenericSourceQueryTargetParametersV1,
    QueryTargetSnapshotV1,
)
from app.crawl_modes import get_supported_crawl_modes
from app.database import Base
from app.job_intelligence.foundation import Provenance
from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.job_intelligence.source_attributes.adapters import GenericSourceEvidenceAdapter
from app.models.canonical_employer import CanonicalEmployer
from app.models.crawl_job import CrawlJob
from app.models.crawl_job_listing import CrawlJobListing
from app.models.job import Job
from app.models.source_job_attributes import EmploymentType
from app.scraper.manual_action import (
    SOURCE_BROWSER_PROFILE_DIR_NAMES,
    ManualActionRequiredError,
    derive_source_browser_profile_path,
)
from app.scraper.proxy_rotation import (
    InMemoryProxyHealthService,
    ProxyLease,
    ProxySelectionPolicy,
    SourceProxyRuntime,
    StaticProxyProvider,
)
from app.services.canonical_employer_service import (
    CanonicalEmployerService,
    detect_agency_kind,
)
from app.services.scraper_pacing_settings_service import (
    BROWSER_BACKED_SOURCES,
    HTTP_ONLY_SOURCES,
    is_browser_backed_source,
)
from app.services.source_sites import (
    ACTIVE_CRAWL_SOURCE_SITES,
    SUPPORTED_SOURCE_SITES,
    build_source_groups,
    build_source_sites,
    is_supported_source_site,
)
from app.source_classifications.adapters.generic import GenericSourceClassificationAdapter
from app.sources.connectors.agency_base import RecruitmentAgencyConnector
from app.sources.connectors.base import (
    BaseSourceConnector,
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    SourceBlockedError,
    detect_waf_or_block,
    extract_json_ld_job_postings,
)
from app.sources.contracts import (
    build_generic_canonical_job,
    build_generic_company_data,
)
from app.sources.registry import (
    ALL_SOURCE_SPECS,
    GENERIC_SOURCE_KEYS,
    LEGACY_SOURCE_KEYS,
    get_source_spec,
)
from app.utils.job_urls import build_job_url
from app.utils.time import utc_now
from app.workflows.generic_source_flows import generic_source_crawl_flow


@pytest.fixture()
def stage9_session_factory():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    sqlite_safe_tables = [
        table
        for table in Base.metadata.sorted_tables
        if not any(
            "~" in str(getattr(c, "sqltext", ""))
            for c in table.constraints
        )
    ]
    Base.metadata.create_all(bind=engine, tables=sqlite_safe_tables)
    factory = sessionmaker(bind=engine, autocommit=False, autoflush=False)
    db = factory()
    try:
        for code, label, sort_order in EMPLOYMENT_TYPE_SEEDS:
            db.add(EmploymentType(code=code, label=label, sort_order=sort_order))
        db.commit()
    finally:
        db.close()
    try:
        yield factory
    finally:
        engine.dispose()


def test_declarative_source_spec_registry_invariants():
    assert len(LEGACY_SOURCE_KEYS) == 5
    assert len(GENERIC_SOURCE_KEYS) == 25
    assert len(ALL_SOURCE_SPECS) == 30
    assert len(SUPPORTED_SOURCE_SITES) == 30
    assert ACTIVE_CRAWL_SOURCE_SITES == SUPPORTED_SOURCE_SITES

    slug_re = re.compile(r"^[a-z][a-z0-9_]{1,31}$")
    seen_keys: set[str] = set()
    for spec in ALL_SOURCE_SPECS:
        assert slug_re.match(spec.key), f"Invalid slug: {spec.key}"
        assert spec.key not in seen_keys
        seen_keys.add(spec.key)
        assert is_supported_source_site(spec.key)
        if spec.is_agency:
            assert spec.canonical_agency_name
            assert detect_agency_kind(spec.canonical_agency_name) == "agency"

    # 4 legacy browser + 5 new WAF browser (incl. ambition_hk) = 9 browser-backed; 21 HTTP-only
    assert BROWSER_BACKED_SOURCES == frozenset(
        {
            "jobsdb",
            "ctgoodjobs",
            "offertoday",
            "jobstreet_sg",
            "cyberport",
            "jump_mingpao",
            "wellfound",
            "robert_walters",
            "ambition_hk",
        }
    )
    assert len(HTTP_ONLY_SOURCES) == 21
    assert not is_browser_backed_source("indeed_hk")
    assert not is_browser_backed_source("hkstp")
    assert not is_browser_backed_source("michael_page")
    assert is_browser_backed_source("robert_walters")
    assert is_browser_backed_source("wellfound")

    # Crawl modes & browser profiles
    assert get_supported_crawl_modes("hkstp") == ("headless",)
    assert get_supported_crawl_modes("robert_walters") == ("headless", "headed")
    assert "robert_walters" in SOURCE_BROWSER_PROFILE_DIR_NAMES
    assert (
        derive_source_browser_profile_path("robert_walters", "/tmp/profiles/jobsdb-browser-profile")
        == "/tmp/profiles/robert-walters-browser-profile"
    )

    # Capabilities metadata
    sites_payload = build_source_sites()
    assert len(sites_payload) == 30
    assert sites_payload["hkstp"]["group"] == "ecosystems"
    assert sites_payload["hkstp"]["payload_hydrates_detail"] is True
    assert sites_payload["hkstp"]["is_browser_backed"] is False
    assert sites_payload["michael_page"]["group"] == "agencies"
    assert sites_payload["michael_page"]["is_agency"] is True
    assert sites_payload["michael_page"]["canonical_agency_name"] == "Michael Page"
    assert [g["key"] for g in build_source_groups()] == ["boards", "ecosystems", "agencies"]

    # Query-string URL builder preserves `=`
    assert build_job_url("indeed_hk", "indeed_hk:abc123") == "https://hk.indeed.com/viewjob?jk=abc123"
    assert build_job_url("michael_page", "michael_page:999") == "https://www.michaelpage.com.hk/job-detail/999"


def test_alembic_0010_offline_sql_and_online_sqlite_roundtrip(request):
    cfg = Config("alembic.ini")
    buf = StringIO()
    cfg.attributes["configure_logger"] = False
    cfg.attributes["database_url"] = "postgresql://admin:dev_password@localhost:5432/jobsdb"
    cfg.attributes["output_buffer"] = buf
    command.upgrade(cfg, "0009_browser_budget_lightweight:0010_source_site_slug_checks", sql=True)
    ddl = buf.getvalue()
    assert "source_site ~ '^[a-z][a-z0-9_]{1,31}$'" in ddl
    assert "ALTER TABLE crawl_job_listings ALTER COLUMN source_classification_id TYPE VARCHAR(255)" in ddl
    for constraint_name in (
        "ck_crawl_dispatch_plans_source_site",
        "ck_source_classification_source",
        "ck_job_source_attribute_projection_source",
        "ck_job_source_classification_path_source",
        "ck_job_source_employment_label_source",
    ):
        assert constraint_name in ddl

    # Verify online SQLite upgrade allows new generic source slugs cleanly
    engine = create_engine("sqlite:///:memory:")
    request.addfinalizer(engine.dispose)
    meta = MetaData()
    Table(
        "source_classifications",
        meta,
        Column("id", String(64), primary_key=True),
        Column("source_site", String(32), nullable=False),
        CheckConstraint(
            "source_site IN ('jobsdb', 'ctgoodjobs', 'offertoday', 'jobstreet_sg', 'linkedin')",
            name="ck_source_classification_source",
        ),
    )
    meta.create_all(engine)

    with engine.begin() as conn:
        from alembic.runtime.migration import MigrationContext
        from alembic.operations import Operations
        import importlib.util

        mig_path = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "0010_source_site_slug_checks.py"
        spec = importlib.util.spec_from_file_location("mig_0010", mig_path)
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx):
            mod.upgrade()

        conn.execute(
            text("INSERT INTO source_classifications (id, source_site) VALUES ('1', 'michael_page')")
        )
        checks = sa_inspect(conn).get_check_constraints("source_classifications")
        assert any(ck.get("name") == "ck_source_classification_source" for ck in checks)


def test_generic_query_target_contract_and_evidence_adapter():
    params = GenericSourceQueryTargetParametersV1(
        native_id="technology",
        query_kind="category",
        url_path="/jobs/technology",
        country_code="HK",
    )
    from app.source_classifications.domain import SourceQueryTarget

    target = SourceQueryTarget(
        adapter="michael_page.catalog",
        classification_id="michael_page:technology",
        payload=params.model_dump(mode="json"),
    )
    snap = QueryTargetSnapshotV1.from_source_target(target)
    assert snap.adapter == "michael_page.catalog"
    assert snap.classification_id == "michael_page:technology"

    evidence = GenericSourceEvidenceAdapter("hkstp").extract(
        {
            "source_classification_id": "hkstp:ai_data",
            "source_classification_name": "AI & Data",
            "employment_type": "Full-Time / Permanent, 合約",
            "work_arrangement": "Hybrid",
        },
        provenance=Provenance(
            method="source_parser",
            source_site="hkstp",
            mapping_id="hkstp-generic-v1",
            evidence_refs=({"kind": "hkstp_job_posting"},),
            captured_at=utc_now(),
        ),
    )
    assert len(evidence.classification_paths) == 1
    assert evidence.classification_paths[0].nodes[0].source_classification_id == "hkstp:ai_data"
    mapped_codes = [item.mapped_type_code for item in evidence.employment_labels]
    assert mapped_codes == ["full_time", "permanent", "contract"]
    assert evidence.work_arrangements == ("Hybrid",)


def test_waf_detection_and_json_ld_extraction():
    blocked = detect_waf_or_block(
        source_site="robert_walters",
        status_code=403,
        url="https://www.robertwalters.com.hk/jobs.html",
        body="<html><title>Access to this page has been denied</title></html>",
    )
    assert isinstance(blocked, SourceBlockedError)
    assert blocked.classification == "access_denied"

    titleless_px = detect_waf_or_block(
        source_site="robert_walters",
        status_code=403,
        url="https://www.robertwalters.com.hk/jobs.html",
        body='{"appId":"PX12345","blockScript":"/px-captcha"}',
    )
    assert isinstance(titleless_px, SourceBlockedError)
    assert titleless_px.http_status == 403

    html = """
    <html><head>
    <script type="application/ld+json">
    {"@context":"https://schema.org","@type":"JobPosting","title":"Quant Developer",
     "description":"<p>Build low-latency trading engines.</p>",
     "hiringOrganization":{"@type":"Organization","name":"Alpha Fund"},
     "baseSalary":{"@type":"MonetaryAmount","currency":"HKD","value":{"minValue":70000,"maxValue":90000,"unitText":"MONTH"}},
     "employmentType":"FULL_TIME","datePosted":"2026-12-01"}
    </script></head></html>
    """
    postings = extract_json_ld_job_postings(html)
    assert len(postings) == 1
    assert postings[0]["title"] == "Quant Developer"


class _FakeFeedHydratedConnector(BaseSourceConnector):
    source_site = "hkstp"
    payload_hydrates_detail = True

    def __init__(self) -> None:
        self.detail_fetch_calls = 0

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return (ConnectorCategory(native_id="all", label="All HKSTP Jobs", query_kind="feed"),)

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        del client, target, browser_runner
        if page > 1:
            return ListingPageResult(cards=[], has_more=False)
        return ListingPageResult(
            cards=[
                ListingCard(
                    source_job_id="HKSTP-001",
                    source_url="https://www.hkstp.org/jobs/HKSTP-001",
                    title="AI Research Engineer",
                    company_name="Science Park Robotics Limited",
                    location="Sha Tin, Hong Kong",
                    salary_range="HK$45,000 - HK$60,000 per month",
                    employment_type="Full Time",
                    posted_date="2026-12-01",
                    description="Develop computer vision and robotics navigation algorithms in HKSTP.",
                    source_classification_id="hkstp:all",
                    source_classification_name="All HKSTP Jobs",
                    has_full_detail=True,
                )
            ],
            has_more=False,
        )

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: Any = None,
    ) -> JobDetailData:
        self.detail_fetch_calls += 1
        raise AssertionError("Feed-hydrated source should not call fetch_job_detail")


class _FakeAgencyConnector(RecruitmentAgencyConnector):
    source_site = "michael_page"
    canonical_agency_name = "Michael Page"

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return (ConnectorCategory(native_id="technology", label="Technology"),)

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        del client, target, browser_runner
        if page > 1:
            return ListingPageResult(cards=[], has_more=False)
        return ListingPageResult(
            cards=[
                self.build_agency_card(
                    source_job_id="MP-777",
                    source_url="https://www.michaelpage.com.hk/job-detail/mp-777",
                    title="VP Platform Engineering",
                    location="Central, Hong Kong",
                    salary_range="HK$85,000 - HK$110,000 per month",
                    employment_type="Permanent",
                    classification_native_id="technology",
                    classification_label="Technology",
                    job_ref="JN-122026-777",
                    consultant_name="Alex Chan",
                )
            ],
            has_more=False,
        )

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: Any = None,
    ) -> JobDetailData:
        del client, browser_runner
        return self.build_agency_detail(
            source_job_id=str(card["source_job_id"]),
            source_url=str(card["source_url"]),
            title=str(card["title"]),
            description="Lead cloud infrastructure engineering for a Tier-1 bank client in Hong Kong.",
            location="Central, Hong Kong",
            salary_range="HK$85,000 - HK$110,000 per month",
            employment_type="Permanent",
            classification_id="michael_page:technology",
            classification_label="Technology",
            job_ref="JN-122026-777",
            consultant_name="Alex Chan",
        )


class _BlockedConnector(BaseSourceConnector):
    source_site = "robert_walters"

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return (ConnectorCategory(native_id="all", label="All Jobs"),)

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        del client, target, page, browser_runner
        raise SourceBlockedError(
            "Cloudflare Turnstile challenge encountered",
            source_site=self.source_site,
            classification="waf_challenge",
            blocked_url="https://www.robertwalters.com.hk/jobs.html",
            http_status=403,
        )


def test_generic_flow_listing_and_feed_hydrated_detail(stage9_session_factory):
    connector = _FakeFeedHydratedConnector()
    adapter = GenericSourceClassificationAdapter("hkstp", connector_factory=lambda: connector)
    catalog = adapter.discover()
    assert len(catalog.nodes) == 1
    targets = adapter.compile(catalog.nodes[0])
    assert targets[0].adapter == "hkstp.catalog"

    db = stage9_session_factory()
    crawl_job = CrawlJob(
        id=uuid4(),
        source_site="hkstp",
        request_payload={"crawl_phase": "listing"},
        status="running",
        trigger_type="manual",
    )
    db.add(crawl_job)
    db.commit()
    crawl_job_id = str(crawl_job.id)
    db.close()

    listing_result = asyncio.run(
        generic_source_crawl_flow.fn(
            source_site="hkstp",
            crawl_phase="listing",
            query_targets=[{"parameters": targets[0].payload, "classification_id": targets[0].classification_id}],
            max_pages=2,
            crawl_job_id=crawl_job_id,
            session_factory=stage9_session_factory,
            connector=connector,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    )
    assert listing_result["status"] == "completed"
    assert listing_result["listings_staged"] == 1

    detail_result = asyncio.run(
        generic_source_crawl_flow.fn(
            source_site="hkstp",
            crawl_phase="detail",
            client_factory=lambda: pytest.fail("A feed-complete item should not initialize HTTP"),
            crawl_job_id=crawl_job_id,
            session_factory=stage9_session_factory,
            connector=connector,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    )
    assert detail_result["status"] == "completed"
    assert detail_result["jobs_created"] == 1
    assert detail_result["detail_hydrated_count"] == 1
    assert detail_result["detail_fetched_count"] == 0
    assert connector.detail_fetch_calls == 0

    db = stage9_session_factory()
    try:
        job = db.query(Job).filter(Job.source_site == "hkstp").one()
        assert job.title == "AI Research Engineer"
        assert job.country_code == "HK"
        assert job.salary_min == 45000
        assert job.salary_max == 60000
        assert job.effective_salary_currency == "HKD"
        listing = db.query(CrawlJobListing).filter(CrawlJobListing.source_site == "hkstp").one()
        assert listing.detail_status == "completed"
        assert listing.detail_attempts == 1
        assert listing.detail_started_at <= listing.detail_completed_at
    finally:
        db.close()


def test_generic_flow_agency_adr0012_attribution_and_manual_action_block(stage9_session_factory):
    connector = _FakeAgencyConnector()
    db = stage9_session_factory()
    crawl_job = CrawlJob(
        id=uuid4(),
        source_site="michael_page",
        request_payload={"crawl_phase": "listing"},
        status="running",
        trigger_type="manual",
    )
    db.add(crawl_job)
    db.commit()
    crawl_job_id = str(crawl_job.id)
    db.close()

    asyncio.run(
        generic_source_crawl_flow.fn(
            source_site="michael_page",
            crawl_phase="listing",
            max_pages=1,
            crawl_job_id=crawl_job_id,
            session_factory=stage9_session_factory,
            connector=connector,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    )
    detail_result = asyncio.run(
        generic_source_crawl_flow.fn(
            source_site="michael_page",
            crawl_phase="detail",
            crawl_job_id=crawl_job_id,
            session_factory=stage9_session_factory,
            connector=connector,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    )
    assert detail_result["jobs_created"] == 1

    db = stage9_session_factory()
    try:
        job = db.query(Job).filter(Job.source_site == "michael_page").one()
        assert job.company.name == "Michael Page"
        assert job.company.source_company_id == "agency"
        assert job.company.industry is None
        employer = db.get(CanonicalEmployer, job.company.canonical_employer_id)
        assert employer is not None
        assert employer.employer_kind == "agency"
        assert job.raw_data["job_ref"] == "JN-122026-777"
        assert job.raw_data["consultant_name"] == "Alex Chan"
        assert CanonicalEmployerService(db).detect_kind("Morgan Philips Hong Kong") == "agency"
    finally:
        db.close()

    # Verify canonical builder never leaks client industry for agency specs
    canonical = build_generic_canonical_job(
        "hays",
        {
            "source_job_id": "123",
            "title": "DevOps Engineer",
            "company_name": "Wrong Client Name",
            "source_industry_label": "Financial Services",
        },
    )
    company_data = build_generic_company_data(canonical)
    assert company_data["name"] == "Hays"
    assert company_data["source_company_id"] == "agency"
    assert company_data["industry"] is None

    # Verify WAF challenge translates to ManualActionRequiredError cleanly
    blocked_connector = _BlockedConnector()
    spec = get_source_spec("robert_walters")
    assert spec is not None and spec.is_browser_backed
    with pytest.raises(ManualActionRequiredError) as exc_info:
        asyncio.run(
            generic_source_crawl_flow.fn(
                source_site="hkstp",  # use HTTP transport to avoid spawning real Playwright in unit test
                crawl_phase="listing",
                max_pages=1,
                session_factory=stage9_session_factory,
                connector=blocked_connector,
                sync_meilisearch=False,
                enable_pacing=False,
            )
        )
    assert exc_info.value.classification == "waf_challenge"
    assert "robertwalters.com.hk" in (exc_info.value.blocked_url or "")


def test_review_fixes_capabilities_enrichment_multi_source_caps_and_backlog_snapshot(
    stage9_session_factory,
):
    from types import SimpleNamespace
    from app.crawl_control.contracts import (
        MultiSourceLaunchDispatchItemV1,
        MultiSourceLaunchDispatchRequestV1,
        MultiSourceLaunchPreviewRequestV1,
        MultiSourceLaunchSourceSpecV1,
    )
    from app.services.runtime_capabilities_service import _source_capabilities
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

    # 1. /api/capabilities preserves all enriched SourceSpec fields (Critical #1)
    caps = _source_capabilities()
    assert len(caps) == 30
    mp = caps["michael_page"]
    assert mp["group"] == "agencies"
    assert mp["group_label"] == "Recruitment Agencies"
    assert mp["is_agency"] is True
    assert mp["canonical_agency_name"] == "Michael Page"
    assert mp["is_browser_backed"] is False
    assert mp["origin_label"] == "Michael Page HK"
    assert "allowed_proxy_modes" in mp and "polite_pacing" in mp and "balanced_pacing" in mp
    assert caps["hkstp"]["payload_hydrates_detail"] is True
    assert caps["cyberport"]["is_browser_backed"] is True

    # 2. MultiSourceLaunch accepts all 21 HTTP-only sources & 30 sources / 60 dispatch items (Critical #3)
    http_specs = [
        MultiSourceLaunchSourceSpecV1(source_site=s)
        for s in sorted(HTTP_ONLY_SOURCES)
    ]
    assert len(http_specs) == 21
    preview_req = MultiSourceLaunchPreviewRequestV1(phase="detail", sources=http_specs)
    assert len(preview_req.sources) == 21

    all_dispatch_items = [
        MultiSourceLaunchDispatchItemV1(
            source_site=spec.key,
            plan_id=uuid4(),
            confirmation_token="tok-123",
            expected_plan_fingerprint="a" * 64,
        )
        for spec in ALL_SOURCE_SPECS
    ] * 2
    dispatch_req = MultiSourceLaunchDispatchRequestV1(items=all_dispatch_items)
    assert len(dispatch_req.items) == 60

    # 3. DetailRuntimePlan strict Backlog Snapshot (empty targets never spills to live DB;
    #    claimed "running" targets + sibling listing_ids settle cleanly & record detail_error_message)
    db = stage9_session_factory()
    crawl_job = CrawlJob(
        id=uuid4(),
        source_site="hkstp",
        request_payload={"crawl_phase": "detail"},
        status="running",
        trigger_type="manual",
    )
    crawl_job_prior = CrawlJob(
        id=uuid4(),
        source_site="hkstp",
        request_payload={"crawl_phase": "listing"},
        status="completed",
        trigger_type="manual",
    )
    db.add_all([crawl_job, crawl_job_prior])
    # Seed 1 pending row outside snapshot + 2 claimed "running" sibling rows inside snapshot
    outside_row = CrawlJobListing(
        id=uuid4(),
        crawl_job_id=crawl_job.id,
        source_site="hkstp",
        source_job_id="OUTSIDE-1",
        source_url="https://www.hkstp.org/jobs/OUTSIDE-1",
        source_classification_id="hkstp:all",
        detail_status="pending",
        listing_payload={
            "source_job_id": "OUTSIDE-1",
            "source_url": "https://www.hkstp.org/jobs/OUTSIDE-1",
            "title": "Outside Snapshot Role",
            "company_name": "Outside Co",
            "description": "Should not be touched when frozen snapshot is empty or scoped.",
            "has_full_detail": True,
        },
    )
    sibling_a = CrawlJobListing(
        id=uuid4(),
        crawl_job_id=crawl_job.id,
        source_site="hkstp",
        source_job_id="SNAP-1",
        source_url="https://www.hkstp.org/jobs/SNAP-1",
        source_classification_id="hkstp:all",
        detail_status="running",
        listing_payload={
            "source_job_id": "SNAP-1",
            "source_url": "https://www.hkstp.org/jobs/SNAP-1",
            "title": "Frozen Snapshot Engineer",
            "company_name": None,  # exercises fallback company_name -> source_site
            "description": "Complete description hydrated from frozen Backlog Snapshot.",
            "has_full_detail": True,
        },
    )
    sibling_b = CrawlJobListing(
        id=uuid4(),
        crawl_job_id=crawl_job_prior.id,
        source_site="hkstp",
        source_job_id="SNAP-1",
        source_url="https://www.hkstp.org/jobs/SNAP-1",
        source_classification_id="hkstp:all",
        detail_status="running",
        listing_payload=dict(sibling_a.listing_payload),
    )
    db.add_all([outside_row, sibling_a, sibling_b])
    db.commit()
    outside_id, sib_a_id, sib_b_id, cj_id = outside_row.id, sibling_a.id, sibling_b.id, str(crawl_job.id)
    db.close()

    connector = _FakeFeedHydratedConnector()
    # 3a. Empty frozen snapshot must process 0 items (never spill to outside_row!)
    empty_plan = SimpleNamespace(targets=(), complete_run_cap=50)
    empty_res = asyncio.run(
        generic_source_crawl_flow.fn(
            source_site="hkstp",
            crawl_phase="detail",
            crawl_job_id=cj_id,
            detail_runtime_plan=empty_plan,
            session_factory=stage9_session_factory,
            connector=connector,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    )
    assert empty_res["jobs_created"] == 0
    assert empty_res["cards_seen"] == 0

    # 3b. Frozen snapshot with claimed "running" sibling rows settles BOTH siblings & leaves outside_row untouched
    scoped_plan = SimpleNamespace(
        targets=(SimpleNamespace(listing_ids=(sib_a_id, sib_b_id)),),
        complete_run_cap=50,
    )
    scoped_res = asyncio.run(
        generic_source_crawl_flow.fn(
            source_site="hkstp",
            crawl_phase="detail",
            crawl_job_id=cj_id,
            detail_runtime_plan=scoped_plan,
            session_factory=stage9_session_factory,
            connector=connector,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    )
    assert scoped_res["jobs_created"] == 1
    assert scoped_res["detail_hydrated_count"] == 1
    assert scoped_res["detail_run_completed"] == 1
    assert scoped_res["detail_snapshot_target_count"] == 1
    assert scoped_res["detail_snapshot_fetched_count"] == 1
    assert scoped_res["detail_snapshot_remaining_count"] == 0

    db = stage9_session_factory()
    try:
        refreshed_outside = db.get(CrawlJobListing, outside_id)
        refreshed_a = db.get(CrawlJobListing, sib_a_id)
        refreshed_b = db.get(CrawlJobListing, sib_b_id)
        assert refreshed_outside is not None and refreshed_outside.detail_status == "pending"
        assert refreshed_a is not None and refreshed_a.detail_status == "completed"
        assert refreshed_b is not None and refreshed_b.detail_status == "completed"
        assert refreshed_a.published_job_id is not None
        assert refreshed_b.published_job_id == refreshed_a.published_job_id
        assert refreshed_a.detail_completed_at is not None
    finally:
        db.close()

    # 3c. Re-running the same frozen snapshot skips already-completed targets (resume idempotency)
    rerun_res = asyncio.run(
        generic_source_crawl_flow.fn(
            source_site="hkstp",
            crawl_phase="detail",
            crawl_job_id=cj_id,
            detail_runtime_plan=scoped_plan,
            session_factory=stage9_session_factory,
            connector=connector,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    )
    assert rerun_res["cards_seen"] == 0

    # 4. Multi-worker browser profile isolation (ADR-0015)
    runner_w1 = GenericBrowserSourceRunner(
        source_site="robert_walters",
        worker_index=1,
        browser_profile_path="/tmp/test-profiles/robert-walters-browser-profile",
    )
    runner_w2 = GenericBrowserSourceRunner(
        source_site="robert_walters",
        worker_index=2,
        browser_profile_path="/tmp/test-profiles/robert-walters-browser-profile",
    )
    try:
        paths = [Path(runner._resolve_profile_dir()) for runner in (runner_w1, runner_w2)]
        assert paths[0] != paths[1]
        assert paths[1].name.endswith("-w2")
        assert all(path.is_dir() for path in paths)
    finally:
        asyncio.run(runner_w1.close())
        asyncio.run(runner_w2.close())
    assert all(not path.exists() for path in paths)


def test_browser_runner_cdp_attach_resolves_configured_host_and_reuses_open_tab(
    monkeypatch,
):
    from types import SimpleNamespace
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

    captured_urls: list[str] = []
    browser_closed = {"value": False}
    page_closed = {"value": False}
    new_page_calls = {"value": 0}

    class _FakePage:
        url = "https://www.robertwalters.com.hk/accounting-and-finance/jobs.html"

        async def wait_for_selector(self, selector: str, timeout: int = 0) -> None:
            del selector, timeout

        async def content(self) -> str:
            return "<html><body><h1>Jobs</h1><div>Finance Manager</div></body></html>"

        async def close(self) -> None:
            page_closed["value"] = True

    class _FakeContext:
        def __init__(self) -> None:
            self.pages = [_FakePage()]

        async def new_page(self):
            new_page_calls["value"] += 1
            return _FakePage()

        async def close(self) -> None:
            browser_closed["value"] = True

    class _FakeBrowser:
        def __init__(self) -> None:
            self.contexts = [_FakeContext()]

        async def close(self) -> None:
            browser_closed["value"] = True

    class _FakeChromium:
        async def connect_over_cdp(self, url: str):
            captured_urls.append(url)
            return _FakeBrowser()

    class _FakeRegistry:
        def get(self, profile_path: str):
            assert profile_path == "/tmp/test-profiles/robert-walters-browser-profile"
            return SimpleNamespace(debug_port=56663, status="live")

    monkeypatch.setattr(
        "app.sources.connectors.browser_runner.get_live_browser_registry",
        lambda: _FakeRegistry(),
    )
    monkeypatch.setattr(
        "app.sources.connectors.browser_runner.resolve_manual_action_cdp_connect_host",
        lambda host: "192.168.65.254",
    )

    runner = GenericBrowserSourceRunner(
        source_site="robert_walters",
        reuse_open_browser=True,
        browser_profile_path="/tmp/test-profiles/robert-walters-browser-profile",
    )
    runner._playwright = SimpleNamespace(chromium=_FakeChromium())

    async def _exercise() -> None:
        attached = await runner._try_attach_live_cdp(
            "/tmp/test-profiles/robert-walters-browser-profile"
        )
        assert attached is True
        assert captured_urls == ["http://192.168.65.254:56663"]
        res = await runner.fetch_page(
            "https://www.robertwalters.com.hk/accounting-and-finance/jobs.html/"
        )
        assert "Finance Manager" in res.html
        assert new_page_calls["value"] == 0
        await runner.close()
        assert browser_closed["value"] is False
        assert page_closed["value"] is False

    asyncio.run(_exercise())


class _RecordingProxyProvider:
    provider_name = "recording_test_pool"

    def __init__(self, leases: list[ProxyLease]) -> None:
        self._leases = list(leases)
        self._index = 0
        self.quarantined: list[ProxyLease] = []

    async def acquire_lease(self) -> ProxyLease:
        lease = self._leases[min(self._index, len(self._leases) - 1)]
        self._index += 1
        return lease

    async def quarantine(self, lease: ProxyLease) -> None:
        self.quarantined.append(lease)


def _extract_httpx_mount_proxy_urls(client: httpx.AsyncClient) -> dict[str, str]:
    proxy_urls: dict[str, str] = {}
    for pattern, transport in getattr(client, "_mounts", {}).items():
        pool = getattr(transport, "_pool", None)
        proxy_url = getattr(pool, "_proxy_url", None)
        if proxy_url is not None:
            proxy_urls[str(pattern.pattern)] = str(proxy_url)
    return proxy_urls


def test_generic_source_flow_acquires_proxy_lease_and_reports_success(
    stage9_session_factory,
):
    proxy_url = "http://proxy_user:proxy_pass@10.20.30.40:8080"
    proxy_runtime = SourceProxyRuntime(
        source_site="jobs_gov_hk",
        mode="rotating_request",
        provider=StaticProxyProvider(
            proxy_url=proxy_url,
            identity="jobs-gov-hk-proxy-1",
            provider_name="static_test",
        ),
        health_service=InMemoryProxyHealthService(),
        selection_policy=ProxySelectionPolicy(source_site="jobs_gov_hk"),
        enabled=True,
    )

    observed_listing_target_proxies: list[str | None] = []
    observed_listing_client_mounts: list[dict[str, str]] = []
    observed_detail_client_mounts: list[dict[str, str]] = []

    class _ProxyInspectingConnector(BaseSourceConnector):
        source_site = "jobs_gov_hk"
        payload_hydrates_detail = False

        def categories(self) -> tuple[ConnectorCategory, ...]:
            return (ConnectorCategory(native_id="eng", label="Engineering"),)

        async def fetch_listing_page(
            self,
            client: httpx.AsyncClient,
            target: Mapping[str, Any],
            page: int,
            *,
            browser_runner=None,
        ) -> ListingPageResult:
            del browser_runner
            observed_listing_target_proxies.append(target.get("proxy_url"))
            observed_listing_client_mounts.append(_extract_httpx_mount_proxy_urls(client))
            return ListingPageResult(
                cards=[
                    ListingCard(
                        source_job_id=f"jobs-gov-proxy-{page}",
                        source_url=f"https://www2.jobs.gov.hk/jobs/jobs-gov-proxy-{page}",
                        title="Platform Engineer",
                        company_name="HK Gov Tech",
                        location="Hong Kong",
                        source_classification_id="eng",
                        source_classification_name="Engineering",
                        has_full_detail=False,
                    )
                ],
                has_more=False,
            )

        async def fetch_job_detail(
            self,
            client: httpx.AsyncClient,
            card: Mapping[str, Any],
            *,
            browser_runner=None,
        ) -> JobDetailData:
            del browser_runner
            observed_detail_client_mounts.append(_extract_httpx_mount_proxy_urls(client))
            return JobDetailData(
                source_job_id=str(card["source_job_id"]),
                source_url=str(card["source_url"]),
                title=str(card["title"]),
                description="Full job description fetched through proxy.",
                company_name=str(card.get("company_name") or "HK Gov Tech"),
                location="Hong Kong",
            )

    db = stage9_session_factory()
    try:
        crawl_job = CrawlJob(
            source_site="jobs_gov_hk",
            status="running",
            trigger_type="manual",
            request_payload={"crawl_phase": "listing"},
        )
        db.add(crawl_job)
        db.commit()
        crawl_job_id = str(crawl_job.id)
    finally:
        db.close()

    connector = _ProxyInspectingConnector()
    listing_result = asyncio.run(
        generic_source_crawl_flow.fn(
            source_site="jobs_gov_hk",
            crawl_phase="listing",
            query_targets=[{"classification_id": "eng", "classification_name": "Engineering"}],
            max_pages=1,
            crawl_job_id=crawl_job_id,
            session_factory=stage9_session_factory,
            connector=connector,
            proxy_runtime=proxy_runtime,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    )
    assert listing_result["status"] == "completed"
    assert listing_result["listings_staged"] == 1
    assert observed_listing_target_proxies == [proxy_url]
    assert len(observed_listing_client_mounts) == 1
    assert "10.20.30.40" in observed_listing_client_mounts[0]["all://"]
    assert "8080" in observed_listing_client_mounts[0]["all://"]

    snap_after_listing = proxy_runtime.metrics_snapshot()
    assert snap_after_listing["proxy_requests_total"] == 1
    assert snap_after_listing["proxy_requests_success"] == 1
    assert (
        snap_after_listing["proxy_metrics_by_stage"]["listing_page"]["proxy_requests_success"]
        == 1
    )

    detail_result = asyncio.run(
        generic_source_crawl_flow.fn(
            source_site="jobs_gov_hk",
            crawl_phase="detail",
            crawl_job_id=crawl_job_id,
            session_factory=stage9_session_factory,
            connector=connector,
            proxy_runtime=proxy_runtime,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    )
    assert detail_result["status"] == "completed"
    assert detail_result["jobs_created"] == 1
    assert len(observed_detail_client_mounts) == 1
    assert "10.20.30.40" in observed_detail_client_mounts[0]["all://"]
    assert "8080" in observed_detail_client_mounts[0]["all://"]

    snap_after_detail = proxy_runtime.metrics_snapshot()
    assert snap_after_detail["proxy_requests_total"] == 2
    assert snap_after_detail["proxy_requests_success"] == 2
    assert (
        snap_after_detail["proxy_metrics_by_stage"]["detail_page"]["proxy_requests_success"]
        == 1
    )
    health_state = proxy_runtime.health_service.get_state("jobs-gov-hk-proxy-1")
    assert health_state is not None
    assert health_state.success_count == 2


def test_generic_source_flow_reports_challenge_http_failure_and_quarantines_proxy(
    stage9_session_factory,
):
    lease = ProxyLease(
        proxy_url="http://u:p@10.99.0.1:8080",
        provider_name="recording_test_pool",
        identity="bad-proxy-1",
    )
    listing_provider = _RecordingProxyProvider([lease, lease])
    listing_proxy_runtime = SourceProxyRuntime(
        source_site="hkstp",
        mode="rotating_request",
        provider=listing_provider,
        health_service=InMemoryProxyHealthService(),
        selection_policy=ProxySelectionPolicy(source_site="hkstp"),
        enabled=True,
    )

    class _ChallengeListingConnector(BaseSourceConnector):
        source_site = "hkstp"

        def categories(self) -> tuple[ConnectorCategory, ...]:
            return (ConnectorCategory(native_id="eng", label="Engineering"),)

        async def fetch_listing_page(
            self,
            client: httpx.AsyncClient,
            target: Mapping[str, Any],
            page: int,
            *,
            browser_runner=None,
        ) -> ListingPageResult:
            del client, target, page, browser_runner
            raise SourceBlockedError(
                "Cloudflare challenge",
                source_site="hkstp",
                classification="waf_challenge",
                blocked_url="https://www.hkstp.org/jobs",
                http_status=403,
            )

    with pytest.raises(ManualActionRequiredError):
        asyncio.run(
            generic_source_crawl_flow.fn(
                source_site="hkstp",
                crawl_phase="listing",
                query_targets=[{"classification_id": "eng"}],
                max_pages=1,
                session_factory=stage9_session_factory,
                connector=_ChallengeListingConnector(),
                proxy_runtime=listing_proxy_runtime,
                enable_pacing=False,
            )
        )

    assert listing_proxy_runtime.metrics_snapshot()["proxy_requests_challenge"] == 1
    assert (
        listing_proxy_runtime.metrics_snapshot()["proxy_metrics_by_stage"]["listing_page"][
            "proxy_requests_challenge"
        ]
        == 1
    )
    assert listing_proxy_runtime.health_service.is_quarantined("bad-proxy-1") is False

    class _Http429ListingConnector(BaseSourceConnector):
        source_site = "hkstp"

        def categories(self) -> tuple[ConnectorCategory, ...]:
            return (ConnectorCategory(native_id="eng", label="Engineering"),)

        async def fetch_listing_page(
            self,
            client: httpx.AsyncClient,
            target: Mapping[str, Any],
            page: int,
            *,
            browser_runner=None,
        ) -> ListingPageResult:
            del client, target, page, browser_runner
            req = httpx.Request("GET", "https://www.hkstp.org/jobs")
            resp = httpx.Response(429, request=req)
            raise httpx.HTTPStatusError("Too Many Requests", request=req, response=resp)

    with pytest.raises(httpx.HTTPStatusError):
        asyncio.run(
            generic_source_crawl_flow.fn(
                source_site="hkstp",
                crawl_phase="listing",
                query_targets=[{"classification_id": "eng"}],
                max_pages=1,
                session_factory=stage9_session_factory,
                connector=_Http429ListingConnector(),
                proxy_runtime=listing_proxy_runtime,
                enable_pacing=False,
            )
        )

    listing_snap = listing_proxy_runtime.metrics_snapshot()
    assert listing_snap["proxy_requests_http_fail"] == 1
    assert (
        listing_snap["proxy_metrics_by_stage"]["listing_page"]["proxy_requests_http_fail"]
        == 1
    )
    # 2 consecutive block outcomes (WAF challenge + HTTP 429) quarantine the lease
    assert listing_proxy_runtime.health_service.is_quarantined("bad-proxy-1") is True
    assert listing_snap["proxy_quarantined_total"] == 1
    assert listing_provider.quarantined == [lease]

    # Detail phase: 404 is not penalized, 503 reports HTTP failure, WAF challenge reports challenge
    detail_lease = ProxyLease(
        proxy_url="http://u:p@10.99.0.2:8080",
        provider_name="recording_test_pool",
        identity="detail-proxy-1",
    )
    detail_proxy_runtime = SourceProxyRuntime(
        source_site="jobs_gov_hk",
        mode="rotating_request",
        provider=_RecordingProxyProvider([detail_lease]),
        health_service=InMemoryProxyHealthService(),
        selection_policy=ProxySelectionPolicy(source_site="jobs_gov_hk"),
        enabled=True,
    )

    db = stage9_session_factory()
    try:
        listing_job_id = uuid4()
        db.add(
            CrawlJob(
                id=listing_job_id,
                source_site="jobs_gov_hk",
                status="completed",
                trigger_type="manual",
                request_payload={},
            )
        )
        db.flush()
        for rank, job_id in enumerate(("job-404", "job-503", "job-waf"), start=1):
            db.add(
                CrawlJobListing(
                    id=uuid4(),
                    crawl_job_id=listing_job_id,
                    source_site="jobs_gov_hk",
                    source_job_id=job_id,
                    source_url=f"https://www2.jobs.gov.hk/jobs/{job_id}",
                    listing_page=1,
                    listing_rank=rank,
                    detail_status="pending",
                    listing_payload={
                        "source_job_id": job_id,
                        "source_url": f"https://www2.jobs.gov.hk/jobs/{job_id}",
                        "title": f"Role {job_id}",
                        "has_full_detail": False,
                    },
                )
            )
        db.commit()
    finally:
        db.close()

    class _DetailOutcomeConnector(BaseSourceConnector):
        source_site = "jobs_gov_hk"
        payload_hydrates_detail = False

        def categories(self) -> tuple[ConnectorCategory, ...]:
            return (ConnectorCategory(native_id="eng", label="Engineering"),)

        async def fetch_listing_page(
            self,
            client: httpx.AsyncClient,
            target: Mapping[str, Any],
            page: int,
            *,
            browser_runner=None,
        ) -> ListingPageResult:
            raise NotImplementedError

        async def fetch_job_detail(
            self,
            client: httpx.AsyncClient,
            card: Mapping[str, Any],
            *,
            browser_runner=None,
        ) -> JobDetailData:
            del client, browser_runner
            job_id = str(card["source_job_id"])
            req = httpx.Request("GET", str(card["source_url"]))
            if job_id == "job-404":
                raise httpx.HTTPStatusError(
                    "Not Found", request=req, response=httpx.Response(404, request=req)
                )
            if job_id == "job-503":
                raise httpx.HTTPStatusError(
                    "Service Unavailable",
                    request=req,
                    response=httpx.Response(503, request=req),
                )
            raise SourceBlockedError(
                "Turnstile challenge",
                source_site="jobs_gov_hk",
                classification="waf_challenge",
                blocked_url=str(card["source_url"]),
                http_status=403,
            )

    with pytest.raises(ManualActionRequiredError):
        asyncio.run(
            generic_source_crawl_flow.fn(
                source_site="jobs_gov_hk",
                crawl_phase="detail",
                session_factory=stage9_session_factory,
                connector=_DetailOutcomeConnector(),
                proxy_runtime=detail_proxy_runtime,
                sync_meilisearch=False,
                enable_pacing=False,
            )
        )

    detail_snap = detail_proxy_runtime.metrics_snapshot()
    detail_stage = detail_snap["proxy_metrics_by_stage"]["detail_page"]
    assert detail_stage["proxy_requests_total"] == 2
    assert detail_stage["proxy_requests_http_fail"] == 1
    assert detail_stage["proxy_requests_challenge"] == 1
    detail_health = detail_proxy_runtime.health_service.get_state("detail-proxy-1")
    assert detail_health is not None
    assert detail_health.http_5xx_count == 1
    assert detail_health.challenge_count == 1


def test_generic_source_flow_does_not_swallow_proxy_programming_errors(
    stage9_session_factory,
):
    class _NoopConnector(BaseSourceConnector):
        source_site = "hkstp"

        def categories(self) -> tuple[ConnectorCategory, ...]:
            return (ConnectorCategory(native_id="eng", label="Engineering"),)

        async def fetch_listing_page(
            self,
            client: httpx.AsyncClient,
            target: Mapping[str, Any],
            page: int,
            *,
            browser_runner=None,
        ) -> ListingPageResult:
            raise AssertionError("fetch_listing_page must not run when acquire_lease fails")

    class _BadSignatureProxyRuntime:
        enabled = True

        async def acquire_lease(self, unexpected_required_arg: str):
            del unexpected_required_arg
            return None

    with pytest.raises(TypeError):
        asyncio.run(
            generic_source_crawl_flow.fn(
                source_site="hkstp",
                crawl_phase="listing",
                query_targets=[{"classification_id": "eng"}],
                max_pages=1,
                session_factory=stage9_session_factory,
                connector=_NoopConnector(),
                proxy_runtime=_BadSignatureProxyRuntime(),
                enable_pacing=False,
            )
        )

    class _MissingAcquireLeaseProxyRuntime:
        enabled = True

    with pytest.raises(AttributeError):
        asyncio.run(
            generic_source_crawl_flow.fn(
                source_site="hkstp",
                crawl_phase="listing",
                query_targets=[{"classification_id": "eng"}],
                max_pages=1,
                session_factory=stage9_session_factory,
                connector=_NoopConnector(),
                proxy_runtime=_MissingAcquireLeaseProxyRuntime(),
                enable_pacing=False,
            )
        )


class _ProxyAgencyConnector(_FakeAgencyConnector):
    def __init__(self, source: str):
        self.source_site = source
        spec = get_source_spec(source)
        assert spec is not None
        assert spec.canonical_agency_name is not None
        self.canonical_agency_name = spec.canonical_agency_name

    async def fetch_job_detail(self, client, card, *, browser_runner=None):
        return self.build_agency_detail(
            source_job_id=card["source_job_id"],
            source_url=card["source_url"],
            title=card["title"],
            description="Lead infrastructure engineering in Hong Kong.",
        )


@pytest.fixture
def recorded_browsers(monkeypatch):
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

    events = []

    async def enter(runner):
        events.append(("open", runner))
        return runner

    async def close(runner):
        events.append(("close", runner))

    monkeypatch.setattr(GenericBrowserSourceRunner, "__aenter__", enter)
    monkeypatch.setattr(GenericBrowserSourceRunner, "close", close)
    return events


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source", "mode", "expire"),
    [
        ("michael_page", "rotating_request", False),
        ("robert_walters", "sticky_session", False),
        ("robert_walters", "sticky_session", True),
    ],
)
async def test_detail_worker_replaces_unusable_proxy_before_third_fetch(
    stage9_session_factory, recorded_browsers, source, mode, expire
):
    now = utc_now()
    leases = [
        ProxyLease(
            proxy_url=f"http://10.99.0.{i}:8080",
            identity=f"proxy-{i}",
            provider_name="recording_test_pool",
        )
        for i in (1, 2)
    ]
    provider = _RecordingProxyProvider(leases)
    runtime = SourceProxyRuntime(
        source_site=source, mode=mode, provider=provider, clock=lambda: now
    )
    with stage9_session_factory() as db:
        job = CrawlJob(
            source_site=source, status="completed", trigger_type="manual", request_payload={}
        )
        db.add(job)
        db.flush()
        for rank in range(1, 4):
            job_id = f"role-{rank}"
            url = f"{get_source_spec(source).base_job_url}/{job_id}"
            db.add(
                CrawlJobListing(
                    crawl_job_id=job.id,
                    source_site=source,
                    source_job_id=job_id,
                    source_url=url,
                    listing_page=1,
                    listing_rank=rank,
                    detail_status="pending",
                    listing_payload={
                        "source_job_id": job_id,
                        "source_url": url,
                        "title": f"Engineer {rank}",
                    },
                )
            )
        db.commit()
    clients = []
    mounts = []
    runners = []
    closed_before_third = []

    class Connector(_ProxyAgencyConnector):
        async def fetch_job_detail(self, client, card, *, browser_runner=None):
            nonlocal now
            clients.append(client)
            mounts.append(_extract_httpx_mount_proxy_urls(client)["all://"])
            runners.append(browser_runner)
            if len(clients) < 3:
                if not expire:
                    raise httpx.ConnectError("proxy offline")
                if len(clients) == 2:
                    now += timedelta(minutes=runtime.policy.sticky_ttl_minutes)
            else:
                closed_before_third.append(clients[0].is_closed)
            return await super().fetch_job_detail(client, card, browser_runner=browser_runner)

    result = await generic_source_crawl_flow.fn(
        source_site=source,
        crawl_phase="detail",
        session_factory=stage9_session_factory,
        connector=Connector(source),
        proxy_runtime=runtime,
        sync_meilisearch=False,
        enable_pacing=False,
    )
    assert result["jobs_failed"] == (0 if expire else 2)
    assert result["jobs_created"] == (3 if expire else 1)
    assert len(clients) == 3
    assert clients[0] is clients[1] and clients[2] is not clients[0]
    assert closed_before_third == [True]
    assert clients[2].is_closed
    assert "10.99.0.1" in mounts[0] == mounts[1]
    assert "10.99.0.2" in mounts[2]
    assert runtime.health_service.is_quarantined("proxy-1", now=now) is (not expire)
    assert runtime.health_service.get_state("proxy-2").success_count == 1
    if mode == "sticky_session":
        first, second = runners[0], runners[2]
        assert first is runners[1] and first is not second
        assert first.proxy_config == {"server": leases[0].proxy_url}
        assert second.proxy_config == {"server": leases[1].proxy_url}
        assert recorded_browsers == [
            ("open", first),
            ("close", first),
            ("open", second),
            ("close", second),
        ]


@pytest.mark.asyncio
async def test_reused_cdp_skips_proxy_acquisition_and_reporting_in_both_phases(
    stage9_session_factory, monkeypatch, recorded_browsers
):
    source = "robert_walters"
    runtime = SourceProxyRuntime(
        source_site=source,
        mode="sticky_session",
        provider=StaticProxyProvider(proxy_url="http://10.99.0.1:8080", identity="unused"),
    )
    acquire = AsyncMock(wraps=runtime.acquire_lease)
    monkeypatch.setattr(runtime, "acquire_lease", acquire)
    initial_metrics = runtime.metrics_snapshot()
    job_id = uuid4()
    with stage9_session_factory() as db:
        db.add(
            CrawlJob(
                id=job_id,
                source_site=source,
                status="running",
                trigger_type="manual",
                request_payload={"crawl_phase": "listing"},
            )
        )
        db.commit()

    for phase in ("listing", "detail"):
        result = await generic_source_crawl_flow.fn(
            source_site=source,
            crawl_phase=phase,
            crawl_job_id=str(job_id),
            session_factory=stage9_session_factory,
            connector=_ProxyAgencyConnector(source),
            proxy_runtime=runtime,
            resume_context={
                "resume_strategy": "reuse_open_browser",
                "browser_profile_path": "/tmp/test-profiles/robert-walters-browser-profile",
            },
            sync_meilisearch=False,
            enable_pacing=False,
        )
        assert result["listings_staged" if phase == "listing" else "jobs_created"] == 1
        acquire.assert_not_called()
        assert runtime.metrics_snapshot() == initial_metrics

    assert [event for event, _ in recorded_browsers] == ["open", "close", "open", "close"]
    assert all(
        runner.reuse_open_browser and runner.proxy_config is None for _, runner in recorded_browsers
    )


@pytest.mark.asyncio
async def test_cancellation_during_browser_rotation_closes_both_clients_and_runners(
    stage9_session_factory, monkeypatch, recorded_browsers
):
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

    source = "robert_walters"
    runtime = SourceProxyRuntime(
        source_site=source,
        mode="sticky_session",
        provider=_RecordingProxyProvider(
            [
                ProxyLease(f"http://10.99.0.{i}:8080", "recording_test_pool", f"proxy-{i}")
                for i in (1, 2)
            ]
        ),
    )
    job_id = uuid4()
    ids = [uuid4() for _ in range(3)]
    with stage9_session_factory.begin() as db:
        db.add(CrawlJob(id=job_id, source_site=source, request_payload={}, status="running", trigger_type="manual"))
        db.add_all([
            CrawlJobListing(
                id=identity, crawl_job_id=job_id, source_site=source, source_job_id=str(index),
                source_url=f"https://example.test/{index}", listing_payload={}, listing_rank=index + 1,
            )
            for index, identity in enumerate(ids)
        ])
    clients = []

    def make_client():
        client = httpx.AsyncClient()
        clients.append(client)
        return client

    enter = GenericBrowserSourceRunner.__aenter__

    async def cancel_on_replacement(runner):
        await enter(runner)
        if len(clients) == 2:
            raise asyncio.CancelledError
        return runner

    monkeypatch.setattr(GenericBrowserSourceRunner, "__aenter__", cancel_on_replacement)
    connector = _ProxyAgencyConnector(source)
    monkeypatch.setattr(
        connector, "fetch_job_detail", AsyncMock(side_effect=httpx.ConnectError("offline"))
    )
    with pytest.raises(asyncio.CancelledError):
        await generic_source_crawl_flow.fn(
            source_site=source,
            crawl_phase="detail",
            crawl_job_id=str(job_id),
            session_factory=stage9_session_factory,
            connector=connector,
            proxy_runtime=runtime,
            client_factory=make_client,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    assert len(clients) == 2 and all(client.is_closed for client in clients)
    assert [event for event, _ in recorded_browsers] == ["open", "close", "open", "close"]
    with stage9_session_factory() as db:
        assert [db.get(CrawlJobListing, identity).detail_status for identity in ids] == ["failed", "failed", "pending"]


@pytest.mark.parametrize("source", ["hkstp", "linkedin"])
@pytest.mark.parametrize("action", ["progress_failure", "new_pages", "different_source", "resume"])
async def test_listing_and_progress_use_one_commit_per_page(stage9_session_factory, monkeypatch, source, action):
    from types import SimpleNamespace

    from sqlalchemy import event

    from app.workflows import linkedin_flows

    factory = stage9_session_factory
    engine = factory.kw["bind"]
    key = uuid4()
    with factory.begin() as db:
        db.add(CrawlJob(
            id=key, source_site="ctgoodjobs" if action == "different_source" else source,
            request_payload={"crawl_phase": "listing"}, status="running", trigger_type="manual",
        ))
        if action == "resume":
            db.add(CrawlJobListing(
                crawl_job_id=key, source_site=source, source_job_id="old",
                source_url="https://example.org/old", listing_payload={}, listing_rank=51, listing_page=1,
            ))

    def cards(page):
        if page == 3:
            return []
        return [
            dict(source_job_id=str(10 * page + i), source_url=f"https://example.org/{page}/{i}", title="QA")
            for i in range(3)
        ]

    class Connector(_FakeFeedHydratedConnector):
        async def fetch_listing_page(self, client, target, page, **kwargs):
            return ListingPageResult(cards=[ListingCard(**item) for item in cards(page)], has_more=True)

    async def search(*, start, **_kwargs):
        return {"cards": cards(start // 25 + 1)}

    monkeypatch.setattr(linkedin_flows, "fetch_linkedin_search_page_task", SimpleNamespace(fn=search))
    monkeypatch.setattr(linkedin_flows, "_ingest_and_queue_search",
                        lambda card, **_kw: {"action": "created", "job_id": card["source_job_id"]})

    async def run():
        kwargs = dict(crawl_job_id=str(key), max_pages=3, run_page_cap=3, session_factory=factory, sync_meilisearch=False)
        if action == "resume":
            kwargs["resume_context"] = {"target_index": 0, "page": 2, "start_offset": 25}
        if source == "linkedin":
            return await linkedin_flows.linkedin_jobs_crawl_flow.fn(
                **kwargs, query_targets=[{"function_code": "it"}], fetch_details=False,
                listing_concurrency=1, enforce_pacing=False,
            )
        return await generic_source_crawl_flow.fn(
            **kwargs, source_site=source, connector=Connector(), concurrency=1, enable_pacing=False,
        )

    commits = []

    def fail_progress(conn, cursor, sql, *_):
        if action == "progress_failure" and sql.startswith("UPDATE crawl_jobs SET") and "metrics" in sql:
            raise RuntimeError("progress update lost")

    def committed(conn):
        commits.append(1)

    event.listen(engine, "before_cursor_execute", fail_progress)
    event.listen(engine, "commit", committed)
    try:
        if action in {"progress_failure", "different_source"}:
            with pytest.raises((RuntimeError, ValueError), match="progress update lost|[Ss]ource"):
                await run()
        else:
            result = await run()
    finally:
        event.remove(engine, "before_cursor_execute", fail_progress)
        event.remove(engine, "commit", committed)
    with factory() as db:
        rows = db.query(CrawlJobListing).filter_by(crawl_job_id=key).order_by(CrawlJobListing.listing_rank).all()
        job = db.get(CrawlJob, key)
        if action in {"progress_failure", "different_source"}:
            assert not rows and not job.metrics and not commits
            return
        expected_pages = 2 if action == "resume" else 3
        expected_ranks = [51, 52, 53, 54] if action == "resume" else list(range(1, 7))
        assert len(commits) == expected_pages == result["pages_fetched"] == job.metrics["pages_processed"]
        assert result["listings_staged"] == job.metrics["listings_staged"] == len(rows)
        assert job.metrics["job_ids_collected"] == result["cards_seen"]
        assert [row.listing_rank for row in rows] == expected_ranks


async def test_generic_page_batch_preserves_detail_and_deduplicates_with_one_insert(
    stage9_session_factory,
):
    from sqlalchemy import event

    engine = stage9_session_factory.kw["bind"]
    key = uuid4()
    with stage9_session_factory.begin() as db:
        db.add(CrawlJob(id=key, source_site="hkstp", request_payload={}, status="running", trigger_type="manual"))
        db.add(CrawlJobListing(
            crawl_job_id=key, source_site="hkstp", source_job_id="1",
            source_url="https://example.test/1", listing_payload={"title": "Old"},
            detail_status="completed", detail_attempts=2,
        ))

    writes = []

    @event.listens_for(engine, "before_cursor_execute")
    def track(conn, cursor, sql, params, ctx, many):
        if "INSERT INTO crawl_job_listings" in sql:
            writes.append(sql)

    class Connector(_FakeFeedHydratedConnector):
        async def fetch_listing_page(self, *args, **kwargs):
            return ListingPageResult(
                cards=[
                    ListingCard(source_job_id=str(i), source_url=f"https://example.test/{i}", title="New")
                    for i in [*range(50), 1]
                ],
                has_more=False,
            )

    result = await generic_source_crawl_flow.fn(
        source_site="hkstp", connector=Connector(), session_factory=stage9_session_factory,
        crawl_job_id=str(key), enable_pacing=False, sync_meilisearch=False,
    )
    assert result["cards_seen"] == 51 and result["listings_staged"] == 50
    assert len(writes) == 1
    with stage9_session_factory() as db:
        row = db.query(CrawlJobListing).filter_by(source_job_id="1").one()
        assert row.listing_payload["title"] == "New" and row.listing_rank == 51
        assert (row.detail_status, row.detail_attempts) == ("completed", 2)


@pytest.mark.parametrize("blocked", [False, True])
async def test_generic_failure_and_manual_pause_join_open_sibling_browsers(
    stage9_session_factory, recorded_browsers, blocked
):
    started = asyncio.Event()
    released = asyncio.Event()

    class Connector(_FakeAgencyConnector):
        async def fetch_listing_page(self, client, target, *args, **kwargs):
            if target["native_id"] == "a":
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    released.set()
            await started.wait()
            if blocked:
                raise SourceBlockedError("unavailable", source_site="robert_walters")
            raise RuntimeError("unavailable")

    with pytest.raises(ManualActionRequiredError if blocked else RuntimeError, match="unavailable"):
        await asyncio.wait_for(generic_source_crawl_flow.fn(
            source_site="robert_walters", connector=Connector(), concurrency=2,
            query_targets=[{"native_id": "a"}, {"native_id": "b"}],
            session_factory=stage9_session_factory, enable_pacing=False, sync_meilisearch=False,
            resume_context={"resume_strategy": "fresh_profile", "browser_profile_path": "/tmp/operator"},
        ), timeout=5)
    assert released.is_set()
    assert len(recorded_browsers) == 4
    opened = {runner for state, runner in recorded_browsers if state == "open"}
    assert opened == {runner for state, runner in recorded_browsers if state == "close"}
    assert all(runner.browser_profile_path is None for runner in opened)


async def test_linkedin_strict_frozen_detail_membership_and_resume(
    stage9_session_factory, monkeypatch,
):
    from dataclasses import replace
    from types import SimpleNamespace
    from app.crawl_control.detail_runtime import (
        DetailRuntimePlan, DetailRuntimeTarget, detail_row_eligibility_fingerprint,
        detail_row_runtime_identity_fingerprint,
    )
    from app.crawl_control.errors import DispatchPlanStaleError
    from app.workflows import linkedin_flows
    from app.workflows.crawl_flows import _build_linkedin_metrics

    run_id = uuid4()
    ids = [uuid4() for _ in range(3)]
    with stage9_session_factory.begin() as db:
        db.add(CrawlJob(id=run_id, source_site="linkedin", request_payload={}, status="running", trigger_type="manual"))
        rows = []
        for lid, jid in zip(ids, ["1234", "1234", "9000"], strict=True):
            batch_id = uuid4()
            db.add(CrawlJob(id=batch_id, source_site="linkedin", request_payload={}, status="completed", trigger_type="manual"))
            row = CrawlJobListing(
                id=lid, crawl_job_id=batch_id, source_site="linkedin", source_job_id=jid,
                source_url=f"https://www.linkedin.com/jobs/view/{jid}",
                listing_payload={"source_job_id": jid, "country_code": "SG"},
            )
            db.add(row)
            rows.append(row)
        db.flush()
        db.expire_all()
        target = DetailRuntimeTarget(
            source_job_id="1234", selection_order=1, listing_ids=tuple(ids[:2]),
            eligibility_statuses=("pending", "pending"),
            eligibility_fingerprints=tuple(detail_row_eligibility_fingerprint(row) for row in rows[:2]),
            runtime_identity_fingerprints=tuple(detail_row_runtime_identity_fingerprint(row) for row in rows[:2]),
        )
    plan = DetailRuntimePlan(
        crawl_job_id=run_id, dispatch_plan_id=uuid4(), dispatch_plan_fingerprint="a" * 64,
        source_site="linkedin", crawl_mode="headless", backlog_scope_kind="source_backlog",
        source_listing_crawl_job_id=None, classification_ids=(), snapshot_cutoff_at=utc_now(),
        eligible_target_count=2, selected_target_count=1, selected_row_count=2,
        complete_run_cap=1, membership_fingerprint="b" * 64, targets=(target,),
    )
    fetch = AsyncMock(return_value={"detail": {
        "source_job_id": "1234", "title": "Data Analyst", "company_name": "Tech Co",
        "company_slug": "tech-co", "country_code": "SG", "location": "Singapore",
        "description": "Maintain data models",
    }})
    monkeypatch.setattr(linkedin_flows, "fetch_linkedin_job_detail_task", SimpleNamespace(fn=fetch))

    async def run(frozen):
        return await linkedin_flows.linkedin_jobs_crawl_flow.fn(
            crawl_job_id=str(run_id), session_factory=stage9_session_factory,
            crawl_phase="detail", detail_runtime_plan=frozen, enforce_pacing=False,
            sync_meilisearch=False,
        )

    empty = await run(replace(plan, targets=(), selected_target_count=0, selected_row_count=0))
    assert empty["cards_seen"] == 0
    fetch.assert_not_called()
    with pytest.raises(DispatchPlanStaleError, match="another worker"):
        await run(replace(plan, crawl_job_id=uuid4()))
    result = await run(plan)
    assert result["jobs_created"] == 1
    assert _build_linkedin_metrics(result)["detail_snapshot_fetched_count"] == 1
    assert (await run(plan))["cards_seen"] == 0
    fetch.assert_awaited_once()
    assert fetch.call_args.args == ("1234",) and fetch.call_args.kwargs["country_code"] == "SG"
    with stage9_session_factory() as db:
        first, second, other = (db.get(CrawlJobListing, lid) for lid in ids)
        assert first.published_job_id == second.published_job_id is not None
        assert first.detail_status == second.detail_status == "completed"
        assert first.detail_attempts == second.detail_attempts == 1
        assert other.detail_status == "pending" and other.detail_attempts == 0


async def test_linkedin_reserves_page_budget_before_concurrent_requests(
    stage9_session_factory, monkeypatch
):
    from types import SimpleNamespace
    from app.workflows import linkedin_flows

    calls = []

    async def fetch(**kwargs):
        calls.append(kwargs["keyword"])
        await asyncio.sleep(0.01)
        return {"cards": [], "quarantined_leases": []}

    monkeypatch.setattr(linkedin_flows, "fetch_linkedin_search_page_task", SimpleNamespace(fn=fetch))
    result = await linkedin_flows.linkedin_jobs_crawl_flow.fn(
        query_targets=[{"function_code": "it", "keyword": str(i)} for i in range(7)],
        session_factory=stage9_session_factory, listing_concurrency=5,
        run_page_cap=2, max_pages=3, enforce_pacing=False,
        sleep_fn=lambda _: None, sync_meilisearch=False,
    )
    assert len(calls) == result["pages_fetched"] == result["page_requests"] == 2


async def test_resume_replays_only_unfinished_concurrent_targets_from_manual_event(
    stage9_session_factory,
):
    from app.models.crawl_job import CrawlJobEvent
    from app.workflows.listing_checkpoint import load_resume_state

    factory = stage9_session_factory
    job_id = uuid4()
    with factory.begin() as db:
        db.add(CrawlJob(
            id=job_id, source_site="hkstp", request_payload={"crawl_phase": "listing"},
            status="running", trigger_type="manual",
        ))

    calls = []
    waiting = asyncio.Event()

    class Connector(_FakeFeedHydratedConnector):
        async def fetch_listing_page(self, client, target, page, **kwargs):
            key = target["native_id"]
            calls.append((key, page))
            if key == "a":
                waiting.set()
                await asyncio.Event().wait()
            if key == "b" and page == 2:
                await waiting.wait()
                raise SourceBlockedError("manual check", source_site="hkstp")
            return ListingPageResult(
                cards=[ListingCard(
                    source_job_id=key, source_url=f"https://example.org/{key}", title="Test",
                )], has_more=True,
            )

    args = dict(
        source_site="hkstp", crawl_job_id=str(job_id), max_pages=3, run_page_cap=3,
        concurrency=2, query_targets=[{"native_id": name} for name in ("a", "b", "c")],
        session_factory=factory, enable_pacing=False, sync_meilisearch=False,
    )
    with pytest.raises(ManualActionRequiredError) as paused:
        await asyncio.wait_for(generic_source_crawl_flow.fn(connector=Connector(), **args), timeout=5)
    assert sorted(calls) == [("a", 1), ("b", 1), ("b", 2)]
    resume = paused.value.resume_context
    assert resume["listing_checkpoint"]["active"] == {"0": 1, "1": 2}
    assert resume["listing_checkpoint"]["pages_completed"] == 1
    # Old browser settings and query scope are never copied from event history.
    resume.update(resume_strategy="reuse_open_browser", browser_profile_path="/old/profile", run_page_cap=600)
    with factory.begin() as db:
        db.add(CrawlJobEvent(
            crawl_job_id=job_id, sequence_no=7, event_type="crawl.manual_action_required",
            payload={"source_site": "hkstp", "crawl_phase": "listing",
                     "manual_action": {"resume_context": resume}},
        ))
    state = {"manual_action_event_sequence": 7, "resume_strategy": "fresh_profile"}
    assert load_resume_state(factory, job_id, state, "linkedin", "listing") == state
    assert load_resume_state(factory, job_id, state, "hkstp", "detail") == state
    assert load_resume_state(factory, uuid4(), state, "hkstp", "listing") == state
    restored = load_resume_state(factory, job_id, state, "hkstp", "listing")
    assert restored["resume_strategy"] == "fresh_profile"
    assert "browser_profile_path" not in restored and "run_page_cap" not in restored

    class Resume(_FakeFeedHydratedConnector):
        async def fetch_listing_page(self, client, target, page, **kwargs):
            calls.append((target["native_id"], page))
            return ListingPageResult(cards=[], has_more=False)

    calls.clear()
    result = await generic_source_crawl_flow.fn(connector=Resume(), resume_context=state, **args)
    assert sorted(calls) == [("a", 1), ("b", 2)]
    assert result["pages_fetched"] == result["page_requests"] == 3
    assert result["listings_staged"] == result["cards_seen"] == 1


async def test_linkedin_resume_reads_exact_event_and_keeps_frozen_targets(
    stage9_session_factory, monkeypatch
):
    from types import SimpleNamespace
    from app.models.crawl_job import CrawlJobEvent
    from app.workflows import linkedin_flows
    from app.crawl_control.dispatch_plan_contracts import ExecutionResumeContextV1

    factory = stage9_session_factory
    job_id = uuid4()
    with factory.begin() as db:
        db.add(CrawlJob(
            id=job_id, source_site="linkedin", request_payload={"crawl_phase": "listing"},
            status="running", trigger_type="manual",
        ))
        for seq, index in ((2, 1), (4, 0)):
            db.add(CrawlJobEvent(
                crawl_job_id=job_id, sequence_no=seq, event_type="crawl.manual_action_required",
                payload={"source_site": "linkedin", "crawl_phase": "listing",
                         "manual_action": {"resume_context": {
                             "target_index": index, "start_offset": 25,
                             "function_code": "bad", "browser_profile_path": "/blocked",
                         }}},
            ))
    calls = []

    async def fetch(**kwargs):
        calls.append((kwargs["keyword"], kwargs["start"], kwargs["use_live_browser"]))
        assert kwargs["browser_profile_path"] != "/blocked"
        return {"cards": []}

    monkeypatch.setattr(linkedin_flows, "fetch_linkedin_search_page_task", SimpleNamespace(fn=fetch))
    result = await linkedin_flows.linkedin_jobs_crawl_flow.fn(
        query_targets=[{"function_code": "it", "keyword": name} for name in ("first", "second")],
        session_factory=factory, listing_concurrency=1, max_pages=3, crawl_job_id=str(job_id),
        resume_context=ExecutionResumeContextV1(
            manual_action_event_sequence=2, requested_at=utc_now(), resume_strategy="fresh_profile",
        ),
        enforce_pacing=False, sync_meilisearch=False,
    )
    assert calls == [("second", 25, False)]
    assert result["targets_run"] == result["pages_fetched"] == 1


async def test_generic_resume_uses_only_distinct_verified_workers_including_gaps(
    stage9_session_factory, recorded_browsers, monkeypatch, tmp_path,
):
    import json

    from app.manual_actions.live_browser_registry import LiveBrowserRegistry
    from app.scraper import isolated_worker_pool

    base = "/operator/robert-walters"
    # Seed a legacy/corrupt snapshot on disk containing duplicate live port 9223
    # to verify worker-slot deduplication even when bypassing register().
    state_path = tmp_path / "live_browser_sessions.json"
    state_path.write_text(
        json.dumps(
            {
                "sessions": [
                    {
                        "browser_channel": "chromium",
                        "browser_profile_path": base if index == 1 else f"{base}-w{index}",
                        "blocked_url": "https://www.robertwalters.com.hk/jobs.html",
                        "debug_port": port,
                        "launched_at": "2026-12-18T00:00:00+00:00",
                        "last_seen_at": "2026-12-18T00:00:00+00:00",
                        "status": status,
                    }
                    for index, status, port in [
                        (1, "live", 9221),
                        (2, "stale", 9222),
                        (3, "live", 9223),
                        (4, "live", 9223),
                    ]
                ]
            }
        ),
        encoding="utf-8",
    )
    registry = LiveBrowserRegistry(storage_path=state_path)
    monkeypatch.setattr(isolated_worker_pool, "get_live_browser_registry", lambda: registry)
    result = await generic_source_crawl_flow.fn(
        source_site="robert_walters", connector=_FakeAgencyConnector(), concurrency=4,
        query_targets=[{"native_id": str(i)} for i in range(4)],
        session_factory=stage9_session_factory, enable_pacing=False, sync_meilisearch=False,
        resume_context={"resume_strategy": "reuse_open_browser", "browser_profile_path": base},
    )
    opened = [runner for event, runner in recorded_browsers if event == "open"]
    assert result["targets_run"] == 4
    assert sorted(runner.worker_index for runner in opened) == [1, 3]
    assert {runner._resolve_profile_dir() for runner in opened} == {base, base + "-w3"}
    assert all(runner.proxy_config is None for runner in opened)


async def test_generic_dead_target_charges_one_page_even_after_manual_resume(stage9_session_factory):
    calls = []

    class Connector(_FakeFeedHydratedConnector):
        async def fetch_listing_page(self, client, target, page, **kwargs):
            key = target["native_id"]
            calls.append(key)
            if key == "dead":
                request = httpx.Request("GET", "https://example.org/expired")
                httpx.Response(404, request=request).raise_for_status()
            if key == "blocked" and calls.count(key) == 1:
                raise SourceBlockedError("manual check", source_site="hkstp")
            return ListingPageResult(cards=[], has_more=False)

    args = dict(
        source_site="hkstp", max_pages=1, run_page_cap=2, concurrency=1, connector=Connector(),
        query_targets=[{"native_id": key} for key in ("dead", "blocked", "extra")],
        session_factory=stage9_session_factory, enable_pacing=False, sync_meilisearch=False,
    )
    with pytest.raises(ManualActionRequiredError) as paused:
        await generic_source_crawl_flow.fn(**args)
    state = paused.value.resume_context
    assert state["listing_checkpoint"]["pages_skipped"] == 1
    resumed = await generic_source_crawl_flow.fn(resume_context=state, **args)
    assert calls == ["dead", "blocked", "blocked"]
    assert resumed["pages_fetched"] == 1
    assert resumed["page_requests"] == 2


async def test_linkedin_replay_reuses_pending_rank_and_skips_settled_even_when_refreshing(
    stage9_session_factory, monkeypatch,
):
    from types import SimpleNamespace
    from app.workflows import linkedin_flows

    factory = stage9_session_factory
    job_id = uuid4()
    pending_id = uuid4()
    with factory.begin() as db:
        db.add(CrawlJob(
            id=job_id, source_site="linkedin", request_payload={"crawl_phase": "listing"},
            status="running", trigger_type="manual",
        ))
        for key, rank, status in (("11", 2, "completed"), ("22", 8, "pending")):
            db.add(CrawlJobListing(
                id=pending_id if key == "22" else uuid4(), source_site="linkedin",
                crawl_job_id=job_id, source_job_id=key, detail_status=status,
                listing_page=1, listing_rank=rank, listing_payload={"original": True},
                source_url=f"https://example.org/{key}",
            ))
    calls = []
    ingested = []

    async def search(**_kwargs):
        # The page was reordered while verification was in progress.
        return {"cards": [{"source_job_id": key} for key in ("33", "22", "11")]}

    async def detail(source_job_id, **_kwargs):
        calls.append(source_job_id)
        return {"detail": {"source_job_id": source_job_id}}

    def ingest(payload, *, listing_id, **_kwargs):
        ingested.append((payload["source_job_id"], listing_id))
        return {"action": "created", "job_id": str(uuid4())}

    monkeypatch.setattr(linkedin_flows, "fetch_linkedin_search_page_task", SimpleNamespace(fn=search))
    monkeypatch.setattr(linkedin_flows, "fetch_linkedin_job_detail_task", SimpleNamespace(fn=detail))
    monkeypatch.setattr(linkedin_flows, "_ingest_and_queue_search", ingest)
    result = await linkedin_flows.linkedin_jobs_crawl_flow.fn(
        query_targets=[{"function_code": "it"}], max_pages=1,
        fetch_details=True, skip_existing=False, crawl_job_id=str(job_id),
        resume_context={"target_index": 0, "start_offset": 0, "source_job_id": "22",
                        "resume_strategy": "fresh_profile"},
        session_factory=factory, enforce_pacing=False, sync_meilisearch=False,
    )
    assert calls == ["33", "22"]
    assert ingested[1] == ("22", str(pending_id))
    assert result["listings_staged"] == 3
    with factory() as db:
        rows = db.query(CrawlJobListing).filter_by(crawl_job_id=job_id).all()
        assert {row.source_job_id: row.listing_rank for row in rows} == {"11": 2, "22": 8, "33": 9}
        assert db.get(CrawlJobListing, pending_id).listing_payload == {"original": True}


async def test_linkedin_paused_at_budget_reports_limit_without_calling_transport(
    stage9_session_factory, monkeypatch,
):
    from app.workflows import linkedin_flows
    from app.workflows.listing_checkpoint import ListingCheckpoint

    async def never_fetch(**kwargs):
        pytest.fail("A settled run page cap cannot be reissued after resume")

    checkpoint = ListingCheckpoint(next_target=1, pages_completed=1, active={0: 2}, cards_seen=5)
    monkeypatch.setattr(linkedin_flows, "fetch_linkedin_search_page_task", never_fetch)
    result = await linkedin_flows.linkedin_jobs_crawl_flow.fn(
        query_targets=[{"function_code": "it", "keyword": "python"}],
        session_factory=stage9_session_factory, max_pages=3, run_page_cap=1,
        resume_context={"listing_checkpoint": checkpoint.snapshot()},
        enforce_pacing=False, sync_meilisearch=False,
    )
    assert result["page_cap_reached"]
    assert result["page_requests"] == result["pages_fetched"] == 1
    assert result["targets_run"] == 0


@pytest.mark.parametrize("durable", [False, True])
async def test_generic_resume_preserves_target_duplicate_streak_across_pauses(stage9_session_factory, durable):
    from app.models.crawl_job import CrawlJobEvent

    factory = stage9_session_factory
    calls = []
    job_id = uuid4() if durable else None
    if job_id:
        with factory.begin() as db:
            db.add(CrawlJob(
                id=job_id, source_site="hkstp", request_payload={"crawl_phase": "listing"},
                status="running", trigger_type="manual",
            ))

    class Connector(_FakeFeedHydratedConnector):
        async def fetch_listing_page(self, client, target, page, **kwargs):
            key = target["native_id"]
            calls.append((key, page))
            if key == "second" and page in {3, 4} and calls.count((key, page)) == 1:
                raise SourceBlockedError("manual check", source_site="hkstp")
            return ListingPageResult(
                cards=[ListingCard(
                    source_job_id="shared-id", source_url="https://example.org/shared", title="QA",
                )],
                has_more=True,
            )

    kwargs = dict(
        source_site="hkstp", max_pages=10, run_page_cap=18, concurrency=1, connector=Connector(),
        query_targets=[{"native_id": key} for key in ("first", "second")],
        session_factory=factory, enable_pacing=False, sync_meilisearch=False,
        crawl_job_id=str(job_id) if job_id else None,
    )
    state = None
    sequences = []
    for _ in range(2):
        with pytest.raises(ManualActionRequiredError) as paused:
            await generic_source_crawl_flow.fn(resume_context=state, **kwargs)
        state = paused.value.resume_context
        if job_id:
            assert "shared-id" not in str(state)
            sequences.append(state["listing_checkpoint"].get("generic_progress_sequence"))

    result = await generic_source_crawl_flow.fn(resume_context=state, **kwargs)
    assert [page for key, page in calls if key == "first"] == [1, 2, 3, 4]
    assert [page for key, page in calls if key == "second"] == [1, 2, 3, 3, 4, 4]
    assert result["pages_fetched"] == result["page_requests"] == result["cards_seen"] == 8
    assert result["stalled_targets"] == ["hkstp:first", "hkstp:second"]
    if job_id:
        with factory() as db:
            events = db.query(CrawlJobEvent).filter_by(
                crawl_job_id=job_id, event_type="crawl.generic_listing_progress",
            ).order_by(CrawlJobEvent.sequence_no).all()
            assert sequences == [event.sequence_no for event in events]
            assert [event.payload["trackers"]["1"]["stalls"] for event in events] == [1, 2]
            assert db.query(CrawlJobListing).filter_by(crawl_job_id=job_id).count() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["hkstp", "linkedin"])
async def test_resumed_detail_summary_counts_both_sides_of_a_manual_pause(
    source, stage9_session_factory, monkeypatch,
):
    from types import SimpleNamespace

    from app.models.crawl_job import CrawlJobEvent
    from app.repositories.crawl_job_repository import CrawlJobRepository
    from app.scraper.access_block import PublicAccessEvidence
    from app.services.crawl_snapshots.snapshot_metrics import extract_snapshot_metrics
    from app.workflows import crawl_flows, linkedin_flows

    owner, batch = uuid4(), uuid4()
    ids = [uuid4(), uuid4()]
    blocked = True
    with stage9_session_factory.begin() as db:
        for job_id, phase, state in [(owner, "detail", "running"), (batch, "listing", "completed")]:
            db.add(CrawlJob(
                id=job_id, source_site=source, status=state, trigger_type="manual",
                request_payload={"crawl_phase": phase},
            ))
        for index, identity in enumerate(ids):
            key = str(100 + index)
            db.add(CrawlJobListing(
                id=identity, crawl_job_id=batch, source_site=source, source_job_id=key,
                source_url=f"https://example.test/{key}", detail_status="running",
                last_detail_crawl_job_id=owner,
                listing_payload={
                    "source_job_id": key, "title": f"Engineer {key}", "company_name": "QA Company",
                    "source_url": f"https://example.test/{key}", "has_full_detail": True,
                    "description": "Design and maintain services", "country_code": "HK",
                },
            ))

    class Connector(_FakeFeedHydratedConnector):
        def hydrate_detail_from_listing(self, payload):
            if blocked and payload["source_job_id"] == "101":
                return None
            return super().hydrate_detail_from_listing(payload)

        async def fetch_job_detail(self, client, card, **kwargs):
            raise SourceBlockedError("Review needed", source_site=source, classification="waf_challenge")

    async def linkedin_fetch(source_job_id, **kwargs):
        if blocked and source_job_id == "101":
            raise linkedin_flows.LinkedInAccessBlockedError(
                PublicAccessEvidence("waf_challenge", 403, None, "Review needed"), attempts=1,
            )
        return {"detail": {
            **kwargs["listing_card"], "company_slug": "qa-company", "location": "Hong Kong",
        }}

    monkeypatch.setattr(linkedin_flows, "fetch_linkedin_job_detail_task", SimpleNamespace(fn=linkedin_fetch))
    plan = SimpleNamespace(
        source_site=source, crawl_job_id=owner, complete_run_cap=2, snapshot_cutoff_at=utc_now(),
        targets=tuple(SimpleNamespace(listing_ids=(identity,)) for identity in ids),
    )

    async def run():
        kwargs = dict(
            crawl_job_id=str(owner), crawl_phase="detail", session_factory=stage9_session_factory,
            detail_runtime_plan=plan, sync_meilisearch=False,
            resume_context=None if blocked else {"resume_strategy": "fresh_profile"},
        )
        if source == "linkedin":
            return await linkedin_flows.linkedin_jobs_crawl_flow.fn(
                **kwargs, detail_concurrency=1, enforce_pacing=False,
            )
        return await generic_source_crawl_flow.fn(
            **kwargs, source_site=source, connector=Connector(), concurrency=1, enable_pacing=False,
        )

    with pytest.raises(ManualActionRequiredError):
        await run()
    with stage9_session_factory() as db:
        paused = db.get(CrawlJob, owner)
        assert paused.metrics["ingest_jobs_created"] == 1
        assert paused.metrics["detail_run_manual_action_required"] == 1
        assert paused.metrics["detail_run_completed"] == 1
        progress = extract_snapshot_metrics(
            crawl_job=paused, event_payload={}, listing_completed_payload={},
            request_payload=paused.request_payload, events=[],
        )
        assert progress["jobs_saved"] == 1 and progress["detail_snapshot_remaining_count"] == 1
        assert db.get(CrawlJobListing, ids[0]).detail_status == "completed"
        assert db.get(CrawlJobListing, ids[1]).detail_status == "manual_action_required"

    blocked = False
    result = await run()
    assert result["cards_seen"] == 1
    assert result["detail_snapshot_fetched_count"] == 2
    assert result["detail_snapshot_remaining_count"] == 0
    metrics = crawl_flows._build_generic_source_metrics(result)
    if source == "linkedin":
        metrics = crawl_flows._build_linkedin_metrics(result)
    with stage9_session_factory() as db:
        CrawlJobRepository().record_runtime_event(
            db, crawl_job_id=owner, status="completed", event_type="crawl.completed",
            payload={"crawl_phase": "detail", **metrics}, metrics=metrics,
        )
        stored = db.get(CrawlJob, owner)
        completed = db.query(CrawlJobEvent).filter_by(crawl_job_id=owner, event_type="crawl.completed").one()
        assert stored.metrics["ingest_jobs_created"] == 2
        for summary in (result, completed.payload, stored.metrics):
            assert summary["jobs_created"] == 2
            assert summary["detail_run_completed"] == 2
            assert summary["detail_run_manual_action_required"] == 0
        visible = extract_snapshot_metrics(
            crawl_job=stored, event_payload=completed.payload, listing_completed_payload={},
            request_payload=stored.request_payload, events=[],
        )
        assert visible["jobs_saved"] == 2 and visible["detail_run_completed"] == 2


@pytest.mark.parametrize("status", [429, 503])
async def test_server_wait_survives_manual_pause_and_expired_time_is_not_repeated(
    stage9_session_factory, monkeypatch, status,
):
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from app.scraper import retry_after

    clock = [0.0]
    sent, waits = [], []

    class FakeDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 1, tzinfo=UTC) + timedelta(seconds=clock[0])

    async def sleep(delay):
        waits.append(delay)
        clock[0] += delay

    def respond(request):
        sent.append((request.url.path, clock[0]))
        if len(sent) == 1:
            return httpx.Response(
                status, text="service unavailable " * 2000, headers={"Retry-After": "90"},
            )
        return httpx.Response(200, text="ready")

    class Connector(_FakeFeedHydratedConnector):
        async def fetch_listing_page(self, client, target, page, **kwargs):
            await self.get_html(client, "https://example.org/" + target["native_id"])
            return ListingPageResult(cards=[], has_more=False)

    monkeypatch.setattr(retry_after, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(retry_after, "datetime", FakeDateTime)
    monkeypatch.setattr(retry_after, "asyncio", SimpleNamespace(sleep=sleep))
    args = dict(
        source_site="hkstp", max_pages=1, run_page_cap=2, connector=Connector(),
        query_targets=[{"native_id": key} for key in ("first", "last")],
        session_factory=stage9_session_factory, enable_pacing=False, sync_meilisearch=False,
        client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(respond)),
    )
    with pytest.raises(ManualActionRequiredError) as paused:
        await generic_source_crawl_flow.fn(**args)
    state = paused.value.resume_context
    assert state["retry_after_utc"] == paused.value.evidence["retry_after_utc"]
    assert state["retry_after_utc"] == "2026-12-01T00:01:30+00:00"
    clock[0] = 60.0
    result = await generic_source_crawl_flow.fn(**args, resume_context=state)
    assert sent == [("/first", 0.0), ("/first", 90.0), ("/last", 90.0)]
    assert waits == [30.0]
    assert result["pages_fetched"] == 2


async def test_long_retry_wait_keeps_pause_without_opening_new_transport(stage9_session_factory):
    args = dict(
        source_site="hkstp", max_pages=1, connector=_FakeFeedHydratedConnector(),
        query_targets=[{"native_id": "limit"}], session_factory=stage9_session_factory,
        enable_pacing=False, sync_meilisearch=False,
        client_factory=lambda: pytest.fail("An excessive wait must not open a new client"),
    )
    deadline = "2999-01-01T00:00:00+00:00"
    with pytest.raises(ManualActionRequiredError, match="over one hour") as paused:
        await generic_source_crawl_flow.fn(**args, resume_context={"retry_after_utc": deadline})
    state = paused.value.resume_context
    assert state["retry_after_utc"].startswith("2999-01-01")
    assert state["listing_checkpoint"]["pages_completed"] == 0


@pytest.mark.asyncio
async def test_browser_transport_failures_and_http_statuses_report_proxy_metrics_once(
    stage9_session_factory, monkeypatch
):
    from types import SimpleNamespace

    from playwright.async_api import Error as PlaywrightError
    from playwright.async_api import TimeoutError as PlaywrightTimeoutError

    from app.sources.connectors.agencies.ambition_hk import AmbitionHKConnector
    from app.sources.connectors.browser_runner import (
        BrowserFetchResult,
        GenericBrowserSourceRunner,
    )

    source = "ambition_hk"
    now = utc_now()
    leases = [
        ProxyLease(
            proxy_url=f"http://10.88.0.{i}:8080",
            identity=f"browser-proxy-{i}",
            provider_name="recording_test_pool",
        )
        for i in (1, 2)
    ]
    provider = _RecordingProxyProvider(leases)
    runtime = SourceProxyRuntime(
        source_site=source,
        mode="sticky_session",
        provider=provider,
        clock=lambda: now,
    )

    job_id = uuid4()
    listing_rows = [
        ("1001", "https://www.ambition.com.hk/job/role-1001"),
        ("1002", "https://www.ambition.com.hk/job/role-1002"),
        ("1003", "https://www.ambition.com.hk/job/role-1003"),
        ("1004", "https://www.ambition.com.hk/job/role-1004"),
        ("1005", "https://www.ambition.com.hk/job/role-1005"),
        ("1006", "https://www.ambition.com.hk/job/role-1006"),
    ]
    with stage9_session_factory.begin() as db:
        db.add(
            CrawlJob(
                id=job_id,
                source_site=source,
                status="running",
                trigger_type="manual",
                request_payload={"crawl_phase": "detail"},
            )
        )
        for rank, (jid, url) in enumerate(listing_rows, start=1):
            db.add(
                CrawlJobListing(
                    id=uuid4(),
                    crawl_job_id=job_id,
                    source_site=source,
                    source_job_id=jid,
                    source_url=url,
                    listing_page=1,
                    listing_rank=rank,
                    detail_status="pending",
                    listing_payload={
                        "source_job_id": jid,
                        "source_url": url,
                        "title": f"Role {jid}",
                        "has_full_detail": False,
                    },
                )
            )

    seen_proxy_configs: list[dict[str, str] | None] = []
    closed_contexts = 0

    class _FakeBrowserPage:
        def __init__(self) -> None:
            self.url = "about:blank"
            self.closed = False

        def is_closed(self) -> bool:
            return self.closed

        async def wait_for_selector(self, selector: str, timeout: int = 0) -> None:
            del selector, timeout

        async def goto(self, url: str, **_kwargs: Any) -> Any:
            self.url = url
            if url.endswith("1001"):
                raise PlaywrightTimeoutError("Page.goto: Timeout 30000ms exceeded.")
            if url.endswith("1002"):
                raise PlaywrightError("Page.goto: net::ERR_PROXY_CONNECTION_FAILED at " + url)
            if url.endswith("1003"):
                return SimpleNamespace(status=500, headers={})
            if url.endswith("1004"):
                return SimpleNamespace(status=404, headers={})
            if url.endswith("1005"):
                return SimpleNamespace(status=410, headers={})
            return SimpleNamespace(status=200, headers={})

        async def content(self) -> str:
            if self.url.endswith("1003"):
                return "<html><body><h1>Internal Server Error</h1></body></html>"
            if self.url.endswith(("1004", "1005")):
                return "<html><body><h1>Not Found</h1></body></html>"
            return (
                "<html><body>"
                "<h1 class='job-title'>Staff Platform Engineer</h1>"
                "<div class='job-description'>Build resilient crawling infrastructure in HK.</div>"
                "</body></html>"
            )

        async def close(self) -> None:
            self.closed = True

    class _FakeBrowserContext:
        def __init__(self) -> None:
            self.pages: list[Any] = []

        async def new_page(self) -> _FakeBrowserPage:
            page = _FakeBrowserPage()
            self.pages.append(page)
            return page

        async def close(self) -> None:
            nonlocal closed_contexts
            closed_contexts += 1

    async def fake_enter(runner: GenericBrowserSourceRunner) -> GenericBrowserSourceRunner:
        seen_proxy_configs.append(runner.proxy_config)
        runner._context = _FakeBrowserContext()
        return runner

    monkeypatch.setattr(GenericBrowserSourceRunner, "__aenter__", fake_enter)

    result = await generic_source_crawl_flow.fn(
        source_site=source,
        crawl_phase="detail",
        crawl_job_id=str(job_id),
        session_factory=stage9_session_factory,
        connector=AmbitionHKConnector(),
        proxy_runtime=runtime,
        sync_meilisearch=False,
        enable_pacing=False,
    )
    assert result["jobs_created"] == 1
    assert result["jobs_failed"] == 3  # 1001 timeout, 1002 proxy net err, 1003 HTTP 500
    assert closed_contexts == 2
    assert seen_proxy_configs == [
        {"server": "http://10.88.0.1:8080"},
        {"server": "http://10.88.0.2:8080"},
    ]
    assert runtime.health_service.is_quarantined("browser-proxy-1", now=now) is True
    assert runtime.health_service.is_quarantined("browser-proxy-2", now=now) is False
    snap = runtime.metrics_snapshot()["proxy_metrics_by_stage"]["detail_page"]
    # 2 network fails on proxy-1 + 1 HTTP 500 on proxy-2 + 1 success on proxy-2; 404 & 410 are neutral
    assert snap["proxy_requests_total"] == 4
    assert snap["proxy_requests_network_fail"] == 2
    assert snap["proxy_requests_http_fail"] == 1
    assert snap["proxy_requests_success"] == 1
    assert snap["proxy_requests_challenge"] == 0

    with stage9_session_factory() as db:
        by_id = {
            row.source_job_id: row
            for row in db.query(CrawlJobListing).filter_by(crawl_job_id=job_id).all()
        }
        assert by_id["1001"].detail_status == "failed"
        assert "timed out" in (by_id["1001"].detail_error_message or "").lower()
        assert by_id["1002"].detail_status == "failed"
        assert "ProxyError" in (by_id["1002"].detail_error_message or "")
        assert by_id["1003"].detail_status == "failed"
        assert "HTTP 500" in (by_id["1003"].detail_error_message or "")
        assert by_id["1004"].detail_status == "terminal_unavailable"
        assert by_id["1005"].detail_status == "terminal_unavailable"
        assert by_id["1006"].detail_status == "completed"

    # Defense-in-depth: custom browser_runner returning >=400 without raising still raises HTTPStatusError
    class _Status500Runner:
        async def fetch_page(self, url: str, **_kwargs: Any) -> BrowserFetchResult:
            return BrowserFetchResult(
                html="<html><body><h1>Error</h1></body></html>",
                final_url=url,
                status_code=500,
            )

    connector = AmbitionHKConnector()
    async with httpx.AsyncClient() as client:
        with pytest.raises(httpx.HTTPStatusError) as http_exc:
            await connector.get_html(
                client,
                "https://www.ambition.com.hk/jobs",
                browser_runner=_Status500Runner(),
            )
        assert http_exc.value.response.status_code == 500
        with pytest.raises(httpx.HTTPStatusError) as ambition_exc:
            await connector._get_ambition_html(
                client,
                "https://www.ambition.com.hk/jobs",
                browser_runner=_Status500Runner(),
            )
        assert ambition_exc.value.response.status_code == 500


@pytest.mark.asyncio
async def test_browser_runner_click_pagination_normalizes_goto_timeout_but_keeps_stall_timeout():
    from playwright.async_api import TimeoutError as PlaywrightTimeoutError

    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

    class _GotoTimeoutPage:
        url = "about:blank"

        async def goto(self, _url: str, **_kwargs: Any) -> Any:
            raise PlaywrightTimeoutError("Page.goto: Timeout 30000ms exceeded.")

    runner = GenericBrowserSourceRunner(source_site="robert_walters")
    runner._context = type(
        "Ctx",
        (),
        {"new_page": AsyncMock(return_value=_GotoTimeoutPage()), "close": AsyncMock()},
    )()
    with pytest.raises(httpx.ReadTimeout):
        await runner.click_pagination_item(
            base_url="https://www.robertwalters.com.hk/jobs.html",
            item_selectors=(".searchResults-pagination-item",),
            target_page=2,
            wait_ms=0,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["listing", "detail"])
async def test_multi_worker_proxy_acquisition_failure_cancels_siblings_and_closes_browsers(
    stage9_session_factory, recorded_browsers, monkeypatch, phase
):
    source = "robert_walters"
    job_id = uuid4()
    with stage9_session_factory.begin() as db:
        db.add(
            CrawlJob(
                id=job_id,
                source_site=source,
                status="running",
                trigger_type="manual",
                request_payload={"crawl_phase": phase},
            )
        )
        if phase == "detail":
            for rank in (1, 2):
                db.add(
                    CrawlJobListing(
                        id=uuid4(),
                        crawl_job_id=job_id,
                        source_site=source,
                        source_job_id=f"rw-{rank}",
                        source_url=f"https://www.robertwalters.com.hk/jobs/rw-{rank}.html",
                        listing_page=1,
                        listing_rank=rank,
                        detail_status="pending",
                        listing_payload={
                            "source_job_id": f"rw-{rank}",
                            "source_url": f"https://www.robertwalters.com.hk/jobs/rw-{rank}.html",
                            "title": f"Role {rank}",
                        },
                    )
                )

    worker_one_in_flight = asyncio.Event()
    worker_one_cancelled = asyncio.Event()

    runtime = SourceProxyRuntime(
        source_site=source,
        mode="sticky_session",
        provider=StaticProxyProvider(proxy_url="http://10.77.0.1:8080", identity="proxy-1"),
        enabled=True,
    )
    orig_acquire = runtime.acquire_lease
    acquire_calls = 0

    async def fail_on_second_worker() -> ProxyLease | None:
        nonlocal acquire_calls
        acquire_calls += 1
        if acquire_calls == 1:
            return await orig_acquire()
        await worker_one_in_flight.wait()
        raise RuntimeError("proxy pool exhausted")

    monkeypatch.setattr(runtime, "acquire_lease", fail_on_second_worker)

    class _BlockingAgencyConnector(_ProxyAgencyConnector):
        async def fetch_listing_page(self, client, target, page, *, browser_runner=None):
            del client, target, page, browser_runner
            worker_one_in_flight.set()
            try:
                await asyncio.Event().wait()
            finally:
                worker_one_cancelled.set()
            raise AssertionError("unreachable")

        async def fetch_job_detail(self, client, card, *, browser_runner=None):
            del client, card, browser_runner
            worker_one_in_flight.set()
            try:
                await asyncio.Event().wait()
            finally:
                worker_one_cancelled.set()
            raise AssertionError("unreachable")

    with pytest.raises(RuntimeError, match="proxy pool exhausted"):
        await asyncio.wait_for(
            generic_source_crawl_flow.fn(
                source_site=source,
                crawl_phase=phase,
                crawl_job_id=str(job_id),
                query_targets=[{"native_id": "a"}, {"native_id": "b"}]
                if phase == "listing"
                else None,
                concurrency=2,
                session_factory=stage9_session_factory,
                connector=_BlockingAgencyConnector(source),
                proxy_runtime=runtime,
                sync_meilisearch=False,
                enable_pacing=False,
            ),
            timeout=5,
        )

    assert worker_one_cancelled.is_set()
    opened = [runner for event, runner in recorded_browsers if event == "open"]
    closed = [runner for event, runner in recorded_browsers if event == "close"]
    assert len(opened) == 1 and opened == closed
    with stage9_session_factory() as db:
        assert db.query(Job).filter_by(source_site=source).count() == 0
        if phase == "listing":
            assert db.query(CrawlJobListing).filter_by(crawl_job_id=job_id).count() == 0
        else:
            statuses = {
                row.detail_status
                for row in db.query(CrawlJobListing).filter_by(crawl_job_id=job_id).all()
            }
            assert statuses == {"pending"}


@pytest.mark.asyncio
async def test_generic_source_flow_routes_real_httpx_traffic_through_local_proxy_and_rotates_expired_listing_lease(
    stage9_session_factory,
):
    proxied_requests: list[tuple[str, str]] = []

    async def handle_proxy(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=2)
            request_line = raw.decode("latin1").splitlines()[0]
            method, target, _proto = request_line.split(" ", 2)
            proxied_requests.append((method, target))
            body = b"ok"
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 2\r\nConnection: close\r\n\r\n"
                + body
            )
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_proxy, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    proxy_url = f"http://127.0.0.1:{port}"
    try:
        from app.scraper.proxy_rotation import StickySessionLease

        now = utc_now()
        leases = [
            StickySessionLease(
                proxy_url=proxy_url,
                provider_name="local_http_proxy",
                identity="local-proxy-1",
                expires_at=now + timedelta(minutes=5),
            ),
            StickySessionLease(
                proxy_url=proxy_url,
                provider_name="local_http_proxy",
                identity="local-proxy-2",
                expires_at=now + timedelta(minutes=15),
            ),
        ]
        runtime = SourceProxyRuntime(
            source_site="jobs_gov_hk",
            mode="rotating_request",
            provider=_RecordingProxyProvider(leases),
            clock=lambda: now,
            enabled=True,
        )

        job_id = uuid4()
        with stage9_session_factory.begin() as db:
            db.add(
                CrawlJob(
                    id=job_id,
                    source_site="jobs_gov_hk",
                    status="running",
                    trigger_type="manual",
                    request_payload={"crawl_phase": "listing"},
                )
            )

        observed_clients: list[httpx.AsyncClient] = []

        class _RealHttpProxyConnector(BaseSourceConnector):
            source_site = "jobs_gov_hk"
            payload_hydrates_detail = False

            def categories(self) -> tuple[ConnectorCategory, ...]:
                return (ConnectorCategory(native_id="eng", label="Engineering"),)

            async def fetch_listing_page(
                self, client, target, page, *, browser_runner=None
            ) -> ListingPageResult:
                nonlocal now
                del browser_runner
                observed_clients.append(client)
                html, _ = await self.get_html(
                    client, f"http://proxy-test.example.invalid/list/{target['native_id']}/{page}"
                )
                assert html == "ok"
                if page == 1:
                    # Expire the sticky lease before page 2 to verify listing worker rotation.
                    now += timedelta(minutes=runtime.policy.sticky_ttl_minutes)
                return ListingPageResult(
                    cards=[
                        ListingCard(
                            source_job_id=f"proxy-real-{page}",
                            source_url=f"http://proxy-test.example.invalid/job/{page}",
                            title=f"Proxy Engineer {page}",
                            company_name="HK Gov Tech",
                            has_full_detail=False,
                        )
                    ],
                    has_more=page == 1,
                    next_page=2 if page == 1 else None,
                )

            async def fetch_job_detail(
                self, client, card, *, browser_runner=None
            ) -> JobDetailData:
                del browser_runner
                html, _ = await self.get_html(client, str(card["source_url"]))
                assert html == "ok"
                return JobDetailData(
                    source_job_id=str(card["source_job_id"]),
                    source_url=str(card["source_url"]),
                    title=str(card["title"]),
                    description="Fetched through real local HTTP proxy.",
                    company_name="HK Gov Tech",
                    location="Hong Kong",
                )

        connector = _RealHttpProxyConnector()
        listing_res = await generic_source_crawl_flow.fn(
            source_site="jobs_gov_hk",
            crawl_phase="listing",
            query_targets=[{"native_id": "eng"}],
            max_pages=2,
            crawl_job_id=str(job_id),
            session_factory=stage9_session_factory,
            connector=connector,
            proxy_runtime=runtime,
            sync_meilisearch=False,
            enable_pacing=False,
        )
        assert listing_res["listings_staged"] == 2
        assert len(observed_clients) == 2
        assert observed_clients[0] is not observed_clients[1]
        assert observed_clients[0].is_closed and observed_clients[1].is_closed

        detail_res = await generic_source_crawl_flow.fn(
            source_site="jobs_gov_hk",
            crawl_phase="detail",
            crawl_job_id=str(job_id),
            session_factory=stage9_session_factory,
            connector=connector,
            proxy_runtime=runtime,
            sync_meilisearch=False,
            enable_pacing=False,
        )
        assert detail_res["jobs_created"] == 2
        assert proxied_requests == [
            ("GET", "http://proxy-test.example.invalid/list/eng/1"),
            ("GET", "http://proxy-test.example.invalid/list/eng/2"),
            ("GET", "http://proxy-test.example.invalid/job/1"),
            ("GET", "http://proxy-test.example.invalid/job/2"),
        ]
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_browser_cdp_target_closed_remains_manual_action_and_proxy_neutral(
    stage9_session_factory, monkeypatch
):
    from types import SimpleNamespace

    from app.sources.connectors.agencies.ambition_hk import AmbitionHKConnector
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

    class TargetClosedError(Exception):
        pass

    runtime = SourceProxyRuntime(
        source_site="ambition_hk",
        mode="sticky_session",
        provider=StaticProxyProvider(proxy_url="http://10.88.0.1:8080", identity="unused"),
        enabled=True,
    )
    job_id = uuid4()
    with stage9_session_factory.begin() as db:
        db.add(
            CrawlJob(
                id=job_id,
                source_site="ambition_hk",
                status="running",
                trigger_type="manual",
                request_payload={"crawl_phase": "detail"},
            )
        )
        db.add(
            CrawlJobListing(
                id=uuid4(),
                crawl_job_id=job_id,
                source_site="ambition_hk",
                source_job_id="2001",
                source_url="https://www.ambition.com.hk/job/role-2001",
                listing_page=1,
                listing_rank=1,
                detail_status="pending",
                listing_payload={
                    "source_job_id": "2001",
                    "source_url": "https://www.ambition.com.hk/job/role-2001",
                    "title": "Closed Window Role",
                },
            )
        )

    class _ClosedTabPage:
        url = "about:blank"

        async def goto(self, _url: str, **_kwargs: Any) -> Any:
            raise TargetClosedError("Target page, context or browser has been closed")

    async def fake_enter(runner: GenericBrowserSourceRunner) -> GenericBrowserSourceRunner:
        runner._attached_over_cdp = True
        runner._context = SimpleNamespace(
            pages=[],
            new_page=AsyncMock(return_value=_ClosedTabPage()),
        )
        return runner

    monkeypatch.setattr(GenericBrowserSourceRunner, "__aenter__", fake_enter)
    with pytest.raises(ManualActionRequiredError) as paused:
        await generic_source_crawl_flow.fn(
            source_site="ambition_hk",
            crawl_phase="detail",
            crawl_job_id=str(job_id),
            session_factory=stage9_session_factory,
            connector=AmbitionHKConnector(),
            proxy_runtime=runtime,
            resume_context={
                "resume_strategy": "reuse_open_browser",
                "browser_profile_path": "/tmp/test-profiles/ambition-hk-browser-profile",
            },
            sync_meilisearch=False,
            enable_pacing=False,
        )
    assert paused.value.stage == "reuse_open_browser_unavailable"
    assert paused.value.classification == "content_anomaly"
    assert runtime.metrics_snapshot()["proxy_requests_total"] == 0


@pytest.mark.asyncio
async def test_staged_jobspy_challenge_retains_checkpoint_without_opening_a_client(
    stage9_session_factory,
):
    from app.sources.connectors.boards.glassdoor_hk import GlassdoorHKConnector

    job_id, listing_id = uuid4(), uuid4()
    site = "glassdoor_hk"
    card = {
        "source_job_id": "101",
        "source_url": "https://www.glassdoor.com.hk/job-listing/j?jl=101",
        "title": "Developer", "company": "Example", "has_full_detail": True,
        "description": "Verify you are human",
    }
    with stage9_session_factory.begin() as db:
        db.add(CrawlJob(
            id=job_id, source_site=site, status="running", trigger_type="manual",
            request_payload={"crawl_phase": "detail"},
        ))
        db.add(CrawlJobListing(
            id=listing_id, crawl_job_id=job_id, source_site=site,
            source_job_id="101", source_url=card["source_url"], listing_page=2,
            listing_rank=1, detail_status="pending", listing_payload=card,
        ))
    with pytest.raises(ManualActionRequiredError) as paused:
        await generic_source_crawl_flow.fn(
            source_site=site, crawl_phase="detail", crawl_job_id=str(job_id),
            session_factory=stage9_session_factory, connector=GlassdoorHKConnector(),
            client_factory=lambda *a, **kw: pytest.fail("must not open a client"),
            enable_pacing=False, sync_meilisearch=False,
        )
    assert paused.value.classification == "waf_challenge"
    assert str(paused.value.resume_context["listing_id"]) == str(listing_id)
    with stage9_session_factory() as db:
        assert db.get(CrawlJobListing, listing_id).detail_status == "pending"
        assert db.query(Job).count() == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "site",
    (
        "indeed_hk", "glassdoor_hk", "efinancialcareers", "cpjobs", "jobmarket_hk",
        "recruit_hk", "moovup", "wantedly", "jump_mingpao", "wellfound",
        "hkstp", "hkstp_careers", "jobs_gov_hk", "gov_csb", "cyberport",
        "michael_page", "hays", "randstad", "robert_half", "robert_walters", "adecco_hk",
        "ambition_hk", "morgan_mckinley", "morgan_philips", "links_international",
    ),
)
async def test_each_generic_profile_resumes_only_the_missing_page(
    site, stage9_session_factory, recorded_browsers,
):
    """Test each profile's runtime contract. No assumptions about a live page count."""
    job_id = uuid4()
    with stage9_session_factory.begin() as db:
        db.add(CrawlJob(
            id=job_id, source_site=site, request_payload={"crawl_phase": "listing"},
            status="running", trigger_type="manual",
        ))
    calls = []

    class Fixture(_FakeFeedHydratedConnector):
        source_site = site

        async def fetch_listing_page(self, client, target, page, **kwargs):
            calls.append(page)
            if page == 2 and calls.count(2) == 1:
                raise SourceBlockedError(
                    "manual check", source_site=site, classification="waf_challenge"
                )
            return ListingPageResult(
                cards=[ListingCard(
                    source_job_id=str(page), source_url=f"https://example.org/{page}", title="QA"
                )],
                has_more=page == 1, observed_page=page,
            )

    kwargs = dict(
        source_site=site, max_pages=2, concurrency=1, query_targets=[{"native_id": "all"}],
        session_factory=stage9_session_factory, enable_pacing=False, sync_meilisearch=False,
        crawl_job_id=str(job_id),
    )
    with pytest.raises(ManualActionRequiredError) as paused:
        await generic_source_crawl_flow.fn(connector=Fixture(), **kwargs)
    state = paused.value.resume_context
    assert state["listing_checkpoint"]["active"] == {"0": 2}
    assert [event for event, _ in recorded_browsers] in ([], ["open", "close"])
    result = await generic_source_crawl_flow.fn(connector=Fixture(), resume_context=state, **kwargs)
    assert result["listings_staged"] == 2 and calls == [1, 2, 2]
    with stage9_session_factory() as db:
        assert sorted(
            (r.source_site, r.source_job_id, r.listing_page)
            for r in db.query(CrawlJobListing).filter_by(crawl_job_id=job_id)
        ) == [(site, "1", 1), (site, "2", 2)]


@pytest.mark.asyncio
async def test_explicit_cyberport_closure_settles_only_that_vacancy(
    stage9_session_factory, recorded_browsers, monkeypatch,
):
    from app.sources.connectors.browser_runner import BrowserFetchResult, GenericBrowserSourceRunner
    from app.sources.connectors.ecosystems.cyberport import CyberportConnector

    site = "cyberport"
    job_id = uuid4()
    with stage9_session_factory.begin() as db:
        db.add(CrawlJob(
            id=job_id, source_site=site, status="running", trigger_type="manual",
            request_payload={"crawl_phase": "detail"},
        ))
        for i in (1, 2):
            url = f"https://www.cyberport.hk/en/about_cyberport/careers/cp-2026-10{i}"
            db.add(CrawlJobListing(
                id=uuid4(), crawl_job_id=job_id, source_site=site, source_url=url,
                source_job_id=f"CP-2026-10{i}", listing_page=1, listing_rank=i,
                detail_status="pending", listing_payload={
                    "source_job_id": f"CP-2026-10{i}", "source_url": url,
                    "title": "Role", "company_name": "Cyberport", "has_full_detail": i == 2,
                    "description": "An active development role. " * 6 if i == 2 else None,
                },
            ))
    calls = []

    async def page(self, url, **kwargs):
        calls.append(url)
        return BrowserFetchResult(
            html="<h1>This position has closed.</h1>", final_url=url, status_code=200,
        )

    monkeypatch.setattr(GenericBrowserSourceRunner, "fetch_page", page)
    result = await generic_source_crawl_flow.fn(
        source_site=site, crawl_phase="detail", crawl_job_id=str(job_id),
        session_factory=stage9_session_factory, connector=CyberportConnector(),
        sync_meilisearch=False, enable_pacing=False,
    )
    assert len(calls) == 1 and result["jobs_created"] == 1 and not result["jobs_failed"]
    assert [e for e, _ in recorded_browsers] == ["open", "close"]
    with stage9_session_factory() as db:
        states = {r.source_job_id: r.detail_status for r in db.query(CrawlJobListing)}
        assert states == {"CP-2026-101": "terminal_unavailable", "CP-2026-102": "completed"}


@pytest.mark.asyncio
@pytest.mark.parametrize("state,invalidated", [("22001", False), ("22003", False), ("22001", True)])
async def test_feed_rejects_only_one_oversized_record_and_propagates_other_db_faults(
    stage9_session_factory, monkeypatch, state, invalidated,
):
    from dataclasses import replace
    from types import SimpleNamespace

    from sqlalchemy.exc import DataError

    from app.workflows.generic_source_flows import JobIngestService

    class TwoRecords(_FakeFeedHydratedConnector):
        async def fetch_listing_page(self, *args, **kwargs):
            result = await super().fetch_listing_page(*args, **kwargs)
            first = result.cards[0]
            return replace(result, cards=[first, replace(
                first, source_job_id="HKSTP-002", source_url="https://www.hkstp.org/jobs/HKSTP-002",
            )])

    connector = TwoRecords()
    with stage9_session_factory.begin() as db:
        crawl = CrawlJob(source_site="hkstp", request_payload={"crawl_phase": "listing"},
                         status="running", trigger_type="manual")
        db.add(crawl)
        db.flush()
        run_id = str(crawl.id)
    common = dict(
        source_site="hkstp", crawl_job_id=run_id, session_factory=stage9_session_factory,
        connector=connector, concurrency=1, sync_meilisearch=False, enable_pacing=False,
    )
    page = await generic_source_crawl_flow.fn(
        **common, crawl_phase="listing", query_targets=[{"native_id": "all"}], max_pages=1,
    )
    assert page["listings_staged"] == 2
    original = JobIngestService.ingest_canonical_job
    calls = 0

    def reject_first(self, *args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise DataError("private statement", None, SimpleNamespace(sqlstate=state),
                            connection_invalidated=invalidated)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(JobIngestService, "ingest_canonical_job", reject_first)
    detail = generic_source_crawl_flow.fn(**common, crawl_phase="detail", detail_run_cap=2)
    if state != "22001" or invalidated:
        with pytest.raises(DataError):
            await detail
        assert calls == 1
        return
    result = await detail
    assert (result["jobs_failed"], result["jobs_created"], result["detail_fetched_count"]) == (1, 1, 0)
    with stage9_session_factory() as db:
        rows = db.query(CrawlJobListing).all()
        assert sorted(r.detail_status for r in rows) == ["completed", "failed"]
        failure = next(r for r in rows if r.detail_status == "failed")
        assert failure.listing_payload
        assert "private" not in failure.detail_error_message
        assert db.query(Job).count() == 1


@pytest.mark.parametrize("site", ["ambition_hk", "robert_walters", "jump_mingpao"])
def test_owned_detail_restores_only_an_unambiguous_missing_day(stage9_session_factory, site):
    from datetime import datetime

    from app.workflows.generic_source_flows import _ingest_generic_detail

    day = "8 Dec 2026" if site == "jump_mingpao" else "08 December 2026"
    url = "https://example.test/job/551"
    body = "Develop and maintain applications for the Hong Kong office."

    def observe(*, posted=day, address=url, description=body):
        batch, owner, listing = uuid4(), uuid4(), uuid4()
        with stage9_session_factory.begin() as db:
            db.add_all([
                CrawlJob(
                    id=batch, source_site=site, status="completed", trigger_type="manual",
                    request_payload={"crawl_phase": "listing"},
                ),
                CrawlJob(
                    id=owner, source_site=site, status="running", trigger_type="manual",
                    request_payload={"crawl_phase": "detail", "skip_existing": True},
                ),
                CrawlJobListing(
                    id=listing, crawl_job_id=batch, source_site=site, source_job_id="551",
                    source_url=address, detail_status="running", last_detail_crawl_job_id=owner,
                    listing_payload={"source_job_id": "551", "title": "Engineer"},
                ),
            ])
        result = _ingest_generic_detail(
            source_site=site,
            detail=JobDetailData(
                source_job_id="551", source_url=address, company_name="Fixture Company",
                title="Engineer", description=description, posted_date=posted,
            ),
            crawl_job_id=str(owner), listing_id=str(listing), listing_ids=[str(listing)],
            session_factory=stage9_session_factory, sync_buffer=None,
        )
        return result["action"]

    assert observe() == "created"
    with stage9_session_factory.begin() as db:
        job = db.query(Job).one()
        assert job.posted_date == datetime(2026, 12, 8)
        original = job.id
        job.posted_date = None
        job.ai_summary = "Reviewed"
        saved = dict(job.raw_data)
        from app.workflows.ingest_service import Company, JobIngestService

        company = db.get(Company, job.company_id)
        assert company is not None
        service = JobIngestService()
        incoming = service._build_job_data(dict(saved, raw_data=dict(saved)), company.id)
        company.name = "Edited company name"
        assert not service._fill_missing_calendar_day(job, company, incoming)
        company.name = saved["company_name"]
        job.raw_data = {**saved, "title": "Other job"}
        incoming["raw_data"] = dict(job.raw_data)
        assert not service._fill_missing_calendar_day(job, company, incoming)
        job.raw_data = saved
    assert observe(posted="09 December 2026") == "skipped"
    assert observe(address=url + "/other") == "skipped"
    assert observe(description=body + " Changed.") == "skipped"
    with stage9_session_factory.begin() as db:
        job = db.get(Job, original)
        assert job.posted_date is None
        job.raw_data = {**saved, "posted_date": "3 days ago"}
    assert observe(posted="3 days ago") == "skipped"
    with stage9_session_factory.begin() as db:
        job = db.get(Job, original)
        assert job.posted_date is None
        job.raw_data = saved
    assert observe() == "updated"
    assert observe() == "skipped"
    assert observe(posted="23 December 2026") == "skipped"
    with stage9_session_factory() as db:
        job = db.query(Job).one()
        assert job.id == original and job.posted_date == datetime(2026, 12, 8)
        assert job.ai_summary == "Reviewed" and job.raw_data == saved


@pytest.mark.parametrize("site", ["glassdoor_hk", "recruit_hk", "jump_mingpao"])
def test_owned_detail_can_fill_only_a_verified_missing_body(stage9_session_factory, site):
    from sqlalchemy.orm.exc import StaleDataError

    from app.workflows.generic_source_flows import _ingest_generic_detail
    from app.workflows.ingest_service import InvalidIngestPayloadError

    def observe(text, *, mismatch=None, wrong_owner=False):
        batch, owner, listing = uuid4(), uuid4(), uuid4()
        url = "https://example.test/job/150"
        with stage9_session_factory.begin() as db:
            db.add_all([
                CrawlJob(
                    id=batch, source_site=site, status="completed", trigger_type="manual",
                    request_payload={"crawl_phase": "listing"},
                ),
                CrawlJob(
                    id=owner, source_site=site, status="running", trigger_type="manual",
                    request_payload={"crawl_phase": "detail", "skip_existing": True},
                ),
                CrawlJobListing(
                    id=listing, crawl_job_id=batch, source_site=site, source_job_id="150",
                    source_url=url, detail_status="running", last_detail_crawl_job_id=batch if wrong_owner else owner,
                    listing_payload={"source_job_id": "150", "title": "Programmer"},
                ),
            ])
        record = _ingest_generic_detail(
            source_site=site,
            detail=JobDetailData(
                source_job_id="150", source_url=url if mismatch != "url" else url + "/new",
                title="Programmer" if mismatch != "title" else "Analyst",
                description=text,
                company_name="QA Company" if mismatch != "company" else "Other Company",
                salary_range="HKD 20000 per month" if text == "First observation" else "HKD 30000 per month",
                posted_date="2026-08-09" if mismatch != "day" else "2026-09-23",
            ),
            crawl_job_id=str(owner), listing_id=str(listing), listing_ids=[str(listing)],
            session_factory=stage9_session_factory, sync_buffer=None,
        )
        with stage9_session_factory() as db:
            row = db.get(CrawlJobListing, listing)
            assert row.detail_status == "completed" and str(row.published_job_id) == record["job_id"]
        return record["action"]

    for empty in (None, "<p>&nbsp;</p>", "<script>var i = 1</script>", " NaN "):
        with pytest.raises(InvalidIngestPayloadError, match="confirmed job description"):
            observe(empty)
    with stage9_session_factory() as db:
        assert db.query(Job).count() == 0
    assert observe("First observation") == "created"
    with stage9_session_factory.begin() as db:
        job = db.query(Job).one()
        original = job.id
        # Missing in both the legacy publication and its source evidence.
        job.ai_summary = "Existing reviewed result"
        job.description = None
        job.raw_data = {**job.raw_data, "description": None, "retained_field": "observed"}
        raw = dict(job.raw_data)
        salary = job.salary_range

    body = "Develop and maintain Python web services for our engineering team."
    with pytest.raises(StaleDataError, match="belongs to another crawl job"):
        observe(body, wrong_owner=True)
    for mismatch in ("url", "title", "company", "day"):
        with pytest.raises(InvalidIngestPayloadError, match="identity"):
            observe(body, mismatch=mismatch)
    with pytest.raises(InvalidIngestPayloadError, match="confirmed job description"):
        observe("  ")
    with stage9_session_factory() as db:
        job = db.query(Job).one()
        assert not job.description and job.raw_data == raw
    # No silent loss of an old body or repair across unverified source evidence.
    for conflict in (
        {"description_html": "<p>Operator evidence</p>"}, {"description_text": 0},
        {"description": False}, {"company_name": ""}, {"posted_date": None}, {"source_url": None},
    ):
        with stage9_session_factory.begin() as db:
            db.get(Job, original).raw_data = {**raw, **conflict}
        with pytest.raises(InvalidIngestPayloadError, match="identity"):
            observe(body)
        with stage9_session_factory() as db:
            job = db.get(Job, original)
            assert not job.description and job.raw_data == {**raw, **conflict}
    with stage9_session_factory.begin() as db:
        db.get(Job, original).raw_data = raw
    assert observe(body) == "updated"
    assert observe("Do not overwrite existing text.") == "skipped"
    with stage9_session_factory() as db:
        job = db.query(Job).one()
        assert job.id == original and job.description == body
        assert job.ai_summary == "Existing reviewed result" and job.salary_range == salary
        assert job.raw_data == {**raw, "description": body}
