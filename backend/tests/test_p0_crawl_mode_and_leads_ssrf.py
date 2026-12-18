"""Regression tests for P0 fixes:
1. CrawlJobRepository crawl_mode JSON extraction (sa.JSON .as_string() vs .astext AttributeError).
2. Strict LinkedIn HTTPS URL allowlist & safe redirect handling in leads ingestion & discovery.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import crawl_jobs as crawl_jobs_api
from app.api import leads as leads_api
from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    CTgoodjobsQueryTargetParametersV1,
    GenericSourceQueryTargetParametersV1,
    JobsDBQueryTargetParametersV1,
    LinkedInQueryTargetParametersV1,
    ListingSettingsV1,
    QueryTargetSnapshotV1,
    ResolvedRunScopeV1,
    SelectedClassificationSnapshotV1,
)
from app.crawl_control.dispatch_plan_contracts import (
    DispatchPlanContentV1,
    DispatchPlanReadinessV1,
)
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.database import get_db
from app.leads.discovery import (
    SerperBraveSerpProvider,
    fetch_public_post_via_live_browser,
    is_allowed_linkedin_post_url,
    validate_linkedin_post_url,
)
from app.models.crawl_dispatch_plan import CRAWL_DISPATCH_PLAN_TABLES
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_job_listing import CrawlJobListing
from app.models.crawl_run import CrawlRun
from app.models.schedule import ScheduleExecution, ScrapeSchedule
from app.models.social_hiring import SocialHiringLead, SocialHiringPost
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.scraper.proxy_rotation import SourceProxyRuntime, StaticProxyProvider
from app.source_classifications.domain import SourceQueryTarget, payload_fingerprint


@compiles(PostgreSQLUUID, "sqlite")
def _compile_pg_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _make_crawl_sqlite_session_factory():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = [
        ScrapeSchedule.__table__,
        *CRAWL_DISPATCH_PLAN_TABLES,
        CrawlJob.__table__,
        CrawlJobEvent.__table__,
        CrawlJobExecution.__table__,
        CrawlJobListing.__table__,
        CrawlRun.__table__,
        ScheduleExecution.__table__,
    ]
    for table in tables:
        table.create(bind=engine, checkfirst=True)
    return engine, sessionmaker(bind=engine, autocommit=False, autoflush=False)


def _make_leads_sqlite_session_factory():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    for table in (SocialHiringPost.__table__, SocialHiringLead.__table__):
        table.create(bind=engine, checkfirst=True)
    return engine, sessionmaker(bind=engine, autocommit=False, autoflush=False)


# ---------------------------------------------------------------------------
# P0 #1: CrawlJobRepository crawl_mode JSON extraction (SQL compile + execute)
# ---------------------------------------------------------------------------


def test_effective_crawl_mode_clause_compiles_for_postgresql_and_sqlite():
    repo = CrawlJobRepository()
    for mode in ("headed", "headless", "HEADED", " headed "):
        clause = repo._effective_crawl_mode_clause(mode)
        pg_sql = str(clause.compile(dialect=postgresql.dialect()))
        sqlite_sql = str(clause.compile(dialect=sqlite.dialect()))
        assert "->>" in pg_sql
        assert "JSON_EXTRACT" in sqlite_sql
        assert "trim(" in pg_sql.lower() and "nullif(" in pg_sql.lower()
        assert "trim(" in sqlite_sql.lower() and "nullif(" in sqlite_sql.lower()
    for bad_mode in ("", "   ", "bogus"):
        with pytest.raises(ValueError, match="Unsupported crawl_mode"):
            repo._effective_crawl_mode_clause(bad_mode)


def _build_source_target(source_site: str) -> SourceQueryTarget:
    params: Any
    if source_site in {"jobsdb", "jobstreet_sg"}:
        params = JobsDBQueryTargetParametersV1(native_id=6281)
        return SourceQueryTarget(
            adapter=f"{source_site}.classification",
            classification_id=f"{source_site}:6281",
            payload=params.model_dump(mode="json"),
        )
    if source_site == "ctgoodjobs":
        params = CTgoodjobsQueryTargetParametersV1(
            native_id="it",
            url_path="/jobs/jobs-in-it",
            crawl_mode="headed",
        )
        return SourceQueryTarget(
            adapter="ctgoodjobs.category",
            classification_id="ctgoodjobs:it",
            payload=params.model_dump(mode="json"),
        )
    if source_site == "linkedin":
        params = LinkedInQueryTargetParametersV1(function_code="it")
        return SourceQueryTarget(
            adapter="linkedin.job_function",
            classification_id="linkedin:it",
            payload=params.model_dump(mode="json"),
        )
    params = GenericSourceQueryTargetParametersV1(native_id="it")
    return SourceQueryTarget(
        adapter=f"{source_site}.catalog",
        classification_id=f"{source_site}:it",
        payload=params.model_dump(mode="json"),
    )


def _seed_crawl_job_with_plan(
    db,
    *,
    job_id: UUID,
    source_site: str,
    request_payload: dict,
    timestamp: datetime,
) -> CrawlJob:
    raw_mode = request_payload.get("crawl_mode")
    normalized_raw_mode = raw_mode.strip().lower() if isinstance(raw_mode, str) else ""
    if normalized_raw_mode in {"headed", "headless"}:
        effective_mode = normalized_raw_mode
    else:
        effective_mode = "headed" if source_site in {"jobsdb", "ctgoodjobs"} else "headless"
    if source_site == "ctgoodjobs":
        effective_mode = "headed"
    service = DispatchPlanService(db, clock=lambda: timestamp)
    authored_scope = AuthoredCrawlScopeV1(source_site=source_site, mode="all")
    source_target = _build_source_target(source_site)
    selected = SelectedClassificationSnapshotV1(
        node_key=source_target.classification_id,
        classification_id=source_target.classification_id,
        native_label="IT",
        native_path=("IT",),
        query_semantics_hash=source_target.fingerprint,
    )
    resolved_scope = ResolvedRunScopeV1(
        source_site=source_site,
        authored_scope=authored_scope,
        selected_classifications=(selected,),
        classification_expansion_hash=payload_fingerprint(
            [
                {
                    "node_key": selected.node_key,
                    "classification_id": selected.classification_id,
                    "query_semantics_hash": selected.query_semantics_hash,
                }
            ]
        ),
        query_targets=(QueryTargetSnapshotV1.from_source_target(source_target),),
        query_target_count=1,
    )
    content = DispatchPlanContentV1(
        source_site=source_site,
        crawl_phase="listing",
        trigger_kind="one_off",
        authored_scope=authored_scope,
        resolved_scope=resolved_scope,
        listing_settings=ListingSettingsV1(
            crawl_mode=effective_mode,
            page_depth=1,
            run_page_cap=10,
        ),
    )
    readiness = DispatchPlanReadinessV1(
        status="ready",
        checked_at=timestamp,
        capabilities={"headed_worker_ready": True},
    )
    preparation = service.prepare(
        content,
        readiness=readiness,
        prepared_by="p0-crawl-mode-test",
    )
    job = CrawlJobRepository().create_crawl_job(
        db,
        crawl_job_id=job_id,
        source_site=source_site,
        trigger_type="manual",
        status="completed",
        request_payload=request_payload,
        dispatch_plan_id=preparation.plan.plan_id,
        dispatch_plan_fingerprint=preparation.plan.plan_fingerprint,
    )
    service.consume(
        preparation.plan.plan_id,
        crawl_job_id=cast(Any, job.id),
        confirmation_token=preparation.confirmation_token,
        expected_plan_fingerprint=preparation.plan.plan_fingerprint,
    )
    job.queued_at = job.created_at = timestamp
    job.completed_at = job.updated_at = timestamp + timedelta(seconds=1)
    return job


def test_list_crawl_task_page_and_api_filter_by_crawl_mode_unmocked():
    engine, factory = _make_crawl_sqlite_session_factory()
    try:
        t0 = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
        ids = {
            index: UUID(f"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaa0{index}")
            for index in range(1, 9)
        }
        cases = [
            # jobsdb defaults to headed when payload omits crawl_mode or sets null
            (ids[1], "jobsdb", {"crawl_mode": "headed"}),
            (ids[2], "jobsdb", {"crawl_mode": "HEADED"}),
            (ids[3], "jobsdb", {}),
            (ids[4], "jobsdb", {"crawl_mode": "headless"}),
            # ctgoodjobs always runs headed even when legacy payload says headless/None
            (ids[5], "ctgoodjobs", {"crawl_mode": "headless"}),
            # headless-default sources (jobstreet_sg explicit headed, linkedin omitted, generic indeed_hk headless)
            (ids[6], "jobstreet_sg", {"crawl_mode": "headed"}),
            (ids[7], "linkedin", {}),
            (ids[8], "indeed_hk", {"crawl_mode": "headless"}),
        ]
        with factory() as db:
            for offset, (jid, src, payload) in enumerate(cases):
                _seed_crawl_job_with_plan(
                    db,
                    job_id=jid,
                    source_site=src,
                    request_payload=payload,
                    timestamp=t0 + timedelta(seconds=offset),
                )
            db.commit()

            repo = CrawlJobRepository()
            headed_rows, headed_total = repo.list_crawl_task_page(
                db,
                page=1,
                page_size=20,
                status=None,
                source_site=None,
                crawl_mode="headed",
            )
            headless_rows, headless_total = repo.list_crawl_task_page(
                db,
                page=1,
                page_size=20,
                status=None,
                source_site=None,
                crawl_mode="headless",
            )

        expected_headed_ids = {ids[1], ids[2], ids[3], ids[5], ids[6]}
        expected_headless_ids = {ids[4], ids[7], ids[8]}
        assert headed_total == 5
        assert {row.id for row in headed_rows} == expected_headed_ids
        assert headless_total == 3
        assert {row.id for row in headless_rows} == expected_headless_ids

        # Verify end-to-end through GET /api/crawl-jobs/tasks?crawl_mode=...
        app = FastAPI()
        app.include_router(crawl_jobs_api.router, prefix="/api")

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        headed_resp = client.get("/api/crawl-jobs/tasks?crawl_mode=headed")
        assert headed_resp.status_code == 200, headed_resp.text
        headed_data = headed_resp.json()
        assert headed_data["total"] == 5
        assert {item["crawl_job_id"] for item in headed_data["items"]} == {
            str(jid) for jid in expected_headed_ids
        }

        headless_resp = client.get("/api/crawl-jobs/tasks?crawl_mode=headless")
        assert headless_resp.status_code == 200, headless_resp.text
        headless_data = headless_resp.json()
        assert headless_data["total"] == 3
        assert {item["crawl_job_id"] for item in headless_data["items"]} == {
            str(jid) for jid in expected_headless_ids
        }
    finally:
        engine.dispose()


def test_effective_crawl_mode_normalizes_whitespace_malformed_and_invalid_filters():
    engine, factory = _make_crawl_sqlite_session_factory()
    try:
        t0 = datetime(2026, 12, 2, 10, 0, tzinfo=UTC)
        repo = CrawlJobRepository()
        cases = [
            # (id_suffix, source_site, request_payload, expected_bucket)
            ("01", "jobsdb", {"crawl_mode": " headless "}, "headless"),
            ("02", "jobsdb", {"crawl_mode": " HEADED "}, "headed"),
            ("03", "jobsdb", {"crawl_mode": "   "}, "headed"),
            ("04", "jobsdb", {"crawl_mode": 123}, "headed"),
            ("05", "jobsdb", {"crawl_mode": True}, "headed"),
            ("06", "jobsdb", {"crawl_mode": "bogus"}, "headed"),
            ("07", "ctgoodjobs", {"crawl_mode": ["headed"]}, "headed"),
            ("08", "ctgoodjobs", {"crawl_mode": "bogus"}, "headed"),
            ("09", "jobstreet_sg", {"crawl_mode": " headed "}, "headed"),
            ("10", "indeed_hk", {"crawl_mode": "   "}, "headless"),
            ("11", "indeed_hk", {"crawl_mode": {"mode": "headed"}}, "headless"),
            ("12", "linkedin", {"crawl_mode": "bogus"}, "headless"),
        ]
        expected_headed = set()
        expected_headless = set()
        with factory() as db:
            for offset, (suffix, src, payload, bucket) in enumerate(cases):
                jid = UUID(f"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbb{suffix}")
                _seed_crawl_job_with_plan(
                    db,
                    job_id=jid,
                    source_site=src,
                    request_payload=payload,
                    timestamp=t0 + timedelta(seconds=offset),
                )
                if bucket == "headed":
                    expected_headed.add(jid)
                else:
                    expected_headless.add(jid)
            db.commit()

            headed_rows, headed_total = repo.list_crawl_task_page(
                db, page=1, page_size=50, status=None, source_site=None, crawl_mode=" headed "
            )
            headless_rows, headless_total = repo.list_crawl_task_page(
                db, page=1, page_size=50, status=None, source_site=None, crawl_mode="headless"
            )
            all_rows, all_total = repo.list_crawl_task_page(
                db, page=1, page_size=50, status=None, source_site=None, crawl_mode="   "
            )

            assert headed_total == len(expected_headed)
            assert {row.id for row in headed_rows} == expected_headed
            assert headless_total == len(expected_headless)
            assert {row.id for row in headless_rows} == expected_headless
            assert all_total == len(cases)
            assert len(all_rows) == len(cases)

            with pytest.raises(ValueError, match="Unsupported crawl_mode"):
                repo.list_crawl_task_page(
                    db, page=1, page_size=50, status=None, source_site=None, crawl_mode="bogus"
                )

        app = FastAPI()
        app.include_router(crawl_jobs_api.router, prefix="/api")

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        headed_resp = client.get("/api/crawl-jobs/tasks?crawl_mode=headed&page_size=50")
        assert headed_resp.status_code == 200, headed_resp.text
        assert {item["crawl_job_id"] for item in headed_resp.json()["items"]} == {
            str(jid) for jid in expected_headed
        }

        headless_resp = client.get("/api/crawl-jobs/tasks?crawl_mode=headless&page_size=50")
        assert headless_resp.status_code == 200, headless_resp.text
        assert {item["crawl_job_id"] for item in headless_resp.json()["items"]} == {
            str(jid) for jid in expected_headless
        }

        blank_resp = client.get("/api/crawl-jobs/tasks?crawl_mode=%20%20&page_size=50")
        assert blank_resp.status_code == 200, blank_resp.text
        assert blank_resp.json()["total"] == len(cases)

        invalid_resp = client.get("/api/crawl-jobs/tasks?crawl_mode=bogus")
        assert invalid_resp.status_code == 422
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# P0 #4: Strict LinkedIn post URL allowlist & SSRF/redirect defense
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "valid_url",
    [
        "https://www.linkedin.com/posts/jane-doe_hiring-activity-7198765432109876543-XyZ1",
        "https://www.linkedin.com/feed/update/urn:li:activity:7198765432109876543/",
        "https://linkedin.com/posts/hiring-python-hk",
        "https://HK.LINKEDIN.COM./posts/hiring-hk-activity-12345",
        "https://www.linkedin.com:443/posts/hiring-activity-12345",
    ],
)
def test_validate_linkedin_post_url_accepts_valid_linkedin_https_urls(valid_url: str):
    assert validate_linkedin_post_url(valid_url) == valid_url
    assert is_allowed_linkedin_post_url(valid_url) is True


@pytest.mark.parametrize(
    "attack_url",
    [
        "http://127.0.0.1/posts/1",
        "https://127.0.0.1/posts/1",
        "https://[::1]/posts/1",
        "http://169.254.169.254/latest/meta-data/",
        "http://postgres-db:5432",
        "http://www.linkedin.com/posts/1",
        "https://evil.com/linkedin.com",
        "https://evil-linkedin.com/posts/1",
        "https://linkedin.com.evil.com/posts/1",
        "https://user@www.linkedin.com/posts/1",
        "https://user:pass@www.linkedin.com/posts/1",
        "https://www.linkedin.com@evil.com/posts/1",
        "https://www.linkedin.com:8443/posts/1",
        "https://www.linkedin.com:/posts/1",
        "https://evil.com\\@www.linkedin.com/posts/1",
        "https://www.linkedin.com../posts/1",
        "https://.linkedin.com/posts/1",
        "https://sub..linkedin.com/posts/1",
        "file:///etc/passwd",
        "javascript:alert(1)",
        "",
        "   ",
    ],
)
def test_validate_linkedin_post_url_rejects_ssrf_and_malformed_urls(attack_url: str):
    assert is_allowed_linkedin_post_url(attack_url) is False
    with pytest.raises(ValueError):
        validate_linkedin_post_url(attack_url)


@pytest.mark.parametrize(
    "attack_url",
    [
        "http://127.0.0.1/posts/1",
        "http://169.254.169.254/latest/meta-data/",
        "http://postgres-db:5432",
        "https://evil.com/linkedin.com",
        "https://user@www.linkedin.com/posts/1",
        "https://www.linkedin.com:8443/posts/1",
        "http://www.linkedin.com/posts/1",
        "manual://pasted-hiring-post",  # rejected when raw_text is empty
    ],
)
def test_ingest_posts_endpoint_rejects_ssrf_urls_with_422_without_fetching(
    attack_url: str,
    monkeypatch,
):
    engine, factory = _make_leads_sqlite_session_factory()
    try:
        fetch_called = False

        async def _forbid_fetch(self, _url: str):
            nonlocal fetch_called
            fetch_called = True
            raise AssertionError("HTTP hydration must never be invoked for disallowed URLs")

        monkeypatch.setattr(
            SerperBraveSerpProvider,
            "fetch_public_post_json_ld",
            _forbid_fetch,
        )

        app = FastAPI()
        app.include_router(leads_api.router, prefix="/api")

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        resp = client.post(
            "/api/leads/ingest-posts",
            json={
                "posts": [{"post_url": attack_url, "raw_text": None}],
                "run_triage": False,
            },
        )
        assert resp.status_code == 422, resp.text
        assert fetch_called is False
    finally:
        engine.dispose()


def test_ingest_posts_endpoint_accepts_valid_linkedin_and_manual_pasted_posts(
    monkeypatch,
):
    engine, factory = _make_leads_sqlite_session_factory()
    try:
        hydrated_urls: list[str] = []

        async def _fake_fetch(self, url: str):
            hydrated_urls.append(url)
            return (
                {
                    "post_url": url,
                    "author_name": "Alice",
                    "raw_text": "We are hiring a Python engineer in HK!",
                    "image_urls": [],
                    "_hydration_mode": "public_json_ld",
                },
                None,
            )

        monkeypatch.setattr(
            SerperBraveSerpProvider,
            "fetch_public_post_json_ld",
            _fake_fetch,
        )

        app = FastAPI()
        app.include_router(leads_api.router, prefix="/api")

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        valid_post_url = "https://www.linkedin.com/posts/alice_hiring-activity-711111111111-AbCd"
        valid_feed_url = "https://www.linkedin.com/feed/update/urn:li:activity:722222222222/"
        resp = client.post(
            "/api/leads/ingest-posts",
            json={
                "posts": [
                    {"post_url": valid_post_url},
                    {"post_url": valid_feed_url},
                    {
                        "post_url": "manual://pasted-hiring-post",
                        "raw_text": "Hiring Staff Engineer in Singapore - DM me!",
                    },
                ],
                "run_triage": False,
            },
        )
        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert data["ingested_count"] == 3
        assert data["skipped"] == []
        assert hydrated_urls == [valid_post_url, valid_feed_url]
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_fetch_public_post_json_ld_blocks_disallowed_initial_url_and_cdp_fallback():
    seen_http: list[str] = []
    seen_cdp: list[str] = []

    def _http_handler(request: httpx.Request) -> httpx.Response:
        seen_http.append(str(request.url))
        return httpx.Response(200, text="should never run")

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_http_handler)
    ) as post_client:
        provider = SerperBraveSerpProvider(
            provider="serper",
            serper_api_key="key",
            proxy_runtime=SourceProxyRuntime(
                source_site="linkedin", mode="direct", enabled=False
            ),
            post_http_client=post_client,
            max_attempts=2,
            cdp_post_fetcher=lambda url: seen_cdp.append(url) or (None, "should_not_run"),
        )
        for bad_url in (
            "http://127.0.0.1/admin",
            "http://169.254.169.254/latest/meta-data/",
            "http://postgres-db:5432",
            "https://evil.com/linkedin.com",
            "https://user@www.linkedin.com/posts/1",
            "https://www.linkedin.com:8443/posts/1",
        ):
            parsed, reason = await provider.fetch_public_post_json_ld(bad_url)
            assert parsed is None
            assert reason == "disallowed_url"

    assert seen_http == []
    assert seen_cdp == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "redirect_location",
    [
        "http://127.0.0.1/secret",
        "http://[::1",  # HTTPX rejects the Location while building next_request
        "https://[bad",  # HTTPX accepts this, but urljoin raises ValueError
        "http://169.254.169.254/latest/meta-data/",
        "//127.0.0.1/protocol-relative",
        "https://evil.com/linkedin.com/posts/1",
        "http://www.linkedin.com/posts/downgraded-http",
        "https://www.linkedin.com:8443/posts/non-443",
        "https://user@www.linkedin.com/posts/userinfo",
    ],
)
async def test_fetch_public_post_json_ld_blocks_cross_host_or_downgraded_redirects(
    redirect_location: str,
):
    requested_urls: list[str] = []
    cdp_called = False

    def _redirect_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        if len(requested_urls) == 1:
            return httpx.Response(302, headers={"Location": redirect_location})
        raise AssertionError(f"Disallowed redirect target was fetched: {request.url}")

    def _forbid_cdp(_url: str):
        nonlocal cdp_called
        cdp_called = True
        raise AssertionError("CDP fallback must not run after a disallowed redirect")

    start_url = "https://www.linkedin.com/posts/alice_hiring-activity-7000001-Ab"
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_redirect_handler)
    ) as post_client:
        provider = SerperBraveSerpProvider(
            provider="serper",
            serper_api_key="key",
            proxy_runtime=SourceProxyRuntime(
                source_site="linkedin", mode="direct", enabled=False
            ),
            post_http_client=post_client,
            max_attempts=3,
            cdp_post_fetcher=_forbid_cdp,
        )
        parsed, reason = await provider.fetch_public_post_json_ld(start_url)

    assert parsed is None
    assert reason == "disallowed_redirect_url"
    assert requested_urls == [start_url]
    assert cdp_called is False


@pytest.mark.asyncio
async def test_fetch_public_post_json_ld_follows_valid_linkedin_redirect_and_caps_loops():
    valid_html = """
    <html><head>
      <script type="application/ld+json">
      {"@type": "SocialMediaPosting", "articleBody": "We are hiring in HK!", "author": {"name": "Grace"}}
      </script>
    </head><body></body></html>
    """
    seen_hops: list[str] = []

    def _valid_redirect_handler(request: httpx.Request) -> httpx.Response:
        seen_hops.append(str(request.url))
        if request.url.path == "/posts/short":
            return httpx.Response(
                302,
                headers={"Location": "/posts/canonical-activity-999"},
            )
        if request.url.path == "/posts/canonical-activity-999":
            return httpx.Response(200, text=valid_html)
        return httpx.Response(404)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_valid_redirect_handler)
    ) as post_client:
        provider = SerperBraveSerpProvider(
            provider="serper",
            serper_api_key="key",
            proxy_runtime=SourceProxyRuntime(
                source_site="linkedin", mode="direct", enabled=False
            ),
            post_http_client=post_client,
            max_attempts=1,
        )
        parsed, reason = await provider.fetch_public_post_json_ld(
            "https://www.linkedin.com/posts/short"
        )

    assert reason is None
    assert parsed is not None
    assert parsed["author_name"] == "Grace"
    assert seen_hops == [
        "https://www.linkedin.com/posts/short",
        "https://www.linkedin.com/posts/canonical-activity-999",
    ]

    # Redirect loop terminates cleanly after hop cap
    loop_hops = 0
    cdp_fetcher = AsyncMock(return_value=(None, "no_live_browser"))

    def _loop_handler(request: httpx.Request) -> httpx.Response:
        nonlocal loop_hops
        loop_hops += 1
        return httpx.Response(
            302,
            headers={"Location": f"https://www.linkedin.com/posts/loop-{loop_hops}"},
        )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_loop_handler)
    ) as loop_client:
        loop_provider = SerperBraveSerpProvider(
            provider="serper",
            serper_api_key="key",
            proxy_runtime=SourceProxyRuntime(
                source_site="linkedin", mode="direct", enabled=False
            ),
            post_http_client=loop_client,
            max_attempts=1,
            cdp_post_fetcher=cdp_fetcher,
        )
        loop_parsed, loop_reason = await loop_provider.fetch_public_post_json_ld(
            "https://www.linkedin.com/posts/loop-0"
        )

    assert loop_parsed is None
    assert loop_reason == "too_many_redirects"
    cdp_fetcher.assert_not_called()
    assert loop_hops == 6  # initial GET + 5 redirects max


@pytest.mark.asyncio
async def test_fetch_public_post_via_live_browser_rejects_disallowed_url_before_cdp(
    monkeypatch,
):
    from app.manual_actions import live_browser_registry as registry_mod

    def _forbid_registry():
        raise AssertionError("LiveBrowserRegistry must not be touched for disallowed URLs")

    monkeypatch.setattr(registry_mod, "get_live_browser_registry", _forbid_registry)

    for bad_url in (
        "http://127.0.0.1:9222/json/list",
        "http://169.254.169.254/latest/meta-data/",
        "https://evil.com/linkedin.com",
        "https://www.linkedin.com:8443/posts/1",
    ):
        parsed, reason = await fetch_public_post_via_live_browser(bad_url)
        assert parsed is None
        assert reason == "disallowed_url"


@pytest.fixture
def live_post_page(monkeypatch):
    from app.manual_actions import live_browser_registry

    page = AsyncMock()
    page.main_frame = object()
    page.content.return_value = (
        '<script type="application/ld+json">'
        '{"@type":"SocialMediaPosting","articleBody":"Hiring in HK"}</script>'
    )
    session = SimpleNamespace(status="live", debug_port=9222)
    registry = SimpleNamespace(get=lambda _: session)
    monkeypatch.setattr(live_browser_registry, "get_live_browser_registry", lambda: registry)
    context = SimpleNamespace(new_page=AsyncMock(return_value=page))
    browser = SimpleNamespace(contexts=[context])
    playwright = MagicMock()
    playwright.__aenter__.return_value.chromium.connect_over_cdp = AsyncMock(return_value=browser)
    monkeypatch.setattr("playwright.async_api.async_playwright", lambda: playwright)

    return page


@pytest.mark.asyncio
async def test_live_browser_rejects_disallowed_final_url_before_content(live_post_page):
    live_post_page.url = "http://127.0.0.1/admin"
    result = await fetch_public_post_via_live_browser(
        "https://www.linkedin.com/posts/short"
    )
    assert result == (None, "disallowed_redirect_url")
    live_post_page.content.assert_not_called()
    live_post_page.close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("locations", "error"),
    [
        (["http://127.0.0.1/admin"], "disallowed_redirect_url"),
        (["http://[::1"], "disallowed_redirect_url"),
        (["/posts/next", "http://127.0.0.1/admin"], "disallowed_redirect_url"),
        (["/posts/loop"] * 6, "too_many_redirects"),
        (["https://hk.linkedin.com/posts/canonical"], None),
    ],
)
async def test_live_browser_checks_every_redirect_before_navigation(
    live_post_page, locations, error
):
    start_url = "https://www.linkedin.com/posts/short"
    page = live_post_page
    routes = []

    async def goto(url, **kwargs):
        page.url = url
        handler = page.route.await_args.args[1]
        route = AsyncMock()
        route.request = SimpleNamespace(
            is_navigation_request=lambda: True, frame=page.main_frame, url=url
        )
        idx = len(routes)
        routes.append(route)
        route.fetch.return_value = SimpleNamespace(
            status=302 if idx < len(locations) else 200,
            headers={"location": locations[idx]} if idx < len(locations) else {},
        )
        await handler(route)
        if route.abort.called:
            raise RuntimeError("net::ERR_BLOCKED_BY_CLIENT")
        return SimpleNamespace(status=200)

    page.goto.side_effect = goto

    parsed, reason = await fetch_public_post_via_live_browser(start_url)
    assert reason == error
    page.route.assert_awaited_once_with("**/*", page.route.await_args.args[1])
    page.unroute.assert_awaited_once_with(*page.route.await_args.args)
    page.close.assert_awaited_once()
    assert len(routes) == (len(locations) if error else len(locations) + 1)
    for route in routes:
        assert is_allowed_linkedin_post_url(route.request.url)
        route.fetch.assert_awaited_once_with(max_redirects=0)
        route.continue_.assert_not_called()
    if error:
        assert parsed is None
        routes[-1].abort.assert_awaited_once_with("blockedbyclient")
        routes[-1].fulfill.assert_not_called()
        page.content.assert_not_called()
    else:
        assert parsed["raw_text"] == "Hiring in HK"
        assert page.url == locations[0]
        page.content.assert_awaited_once()
        for route in routes:
            route.abort.assert_not_called()
            route.fulfill.assert_awaited_once()
            assert route.fulfill.await_args.kwargs["response"] is route.fetch.return_value


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "body", "metric"),
    [
        (200, "Hiring in HK", "success"),
        (503, "", "http_fail"),
        (429, "", "http_fail"),
        (200, "authwall", "challenge"),
        (302, "", "challenge"),
        (None, "", "network_fail"),
    ],
)
async def test_public_post_metrics_use_detail_page_stage(status, body, metric):
    runtime = SourceProxyRuntime(
        source_site="linkedin",
        mode="rotating_request",
        provider=StaticProxyProvider(proxy_url="http://proxy.test:8080", identity="post"),
    )

    def respond(request):
        if status is None:
            raise httpx.ConnectError("offline", request=request)
        headers = {"Location": "/authwall"} if status == 302 else {}
        return httpx.Response(status, text=body, headers=headers)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        provider = SerperBraveSerpProvider(
            provider="serper",
            proxy_runtime=runtime,
            post_http_client=client,
            max_attempts=1,
            cdp_post_fetcher=lambda _: (None, "no_live_browser"),
        )
        await provider.fetch_public_post_json_ld("https://www.linkedin.com/posts/test")

    stage = runtime.metrics_snapshot()["proxy_metrics_by_stage"]["detail_page"]
    assert stage["proxy_requests_total"] == 1
    assert stage[f"proxy_requests_{metric}"] == 1


@pytest.mark.asyncio
async def test_live_browser_blocks_subframe_ssrf_and_missing_route_fetch(live_post_page):
    start_url = "https://www.linkedin.com/posts/subframe-test"
    page = live_post_page
    subframe = object()
    sub_route = AsyncMock()
    sub_route.request = SimpleNamespace(
        is_navigation_request=lambda: True,
        frame=subframe,
        url="http://127.0.0.1:8000/internal",
    )
    main_route = SimpleNamespace(
        request=SimpleNamespace(
            is_navigation_request=lambda: True,
            frame=page.main_frame,
            url=start_url,
        ),
        continue_=AsyncMock(),
        abort=AsyncMock(),
    )

    async def goto(url, **kwargs):
        page.url = url
        handler = page.route.await_args.args[1]
        await handler(sub_route)
        await handler(main_route)
        if main_route.abort.called:
            raise RuntimeError("net::ERR_BLOCKED_BY_CLIENT")
        return SimpleNamespace(status=200)

    page.goto.side_effect = goto

    parsed, reason = await fetch_public_post_via_live_browser(start_url)
    assert parsed is None
    assert reason == "live_browser_route_fetch_unavailable"
    sub_route.abort.assert_awaited_once_with("blockedbyclient")
    sub_route.continue_.assert_not_called()
    main_route.abort.assert_awaited_once_with("blockedbyclient")
    main_route.continue_.assert_not_called()
    page.content.assert_not_called()


@pytest.mark.asyncio
async def test_live_browser_ignores_blank_location_and_short_circuits_authwall_redirect(
    live_post_page,
):
    start_url = "https://www.linkedin.com/posts/short"
    page = live_post_page

    # 1) Whitespace-only Location header on 302 fulfills without looping
    blank_route = AsyncMock()

    async def goto_blank(url, **kwargs):
        page.url = url
        handler = page.route.await_args.args[1]
        blank_route.request = SimpleNamespace(
            is_navigation_request=lambda: True, frame=page.main_frame, url=url
        )
        blank_route.fetch.return_value = SimpleNamespace(status=302, headers={"location": "   "})
        await handler(blank_route)
        return SimpleNamespace(status=200)

    page.goto.side_effect = goto_blank
    parsed, reason = await fetch_public_post_via_live_browser(start_url)
    assert reason is None
    assert parsed is not None
    assert parsed["raw_text"] == "Hiring in HK"
    blank_route.fulfill.assert_awaited_once_with(response=blank_route.fetch.return_value)

    # 2) Uppercase LOCATION -> /authwall short-circuits before issuing a second goto
    page.route.reset_mock()
    page.unroute.reset_mock()
    page.content.reset_mock()
    page.goto.reset_mock()
    authwall_route = AsyncMock()

    async def goto_authwall(url, **kwargs):
        page.url = url
        handler = page.route.await_args.args[1]
        authwall_route.request = SimpleNamespace(
            is_navigation_request=lambda: True, frame=page.main_frame, url=url
        )
        authwall_route.fetch.return_value = SimpleNamespace(
            status=302, headers={"LOCATION": "https://www.linkedin.com/authwall"}
        )
        await handler(authwall_route)
        raise RuntimeError("net::ERR_BLOCKED_BY_CLIENT")

    page.goto.side_effect = goto_authwall
    parsed_aw, reason_aw = await fetch_public_post_via_live_browser(start_url)
    assert parsed_aw is None
    assert reason_aw == "authwall"
    assert page.goto.await_count == 1
    authwall_route.abort.assert_awaited_once_with("blockedbyclient")
    page.content.assert_not_called()


@pytest.mark.asyncio
async def test_live_browser_closes_cdp_browser_handle_on_exit(monkeypatch):
    from app.manual_actions import live_browser_registry

    session = SimpleNamespace(status="live", debug_port=9222)
    registry = SimpleNamespace(get=lambda _: session)
    monkeypatch.setattr(live_browser_registry, "get_live_browser_registry", lambda: registry)
    browser = SimpleNamespace(contexts=[], close=AsyncMock())
    playwright = MagicMock()
    playwright.__aenter__.return_value.chromium.connect_over_cdp = AsyncMock(return_value=browser)
    monkeypatch.setattr("playwright.async_api.async_playwright", lambda: playwright)

    parsed, reason = await fetch_public_post_via_live_browser(
        "https://www.linkedin.com/posts/hiring-activity-123"
    )
    assert parsed is None
    assert reason == "live_browser_no_context"
    browser.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_fetch_public_post_json_ld_preserves_terminal_cdp_ssrf_error():
    def _authwall_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(302, headers={"Location": "/authwall"})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_authwall_handler)
    ) as post_client:
        provider = SerperBraveSerpProvider(
            provider="serper",
            serper_api_key="key",
            proxy_runtime=SourceProxyRuntime(
                source_site="linkedin", mode="direct", enabled=False
            ),
            post_http_client=post_client,
            max_attempts=1,
            cdp_post_fetcher=lambda _url: (None, "disallowed_redirect_url"),
        )
        parsed, reason = await provider.fetch_public_post_json_ld(
            "https://www.linkedin.com/posts/alice_hiring-activity-7000001-Ab"
        )

    assert parsed is None
    assert reason == "disallowed_redirect_url"


@pytest.mark.parametrize(
    "bad_payload",
    [
        {
            "post_url": "manual://pasted-hiring-post",
            "raw_text": "   \n\t  ",
        },
        {
            "post_url": "manual://pasted-hiring-post",
            "raw_text": "Hiring Python engineer in HK",
            "author_profile_url": "javascript:alert(1)",
        },
        {
            "post_url": "manual://pasted-hiring-post",
            "raw_text": "Hiring Python engineer in HK",
            "author_profile_url": "http://127.0.0.1:8000/profile",
        },
        {
            "post_url": "manual://pasted-hiring-post",
            "raw_text": "Hiring Python engineer in HK",
            "image_urls": ["http://169.254.169.254/latest/meta-data/"],
        },
        {
            "post_url": "manual://pasted-hiring-post",
            "raw_text": "Hiring Python engineer in HK",
            "image_urls": ["https://postgres-db/poster.png"],
        },
    ],
)
def test_ingest_posts_rejects_disallowed_author_image_urls_and_blank_paste(
    bad_payload: dict,
):
    engine, factory = _make_leads_sqlite_session_factory()
    try:
        app = FastAPI()
        app.include_router(leads_api.router, prefix="/api")

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        resp = client.post(
            "/api/leads/ingest-posts",
            json={"posts": [bad_payload], "run_triage": False},
        )
        assert resp.status_code == 422, resp.text
    finally:
        engine.dispose()


def test_ingest_posts_accepts_valid_author_profile_and_image_urls():
    engine, factory = _make_leads_sqlite_session_factory()
    try:
        app = FastAPI()
        app.include_router(leads_api.router, prefix="/api")

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        resp = client.post(
            "/api/leads/ingest-posts",
            json={
                "posts": [
                    {
                        "post_url": "manual://pasted-hiring-post",
                        "raw_text": "Hiring Staff Engineer in HK",
                        "author_profile_url": "https://www.linkedin.com/in/alice-hiring",
                        "image_urls": ["https://media.licdn.com/dms/image/poster.jpg"],
                    }
                ],
                "run_triage": False,
            },
        )
        assert resp.status_code == 200, resp.text
        assert resp.json()["ingested_count"] == 1
    finally:
        engine.dispose()


def test_ingest_posts_filters_unsafe_hydrated_author_and_image_urls(monkeypatch):
    engine, factory = _make_leads_sqlite_session_factory()
    try:
        async def _fake_fetch(_self, url: str):
            return (
                {
                    "post_url": url,
                    "author_name": "Mallory",
                    "author_profile_url": "http://127.0.0.1:8000/internal-admin",
                    "raw_text": "Hiring engineer in HK",
                    "image_urls": [
                        "http://169.254.169.254/latest/meta-data/",
                        "https://postgres-db/secret.png",
                        "https://media.licdn.com/dms/image/safe-poster.jpg",
                    ],
                    "_hydration_mode": "public_json_ld",
                },
                None,
            )

        monkeypatch.setattr(
            SerperBraveSerpProvider,
            "fetch_public_post_json_ld",
            _fake_fetch,
        )

        app = FastAPI()
        app.include_router(leads_api.router, prefix="/api")

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        client = TestClient(app)

        resp = client.post(
            "/api/leads/ingest-posts",
            json={
                "posts": [
                    {"post_url": "https://www.linkedin.com/posts/mallory-activity-733333333333"}
                ],
                "run_triage": False,
            },
        )
        assert resp.status_code == 200, resp.text
        with factory() as db:
            persisted = db.query(SocialHiringPost).one()
            assert persisted.author_profile_url is None
            assert persisted.image_urls == ["https://media.licdn.com/dms/image/safe-poster.jpg"]
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_serp_and_apify_discovery_canonicalize_non_linkedin_post_urls():
    from app.leads.discovery import ApifyCookielessPostsProvider

    def _serp_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "organic": [
                    {
                        "link": "https://evil-linkedin.com/posts/hiring-urn:li:activity:744444444444",
                        "snippet": "We are hiring urn:li:activity:744444444444",
                    }
                ]
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_serp_handler)) as serp_client:
        serper = SerperBraveSerpProvider(
            provider="serper",
            serper_api_key="test-key",
            serp_client=serp_client,
            hydrate_public_posts=False,
        )
        serp_posts = await serper.discover(["Python HK"])
    assert len(serp_posts) == 1
    assert serp_posts[0].post_url == "https://www.linkedin.com/feed/update/urn:li:activity:744444444444/"

    def _apify_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=[
                {
                    "activity_urn": "urn:li:activity:755555555555",
                    "url": "javascript:alert(1)",
                    "text": "Hiring backend engineer in HK",
                }
            ],
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_apify_handler)) as apify_client:
        apify = ApifyCookielessPostsProvider(api_token="tok", http_client=apify_client)
        apify_posts = await apify.discover(["Python HK"])
    assert len(apify_posts) == 1
    assert apify_posts[0].post_url == "https://www.linkedin.com/feed/update/urn:li:activity:755555555555/"


@pytest.mark.asyncio
async def test_json_ld_and_apify_filter_ssrf_urls_and_clients_disable_trust_env(
    monkeypatch,
) -> None:
    from app.leads import discovery as discovery_mod
    from app.leads.discovery import ApifyCookielessPostsProvider, parse_linkedin_post_json_ld
    from app.scraper.proxy_rotation import SourceProxyRuntime

    tricky_html = """
    <html><head>
      <meta property="og:image" content="http://169.254.169.254/latest/meta-data/" />
      <script type="application/ld+json">
      {
        "@type": "SocialMediaPosting",
        "url": "https://evil.example.com/posts/hijack",
        "articleBody": "Hiring Go Engineer",
        "image": [
          "http://127.0.0.1:8000/internal.png",
          "https://postgres-db/secret.png",
          "https://media.licdn.com/dms/image/safe.png"
        ],
        "author": {
          "name": "Mallory",
          "url": "http://169.254.169.254/profile"
        }
      }
      </script>
    </head></html>
    """
    parsed = parse_linkedin_post_json_ld(
        tricky_html,
        fallback_url="https://www.linkedin.com/feed/update/urn:li:activity:766666666666/",
    )
    assert parsed["post_url"] == "https://www.linkedin.com/feed/update/urn:li:activity:766666666666/"
    assert parsed["author_profile_url"] is None
    assert parsed["image_urls"] == ["https://media.licdn.com/dms/image/safe.png"]

    def _apify_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=[
                {
                    "activity_urn": "urn:li:activity:777777777777",
                    "url": "https://www.linkedin.com/posts/safe-activity-777777777777-Ab",
                    "text": "Hiring Staff SRE",
                    "authorProfileUrl": "http://169.254.169.254/latest/meta-data",
                    "imageUrls": [
                        "http://127.0.0.1:8000/secret.png",
                        "https://postgres-db/db.png",
                        "https://media.licdn.com/dms/image/sre.jpg",
                    ],
                }
            ],
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_apify_handler)) as apify_client:
        apify = ApifyCookielessPostsProvider(api_token="tok", http_client=apify_client)
        posts = await apify.discover(["SRE HK"])
    assert len(posts) == 1
    assert posts[0].author_profile_url is None
    assert posts[0].image_urls == ["https://media.licdn.com/dms/image/sre.jpg"]

    recorded_trust_env: list[bool | None] = []
    real_async_client = httpx.AsyncClient

    def _recording_async_client(*args, **kwargs):
        recorded_trust_env.append(kwargs.get("trust_env"))
        return real_async_client(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, json={"organic": []})
            ),
            **{k: v for k, v in kwargs.items() if k != "transport"},
        )

    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:7890")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:7890")
    monkeypatch.setattr(discovery_mod.httpx, "AsyncClient", _recording_async_client)

    serper = SerperBraveSerpProvider(
        provider="serper",
        serper_api_key="test-key",
        proxy_runtime=SourceProxyRuntime(source_site="linkedin", mode="direct", enabled=False),
    )
    assert await serper.discover(["Python HK"]) == []
    await serper.fetch_public_post_json_ld(
        "https://www.linkedin.com/feed/update/urn:li:activity:788888888888/"
    )
    apify_direct = ApifyCookielessPostsProvider(api_token="tok")
    assert await apify_direct.discover(["Python HK"]) == []

    assert recorded_trust_env == [False, False, False]
