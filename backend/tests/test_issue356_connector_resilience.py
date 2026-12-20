"""Unit tests for Issue #356: CDP single-tab reuse, closed-window recovery, 404/410 handling, and pagination fixes."""

from __future__ import annotations

from collections.abc import Mapping
import json
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.models.crawl_job import CrawlJob
from app.models.crawl_job_listing import CrawlJobListing
from app.models.source_job_attributes import EmploymentType
from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.scraper.category_scraper import CategoryListScraper
from app.scraper.manual_action import (
    ManualActionRequiredError,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
)
from app.sources.connectors.agencies.ambition_hk import AmbitionHKConnector
from app.sources.connectors.agencies.morgan_philips import MORGAN_PHILIPS_HK_FUNCTIONS
from app.sources.connectors.agencies.robert_walters import (
    PAGE_SIZE_HINT,
    RobertWaltersHKConnector,
)
from app.sources.connectors.base import (
    BaseSourceConnector,
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    SourceBlockedError,
)
from app.sources.connectors.boards.jump_mingpao import (
    JumpMingPaoConnector,
    parse_jump_mingpao_listing_html,
)
from app.sources.connectors.boards.wellfound import (
    WELLFOUND_HK_CATEGORIES,
    WellfoundHKConnector,
    parse_wellfound_listing_html,
)
from app.sources.connectors.browser_runner import (
    BrowserFetchResult,
    GenericBrowserSourceRunner,
)
from app.sources.registry import get_source_spec
from app.workflows.generic_source_flows import generic_source_crawl_flow
from scripts import jobsdb_standalone_crawl as jobsdb_crawl


class TargetClosedError(Exception):
    """Test stand-in for Playwright's TargetClosedError."""


@pytest.fixture()
def issue356_session_factory():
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
        db.commit()
    finally:
        db.close()
    try:
        yield factory
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 1. GenericBrowserSourceRunner: single-tab CDP reuse & TargetClosedError
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_browser_runner_reuses_single_cdp_work_page_and_closes_only_if_other_tabs_exist(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr("app.sources.connectors.browser_runner.asyncio.sleep", _no_sleep)
    new_page_calls = 0
    goto_urls: list[str] = []

    class _FakePage:
        def __init__(self, initial_url: str, *, html_by_url: dict[str, str]) -> None:
            self.url = initial_url
            self._html_by_url = html_by_url
            self.closed = False

        def is_closed(self) -> bool:
            return self.closed

        async def wait_for_selector(self, selector: str, timeout: int = 0) -> None:
            del selector, timeout

        async def goto(self, url: str, wait_until: str = "domcontentloaded", timeout: int = 0):
            del wait_until, timeout
            goto_urls.append(url)
            self.url = url
            return SimpleNamespace(status=200)

        async def content(self) -> str:
            return self._html_by_url.get(self.url, f"<html><body>{self.url}</body></html>")

        async def close(self) -> None:
            self.closed = True

    html_map = {
        "https://www.robertwalters.com.hk/jobs.html": "<html><body><h1>Verified Tab</h1></body></html>",
        "https://www.robertwalters.com.hk/jobs.html?p=2": "<html><body><h1>Page 2</h1></body></html>",
        "https://www.robertwalters.com.hk/jobs/item-1.html": "<html><body><h1>Detail 1</h1></body></html>",
    }
    verified_tab = _FakePage(
        "https://www.robertwalters.com.hk/jobs.html",
        html_by_url=html_map,
    )
    created_work_pages: list[_FakePage] = []

    class _FakeContext:
        def __init__(self) -> None:
            self.pages = [verified_tab]

        async def new_page(self) -> _FakePage:
            nonlocal new_page_calls
            new_page_calls += 1
            work_page = _FakePage("about:blank", html_by_url=html_map)
            created_work_pages.append(work_page)
            self.pages.append(work_page)
            return work_page

    class _FakeBrowser:
        def __init__(self) -> None:
            self.contexts = [_FakeContext()]

        def is_connected(self) -> bool:
            return True

    monkeypatch.setattr(
        "app.sources.connectors.browser_runner.get_live_browser_registry",
        lambda: SimpleNamespace(get=lambda _p: SimpleNamespace(debug_port=56663, status="live")),
    )
    monkeypatch.setattr(
        "app.sources.connectors.browser_runner.resolve_manual_action_cdp_connect_host",
        lambda _h: "127.0.0.1",
    )

    runner = GenericBrowserSourceRunner(
        source_site="robert_walters",
        reuse_open_browser=True,
        browser_profile_path="/tmp/test-rw-profile",
    )
    runner._playwright = SimpleNamespace(
        chromium=SimpleNamespace(
            connect_over_cdp=lambda _url: _async_return(_FakeBrowser()),
        )
    )
    assert await runner._try_attach_live_cdp("/tmp/test-rw-profile") is True

    # URL 1 hits verified_tab fast-path (0 new_page calls)
    r1 = await runner.fetch_page("https://www.robertwalters.com.hk/jobs.html")
    assert "Verified Tab" in r1.html
    assert new_page_calls == 0

    # URL 2 creates _cdp_work_page once
    r2 = await runner.fetch_page("https://www.robertwalters.com.hk/jobs.html?p=2")
    assert "Page 2" in r2.html
    assert new_page_calls == 1
    assert len(created_work_pages) == 1
    assert created_work_pages[0].closed is False

    # URL 3 reuses the SAME _cdp_work_page in place via goto()
    r3 = await runner.fetch_page("https://www.robertwalters.com.hk/jobs/item-1.html")
    assert "Detail 1" in r3.html
    assert new_page_calls == 1
    assert goto_urls == [
        "https://www.robertwalters.com.hk/jobs.html?p=2",
        "https://www.robertwalters.com.hk/jobs/item-1.html",
    ]
    assert created_work_pages[0].closed is False

    # On close(), _cdp_work_page closes because we created it AND verified_tab still exists
    await runner.close()
    assert created_work_pages[0].closed is True
    assert verified_tab.closed is False


@pytest.mark.asyncio
async def test_browser_runner_does_not_close_sole_cdp_work_page_and_maps_target_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr("app.sources.connectors.browser_runner.asyncio.sleep", _no_sleep)

    class _SolePage:
        def __init__(self) -> None:
            self.url = "about:blank"
            self.closed = False

        async def goto(self, url: str, **_kwargs: Any) -> Any:
            self.url = url
            return SimpleNamespace(status=200)

        async def content(self) -> str:
            return "<html><body>Loaded</body></html>"

        async def close(self) -> None:
            self.closed = True

    sole_page = _SolePage()

    class _EmptyContext:
        def __init__(self) -> None:
            self.pages: list[Any] = []

        async def new_page(self) -> _SolePage:
            self.pages.append(sole_page)
            return sole_page

    runner = GenericBrowserSourceRunner(
        source_site="robert_walters",
        reuse_open_browser=True,
    )
    runner._context = _EmptyContext()
    runner._attached_over_cdp = True

    res = await runner.fetch_page("https://www.robertwalters.com.hk/jobs.html?p=2")
    assert "Loaded" in res.html
    # Only tab in browser -> close() must NOT close it
    await runner.close()
    assert sole_page.closed is False

    # TargetClosedError during CDP navigation raises SourceBlockedError(classification="waf_challenge")
    class _ClosedPage:
        url = "about:blank"

        async def goto(self, _url: str, **_kwargs: Any) -> Any:
            raise TargetClosedError("Target page, context or browser has been closed")

    runner2 = GenericBrowserSourceRunner(
        source_site="wellfound",
        reuse_open_browser=True,
    )
    runner2._context = SimpleNamespace(
        pages=[],
        new_page=lambda: _async_return(_ClosedPage()),
    )
    runner2._attached_over_cdp = True
    with pytest.raises(SourceBlockedError) as exc_info:
        await runner2.fetch_page("https://wellfound.com/location/hong-kong")
    assert exc_info.value.classification == "content_anomaly"
    assert exc_info.value.evidence["reason"] == "browser_target_closed"
    assert "reopen" in str(exc_info.value).lower() or "verification browser" in str(exc_info.value).lower()


async def _async_return(value: Any) -> Any:
    return value


# ---------------------------------------------------------------------------
# 2. generic_source_flows: closed-window Resume, 404/410 resilience, deduped staging
# ---------------------------------------------------------------------------


def test_generic_flow_closed_verification_browser_on_resume_stays_manual_action(
    issue356_session_factory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = issue356_session_factory()
    cj_listing = CrawlJob(
        id=cast(Any, uuid4()),
        source_site="robert_walters",
        request_payload={"crawl_phase": "listing"},
        status="manual_action_required",
        trigger_type="manual",
    )
    cj_detail = CrawlJob(
        id=cast(Any, uuid4()),
        source_site="robert_walters",
        request_payload={"crawl_phase": "detail"},
        status="manual_action_required",
        trigger_type="manual",
    )
    db.add_all([cj_listing, cj_detail])
    db.flush()
    db.add(
        CrawlJobListing(
            id=cast(Any, uuid4()),
            crawl_job_id=cj_detail.id,
            source_site="robert_walters",
            source_job_id="RW-999",
            source_url="https://www.robertwalters.com.hk/jobs/rw-999.html",
            source_classification_id="robert_walters:technology",
            detail_status="manual_action_required",
            listing_payload={
                "source_job_id": "RW-999",
                "source_url": "https://www.robertwalters.com.hk/jobs/rw-999.html",
                "title": "Engineer",
            },
        )
    )
    db.commit()
    cj_listing_id = str(cj_listing.id)
    cj_detail_id = str(cj_detail.id)
    db.close()

    class _DeadCdpRunner:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> _DeadCdpRunner:
            raise SourceBlockedError(
                "No reusable verified browser session",
                source_site="robert_walters",
                classification="waf_challenge",
            )

        async def close(self) -> None:
            return None

    monkeypatch.setattr(
        "app.workflows.generic_source_flows.GenericBrowserSourceRunner",
        _DeadCdpRunner,
    )

    import asyncio

    with pytest.raises(ManualActionRequiredError) as listing_exc:
        asyncio.run(
            generic_source_crawl_flow.fn(
                source_site="robert_walters",
                crawl_phase="listing",
                query_targets=[{"native_id": "technology", "classification_id": "robert_walters:technology"}],
                max_pages=1,
                crawl_job_id=cj_listing_id,
                session_factory=issue356_session_factory,
                resume_context={"resume_strategy": "reuse_open_browser", "target_index": 0, "page": 1},
                enable_pacing=False,
            )
        )
    assert listing_exc.value.classification == "waf_challenge"

    with pytest.raises(ManualActionRequiredError) as detail_exc:
        asyncio.run(
            generic_source_crawl_flow.fn(
                source_site="robert_walters",
                crawl_phase="detail",
                crawl_job_id=cj_detail_id,
                session_factory=issue356_session_factory,
                resume_context={"resume_strategy": "reuse_open_browser"},
                sync_meilisearch=False,
                enable_pacing=False,
            )
        )
    assert detail_exc.value.classification == "waf_challenge"
    with issue356_session_factory() as db:
        row = db.query(CrawlJobListing).filter_by(source_job_id="RW-999").one()
        assert row.detail_status == "manual_action_required"
        assert row.detail_attempts == 0
        assert row.detail_completed_at is None
        assert row.detail_error_message is None


def test_generic_flow_404_410_resilience_and_deduped_listings_staged(
    issue356_session_factory,
) -> None:
    class _TestHttpConnector(BaseSourceConnector):
        source_site = "morgan_philips"

        def categories(self) -> tuple[ConnectorCategory, ...]:
            return ()

        async def fetch_listing_page(
            self,
            client: httpx.AsyncClient,
            target: Mapping[str, Any],
            page: int,
            *,
            browser_runner: Any = None,
        ) -> ListingPageResult:
            del client, browser_runner
            native_id = target.get("native_id")
            if native_id == "dead_cat":
                req = httpx.Request("GET", "https://jobs2.morganphilips.com/en-hk/?jf=dead")
                resp = httpx.Response(410, request=req)
                raise httpx.HTTPStatusError("410 Gone", request=req, response=resp)
            # Return duplicate JOB-1 across pages 1 and 2 to test listings_staged dedup
            if page == 1:
                return ListingPageResult(
                    cards=[
                        ListingCard(
                            source_job_id="JOB-1",
                            source_url="https://jobs2.morganphilips.com/en-hk/job-1/",
                            title="Role 1",
                        ),
                        ListingCard(
                            source_job_id="JOB-2",
                            source_url="https://jobs2.morganphilips.com/en-hk/job-2/",
                            title="Role 2",
                        ),
                    ],
                    has_more=True,
                    next_page=2,
                )
            return ListingPageResult(
                cards=[
                    ListingCard(
                        source_job_id="JOB-1",
                        source_url="https://jobs2.morganphilips.com/en-hk/job-1/",
                        title="Role 1",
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
            if card["source_job_id"] == "JOB-2":
                req = httpx.Request("GET", card["source_url"])
                resp = httpx.Response(404, request=req)
                raise httpx.HTTPStatusError("404 Not Found", request=req, response=resp)
            return JobDetailData(
                source_job_id=card["source_job_id"],
                source_url=card["source_url"],
                title=card["title"],
                company_name="Morgan Philips",
                description="Full role description for testing detail persistence.",
            )

    db = issue356_session_factory()
    cj = CrawlJob(
        id=cast(Any, uuid4()),
        source_site="morgan_philips",
        request_payload={"crawl_phase": "listing"},
        status="running",
        trigger_type="manual",
    )
    db.add(cj)
    db.commit()
    cj_id = str(cj.id)
    db.close()

    import asyncio

    connector = _TestHttpConnector()
    listing_res = asyncio.run(
        generic_source_crawl_flow.fn(
            source_site="morgan_philips",
            crawl_phase="listing",
            query_targets=[
                {"native_id": "dead_cat", "classification_id": "morgan_philips:dead_cat"},
                {"native_id": "live_cat", "classification_id": "morgan_philips:live_cat"},
            ],
            max_pages=2,
            crawl_job_id=cj_id,
            session_factory=issue356_session_factory,
            connector=connector,
            enable_pacing=False,
        )
    )
    assert listing_res["status"] == "completed"
    assert listing_res["unavailable_targets"] == 1
    from app.workflows.crawl_flows import _build_generic_source_metrics

    metrics = _build_generic_source_metrics(listing_res)
    assert metrics["unavailable_targets"] == 1
    assert metrics["listing_pages_requested"] == 3
    # 3 cards seen across pages 1 & 2, but only 2 unique source_job_ids staged!
    assert listing_res["cards_seen"] == 3
    assert listing_res["listings_staged"] == 2

    detail_res = asyncio.run(
        generic_source_crawl_flow.fn(
            source_site="morgan_philips",
            crawl_phase="detail",
            crawl_job_id=cj_id,
            session_factory=issue356_session_factory,
            connector=connector,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    )
    assert detail_res["jobs_created"] == 1
    assert detail_res["jobs_failed"] == 0

    db = issue356_session_factory()
    try:
        rows = db.query(CrawlJobListing).all()
        by_job_id = {r.source_job_id: r.detail_status for r in rows}
        assert by_job_id["JOB-1"] == "completed"
        assert by_job_id["JOB-2"] == "terminal_unavailable"
    finally:
        db.close()


# ---------------------------------------------------------------------------
# 3. jobsdb_standalone_crawl & category_scraper closed-window / category transition
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_jobsdb_detail_target_closed_reverts_item_and_raises_manual_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, Any]] = []

    class _FakeRuntime:
        def load_detail_targets(self, **_kwargs: Any) -> Any:
            return SimpleNamespace(
                selected_rows=2,
                skipped_existing_rows=0,
                target_rows=2,
                targets=[
                    {"listing_id": "lid-1", "source_job_id": "1001", "source_url": "https://sg.jobstreet.com/job/1001"},
                    {"listing_id": "lid-2", "source_job_id": "1002", "source_url": "https://sg.jobstreet.com/job/1002"},
                ],
            )

        def mark_detail_running(self, *, listing_ids: Any, **_kwargs: Any) -> None:
            events.append(("running", tuple(listing_ids)))

        def revert_detail_running_to_pending(self, *, listing_ids: Any, **_kwargs: Any) -> None:
            events.append(("reverted", tuple(listing_ids)))

        def mark_detail_failed(self, *, listing_ids: Any, **_kwargs: Any) -> None:
            events.append(("failed", tuple(listing_ids)))

        def write_progress_event(self, **_kwargs: Any) -> None:
            return None

    class _ClosedDetailScraper:
        async def fetch_job_detail(self, _job_id: str) -> Any:
            raise TargetClosedError("Target page, context or browser has been closed")

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _fake_ctx(*_args: Any, **_kwargs: Any):
        yield _ClosedDetailScraper()

    monkeypatch.setattr(jobsdb_crawl, "_detail_scraper_context", _fake_ctx)

    args = SimpleNamespace(
        source_site="jobstreet_sg",
        crawl_job_id="cj-closed-1",
        crawl_mode="headed",
        crawl_phase="detail",
        source_listing_crawl_job_id="",
        detail_limit=10,
        detail_statuses=["pending"],
        skip_existing=True,
        is_resume=True,
        resume_strategy=RESUME_STRATEGY_REUSE_OPEN_BROWSER,
        detail_concurrency=1,
        detail_pacing=None,
        manual_action_browser_channel="chrome",
        manual_action_browser_profile_path="/tmp/jobstreet-sg-browser-profile",
        category_ids=[],
        cancellation_token=SimpleNamespace(raise_if_cancelled=lambda: None),
    )

    with pytest.raises(ManualActionRequiredError) as exc_info:
        await jobsdb_crawl.run_detail_phase(args, _FakeRuntime())  # type: ignore[arg-type]

    assert exc_info.value.stage == "browser_session"
    assert exc_info.value.action_type == "human_verification"
    assert ("reverted", ("lid-1",)) in events
    assert not any(kind == "failed" for kind, _ in events)
    # Stopped immediately after lid-1; never tried lid-2
    assert not any(ids == ("lid-2",) for _, ids in events)


@pytest.mark.asyncio
async def test_category_scraper_browser_empty_cards_with_total_count_raises_manual_action() -> None:
    class _EmptyBrowserClient:
        async def __aenter__(self) -> _EmptyBrowserClient:
            return self

        async def __aexit__(self, *_args: Any) -> None:
            return None

        async def fetch_category_page(self, **_kwargs: Any) -> dict[str, Any]:
            return {"totalCount": 50, "data": [], "hasNextPage": False}

    scraper = CategoryListScraper(
        source_site="jobstreet_sg",
        resume_strategy=RESUME_STRATEGY_REUSE_OPEN_BROWSER,
        cdp_client_factory=lambda **_kwargs: _EmptyBrowserClient(),
    )

    with pytest.raises(ManualActionRequiredError) as exc_info:
        await scraper.scrape_category(6281, max_pages=3)

    assert exc_info.value.source_site == "jobstreet_sg"
    assert exc_info.value.resume_context["classification_id"] == 6281
    assert exc_info.value.resume_context["page"] == 1


# ---------------------------------------------------------------------------
# 4. Pagination & registry fixes: robert_walters, wellfound, jump_mingpao, ambition_hk, morgan_philips
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_robert_walters_p_param_active_guard_and_click_fallback() -> None:
    connector = RobertWaltersHKConnector()
    assert PAGE_SIZE_HINT == 10
    assert connector.build_listing_url("/jobs.html?q=&specialization=tech-transformation", 2) == (
        "https://www.robertwalters.com.hk/jobs.html?q=&specialization=tech-transformation&p=2"
    )

    stalled_p1_html = """<!doctype html><html><body>
      <div class="search-result">
        <div class="search-result-title"><h3><a href="/jobs/1923924-eng.html">Eng</a></h3></div>
      </div>
      <ul class="searchResults-pagination-list">
        <li class="searchResults-pagination-item is-active">1</li>
        <li class="searchResults-pagination-item">2</li>
      </ul>
    </body></html>"""
    p2_clicked_html = """<!doctype html><html><body>
      <div class="search-result">
        <div class="search-result-title"><h3><a href="/jobs/2222222-staff.html">Staff Eng</a></h3></div>
      </div>
      <ul class="searchResults-pagination-list">
        <li class="searchResults-pagination-item">1</li>
        <li class="searchResults-pagination-item is-active">2</li>
        <li class="searchResults-pagination-item">3</li>
      </ul>
    </body></html>"""

    # Direct parse of repeated page 1 HTML at page=2 must stop (has_more=False)
    stalled_parsed = connector.parse_listing_html(
        stalled_p1_html,
        classification_native_id="technology",
        classification_label="Technology & Transformation",
        page=2,
    )
    assert stalled_parsed.has_more is False

    # Browser click fallback advances when direct ?p=2 returns active=1
    class _ClickFallbackBrowser:
        def __init__(self) -> None:
            self.clicked_pages: list[int] = []

        async def fetch_page(self, url: str, **_kwargs: Any) -> BrowserFetchResult:
            return BrowserFetchResult(html=stalled_p1_html, final_url=url, status_code=200)

        async def click_pagination_item(self, *, target_page: int, **_kwargs: Any) -> BrowserFetchResult:
            self.clicked_pages.append(target_page)
            return BrowserFetchResult(
                html=p2_clicked_html,
                final_url="https://www.robertwalters.com.hk/jobs.html?p=2",
                status_code=200,
            )

    browser = _ClickFallbackBrowser()
    async with httpx.AsyncClient() as client:
        res = await connector.fetch_listing_page(
            client,
            {"native_id": "technology"},
            page=2,
            browser_runner=browser,  # type: ignore[arg-type]
        )
    assert browser.clicked_pages == [2]
    assert res.cards[0].source_job_id == "2222222"
    assert res.has_more is True
    assert res.next_page == 3


def test_wellfound_seo_landing_pagination_and_303_redirect_guards() -> None:
    assert "devops" not in {cat_id for cat_id, _, _ in WELLFOUND_HK_CATEGORIES}

    # Build 16 cards with pageCount=1 in ROOT_QUERY["talent"]["seoLandingPageJobSearchResults(...)"]
    apollo_data: dict[str, Any] = {
        "ROOT_QUERY": {
            "talent": {
                'seoLandingPageJobSearchResults({"location":"hong-kong"})': {
                    "pageCount": 1,
                    "perPage": 20,
                    "totalJobCount": 16,
                    "totalStartupCount": 10,
                }
            }
        }
    }
    for i in range(16):
        jid = str(5000000 + i)
        apollo_data[f"JobListingSearchResult:{jid}"] = {
            "id": jid,
            "title": f"Role {i}",
            "slug": f"role-{i}",
            "locationNames": ["Hong Kong"],
        }
    html = (
        f'<html><body><script id="__NEXT_DATA__" type="application/json">'
        f'{json.dumps({"props": {"pageProps": {"page": 1, "apolloState": {"data": apollo_data}}}})}'
        f"</script></body></html>"
    )

    p1 = parse_wellfound_listing_html(
        html,
        page=1,
        requested_url="https://wellfound.com/role/l/software-engineer/hong-kong",
        final_url="https://wellfound.com/role/l/software-engineer/hong-kong",
    )
    assert len(p1.cards) == 16
    assert p1.total_count == 16
    assert p1.has_more is False
    assert p1.next_page is None

    # 303 redirect from role URL to /location/hong-kong returns empty + has_more=False
    redirected_role = parse_wellfound_listing_html(
        html,
        page=1,
        requested_url="https://wellfound.com/role/l/devops/hong-kong",
        final_url="https://wellfound.com/location/hong-kong",
    )
    assert redirected_role.cards == []
    assert redirected_role.has_more is False

    # 303 redirect on page=2 back to page=1 URL (no ?page=2) returns empty + has_more=False
    redirected_page = parse_wellfound_listing_html(
        html,
        page=2,
        requested_url="https://wellfound.com/location/hong-kong?page=2",
        final_url="https://wellfound.com/location/hong-kong",
    )
    assert redirected_page.cards == []
    assert redirected_page.has_more is False

    import asyncio

    class _RedirectWellfoundBrowser:
        async def fetch_page(self, _url: str, **_kwargs: Any) -> BrowserFetchResult:
            return BrowserFetchResult(
                html=html,
                final_url="https://wellfound.com/location/hong-kong",
                status_code=200,
            )

    connector = WellfoundHKConnector()

    async def _fetch_redirected() -> ListingPageResult:
        async with httpx.AsyncClient() as client:
            return await connector.fetch_listing_page(
                client,
                {"native_id": "software_engineer"},
                page=1,
                browser_runner=_RedirectWellfoundBrowser(),
            )

    fetched = asyncio.run(_fetch_redirected())
    assert fetched.cards == []
    assert fetched.has_more is False


@pytest.mark.asyncio
async def test_jump_mingpao_path_pagination_and_repeated_page1_guard() -> None:
    connector = JumpMingPaoConnector()
    assert connector._build_listing_url({"native_id": "it_engineering"}, 1) == (
        "https://jump.mingpao.com/job/search/Jobs?Keyword=IT"
    )
    assert connector._build_listing_url({"native_id": "it_engineering"}, 2) == (
        "https://jump.mingpao.com/job/search/Jobs/2?Keyword=IT"
    )

    p1_html = """<!doctype html><html><body>
      <div class="job-item"><a href="/job/detail/Jobs/2/IT26001/dev">Python Dev</a></div>
      <ul class="pagination">
        <li class="active"><span>1</span></li>
        <li><a href="/job/search/Jobs/2?Keyword=IT">2</a></li>
      </ul>
      <a class="next" href="/job/search/Jobs/2?Keyword=IT">Next</a>
    </body></html>"""

    # Page 2 parse of page 1 HTML with active=1 sets has_more=False
    parsed_stalled = parse_jump_mingpao_listing_html(p1_html, page=2)
    assert parsed_stalled.has_more is False

    # Even without .active indicator, repeated first card on page 2 stops pagination
    no_active_html = """<!doctype html><html><body>
      <div class="job-item"><a href="/job/detail/Jobs/2/IT26001/dev">Python Dev</a></div>
      <a class="next" href="/job/search/Jobs/2">Next</a>
    </body></html>"""

    class _StalledJumpBrowser:
        async def fetch_page(self, url: str, **_kwargs: Any) -> BrowserFetchResult:
            return BrowserFetchResult(html=no_active_html, final_url=url, status_code=200)

    async with httpx.AsyncClient() as client:
        res1 = await connector.fetch_listing_page(
            client,
            {"native_id": "it_engineering"},
            page=1,
            browser_runner=_StalledJumpBrowser(),
        )
        assert res1.has_more is True
        with pytest.raises(ValueError, match="repeated"):
            await connector.fetch_listing_page(
                client, {"native_id": "it_engineering"}, page=2,
                browser_runner=_StalledJumpBrowser(),
            )


@pytest.mark.asyncio
async def test_ambition_browser_transport_and_morgan_philips_pruned_category() -> None:
    spec = get_source_spec("ambition_hk")
    assert spec is not None
    assert spec.transport == "browser"
    assert spec.is_browser_backed is True

    assert "telecommunications-8802" not in {slug for slug, _ in MORGAN_PHILIPS_HK_FUNCTIONS}

    aws_waf_html = (
        "<!DOCTYPE html><html><head><title></title>"
        '<script src="https://token.awswaf.com/challenge.js"></script></head>'
        '<body><div id="challenge-container"></div></body></html>'
    )

    class _AmbitionBrowserRunner:
        def __init__(self) -> None:
            self.urls: list[str] = []

        async def fetch_page(self, url: str, **_kwargs: Any) -> BrowserFetchResult:
            self.urls.append(url)
            return BrowserFetchResult(html=aws_waf_html, final_url=url, status_code=202)

    connector = AmbitionHKConnector()
    runner = _AmbitionBrowserRunner()
    async with httpx.AsyncClient() as client:
        with pytest.raises(SourceBlockedError) as exc_info:
            await connector.fetch_listing_page(
                client,
                {"native_id": "ambtech"},
                page=1,
                browser_runner=runner,
            )
    assert runner.urls == ["https://www.ambition.com.hk/jobs/ambtech"]
    assert exc_info.value.classification == "waf_challenge"
    assert exc_info.value.http_status == 202
