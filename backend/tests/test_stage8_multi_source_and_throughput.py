from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import app.workflows.linkedin_flows as linkedin_flows
import scripts.jobsdb_standalone_crawl as jobsdb_crawl
from app.api.settings import router as settings_router
from app.database import get_db
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
from app.models.crawl_job import CrawlJob
from app.models.scraper_pacing_settings import ScraperPacingSettings
from app.scraper.browser_lightweight import (
    LIGHTWEIGHT_BLOCKED_RESOURCE_TYPES,
    install_async_lightweight_routes,
    install_sync_lightweight_routes,
    should_enable_lightweight_page_mode,
)
from app.scraper.browser_worker_budget import (
    GlobalBrowserWorkerBudgetCoordinator,
    should_consume_browser_budget,
)
from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper
from app.scraper.isolated_worker_pool import (
    IsolatedWorkerPoolCoordinator,
    WorkerPoolStopped,
)
from app.scraper.jobsdb_browser_detail_scraper import JobsDBBrowserDetailScraper
from app.scraper.manual_action import (
    ManualActionRequiredError,
    RESUME_STRATEGY_FRESH_PROFILE,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
)
from app.search.meilisearch_service import (
    BatchedMeilisearchSyncBuffer,
    _POST_COMMIT_JOB_IDS_KEY,
    schedule_post_commit_job_sync,
    suppress_post_commit_meilisearch_sync,
)
from app.services.crawl_cancellation_token import CrawlCancellationRequested
from app.services.crawl_job_runtime import CrawlJobRuntime
from app.services.offertoday_detail_pipeline import OfferTodayDetailPipeline
from app.services.scraper_pacing_settings_service import (
    BALANCED_DETAIL_CONCURRENCY_BY_SOURCE,
    BALANCED_LISTING_CONCURRENCY_BY_SOURCE,
    BALANCED_PACING_BY_SOURCE,
    DEFAULT_GLOBAL_BROWSER_WORKER_BUDGET,
    ScraperPacingSettingsService,
)


@pytest.fixture
def stage8_db_factory():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    AppRuntimeSettings.__table__.create(engine)
    ScraperPacingSettings.__table__.create(engine)
    BrowserWorkerSlotLease.__table__.create(engine)
    CrawlJob.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    try:
        yield factory
    finally:
        engine.dispose()


@pytest.fixture
def settings_client(stage8_db_factory, monkeypatch):
    synced_limits: list[int] = []

    def fake_sync_gcl(limit: int) -> bool:
        synced_limits.append(int(limit))
        return True

    monkeypatch.setattr(
        "app.workflows.prefect_runtime.get_prefect_orchestrator",
        lambda: SimpleNamespace(sync_browser_worker_concurrency_limit=fake_sync_gcl),
    )

    app = FastAPI()
    app.include_router(settings_router)

    def _override_get_db():
        db = stage8_db_factory()
        try:
            yield db
        finally:
            db.close()

    app.dependency_overrides[get_db] = _override_get_db
    client = TestClient(app)
    cast(Any, client).synced_limits = synced_limits
    return client


# ---------------------------------------------------------------------------
# Track C: Elastic Global Browser Worker Budget
# ---------------------------------------------------------------------------


def test_global_browser_budget_elastic_4_plus_4_with_pause_release_and_linkedin_bypass(
    stage8_db_factory,
) -> None:
    """Budget=6: Source A (4) + Source B (4) -> 4+2 active & 2 queued; A pauses -> B's 2 acquire."""
    db = stage8_db_factory()
    try:
        ScraperPacingSettingsService(db).set_global_browser_worker_budget(6)
        db.commit()
    finally:
        db.close()

    budget_coord = GlobalBrowserWorkerBudgetCoordinator(
        session_factory=stage8_db_factory,
        lease_ttl_seconds=60.0,
        heartbeat_interval_seconds=10.0,
        poll_interval_seconds=0.02,
    )

    async def _run() -> None:
        source_a_entered = asyncio.Event()
        source_a_pause = asyncio.Event()
        source_b_first_two_entered = asyncio.Event()
        source_b_all_four_entered = asyncio.Event()
        source_b_done = asyncio.Event()

        active_now = 0
        peak_active = 0
        a_active = 0
        b_entered_count = 0

        async def _worker_a(idx: int) -> None:
            nonlocal active_now, peak_active, a_active
            try:
                async with budget_coord.acquire_slot(
                    source_site="jobsdb",
                    crawl_job_id="run-source-a",
                    worker_index=idx,
                ):
                    active_now += 1
                    peak_active = max(peak_active, active_now)
                    a_active += 1
                    if a_active == 4:
                        source_a_entered.set()
                    try:
                        await source_a_pause.wait()
                        raise ManualActionRequiredError(
                            source_site="jobsdb",
                            stage="detail",
                            message="Paused for verification",
                            blocked_url="https://hk.jobsdb.com/job/1",
                        )
                    finally:
                        active_now -= 1
            except ManualActionRequiredError:
                return

        async def _worker_b(idx: int) -> None:
            nonlocal active_now, peak_active, b_entered_count
            await source_a_entered.wait()
            async with budget_coord.acquire_slot(
                source_site="ctgoodjobs",
                crawl_job_id="run-source-b",
                worker_index=idx,
            ):
                active_now += 1
                peak_active = max(peak_active, active_now)
                b_entered_count += 1
                if b_entered_count == 2:
                    source_b_first_two_entered.set()
                if b_entered_count == 4:
                    source_b_all_four_entered.set()
                try:
                    await source_b_done.wait()
                finally:
                    active_now -= 1

        tasks_a = [asyncio.create_task(_worker_a(i)) for i in range(1, 5)]
        tasks_b = [asyncio.create_task(_worker_b(i)) for i in range(1, 5)]

        await asyncio.wait_for(source_a_entered.wait(), timeout=2.0)
        await asyncio.wait_for(source_b_first_two_entered.wait(), timeout=2.0)

        # Wait briefly for the remaining 2 Source B workers to register as queued
        for _ in range(30):
            snap = budget_coord.snapshot_sync()
            if snap["active_browser_workers"] == 6 and snap["queued_browser_workers"] == 2:
                break
            await asyncio.sleep(0.02)

        snap_full = budget_coord.snapshot_sync()
        assert snap_full == {
            "global_browser_worker_budget": 6,
            "active_browser_workers": 6,
            "queued_browser_workers": 2,
        }
        assert peak_active == 6
        assert not source_b_all_four_entered.is_set()

        # HTTP-only LinkedIn bypasses budget even while 6/6 slots are active
        assert should_consume_browser_budget("linkedin") is False
        assert should_consume_browser_budget("jobsdb") is True
        async with budget_coord.acquire_slot(
            source_site="linkedin",
            crawl_job_id="run-linkedin",
            worker_index=1,
        ) as lease_id:
            assert lease_id is None
        assert budget_coord.snapshot_sync()["active_browser_workers"] == 6

        # Source A pauses on manual_action_required -> releases all 4 slots immediately
        source_a_pause.set()
        await asyncio.gather(*tasks_a)

        # Source B's 2 queued workers immediately acquire slots
        await asyncio.wait_for(source_b_all_four_entered.wait(), timeout=2.0)
        snap_after_pause = budget_coord.snapshot_sync()
        assert snap_after_pause["active_browser_workers"] == 4
        assert snap_after_pause["queued_browser_workers"] == 0
        assert peak_active <= 6

        # Release Source B workers -> 0 leases left
        source_b_done.set()
        await asyncio.gather(*tasks_b)
        snap_final = budget_coord.snapshot_sync()
        assert snap_final["active_browser_workers"] == 0
        assert snap_final["queued_browser_workers"] == 0

    asyncio.run(_run())


def test_global_browser_budget_cancellation_stop_all_reaping_and_live_resize(
    stage8_db_factory,
) -> None:
    """Queued workers abort cleanly on Cancel/Stop-All, stale leases reap, live resize unblocks."""
    now_ref = [datetime(2026, 12, 5, 12, 0, 0)]

    def fake_clock() -> datetime:
        return now_ref[0]

    db = stage8_db_factory()
    try:
        ScraperPacingSettingsService(db).set_global_browser_worker_budget(1)
        # Seed a crashed stale lease that already expired
        db.add(
            BrowserWorkerSlotLease(
                lease_id="stale-crashed-lease",
                crawl_job_id="dead-run",
                source_site="offertoday",
                worker_index=1,
                status="active",
                acquired_at=now_ref[0] - timedelta(minutes=10),
                heartbeat_at=now_ref[0] - timedelta(minutes=10),
                expires_at=now_ref[0] - timedelta(seconds=1),
            )
        )
        db.commit()
    finally:
        db.close()

    budget_coord = GlobalBrowserWorkerBudgetCoordinator(
        session_factory=stage8_db_factory,
        lease_ttl_seconds=60.0,
        heartbeat_interval_seconds=10.0,
        poll_interval_seconds=0.02,
        clock=fake_clock,
    )

    class _FlagCancelToken:
        def __init__(self) -> None:
            self.cancelled = False

        def raise_if_cancelled(self) -> None:
            if self.cancelled:
                raise CrawlCancellationRequested()

    async def _run() -> None:
        # Stale expired lease is reaped so holder acquires slot 1/1 cleanly
        holder_entered = asyncio.Event()
        holder_release = asyncio.Event()

        async def _holder() -> None:
            async with budget_coord.acquire_slot(
                source_site="jobsdb",
                crawl_job_id="holder-run",
                worker_index=1,
            ):
                holder_entered.set()
                await holder_release.wait()

        holder_task = asyncio.create_task(_holder())
        await asyncio.wait_for(holder_entered.wait(), timeout=1.0)

        # 1. Queued worker aborted via CrawlCancellationToken leaves 0 leaked leases
        cancel_token = _FlagCancelToken()

        async def _cancelled_waiter() -> None:
            async with budget_coord.acquire_slot(
                source_site="ctgoodjobs",
                crawl_job_id="cancel-run",
                worker_index=1,
                cancellation_token=cancel_token,
            ):
                pass

        cancel_task = asyncio.create_task(_cancelled_waiter())
        for _ in range(30):
            if budget_coord.snapshot_sync()["queued_browser_workers"] == 1:
                break
            await asyncio.sleep(0.02)
        assert budget_coord.snapshot_sync()["queued_browser_workers"] == 1
        cancel_token.cancelled = True
        with pytest.raises(CrawlCancellationRequested):
            await asyncio.wait_for(cancel_task, timeout=1.0)
        assert budget_coord.snapshot_sync()["queued_browser_workers"] == 0

        # 2. Queued worker aborted via Stop-All coordinator leaves 0 leaked leases
        pool_coord = IsolatedWorkerPoolCoordinator()

        async def _stopped_waiter() -> None:
            async with budget_coord.acquire_slot(
                source_site="offertoday",
                crawl_job_id="stop-run",
                worker_index=2,
                coordinator=pool_coord,
            ):
                pass

        stop_task = asyncio.create_task(_stopped_waiter())
        for _ in range(30):
            if budget_coord.snapshot_sync()["queued_browser_workers"] == 1:
                break
            await asyncio.sleep(0.02)
        pool_coord.stop_event.set()
        with pytest.raises(WorkerPoolStopped):
            await asyncio.wait_for(stop_task, timeout=1.0)
        assert budget_coord.snapshot_sync()["queued_browser_workers"] == 0

        # 3. Live budget resize (1 -> 2) unblocks a queued worker immediately
        resized_acquired = asyncio.Event()
        resized_release = asyncio.Event()

        async def _resized_waiter() -> None:
            async with budget_coord.acquire_slot(
                source_site="jobstreet_sg",
                crawl_job_id="resize-run",
                worker_index=1,
            ):
                resized_acquired.set()
                await resized_release.wait()

        resize_task = asyncio.create_task(_resized_waiter())
        for _ in range(30):
            if budget_coord.snapshot_sync()["queued_browser_workers"] == 1:
                break
            await asyncio.sleep(0.02)
        assert not resized_acquired.is_set()

        resize_db = stage8_db_factory()
        try:
            ScraperPacingSettingsService(resize_db).set_global_browser_worker_budget(2)
            resize_db.commit()
        finally:
            resize_db.close()

        await asyncio.wait_for(resized_acquired.wait(), timeout=1.0)
        assert budget_coord.snapshot_sync() == {
            "global_browser_worker_budget": 2,
            "active_browser_workers": 2,
            "queued_browser_workers": 0,
        }

        holder_release.set()
        resized_release.set()
        await asyncio.gather(holder_task, resize_task)
        assert budget_coord.snapshot_sync()["active_browser_workers"] == 0
        assert budget_coord.snapshot_sync()["queued_browser_workers"] == 0

    asyncio.run(_run())


def test_reuse_open_browser_still_consumes_global_browser_budget(
    stage8_db_factory,
    monkeypatch,
) -> None:
    """reuse_open_browser workers must still acquire 1 browser budget slot."""
    budget_coord = GlobalBrowserWorkerBudgetCoordinator(
        session_factory=stage8_db_factory,
        poll_interval_seconds=0.02,
    )
    monkeypatch.setattr(
        jobsdb_crawl,
        "get_browser_worker_budget_coordinator",
        lambda: budget_coord,
    )

    observed_active_inside: list[int] = []

    class _FakeBrowserScraper:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        async def __aenter__(self):
            observed_active_inside.append(
                budget_coord.snapshot_sync()["active_browser_workers"]
            )
            return self

        async def __aexit__(self, *_args):
            return False

    monkeypatch.setattr(
        jobsdb_crawl,
        "JobsDBBrowserDetailScraper",
        _FakeBrowserScraper,
    )

    args = SimpleNamespace(
        source_site="jobsdb",
        crawl_job_id="reuse-budget-run",
        crawl_mode="headed",
        is_resume=True,
        resume_strategy=RESUME_STRATEGY_REUSE_OPEN_BROWSER,
        manual_action_browser_channel="chrome",
        manual_action_browser_profile_path="/tmp/profile-reuse",
        detail_runtime_plan=None,
        source_listing_crawl_job_id="",
        category_ids=[],
        detail_limit=10,
        detail_statuses=["pending"],
        skip_existing=True,
        detail_pacing=None,
        detail_concurrency=1,
        lightweight_page_mode=True,
        cancellation_token=None,
    )

    async def _run() -> None:
        async with jobsdb_crawl._detail_scraper_context(args, worker_index=1):
            assert budget_coord.snapshot_sync()["active_browser_workers"] == 1
        assert budget_coord.snapshot_sync()["active_browser_workers"] == 0

    asyncio.run(_run())
    assert observed_active_inside == [1]


# ---------------------------------------------------------------------------
# Track B1: Smart Readiness Polling (no fixed 3000ms sleeps)
# ---------------------------------------------------------------------------


def test_jobsdb_smart_readiness_polling_exits_early_and_caps_timeout() -> None:
    scraper = JobsDBBrowserDetailScraper(source_site="jobsdb")

    class _FakeSyncPage:
        def __init__(self, responses: list[bool]) -> None:
            self._responses = list(responses)
            self.eval_calls = 0
            self.waited_ms: list[int] = []

        def evaluate(self, _script: str) -> bool:
            self.eval_calls += 1
            if self._responses:
                return self._responses.pop(0)
            return False

        def wait_for_timeout(self, ms: int) -> None:
            self.waited_ms.append(int(ms))

    # Ready on second poll (only 100ms instead of fixed 3000ms)
    fast_page = _FakeSyncPage([False, True])
    scraper._sync_page = cast(Any, fast_page)
    scraper._wait_until_detail_ready_or_timeout(timeout_ms=3000, poll_interval_ms=100)
    assert fast_page.eval_calls == 2
    assert fast_page.waited_ms == [100]

    # Never ready -> caps cleanly at timeout_ms
    slow_page = _FakeSyncPage([])
    scraper._sync_page = cast(Any, slow_page)
    scraper._wait_until_detail_ready_or_timeout(timeout_ms=300, poll_interval_ms=100)
    assert slow_page.eval_calls == 3
    assert slow_page.waited_ms == [100, 100, 100]


def test_ctgoodjobs_smart_readiness_polling_exits_early() -> None:
    scraper = CTGoodJobsBrowserPageScraper()

    class _FakeSyncPage:
        def __init__(self, responses: list[bool]) -> None:
            self._responses = list(responses)
            self.eval_calls = 0
            self.waited_ms: list[int] = []

        def evaluate(self, _script: str) -> bool:
            self.eval_calls += 1
            if self._responses:
                return self._responses.pop(0)
            return False

        def wait_for_timeout(self, ms: int) -> None:
            self.waited_ms.append(int(ms))

    page = _FakeSyncPage([False, True])
    scraper._sync_page = cast(Any, page)
    scraper._wait_until_page_ready_or_timeout(timeout_ms=3000, poll_interval_ms=100)
    assert page.eval_calls == 2
    assert page.waited_ms == [100]


# ---------------------------------------------------------------------------
# Track B2: Headless-Only Lightweight Page Mode
# ---------------------------------------------------------------------------


def test_lightweight_page_mode_gating_and_route_blocking() -> None:
    # Only active in headless fresh-profile mode
    assert (
        should_enable_lightweight_page_mode(
            lightweight_page_mode=True,
            crawl_mode="headless",
            resume_strategy=RESUME_STRATEGY_FRESH_PROFILE,
        )
        is True
    )
    assert (
        should_enable_lightweight_page_mode(
            lightweight_page_mode=False,
            crawl_mode="headless",
            resume_strategy=RESUME_STRATEGY_FRESH_PROFILE,
        )
        is False
    )
    assert (
        should_enable_lightweight_page_mode(
            lightweight_page_mode=True,
            crawl_mode="headed",
            resume_strategy=RESUME_STRATEGY_FRESH_PROFILE,
        )
        is False
    )
    assert (
        should_enable_lightweight_page_mode(
            lightweight_page_mode=True,
            crawl_mode="headless",
            resume_strategy=RESUME_STRATEGY_REUSE_OPEN_BROWSER,
        )
        is False
    )

    # Sync Playwright route handler blocks image/media/font, allows script/xhr/fetch/document/stylesheet
    sync_handlers: list = []

    class _FakeSyncContext:
        def route(self, pattern: str, handler) -> None:
            assert pattern == "**/*"
            sync_handlers.append(handler)

    assert install_sync_lightweight_routes(_FakeSyncContext()) is True
    assert len(sync_handlers) == 1
    handler = sync_handlers[0]

    for rtype in ("image", "media", "font"):
        assert rtype in LIGHTWEIGHT_BLOCKED_RESOURCE_TYPES
        route = MagicMock()
        route.request.resource_type = rtype
        handler(route)
        route.abort.assert_called_once()
        route.continue_.assert_not_called()

    for rtype in ("document", "script", "xhr", "fetch", "stylesheet"):
        route = MagicMock()
        route.request.resource_type = rtype
        handler(route)
        route.continue_.assert_called_once()
        route.abort.assert_not_called()

    # Async Playwright route handler mirrors exact same resource allow/block contract
    async def _run_async() -> None:
        async_handlers: list = []

        class _FakeAsyncContext:
            async def route(self, pattern: str, handler) -> None:
                assert pattern == "**/*"
                async_handlers.append(handler)

        assert await install_async_lightweight_routes(_FakeAsyncContext()) is True
        async_handler = async_handlers[0]

        for rtype in ("image", "media", "font"):
            aborted: list[str] = []
            continued: list[str] = []

            class _Route:
                request = SimpleNamespace(resource_type=rtype)

                async def abort(self):
                    aborted.append(rtype)

                async def continue_(self):
                    continued.append(rtype)

            await async_handler(_Route())
            assert aborted == [rtype]
            assert continued == []

        for rtype in ("document", "script", "xhr", "fetch", "stylesheet"):
            aborted = []
            continued = []

            class _RouteOk:
                request = SimpleNamespace(resource_type=rtype)

                async def abort(self):
                    aborted.append(rtype)

                async def continue_(self):
                    continued.append(rtype)

            await async_handler(_RouteOk())
            assert aborted == []
            assert continued == [rtype]

    asyncio.run(_run_async())


# ---------------------------------------------------------------------------
# Track B3: Batched Meilisearch Sync + Suppression
# ---------------------------------------------------------------------------


def test_batched_meilisearch_sync_buffer_27_items_flushes_25_plus_2_and_suppresses_post_commit(
    stage8_db_factory,
) -> None:
    flushed_batches: list[list[UUID]] = []

    def fake_sync(_db, batch) -> None:
        flushed_batches.append(list(batch))

    buf = BatchedMeilisearchSyncBuffer(
        batch_size=25,
        session_factory=stage8_db_factory,
        sync_fn=fake_sync,
    )

    ids = [uuid4() for _ in range(27)]
    try:
        for job_id in ids:
            buf.add(job_id)
        # Adding a duplicate of the last buffered item must not double-queue it
        buf.add(ids[-1])
        assert len(flushed_batches) == 1
        assert len(flushed_batches[0]) == 25
        assert buf.pending_count == 2
        raise ManualActionRequiredError(
            source_site="jobsdb",
            stage="detail",
            message="Paused at item 27",
            blocked_url="https://hk.jobsdb.com/job/27",
        )
    except ManualActionRequiredError:
        pass
    finally:
        buf.flush()

    assert len(flushed_batches) == 2
    assert [len(b) for b in flushed_batches] == [25, 2]
    assert flushed_batches[0] + flushed_batches[1] == ids
    assert buf.total_flushed == 27
    assert buf.flush_calls == 2
    assert buf.pending_count == 0

    # Post-commit suppression blocks scheduling inside context and restores outside
    class _StubPgSession:
        def __init__(self) -> None:
            self.info: dict = {}

        def get_bind(self):
            return SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))

    fake_pg = _StubPgSession()
    with suppress_post_commit_meilisearch_sync(fake_pg):  # type: ignore[arg-type]
        schedule_post_commit_job_sync(fake_pg, ids[0])  # type: ignore[arg-type]
        assert fake_pg.info.get(_POST_COMMIT_JOB_IDS_KEY) is None
    assert "_meilisearch_suppress_post_commit_sync" not in fake_pg.info


def test_offertoday_detail_pipeline_uses_batched_buffer_when_provided(
    stage8_db_factory,
    monkeypatch,
) -> None:
    flushed: list[list[UUID]] = []
    direct_sync_calls: list[UUID] = []
    published_identities = []

    def _direct_sync(_db: Any, job_id: UUID) -> bool:
        direct_sync_calls.append(job_id)
        return True

    monkeypatch.setattr(
        "app.services.offertoday_detail_pipeline.sync_job_id_best_effort",
        _direct_sync,
    )
    monkeypatch.setattr(
        "app.services.offertoday_detail_pipeline.build_offertoday_company_data",
        lambda _c: {"name": "Offer Co"},
    )
    monkeypatch.setattr(
        "app.services.offertoday_detail_pipeline.build_offertoday_job_data",
        lambda _c, _cid: {"title": "Engineer", "raw_data": {}},
    )
    monkeypatch.setattr(
        "app.services.offertoday_detail_pipeline.SourceJobAttributes",
        lambda _db: SimpleNamespace(project=lambda *_a, **_k: None),
    )
    monkeypatch.setattr(
        "app.services.offertoday_detail_pipeline.SourceJobAttributeEvidence.from_payload",
        staticmethod(lambda payload: payload),
    )

    job_uuid = uuid4()
    sync_buffer = BatchedMeilisearchSyncBuffer(
        batch_size=25,
        session_factory=stage8_db_factory,
        sync_fn=lambda _db, batch: flushed.append(list(batch)),
    )
    pipeline = OfferTodayDetailPipeline(
        session_factory=stage8_db_factory,
        crawl_runtime=SimpleNamespace(
            transition_detail_completed=lambda *_a, **kw: published_identities.append(kw["published_identity"]),
            record_detail_persisted=lambda *_a, **_k: None,
        ),
        company_repository=SimpleNamespace(
            upsert_company=lambda *_a, **_k: (SimpleNamespace(id=uuid4()), "created")
        ),
        job_repository=SimpleNamespace(
            upsert_source_job=lambda *_a, **_k: (
                SimpleNamespace(id=job_uuid, source_site="offertoday", source_job_id="ot-1"), "created",
            )
        ),
        meilisearch_sync_buffer=sync_buffer,
    )

    target = SimpleNamespace(
        listing_ids=[uuid4()],
        identity=SimpleNamespace(
            job_id="ot-1",
            encrypted_job_id="enc-1",
            encrypted_job_id_source="listing",
        ),
    )
    canonical = SimpleNamespace(
        source_url="https://offertoday.com/jobs/ot-1",
        source_attribute_evidence={"source_site": "offertoday"},
    )
    res = pipeline._persist_success(
        target=cast(Any, target),
        detail_crawl_job_id=uuid4(),
        detail_payload={},
        failure_detail_payload=None,
        canonical_job=canonical,
    )
    assert res.outcome.value == "success"
    assert published_identities == [("offertoday", "ot-1")]
    # Direct per-item sync was bypassed in favor of batch buffer
    assert direct_sync_calls == []
    assert sync_buffer.pending_count == 1
    sync_buffer.flush()
    assert flushed == [[job_uuid]]


def test_linkedin_batched_sync_buffer_flushes_in_25_item_chunks_and_finally(
    stage8_db_factory,
    monkeypatch,
) -> None:
    batch_sizes: list[int] = []

    def fake_sync_task(job_ids, *, session_factory=None):
        batch_sizes.append(len(job_ids))
        return {"synced_count": len(job_ids), "job_ids": list(job_ids)}

    monkeypatch.setattr(linkedin_flows, "sync_meilisearch_task", fake_sync_task)
    buf, summary = linkedin_flows._build_linkedin_meilisearch_sync_buffer(
        sync_meilisearch=True,
        resolved_factory=stage8_db_factory,
    )
    assert buf is not None
    for _ in range(27):
        buf.add(str(uuid4()))
    buf.flush()
    assert batch_sizes == [25, 2]
    assert summary["synced_count"] == 27
    assert len(summary["job_ids"]) == 27


# ---------------------------------------------------------------------------
# Track C + D: Global Browser Budget API, Lightweight Mode & Balanced Preset
# ---------------------------------------------------------------------------


def test_settings_api_browser_budget_lightweight_mode_and_dual_presets(
    settings_client,
) -> None:
    # 1. Default GET returns budget=6, active=0, queued=0, lightweight_page_mode=False
    resp = settings_client.get("/api/settings/scraper-pacing")
    assert resp.status_code == 200
    body = resp.json()
    assert body["global_browser_worker_budget"] == DEFAULT_GLOBAL_BROWSER_WORKER_BUDGET == 6
    assert body["active_browser_workers"] == 0
    assert body["queued_browser_workers"] == 0
    from app.services.source_sites import ACTIVE_CRAWL_SOURCE_SITES

    assert len(body["items"]) == len(ACTIVE_CRAWL_SOURCE_SITES)
    for row in body["items"]:
        assert row["lightweight_page_mode"] is False

    # 2. PUT /browser-budget persists 1..16, mirrors Prefect GCL, rejects 0 and 17
    put_ok = settings_client.put(
        "/api/settings/scraper-pacing/browser-budget",
        json={"global_browser_worker_budget": 10},
    )
    assert put_ok.status_code == 200
    assert put_ok.json()["global_browser_worker_budget"] == 10
    assert settings_client.synced_limits == [10]

    assert (
        settings_client.put(
            "/api/settings/scraper-pacing/browser-budget",
            json={"global_browser_worker_budget": 0},
        ).status_code
        == 422
    )
    assert (
        settings_client.put(
            "/api/settings/scraper-pacing/browser-budget",
            json={"global_browser_worker_budget": 17},
        ).status_code
        == 422
    )

    # 3. lightweight_page_mode persists for browser-backed sources but is forced False for linkedin
    jobsdb_update = settings_client.put(
        "/api/settings/scraper-pacing/jobsdb",
        json={
            "interval_min_seconds": 2.0,
            "interval_max_seconds": 4.0,
            "burst_size": 25,
            "burst_pause_seconds": 20.0,
            "lightweight_page_mode": True,
        },
    )
    assert jobsdb_update.status_code == 200
    assert jobsdb_update.json()["lightweight_page_mode"] is True

    linkedin_update = settings_client.put(
        "/api/settings/scraper-pacing/linkedin",
        json={
            "interval_min_seconds": 3.0,
            "interval_max_seconds": 6.0,
            "burst_size": 12,
            "burst_pause_seconds": 45.0,
            "lightweight_page_mode": True,
        },
    )
    assert linkedin_update.status_code == 200
    assert linkedin_update.json()["lightweight_page_mode"] is False

    # 4. POST /balanced-preset applies exact Balanced defaults across all 5 sources
    bal_all = settings_client.post("/api/settings/scraper-pacing/balanced-preset")
    assert bal_all.status_code == 200
    bal_body = bal_all.json()
    assert bal_body["global_browser_worker_budget"] == 10
    by_source = {row["source_site"]: row for row in bal_body["items"]}
    for source_site, expected_detail in BALANCED_PACING_BY_SOURCE.items():
        row = by_source[source_site]
        assert row["interval_min_seconds"] == pytest.approx(expected_detail.interval_min_seconds)
        assert row["interval_max_seconds"] == pytest.approx(expected_detail.interval_max_seconds)
        assert row["burst_size"] == expected_detail.burst_size
        assert row["burst_pause_seconds"] == pytest.approx(expected_detail.burst_pause_seconds)
        assert row["listing_concurrency"] == BALANCED_LISTING_CONCURRENCY_BY_SOURCE[source_site]
        assert row["detail_concurrency"] == BALANCED_DETAIL_CONCURRENCY_BY_SOURCE[source_site]
        assert row["lightweight_page_mode"] is False

    # 5. Polite preset resets back to conservative 1-worker defaults
    polite_all = settings_client.post("/api/settings/scraper-pacing/polite-preset")
    assert polite_all.status_code == 200
    for row in polite_all.json()["items"]:
        assert row["listing_concurrency"] == 1
        assert row["detail_concurrency"] == 1
        assert row["lightweight_page_mode"] is False

    # 6. Per-source Balanced preset updates only the targeted source
    bal_one = settings_client.post("/api/settings/scraper-pacing/ctgoodjobs/balanced-preset")
    assert bal_one.status_code == 200
    assert bal_one.json()["detail_concurrency"] == 2
    assert bal_one.json()["listing_concurrency"] == 2
    assert bal_one.json()["lightweight_page_mode"] is False

    check_after = settings_client.get("/api/settings/scraper-pacing").json()["items"]
    check_map = {row["source_site"]: row for row in check_after}
    assert check_map["ctgoodjobs"]["detail_concurrency"] == 2
    assert check_map["jobsdb"]["detail_concurrency"] == 1
    assert check_map["linkedin"]["detail_concurrency"] == 1


def test_jobsdb_run_detail_phase_flushes_batched_meilisearch_buffer_on_manual_action_pause(
    stage8_db_factory,
    monkeypatch,
) -> None:
    """JobsDB detail phase suppresses per-item sync and flushes buffered IDs in finally on pause."""
    flushed_batches: list[list[UUID]] = []
    job1_id = uuid4()

    def _make_buffer(**kwargs):
        return BatchedMeilisearchSyncBuffer(
            batch_size=kwargs.get("batch_size", 25),
            session_factory=stage8_db_factory,
            sync_fn=lambda _db, batch: flushed_batches.append(list(batch)),
        )

    monkeypatch.setattr(jobsdb_crawl, "BatchedMeilisearchSyncBuffer", _make_buffer)
    persist_sync_flags: list[bool] = []

    def _fake_persist(*, source_site, source_job_id, canonical, publication, sync_meilisearch=True):
        persist_sync_flags.append(sync_meilisearch)
        publication.complete(None, job1_id)
        return job1_id

    monkeypatch.setattr(jobsdb_crawl, "_persist_seek_detail_job", _fake_persist)
    monkeypatch.setattr(
        jobsdb_crawl,
        "build_jobsdb_canonical_job",
        lambda fetched, *, source_url: SimpleNamespace(
            to_dict=lambda: {"raw_data": fetched, "source_url": source_url}
        ),
    )

    class _FakeScraper:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_a):
            return False

        async def fetch_job_detail(self, source_job_id: str):
            if source_job_id == "job-2":
                raise ManualActionRequiredError(
                    source_site="jobsdb",
                    stage="detail",
                    message="Challenge on item 2",
                    blocked_url="https://hk.jobsdb.com/job/job-2",
                )
            return {"id": source_job_id, "title": "Engineer"}

    monkeypatch.setattr(
        jobsdb_crawl,
        "_detail_scraper_context",
        lambda *_a, **_k: _FakeScraper(),
    )

    class _FakeRuntime:
        def load_detail_targets(self, **_k):
            return SimpleNamespace(
                selected_rows=2,
                skipped_existing_rows=0,
                target_rows=2,
                targets=[
                    {
                        "listing_id": "l-1",
                        "listing_ids": ["l-1"],
                        "source_job_id": "job-1",
                        "source_url": "https://hk.jobsdb.com/job/job-1",
                    },
                    {
                        "listing_id": "l-2",
                        "listing_ids": ["l-2"],
                        "source_job_id": "job-2",
                        "source_url": "https://hk.jobsdb.com/job/job-2",
                    },
                ],
            )

        def mark_detail_running(self, **_k):
            return None

        def transition_detail_completed(self, _db, **_k):
            return None

        def mark_detail_manual_action_required(self, **_k):
            return None

        def write_progress_event(self, **_k):
            return None

    args = SimpleNamespace(
        source_site="jobsdb",
        crawl_job_id="pause-flush-run",
        crawl_mode="headless",
        source_listing_crawl_job_id=None,
        detail_statuses=["pending"],
        detail_limit=10,
        detail_concurrency=1,
        detail_pacing=None,
        detail_runtime_plan=None,
        resume_strategy=RESUME_STRATEGY_FRESH_PROFILE,
        manual_action_browser_profile_path="",
        cancellation_token=None,
        category_ids=[],
        skip_existing=True,
        lightweight_page_mode=False,
    )

    async def _run() -> None:
        with pytest.raises(ManualActionRequiredError):
            await jobsdb_crawl.run_detail_phase(args, cast(CrawlJobRuntime, _FakeRuntime()))

    asyncio.run(_run())
    assert persist_sync_flags == [False]
    assert flushed_batches == [[job1_id]]


def test_worker_pool_stop_waiting_if_prevents_deadlock_when_budget_is_1(
    stage8_db_factory,
) -> None:
    """C1 regression: worker 1 holding slot 1/1 drains queue while worker 2 aborts waiting cleanly."""
    db = stage8_db_factory()
    try:
        ScraperPacingSettingsService(db).set_global_browser_worker_budget(1)
        db.commit()
    finally:
        db.close()

    budget_coord = GlobalBrowserWorkerBudgetCoordinator(
        session_factory=stage8_db_factory,
        poll_interval_seconds=0.02,
    )

    async def _run() -> None:
        work_queue: asyncio.Queue[str] = asyncio.Queue()
        work_queue.put_nowait("item-1")
        worker2_queued = asyncio.Event()
        worker2_launched_browser = False

        async with budget_coord.acquire_slot(
            source_site="ctgoodjobs",
            crawl_job_id="deadlock-guard-run",
            worker_index=1,
        ):
            async def _worker1() -> None:
                await worker2_queued.wait()
                work_queue.get_nowait()

            async def _worker2() -> None:
                nonlocal worker2_launched_browser
                try:
                    async with budget_coord.acquire_slot(
                        source_site="ctgoodjobs",
                        crawl_job_id="deadlock-guard-run",
                        worker_index=2,
                        stop_waiting_if=work_queue.empty,
                    ):
                        worker2_launched_browser = True
                except WorkerPoolStopped:
                    return

            t2 = asyncio.create_task(_worker2())
            for _ in range(30):
                if budget_coord.snapshot_sync()["queued_browser_workers"] == 1:
                    worker2_queued.set()
                    break
                await asyncio.sleep(0.02)
            assert worker2_queued.is_set()
            await asyncio.wait_for(asyncio.gather(_worker1(), t2), timeout=2.0)

        assert worker2_launched_browser is False
        assert budget_coord.snapshot_sync()["active_browser_workers"] == 0
        assert budget_coord.snapshot_sync()["queued_browser_workers"] == 0

    asyncio.run(_run())


def test_acquire_slot_asyncio_cancel_mid_acquire_leaves_zero_leaked_leases(
    stage8_db_factory,
) -> None:
    """H1 regression: cancelling a task mid-DB-acquire waits & deletes the lease cleanly."""
    import threading

    entered_thread = threading.Event()
    allow_commit = threading.Event()

    budget_coord = GlobalBrowserWorkerBudgetCoordinator(
        session_factory=stage8_db_factory,
        poll_interval_seconds=0.02,
    )
    orig_acquire = budget_coord._try_acquire_or_enqueue_sync

    def _slow_acquire(**kwargs):
        entered_thread.set()
        allow_commit.wait(timeout=2.0)
        return orig_acquire(**kwargs)

    budget_coord._try_acquire_or_enqueue_sync = _slow_acquire  # type: ignore[method-assign]

    async def _run() -> None:
        async def _worker() -> None:
            async with budget_coord.acquire_slot(
                source_site="jobsdb",
                crawl_job_id="cancel-race-run",
                worker_index=1,
            ):
                await asyncio.sleep(10)

        task = asyncio.create_task(_worker())
        for _ in range(50):
            if entered_thread.is_set():
                break
            await asyncio.sleep(0.01)
        assert entered_thread.is_set()
        task.cancel()
        allow_commit.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=2.0)

        snap = budget_coord.snapshot_sync()
        assert snap["active_browser_workers"] == 0
        assert snap["queued_browser_workers"] == 0

    asyncio.run(_run())


def test_sync_meilisearch_task_batches_uuids_via_sync_job_ids_best_effort(
    stage8_db_factory,
    monkeypatch,
) -> None:
    """LinkedIn / crawl_flows sync_meilisearch_task uses 1 batched sync_job_ids_best_effort call."""
    import app.workflows.crawl_flows as crawl_flows

    batch_calls: list[list[UUID]] = []
    single_calls: list[str] = []

    def _batch_sync(_db: Any, uuids: list[UUID]) -> int:
        batch_calls.append(list(uuids))
        return len(uuids)

    def _single_sync(_db: Any, jid: UUID) -> bool:
        single_calls.append(str(jid))
        return True

    monkeypatch.setattr(
        crawl_flows,
        "sync_job_ids_best_effort",
        _batch_sync,
    )
    monkeypatch.setattr(
        crawl_flows,
        "sync_job_id_best_effort",
        _single_sync,
    )

    uuids = [uuid4() for _ in range(5)]
    res = crawl_flows.sync_meilisearch_task.fn(
        [str(u) for u in uuids],
        session_factory=stage8_db_factory,
    )
    assert len(batch_calls) == 1
    assert batch_calls[0] == uuids
    assert single_calls == []
    assert res["synced_count"] == 5
    assert res["job_ids"] == [str(u) for u in uuids]


def test_sync_meilisearch_task_handles_dict_return_without_type_error(
    stage8_db_factory,
    monkeypatch,
) -> None:
    """sync_meilisearch_task safely unpacks dict[str, int] from sync_job_ids_best_effort."""
    import app.workflows.crawl_flows as crawl_flows

    uuids = [uuid4() for _ in range(3)]
    monkeypatch.setattr(
        crawl_flows,
        "sync_job_ids_best_effort",
        lambda _db, batch: {"indexed": len(batch), "deleted": 0},
    )
    res = crawl_flows.sync_meilisearch_task.fn(
        [str(u) for u in uuids],
        session_factory=stage8_db_factory,
    )
    assert res["synced_count"] == 3
    assert res["job_ids"] == [str(u) for u in uuids]

    monkeypatch.setattr(
        crawl_flows,
        "sync_job_ids_best_effort",
        lambda _db, _batch: {"indexed": 2, "deleted": 0},
    )
    partial_res = crawl_flows.sync_meilisearch_task.fn(
        [str(u) for u in uuids],
        session_factory=stage8_db_factory,
    )
    assert partial_res == {"synced_count": 2, "job_ids": []}

    monkeypatch.setattr(
        crawl_flows,
        "sync_job_ids_best_effort",
        lambda _db, _batch: {"indexed": 0, "deleted": 0},
    )
    empty_res = crawl_flows.sync_meilisearch_task.fn(
        [str(u) for u in uuids],
        session_factory=stage8_db_factory,
    )
    assert empty_res == {"synced_count": 0, "job_ids": []}


def test_prefect_sync_browser_worker_concurrency_limit_patch_and_create() -> None:
    """PrefectOrchestrator mirrors global browser budget via PATCH or 404 -> POST."""
    from app.workflows.prefect_runtime import (
        BROWSER_WORKERS_CONCURRENCY_LIMIT_NAME,
        PrefectOrchestrator,
    )

    calls: list[tuple[str, str, dict]] = []

    class _FakeResp:
        def __init__(self, status_code: int) -> None:
            self.status_code = status_code

    class _FakeClient:
        def __init__(self, patch_status: int, post_status: int = 201) -> None:
            self.patch_status = patch_status
            self.post_status = post_status

        def patch(self, url: str, json: dict):
            calls.append(("PATCH", url, json))
            return _FakeResp(self.patch_status)

        def post(self, url: str, json: dict):
            calls.append(("POST", url, json))
            return _FakeResp(self.post_status)

        def close(self) -> None:
            return None

    orch = PrefectOrchestrator(enabled=True, api_url="http://prefect.local/api")
    setattr(orch, "_client", lambda: _FakeClient(patch_status=204))
    assert orch.sync_browser_worker_concurrency_limit(9) is True
    assert calls[-1][0] == "PATCH"
    assert BROWSER_WORKERS_CONCURRENCY_LIMIT_NAME in calls[-1][1]
    assert calls[-1][2] == {"limit": 9, "active": True}

    calls.clear()
    setattr(orch, "_client", lambda: _FakeClient(patch_status=404, post_status=201))
    assert orch.sync_browser_worker_concurrency_limit(12) is True
    assert [c[0] for c in calls] == ["PATCH", "POST"]
    assert calls[1][2] == {
        "name": BROWSER_WORKERS_CONCURRENCY_LIMIT_NAME,
        "limit": 12,
        "active": True,
    }


def test_stage8_contracts_and_lightweight_route_resilience() -> None:
    """M1/M2 regression: reject boolean ints / over-long tokens and swallow closed-route errors."""
    from pydantic import ValidationError
    from app.crawl_control.contracts import (
        MultiSourceLaunchDispatchItemV1,
        MultiSourceLaunchSourceSpecV1,
    )
    from app.schemas.scraper_pacing import GlobalBrowserBudgetUpdate

    with pytest.raises(ValidationError):
        GlobalBrowserBudgetUpdate(global_browser_worker_budget=True)
    with pytest.raises(ValidationError):
        MultiSourceLaunchSourceSpecV1(source_site="jobsdb", detail_run_cap=True)
    with pytest.raises(ValidationError):
        MultiSourceLaunchDispatchItemV1(
            source_site="jobsdb",
            plan_id=uuid4(),
            confirmation_token="x" * 300,
            expected_plan_fingerprint="a" * 64,
        )

    # Closed page route error does not crash lightweight handler
    handlers: list = []

    class _ClosedCtx:
        def route(self, _pattern: str, handler) -> None:
            handlers.append(handler)

    install_sync_lightweight_routes(_ClosedCtx())
    broken_route = MagicMock()
    broken_route.request.resource_type = "image"
    broken_route.abort.side_effect = RuntimeError("Target page has been closed")
    handlers[0](broken_route)  # Must not raise


def test_reconcile_terminal_cancelling_jobs_settles_prefect_cancelled_run(
    stage8_db_factory,
) -> None:
    """Orphaned cancelling CrawlJob settles to cancelled when Prefect flow run is CANCELLED."""
    from app.models.crawl_job import CrawlJobEvent
    from app.models.crawl_job_execution import CrawlJobExecution
    from app.models.crawl_job_listing import CrawlJobListing
    from app.models.crawl_run import CrawlRun
    from app.services.crawl_job_dispatch_service import CrawlJobDispatchService

    engine = stage8_db_factory.kw["bind"]
    CrawlJobEvent.__table__.create(engine, checkfirst=True)
    CrawlJobExecution.__table__.create(engine, checkfirst=True)
    CrawlJobListing.__table__.create(engine, checkfirst=True)
    CrawlRun.__table__.create(engine, checkfirst=True)

    db = stage8_db_factory()
    try:
        stuck_job = CrawlJob(
            id=cast(Any, uuid4()),
            source_site="jobsdb",
            trigger_type="manual",
            status="cancelling",
            prefect_flow_run_id="prefect-run-dead-1",
            request_payload={"crawl_phase": "detail", "crawl_mode": "headless"},
            error_message="Cancelled by API request.",
        )
        live_job = CrawlJob(
            id=cast(Any, uuid4()),
            source_site="ctgoodjobs",
            trigger_type="manual",
            status="cancelling",
            prefect_flow_run_id="prefect-run-still-stopping",
            request_payload={"crawl_phase": "detail", "crawl_mode": "headless"},
            error_message="Cancelled by API request.",
        )
        db.add_all([stuck_job, live_job])
        db.commit()

        class _FakePrefect:
            enabled = True

            def get_flow_run_state_type(self, flow_run_id: str):
                if flow_run_id == "prefect-run-dead-1":
                    return "CANCELLED"
                return "CANCELLING"

        svc = CrawlJobDispatchService(prefect_orchestrator=_FakePrefect())  # type: ignore[arg-type]
        settled = svc.reconcile_terminal_cancelling_jobs(db)
        assert settled == 1

        db.refresh(stuck_job)
        db.refresh(live_job)
        assert stuck_job.status == "cancelled"
        assert stuck_job.completed_at is not None
        assert live_job.status == "cancelling"
    finally:
        db.close()
