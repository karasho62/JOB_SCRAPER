"""Wave 20B unit tests for crawl_control budget, concurrency, lease contention, and expiry reclaim (Refs #658)."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
import math
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

from pydantic import ValidationError
import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.crawl_control.contracts import (
    MultiSourceBacklogSummaryResponseV1,
    MultiSourceLaunchPreviewResponseV1,
    MultiSourceLaunchPreviewRowV1,
)
from app.crawl_control.dispatch_plan_contracts import (
    DispatchPlanReadinessV1,
    DispatchPlanSnapshotV1,
)
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.crawl_control.errors import ListingRunPageCapExceededError
from app.crawl_control.listing_runtime import ListingRequestBudget
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
from app.scraper.browser_worker_budget import GlobalBrowserWorkerBudgetCoordinator
from app.scraper.isolated_worker_pool import (
    IsolatedWorkerPoolCoordinator,
    WorkerPoolStopped,
)
from app.services.scraper_pacing_settings_service import (
    MAX_GLOBAL_BROWSER_WORKER_BUDGET,
    MAX_WORKER_CONCURRENCY,
    MIN_GLOBAL_BROWSER_WORKER_BUDGET,
    ScraperPacingSettingsService,
    clamp_global_browser_worker_budget,
    clamp_worker_concurrency,
)


def _make_budget_session_factory() -> tuple[Any, sessionmaker[Session]]:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fk(dbapi_connection: Any, _record: Any) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    AppRuntimeSettings.__table__.create(engine)
    BrowserWorkerSlotLease.__table__.create(engine)
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_listing_request_budget_concurrent_claim_contention_and_zero_negative_restore() -> None:
    plan_id = uuid4()
    budget = ListingRequestBudget(dispatch_plan_id=plan_id, run_page_cap=6)

    def _attempt_claim(_worker: int) -> int | None:
        try:
            return budget.claim()
        except ListingRunPageCapExceededError:
            return None

    with ThreadPoolExecutor(max_workers=12) as pool:
        outcomes = list(pool.map(_attempt_claim, range(20)))

    claimed = sorted(val for val in outcomes if val is not None)
    rejected = sum(1 for val in outcomes if val is None)
    assert claimed == [1, 2, 3, 4, 5, 6]
    assert rejected == 14
    assert budget.requested_pages == 6

    # Zero-cap budget allows restore(0) and rejects the very first claim.
    zero_budget = ListingRequestBudget(dispatch_plan_id=plan_id, run_page_cap=0)
    zero_budget.restore(0)
    with pytest.raises(ListingRunPageCapExceededError) as exc_info:
        zero_budget.claim()
    assert exc_info.value.context["requested_pages"] == 1
    assert exc_info.value.context["run_page_cap"] == 0

    # Negative, over-cap, and post-claim restore calls fail deterministically.
    fresh = ListingRequestBudget(dispatch_plan_id=plan_id, run_page_cap=4)
    with pytest.raises(ValueError, match="checkpoint"):
        fresh.restore(-1)
    with pytest.raises(ListingRunPageCapExceededError):
        fresh.restore(5)

    fresh.restore(2)
    assert fresh.claim() == 3
    assert fresh.claim() == 4
    with pytest.raises(ListingRunPageCapExceededError):
        fresh.claim()
    with pytest.raises(ValueError, match="checkpoint"):
        fresh.restore(0)


def test_browser_worker_budget_multi_worker_contention_and_live_budget_shrink() -> None:
    engine, factory = _make_budget_session_factory()
    try:
        with factory() as db:
            db.add(AppRuntimeSettings(id=1, global_browser_worker_budget=2))
            db.commit()

        now = datetime(2026, 12, 19, 4, 0, 0)
        coord = GlobalBrowserWorkerBudgetCoordinator(
            session_factory=factory,
            lease_ttl_seconds=30.0,
            heartbeat_interval_seconds=1.0,
            poll_interval_seconds=0.02,
            clock=lambda: now,
        )

        # 1. Six concurrent browser workers share budget=2 fairly without ever exceeding cap.
        async def _contend_six_workers() -> tuple[int, list[str]]:
            in_flight = 0
            max_seen = 0
            acquired_leases: list[str] = []

            async def _worker(idx: int, source_site: str) -> None:
                nonlocal in_flight, max_seen
                async with coord.acquire_slot(
                    source_site=source_site,
                    crawl_job_id=f"job-{idx}",
                    worker_index=idx,
                ) as lease_id:
                    assert lease_id is not None
                    in_flight += 1
                    max_seen = max(max_seen, in_flight)
                    acquired_leases.append(lease_id)
                    await asyncio.sleep(0.04)
                    in_flight -= 1

            sources = ("jobsdb", "offertoday", "ctgoodjobs", "jobsdb", "offertoday", "ctgoodjobs")
            await asyncio.gather(*(_worker(idx + 1, src) for idx, src in enumerate(sources)))
            return max_seen, acquired_leases

        max_seen, leases = asyncio.run(_contend_six_workers())
        assert max_seen == 2
        assert len(leases) == 6
        assert len(set(leases)) == 6
        assert coord.snapshot_sync() == {
            "global_browser_worker_budget": 2,
            "active_browser_workers": 0,
            "queued_browser_workers": 0,
        }

        # 2. Live budget shrink (3 -> 1) forces queued waiter to wait until active < 1.
        with factory() as db:
            ScraperPacingSettingsService(db).set_global_browser_worker_budget(3)
            db.commit()

        async def _live_shrink() -> list[str]:
            events: list[str] = []
            both_active = asyncio.Event()
            release_first = asyncio.Event()
            release_second = asyncio.Event()
            active_holders = 0

            async def _holder(name: str, gate: asyncio.Event) -> None:
                nonlocal active_holders
                async with coord.acquire_slot(
                    source_site="jobsdb",
                    crawl_job_id=f"shrink-{name}",
                    worker_index=1,
                ):
                    active_holders += 1
                    events.append(f"enter:{name}")
                    if active_holders == 2:
                        both_active.set()
                    await gate.wait()
                    events.append(f"exit:{name}")

            async def _waiter() -> None:
                async with coord.acquire_slot(
                    source_site="offertoday",
                    crawl_job_id="shrink-c",
                    worker_index=1,
                ):
                    events.append("enter:c")
                events.append("exit:c")

            t_a = asyncio.create_task(_holder("a", release_first))
            t_b = asyncio.create_task(_holder("b", release_second))
            await asyncio.wait_for(both_active.wait(), timeout=2.0)

            with factory() as db:
                ScraperPacingSettingsService(db).set_global_browser_worker_budget(1)
                db.commit()

            t_c = asyncio.create_task(_waiter())
            for _ in range(40):
                await asyncio.sleep(0.02)
                snap = coord.snapshot_sync()
                if snap["queued_browser_workers"] == 1:
                    break
            assert coord.snapshot_sync() == {
                "global_browser_worker_budget": 1,
                "active_browser_workers": 2,
                "queued_browser_workers": 1,
            }

            # Releasing A drops active from 2 -> 1, still >= new budget 1; C must wait.
            release_first.set()
            await t_a
            await asyncio.sleep(0.08)
            assert "enter:c" not in events

            # Releasing B drops active to 0 < 1; C promotes and finishes cleanly.
            release_second.set()
            await t_b
            await asyncio.wait_for(t_c, timeout=2.0)
            return events

        shrink_events = asyncio.run(_live_shrink())
        assert shrink_events.index("exit:b") < shrink_events.index("enter:c")
    finally:
        engine.dispose()


def test_browser_worker_expired_lease_atomic_reclaim_throttle_and_waiter_stop() -> None:
    engine, factory = _make_budget_session_factory()
    try:
        with factory() as db:
            db.add(AppRuntimeSettings(id=1, global_browser_worker_budget=1))
            db.commit()

        clock_now = [datetime(2026, 12, 19, 5, 0, 0)]
        coord = GlobalBrowserWorkerBudgetCoordinator(
            session_factory=factory,
            lease_ttl_seconds=15.0,
            heartbeat_interval_seconds=1.0,
            poll_interval_seconds=0.02,
            clock=lambda: clock_now[0],
        )

        with factory() as db:
            db.add_all(
                [
                    BrowserWorkerSlotLease(
                        lease_id="expired-past",
                        crawl_job_id="old-1",
                        source_site="jobsdb",
                        worker_index=1,
                        acquired_at=clock_now[0] - timedelta(seconds=20),
                        status="active",
                        heartbeat_at=clock_now[0] - timedelta(seconds=20),
                        expires_at=clock_now[0] - timedelta(seconds=1),
                    ),
                    BrowserWorkerSlotLease(
                        lease_id="expired-exact",
                        crawl_job_id="old-2",
                        source_site="jobsdb",
                        worker_index=1,
                        acquired_at=clock_now[0] - timedelta(seconds=15),
                        status="active",
                        heartbeat_at=clock_now[0] - timedelta(seconds=15),
                        expires_at=clock_now[0],
                    ),
                    BrowserWorkerSlotLease(
                        lease_id="live-blocker",
                        crawl_job_id="live-1",
                        source_site="offertoday",
                        worker_index=1,
                        acquired_at=clock_now[0],
                        status="active",
                        heartbeat_at=clock_now[0],
                        expires_at=clock_now[0] + timedelta(seconds=10),
                    ),
                ]
            )
            db.commit()

        # First probe atomically reaps both expired rows, sees live-blocker, and queues waiter.
        acquired, active_count, budget, table_ok = coord._try_acquire_or_enqueue_sync(
            lease_id="contender-1",
            crawl_job_id="job-new",
            source_site="jobsdb",
            worker_index=1,
        )
        assert (acquired, active_count, budget, table_ok) == (False, 1, 1, True)
        with factory() as db:
            remaining = {
                row.lease_id: (row.status, row.heartbeat_at)
                for row in db.query(BrowserWorkerSlotLease).all()
            }
        assert set(remaining) == {"live-blocker", "contender-1"}
        assert remaining["contender-1"] == ("queued", clock_now[0])

        # Re-polling before ttl/3 (5s) skips rewriting queued row's heartbeat_at.
        clock_now[0] = clock_now[0] + timedelta(seconds=1)
        coord._try_acquire_or_enqueue_sync(
            lease_id="contender-1",
            crawl_job_id="job-new",
            source_site="jobsdb",
            worker_index=1,
        )
        with factory() as db:
            queued_row = db.get(BrowserWorkerSlotLease, "contender-1")
            assert queued_row is not None
            assert queued_row.heartbeat_at == datetime(2026, 12, 19, 5, 0, 0)

        # Re-polling after ttl/3 (at +9s) renews queued heartbeat_at while live-blocker holds.
        clock_now[0] = datetime(2026, 12, 19, 5, 0, 9)
        acquired2, active2, _, _ = coord._try_acquire_or_enqueue_sync(
            lease_id="contender-1",
            crawl_job_id="job-new",
            source_site="jobsdb",
            worker_index=1,
        )
        assert (acquired2, active2) == (False, 1)
        with factory() as db:
            queued_row = db.get(BrowserWorkerSlotLease, "contender-1")
            assert queued_row is not None
            assert queued_row.heartbeat_at == clock_now[0]

        # Advancing past live-blocker expiry reaps live-blocker and promotes contender-1 to active.
        clock_now[0] = datetime(2026, 12, 19, 5, 0, 10)
        acquired3, active3, _, _ = coord._try_acquire_or_enqueue_sync(
            lease_id="contender-1",
            crawl_job_id="job-new",
            source_site="jobsdb",
            worker_index=1,
        )
        assert (acquired3, active3) == (True, 1)
        with factory() as db:
            rows = {row.lease_id: row.status for row in db.query(BrowserWorkerSlotLease).all()}
        assert rows == {"contender-1": "active"}

        # Cancelled / stopped waiter cleans up its queued row cleanly without leaking occupancy.
        async def _stop_queued_waiter() -> None:
            pool_coord = IsolatedWorkerPoolCoordinator()

            async def _cancel_soon() -> None:
                await asyncio.sleep(0.06)
                pool_coord.signal_cancel()

            stopper = asyncio.create_task(_cancel_soon())
            try:
                with pytest.raises(WorkerPoolStopped):
                    async with coord.acquire_slot(
                        source_site="jobsdb",
                        crawl_job_id="blocked-waiter",
                        worker_index=2,
                        coordinator=pool_coord,
                    ):
                        raise AssertionError("waiter should not acquire active slot")
            finally:
                await stopper

        asyncio.run(_stop_queued_waiter())
        coord._release_sync("contender-1")
        assert coord.snapshot_sync()["active_browser_workers"] == 0
        assert coord.snapshot_sync()["queued_browser_workers"] == 0
    finally:
        engine.dispose()


def test_crawl_control_budget_concurrency_bounds_and_slot_contract_guards() -> None:
    # Clamp helpers clamp zero/negative to floor, reject None/non-finite/invalid, and cap oversized values.
    for low_conc in (0, -5):
        assert clamp_worker_concurrency(low_conc, default=2) == 1
    for invalid_conc in (None, math.nan, "bad"):
        assert clamp_worker_concurrency(invalid_conc, default=2) == 2
    assert clamp_worker_concurrency(MAX_WORKER_CONCURRENCY + 50) == MAX_WORKER_CONCURRENCY

    for low_budget in (0, -10):
        assert clamp_global_browser_worker_budget(low_budget, default=4) == MIN_GLOBAL_BROWSER_WORKER_BUDGET
    for invalid_budget in (None, math.nan, "bad"):
        assert clamp_global_browser_worker_budget(invalid_budget, default=4) == 4
    assert (
        clamp_global_browser_worker_budget(MAX_GLOBAL_BROWSER_WORKER_BUDGET + 50)
        == MAX_GLOBAL_BROWSER_WORKER_BUDGET
    )

    # GlobalBrowserWorkerBudgetCoordinator enforces minimum safety floors.
    bounded_coord = GlobalBrowserWorkerBudgetCoordinator(
        lease_ttl_seconds=1.0,
        heartbeat_interval_seconds=99.0,
        poll_interval_seconds=0.001,
    )
    assert bounded_coord._lease_ttl_seconds == 5.0
    assert bounded_coord._heartbeat_interval_seconds == pytest.approx(5.0 / 3)
    assert bounded_coord._poll_interval_seconds == 0.02

    floor_hb_coord = GlobalBrowserWorkerBudgetCoordinator(
        lease_ttl_seconds=15.0,
        heartbeat_interval_seconds=0.05,
    )
    assert floor_hb_coord._heartbeat_interval_seconds == 0.5

    # DispatchPlanService.detail_concurrency normalizes arbitrary readiness metadata.
    for raw_cap, expected in ((None, 1), (0, 1), (-4, 1), ("bad", 1), ("4", 4), (99, MAX_WORKER_CONCURRENCY)):
        snap = cast(
            DispatchPlanSnapshotV1,
            SimpleNamespace(
                readiness=DispatchPlanReadinessV1(
                    status="ready",
                    checked_at=datetime(2026, 12, 19, tzinfo=UTC),
                    capabilities={"detail_concurrency": cast(Any, raw_cap)},
                )
            ),
        )
        assert DispatchPlanService.detail_concurrency(snap) == expected

    # Setter rejects out-of-range budgets in DB.
    engine, factory = _make_budget_session_factory()
    try:
        with factory() as db:
            svc = ScraperPacingSettingsService(db)
            for rejected_budget in (0, -1, MAX_GLOBAL_BROWSER_WORKER_BUDGET + 1):
                with pytest.raises(ValueError, match="global_browser_worker_budget"):
                    svc.set_global_browser_worker_budget(cast(Any, rejected_budget))
            assert svc.set_global_browser_worker_budget(MIN_GLOBAL_BROWSER_WORKER_BUDGET) == 1
            assert svc.set_global_browser_worker_budget(MAX_GLOBAL_BROWSER_WORKER_BUDGET) == (
                MAX_GLOBAL_BROWSER_WORKER_BUDGET
            )
    finally:
        engine.dispose()

    # Pydantic crawl_control contracts reject zero/negative budgets, concurrencies, and slot counts.
    with pytest.raises(ValidationError):
        MultiSourceLaunchPreviewRowV1(
            source_site="jobsdb",
            status="ready",
            crawl_phase="listing",
            crawl_mode="headless",
            listing_concurrency=0,
        )
    with pytest.raises(ValidationError):
        MultiSourceLaunchPreviewRowV1(
            source_site="jobsdb",
            status="ready",
            crawl_phase="listing",
            crawl_mode="headless",
            browser_slots_requested=-1,
        )
    with pytest.raises(ValidationError):
        MultiSourceLaunchPreviewResponseV1(
            phase="listing",
            global_browser_worker_budget=0,
            active_browser_workers=0,
            queued_browser_workers=0,
            total_browser_slots_requested=0,
            ready_count=0,
            skipped_count=0,
            rows=[],
        )
    with pytest.raises(ValidationError):
        MultiSourceBacklogSummaryResponseV1(
            global_browser_worker_budget=0,
            active_browser_workers=0,
            queued_browser_workers=0,
            sources=[],
        )
