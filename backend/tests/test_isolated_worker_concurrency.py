from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import app.host_manual_action_helper as helper_module
import app.workflows.linkedin_flows as linkedin_flows
import scripts.ctgoodjobs_standalone_crawl as ct_crawl
import scripts.jobsdb_standalone_crawl as jobsdb_crawl
import scripts.offertoday_standalone_crawl as ot_crawl
from app.api.settings import router as settings_router
from app.crawl_control.detail_runtime import DetailRuntimePlan
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.crawl_control.task_control_board_contracts import (
    ManualActionGuidanceProjectionV1,
)
from app.database import get_db
from app.manual_actions.live_browser_registry import LiveBrowserRegistry
from app.services.crawl_job_runtime import CrawlJobRuntime
from app.models.scraper_pacing_settings import ScraperPacingSettings
from app.schemas.scraper_pacing import (
    DetailPacingConfig,
    MAX_WORKER_CONCURRENCY,
    ScraperPacingSettingsUpdate,
)
from app.scraper.browser_launch import _prepare_launch_kwargs
from app.scraper.isolated_worker_pool import (
    CoordinatorCancellationToken,
    IsolatedWorkerPoolCoordinator,
    MAX_ISOLATED_WORKERS,
    WorkerPoolStopped,
    clamp_worker_count,
    derive_worker_profile_path,
    derive_worker_profile_paths,
    derive_worker_task_id,
    strip_worker_profile_suffix,
    worker_startup_delay_seconds,
)
from app.scraper.manual_action import ManualActionRequiredError
from app.services.crawl_cancellation_token import CrawlCancellationRequested
from app.services.scraper_pacing_settings_service import (
    DEFAULT_WORKER_CONCURRENCY,
    ResolvedDetailPacing,
    ScraperPacingSettingsService,
)


@pytest.fixture
def pacing_db():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    ScraperPacingSettings.__table__.create(engine)
    session_factory = sessionmaker(bind=engine)
    session = session_factory()
    try:
        yield session
    finally:
        session.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 1. Pacing + Concurrency DB, Schema, Service & FastAPI CRUD
# ---------------------------------------------------------------------------


def test_pacing_service_concurrency_crud_validation_and_resets(pacing_db) -> None:
    service = ScraperPacingSettingsService(pacing_db)
    from app.services.source_sites import ACTIVE_CRAWL_SOURCE_SITES

    rows = service.list_settings()
    assert len(rows) == len(ACTIVE_CRAWL_SOURCE_SITES)
    for row in rows:
        assert row.listing_concurrency == DEFAULT_WORKER_CONCURRENCY == 1
        assert row.detail_concurrency == DEFAULT_WORKER_CONCURRENCY == 1

    updated = service.update(
        "jobsdb",
        {
            "interval_min_seconds": 1.5,
            "interval_max_seconds": 3.0,
            "burst_size": 25,
            "burst_pause_seconds": 20,
            "listing_interval_min_seconds": 5,
            "listing_interval_max_seconds": 9,
            "listing_burst_size": 10,
            "listing_burst_pause_seconds": 40,
            "listing_concurrency": 4,
            "detail_concurrency": 7,
        },
    )
    assert updated.listing_concurrency == 4
    assert updated.detail_concurrency == 7
    assert service.resolve_concurrency("jobsdb", phase="listing") == 4
    assert service.resolve_concurrency("jobsdb", phase="detail") == 7

    resolved_detail = service.resolve("jobsdb")
    assert resolved_detail.concurrency == 7
    # Backward compatibility: detail_pacing payload stays strictly 4 keys
    assert set(resolved_detail.to_payload().keys()) == {
        "interval_min_seconds",
        "interval_max_seconds",
        "burst_size",
        "burst_pause_seconds",
    }
    DetailPacingConfig.model_validate(resolved_detail.to_payload())

    # Backward-compatible detail-only PUT preserves concurrency values
    preserved = service.update(
        "jobsdb",
        {
            "interval_min_seconds": 2.0,
            "interval_max_seconds": 4.0,
            "burst_size": 18,
            "burst_pause_seconds": 15,
        },
    )
    assert preserved.listing_concurrency == 4
    assert preserved.detail_concurrency == 7

    # Polite preset restores concurrency to 1
    polite_rows = service.apply_polite_preset("jobsdb")
    assert len(polite_rows) == 1
    assert polite_rows[0].listing_concurrency == 1
    assert polite_rows[0].detail_concurrency == 1

    # Bump again and verify Reset also restores concurrency to 1
    service.update(
        "jobsdb",
        {
            "interval_min_seconds": 1,
            "interval_max_seconds": 3,
            "burst_size": 20,
            "burst_pause_seconds": 30,
            "listing_concurrency": 6,
            "detail_concurrency": 10,
        },
    )
    reset = service.reset("jobsdb")
    assert reset.listing_concurrency == 1
    assert reset.detail_concurrency == 1


@pytest.mark.parametrize(
    "field,value",
    [
        ("listing_concurrency", 0),
        ("listing_concurrency", 11),
        ("detail_concurrency", 0),
        ("detail_concurrency", MAX_WORKER_CONCURRENCY + 1),
    ],
)
def test_schema_rejects_out_of_range_concurrency(field: str, value: int) -> None:
    payload = {
        "interval_min_seconds": 1,
        "interval_max_seconds": 3,
        "burst_size": 20,
        "burst_pause_seconds": 30,
        field: value,
    }
    with pytest.raises(ValidationError):
        ScraperPacingSettingsUpdate.model_validate(payload)


def test_settings_api_concurrency_endpoints(pacing_db) -> None:
    app = FastAPI()
    app.include_router(settings_router)
    app.dependency_overrides[get_db] = lambda: pacing_db
    client = TestClient(app)

    res = client.put(
        "/api/settings/scraper-pacing/jobsdb",
        json={
            "interval_min_seconds": 1,
            "interval_max_seconds": 2,
            "burst_size": 30,
            "burst_pause_seconds": 15,
            "listing_interval_min_seconds": 4,
            "listing_interval_max_seconds": 8,
            "listing_burst_size": 10,
            "listing_burst_pause_seconds": 30,
            "listing_concurrency": 3,
            "detail_concurrency": 6,
        },
    )
    assert res.status_code == 200
    body = res.json()
    assert body["listing_concurrency"] == 3
    assert body["detail_concurrency"] == 6

    bad = client.put(
        "/api/settings/scraper-pacing/jobsdb",
        json={
            "interval_min_seconds": 1,
            "interval_max_seconds": 2,
            "burst_size": 30,
            "burst_pause_seconds": 15,
            "detail_concurrency": 11,
        },
    )
    assert bad.status_code == 422

    polite = client.post("/api/settings/scraper-pacing/jobsdb/polite-preset")
    assert polite.status_code == 200
    assert polite.json()["listing_concurrency"] == 1
    assert polite.json()["detail_concurrency"] == 1


# ---------------------------------------------------------------------------
# 2. DispatchPlan Concurrency Freeze, Projections & Docker /dev/shm Launch Flag
# ---------------------------------------------------------------------------


def test_dispatch_plan_concurrency_and_projections() -> None:
    snapshot_with_5 = SimpleNamespace(
        readiness=SimpleNamespace(capabilities={"detail_concurrency": 5})
    )
    snapshot_over_max = SimpleNamespace(
        readiness=SimpleNamespace(capabilities={"detail_concurrency": 99})
    )
    snapshot_missing = SimpleNamespace(
        readiness=SimpleNamespace(capabilities={})
    )

    assert DispatchPlanService.detail_concurrency(cast(Any, snapshot_with_5)) == 5
    assert DispatchPlanService.detail_concurrency(cast(Any, snapshot_over_max)) == MAX_ISOLATED_WORKERS
    assert DispatchPlanService.detail_concurrency(cast(Any, snapshot_missing)) == 1

    plan = DetailRuntimePlan(
        crawl_job_id=uuid4(),
        dispatch_plan_id=uuid4(),
        dispatch_plan_fingerprint="fp-1",
        source_site="jobsdb",
        crawl_mode="headless",
        backlog_scope_kind="all",
        source_listing_crawl_job_id=None,
        classification_ids=(),
        snapshot_cutoff_at=datetime.now(timezone.utc),
        eligible_target_count=0,
        selected_target_count=0,
        selected_row_count=0,
        complete_run_cap=10,
        membership_fingerprint="mem-1",
        targets=(),
        detail_concurrency=4,
    )
    assert plan.audit_payload()["detail_concurrency"] == 4

    guidance = ManualActionGuidanceProjectionV1(
        source_site="jobsdb",
        message="Solve verification",
        resume_supported=True,
        worker_count=4,
    )
    assert guidance.worker_count == 4


def test_browser_launch_injects_disable_dev_shm_usage_without_duplicates() -> None:
    kwargs, _channel = _prepare_launch_kwargs(
        browser_channel="chromium",
        executable_path=None,
        headless=True,
    )
    assert "--disable-dev-shm-usage" in kwargs["args"]

    kwargs_existing, _channel2 = _prepare_launch_kwargs(
        browser_channel="chromium",
        executable_path=None,
        headless=True,
        extra_launch_kwargs={"args": ["--disable-dev-shm-usage", "--foo"]},
    )
    assert kwargs_existing["args"].count("--disable-dev-shm-usage") == 1
    assert "--foo" in kwargs_existing["args"]


# ---------------------------------------------------------------------------
# 3. Shared Isolated Worker Pool Primitives
# ---------------------------------------------------------------------------


def test_isolated_worker_pool_profile_paths_and_stagger() -> None:
    base = "/tmp/profiles/tasks/job-123"
    assert derive_worker_profile_path(base, 1) == base
    assert derive_worker_profile_path(base, 2) == f"{base}-w2"
    assert derive_worker_profile_path(base, 10) == f"{base}-w10"
    assert derive_worker_profile_paths(base, 3) == [
        base,
        f"{base}-w2",
        f"{base}-w3",
    ]
    assert strip_worker_profile_suffix(f"{base}-w4") == base
    assert strip_worker_profile_suffix(base) == base
    assert derive_worker_task_id("job-123", 1) == "job-123"
    assert derive_worker_task_id("job-123", 3) == "job-123-w3"
    assert clamp_worker_count(99) == 10
    assert clamp_worker_count(0) == 1
    assert worker_startup_delay_seconds(1) == 0.0
    delay_w3 = worker_startup_delay_seconds(3)
    assert 3.0 <= delay_w3 <= 6.0


def test_coordinator_stop_all_wakes_sleeping_sibling_immediately() -> None:
    async def _run() -> None:
        coordinator = IsolatedWorkerPoolCoordinator()
        token = CoordinatorCancellationToken(None, coordinator)
        assert token.cancellation_token is token

        async def _trigger() -> None:
            await asyncio.sleep(0.03)
            coordinator.signal_manual_action(
                ManualActionRequiredError(
                    source_site="jobsdb",
                    stage="detail",
                    message="Cloudflare verification",
                    blocked_url="https://hk.jobsdb.com/job/1",
                )
            )

        trigger_task = asyncio.create_task(_trigger())
        loop = asyncio.get_running_loop()
        started = loop.time()
        with pytest.raises(WorkerPoolStopped):
            await token.sleep(10.0)
        elapsed = loop.time() - started
        await trigger_task
        assert elapsed < 5.0
        assert isinstance(WorkerPoolStopped(), CrawlCancellationRequested)

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 4. Multi-Window Host Manual Action Helper
# ---------------------------------------------------------------------------


def test_host_manual_action_helper_multi_window_lifecycle(monkeypatch) -> None:
    crawl_job_id = uuid4()
    registry = LiveBrowserRegistry()
    launched_profiles: list[tuple[str, int]] = []
    closed_profiles: list[str] = []
    next_port = iter([49221, 49222, 49223])
    dead_ports: set[int] = set()

    def fake_load_payload(_db, *, crawl_job_id: UUID, crawl_job_repository):
        return {
            "source_site": "jobsdb",
            "blocked_url": "https://hk.jobsdb.com/job/999",
            "browser_channel": "chrome",
            "browser_profile_path": "/tmp/jobsdb-profile/tasks/job-multi",
            "preferred_resume_strategy": "reuse_open_browser",
            "worker_count": 3,
        }

    def fake_launcher(
        *,
        browser_channel: str,
        browser_profile_path: str,
        blocked_url: str,
        live_browser_registry: LiveBrowserRegistry,
        **_kwargs,
    ):
        port = next(next_port)
        launched_profiles.append((browser_profile_path, port))
        session = live_browser_registry.register(
            browser_channel=browser_channel,
            browser_profile_path=browser_profile_path,
            blocked_url=blocked_url,
            debug_port=port,
        )
        return session.to_dict()

    def fake_probe(session) -> bool:
        return int(session.debug_port) not in dead_ports

    def fake_close(
        *,
        browser_channel: str,
        browser_profile_path: str,
        live_browser_registry: LiveBrowserRegistry,
        **_kwargs,
    ):
        closed_profiles.append(browser_profile_path)
        live_browser_registry.remove(browser_profile_path)
        return {"matched_processes": 1, "closed_processes": 1}

    monkeypatch.setattr(helper_module, "_load_manual_action_payload", fake_load_payload)

    app = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        live_browser_registry=registry,
        browser_launcher=fake_launcher,
        close_profile_windows=fake_close,
        session_reachability_probe=fake_probe,
    )
    client = TestClient(app)

    # Open 3 isolated desktop windows
    res = client.post(
        "/manual-actions/open-browser",
        json={"crawl_job_id": str(crawl_job_id), "worker_count": 3},
    )
    assert res.status_code == 200
    body = res.json()
    assert body["requested_workers"] == 3
    assert body["ready_workers"] == 3
    assert len(body["sessions"]) == 3
    assert [p for p, _ in launched_profiles] == [
        "/tmp/jobsdb-profile/tasks/job-multi",
        "/tmp/jobsdb-profile/tasks/job-multi-w2",
        "/tmp/jobsdb-profile/tasks/job-multi-w3",
    ]
    assert len({port for _, port in launched_profiles}) == 3

    # Reuse status when all 3 live
    status = client.post(
        "/manual-actions/reuse-status",
        json={"crawl_job_id": str(crawl_job_id), "worker_count": 3},
    )
    assert status.status_code == 200
    assert status.json()["available"] is True
    assert status.json()["ready_workers"] == 3
    assert status.json()["requested_workers"] == 3

    # Partial degradation: 1 window closed -> still reports 2/3 ready
    dead_ports.add(49222)
    partial = client.post(
        "/manual-actions/reuse-status",
        json={"crawl_job_id": str(crawl_job_id), "worker_count": 3},
    )
    assert partial.status_code == 200
    assert partial.json()["ready_workers"] == 2
    assert partial.json()["requested_workers"] == 3

    # Close all profile windows cleans up base + -w2 + -w3
    closed = client.post(
        "/manual-actions/close-profile-windows",
        json={"crawl_job_id": str(crawl_job_id), "worker_count": 3},
    )
    assert closed.status_code == 200
    assert closed.json()["closed_processes"] == 3
    assert set(closed_profiles) == {
        "/tmp/jobsdb-profile/tasks/job-multi",
        "/tmp/jobsdb-profile/tasks/job-multi-w2",
        "/tmp/jobsdb-profile/tasks/job-multi-w3",
    }


# ---------------------------------------------------------------------------
# 5. JobsDB Multi-Worker Detail Pool: Isolation + Stop-All + Graceful Save + Revert
# ---------------------------------------------------------------------------


def test_jobsdb_detail_pool_stop_all_graceful_save_and_revert(monkeypatch) -> None:
    async def _run() -> None:
        crawl_job_id = str(uuid4())
        base_profile = f"/tmp/jobsdb-profiles/tasks/{crawl_job_id}"
        worker_task_ids_seen: list[str] = []
        saved_job_ids: list[str] = []
        reverted_listing_ids: list[list[str]] = []
        completed_listing_ids: list[list[str]] = []
        worker1_fetched = asyncio.Event()
        worker3_running = asyncio.Event()
        worker2_blocked = asyncio.Event()

        class FakeDetailScraper:
            def __init__(self, slot_task_id: str, slot_profile: str):
                self.slot_task_id = slot_task_id
                self.slot_profile = slot_profile

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_exc):
                return None

            async def fetch_job_detail(self, source_job_id: str, **_kwargs):
                if source_job_id == "job-1":
                    # Worker 1 finishes fetching before Stop-All fires, then saves gracefully
                    worker1_fetched.set()
                    await worker2_blocked.wait()
                    await asyncio.sleep(0.02)
                    return {"id": "job-1", "title": "Engineer 1", "company": "Acme"}
                if source_job_id == "job-2":
                    # Worker 2 waits for Worker 1 & Worker 3 to enter fetch, then hits Cloudflare challenge
                    await worker1_fetched.wait()
                    await worker3_running.wait()
                    worker2_blocked.set()
                    raise ManualActionRequiredError(
                        source_site="jobsdb",
                        stage="detail",
                        message="Cloudflare challenge",
                        blocked_url="https://hk.jobsdb.com/job/job-2",
                        resume_context={"browser_profile_path": self.slot_profile},
                    )
                if source_job_id == "job-3":
                    # Worker 3 has already marked job-3 running, then gets interrupted -> reverts to pending
                    worker3_running.set()
                    await worker2_blocked.wait()
                    raise WorkerPoolStopped()
                return {"id": source_job_id, "title": f"Job {source_job_id}"}

        def fake_detail_context(args, *, worker_index=1, **_kwargs):
            slot_task_id = derive_worker_task_id(args.crawl_job_id, worker_index)
            slot_profile = derive_worker_profile_path(base_profile, worker_index)
            worker_task_ids_seen.append(slot_task_id)
            return FakeDetailScraper(slot_task_id, slot_profile)

        class FakeCrawlRuntime:
            def load_detail_targets(self, **_kwargs):
                return SimpleNamespace(
                    selected_rows=3,
                    skipped_existing_rows=0,
                    target_rows=3,
                    targets=[
                        {
                            "listing_id": "lid-1",
                            "listing_ids": ["lid-1"],
                            "source_job_id": "job-1",
                            "source_url": "https://hk.jobsdb.com/job/job-1",
                            "category_id": 6281,
                            "category_name": "IT",
                        },
                        {
                            "listing_id": "lid-2",
                            "listing_ids": ["lid-2"],
                            "source_job_id": "job-2",
                            "source_url": "https://hk.jobsdb.com/job/job-2",
                            "category_id": 6281,
                            "category_name": "IT",
                        },
                        {
                            "listing_id": "lid-3",
                            "listing_ids": ["lid-3"],
                            "source_job_id": "job-3",
                            "source_url": "https://hk.jobsdb.com/job/job-3",
                            "category_id": 6281,
                            "category_name": "IT",
                        },
                    ],
                )

            def mark_detail_running(self, **_kwargs):
                return None

            def transition_detail_completed(self, _db, *, listing_ids, **_kwargs):
                completed_listing_ids.append(list(listing_ids))

            def mark_detail_outcome(self, *, listing_ids, status, **_kwargs):
                if status == "completed":
                    completed_listing_ids.append(list(listing_ids))

            def mark_detail_manual_action_required(self, **_kwargs):
                return None

            def mark_detail_failed(self, **_kwargs):
                return None

            def revert_detail_running_to_pending(self, *, listing_ids, **_kwargs):
                reverted_listing_ids.append(list(listing_ids))

            def record_progress(self, **_kwargs):
                return None

            def write_progress_event(self, **_kwargs):
                return None

            def record_manual_action_required(self, **_kwargs):
                return None

            def sync_job_best_effort(self, **_kwargs):
                return None

        def fake_persist(*, source_site, source_job_id, canonical, **_kwargs):
            saved_job_ids.append(source_job_id)
            _kwargs["publication"].complete(None, f"db-{source_job_id}")
            return f"db-{source_job_id}"

        monkeypatch.setattr(jobsdb_crawl, "_detail_scraper_context", fake_detail_context)
        monkeypatch.setattr(jobsdb_crawl, "_persist_seek_detail_job", fake_persist)
        monkeypatch.setattr(
            jobsdb_crawl,
            "build_jobsdb_canonical_job",
            lambda fetched, *, source_url: SimpleNamespace(
                to_dict=lambda: {"raw_data": fetched, "source_url": source_url}
            ),
        )
        monkeypatch.setattr(
            IsolatedWorkerPoolCoordinator,
            "wait_stagger",
            lambda self, *args, **kwargs: asyncio.sleep(0, result=True),
        )

        args = SimpleNamespace(
            source_site="jobsdb",
            crawl_job_id=crawl_job_id,
            crawl_mode="headless",
            source_listing_crawl_job_id=None,
            detail_statuses=["pending"],
            detail_limit=10,
            detail_concurrency=3,
            detail_pacing=None,
            detail_runtime_plan=None,
            resume_strategy="fresh_profile",
            manual_action_browser_profile_path=base_profile,
            cancellation_token=None,
            request_payload={},
            category_ids=[],
            categories="",
            skip_existing=True,
            max_pages=1,
            detail_scope="all",
        )

        with pytest.raises(ManualActionRequiredError) as exc_info:
            await jobsdb_crawl.run_detail_phase(args, cast(CrawlJobRuntime, FakeCrawlRuntime()))

        # 1. All 3 isolated worker slots started with distinct task/profile IDs
        assert set(worker_task_ids_seen) == {
            crawl_job_id,
            f"{crawl_job_id}-w2",
            f"{crawl_job_id}-w3",
        }
        # 2. Worker 1 gracefully finished saving its already-fetched detail job
        assert saved_job_ids == ["job-1"]
        assert completed_listing_ids == [["lid-1"]]
        # 3. Worker 3's unfetched running item reverted cleanly to pending
        assert ["lid-3"] in reverted_listing_ids
        # 4. Canonical base profile & worker_count=3 emitted on manual action payload
        payload = jobsdb_crawl._build_manual_action_payload(
            args, exc_info.value, crawl_phase="detail"
        )
        assert payload["browser_profile_path"] == base_profile
        assert "-w2" not in str(payload["browser_profile_path"])
        assert payload["worker_count"] == 3

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 6. OfferToday Listing Merge & LinkedIn Pacer / Concurrent Pools
# ---------------------------------------------------------------------------


def test_offertoday_listing_merge_combines_worker_results_losslessly() -> None:
    r1 = SimpleNamespace(
        observations=[SimpleNamespace(non_job_cards_observed=2)],
        condition_outcomes=[SimpleNamespace(is_complete=True, is_partial=False, stop_reason="completed")],
        gaps=[],
        ordered_job_ids=["ot-1", "ot-2"],
        accepted_job_ids={"ot-1", "ot-2"},
        deferred_job_ids=set(),
        identity_conflicts=[],
        identity_issues=[],
        supplemental_rows_observed=1,
        supplemental_job_ids=["sup-1"],
        supplemental_identity_issue_count=0,
        capped_condition_ids=[],
        is_complete=True,
        is_partial=False,
        stop_reason="completed",
    )
    r2 = SimpleNamespace(
        observations=[SimpleNamespace(non_job_cards_observed=3)],
        condition_outcomes=[SimpleNamespace(is_complete=False, is_partial=True, stop_reason="run_page_cap")],
        gaps=["gap-1"],
        ordered_job_ids=["ot-2", "ot-3"],
        accepted_job_ids={"ot-3"},
        deferred_job_ids={"ot-4"},
        identity_conflicts=[],
        identity_issues=[],
        supplemental_rows_observed=2,
        supplemental_job_ids=["sup-1", "sup-2"],
        supplemental_identity_issue_count=1,
        capped_condition_ids=["cond-2"],
        is_complete=False,
        is_partial=True,
        stop_reason="run_page_cap",
    )
    merged = ot_crawl._merge_offertoday_listing_results(
        conditions_count=2,
        worker_results=cast(Any, [r1, r2]),
    )
    assert list(merged.ordered_job_ids) == ["ot-1", "ot-2", "ot-3"]
    assert set(merged.accepted_job_ids) == {"ot-1", "ot-2", "ot-3"}
    assert merged.supplemental_rows_observed == 3
    assert list(merged.supplemental_job_ids) == ["sup-1", "sup-2"]
    assert merged.supplemental_identity_issue_count == 1
    assert list(merged.capped_condition_ids) == ["cond-2"]
    assert merged.non_job_cards_observed == 5
    assert len(merged.observations) == 2


def test_linkedin_pacer_stop_event_wakes_immediately() -> None:
    async def _run() -> None:
        stop_event = asyncio.Event()
        pacer = linkedin_flows._LinkedInPolitePacer(
            config=ResolvedDetailPacing(
                interval_min_seconds=10.0,
                interval_max_seconds=10.0,
                burst_size=5,
                burst_pause_seconds=30.0,
            ),
            enabled=True,
            stop_event=stop_event,
        )
        # First request proceeds immediately; second request sleeps 10s unless stopped
        assert await pacer.before_request() is True

        async def _signal() -> None:
            await asyncio.sleep(0.03)
            stop_event.set()

        t = asyncio.create_task(_signal())
        loop = asyncio.get_running_loop()
        started = loop.time()
        proceeded = await pacer.before_request()
        elapsed = loop.time() - started
        await t
        assert proceeded is False
        assert elapsed < 5.0

    asyncio.run(_run())


def test_linkedin_listing_pool_fans_out_multi_target_and_keeps_single_target_sequential(
    monkeypatch,
) -> None:
    async def _run() -> None:
        visited: list[str] = []

        async def fake_search_page_task(
            *,
            function_code: str | None = None,
            country_code: str = "HK",
            keyword: str | None = None,
            page: int = 1,
            **_kwargs,
        ):
            visited.append(f"{function_code}:{country_code}:{keyword or ''}:p{page}")
            await asyncio.sleep(0.01)
            if page > 1:
                return {"cards": [], "blocked": False, "status_code": 200}
            return {
                "cards": [
                    {
                        "source_job_id": f"li-{function_code}-{country_code}",
                        "title": f"Role {function_code}",
                        "company": "TestCo",
                        "location": "Hong Kong",
                        "detail_url": f"https://www.linkedin.com/jobs/view/li-{function_code}-{country_code}",
                    }
                ],
                "blocked": False,
                "status_code": 200,
            }

        monkeypatch.setattr(
            linkedin_flows,
            "fetch_linkedin_search_page_task",
            SimpleNamespace(fn=fake_search_page_task),
        )
        monkeypatch.setattr(
            IsolatedWorkerPoolCoordinator,
            "wait_stagger",
            lambda self, *args, **kwargs: asyncio.sleep(0, result=True),
        )

        # Multi-target (3 targets) with listing_concurrency=3 -> processes all 3 via isolated pool
        res_multi = await linkedin_flows.linkedin_jobs_crawl_flow.fn(
            crawl_phase="listing",
            fetch_details=False,
            max_pages=1,
            query_targets=[
                {"function_code": "it", "country_code": "HK", "keyword": "backend"},
                {"function_code": "it", "country_code": "SG", "keyword": "platform"},
                {"function_code": "fin", "country_code": "HK", "keyword": "quant"},
            ],
            listing_concurrency=3,
            enforce_pacing=False,
            sync_meilisearch=False,
            session_factory=lambda: MagicMock(),
        )
        assert res_multi["targets_run"] == 3
        assert res_multi["cards_seen"] == 3
        assert set(visited) == {
            "it:HK:backend:p1",
            "it:SG:platform:p1",
            "fin:HK:quant:p1",
        }

        # Single target with listing_concurrency=5 -> runs cleanly as single sequential worker
        visited.clear()
        res_single = await linkedin_flows.linkedin_jobs_crawl_flow.fn(
            crawl_phase="listing",
            fetch_details=False,
            max_pages=1,
            query_targets=[
                {"function_code": "it", "country_code": "HK", "keyword": "solo"},
            ],
            listing_concurrency=5,
            enforce_pacing=False,
            sync_meilisearch=False,
            session_factory=lambda: MagicMock(),
        )
        assert res_single["targets_run"] == 1
        assert res_single["cards_seen"] == 1
        assert visited == ["it:HK:solo:p1"]

    asyncio.run(_run())


def test_ctgoodjobs_detail_pool_launches_isolated_workers_for_slots_2_and_3(
    monkeypatch,
) -> None:
    async def _run() -> None:
        crawl_job_id = str(uuid4())
        spawned_slots: list[int] = []
        closed_extra_slots: list[int] = []
        saved_jobs: list[str] = []

        class FakeCTScraper(ct_crawl.CTGoodJobsBrowserPageScraper):
            def __init__(self, slot: int):
                super().__init__()
                self.slot = slot
                self.cancellation_token = None
                self.detail_pacing_controller = None

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_exc):
                if self.slot > 1:
                    closed_extra_slots.append(self.slot)
                return None

            async def fetch_page_html(self, url: str, **_kwargs):
                await asyncio.sleep(0.01)
                job_id = url.rsplit("/", 1)[-1]
                return f"<html><body><h1>{job_id}</h1></body></html>"

        primary_scraper = FakeCTScraper(1)

        def fake_build_worker(args, *, worker_index: int, **_kwargs):
            spawned_slots.append(worker_index)
            return FakeCTScraper(worker_index)

        class FakeCTRuntime:
            def load_detail_targets(self, **_kwargs):
                return SimpleNamespace(
                    selected_rows=3,
                    skipped_existing_rows=0,
                    target_rows=3,
                    targets=[
                        {
                            "listing_id": f"ct-lid-{i}",
                            "listing_ids": [f"ct-lid-{i}"],
                            "source_job_id": f"ct-job-{i}",
                            "source_url": f"https://www.ctgoodjobs.hk/job/ct-job-{i}",
                            "source_classification_id": "ctgoodjobs:001",
                            "category_id": "ctgoodjobs:001",
                            "category_name": "Accounting",
                            "raw_listing_payload": {},
                        }
                        for i in (1, 2, 3)
                    ],
                )

            def mark_detail_running(self, **_kwargs):
                return None

            def transition_detail_completed(self, _db, **_kwargs):
                return None

            def mark_detail_outcome(self, **_kwargs):
                return None

            def mark_detail_failed(self, **_kwargs):
                return None

            def revert_detail_running_to_pending(self, **_kwargs):
                return None

            def record_progress(self, **_kwargs):
                return None

            def write_progress_event(self, **_kwargs):
                return None

            def sync_job_best_effort(self, **_kwargs):
                return None

        def fake_parse_detail(html, *, url, **_kwargs):
            job_id = url.rsplit("/", 1)[-1]
            return {"source_job_id": job_id, "title": f"CT {job_id}", "company": "CT Co", "url": url}

        def fake_merge(*, detail_job, **_kwargs):
            return dict(detail_job)

        def fake_build_canonical(merged):
            return SimpleNamespace(to_dict=lambda: {"raw_data": merged, **merged})

        async def fake_persist_ct(*, canonical_job, **_kwargs):
            saved_jobs.append(canonical_job["source_job_id"])
            _kwargs["publication"].complete(None, f"db-{canonical_job['source_job_id']}")
            return f"db-{canonical_job['source_job_id']}"

        monkeypatch.setattr(ct_crawl, "_build_ctgoodjobs_worker_scraper", fake_build_worker)
        monkeypatch.setattr(ct_crawl, "_persist_ctgoodjobs_job", fake_persist_ct)
        monkeypatch.setattr(ct_crawl, "parse_detail_page", fake_parse_detail)
        monkeypatch.setattr(ct_crawl, "merge_ctgoodjobs_job", fake_merge)
        monkeypatch.setattr(
            ct_crawl,
            "build_ctgoodjobs_canonical_job",
            fake_build_canonical,
        )
        monkeypatch.setattr(
            ct_crawl,
            "_categories_by_id",
            lambda: {
                "ctgoodjobs:001": ct_crawl._PublishedCTGoodJobsCategory(
                    source_classification_id="ctgoodjobs:001",
                    ctgoodjobs_id="001",
                    name="Accounting",
                    slug="accounting",
                    url="https://jobs.ctgoodjobs.hk/jobs/accounting",
                )
            },
        )
        monkeypatch.setattr(
            ct_crawl,
            "_validate_ctgoodjobs_storage_contract",
            lambda *_a, **_kw: None,
        )
        monkeypatch.setattr(
            IsolatedWorkerPoolCoordinator,
            "wait_stagger",
            lambda self, *args, **kwargs: asyncio.sleep(0, result=True),
        )

        @asynccontextmanager
        async def _noop_slot(*_args, **_kwargs):
            yield

        monkeypatch.setattr(
            ct_crawl,
            "get_browser_worker_budget_coordinator",
            lambda: SimpleNamespace(
                acquire_slot=_noop_slot,
                release_all_for_crawl_job_sync=lambda *_a, **_k: 0,
            ),
        )

        args = SimpleNamespace(
            crawl_job_id=crawl_job_id,
            crawl_mode="headless",
            detail_statuses=["pending"],
            detail_limit=10,
            detail_concurrency=3,
            detail_pacing=None,
            detail_runtime_plan=None,
            resume_strategy="fresh_profile",
            manual_action_browser_profile_path=f"/tmp/ct-profile/tasks/{crawl_job_id}",
            cancellation_token=None,
            request_payload={},
            category_ids=[],
            categories="",
            skip_existing=True,
            max_pages=1,
            detail_scope="all",
        )

        counts = await ct_crawl._run_detail_phase(
            args,
            cast(CrawlJobRuntime, FakeCTRuntime()),
            primary_scraper,
            source_listing_crawl_job_id=None,
            detail_scope="all",
        )
        assert counts["completed"] == 3
        assert set(saved_jobs) == {"ct-job-1", "ct-job-2", "ct-job-3"}
        # Slots 2 and 3 spawned isolated browsers and closed cleanly on exit
        assert set(spawned_slots) == {2, 3}
        assert set(closed_extra_slots) == {2, 3}

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 7. Prefect Orphaned In-Process Pause Recovery & Live Detail Saved Count
# ---------------------------------------------------------------------------


def test_prefect_resume_detects_orphaned_in_process_pause_after_worker_restart() -> None:
    import httpx
    from app.workflows.prefect_runtime import PrefectOrchestrator

    flow_run_id = str(uuid4())
    calls: list[tuple[str, str, dict | None]] = []

    def _make_orchestrator(*, worker_created: str) -> PrefectOrchestrator:
        def handler(request: httpx.Request) -> httpx.Response:
            import json as _json

            body = _json.loads(request.content.decode()) if request.content else None
            calls.append((request.method, request.url.path, body))
            if request.method == "GET" and request.url.path == f"/api/flow_runs/{flow_run_id}":
                return httpx.Response(
                    200,
                    json={
                        "id": flow_run_id,
                        "state_type": "PAUSED",
                        "state_name": "Paused",
                        "work_pool_name": "crawler",
                        "start_time": "2026-12-02T01:15:41.672460Z",
                        "state": {
                            "type": "PAUSED",
                            "state_details": {"pause_reschedule": False},
                        },
                    },
                )
            if (
                request.method == "POST"
                and request.url.path == "/api/work_pools/crawler/workers/filter"
            ):
                return httpx.Response(
                    200,
                    json=[
                        {
                            "name": "ProcessWorker new",
                            "status": "ONLINE",
                            "created": worker_created,
                        }
                    ],
                )
            if (
                request.method == "POST"
                and request.url.path == f"/api/flow_runs/{flow_run_id}/set_state"
            ):
                return httpx.Response(200, json={"status": "ACCEPT"})
            if (
                request.method == "POST"
                and request.url.path == f"/api/flow_runs/{flow_run_id}/resume"
            ):
                return httpx.Response(200, json={"status": "ACCEPT"})
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(handler))
        return PrefectOrchestrator(
            api_url="http://prefect.local/api",
            enabled=True,
            http_client=client,
        )

    # Case 1: Worker recreated AFTER flow_run.start_time -> orphaned pause!
    # Must NOT call /resume; must mark Crashed and return False so caller triggers fresh run.
    orch_restarted = _make_orchestrator(worker_created="2026-12-02T02:30:08.729623Z")
    assert orch_restarted.resume_crawl_flow_run(flow_run_id) is False
    assert not any(path.endswith("/resume") for _, path, _ in calls)
    set_state_calls = [
        body for method, path, body in calls if method == "POST" and path.endswith("/set_state")
    ]
    assert len(set_state_calls) == 1
    assert set_state_calls[0] is not None
    assert set_state_calls[0]["state"]["type"] == "CRASHED"

    # Case 2: Worker existed BEFORE flow_run.start_time -> live pause; /resume proceeds normally.
    calls.clear()
    orch_healthy = _make_orchestrator(worker_created="2026-11-30T14:43:11.395816Z")
    assert orch_healthy.resume_crawl_flow_run(flow_run_id) is True
    assert any(path.endswith("/resume") for _, path, _ in calls)


def test_jobsdb_detail_snapshot_projects_saved_count_during_active_run() -> None:
    from app.services.crawl_snapshots.snapshot_presenter import build_crawl_task_snapshot
    from tests.test_crawl_task_snapshot_service import NOW, _crawl_job, _event

    event = _event({"phase": 2, "detail_ok": 170}, event_type="crawl.detail_progress")
    job = _crawl_job(
        source_site="jobsdb",
        status="manual_action_required",
        request_payload={"crawl_phase": "detail", "crawl_mode": "headless"},
        metrics={
            "detail_run_completed": 170,
            "detail_snapshot_target_count": 3000,
            "detail_snapshot_fetched_count": 170,
            "detail_snapshot_failed_count": 0,
            "detail_snapshot_unavailable_count": 6,
            "detail_snapshot_manual_action_count": 1,
            "detail_snapshot_remaining_count": 2824,
            "detail_snapshot_cutoff_at": NOW.isoformat(),
        },
    )
    snapshot = build_crawl_task_snapshot(job, event, now=NOW, events=[event])
    assert snapshot["detail_fetched_count"] == 170
    assert snapshot["detail_saved_count"] == 170
