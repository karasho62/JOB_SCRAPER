"""Resource ownership tests for browser-backed Sources (ADR-0015/0016)."""

import asyncio
from pathlib import Path
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper
from app.scraper.jobsdb_browser_detail_scraper import JobsDBBrowserDetailScraper
from app.scraper.offertoday_browser_runtime import OfferTodayBrowserRuntime
from app.sources.connectors.browser_runner import GenericBrowserSourceRunner


@pytest.mark.parametrize("scraper_cls", [JobsDBBrowserDetailScraper, CTGoodJobsBrowserPageScraper])
async def test_cancelled_startup_stops_playwright_on_the_launch_thread(scraper_cls):
    scraper = scraper_cls()
    ready = asyncio.Event()
    loop = asyncio.get_running_loop()
    release = threading.Event()
    threads = []

    def launch():
        threads.append(threading.get_ident())
        loop.call_soon_threadsafe(ready.set)
        assert release.wait(timeout=5)
        scraper._sync_playwright = SimpleNamespace(
            stop=lambda: threads.append(threading.get_ident())
        )
        scraper._sync_context = SimpleNamespace(
            close=Mock(side_effect=RuntimeError("close failed"))
        )
        scraper._runtime_started = True

    scraper._start_sync_runtime = launch
    task = asyncio.create_task(scraper.__aenter__())
    await asyncio.wait_for(ready.wait(), timeout=5)
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(threads) == 2 and threads[0] == threads[1] != threading.get_ident()
    assert scraper._executor is scraper._sync_context is scraper._sync_playwright is None
    assert not scraper._runtime_started


async def test_offertoday_cancelled_context_creation_stops_owned_browser(monkeypatch):
    browser = SimpleNamespace(
        new_context=AsyncMock(side_effect=asyncio.CancelledError), close=AsyncMock()
    )
    driver = SimpleNamespace(
        chromium=SimpleNamespace(launch=AsyncMock(return_value=browser)), stop=AsyncMock()
    )
    monkeypatch.setattr(
        "playwright.async_api.async_playwright",
        lambda: SimpleNamespace(start=AsyncMock(return_value=driver)),
    )
    runtime = OfferTodayBrowserRuntime(headed=False)
    with pytest.raises(asyncio.CancelledError):
        await runtime.start()
    browser.close.assert_awaited_once()
    driver.stop.assert_awaited_once()
    assert runtime._playwright is runtime._browser is None


async def test_offertoday_cleanup_continues_after_context_close_failure():
    runtime = OfferTodayBrowserRuntime(headed=False)
    runtime._runtime_started = runtime._owns_browser = runtime._owns_context = True
    runtime._context = SimpleNamespace(close=AsyncMock(side_effect=RuntimeError("close failed")))
    browser = runtime._browser = SimpleNamespace(close=AsyncMock())
    driver = runtime._playwright = SimpleNamespace(stop=AsyncMock())
    with pytest.raises(RuntimeError, match="close failed"):
        await runtime.stop()
    await runtime.stop()
    browser.close.assert_awaited_once()
    driver.stop.assert_awaited_once()
    assert runtime._context is runtime._browser is runtime._playwright is None
    assert not runtime._runtime_started


async def test_fresh_headed_profiles_never_reuse_the_manual_session(tmp_path):
    host_profile = tmp_path / "host"
    host_profile.mkdir()
    (host_profile / "session").write_text("operator")
    workers = [
        GenericBrowserSourceRunner(
            source_site="robert_walters",
            crawl_mode="headed",
            worker_index=i,
            browser_profile_path=str(host_profile),
        )
        for i in (1, 2)
    ]
    paths = [Path(worker._resolve_profile_dir()) for worker in workers]
    assert paths[0] != paths[1] and all(not (path / "session").exists() for path in paths)
    for worker in workers:
        await worker.close()
    assert all(not path.exists() for path in paths)
    assert (host_profile / "session").read_text() == "operator"


async def test_interrupted_generic_close_still_releases_slot_and_profile():
    runner = GenericBrowserSourceRunner(source_site="jump_mingpao")
    profile = Path(runner._resolve_profile_dir())
    runner._context = SimpleNamespace(close=AsyncMock(side_effect=asyncio.CancelledError))
    slot = runner._slot_cm = SimpleNamespace(__aexit__=AsyncMock())
    driver = runner._pw_ctx = SimpleNamespace(__aexit__=AsyncMock())
    with pytest.raises(asyncio.CancelledError):
        await runner.close()
    await runner.close()
    slot.__aexit__.assert_awaited_once()
    driver.__aexit__.assert_awaited_once()
    assert not profile.exists()


async def test_next_pagination_retains_position_and_resets_on_query_change():
    class Page:
        url = "about:blank"
        loads = 0
        position = 1

        async def goto(self, url, **kwargs):
            self.url, self.position = url, 1
            self.loads += 1

        def locator(self, selector):
            assert selector == "a.next"
            return self

        def filter(self, **kwargs):
            return SimpleNamespace(count=AsyncMock(return_value=0))

        async def count(self):
            return 1

        @property
        def first(self):
            return self

        async def click(self, **kwargs):
            self.position += 1

        async def content(self):
            return f"Jobs on page {self.position}"

    page = Page()
    runner = GenericBrowserSourceRunner(source_site="jump_mingpao")
    context = runner._context = SimpleNamespace(
        new_page=AsyncMock(return_value=page), close=AsyncMock()
    )
    for query, target in (("IT", 2), ("IT", 3), ("IT", 4), ("HR", 2)):
        result = await runner.click_pagination_item(
            base_url=f"https://example.test/jobs?q={query}",
            item_selectors=("a.next",),
            target_page=target,
            wait_ms=0,
        )
        assert result.html == f"Jobs on page {target}"
    await runner.close()
    context.new_page.assert_awaited_once()
    context.close.assert_awaited_once()
    assert page.loads == 2


async def test_worker_failure_stops_siblings_after_their_inflight_write():
    from app.scraper.isolated_worker_pool import IsolatedWorkerPoolCoordinator, run_worker_io

    pool = IsolatedWorkerPoolCoordinator()
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    release = threading.Event()
    events = []

    def commit():
        assert threading.get_ident() != owner
        loop.call_soon_threadsafe(started.set)
        assert release.wait(timeout=5)
        events.append("committed")

    async def worker(index):
        if index == 1:
            await started.wait()
            raise ValueError("broken listing")
        try:
            await run_worker_io(commit)
        finally:
            events.append("closed")

    owner = threading.get_ident()
    run = asyncio.create_task(pool.run_workers(worker, 2))
    await asyncio.wait_for(pool.stop_event.wait(), timeout=5)
    assert not run.done() and events == []
    release.set()
    with pytest.raises(ValueError, match="broken listing") as exc:
        await run
    assert pool.first_unexpected_error is exc.value
    assert events == ["committed", "closed"]


async def test_single_cancel_poll_stops_all_waiting_workers_off_loop():
    from app.scraper.isolated_worker_pool import IsolatedWorkerPoolCoordinator

    pool = IsolatedWorkerPoolCoordinator()
    owner = threading.get_ident()
    checks = []
    closed = set()

    def cancelled():
        checks.append(threading.get_ident())
        return len(checks) == 2

    async def worker(index):
        try:
            await asyncio.Event().wait()
        finally:
            closed.add(index)

    await asyncio.wait_for(pool.run_workers(worker, 8, cancel_check=cancelled), timeout=5)
    assert pool.cancelled and len(checks) == 2 and owner not in checks
    assert closed == set(range(1, 9))


@pytest.mark.parametrize("failure", [RuntimeError("provider failed"), asyncio.CancelledError()])
async def test_enrichment_flushes_partial_batch_on_failure(monkeypatch, failure):
    from uuid import uuid4

    from app.workflows import enrichment_flows

    key = str(uuid4())
    db = Mock()
    sync = Mock(return_value={"synced_count": 1, "job_ids": [key]})

    async def execute(*args, meilisearch_sync_buffer, **kwargs):
        meilisearch_sync_buffer.add(key)
        raise failure

    monkeypatch.setattr(enrichment_flows.EnrichmentRunService, "execute_run", execute)
    monkeypatch.setattr(enrichment_flows, "sync_meilisearch_task", sync)
    factory = Mock(return_value=db)
    with pytest.raises(type(failure)):
        await enrichment_flows.job_enrichment_run_flow.fn("test", session_factory=factory)
    db.close.assert_called_once()
    sync.assert_called_once_with([key], session_factory=factory)


async def test_posts_never_attach_to_jobs_profile(monkeypatch):
    from app.leads import discovery
    from app.manual_actions import live_browser_registry

    registry = Mock()
    registry.get.return_value = None
    monkeypatch.setattr(live_browser_registry, "get_live_browser_registry", lambda: registry)
    social = "/tmp/profiles/linkedin-social-browser-profile"
    jobs = "/tmp/profiles/linkedin-browser-profile"
    monkeypatch.setattr(discovery, "resolve_linkedin_social_browser_profile_path", lambda: social)
    url = "https://www.linkedin.com/posts/short"
    assert await discovery.fetch_public_post_via_live_browser(url, profile_path=jobs) == (
        None,
        "no_live_browser",
    )
    registry.get.assert_not_called()
    assert await discovery.fetch_public_post_via_live_browser(url) == (None, "no_live_browser")
    registry.get.assert_called_once_with(social)


async def test_repeated_cancel_cannot_release_a_browser_slot_before_its_commit(monkeypatch):
    from app.scraper.browser_worker_budget import GlobalBrowserWorkerBudgetCoordinator

    budget = GlobalBrowserWorkerBudgetCoordinator()
    started = asyncio.Event()
    gate = threading.Event()
    loop = asyncio.get_running_loop()
    caller = threading.get_ident()
    events = []

    def insert(**kwargs):
        assert threading.get_ident() != caller
        loop.call_soon_threadsafe(started.set)
        assert gate.wait(timeout=5)
        events.append(("committed", kwargs["lease_id"]))
        return True, 1, 1, True

    def release(key):
        assert threading.get_ident() != caller
        events.append(("released", key))

    monkeypatch.setattr(budget, "_try_acquire_or_enqueue_sync", insert)
    monkeypatch.setattr(budget, "_release_sync", release)

    async def acquire():
        async with budget.acquire_slot(source_site="jobsdb", crawl_job_id="test-slot"):
            pytest.fail("Cancelled acquisition must not launch a browser")

    task = asyncio.create_task(acquire())
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        for _ in range(3):
            task.cancel()
            await asyncio.sleep(0)
        assert not task.done() and not events
    finally:
        gate.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=3)
    assert [step for step, _ in events] == ["committed", "released"]
    assert events[0][1] == events[1][1]


async def test_standalone_worker_startup_error_joins_inflight_persistence():
    from app.scraper.isolated_worker_pool import IsolatedWorkerPoolCoordinator

    coordinator = IsolatedWorkerPoolCoordinator()
    save_started = asyncio.Event()
    saved = []

    async def worker(index, profile):
        if index == 2:
            await save_started.wait()
            raise RuntimeError("browser startup failed")
        save_started.set()
        await coordinator.stop_event.wait()
        await asyncio.sleep(0)
        saved.append(profile)

    await asyncio.wait_for(coordinator.run_slots(worker, [(1, "/first"), (2, "/second")]), 3)
    assert saved == ["/first"]
    assert str(coordinator.first_unexpected_error) == "browser startup failed"


async def test_manual_pause_wakes_siblings_before_the_reporting_browser_closes():
    from app.scraper.isolated_worker_pool import IsolatedWorkerPoolCoordinator
    from app.scraper.manual_action import ManualActionRequiredError

    pool = IsolatedWorkerPoolCoordinator()
    active, closed = asyncio.Event(), asyncio.Event()
    pause = Mock(spec=ManualActionRequiredError)
    drained = []

    async def worker(index):
        if index == 1:
            await active.wait()
            pool.signal_manual_action(pause)
            await closed.wait()
            drained.append(index)
            return
        try:
            active.set()
            await asyncio.Event().wait()
        finally:
            closed.set()
            drained.append(index)

    await asyncio.wait_for(pool.run_workers(worker, 2), timeout=2)
    assert pool.first_manual_action is pause and not pool.cancelled
    assert drained == [2, 1]


@pytest.mark.parametrize("kind", ["generic", "offertoday"])
async def test_repeated_cancel_does_not_abandon_async_browser_close(kind):
    closing, allow_exit = asyncio.Event(), asyncio.Event()
    calls = []

    async def close():
        closing.set()
        await allow_exit.wait()
        calls.append("closed")

    if kind == "generic":
        browser = GenericBrowserSourceRunner(source_site="jump_mingpao")
        browser._context = SimpleNamespace(close=close)
        cleanup = browser.close()
    else:
        browser = OfferTodayBrowserRuntime(headed=False)
        browser._owns_context = True
        browser._context = SimpleNamespace(close=close)
        cleanup = browser.stop()

    task = asyncio.create_task(cleanup)
    await asyncio.wait_for(closing.wait(), timeout=2)
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    allow_exit.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls == ["closed"]


@pytest.mark.parametrize("status,debug_port", [
    ("stale", 9933), ("live", 0), ("live", 65536), ("live", "invalid"),
])
async def test_invalid_live_registrations_never_connect(monkeypatch, status, debug_port):
    owner = threading.get_ident()

    def get(_path):
        assert threading.get_ident() != owner
        return SimpleNamespace(status=status, debug_port=debug_port)

    monkeypatch.setattr(
        "app.sources.connectors.browser_runner.get_live_browser_registry",
        lambda: SimpleNamespace(get=get),
    )
    runner = GenericBrowserSourceRunner(source_site="jump_mingpao", reuse_open_browser=True)
    connect = AsyncMock()
    runner._playwright = SimpleNamespace(chromium=SimpleNamespace(connect_over_cdp=connect))
    assert not await runner._try_attach_live_cdp("/operator/profile")
    connect.assert_not_called()


async def test_cdp_requires_a_verified_context(monkeypatch):
    monkeypatch.setattr(
        "app.sources.connectors.browser_runner.get_live_browser_registry",
        lambda: SimpleNamespace(get=lambda _: SimpleNamespace(status="live", debug_port=9333)),
    )
    runner = GenericBrowserSourceRunner(source_site="jump_mingpao", reuse_open_browser=True)
    browser = SimpleNamespace(contexts=[], new_context=AsyncMock())
    connect = AsyncMock(return_value=browser)
    runner._playwright = SimpleNamespace(chromium=SimpleNamespace(connect_over_cdp=connect))
    assert not await runner._try_attach_live_cdp("/operator/profile")
    browser.new_context.assert_not_called()
    assert not runner._attached_over_cdp and runner._context is None


async def test_cdp_work_tab_with_stale_js_results_is_never_read_as_the_first_page():
    base_url = "https://example.test/jobs"
    runner = GenericBrowserSourceRunner(source_site="jump_mingpao", reuse_open_browser=True)
    unrelated = SimpleNamespace(
        url=base_url + "?page=4", content=AsyncMock(return_value="other query"), close=AsyncMock()
    )
    page = SimpleNamespace(
        url=base_url, content=AsyncMock(return_value="page 4"),
        goto=AsyncMock(return_value=None), close=AsyncMock(),
    )

    async def goto(url, **_kwargs):
        assert url == base_url
        page.content.return_value = "fresh page 1"

    page.goto.side_effect = goto
    runner._attached_over_cdp = runner._cdp_work_page_owned = True
    runner._context = SimpleNamespace(pages=[unrelated, page])
    runner._cdp_work_page = runner._pagination_page = page
    runner._pagination_base_url = base_url
    runner._pagination_position = 4
    result = await runner.fetch_page(base_url, wait_ms=0)
    assert result.html == "fresh page 1"
    assert not runner.can_continue_pagination(base_url, 5)
    await runner.close()
    page.goto.assert_awaited_once()
    page.close.assert_awaited_once()
    unrelated.content.assert_not_called()
    unrelated.close.assert_not_called()


@pytest.mark.parametrize("scraper_cls", [JobsDBBrowserDetailScraper, CTGoodJobsBrowserPageScraper])
def test_borrowed_context_only_closes_a_worker_created_tab(scraper_cls):
    from app.manual_actions.browser_tabs import sync_source_tab

    scraper = scraper_cls()
    unseen = SimpleNamespace(url="https://hk.jobsdb.com.example.org/", close=Mock())
    tab = SimpleNamespace(url="about:blank", close=Mock())
    context = SimpleNamespace(pages=[unseen], new_page=Mock(return_value=tab), close=Mock())
    scraper._sync_browser = SimpleNamespace(contexts=[context], close=Mock())
    scraper._sync_context = context
    scraper._sync_page, scraper._owns_cdp_tab = sync_source_tab(context, "https://hk.jobsdb.com")
    context.pages.append(tab)
    scraper._stop_sync_runtime()
    tab.close.assert_called_once()
    context.close.assert_not_called()
    unseen.close.assert_not_called()


def test_linkedin_tabs_exclude_unrelated_sites_messages_and_the_other_profile():
    from app.manual_actions.browser_tabs import linkedin_tab

    unrelated = [
        SimpleNamespace(url="https://example.com/?linkedin.com/jobs"),
        SimpleNamespace(url="https://www.linkedin.com/messaging/"),
        SimpleNamespace(url="https://www.linkedin.com.example.com/jobs"),
        SimpleNamespace(url="https://www.linkedin.com/jobs", is_closed=lambda: True),
    ]
    context = SimpleNamespace(pages=unrelated)
    assert linkedin_tab(context, "jobs") is linkedin_tab(context, "social") is None
    social = SimpleNamespace(url="https://www.linkedin.com/feed/")
    job = SimpleNamespace(url="https://hk.linkedin.com/jobs-guest/jobs/api/jobPosting/99")
    context.pages.extend([social, job])
    assert linkedin_tab(context, "jobs") is job
    assert linkedin_tab(context, "social") is social


def test_dom_polling_keeps_the_last_cancel_check_without_polling_postgres_at_10hz():
    from app.scraper.browser_wait import wait_for_page

    page = SimpleNamespace(wait_for_timeout=Mock())
    token = SimpleNamespace(raise_if_cancelled=Mock())
    ready = Mock(return_value=False)
    wait_for_page(page, token, 3000, ready=ready)
    assert ready.call_count == page.wait_for_timeout.call_count == 30
    assert token.raise_if_cancelled.call_count == 7

    token.raise_if_cancelled.reset_mock()
    wait_for_page(page, token, 3000, ready=Mock(side_effect=[False, True]))
    assert token.raise_if_cancelled.call_count == 2


def _test_budget(monkeypatch):
    from app.scraper.browser_worker_budget import GlobalBrowserWorkerBudgetCoordinator

    budget = GlobalBrowserWorkerBudgetCoordinator()
    budget._heartbeat_interval_seconds = 0.01
    monkeypatch.setattr(budget, "_try_acquire_or_enqueue_sync", Mock(return_value=(True, 1, 1, True)))
    monkeypatch.setattr(budget, "_release_sync", Mock())
    return budget


async def test_missing_slot_fails_the_pool_and_waits_for_sibling_cleanup(monkeypatch):
    from app.scraper.browser_worker_budget import BrowserWorkerLeaseLost
    from app.scraper.isolated_worker_pool import IsolatedWorkerPoolCoordinator

    coordinator = IsolatedWorkerPoolCoordinator()
    budget = _test_budget(monkeypatch)
    started = asyncio.Event()
    closed = set()
    monkeypatch.setattr(budget, "_heartbeat_sync", Mock(return_value=False))

    async def worker(index):
        try:
            if index == 1:
                await started.wait()
                async with budget.acquire_slot(
                    source_site="jobsdb", crawl_job_id="lost", coordinator=coordinator,
                ):
                    await asyncio.Event().wait()
            else:
                started.set()
                await asyncio.Event().wait()
        finally:
            closed.add(index)

    with pytest.raises(BrowserWorkerLeaseLost):
        await asyncio.wait_for(coordinator.run_workers(worker, 2), timeout=2)
    assert closed == {1, 2}
    assert coordinator.should_stop() and not coordinator.cancelled
    budget._release_sync.assert_called_once()


async def test_transient_heartbeat_failure_retries_within_the_confirmed_lease(monkeypatch):
    budget = _test_budget(monkeypatch)
    renewed = asyncio.Event()
    loop = asyncio.get_running_loop()
    calls = []

    def renew(_lease_id):
        calls.append(True)
        if len(calls) == 1:
            return None
        loop.call_soon_threadsafe(renewed.set)
        return True

    monkeypatch.setattr(budget, "_heartbeat_sync", renew)
    async with budget.acquire_slot(source_site="ctgoodjobs", crawl_job_id="transient"):
        await asyncio.wait_for(renewed.wait(), timeout=2)
    assert len(calls) >= 2
    budget._release_sync.assert_called_once()


async def test_stuck_heartbeat_stops_work_at_expiry_before_late_database_cleanup(monkeypatch):
    from app.scraper.browser_worker_budget import BrowserWorkerLeaseLost

    budget = _test_budget(monkeypatch)
    budget._lease_ttl_seconds = 0.12
    stalled = threading.Event()
    release = threading.Event()
    halted = asyncio.Event()

    def renew(_lease_id):
        stalled.set()
        assert release.wait(timeout=4)
        return True

    async def run():
        async with budget.acquire_slot(source_site="jobsdb", crawl_job_id="stall"):
            try:
                await asyncio.Event().wait()
            finally:
                halted.set()

    monkeypatch.setattr(budget, "_heartbeat_sync", renew)
    task = asyncio.create_task(run())
    try:
        await asyncio.wait_for(halted.wait(), timeout=2)
        assert stalled.is_set() and not task.done()
        budget._release_sync.assert_not_called()
    finally:
        release.set()
    with pytest.raises(BrowserWorkerLeaseLost):
        await asyncio.wait_for(task, timeout=2)
    budget._release_sync.assert_called_once()


async def test_manual_browser_wait_releases_owned_waiter_when_operator_cancels():
    from app.services.crawl_cancellation_token import CrawlCancellationRequested
    from scripts import offertoday_standalone_crawl as crawl

    started = asyncio.Event()
    closed = asyncio.Event()
    loop = threading.get_ident()
    events = []
    checks = []

    async def wait_for_url(*_args, **_kwargs):
        try:
            started.set()
            await asyncio.Event().wait()
        finally:
            closed.set()

    def write(**event):
        events.append((threading.get_ident(), event["event_type"]))

    def cancel():
        checks.append(threading.get_ident())
        if len(checks) > 1:
            raise CrawlCancellationRequested("operator request")

    page = SimpleNamespace(url="https://example.org" + crawl._WAF_CHALLENGE_PATH, wait_for_url=wait_for_url)
    with pytest.raises(CrawlCancellationRequested):
        await asyncio.wait_for(
            crawl._check_and_handle_waf_challenge(
                page, headed=True, crawl_job_id="synthetic",
                crawl_runtime=SimpleNamespace(write_progress_event=write),
                cancellation_token=SimpleNamespace(raise_if_cancelled=cancel),
            ),
            timeout=3,
        )
    assert started.is_set() and closed.is_set()
    assert [event for _, event in events] == ["waf.challenge"]
    assert all(thread != loop for thread, _ in events)
    assert checks and loop not in checks
