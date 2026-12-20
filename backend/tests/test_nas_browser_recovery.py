"""Optional loopback-only CDP lifecycle exercise with a disposable Chromium profile."""

from __future__ import annotations

import asyncio
import os
import socket
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from app.crawl_control.errors import CrawlControlError
from app.manual_actions import live_browser_registry
from app.scraper import ctgoodjobs_browser_page_scraper, jobsdb_browser_detail_scraper
from app.services.source_verification import validate_attachment


@pytest.mark.integration
@pytest.mark.parametrize("source", ["jobsdb", "ctgoodjobs"])
def test_loopback_reuse_and_detach_without_navigating_operator_tab(tmp_path, monkeypatch, source):
    if os.getenv("RUN_LOCAL_CDP_TESTS") != "1":
        pytest.skip("Opt-in Chromium loopback exercise")
    from playwright.sync_api import sync_playwright

    registry = live_browser_registry.LiveBrowserRegistry(storage_path=tmp_path / "live.json")
    module = (
        jobsdb_browser_detail_scraper if source == "jobsdb" else ctgoodjobs_browser_page_scraper
    )
    scraper_class = (
        jobsdb_browser_detail_scraper.JobsDBBrowserDetailScraper
        if source == "jobsdb"
        else ctgoodjobs_browser_page_scraper.CTGoodJobsBrowserPageScraper
    )
    for namespace in (module, live_browser_registry):
        monkeypatch.setattr(namespace, "get_live_browser_registry", lambda: registry)
    monkeypatch.setattr(module.settings, "manual_action_cdp_host", "127.0.0.1")
    profile = str(tmp_path / source)
    action = {"browser_profile_path": profile}
    scraper = scraper_class(
        user_data_dir=profile,
        request_payload={"resume_strategy": "reuse_open_browser", "crawl_mode": "headless"},
    )
    origin = "http://127.0.0.1:10203"
    if source == "jobsdb":
        scraper.base_url = origin
    else:
        monkeypatch.setattr(module, "CTGOODJOBS_BASE_URL", origin)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    registry.register(
        browser_channel="chromium",
        browser_profile_path=profile,
        blocked_url=origin,
        debug_port=port,
    )
    ready, detach = Event(), Event()

    def helper():
        with sync_playwright() as driver:
            context = driver.chromium.launch_persistent_context(
                profile,
                headless=True,
                args=["--remote-debugging-address=127.0.0.1", f"--remote-debugging-port={port}"],
            )
            try:
                page = context.pages[0]
                page.route(
                    "**/*",
                    lambda route: route.fulfill(
                        body="<title>Retained tab</title>", content_type="text/html"
                    ),
                )
                page.goto(origin)
                other = context.new_page()
                ready.set()
                assert detach.wait(25)
                assert len(context.pages) == 2
                assert not page.is_closed() and not other.is_closed()
                assert page.title() == "Retained tab"
            finally:
                context.close()

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(helper)
        try:
            if not ready.wait(12):
                future.result(timeout=1)
            validate_attachment(action)
            with pytest.raises(CrawlControlError, match="No live verification browser"):
                validate_attachment({"browser_profile_path": str(tmp_path / "unrelated")})
            scraper._sync_playwright = sync_playwright().start()
            try:
                scraper._attach_to_live_browser()
                assert scraper._sync_page.title() == "Retained tab"
                assert not scraper._owns_cdp_tab
            finally:
                scraper._stop_sync_runtime()
        finally:
            detach.set()
            future.result(timeout=12)
    with pytest.raises(CrawlControlError, match="unreachable"):
        validate_attachment(action)
    registry.mark_stale(profile)
    with pytest.raises(CrawlControlError, match="No live verification browser"):
        validate_attachment(action)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_structured_job_and_next_data_can_be_ready_without_visible_script():
    if os.getenv("RUN_LOCAL_CDP_TESTS") != "1":
        pytest.skip("Opt-in Chromium loopback exercise")
    from playwright.async_api import async_playwright

    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True)
        try:
            page = await browser.new_page()
            runner = GenericBrowserSourceRunner(source_site="wellfound")
            for selector, script in (
                ("script#__NEXT_DATA__, a[href*='/jobs/']", '<script id="__NEXT_DATA__" type="application/json">{"props":{"pageProps":{}}}</script>'),
                ("script[type='application/ld+json'], h1", '<script type="application/ld+json">{"@type":"JobPosting","description":"Ready"}</script>'),
            ):
                await page.set_content('<script type="application/ld+json">{"@type":"WebSite"}</script>')
                await page.evaluate("""s => setTimeout(()=>document.body.insertAdjacentHTML('beforeend',s),120)""",script)
                result = await asyncio.wait_for(runner._read_and_validate_page(
                    page, url="https://example.test/", status_code=200,
                    wait_selector=selector, wait_ms=0,
                ), timeout=2)
                assert script in result.html
        finally:
            await browser.close()
