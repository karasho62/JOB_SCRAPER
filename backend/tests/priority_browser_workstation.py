"""Optional compiled UI, Helper and real Chromium exercise on a disposable profile."""

import re
import socket
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from fastapi.testclient import TestClient

from app.host_manual_action_helper import build_host_manual_action_helper_app
from app.manual_actions import live_browser_registry
from app.scraper import ctgoodjobs_browser_page_scraper as ct
from app.scraper import jobsdb_browser_detail_scraper as jobsdb

ORIGIN = "http://127.0.0.1:10203"
TEST_URL = ORIGIN + "/2"
APP = "http://127.0.0.1:5174"
DIST = Path(__file__).resolve().parents[2] / "frontend" / "dist"


def _operator_ui(driver, api, helper, site, key, body):
    seen = []
    offline = True
    ui_errors = []

    def serve(route):
        request = route.request
        url = urlsplit(request.url)
        path = url.path
        headers = {
            "access-control-allow-origin": APP,
            "access-control-allow-methods": "GET, POST, OPTIONS",
            "access-control-allow-headers": "*",
        }
        if request.method == "OPTIONS":
            return route.fulfill(status=204, headers=headers)
        if url.netloc == "127.0.0.1:5174" and (
            path in ("/", "/vite.svg") or path.startswith("/assets/")
        ):
            file = (DIST / (path[1:] or "index.html")).resolve()
            assert file.is_relative_to(DIST)
            return route.fulfill(path=file)
        if path == "/health" and offline:
            return route.abort("connectionrefused")
        if path.startswith("/api/crawl-jobs/") or path == "/api/task-control-board":
            client = api
            path = path[4:]
        elif path == "/api/capabilities":
            return route.fulfill(
                status=200,
                json={
                    "orchestration": {
                        "enabled": True,
                        "available": True,
                        "running": True,
                        "status": "healthy",
                    }
                },
                headers=headers,
            )
        elif path in ("/health", "/manual-actions/open-browser", "/manual-actions/reuse-status"):
            client = helper
        else:
            return route.abort()
        if request.method == "POST":
            seen.append((path, request.post_data_json))
        result = client.request(
            request.method,
            path + ("?" + url.query if url.query else ""),
            content=request.post_data,
            headers={"content-type": "application/json"},
        )
        assert result.status_code == 200, (path, result.status_code)
        return route.fulfill(
            status=result.status_code,
            content_type="application/json",
            body=result.content,
            headers=headers,
        )

    workstation = driver.chromium.launch(headless=True)
    try:
        page = workstation.new_page(
            viewport={"width": 1440, "height": 900}, service_workers="block"
        )
        page.set_default_timeout(6000)
        page.on("pageerror", lambda error: ui_errors.append(type(error).__name__))
        page.route("**/*", serve)
        page.goto(APP + "/#/collection")
        page.get_by_role("tab", name="Crawl Runs").click()
        page.get_by_role("button", name=re.compile(site + ".*Manual Action", re.I)).click()
        launch = page.get_by_role("button", name="Open Verification Browser")
        page.get_by_text("Helper Offline", exact=True).wait_for()
        assert launch.is_disabled() and not seen
        offline = False
        page.get_by_role("button", name="Recheck Helper").click()
        launch.click()
        page.get_by_role("button", name="Verify Browser Ready").click()
        page.get_by_text(re.compile("session is live and ready to reuse", re.I)).wait_for()
        button = page.get_by_role("button", name="Resume with Strategy")
        button.evaluate("(button) => {button.click();button.click()}")
        page.get_by_text("Run resume requested.").wait_for()
        assert [(p, data) for p, data in seen if p.endswith("/resume")] == [
            (f"/crawl-jobs/{key}/resume", body)
        ]
        assert sum(p.endswith("/open-browser") for p, _ in seen) == 1
        assert all(
            data["crawl_job_id"] == str(key) for p, data in seen if p.startswith("/manual-actions")
        )
        assert not ui_errors
    finally:
        workstation.close()


def _exercise(api, factory, site, profile, key, body):
    from playwright.sync_api import sync_playwright

    assert (DIST / "index.html").is_file(), "Build the frontend before running the workstation test"
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    registry = live_browser_registry.LiveBrowserRegistry(
        storage_path=Path(profile).parent / "live.json"
    )
    module = jobsdb if site == "jobsdb" else ct
    scraper_class = (
        jobsdb.JobsDBBrowserDetailScraper if site == "jobsdb" else ct.CTGoodJobsBrowserPageScraper
    )

    def no_launch(**kwargs):
        raise AssertionError("The verified profile should already be open")

    with (
        sync_playwright() as driver,
        patch.object(live_browser_registry, "get_live_browser_registry", return_value=registry),
        patch.object(module, "get_live_browser_registry", return_value=registry),
        patch.object(module.settings, "manual_action_cdp_host", "127.0.0.1"),
        patch.object(ct, "CTGOODJOBS_BASE_URL", ORIGIN),
    ):
        context = driver.chromium.launch_persistent_context(
            profile,
            headless=True,
            args=["--remote-debugging-address=127.0.0.1", f"--remote-debugging-port={port}"],
        )
        try:
            context.route(
                "**/*",
                lambda route: route.fulfill(
                    body="<title>Retained verification tab</title>", content_type="text/html"
                ),
            )
            tab = context.pages[0]
            tab.goto(TEST_URL)
            other = context.new_page()
            # A registered but unreachable CDP port must fail without launching
            # another window or releasing the source. Restore the live port only
            # for the deliberate operator action in the compiled workstation.
            with socket.socket() as unreachable:
                unreachable.bind(("127.0.0.1", 0))
                registry.register(
                    browser_channel="chromium",
                    browser_profile_path=profile,
                    blocked_url=TEST_URL,
                    debug_port=unreachable.getsockname()[1],
                )
                failed = api.post(f"/crawl-jobs/{key}/resume", json=body)
                assert (
                    failed.status_code == 409 and "VERIFICATION_BRIDGE_UNAVAILABLE" in failed.text
                )
            registry.register(
                browser_channel="chromium",
                browser_profile_path=profile,
                blocked_url=TEST_URL,
                debug_port=port,
            )
            app = build_host_manual_action_helper_app(
                session_factory=factory,
                live_browser_registry=registry,
                browser_launcher=no_launch,
                process_lister=lambda: [],
            )
            with TestClient(app) as helper:
                _operator_ui(driver, api, helper, site, key, body)
            scraper = scraper_class(
                user_data_dir=profile,
                request_payload={"resume_strategy": "reuse_open_browser", "crawl_mode": "headless"},
            )
            if site == "jobsdb":
                scraper.base_url = ORIGIN
            scraper._sync_playwright = driver
            try:
                scraper._attach_to_live_browser()
                assert (
                    scraper._sync_page.title() == "Retained verification tab"
                    and not scraper._owns_cdp_tab
                )
            finally:
                scraper._sync_playwright = None
                scraper._stop_sync_runtime()
            assert len(context.pages) == 2 and tab.url == TEST_URL and not other.is_closed()
        finally:
            context.close()


def resume_in_workstation(api, factory, site, profile, key, body):
    with ThreadPoolExecutor(max_workers=1) as thread:
        thread.submit(_exercise, api, factory, site, profile, key, body).result(timeout=50)
