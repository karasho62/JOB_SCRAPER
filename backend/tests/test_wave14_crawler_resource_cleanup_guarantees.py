"""Wave 14A regression tests for crawler Playwright and httpx resource cleanup guarantees (Refs #601)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock

import pytest

from app.scraper import ctgoodjobs_browser_page_scraper, jobsdb_browser_detail_scraper
from app.scraper.browser_launch import BrowserLaunchResult
from app.scraper.category_scraper import (
    _ProxiedHttpxListingClient,
    _VerifiedBrowserCDPListingClient,
)
from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper
from app.scraper.job_detail_scraper import JobDetailScraper
from app.scraper.jobsdb_browser_detail_scraper import JobsDBBrowserDetailScraper
from app.scraper.manual_action import RESUME_STRATEGY_REUSE_OPEN_BROWSER
from app.scraper.proxy_rotation import ProxyLease


async def test_cdp_listing_client_cancelling_connect_stops_playwright(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = SimpleNamespace(
        chromium=SimpleNamespace(
            connect_over_cdp=AsyncMock(side_effect=asyncio.CancelledError),
        ),
        stop=AsyncMock(),
    )
    monkeypatch.setattr(
        "playwright.async_api.async_playwright",
        lambda: SimpleNamespace(start=AsyncMock(return_value=driver)),
    )
    registry = SimpleNamespace(get=lambda _path: SimpleNamespace(status="live", debug_port=9222))
    client = _VerifiedBrowserCDPListingClient(
        source_site="jobsdb",
        base_url="https://hk.jobsdb.com",
        browser_profile_path="/tmp/profile",
        registry=registry,
    )

    with pytest.raises(asyncio.CancelledError):
        await client.__aenter__()

    driver.stop.assert_awaited_once()
    assert client._playwright is None
    assert client._browser is None
    assert client._context is None


async def test_cdp_listing_client_closes_owned_tab_and_runs_playwright_stop_even_on_tab_close_error() -> None:
    existing_tab = SimpleNamespace(url="about:blank", is_closed=lambda: False, close=AsyncMock())
    owned_tab = SimpleNamespace(
        url="https://hk.jobsdb.com/jobs",
        is_closed=lambda: False,
        close=AsyncMock(side_effect=RuntimeError("tab close failed")),
    )
    context = SimpleNamespace(
        pages=[existing_tab],
        new_page=AsyncMock(return_value=owned_tab),
    )

    async def _new_page() -> Any:
        context.pages.append(owned_tab)
        return owned_tab

    context.new_page = AsyncMock(side_effect=_new_page)
    driver = SimpleNamespace(stop=AsyncMock())
    client = _VerifiedBrowserCDPListingClient(
        source_site="jobsdb",
        base_url="https://hk.jobsdb.com",
        browser_profile_path="/tmp/profile",
    )
    client._playwright = cast(Any, driver)
    client._context = cast(Any, context)

    picked = await client._pick_reusable_page()
    assert picked is owned_tab

    await client.aclose()
    await client.aclose()

    owned_tab.close.assert_awaited_once()
    existing_tab.close.assert_not_awaited()
    driver.stop.assert_awaited_once()
    assert client._owned_page is None
    assert client._context is None
    assert client._playwright is None


async def test_proxied_httpx_listing_client_clears_stale_client_on_rotation_error() -> None:
    first_client = SimpleNamespace(aclose=AsyncMock(side_effect=RuntimeError("close boom")))
    proxy_runtime = SimpleNamespace(
        request_timeout_s=10.0,
        build_httpx_client_kwargs=Mock(return_value={}),
    )
    listing_client = _ProxiedHttpxListingClient(proxy_runtime=cast(Any, proxy_runtime))
    listing_client._client = cast(Any, first_client)
    listing_client._client_lease_id = "lease-1"

    new_lease = ProxyLease(
        proxy_url="http://proxy-2.local:8080",
        provider_name="test",
        identity="proxy-2",
        lease_id="lease-2",
    )
    with pytest.raises(RuntimeError, match="close boom"):
        await listing_client._ensure_client_for_lease(new_lease)

    assert listing_client._client is None
    assert listing_client._client_lease_id is None
    await listing_client.aclose()
    first_client.aclose.assert_awaited_once()


async def test_job_detail_scraper_does_not_double_close_client_when_lease_rotation_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    created_clients: list[Any] = []

    class _TrackedAsyncClient:
        def __init__(self, **_kwargs: Any) -> None:
            self.aclose = AsyncMock()
            created_clients.append(self)

    monkeypatch.setattr("app.scraper.job_detail_scraper.httpx.AsyncClient", _TrackedAsyncClient)

    leases = [
        ProxyLease(
            proxy_url="http://proxy-1.local:8080",
            provider_name="test",
            identity="p1",
            lease_id="lease-1",
        ),
        ProxyLease(
            proxy_url="http://proxy-2.local:8080",
            provider_name="test",
            identity="p2",
            lease_id="lease-2",
        ),
    ]
    call_count = 0

    async def _acquire_lease() -> ProxyLease:
        nonlocal call_count
        lease = leases[call_count]
        call_count += 1
        return lease

    def _build_kwargs(lease: ProxyLease | None) -> dict[str, Any]:
        if lease is not None and lease.lease_id == "lease-2":
            raise ValueError("invalid proxy config")
        return {}

    proxy_runtime = SimpleNamespace(
        enabled=True,
        request_timeout_s=10.0,
        acquire_lease=AsyncMock(side_effect=_acquire_lease),
        build_httpx_client_kwargs=_build_kwargs,
    )
    scraper = JobDetailScraper(source_site="jobsdb")
    scraper.min_delay = 0.0
    scraper.max_delay = 0.0
    monkeypatch.setattr(scraper, "_resolve_proxy_runtime", lambda: proxy_runtime)
    monkeypatch.setattr(scraper, "fetch_job_detail", AsyncMock(return_value=None))

    with pytest.raises(ValueError, match="invalid proxy config"):
        await scraper.fetch_multiple_jobs(["101", "102"])

    assert len(created_clients) == 1
    created_clients[0].aclose.assert_awaited_once()


@pytest.mark.parametrize(
    ("scraper_cls", "module_obj"),
    [
        (CTGoodJobsBrowserPageScraper, ctgoodjobs_browser_page_scraper),
        (JobsDBBrowserDetailScraper, jobsdb_browser_detail_scraper),
    ],
)
def test_sync_runtime_cleans_context_and_playwright_when_fresh_startup_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scraper_cls: type[CTGoodJobsBrowserPageScraper] | type[JobsDBBrowserDetailScraper],
    module_obj: Any,
) -> None:
    context = SimpleNamespace(
        pages=[],
        set_default_navigation_timeout=Mock(),
        new_page=Mock(side_effect=RuntimeError("new_page failed")),
        close=Mock(),
    )
    driver = SimpleNamespace(chromium=SimpleNamespace(), stop=Mock())
    monkeypatch.setattr(
        module_obj,
        "launch_persistent_context_with_fallback",
        lambda *_args, **_kwargs: BrowserLaunchResult(
            context=context,
            requested_channel="chrome",
            resolved_channel="chrome",
            attempted_fallback=False,
        ),
    )
    if scraper_cls is CTGoodJobsBrowserPageScraper:
        monkeypatch.setattr(
            ctgoodjobs_browser_page_scraper,
            "_load_sync_playwright",
            lambda: (lambda: SimpleNamespace(start=lambda: driver)),
        )
    else:
        monkeypatch.setattr(
            "playwright.sync_api.sync_playwright",
            lambda: SimpleNamespace(start=lambda: driver),
        )

    scraper = scraper_cls(
        user_data_dir=str(tmp_path / "profile"),
        lightweight_page_mode=False,
    )
    scraper._proxy_runtime = cast(Any, SimpleNamespace(enabled=False))

    with pytest.raises(RuntimeError, match="new_page failed"):
        scraper._start_sync_runtime()

    context.close.assert_called_once()
    driver.stop.assert_called_once()
    assert scraper._sync_context is None
    assert scraper._sync_playwright is None
    assert not scraper._runtime_started


@pytest.mark.parametrize(
    ("scraper_cls", "module_obj"),
    [
        (CTGoodJobsBrowserPageScraper, ctgoodjobs_browser_page_scraper),
        (JobsDBBrowserDetailScraper, jobsdb_browser_detail_scraper),
    ],
)
def test_sync_runtime_cleans_owned_cdp_tab_and_playwright_when_attach_aborts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scraper_cls: type[CTGoodJobsBrowserPageScraper] | type[JobsDBBrowserDetailScraper],
    module_obj: Any,
) -> None:
    existing_tab = SimpleNamespace(url="about:blank", is_closed=lambda: False, close=Mock())
    owned_tab = SimpleNamespace(url="https://example.test", is_closed=lambda: False, close=Mock())
    context = SimpleNamespace(
        pages=[existing_tab, owned_tab],
        set_default_navigation_timeout=Mock(),
        close=Mock(),
    )
    browser = SimpleNamespace(contexts=[context])
    driver = SimpleNamespace(
        chromium=SimpleNamespace(connect_over_cdp=Mock(return_value=browser)),
        stop=Mock(),
    )
    monkeypatch.setattr(
        module_obj,
        "get_live_browser_registry",
        lambda: SimpleNamespace(get=lambda _path: SimpleNamespace(status="live", debug_port=9222)),
    )
    monkeypatch.setattr(
        module_obj,
        "sync_source_tab",
        lambda _ctx, _origin: (owned_tab, True),
    )
    if scraper_cls is CTGoodJobsBrowserPageScraper:
        monkeypatch.setattr(
            ctgoodjobs_browser_page_scraper,
            "_load_sync_playwright",
            lambda: (lambda: SimpleNamespace(start=lambda: driver)),
        )
    else:
        monkeypatch.setattr(
            "playwright.sync_api.sync_playwright",
            lambda: SimpleNamespace(start=lambda: driver),
        )

    scraper = scraper_cls(
        user_data_dir=str(tmp_path / "profile"),
        request_payload={"resume_strategy": RESUME_STRATEGY_REUSE_OPEN_BROWSER},
    )
    monkeypatch.setattr(
        scraper,
        "_wait_for_timeout_with_cancellation",
        Mock(side_effect=RuntimeError("cancelled during attach settle")),
    )

    with pytest.raises(RuntimeError, match="cancelled during attach settle"):
        scraper._start_sync_runtime()

    owned_tab.close.assert_called_once()
    context.close.assert_not_called()
    existing_tab.close.assert_not_called()
    driver.stop.assert_called_once()
    assert scraper._sync_page is None
    assert scraper._sync_playwright is None
    assert not scraper._runtime_started
