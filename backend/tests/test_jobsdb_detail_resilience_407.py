"""TDD regression tests for JobsDB browser/HTTP detail scraper resilience (#407)."""

from __future__ import annotations

import json
from types import SimpleNamespace

import httpx
import pytest

from app.scraper import jobsdb_browser_detail_scraper as jobsdb_browser_module
from app.scraper.job_detail_scraper import JobDetailScraper
from app.scraper.jobsdb_browser_detail_scraper import JobsDBBrowserDetailScraper
from app.scraper.manual_action import ManualActionRequiredError
from app.scraper.proxy_rotation import ProxyLease, ProxyLeaseUnavailableError, SourceProxyRuntime


class _FakePlaywright:
    def __init__(self) -> None:
        self.chromium = SimpleNamespace()
        self.stopped = False

    def stop(self) -> None:
        self.stopped = True


class _FakeSyncPlaywright:
    def __init__(self, playwright: _FakePlaywright) -> None:
        self.playwright = playwright

    def start(self) -> _FakePlaywright:
        return self.playwright


class _ExhaustedProvider:
    provider_name = "exhausted"

    async def acquire_lease(self) -> ProxyLease:
        raise ProxyLeaseUnavailableError("no healthy lease")

    async def quarantine(self, lease: ProxyLease) -> None:
        return None


class _StaticProvider:
    provider_name = "static"

    async def acquire_lease(self) -> ProxyLease:
        return ProxyLease(
            proxy_url="http://127.0.0.1:8888",
            provider_name="static",
            identity="jobsdb:static:1",
        )

    async def quarantine(self, lease: ProxyLease) -> None:
        return None


def _valid_seek_detail_html(*, content_html: str) -> str:
    redux = {
        "jobdetails": {
            "result": {
                "job": {
                    "title": "Security Engineer",
                    "abstract": "Cloud access control",
                    "content": content_html,
                    "location": {"label": "Central", "countryCode": "HK"},
                    "workTypes": {"label": "Full-time"},
                    "salary": "HK$50,000 - HK$65,000 per month",
                    "advertiser": {"id": "100", "name": "Acme HK"},
                }
            }
        }
    }
    return (
        "<html><head><title>Security Engineer</title></head>"
        f"<body><script>window.SEEK_REDUX_DATA = {json.dumps(redux)};</script></body></html>"
    )


@pytest.mark.asyncio
async def test_jobsdb_browser_detail_proxy_unavailable_becomes_manual_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "playwright.sync_api.sync_playwright",
        lambda: _FakeSyncPlaywright(_FakePlaywright()),
    )
    runtime = SourceProxyRuntime(
        source_site="jobsdb",
        mode="sticky_session",
        provider=_ExhaustedProvider(),
        enabled=True,
    )
    scraper = JobsDBBrowserDetailScraper(
        request_payload={"crawl_job_id": "crawl-proxy-exhausted", "crawl_mode": "headless"},
        user_data_dir="/tmp/jobsdb-proxy-exhausted",
        proxy_runtime=runtime,
    )

    with pytest.raises(ManualActionRequiredError) as raised:
        async with scraper:
            pass

    assert raised.value.stage == "proxy_unavailable"
    assert raised.value.source_site == "jobsdb"


@pytest.mark.asyncio
async def test_jobsdb_browser_detail_headed_missing_display_becomes_manual_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "playwright.sync_api.sync_playwright",
        lambda: _FakeSyncPlaywright(_FakePlaywright()),
    )

    def fail_display(*_args, **_kwargs):
        raise RuntimeError(
            "BrowserType.launch_persistent_context: Looks like you launched a headed browser without having a XServer running."
        )

    monkeypatch.setattr(
        jobsdb_browser_module,
        "launch_persistent_context_with_fallback",
        fail_display,
    )

    headed_scraper = JobsDBBrowserDetailScraper(
        request_payload={"crawl_job_id": "crawl-no-display", "crawl_mode": "headed"},
        user_data_dir="/tmp/jobsdb-no-display",
    )
    with pytest.raises(ManualActionRequiredError) as raised:
        async with headed_scraper:
            pass

    assert raised.value.stage == "headed_display_unavailable"
    assert raised.value.action_type == "environment_setup"

    headless_scraper = JobsDBBrowserDetailScraper(
        request_payload={"crawl_job_id": "crawl-headless-err", "crawl_mode": "headless"},
        user_data_dir="/tmp/jobsdb-headless-err",
    )
    with pytest.raises(RuntimeError, match="without having a XServer running"):
        async with headless_scraper:
            pass


@pytest.mark.asyncio
async def test_jobsdb_browser_detail_target_closed_error_does_not_penalize_proxy() -> None:
    TargetClosedError = type("TargetClosedError", (Exception,), {})
    runtime = SourceProxyRuntime(
        source_site="jobsdb",
        mode="sticky_session",
        provider=_StaticProvider(),
        enabled=True,
    )
    lease = await runtime.acquire_lease()

    async def raise_target_closed(_url: str) -> str:
        raise TargetClosedError("Target page, context or browser has been closed")

    scraper = JobsDBBrowserDetailScraper(
        page_content_fetcher=raise_target_closed,
        proxy_runtime=runtime,
    )
    scraper._proxy_lease = lease

    with pytest.raises(TargetClosedError):
        await scraper.fetch_job_detail("123456")

    assert runtime.metrics_snapshot()["proxy_requests_network_fail"] == 0

    async def raise_timeout(_url: str) -> str:
        raise TimeoutError("Navigation timeout")

    timeout_scraper = JobsDBBrowserDetailScraper(
        page_content_fetcher=raise_timeout,
        proxy_runtime=runtime,
    )
    timeout_scraper._proxy_lease = lease

    with pytest.raises(TimeoutError):
        await timeout_scraper.fetch_job_detail("123456")

    assert runtime.metrics_snapshot()["proxy_requests_network_fail"] == 1


@pytest.mark.asyncio
async def test_jobsdb_scrapers_do_not_false_positive_access_block_on_valid_http_200_job_description() -> None:
    html = _valid_seek_detail_html(
        content_html="<p>Debug access denied and rate limit exceeded incidents for enterprise APIs.</p>"
    )
    runtime = SourceProxyRuntime(
        source_site="jobsdb",
        mode="sticky_session",
        provider=_StaticProvider(),
        enabled=True,
    )

    async def fetch_ok(_url: str) -> str:
        return html

    browser_scraper = JobsDBBrowserDetailScraper(
        page_content_fetcher=fetch_ok,
        proxy_runtime=runtime,
    )
    browser_scraper._proxy_lease = await runtime.acquire_lease()
    browser_detail = await browser_scraper.fetch_job_detail("900001")
    assert browser_detail is not None
    assert browser_detail["title"] == "Security Engineer"

    def http_200_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, request=request, text=html)

    http_scraper = JobDetailScraper(source_site="jobsdb", proxy_runtime=runtime)
    async with httpx.AsyncClient(transport=httpx.MockTransport(http_200_handler)) as client:
        http_detail = await http_scraper.fetch_job_detail("900001", client=client)

    assert http_detail is not None
    assert http_detail["title"] == "Security Engineer"
    assert runtime.metrics_snapshot()["proxy_requests_challenge"] == 0
    assert runtime.metrics_snapshot()["proxy_requests_http_fail"] == 0
    assert runtime.metrics_snapshot()["proxy_requests_success"] == 2

    # Actual HTTP 403 must still raise ManualActionRequiredError even if body has words.
    def http_403_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, request=request, text=html)

    async with httpx.AsyncClient(transport=httpx.MockTransport(http_403_handler)) as client:
        with pytest.raises(ManualActionRequiredError) as blocked:
            await http_scraper.fetch_job_detail("900001", client=client)
    assert blocked.value.classification == "ip_blocked"
