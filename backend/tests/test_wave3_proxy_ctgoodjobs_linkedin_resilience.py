"""Wave 3 regression tests for proxy bounding, CTGoodJobs guards, and LinkedIn live/JSON-LD handling."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from app.scraper.ctgoodjobs.html_fetcher import fetch_html_document
from app.scraper.ctgoodjobs_browser_page_scraper import (
    RESUME_STRATEGY_FRESH_PROFILE,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    CTGoodJobsBrowserPageScraper,
)
from app.scraper.manual_action import ManualActionRequiredError
from app.scraper.proxy_rotation import (
    InMemoryProxyHealthService,
    ProxyLease,
    SourceProxyPolicy,
    SourceProxyRuntime,
)
from app.sources.linkedin.parsers import parse_linkedin_detail_html
from app.sources.linkedin.request import fetch_linkedin_html_via_live_browser


class TargetClosedError(RuntimeError):
    """Test double matching Playwright's TargetClosedError class name."""


class _StubRegistry:
    def __init__(self, session) -> None:
        self._session = session

    def get(self, _profile: str):
        return self._session


class _StubSession:
    debug_port = 9222


def test_in_memory_proxy_health_service_bounds_records_and_keeps_quarantined() -> None:
    now = datetime(2026, 12, 18, 9, 0, tzinfo=UTC)
    service = InMemoryProxyHealthService(max_records=3)

    quarantined = ProxyLease(
        proxy_url="http://user:pass@proxy-0.example:8000",
        provider_name="rotating",
        identity="ctgoodjobs:rotating:0",
    )
    service.mark_lease_used(quarantined, now=now)
    assert service.record_challenge(quarantined, now=now, immediate=True) is True

    for index in range(1, 6):
        lease = ProxyLease(
            proxy_url=f"http://user:pass@proxy-{index}.example:8000",
            provider_name="rotating",
            identity=f"ctgoodjobs:rotating:{index}",
        )
        service.mark_lease_used(lease, now=now + timedelta(seconds=index))
        service.record_success(lease, now=now + timedelta(seconds=index))

    assert len(service._records) == 3
    assert service.is_quarantined(quarantined.identity, now=now) is True
    assert service.get_state("ctgoodjobs:rotating:1") is None
    assert service.get_state("ctgoodjobs:rotating:5") is not None


@pytest.mark.asyncio
async def test_ctgoodjobs_browser_allows_valid_detail_page_mentioning_access_denied() -> None:
    html = """
    <html>
      <head>
        <title>Security Engineer | CTgoodjobs</title>
        <script type="application/ld+json">
          {
            "@context": "https://schema.org",
            "@type": "JobPosting",
            "title": "Security Engineer",
            "description": "<p>Debug access denied and rate limit exceeded HTTP errors.</p>"
          }
        </script>
      </head>
      <body>
        <h1>Security Engineer</h1>
        <p>Troubleshoot access denied responses and verify you are human flows.</p>
      </body>
    </html>
    """

    async def fetcher(_url: str) -> str:
        return html

    scraper = CTGoodJobsBrowserPageScraper(page_content_fetcher=fetcher, max_attempts=1)
    result = await scraper.fetch_page_html(
        "https://jobs.ctgoodjobs.hk/job/987654/security-engineer",
        stage="detail_page",
    )
    assert "Security Engineer" in result


@pytest.mark.asyncio
async def test_ctgoodjobs_html_fetcher_allows_valid_category_page_mentioning_rate_limit() -> None:
    html = """
    <html>
      <head>
        <title>IT Jobs | CTgoodjobs</title>
        <script type="application/ld+json">
          {
            "@context": "https://schema.org",
            "@type": "ItemList",
            "numberOfItems": 1,
            "itemListElement": [
              {"@type": "ListItem", "url": "https://jobs.ctgoodjobs.hk/job/123456/rate-limit-specialist"}
            ]
          }
        </script>
      </head>
      <body>
        <a href="/job/123456/rate-limit-specialist">Rate Limit Exceeded &amp; Access Denied Specialist</a>
      </body>
    </html>
    """

    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=html, request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await fetch_html_document(
            "https://jobs.ctgoodjobs.hk/jobs/it",
            stage="category_page",
            client=client,
            max_attempts=1,
        )
    assert "123456" in result


@pytest.mark.asyncio
async def test_ctgoodjobs_browser_target_closed_converts_or_skips_proxy_penalty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attempts_reuse = 0

    async def failing_reuse(_url: str) -> str:
        nonlocal attempts_reuse
        attempts_reuse += 1
        raise TargetClosedError("Target page, context or browser has been closed")

    reuse_scraper = CTGoodJobsBrowserPageScraper(
        request_payload={"resume_strategy": RESUME_STRATEGY_REUSE_OPEN_BROWSER},
        page_content_fetcher=failing_reuse,
        max_attempts=3,
    )
    with pytest.raises(ManualActionRequiredError) as raised:
        await reuse_scraper.fetch_page_html(
            "https://jobs.ctgoodjobs.hk/job/123456",
            stage="detail_page",
        )
    assert raised.value.stage == "reuse_open_browser_unavailable"
    assert attempts_reuse == 1

    monkeypatch.setattr("asyncio.sleep", AsyncMock())
    runtime = SourceProxyRuntime(
        policy=SourceProxyPolicy(source_site="ctgoodjobs", mode="direct"),
    )
    runtime.enabled = True
    runtime.report_network_failure = AsyncMock()  # type: ignore[method-assign]

    async def failing_fresh(_url: str) -> str:
        raise TargetClosedError("Target page, context or browser has been closed")

    fresh_scraper = CTGoodJobsBrowserPageScraper(
        request_payload={"resume_strategy": RESUME_STRATEGY_FRESH_PROFILE},
        page_content_fetcher=failing_fresh,
        max_attempts=2,
    )
    fresh_scraper._proxy_runtime = runtime
    with pytest.raises(Exception) as fresh_raised:
        await fresh_scraper.fetch_page_html(
            "https://jobs.ctgoodjobs.hk/job/123456",
            stage="detail_page",
        )
    assert type(fresh_raised.value).__name__ == "CTGoodJobsFetchError"
    runtime.report_network_failure.assert_not_called()


@pytest.mark.asyncio
async def test_linkedin_live_browser_target_closed_raises_reuse_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakePage:
        url = "https://www.linkedin.com/jobs/view/123456"

        async def goto(self, *_args, **_kwargs):
            raise TargetClosedError("Target page, context or browser has been closed")

        async def content(self) -> str:
            return ""

        async def close(self) -> None:
            return None

    class _FakeContext:
        pages: list[Any] = []

        async def new_page(self) -> _FakePage:
            return _FakePage()

    class _FakeBrowser:
        contexts = [_FakeContext()]

    class _FakeChromium:
        async def connect_over_cdp(self, _endpoint: str) -> _FakeBrowser:
            return _FakeBrowser()

    class _FakePlaywright:
        chromium = _FakeChromium()

    class _FakeAsyncPlaywright:
        async def __aenter__(self) -> _FakePlaywright:
            return _FakePlaywright()

        async def __aexit__(self, *_args) -> None:
            return None

    monkeypatch.setattr(
        "app.manual_actions.live_browser_registry.get_live_browser_registry",
        lambda: _StubRegistry(_StubSession()),
    )
    monkeypatch.setattr(
        "app.manual_actions.live_browser_registry.is_live_browser_session",
        lambda session: session is not None,
    )
    monkeypatch.setattr(
        "playwright.async_api.async_playwright",
        lambda: _FakeAsyncPlaywright(),
    )

    with pytest.raises(RuntimeError, match="reuse_open_browser_unavailable"):
        await fetch_linkedin_html_via_live_browser(
            "https://www.linkedin.com/jobs/view/123456",
            kind="detail",
            profile_path="/tmp/linkedin-profile",
        )


def test_linkedin_detail_parser_extracts_graph_list_type_and_list_employment_type() -> None:
    html = """
    <html>
      <head>
        <script type="application/ld+json">
          {
            "@context": "https://schema.org",
            "@graph": [
              {"@type": "Organization", "name": "Acme Corp"},
              {
                "@type": ["JobPosting", "Thing"],
                "title": "Platform Engineer",
                "hiringOrganization": {"name": "Acme Corp"},
                "employmentType": ["FULL_TIME", "CONTRACT"],
                "description": "<p>Build distributed systems.</p>"
              }
            ]
          }
        </script>
      </head>
      <body>
        <h1 class="top-card-layout__title">Platform Engineer</h1>
        <a class="topcard__org-name-link">Acme Corp</a>
      </body>
    </html>
    """
    parsed = parse_linkedin_detail_html(
        html,
        source_job_id="1234567890",
        response_url="https://www.linkedin.com/jobs/view/1234567890",
        country_code="HK",
    )
    assert parsed["employment_type"] == "Full-Time, Contract"
    assert parsed["description"] == "Build distributed systems."
