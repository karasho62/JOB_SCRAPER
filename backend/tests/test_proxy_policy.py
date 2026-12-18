from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest

from app.scraper import ctgoodjobs_browser_page_scraper as browser_scraper_module
from app.scraper.access_block import PublicAccessEvidence
from app.scraper.ctgoodjobs import html_fetcher
from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper
from app.scraper.manual_action import ManualActionRequiredError
from app.scraper.proxy_rotation import (
    CTGoodJobsProxyRuntime,
    InMemoryProxyHealthService,
    ProxyLease,
    ProxyPoolApiProvider,
    ProxySelectionPolicy,
    RotatingGatewayProxyProvider,
    SourceProxyPolicy,
    SourceProxyRuntime,
    StaticProxyProvider,
    StickySessionLease,
    StickySessionProxyProvider,
    activate_ctgoodjobs_proxy_runtime,
    build_ctgoodjobs_proxy_runtime,
    build_httpx_client_kwargs,
    build_playwright_proxy_config,
    build_requests_proxy_kwargs,
    build_source_proxy_runtime,
    get_active_ctgoodjobs_proxy_runtime,
    redact_proxy_url,
)


class _MutableClock:
    def __init__(self, start: datetime) -> None:
        self.current = start

    def __call__(self) -> datetime:
        return self.current

    def advance(self, *, minutes: float = 0, seconds: float = 0) -> None:
        self.current = self.current + timedelta(minutes=minutes, seconds=seconds)


class _SequencePoolProvider:
    provider_name = "sequence_pool"

    def __init__(self, leases: list[ProxyLease]) -> None:
        self._leases = list(leases)
        self._index = 0
        self.quarantined: list[ProxyLease] = []

    async def acquire_lease(self) -> ProxyLease:
        lease = self._leases[min(self._index, len(self._leases) - 1)]
        self._index += 1
        return lease

    async def quarantine(self, lease: ProxyLease) -> None:
        self.quarantined.append(lease)


@pytest.mark.asyncio
async def test_jobsdb_sticky_session_affinity_ttl_expiry_and_rotation() -> None:
    clock = _MutableClock(datetime(2026, 7, 2, 12, 0, tzinfo=UTC))
    cfg = SimpleNamespace(
        jobsdb_proxy_mode="sticky_session",
        jobsdb_proxy_url=None,
        proxy_residential_gateway_url=(
            "http://res_user-session-{session_id}:super_secret_pass@res.example.com:8000"
        ),
        proxy_sticky_ttl_minutes=20,
        proxy_quarantine_minutes_challenge=15,
        proxy_quarantine_minutes_network=10,
    )
    runtime = build_source_proxy_runtime("jobsdb", cfg, clock=clock)

    assert runtime.enabled is True
    assert runtime.mode == "sticky_session"

    lease_1 = await runtime.acquire_lease()
    assert isinstance(lease_1, StickySessionLease)
    assert lease_1.source_site == "jobsdb"
    assert lease_1.session_id in lease_1.proxy_url
    assert "{session_id}" not in lease_1.proxy_url

    # Within TTL, subsequent requests & AsyncStealthySession share the exact same sticky lease
    clock.advance(minutes=10)
    lease_2 = await runtime.acquire_lease()
    assert lease_2 == lease_1
    assert lease_2.lease_id == lease_1.lease_id
    assert lease_2.session_id == lease_1.session_id

    # Explicit rotation emits a fresh lease_id & session_id so cf_clearance cache invalidates atomically
    rotated = await runtime.rotate_sticky_lease(reason="cf_clearance_refresh")
    assert isinstance(rotated, StickySessionLease)
    assert rotated.lease_id != lease_1.lease_id
    assert rotated.session_id != lease_1.session_id
    assert runtime.current_lease_id == rotated.lease_id

    # Advancing past TTL automatically rotates on next acquire_lease()
    clock.advance(minutes=21)
    expired_replacement = await runtime.acquire_lease()
    assert isinstance(expired_replacement, StickySessionLease)
    assert expired_replacement.lease_id != rotated.lease_id
    assert expired_replacement.session_id != rotated.session_id


@pytest.mark.asyncio
async def test_jobstreet_sg_supports_direct_and_sticky_session_and_rejects_rotating() -> None:
    direct_runtime = build_source_proxy_runtime(
        "jobstreet_sg",
        SimpleNamespace(
            jobstreet_sg_proxy_mode="direct",
            proxy_residential_gateway_url="http://u-{session_id}:p@res.example.com:8000",
        ),
    )
    assert direct_runtime.enabled is False
    assert await direct_runtime.acquire_lease() is None

    sticky_runtime = build_source_proxy_runtime(
        "jobstreet_sg",
        SimpleNamespace(
            jobstreet_sg_proxy_mode="sticky_session",
            jobstreet_sg_proxy_url="http://sg-{session_id}:secret@sg.example.com:9000",
            proxy_sticky_ttl_minutes=15,
        ),
    )
    lease = await sticky_runtime.acquire_lease()
    assert isinstance(lease, StickySessionLease)
    assert lease.source_site == "jobstreet_sg"
    assert await sticky_runtime.acquire_lease() == lease

    with pytest.raises(ValueError, match="does not allow proxy mode"):
        build_source_proxy_runtime(
            "jobstreet_sg",
            SimpleNamespace(jobstreet_sg_proxy_mode="rotating_request"),
        )


@pytest.mark.asyncio
async def test_http_429_and_403_quarantine_after_two_failures_and_evict_from_pool() -> None:
    deleted_proxies: list[str] = []
    returned_proxies = iter(
        [
            {"proxy": "http://u1:p1@10.0.0.1:8000", "https": True},
            {"proxy": "http://u1:p1@10.0.0.1:8000", "https": True},
            {"proxy": "http://u2:p2@10.0.0.2:8000", "https": True},
        ]
    )

    async def pool_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/get":
            return httpx.Response(200, json=next(returned_proxies))
        if request.url.path == "/delete":
            deleted_proxies.append(str(request.url.params.get("proxy") or ""))
            return httpx.Response(200, json={"deleted": True})
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(pool_handler)) as pool_client:
        cfg = SimpleNamespace(
            ctgoodjobs_proxy_enabled=True,
            ctgoodjobs_proxy_mode="rotating_request",
            ctgoodjobs_proxy_provider="pool_api",
            ctgoodjobs_proxy_pool_api_base_url="http://pool.internal:5010",
            ctgoodjobs_proxy_pool_get_path="/get",
            ctgoodjobs_proxy_pool_delete_path="/delete",
            ctgoodjobs_proxy_quarantine_minutes_challenge=15,
            ctgoodjobs_proxy_quarantine_minutes_network=10,
        )
        runtime = build_source_proxy_runtime("ctgoodjobs", cfg, client=pool_client)

        lease_1 = await runtime.acquire_lease()
        assert lease_1 is not None
        assert lease_1.identity == "http://***@10.0.0.1:8000"

        # 1st 429 does not quarantine yet
        await runtime.report_http_failure(stage="detail_page", lease=lease_1, status_code=429)
        assert deleted_proxies == []
        assert runtime.health_service.is_quarantined(lease_1.identity) is False

        # 2nd consecutive 403/429 MUST quarantine AND invoke pool API eviction!
        await runtime.report_http_failure(stage="detail_page", lease=lease_1, status_code=403)
        assert runtime.health_service.is_quarantined(lease_1.identity) is True
        assert deleted_proxies == ["http://u1:p1@10.0.0.1:8000"]
        assert runtime.metrics_snapshot()["proxy_quarantined_total"] == 1

        # Next acquire skips the quarantined first IP returned by pool and picks the healthy IP
        lease_2 = await runtime.acquire_lease()
        assert lease_2 is not None
        assert lease_2.identity == "http://***@10.0.0.2:8000"


@pytest.mark.asyncio
async def test_mixed_429_and_waf_challenge_quarantines_and_rotates_sticky_lease() -> None:
    clock = _MutableClock(datetime(2026, 7, 2, 12, 0, tzinfo=UTC))
    runtime = build_source_proxy_runtime(
        "jobsdb",
        SimpleNamespace(
            jobsdb_proxy_mode="sticky_session",
            proxy_residential_gateway_url="http://user-{session_id}:pw@res.example.com:8000",
            proxy_sticky_ttl_minutes=20,
        ),
        clock=clock,
    )

    lease_1 = await runtime.acquire_lease()
    assert isinstance(lease_1, StickySessionLease)

    await runtime.report_http_failure(stage="listing_page", lease=lease_1, status_code=429)
    assert runtime.active_sticky_lease == lease_1

    await runtime.report_challenge(stage="listing_page", lease=lease_1)
    assert runtime.health_service.is_quarantined(lease_1.identity, now=clock()) is True
    assert runtime.active_sticky_lease is None

    lease_2 = await runtime.acquire_lease()
    assert isinstance(lease_2, StickySessionLease)
    assert lease_2.lease_id != lease_1.lease_id
    assert lease_2.session_id != lease_1.session_id


@pytest.mark.asyncio
async def test_credentials_are_redacted_in_logs_repr_and_metadata(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret_url = "http://res_admin:ultra_secret_password@proxy.example.com:8443"
    assert redact_proxy_url(secret_url) == "http://***@proxy.example.com:8443"
    assert redact_proxy_url("user:pass@1.2.3.4:8080") == "http://***@1.2.3.4:8080"
    assert redact_proxy_url("http://1.2.3.4:8080") == "http://1.2.3.4:8080"

    static_provider = StaticProxyProvider(proxy_url=secret_url, identity="static-1")
    lease = await static_provider.acquire_lease()
    assert "ultra_secret_password" not in repr(lease)
    assert "res_admin" not in repr(lease)
    assert "ultra_secret_password" not in str(lease.metadata)

    runtime = build_source_proxy_runtime(
        "jobsdb",
        SimpleNamespace(
            jobsdb_proxy_mode="sticky_session",
            proxy_residential_gateway_url=(
                "http://res_admin-{session_id}:ultra_secret_password@proxy.example.com:8443"
            ),
            proxy_sticky_ttl_minutes=20,
        ),
    )

    with caplog.at_level(logging.INFO, logger="app.scraper.proxy_rotation"):
        sticky_lease = await runtime.acquire_lease()
        assert sticky_lease is not None
        assert "ultra_secret_password" not in repr(sticky_lease)
        assert "res_admin" not in repr(sticky_lease)
        meta = runtime.metadata()
        assert meta["sticky_proxy"] == "http://***@proxy.example.com:8443"
        assert "ultra_secret_password" not in str(meta)
        assert "res_admin" not in str(meta)

        await runtime.rotate_sticky_lease(reason="test_redaction")
        await static_provider.quarantine(lease)

    combined_logs = "\n".join(record.getMessage() for record in caplog.records)
    assert "ultra_secret_password" not in combined_logs
    assert "res_admin" not in combined_logs
    assert "http://***@proxy.example.com:8443" in combined_logs


@pytest.mark.asyncio
async def test_offertoday_rejects_rotating_pools_and_allows_direct_or_static_hk_only() -> None:
    # Global rotating residential gateway is configured, but OfferToday refuses to apply it and stays direct
    direct_runtime = build_source_proxy_runtime(
        "offertoday",
        SimpleNamespace(
            offertoday_proxy_mode="direct_or_static_only",
            offertoday_static_proxy_url=None,
            proxy_residential_gateway_url="http://user-{session_id}:pass@res.example.com:8000",
        ),
    )
    assert direct_runtime.enabled is False
    assert direct_runtime.mode == "direct_or_static_only"
    assert await direct_runtime.acquire_lease() is None

    # Explicit single static HK ISP proxy is allowed
    static_runtime = build_source_proxy_runtime(
        "offertoday",
        SimpleNamespace(
            offertoday_proxy_mode="direct_or_static_only",
            offertoday_static_proxy_url="http://hk_user:hk_pass@hk-isp.example.com:8080",
            proxy_residential_gateway_url="http://user-{session_id}:pass@res.example.com:8000",
        ),
    )
    assert static_runtime.enabled is True
    static_lease = await static_runtime.acquire_lease()
    assert static_lease is not None
    assert static_lease.redacted_proxy_url == "http://***@hk-isp.example.com:8080"

    # Rotating or sticky modes MUST raise ValueError
    with pytest.raises(ValueError, match="does not allow proxy mode"):
        build_source_proxy_runtime(
            "offertoday",
            SimpleNamespace(offertoday_proxy_mode="rotating_request"),
        )
    with pytest.raises(ValueError, match="does not allow proxy mode"):
        build_source_proxy_runtime(
            "offertoday",
            SimpleNamespace(offertoday_proxy_mode="sticky_session"),
        )
    with pytest.raises(ValueError, match="does not allow proxy mode"):
        SourceProxyPolicy(source_site="offertoday", mode="rotating_request")

    # Dynamic {session_id} template in OfferToday static URL MUST raise ValueError
    with pytest.raises(ValueError, match="session_id"):
        build_source_proxy_runtime(
            "offertoday",
            SimpleNamespace(
                offertoday_proxy_mode="direct_or_static_only",
                offertoday_static_proxy_url="http://user-{session_id}:pass@hk.example.com:8080",
            ),
        )

    # Passing a rotating pool provider to OfferToday MUST raise ValueError
    with pytest.raises(ValueError, match="strictly rejects"):
        build_source_proxy_runtime(
            "offertoday",
            SimpleNamespace(offertoday_proxy_mode="direct_or_static_only"),
            provider=ProxyPoolApiProvider(api_base_url="http://127.0.0.1:5010"),
        )
    with pytest.raises(ValueError, match="strictly rejects"):
        SourceProxyRuntime(
            source_site="offertoday",
            mode="direct_or_static_only",
            provider=RotatingGatewayProxyProvider(
                gateway_url_template="http://u-{session_id}:p@gw:8000",
                source_site="offertoday",
            ),
        )
    with pytest.raises(ValueError, match="strictly rejects"):
        SourceProxyRuntime(
            source_site="offertoday",
            mode="direct_or_static_only",
            provider=StickySessionProxyProvider(
                gateway_url_template="http://u-{session_id}:p@gw:8000",
                source_site="offertoday",
            ),
        )


def test_unified_proxy_builders_for_requests_httpx_and_playwright() -> None:
    assert build_requests_proxy_kwargs(None) == {}
    assert build_httpx_client_kwargs(None) == {}
    assert build_playwright_proxy_config(None) is None

    lease = ProxyLease(
        proxy_url="http://user%40hk:p%3Ass@res.example.com:8080",
        provider_name="sticky_residential",
        identity="jobsdb:sticky:abc",
    )
    assert build_requests_proxy_kwargs(lease) == {
        "proxies": {
            "http": "http://user%40hk:p%3Ass@res.example.com:8080",
            "https": "http://user%40hk:p%3Ass@res.example.com:8080",
        }
    }
    assert build_httpx_client_kwargs(lease) == {
        "proxy": "http://user%40hk:p%3Ass@res.example.com:8080"
    }
    assert build_playwright_proxy_config(lease) == {
        "server": "http://res.example.com:8080",
        "username": "user@hk",
        "password": "p:ss",
    }


def test_ctgoodjobs_legacy_exports_remain_compatible() -> None:
    disabled = build_ctgoodjobs_proxy_runtime(
        settings_source=SimpleNamespace(ctgoodjobs_proxy_enabled=False)
    )
    assert isinstance(disabled, CTGoodJobsProxyRuntime)
    assert isinstance(disabled, SourceProxyRuntime)
    assert disabled.enabled is False

    assert get_active_ctgoodjobs_proxy_runtime() is None
    with activate_ctgoodjobs_proxy_runtime(disabled) as active:
        assert active is disabled
        assert get_active_ctgoodjobs_proxy_runtime() is disabled
    assert get_active_ctgoodjobs_proxy_runtime() is None


@pytest.mark.asyncio
async def test_ctgoodjobs_html_fetcher_handles_source_blocked_and_access_denied_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1) source_blocked escalates immediately without wasting retries
    async def no_sleep(_self, _attempt: int) -> None:
        return None

    monkeypatch.setattr(html_fetcher.ExponentialBackoff, "wait", no_sleep)
    monkeypatch.setattr(
        html_fetcher,
        "classify_public_access_evidence",
        lambda **_kwargs: PublicAccessEvidence(
            classification="source_blocked",  # type: ignore[arg-type]
            status_code=403,
            final_url="https://jobs.ctgoodjobs.hk/jobs",
            reason="cloudflare_hard_block",
        ),
    )

    calls = 0

    async def blocked_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(403, text="Sorry, you have been blocked")

    async with httpx.AsyncClient(transport=httpx.MockTransport(blocked_handler)) as client:
        with pytest.raises(ManualActionRequiredError) as blocked_exc:
            await html_fetcher.fetch_html_document(
                "https://jobs.ctgoodjobs.hk/jobs",
                stage="category_page",
                client=client,
                max_attempts=3,
                proxy_runtime=CTGoodJobsProxyRuntime(enabled=False),
            )
    assert blocked_exc.value.classification == "source_blocked"
    assert calls == 1

    # 2) access_denied with rotating proxy quarantines bad lease and retries on next lease
    bad_lease = ProxyLease(
        proxy_url="http://u:p@10.0.0.1:8000",
        provider_name="sequence_pool",
        identity="ip-1",
    )
    good_lease = ProxyLease(
        proxy_url="http://u:p@10.0.0.2:8000",
        provider_name="sequence_pool",
        identity="ip-2",
    )
    provider = _SequencePoolProvider([bad_lease, bad_lease, good_lease])
    runtime = CTGoodJobsProxyRuntime(
        provider=provider,
        health_service=InMemoryProxyHealthService(),
        selection_policy=ProxySelectionPolicy(source_site="ctgoodjobs"),
        enabled=True,
    )

    seen_proxies: list[str | None] = []

    class _FakeHttpxClient:
        def __init__(self, *, proxy=None, **_kwargs) -> None:
            self.proxy = proxy
            seen_proxies.append(self.proxy)

        async def get(self, url: str, headers=None):
            if self.proxy == bad_lease.proxy_url:
                return SimpleNamespace(
                    status_code=403,
                    url=url,
                    text="Access denied",
                    headers={},
                    raise_for_status=lambda: None,
                )
            return SimpleNamespace(
                status_code=200,
                url=url,
                text="<html>ok</html>",
                headers={},
                raise_for_status=lambda: None,
            )

        async def aclose(self) -> None:
            return None

    monkeypatch.setattr(html_fetcher.httpx, "AsyncClient", _FakeHttpxClient)
    monkeypatch.setattr(
        html_fetcher,
        "classify_public_access_evidence",
        lambda *, status_code=None, final_url=None, **_kwargs: (
            PublicAccessEvidence(
                classification="access_denied",  # type: ignore[arg-type]
                status_code=403,
                final_url=final_url,
                reason="http_status_403",
            )
            if status_code == 403
            else None
        ),
    )

    body = await html_fetcher.fetch_html_document(
        "https://jobs.ctgoodjobs.hk/jobs",
        stage="category_page",
        max_attempts=3,
        proxy_runtime=runtime,
    )
    assert body == "<html>ok</html>"
    assert seen_proxies == [bad_lease.proxy_url, bad_lease.proxy_url, good_lease.proxy_url]
    assert provider.quarantined == [bad_lease]
    assert runtime.health_service.is_quarantined("ip-1") is True


@pytest.mark.asyncio
async def test_ctgoodjobs_browser_scraper_handles_source_blocked_and_access_denied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        browser_scraper_module,
        "classify_public_access_evidence",
        lambda **_kwargs: PublicAccessEvidence(
            classification="source_blocked",  # type: ignore[arg-type]
            status_code=403,
            final_url="https://jobs.ctgoodjobs.hk/jobs",
            reason="cloudflare_hard_block",
        ),
    )
    scraper = CTGoodJobsBrowserPageScraper(
        page_content_fetcher=lambda _url: _async_return("Sorry, you have been blocked"),
        max_attempts=2,
    )
    with pytest.raises(ManualActionRequiredError) as blocked_exc:
        await scraper.fetch_page_html("https://jobs.ctgoodjobs.hk/jobs", stage="category_page")
    assert blocked_exc.value.classification == "source_blocked"

    monkeypatch.setattr(
        browser_scraper_module,
        "classify_public_access_evidence",
        lambda **_kwargs: PublicAccessEvidence(
            classification="access_denied",  # type: ignore[arg-type]
            status_code=403,
            final_url="https://jobs.ctgoodjobs.hk/jobs",
            reason="http_status_403",
        ),
    )
    with pytest.raises(ManualActionRequiredError) as denied_exc:
        await scraper.fetch_page_html("https://jobs.ctgoodjobs.hk/jobs", stage="category_page")
    assert denied_exc.value.classification == "access_denied"


async def _async_return(value: str) -> str:
    return value


def test_ctgoodjobs_browser_scraper_loads_standard_sync_playwright() -> None:
    from playwright.sync_api import sync_playwright

    assert browser_scraper_module._load_sync_playwright() is sync_playwright


@pytest.mark.asyncio
async def test_category_list_scraper_uses_sticky_proxy_runtime_and_reports_health(
    monkeypatch,
) -> None:
    from app.scraper import category_scraper as category_scraper_module
    from app.scraper.category_scraper import CategoryListScraper

    clock = _MutableClock(datetime(2026, 7, 2, 12, 0, tzinfo=UTC))
    runtime = build_source_proxy_runtime(
        "jobstreet_sg",
        SimpleNamespace(
            jobstreet_sg_proxy_mode="sticky_session",
            jobstreet_sg_proxy_url=None,
            proxy_residential_gateway_url="http://user-{session_id}:secret@res.example.com:8000",
            proxy_sticky_ttl_minutes=20,
            proxy_quarantine_minutes_challenge=15,
            proxy_quarantine_minutes_network=10,
        ),
        clock=clock,
    )

    created_clients: list[dict[str, object]] = []
    responses = iter(
        [
            httpx.Response(
                200,
                json={"data": [{"id": "sg-1"}], "totalCount": 1, "pageSize": 32},
                request=httpx.Request("GET", "https://sg.jobstreet.com/api/jobsearch/v5/search"),
            ),
            httpx.Response(
                429,
                text="Too many requests",
                request=httpx.Request("GET", "https://sg.jobstreet.com/api/jobsearch/v5/search"),
            ),
        ]
    )

    class _FakeHttpxClient:
        def __init__(self, **kwargs) -> None:
            created_clients.append(dict(kwargs))
            self.closed = False

        async def get(self, url: str, *, params=None, headers=None) -> httpx.Response:
            return next(responses)

        async def aclose(self) -> None:
            self.closed = True

    monkeypatch.setattr(category_scraper_module.httpx, "AsyncClient", _FakeHttpxClient)

    scraper = CategoryListScraper(
        source_site="jobstreet_sg",
        proxy_runtime=runtime,
    )
    async with scraper._open_listing_client() as client:
        page1 = await scraper.fetch_page(1200, page=1, client=client)
        assert page1["totalCount"] == 1
        first_lease = runtime.active_sticky_lease
        assert first_lease is not None
        assert created_clients[0]["proxy"] == first_lease.proxy_url

        # Second request within TTL reuses the exact same sticky lease & httpx client
        with pytest.raises(ManualActionRequiredError) as exc_info:
            await scraper.fetch_page(1200, page=2, client=client)
        assert exc_info.value.classification == "ip_blocked"
        assert len(created_clients) == 1

    metrics = runtime.metrics_snapshot()
    assert metrics["proxy_requests_success"] == 1
    assert metrics["proxy_requests_http_fail"] == 1


@pytest.mark.asyncio
async def test_job_detail_scraper_uses_sticky_proxy_runtime_and_reports_health(
    monkeypatch,
) -> None:
    from app.scraper import job_detail_scraper as detail_scraper_module
    from app.scraper.job_detail_scraper import JobDetailScraper

    clock = _MutableClock(datetime(2026, 7, 2, 12, 0, tzinfo=UTC))
    runtime = build_source_proxy_runtime(
        "jobsdb",
        SimpleNamespace(
            jobsdb_proxy_mode="sticky_session",
            jobsdb_proxy_url=None,
            proxy_residential_gateway_url="http://user-{session_id}:secret@res.example.com:8000",
            proxy_sticky_ttl_minutes=20,
            proxy_quarantine_minutes_challenge=15,
            proxy_quarantine_minutes_network=10,
        ),
        clock=clock,
    )

    created_kwargs: list[dict[str, object]] = []

    class _FakeHttpxClient:
        def __init__(self, **kwargs) -> None:
            created_kwargs.append(dict(kwargs))

        async def get(self, url: str, *, headers=None, follow_redirects=True) -> httpx.Response:
            return httpx.Response(
                200,
                text="<html><body>ok</body></html>",
                request=httpx.Request("GET", url),
            )

        async def aclose(self) -> None:
            return None

    monkeypatch.setattr(detail_scraper_module.httpx, "AsyncClient", _FakeHttpxClient)
    monkeypatch.setattr(
        detail_scraper_module,
        "parse_seek_detail_page",
        lambda html, *, job_id, site_config: {"job_id": job_id, "source_site": site_config.source_site},
    )

    scraper = JobDetailScraper(source_site="jobsdb", proxy_runtime=runtime)
    detail = await scraper.fetch_job_detail("888001")
    assert detail == {"job_id": "888001", "source_site": "jobsdb"}
    assert runtime.active_sticky_lease is not None
    assert created_kwargs[0]["proxy"] == runtime.active_sticky_lease.proxy_url
    assert runtime.metrics_snapshot()["proxy_requests_success"] == 1


@pytest.mark.asyncio
async def test_jobsdb_browser_detail_scraper_injects_sticky_playwright_proxy(
    monkeypatch,
    tmp_path,
) -> None:
    from app.scraper import jobsdb_browser_detail_scraper as jobsdb_browser_module
    from app.scraper.jobsdb_browser_detail_scraper import JobsDBBrowserDetailScraper

    clock = _MutableClock(datetime(2026, 7, 2, 12, 0, tzinfo=UTC))
    runtime = build_source_proxy_runtime(
        "jobsdb",
        SimpleNamespace(
            jobsdb_proxy_mode="sticky_session",
            jobsdb_proxy_url=None,
            proxy_residential_gateway_url="http://user-{session_id}:s3cr3t@res.example.com:8000",
            proxy_sticky_ttl_minutes=20,
            proxy_quarantine_minutes_challenge=15,
            proxy_quarantine_minutes_network=10,
        ),
        clock=clock,
    )

    captured_launch: dict[str, object] = {}

    class _FakePage:
        url = "https://hk.jobsdb.com/job/123"

        def goto(self, url, **_kwargs):
            return SimpleNamespace(status=200, all_headers=lambda: {})

        def wait_for_timeout(self, _ms):
            return None

        def title(self):
            return "Engineer - JobsDB"

        def content(self):
            return "<html><body>ok</body></html>"

    class _FakeContext:
        pages = [_FakePage()]

        def set_default_navigation_timeout(self, _ms):
            return None

        def close(self):
            return None

    class _FakePlaywright:
        chromium = object()

        def stop(self):
            return None

    class _FakeSyncPlaywrightFactory:
        def start(self):
            return _FakePlaywright()

    def fake_launch_persistent_context(_chromium, **kwargs):
        captured_launch.update(kwargs)
        return SimpleNamespace(context=_FakeContext(), attempted_fallback=False)

    monkeypatch.setattr(
        "playwright.sync_api.sync_playwright",
        lambda: _FakeSyncPlaywrightFactory(),
    )
    monkeypatch.setattr(
        jobsdb_browser_module,
        "launch_persistent_context_with_fallback",
        fake_launch_persistent_context,
    )
    monkeypatch.setattr(
        jobsdb_browser_module,
        "parse_seek_detail_page",
        lambda html, *, job_id, site_config: {"job_id": job_id},
    )

    scraper = JobsDBBrowserDetailScraper(
        source_site="jobsdb",
        request_payload={"crawl_mode": "headless", "crawl_job_id": "job-proxy-1"},
        user_data_dir=str(tmp_path / "profile"),
        proxy_runtime=runtime,
    )
    async with scraper:
        result = await scraper.fetch_job_detail("123")
    assert result == {"job_id": "123"}
    extra_kwargs = captured_launch["extra_launch_kwargs"]
    assert isinstance(extra_kwargs, dict)
    assert extra_kwargs["proxy"]["server"] == "http://res.example.com:8000"
    assert extra_kwargs["proxy"]["username"].startswith("user-jobsdb-")
    assert extra_kwargs["proxy"]["password"] == "s3cr3t"
    assert runtime.metrics_snapshot()["proxy_requests_success"] == 1


@pytest.mark.asyncio
async def test_offertoday_browser_runtime_enforces_direct_or_static_only_policy(
    monkeypatch,
) -> None:
    from app.scraper.offertoday_browser_runtime import OfferTodayBrowserRuntime

    rotating_runtime = build_source_proxy_runtime(
        "linkedin",
        SimpleNamespace(
            linkedin_proxy_mode="rotating_request",
            linkedin_proxy_url="http://user-{session_id}:pass@res.example.com:8000",
        ),
    )
    with pytest.raises(ValueError, match="direct_or_static_only"):
        OfferTodayBrowserRuntime(headed=False, proxy_runtime=rotating_runtime)

    static_runtime = build_source_proxy_runtime(
        "offertoday",
        SimpleNamespace(
            offertoday_proxy_mode="direct_or_static_only",
            offertoday_static_proxy_url="http://hkuser:hkpass@hk-isp.example.com:9000",
        ),
    )
    captured_launch_kwargs: dict[str, object] = {}

    class _FakePage:
        url = "https://www.offertoday.com/hk/search"

        async def goto(self, *_args, **_kwargs):
            return None

    class _FakeContext:
        pages = [_FakePage()]

        def set_default_navigation_timeout(self, _ms):
            return None

        async def close(self):
            return None

    class _FakeBrowser:
        async def new_context(self, **_kwargs):
            return _FakeContext()

        async def close(self):
            return None

    class _FakeChromium:
        async def launch(self, **kwargs):
            captured_launch_kwargs.update(kwargs)
            return _FakeBrowser()

    class _FakeAsyncPlaywright:
        chromium = _FakeChromium()

        async def stop(self):
            return None

    class _FakeAsyncPlaywrightFactory:
        async def start(self):
            return _FakeAsyncPlaywright()

    monkeypatch.setattr(
        "playwright.async_api.async_playwright",
        lambda: _FakeAsyncPlaywrightFactory(),
    )

    runtime = OfferTodayBrowserRuntime(headed=False, proxy_runtime=static_runtime)
    async with runtime:
        assert captured_launch_kwargs["proxy"] == {
            "server": "http://hk-isp.example.com:9000",
            "username": "hkuser",
            "password": "hkpass",
        }


def test_ctgoodjobs_document_headers_follow_anti_detection_client_hint_rules(
    monkeypatch,
) -> None:
    from app.utils import anti_detection

    safari_ua = (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.3 Safari/605.1.15"
    )
    monkeypatch.setattr(anti_detection, "get_random_user_agent", lambda: safari_ua)
    safari_headers = html_fetcher.build_document_headers(referer="https://jobs.ctgoodjobs.hk/jobs")
    assert safari_headers["User-Agent"] == safari_ua
    assert safari_headers["Referer"] == "https://jobs.ctgoodjobs.hk/jobs"
    assert "sec-ch-ua" not in safari_headers

    chrome_ua = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36"
    )
    monkeypatch.setattr(anti_detection, "get_random_user_agent", lambda: chrome_ua)
    chrome_headers = html_fetcher.build_document_headers()
    assert chrome_headers["User-Agent"] == chrome_ua
    assert chrome_headers["sec-ch-ua"].startswith('"Google Chrome";v="135"')


@pytest.mark.asyncio
async def test_redact_proxy_url_and_pool_identity_edge_cases() -> None:
    slash_pw = "http://user:pa/ss@proxy.example.com:8443/path?token=secret#frag"
    assert redact_proxy_url(slash_pw) == "http://***@proxy.example.com:8443/path"

    combo_pw = "http://user:p/a#s?s@proxy.example.com:8443/v1?email=a@b.com#frag"
    assert redact_proxy_url(combo_pw) == "http://***@proxy.example.com:8443/v1"

    multi_at_pw = "http://user:p/a@ss@proxy.example.com:8443/v1?email=a@b.com"
    assert redact_proxy_url(multi_at_pw) == "http://***@proxy.example.com:8443/v1"

    query_at_with_auth = "http://user:secret@proxy.example.com:8443?email=a@b.com"
    assert redact_proxy_url(query_at_with_auth) == "http://***@proxy.example.com:8443"

    query_at_no_auth = "http://proxy.example.com:8443?email=a@b.com"
    assert redact_proxy_url(query_at_no_auth) == "http://proxy.example.com:8443"

    def pool_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            request=request,
            json={
                "proxy": "http://user:pa/ss@10.0.0.2:8080",
                "identity": "https://pool.example.com/node/1?token=raw_pool_token",
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(pool_handler)) as client:
        provider = ProxyPoolApiProvider(api_base_url="https://pool.example.com", client=client)
        lease = await provider.acquire_lease()
        assert lease.identity == "https://pool.example.com/node/1"
        assert "raw_pool_token" not in (lease.identity or "")
        assert "pa/ss" not in repr(lease)
        assert lease.redacted_proxy_url == "http://***@10.0.0.2:8080"


def test_settings_proxy_policy_and_capabilities_redact_embedded_url_credentials(
    monkeypatch,
) -> None:
    from fastapi.testclient import TestClient

    from app.api import settings as settings_api
    from app.main import app
    from app.services import runtime_capabilities_service

    monkeypatch.setattr(
        settings_api.app_settings,
        "linkedin_proxy_mode",
        "rotating_request",
        raising=False,
    )
    monkeypatch.setattr(
        settings_api.app_settings,
        "linkedin_proxy_url",
        "http://li_user:pa/ss@res.example.com:9000?api_key=leak_secret",
        raising=False,
    )

    with TestClient(app) as client:
        resp = client.get("/api/settings/proxy-policy")
        assert resp.status_code == 200
        body = resp.json()
        assert body["sources"]["linkedin"]["endpoint"] == "http://***@res.example.com:9000"
        serialized_policy = str(body)
        assert "li_user" not in serialized_policy
        assert "pa/ss" not in serialized_policy
        assert "leak_secret" not in serialized_policy

    from app.search import meilisearch_service

    monkeypatch.setattr(
        runtime_capabilities_service.settings,
        "meilisearch_url",
        "https://meili_user:meili_secret@meili.internal:7700/?token=abc",
        raising=False,
    )
    monkeypatch.setattr(
        meilisearch_service.MeilisearchSyncService,
        "is_available",
        lambda self, force_check=False: True,
    )
    monkeypatch.setattr(
        runtime_capabilities_service,
        "get_prefect_runtime_status",
        lambda: {
            "engine": "prefect",
            "enabled": True,
            "available": True,
            "running": True,
            "status": "running",
            "api_url": "https://prefect_user:prefect_secret@prefect.internal/api?token=xyz",
            "ui_url": "https://ui_user:ui_secret@prefect.internal/ui#frag",
            "work_pools": {},
            "reason": None,
        },
    )
    monkeypatch.setattr(
        runtime_capabilities_service,
        "_runtime_status",
        lambda _scope: {"available": False, "is_ready": False},
    )
    monkeypatch.setattr(
        runtime_capabilities_service,
        "_source_classification_health",
        lambda: {
            site: {"available": True, "active_top_level_count": 0}
            for site in runtime_capabilities_service.build_source_sites()
        },
    )

    runtime_capabilities_service.reset_capabilities_cache()
    try:
        scheduler = runtime_capabilities_service.get_scheduler_runtime_status()
        assert scheduler["api_url"] == "https://***@prefect.internal/api"
        assert scheduler["ui_url"] == "https://***@prefect.internal/ui"

        caps = runtime_capabilities_service.build_runtime_capabilities(use_cache=False)
        assert caps["meilisearch"]["url"] == "https://***@meili.internal:7700"
        assert caps["orchestration"]["api_url"] == "https://***@prefect.internal/api"
        assert caps["orchestration"]["ui_url"] == "https://***@prefect.internal/ui"
        assert caps["scheduler"]["api_url"] == "https://***@prefect.internal/api"
        assert caps["scheduler"]["ui_url"] == "https://***@prefect.internal/ui"
        assert caps["proxy_policy"]["sources"]["linkedin"]["endpoint"] == (
            "http://***@res.example.com:9000"
        )
        raw_caps = str(caps)
        for secret in (
            "li_user",
            "pa/ss",
            "leak_secret",
            "meili_user",
            "meili_secret",
            "prefect_user",
            "prefect_secret",
            "ui_user",
            "ui_secret",
        ):
            assert secret not in raw_caps
    finally:
        runtime_capabilities_service.reset_capabilities_cache()



