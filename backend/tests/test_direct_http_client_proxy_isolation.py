"""Regression tests ensuring direct-mode HTTP clients ignore OS/env proxies."""

from __future__ import annotations

import httpx
import pytest

from app.scraper.category_scraper import CategoryListScraper
from app.scraper.http_clients import CrawlHttpClients
from app.scraper.job_detail_scraper import JobDetailScraper
from app.scraper.proxy_rotation import SourceProxyRuntime
from app.sources.seek import request as seek_request


@pytest.mark.asyncio
async def test_category_scraper_direct_client_ignores_env_socks_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "socks5h://127.0.0.1:7890")

    direct_runtime = SourceProxyRuntime(source_site="jobsdb", mode="direct", enabled=False)
    scraper = CategoryListScraper(source_site="jobsdb", proxy_runtime=direct_runtime)

    async with scraper._open_listing_client() as client:
        assert isinstance(client, httpx.AsyncClient)
        assert client._trust_env is False


@pytest.mark.asyncio
async def test_job_detail_scraper_direct_clients_ignore_env_socks_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "socks5h://127.0.0.1:7890")

    captured_trust_env: list[bool] = []
    real_async_client = httpx.AsyncClient

    def recording_client(*args, **kwargs):
        captured_trust_env.append(kwargs.get("trust_env", True))
        return real_async_client(
            *args,
            transport=httpx.MockTransport(
                lambda request: httpx.Response(
                    404,
                    request=request,
                    text="<html><title>404 Page Not Found</title></html>",
                )
            ),
            **kwargs,
        )

    monkeypatch.setattr(httpx, "AsyncClient", recording_client)
    direct_runtime = SourceProxyRuntime(source_site="jobsdb", mode="direct", enabled=False)
    scraper = JobDetailScraper(source_site="jobsdb", proxy_runtime=direct_runtime)

    assert await scraper.fetch_job_detail("999001") is None
    assert await scraper.fetch_multiple_jobs(["999001"]) == []
    assert captured_trust_env == [False, False]


@pytest.mark.asyncio
async def test_seek_request_helpers_ignore_env_socks_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "socks5h://127.0.0.1:7890")

    captured_trust_env: list[bool] = []
    real_async_client = httpx.AsyncClient

    def recording_client(*args, **kwargs):
        captured_trust_env.append(kwargs.get("trust_env", True))

        def handle(request: httpx.Request) -> httpx.Response:
            if "/api/jobsearch/v5/search" in str(request.url):
                return httpx.Response(
                    200,
                    request=request,
                    headers={"content-type": "application/json"},
                    json={"totalCount": 0, "data": []},
                )
            return httpx.Response(200, request=request, text="<html>ok</html>")

        return real_async_client(
            *args,
            transport=httpx.MockTransport(handle),
            **kwargs,
        )

    monkeypatch.setattr(seek_request.httpx, "AsyncClient", recording_client)

    listing_payload = await seek_request.fetch_seek_listing_page(6281)
    detail_html = await seek_request.fetch_seek_detail_html("123456")

    assert listing_payload == {"totalCount": 0, "data": []}
    assert detail_html == "<html>ok</html>"
    assert captured_trust_env == [False, False]


@pytest.mark.asyncio
async def test_crawl_http_clients_defaults_trust_env_false_against_socks_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "socks5h://127.0.0.1:7890")

    clients = CrawlHttpClients()
    async with await clients.create() as client:
        assert isinstance(client, httpx.AsyncClient)
        assert client._trust_env is False

    # Caller can still opt in explicitly via transport + trust_env=True when testing.
    async with await clients.create(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, request=req)),
        trust_env=True,
    ) as explicit_client:
        assert explicit_client._trust_env is True
