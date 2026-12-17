"""TLS setup and cancellation boundaries, with no outbound requests."""

import asyncio
import ssl
import threading
from types import SimpleNamespace

import httpx
import pytest

from app.scraper.http_clients import CrawlHttpClients, OwnedHttpClient, crawl_http_clients, request_clients
from app.scraper import retry_after
from app.scraper.proxy_rotation import SourceProxyRuntime
from app.sources.linkedin import request, retry


@pytest.mark.asyncio
async def test_default_tls_setup_is_off_loop_and_never_shares_an_http_session(monkeypatch):
    main_thread = threading.get_ident()
    contexts = []
    clients = []
    create = httpx.create_ssl_context

    def new_context():
        assert threading.get_ident() != main_thread
        context = create()
        assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
        contexts.append(context)
        return context

    async def get(client, url, **kwargs):
        assert not client.cookies
        client.cookies.set("local", str(len(clients)))
        clients.append(client)
        return httpx.Response(
            200, request=httpx.Request("GET", url), text='<div class="base-search-card">ok</div>',
        )

    monkeypatch.setattr(httpx, "create_ssl_context", new_context)
    monkeypatch.setattr(httpx.AsyncClient, "get", get)
    runtime = SourceProxyRuntime(source_site="linkedin", enabled=False)

    async def fetch():
        await request.fetch_linkedin_guest_html("https://example.test/jobs", proxy_runtime=runtime)

    with crawl_http_clients():
        outer = request_clients()
        await asyncio.gather(*(fetch() for _ in range(8)))
        assert len(contexts) == 1
        with crawl_http_clients():
            assert request_clients() is not outer
            await fetch()
        assert request_clients() is outer
        await fetch()
    assert len(contexts) == 2 and contexts[0] is not contexts[1]
    assert len(set(clients)) == 10 and all(client.is_closed for client in clients)


@pytest.mark.asyncio
async def test_repeated_cancel_waits_for_construction_and_closes_unused_client(monkeypatch):
    started, allow_create = threading.Event(), threading.Event()
    closing, allow_close = asyncio.Event(), asyncio.Event()
    closed = []

    async def close():
        closing.set()
        await allow_close.wait()
        closed.append(True)

    def build(**kwargs):
        started.set()
        assert allow_create.wait(4)
        return SimpleNamespace(aclose=close)

    monkeypatch.setattr(httpx, "AsyncClient", build)
    worker = asyncio.create_task(CrawlHttpClients().create())
    assert await asyncio.to_thread(started.wait, 3)
    worker.cancel()
    await asyncio.sleep(0)
    worker.cancel()
    assert not worker.done()
    allow_create.set()
    await asyncio.wait_for(closing.wait(), timeout=3)
    worker.cancel()
    await asyncio.sleep(0)
    assert not worker.done()
    allow_close.set()
    with pytest.raises(asyncio.CancelledError):
        await worker
    assert closed == [True]


@pytest.mark.asyncio
async def test_in_flight_client_closes_despite_second_cancel():
    entered, closing, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
    closed = []

    class SlowClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, _exc, _tb):
            closing.set()
            await finish.wait()
            closed.append(exc_type)

    async def request_in_flight():
        async with OwnedHttpClient(SlowClient()):
            entered.set()
            await asyncio.Future()

    task = asyncio.create_task(request_in_flight())
    await asyncio.wait_for(entered.wait(), timeout=2)
    task.cancel()
    await asyncio.wait_for(closing.wait(), timeout=2)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert closed == [asyncio.CancelledError]


@pytest.mark.asyncio
async def test_linkedin_rechecks_server_wait_after_client_entry(monkeypatch):
    now = [0.0]
    sent = []

    async def sleep(delay):
        now[0] += delay

    class WaitingClient(httpx.AsyncClient):
        async def __aenter__(self):
            retry.request_retry_window().defer(60)
            return await super().__aenter__()

    def respond(_request):
        sent.append(now[0])
        return httpx.Response(200, text='<div class="base-search-card">ok</div>')

    monkeypatch.setattr(retry_after, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(retry_after, "asyncio", SimpleNamespace(sleep=sleep))
    client = WaitingClient(transport=httpx.MockTransport(respond))
    with retry.linkedin_retry_window():
        await request.fetch_linkedin_guest_html(
            "https://example.test/jobs",
            client_factory=lambda options: client,
            proxy_runtime=SourceProxyRuntime(source_site="linkedin", enabled=False),
        )
    assert sent == [60] and client.is_closed


async def test_server_delay_covers_redirects_and_sibling_clients_with_existing_hooks(monkeypatch):
    now = [10.0]
    calls, delays, observed = [], [], []
    gate = retry_after.RetryWindow("test")

    async def sleep(delay):
        delays.append(delay)
        if len(delays) == 1:
            # A second in-flight request extends the original deadline.
            gate.defer(120)
        now[0] += delay

    def handle(request):
        calls.append((request.url.path, now[0]))
        if request.url.path == "/page":
            return httpx.Response(302, headers={"Location": "/next", "Retry-After": "25"})
        if request.url.path == "/next":
            return httpx.Response(200, headers={"Retry-After": "9"})
        return httpx.Response(200)

    async def observe(response):
        observed.append(response.status_code)

    monkeypatch.setattr(retry_after, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(retry_after, "asyncio", SimpleNamespace(sleep=sleep))
    async with (
        httpx.AsyncClient(
            transport=httpx.MockTransport(handle), follow_redirects=True,
            event_hooks={"response": [observe]},
        ) as first,
        httpx.AsyncClient(transport=httpx.MockTransport(handle)) as sibling,
    ):
        gate.watch(first)
        gate.watch(sibling)
        await first.get("https://offline.example/page")
        await sibling.get("https://offline.example/detail")
    assert calls == [("/page", 10.0), ("/next", 130.0), ("/detail", 139.0)]
    assert delays == [25.0, 95.0, 9.0]
    assert observed == [302, 200]


async def test_cancel_during_redirect_wait_closes_response_and_never_sends_next_request():
    redirects = []
    paused = asyncio.Event()

    async def respond(request):
        redirects.append(request.url.path)
        paused.set()
        return httpx.Response(302, headers={"Location": "/next", "Retry-After": "120"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(respond), follow_redirects=True)
    gate = retry_after.RetryWindow("offline")
    gate.watch(client)

    async def fetch():
        async with OwnedHttpClient(client):
            await client.get("https://offline.example/first")

    task = asyncio.create_task(fetch())
    await asyncio.wait_for(paused.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=1)
    assert redirects == ["/first"]
    assert client.is_closed
    assert gate.remaining() > 0
    assert retry_after.RetryWindow("another").remaining() == 0


async def test_cursor_replay_redirect_and_browser_click_follow_frozen_pacing_without_double_wait():
    from app.scraper.isolated_worker_pool import WorkerPoolStopped
    from app.services.scraper_pacing_settings_service import ResolvedDetailPacing
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner
    from app.workflows.generic_source_flows import _GenericPolitePacer

    delays, requests = [], []
    stopped = asyncio.Event()
    pacer = _GenericPolitePacer(
        config=ResolvedDetailPacing(2, 2, 3, 10), stop_event=stopped, sleep_fn=delays.append,
    )

    def respond(request):
        requests.append(request.url.path)
        if request.url.path == "/start":
            return httpx.Response(302, headers={"Location": "/page"})
        return httpx.Response(200)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(respond), follow_redirects=True,
        event_hooks={"request": [pacer.before_transport]},
    ) as client:
        assert await pacer.before_request()
        await client.get("https://example.test/start")
        await client.post("https://example.test/replay")
        assert requests == ["/start", "/page", "/replay"]
        assert delays == [2, 2]
        assert await pacer.before_request()
        runner = GenericBrowserSourceRunner(source_site="jump_mingpao", before_navigation=pacer.before_transport)
        await runner._pace_navigation()
        await runner._pace_navigation()
        assert delays == [2, 2, 10, 2]
        assert pacer.request_count == 5
        stopped.set()
        with pytest.raises(WorkerPoolStopped):
            await client.get("https://example.test/cancelled")
        assert len(requests) == 3
