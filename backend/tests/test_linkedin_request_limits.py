"""Public requests share server-directed waits without retaining a connection."""

import asyncio
from datetime import UTC, datetime
import threading
from types import SimpleNamespace

import httpx
import pytest

from app.scraper import retry_after
from app.scraper.proxy_rotation import SourceProxyRuntime
from app.sources.linkedin import request, retry
from app.workflows import linkedin_flows


@pytest.mark.parametrize(("raw", "seconds"), [
    (None, None), ("", None), ("37", 37), (" 0 ", 0), ("-1", None),
    ("invalid", None), ("NaN", None), ("3.5", None),
    ("Wed, 16 Dec 2026 17:01:30 GMT", 90),
    ("Wed, 16 Dec 2026 17:00:00 GMT", 0),
    ("Wed, 16 Dec 2026 16:30:00 GMT", 0),
])
def test_retry_after_accepts_an_http_date_or_delta_seconds(raw, seconds):
    now = datetime(2026, 12, 16, 17, tzinfo=UTC)
    assert retry_after.retry_after_seconds(raw, now=now) == seconds


def _transport(handler):
    return {
        "proxy_runtime": SourceProxyRuntime(source_site="linkedin", enabled=False),
        "client_factory": lambda kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [429, 503])
async def test_server_wait_applies_before_retry_even_when_a_sibling_extends_it(monkeypatch, status):
    now = [5.0]
    starts, delays, clients = [], [], []

    async def sleep(delay):
        assert all(client.is_closed for client in clients)
        delays.append(delay)
        if len(delays) == 1:
            # A sibling worker receives a longer Retry-After during our wait.
            retry.request_retry_window().defer(95)
        now[0] += delay

    def respond(req):
        starts.append(now[0])
        if len(starts) == 1:
            return httpx.Response(status, headers={"Retry-After": "65"})
        return httpx.Response(200, text='<div class="base-search-card">ok</div>')

    def make_client(kwargs):
        client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
        clients.append(client)
        return client

    monkeypatch.setattr(retry_after, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(retry_after, "asyncio", SimpleNamespace(sleep=sleep))
    kwargs = {**_transport(respond), "client_factory": make_client}
    with retry.linkedin_retry_window():
        result = await request.fetch_linkedin_guest_html("https://example.test/jobs", **kwargs)
        assert result.attempts == 2
    assert all(client.is_closed for client in clients)
    assert starts == [5, 100]
    assert delays == [65, 30]
    assert linkedin_flows.fetch_linkedin_search_page_task.retries == 0
    assert linkedin_flows.fetch_linkedin_job_detail_task.retries == 0


@pytest.mark.asyncio
async def test_cancel_long_wait_stops_before_another_request_and_new_crawls_are_independent():
    started = asyncio.Event()
    calls = []

    def response(req):
        calls.append(req.url)
        started.set()
        return httpx.Response(429, headers={"Retry-After": "300"})

    with retry.linkedin_retry_window():
        gate = retry.request_retry_window()
        task = asyncio.create_task(request.fetch_linkedin_guest_html(
            "https://example.test/jobs", **_transport(response),
        ))
        await asyncio.wait_for(started.wait(), timeout=2)
        await asyncio.sleep(0)
        assert not task.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=1)
        assert len(calls) == 1
        with retry.linkedin_retry_window():
            assert retry.request_retry_window() is not gate
            await asyncio.wait_for(retry.request_retry_window().wait(), timeout=1)
        assert retry.request_retry_window() is gate


@pytest.mark.asyncio
async def test_unbounded_retry_after_stops_without_reissuing_the_request():
    calls = []

    def response(req):
        calls.append(req.url)
        return httpx.Response(503, headers={"Retry-After": "9" * 5000})

    with pytest.raises(RuntimeError, match="over one hour"):
        await asyncio.wait_for(request.fetch_linkedin_guest_html(
            "https://example.test/jobs", **_transport(response),
        ), timeout=1)
    assert len(calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("browser", [False, True])
async def test_html_parsing_does_not_block_the_crawler_event_loop(monkeypatch, browser):
    here = threading.get_ident()
    called = []

    def parse_search(*args, **kwargs):
        called.append(("search", threading.get_ident()))
        return [{"source_job_id": "123"}]

    def parse_detail(*args, **kwargs):
        called.append(("detail", threading.get_ident()))
        return {"source_job_id": "123", "description": "QA"}

    html = '<div class="base-search-card top-card-layout__title">QA</div>'

    async def cdp(url, **kwargs):
        return SimpleNamespace(url=url, params={}, html=html, attempts=1, quarantined_leases=())

    module = linkedin_flows if browser else request
    monkeypatch.setattr(module, "parse_linkedin_search_cards", parse_search)
    monkeypatch.setattr(module, "parse_linkedin_detail_html", parse_detail)
    kwargs = _transport(lambda _: httpx.Response(200, text=html))
    kwargs.update(use_live_browser=browser, cdp_fetcher=cdp)
    result = await linkedin_flows.fetch_linkedin_search_page_task.fn(**kwargs)
    assert result["cards"][0]["source_job_id"] == "123"
    result = await linkedin_flows.fetch_linkedin_job_detail_task.fn("123", **kwargs)
    assert result["detail"]["description"] == "QA"
    assert [phase for phase, _ in called] == ["search", "detail"]
    assert all(thread != here for _, thread in called)


def test_related_jobs_cannot_change_detail_identity():
    from app.sources.linkedin.parsers import parse_linkedin_detail_html

    html = """
        <aside data-entity-urn="urn:li:jobPosting:99"><a href="/jobs/view/qa-99">Recommended</a></aside>
        <h2 class="top-card-layout__title">Requested</h2>
        <a href="/jobs/view/88">Similar job</a>
    """
    detail = parse_linkedin_detail_html(
        html, source_job_id="linkedin:123",
        response_url="https://www.linkedin.com/jobs/view/qa-123/?origin=/jobs/view/456",
    )
    assert detail["title"] == "Requested"
    assert detail["source_job_id"] == "123"
    assert detail["source_url"].endswith("/123")


@pytest.mark.parametrize(("html", "url"), [
    ('<main data-entity-urn="urn:li:jobPosting:456"></main>', None),
    ('<section data-entity-urn="urn:li:jobPosting:456"><h1 class="topcard__title">QA</h1></section>', None),
    ('<link rel="canonical" href="https://hk.linkedin.com/jobs/view/qa-456?ref=1">', None),
    ('<meta property="og:url" content="https://www.linkedin.com/jobs/view/456">', None),
    ('<script type="application/ld+json">{"@type":"JobPosting","url":"/jobs/view/456/"}</script>', None),
    ("", "https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/456/"),
    ("", "https://www.linkedin.com/jobs/view/qa-456"),
])
def test_conflicting_primary_detail_signals_reject_another_posting(html, url):
    from app.sources.linkedin.parsers import LinkedInDetailIdentityError, parse_linkedin_detail_html

    with pytest.raises(LinkedInDetailIdentityError, match="requested job"):
        parse_linkedin_detail_html(html, source_job_id="123", response_url=url)


@pytest.mark.asyncio
@pytest.mark.parametrize("browser", [True, False])
async def test_conflicting_response_never_merges_listing_or_reissues_network(monkeypatch, browser):
    from app.sources.linkedin.parsers import LinkedInDetailIdentityError

    requests = []
    html = '<section class="top-card-layout" data-entity-urn="urn:li:jobPosting:99">' \
           '<h2 class="top-card-layout__title">Another job</h2></section>'

    async def cdp(url, **kwargs):
        requests.append(url)
        return SimpleNamespace(url=url, params={}, html=html, attempts=1, quarantined_leases=())

    def respond(req):
        requests.append(req.url)
        return httpx.Response(200, text=html)

    def reject_merge(*args):
        pytest.fail("A redirected page must never be merged with the requested card")

    monkeypatch.setattr(linkedin_flows, "_merge_listing_and_detail", reject_merge)
    with pytest.raises(LinkedInDetailIdentityError):
        await linkedin_flows.fetch_linkedin_job_detail_task.fn(
            "123", listing_card={"source_job_id": "123"}, use_live_browser=browser, cdp_fetcher=cdp,
            **_transport(respond),
        )
    assert len(requests) == 1


@pytest.mark.asyncio
async def test_server_wait_that_starts_during_lease_acquisition_precedes_the_request(monkeypatch):
    now = [0.0]
    starts = []

    async def sleep(delay):
        now[0] += delay

    async def acquire():
        retry.request_retry_window().defer(23)
        return None

    def respond(req):
        starts.append(now[0])
        return httpx.Response(200, text='<div class="base-search-card">QA</div>')

    kwargs = _transport(respond)
    monkeypatch.setattr(kwargs["proxy_runtime"], "acquire_lease", acquire)
    monkeypatch.setattr(retry_after, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(retry_after, "asyncio", SimpleNamespace(sleep=sleep))
    with retry.linkedin_retry_window():
        await request.fetch_linkedin_guest_html("https://example.test/jobs", **kwargs)
    assert starts == [23]


@pytest.mark.asyncio
async def test_verified_browser_observes_server_backoff_and_rechecks_session(monkeypatch):
    import playwright.async_api as pw
    from app.manual_actions import live_browser_registry

    now = [0.0]
    statuses = iter([429, 404, 200])
    connections, navigations, reads = [], [], []
    url = "https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/123"

    async def sleep(delay):
        now[0] += delay

    class Tab:
        async def goto(self, target, **_kwargs):
            self.url = target
            navigations.append(now[0])
            return SimpleNamespace(status=next(statuses), headers={"retry-after": "32"})

        async def content(self):
            return '<h1 class="top-card-layout__title">QA</h1>'

        async def close(self):
            pass

    class Browser:
        async def __aenter__(self):
            async def connect(endpoint):
                connections.append(endpoint)
                return SimpleNamespace(contexts=[self])

            self.chromium = SimpleNamespace(connect_over_cdp=connect)
            self.pages = []
            return self

        async def new_page(self):
            return Tab()

        async def __aexit__(self, *args):
            pass

    def lookup(_profile):
        reads.append(now[0])
        return SimpleNamespace(debug_port=51000 + len(reads), status="live")

    monkeypatch.setattr(live_browser_registry, "get_live_browser_registry", lambda: SimpleNamespace(get=lookup))
    monkeypatch.setattr(pw, "async_playwright", Browser)
    monkeypatch.setattr(retry_after, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(retry_after, "asyncio", SimpleNamespace(sleep=sleep))
    with retry.linkedin_retry_window():
        with pytest.raises(request.LinkedInAccessBlockedError):
            await request.fetch_linkedin_html_via_live_browser(url, kind="detail", profile_path="/test")
        with pytest.raises(httpx.HTTPStatusError) as exc:
            await request.fetch_linkedin_html_via_live_browser(url, kind="detail", profile_path="/test")
        assert exc.value.response.status_code == 404
        result = await request.fetch_linkedin_html_via_live_browser(url, kind="detail", profile_path="/test")
    assert result.status_code == 200
    assert reads == navigations == [0, 32, 64]
    assert [endpoint.rsplit(":", 1)[1] for endpoint in connections] == ["51001", "51002", "51003"]


def test_prefect_retries_only_recoverable_ingest_errors():
    from prefect.states import Failed
    from app.crawl_cancellation import CrawlCancellationRequested
    from app.workflows.ingest_service import InvalidIngestPayloadError

    task = linkedin_flows.ingest_linkedin_job_task
    for error in (InvalidIngestPayloadError("listing_identity_mismatch", "Wrong posting"),
                  CrawlCancellationRequested("Cancelled")):
        assert not task.retry_condition_fn(task, None, Failed(data=error))
    assert task.retry_condition_fn(task, None, Failed(data=ConnectionError("connection lost")))


@pytest.mark.asyncio
async def test_guest_connection_reuse_scoped_to_one_worker_and_no_cookie_leak(monkeypatch):
    opened, sent, received = [], [], []

    def reply(req):
        sent.append(req.url.path)
        received.append(req.headers.get("cookie"))
        return httpx.Response(200, text='<div class="base-search-card">ok</div>',
                              headers={"Set-Cookie": "session=prior; Path=/"})

    async def create(**options):
        client = httpx.AsyncClient(transport=httpx.MockTransport(reply), **options)
        opened.append(client)
        return client

    monkeypatch.setattr(request, "request_clients", lambda: SimpleNamespace(create=create))
    runtime = SourceProxyRuntime(source_site="linkedin", enabled=False)
    with retry.linkedin_retry_window():
        with pytest.raises(asyncio.CancelledError):
            async with request.linkedin_guest_session():
                for key in ("a", "b", "c"):
                    await request.fetch_linkedin_guest_html(
                        f"https://example.test/{key}", proxy_runtime=runtime,
                    )
                assert len(opened) == 1 and len(opened[0].event_hooks["request"]) == 1
                assert not opened[0].is_closed
                raise asyncio.CancelledError
        assert opened[0].is_closed
        async with request.linkedin_guest_session():
            await request.fetch_linkedin_guest_html("https://example.test/d", proxy_runtime=runtime)
    assert len(opened) == 2 and opened[-1].is_closed
    assert sent == ["/a", "/b", "/c", "/d"]
    assert received == [None] * 4


@pytest.mark.asyncio
@pytest.mark.parametrize(("status", "text", "headers", "reason"), [
    (429, "", {"cf-mitigated":"challenge", "Retry-After": "1"}, "waf_challenge"),
    (403, "Verify you are human", {}, "waf_challenge"),
    (200, "Unknown HTML", {}, "content_anomaly"),
    (403, "Access denied", {}, "access_denied"),
    (429, "", {}, "ip_blocked"),
])
async def test_no_implicit_retry_or_false_challenge(status, text, headers, reason):
    calls = []

    def response(req):
        calls.append(req.url)
        return httpx.Response(status, text=text, headers=headers)

    with retry.linkedin_retry_window():
        with pytest.raises(request.LinkedInAccessBlockedError) as blocked:
            await request.fetch_linkedin_guest_html("https://example.test/jobs", **_transport(response))
        assert len(calls) == 1
        assert blocked.value.evidence.classification == reason
        if "Retry-After" in headers:
            action = linkedin_flows._build_linkedin_manual_action(
                stage="linkedin_listing", blocked_url="https://example.test/jobs",
                classification=reason, resume_context={},
            )
            assert action.evidence["retry_after_utc"] == action.resume_context["retry_after_utc"]
