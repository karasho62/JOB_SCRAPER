"""Offline checks for shared parsing, page verification and worker isolation."""

import asyncio
import json
from threading import Event, get_ident

from bs4 import BeautifulSoup
import httpx
import pytest

from app.sources.connectors.agencies import robert_walters
from app.sources.connectors.base import (
    extract_json_ld_job_postings,
    extract_next_data,
    extract_nuxt_data,
)
from app.sources.connectors.boards import jump_mingpao
from app.sources.connectors.browser_runner import BrowserFetchResult
from app.sources.connectors.ecosystems.jobs_gov_hk import JobsGovHKConnector


def test_job_postings_match_existing_dom_without_parsing_unrelated_scripts():
    one = {"@type": ["Thing", "JobPosting"], "title": "C++ R&D 香港"}
    two = {"@type": "JobPosting", "description": "A &amp; B </script>"}
    wrapper = {"@graph": [one, {"itemListElement": [{"item": two}]}]}
    payload = json.dumps(wrapper, ensure_ascii=False).replace("</script>", r"<\/script>")
    html = f"""
    <!-- <script type="application/ld+json">{payload}</script> -->
    <script>window.doc = '<script type="application/ld+json">{payload}';</script>
    <script type="application/ld+json">{{bad JSON}}</script>
    <SCRIPT TYPE='application/LD+JSON; charset=utf-8'>{payload}</SCRIPT>
    <script type="application/ld+json">{{"@type":"JobPosting","title":"truncated
    """
    assert extract_json_ld_job_postings(html) == [one, two]
    assert extract_json_ld_job_postings(BeautifulSoup(html, "html.parser")) == [one, two]


def test_script_payloads_preserve_json_types_and_recruit_control_characters():
    html = """
    <script type="application/ld+json">{"@type":"JobPosting","title":"A\nB"}</script>
    <script id="__NEXT_DATA__">{"props":{"q":"A&B"}}</script>
    <script id="__NUXT_DATA__">[1,{"name":"香港"}]</script>
    """
    assert extract_json_ld_job_postings(html) == []
    assert extract_json_ld_job_postings(html, strict=False)[0]["title"] == "A\nB"
    assert extract_next_data(html) == {"props": {"q": "A&B"}}
    assert extract_nuxt_data(html) == [1, {"name": "香港"}]
    assert extract_next_data('<script id="__NEXT_DATA__">[0]</script>') is None
    assert extract_nuxt_data('<script id="__NUXT_DATA__">undefined</script>') is None


_JOB = '<div class="job-item"><a href="/job/detail/Jobs/2/IT26001/dev">Python Dev</a></div>'
_NEXT = '<a class="next" href="/job/search/Jobs/2">Next</a>'
_JUMP = _JOB + '<ul class="pagination"><li class="active"><span>1</span></li></ul>' + _NEXT
_RW = """
<div class="search-result">
 <div class="search-result-title"><h3><a href="/jobs/1923924-eng.html">Eng</a></h3></div>
</div>
<li class="searchResults-pagination-item is-active">1</li>
<li class="searchResults-pagination-item">2</li>
"""


class _Page:
    def __init__(self, html):
        self.html = html
        self.clicks = []

    async def fetch_page(self, url, **kwargs):
        return BrowserFetchResult(html=self.html, final_url=url, status_code=200)

    async def click_pagination_item(self, *, target_page, base_url, **kwargs):
        self.clicks.append(target_page)
        return await self.fetch_page(base_url)


@pytest.mark.parametrize(
    "module,connector_cls,html",
    [
        (jump_mingpao, jump_mingpao.JumpMingPaoConnector, _JUMP),
        (robert_walters, robert_walters.RobertWaltersHKConnector, _RW),
    ],
)
@pytest.mark.asyncio
async def test_stale_browser_results_never_advance_checkpoint_or_parse_twice(
    monkeypatch, module, connector_cls, html
):
    parsed_by = []

    def parse(*args, **kwargs):
        parsed_by.append(get_ident())
        return BeautifulSoup(*args, **kwargs)

    monkeypatch.setattr(module, "BeautifulSoup", parse)
    browser = _Page(html)
    async with httpx.AsyncClient(transport=httpx.MockTransport(None)) as client:
        with pytest.raises(ValueError, match="returned page 1 when page 2 was requested"):
            await connector_cls().fetch_listing_page(client, {}, page=2, browser_runner=browser)
    assert browser.clicks == [2]
    assert len(parsed_by) == 2  # one parse per response
    assert get_ident() not in parsed_by


@pytest.mark.asyncio
async def test_jump_repeated_page_needs_previous_page_in_same_worker():
    connector = jump_mingpao.JumpMingPaoConnector()
    browser = _Page(_JOB + _NEXT)
    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(None)) as first,
        httpx.AsyncClient(transport=httpx.MockTransport(None)) as second,
    ):
        await connector.fetch_listing_page(first, {}, 1, browser_runner=browser)
        for _ in range(2):
            page = await connector.fetch_listing_page(second, {}, 2, browser_runner=browser)
            assert page.has_more
        assert not browser.clicks
        with pytest.raises(ValueError, match="repeated"):
            await connector.fetch_listing_page(first, {}, 2, browser_runner=browser)
        assert browser.clicks == [2]


@pytest.mark.asyncio
async def test_json_parsing_off_loop_and_joined_on_cancellation():
    started, release, finished = Event(), Event(), Event()
    owner = get_ident()

    class Response(httpx.Response):
        def json(self):
            assert owner != get_ident()
            started.set()
            assert release.wait(5)
            finished.set()
            return {}

    client_transport = httpx.MockTransport(lambda request: Response(200, json={}))
    async with httpx.AsyncClient(transport=client_transport) as client:
        task = asyncio.create_task(JobsGovHKConnector().get_json(client, "https://fixture.test/"))
        try:
            assert await asyncio.to_thread(started.wait, 3)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert finished.is_set()


def _script(payload):
    return f'<script type="application/ld+json">{json.dumps(payload)}</script>'


def test_detail_url_identity_beats_recommended_job_with_matching_title_and_internal_ref():
    from app.sources.connectors.boards.cpjobs import parse_cpjobs_detail_html

    origin = "https://www.cpjobs.com"
    url = f"{origin}/hk/en/job/engineer-123/?src=list"
    related = {
        "@type": "JobPosting", "title": "QA", "identifier": "123",
        "url": "/hk/en/job/qa-456", "description": "Not the target",
    }
    matched = {
        "@type": "JobPosting", "title": "QA engineer", "identifier": {"value": "HR-123"},
        "url": "/hk/zh/job/new-slug-123", "description": "Target",
    }
    html = _script({"@graph": [related, {"mainEntity": matched}]})
    detail = parse_cpjobs_detail_html(
        html, source_url=url, fallback_card={"source_url": url, "source_job_id": "123", "title": "QA"}
    )
    assert detail.description == "Target"
    assert detail.source_job_id == "123"
    assert detail.source_url == f"{origin}/hk/zh/job/new-slug-123"
    assert detail.raw_data["json_ld"]["identifier"]["value"] == "HR-123"


@pytest.mark.parametrize(
    "requested,final,parser",
    [
        ("/hk/en/job/dev-123", "/hk/en/job/dev-789", "cpjobs"),
        ("/job-detail/acme/dev/L0123456789", "/job-detail/acme/dev/L0987654321", "recruit_hk"),
        ("/job/detail/Jobs/2/IT26001/dev", "/job/detail/Jobs/2/IT26002/dev", "jump_mingpao"),
        ("/jobs/12345-developer", "/jobs/54321-developer", "wellfound"),
        ("/dev.id123", "/dev.id456", "efinancialcareers"),
        ("/projects/1115482", "/projects/9999999", "wantedly"),
    ],
)
def test_detail_redirects_to_a_different_job_fail_before_dom_fallback(requested, final, parser):
    from importlib import import_module

    module = import_module(f"app.sources.connectors.boards.{parser}")
    parse = getattr(module, f"parse_{parser}_detail_html")
    with pytest.raises(ValueError, match="redirected to a different job"):
        parse("<h1>Wrong job</h1>", source_url=final, fallback_card={"source_url": requested})


def test_detail_selects_one_direct_job_without_adopting_unrelated_list_items():
    from app.sources.connectors.detail_identity import select_detail_posting

    args = {"card": {"source_job_id": "ABC"}, "source_url": "https://fixture.test/job/ABC"}
    related = {"@type": "JobPosting", "title": "Related"}
    item_list = {"itemListElement": [{"item": related}]}
    target = {"@type": "JobPosting", "title": "Target"}
    html = _script(item_list) + _script(target)
    assert select_detail_posting(html, **args) == target
    with pytest.raises(ValueError, match="Cannot identify"):
        select_detail_posting(_script(item_list), **args)
    with pytest.raises(ValueError, match="Cannot identify"):
        select_detail_posting(_script([related, target]), **args)
    for evidence in ({"identifier": {"value": "ABC"}}, {"mainEntityOfPage": {"@id": "/job/ABC"}}):
        identified = {**target, **evidence}
        html = _script([related, {"itemListElement": [{"item": identified}]}])
        assert select_detail_posting(html, **args) == identified
    assert select_detail_posting("<h1>No JSON-LD</h1>", **args) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("stalled", [False, True])
async def test_recruit_uses_enabled_numbered_action_without_next_link_and_rejects_replay(stalled):
    from urllib.parse import parse_qs

    from app.sources.connectors.boards.recruit_hk import RecruitHKConnector

    def serve(request):
        if request.method == "POST":
            data = parse_qs(request.content.decode())
            assert data["__EVENTTARGET"] == ["Page$02"]
            assert data["__EVENTARGUMENT"] == ["Go"]
        page = 1 if request.method == "GET" or stalled else 2
        return httpx.Response(200, text=f"""
            <form><table><tr class="JobGrid" id="A{page}"><td>
                <a class="title" href="/job-detail/qa/A{page}">QA page {page}</a>
            </td></tr></table><span id="pagerTop">
                <a href='javascript:__doPostBack("Page$02", "Go")'>2</a>
                <a aria-disabled="true" class="next-page" href="javascript:__doPostBack('wrong','')">Next</a>
                <a class="disabled" href="javascript:__doPostBack('wrong','')">3</a>
            </span></form>
        """)

    connector = RecruitHKConnector()
    async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
        assert (await connector.fetch_listing_page(client, {}, 1)).has_more
        if stalled:
            with pytest.raises(ValueError, match="previous document"):
                await connector.fetch_listing_page(client, {}, 2)
        else:
            last = await connector.fetch_listing_page(client, {}, 2)
            assert not last.has_more
            assert last.cards[0].title == "QA page 2"


def _api_connector(site):
    from app.sources.connectors.agencies.adecco_hk import AdeccoHKConnector
    from app.sources.connectors.boards.efinancialcareers import EFinancialCareersConnector
    from app.sources.connectors.boards.jobmarket_hk import JobMarketHKConnector

    return {
        "adecco": AdeccoHKConnector,
        "efinancialcareers": EFinancialCareersConnector,
        "jobmarket": JobMarketHKConnector,
    }[site]()


@pytest.mark.asyncio
@pytest.mark.parametrize("site", ["adecco", "efinancialcareers", "jobmarket"])
async def test_api_errors_and_unusable_rows_are_not_empty_pages(site):
    key = "jobs" if site == "adecco" else "data"
    connector = _api_connector(site)
    for response in ([], {}, {key: None}, {key: [], "success": False}, {key: [None]}, {key: [{}]}):
        transport = httpx.MockTransport(lambda request, payload=response: httpx.Response(200, json=payload))
        async with httpx.AsyncClient(transport=transport) as client:
            with pytest.raises(ValueError):
                await connector.fetch_listing_page(client, {}, 1)

    transport = httpx.MockTransport(lambda request: httpx.Response(200, json={key: []}))
    async with httpx.AsyncClient(transport=transport) as client:
        last = await connector.fetch_listing_page(client, {}, 1)
    assert not last.cards and not last.has_more


@pytest.mark.asyncio
@pytest.mark.parametrize("site", ["efinancialcareers", "jobmarket"])
async def test_api_pagination_uses_response_position_and_full_row_count(site):
    from app.sources.connectors.boards.efinancialcareers import EFINANCIALCAREERS_PAGE_SIZE
    from app.sources.connectors.boards.jobmarket_hk import JOBMARKET_PAGE_SIZE

    if site == "jobmarket":
        row = {"_id": "123", "jobTitle": "QA"}
        size = JOBMARKET_PAGE_SIZE
    else:
        row = {"jobId": "123", "title": "QA", "detailsPageUrl": "/jobs-QA.id123"}
        size = EFINANCIALCAREERS_PAGE_SIZE

    def response(request):
        return httpx.Response(
            200, json={"data": [row] * size, "meta": {"currentPage": 1}},
            headers={"x-pagination-current-page": "1"},
        )

    connector = _api_connector(site)
    async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
        first = await connector.fetch_listing_page(client, {}, 1)
        assert len(first.cards) == 1
        assert first.has_more and first.next_page == 2
        with pytest.raises(ValueError, match="returned page 1 when page 2 was requested"):
            await connector.fetch_listing_page(client, {}, 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("site", ["adecco", "jobmarket"])
async def test_api_detail_requires_confirmed_identity_and_accepts_matching_short_id(site):
    connector = _api_connector(site)
    card = {"source_job_id": "QA123", "title": "Old title"}
    item = {"jobId": "DB1", "_id": "DB1", "jobTitle": "New title"}
    ref = "shortId" if site == "jobmarket" else "externalReference"
    for bad in ({}, {"success": False, **item, ref: "QA123"}, item):
        transport = httpx.MockTransport(lambda request, payload=bad: httpx.Response(200, json=payload))
        async with httpx.AsyncClient(transport=transport) as client:
            with pytest.raises(ValueError):
                await connector.fetch_job_detail(client, card)

    good = {**item, ref: "QA123"}
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=good))
    async with httpx.AsyncClient(transport=transport) as client:
        detail = await connector.fetch_job_detail(client, card)
    assert detail.source_job_id == "QA123" and detail.title == "New title"
