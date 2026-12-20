"""A redirected vacancy must never be attributed to the requested one."""

import json
from unittest.mock import AsyncMock

import httpx
import pytest

from app.scraper.ctgoodjobs.html_fetcher import fetch_html_document
from app.scraper.ctgoodjobs.page_state import classify_ctgoodjobs_detail_page
from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper
from app.scraper.job_detail_scraper import JobDetailScraper
from app.scraper.jobsdb_browser_detail_scraper import JobsDBBrowserDetailScraper
from app.scraper.manual_action import ManualActionRequiredError
from app.sources.ctgoodjobs.parsers import CTCategoryDocument, CTDetailDocument
from app.sources.seek.request import fetch_seek_detail_html


CT = "https://jobs.ctgoodjobs.hk"
SEEK = '<script>window.SEEK_REDUX_DATA={"jobdetails":{"result":{"job":{"content":"Body"}}}};</script>'
POST = '<script type="application/ld+json">{"@type":"JobPosting","description":"Body"}</script>'


def response_client(requested, final, html, *, challenge=False):
    def route(request):
        if str(request.url) == requested and final != requested:
            return httpx.Response(302, headers={"Location": final})
        assert str(request.url) == final
        return httpx.Response(200, text=html, headers={"cf-mitigated": "challenge"} if challenge else {})

    return httpx.AsyncClient(transport=httpx.MockTransport(route), follow_redirects=True)


def test_ct_only_stages_its_own_vacancy_paths_and_accepts_query_only_links():
    urls = [
        "/job/100?from=list", "/job/100/second-slug", CT + "/job/200#top",
        "//jobs.ctgoodjobs.hk/job/300/role", CT + "/redirect?to=/job/400",
        "https://other.invalid/job/500/other", "https://user@jobs.ctgoodjobs.hk/job/600",
        "https://[bad/job/700", "/job/800/../900", "/job/900/%2E%2e/123", "/job/99oops",
    ]
    data = {"@type": "ItemList", "itemListElement": [{"url": u} for u in urls]}
    doc = CTCategoryDocument.read(
        f'<script type="application/ld+json">{json.dumps(data)}</script>'
        '<a href="/job/101?source=html">Analyst</a>'
    )
    assert doc.fields["job_ids"] == ["100", "200", "300", "101"]
    assert doc.fields["job_urls"][0] == CT + "/job/100?from=list"
    assert all(url.startswith(CT + "/job/") for url in doc.fields["job_urls"])


@pytest.mark.parametrize("void", ["<br>", "<img src='icon'>", "<hr/>", "<input disabled>"])
def test_ct_page_state_ends_at_the_close_of_the_alert(void):
    url = CT + "/job/1"
    html = f'<div role="alert">Saved{void}here</div><article>This job has expired</article>'
    assert classify_ctgoodjobs_detail_page(status_code=200, final_url=url, title="", html=html) is None
    real = f'<main role="alert">{void}<b>This job has expired</b></main>'
    assert classify_ctgoodjobs_detail_page(status_code=200, final_url=url, title="", html=real)


@pytest.mark.asyncio
@pytest.mark.parametrize("site", ["jobsdb", "jobstreet_sg"])
@pytest.mark.parametrize("location,valid", [
    ("/job/123/new-name?x=1", True), ("/job/123#fragment", True),
    ("/job/124/role", False), ("/search?job=/job/123", False),
    ("https://external.invalid/job/123", False),
])
async def test_seek_redirect_without_embedded_id(monkeypatch, caplog, site, location, valid):
    browser = JobsDBBrowserDetailScraper(source_site=site)
    url = browser.site_config.job_detail_url("123")
    final = browser.site_config.base_url + location if location.startswith("/") else location
    browser._last_page_url = final
    browser._last_response_status = 200
    monkeypatch.setattr(browser, "_fetch_page_content", AsyncMock(return_value=SEEK))
    assert bool(await browser.fetch_job_detail("123")) is valid
    async with response_client(url, final, SEEK) as client:
        assert bool(await JobDetailScraper(source_site=site).fetch_job_detail("123", client=client)) is valid
        if valid:
            assert await fetch_seek_detail_html("123", site_config=site, client=client) == SEEK
        else:
            with pytest.raises(ValueError, match="vacancy"):
                await fetch_seek_detail_html("123", site_config=site, client=client)
            assert caplog.text.count("redirect_identity_mismatch") == 2
            assert final not in caplog.text


@pytest.mark.asyncio
async def test_seek_redirect_challenge_precedes_identity_rejection(monkeypatch):
    browser = JobsDBBrowserDetailScraper()
    requested = browser.site_config.job_detail_url("123")
    final = browser.site_config.job_detail_url("124")
    browser._last_page_url = final
    browser._last_response_status = 200
    browser._last_response_headers = {"cf-mitigated": "challenge"}
    monkeypatch.setattr(browser, "_fetch_page_content", AsyncMock(return_value=SEEK))
    with pytest.raises(ManualActionRequiredError):
        await browser.fetch_job_detail("123")
    async with response_client(requested, final, SEEK, challenge=True) as client:
        with pytest.raises(ManualActionRequiredError):
            await JobDetailScraper().fetch_job_detail("123", client=client)
        with pytest.raises(ManualActionRequiredError):
            await fetch_seek_detail_html("123", client=client)


@pytest.mark.asyncio
@pytest.mark.parametrize("challenge", [False, True])
async def test_ct_different_vacancy_is_not_retried_and_challenge_takes_priority(monkeypatch, challenge):
    url, final = CT + "/job/123", CT + "/job/124?ref=private"
    expected = ManualActionRequiredError if challenge else ValueError
    browser = CTGoodJobsBrowserPageScraper(max_attempts=3)
    browser._last_page_url = final
    browser._last_response_status = 200
    browser._last_response_headers = {"cf-mitigated": "challenge"} if challenge else {}
    fetcher = AsyncMock(return_value=POST)
    monkeypatch.setattr(browser, "_fetch_page_content", fetcher)
    with pytest.raises(expected) as caught:
        await browser.fetch_page_html(url, stage="detail_page")
    fetcher.assert_awaited_once()
    if not challenge:
        assert "private" not in str(caught.value)
    async with response_client(url, final, POST, challenge=challenge) as client:
        with pytest.raises(expected):
            await fetch_html_document(url, stage="detail_page", client=client)


def test_ct_explicit_other_vacancy_cannot_supply_a_missing_id():
    wrong = POST.replace('"description"', '"url":"/job/124/other","description"')
    assert not CTDetailDocument.read(wrong).has_job(CT + "/job/123")
    assert CTDetailDocument.read(wrong).has_job(CT + "/job/124?ref=list")
    assert CTDetailDocument.read(POST).has_job(CT + "/job/123?ref=list")
