from __future__ import annotations

import json
from contextlib import asynccontextmanager

import pytest

from app.scraper.category_scraper import CategoryListScraper
from app.scraper.ctgoodjobs.list_scraper import verify_category_page
from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper
from app.scraper.manual_action import ManualActionRequiredError
from app.services.source_verification import action_kind
from app.sources.ctgoodjobs import parsers
from app.sources.seek.parsers import extract_seek_redux_data, parse_seek_detail_page


@pytest.mark.parametrize("source", ["jobsdb", "jobstreet_sg"])
def test_seek_json_escapes_id_mismatch_and_script_tail(source):
    job = {"id": "9472", "content": '<p>} { "code" \\ 中文</p>', "title": "Engineer"}
    data = {"jobdetails": {"result": {"job": job}}}
    html = "window.SEEK_REDUX_DATA = " + json.dumps(data) + "; window.next = {};"
    assert extract_seek_redux_data(html) == data
    assert extract_seek_redux_data(html[:50]) is None
    assert parse_seek_detail_page(html, job_id="9473", site_config=source) is None
    detail = parse_seek_detail_page(html, job_id="9472", site_config=source)
    assert detail and detail["description_html"] == job["content"]
    assert detail["source_site"] == source


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["jobsdb", "jobstreet_sg"])
async def test_worker_client_reused_only_within_one_listing_run(monkeypatch, source):
    clients, closed, requests = [], [], []

    @asynccontextmanager
    async def opened():
        client = object()
        clients.append(client)
        try:
            yield client
        finally:
            closed.append(client)

    async def fetch(classification_id, page, client):
        requests.append((classification_id, page, client))
        return {"totalCount": 1, "data": [{"id": str(classification_id)}]}

    scraper = CategoryListScraper(source_site=source)
    scraper.reuse_first_page = True
    monkeypatch.setattr(scraper, "_open_listing_client", opened)
    monkeypatch.setattr(scraper, "fetch_page", fetch)
    with pytest.raises(InterruptedError):
        async with scraper.listing_session():
            for key in (6281, 1200):
                await scraper.scrape_category(key, max_pages=1)
            raise InterruptedError()
    async with scraper.listing_session():
        await scraper.scrape_category(6281, max_pages=1)
    assert clients == closed and len(clients) == 2
    assert requests == [(6281, 1, clients[0]), (1200, 1, clients[0]), (6281, 1, clients[1])]


@pytest.mark.asyncio
async def test_empty_browser_cards_are_not_evidence_of_site_challenge():
    class Empty:
        async def fetch_category_page(self, **kwargs):
            return {"totalCount": 10, "data": []}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    scraper = CategoryListScraper(
        resume_strategy="reuse_open_browser", cdp_client_factory=lambda **_: Empty()
    )
    with pytest.raises(ManualActionRequiredError) as raised:
        await scraper.scrape_category(6281)
    assert action_kind({"classification": raised.value.classification}) == "content_anomaly"


def test_ctgoodjobs_rejects_false_empty_and_wrong_page_and_detects_final():
    url = "https://jobs.ctgoodjobs.hk/jobs/it?page=2"
    args = {"requested_url": url, "final_url": url, "page": 2}
    with pytest.raises(ValueError, match="incomplete"):
        verify_category_page("", {"job_ids": []}, **args)
    assert verify_category_page("", {"job_ids": [], "total_count": 0}, **args)
    html = '<nav class="pagination"><b aria-current="page">2</b><button disabled aria-label="Next"></button></nav>'
    cards = {"job_ids": ["11111111"]}
    assert verify_category_page(html, cards, **args)
    with pytest.raises(ValueError, match="active page"):
        verify_category_page(html.replace(">2<", ">1<"), cards, **args)
    with pytest.raises(ValueError, match="redirected"):
        verify_category_page(html, cards, page=2, requested_url=url, final_url=url.split("?")[0])


@pytest.mark.asyncio
async def test_ctgoodjobs_decodes_once_and_uses_frozen_classification(monkeypatch):
    raw = {
        "jobContent": {
            "jobId": "12345678",
            "jobTitle": "Analyst",
            "jobDescription": "Analyse reports",
        }
    }
    html = f"<script>self.__next_f.push([1,{json.dumps(json.dumps(raw))}]);</script>"
    url = "https://jobs.ctgoodjobs.hk/job/12345678/analyst"
    inputs = []
    original = parsers._extract_detail_payload

    def counted(value):
        inputs.append(len(value))
        return original(value)

    async def fetch(_):
        return html

    monkeypatch.setattr(parsers, "_extract_detail_payload", counted)
    scraper = CTGoodJobsBrowserPageScraper(page_content_fetcher=fetch)
    response = await scraper.fetch_page_html(url, stage="detail_page")
    parsed = parsers.parse_detail_page(
        scraper.take_detail_document(response),
        url=url,
        source_classification_id="ctgoodjobs:021",
        source_classification_name="IT",
        source_classification_slug="information-technology",
    )
    assert parsed["title"] == "Analyst" and parsed["job_id"] == "12345678"
    assert "ctgoodjobs:021" in str(parsed["source_attribute_evidence"])
    assert inputs == [len(html)] and scraper.take_detail_document(html) is html


@pytest.mark.asyncio
async def test_ctgoodjobs_listing_parsed_once_and_never_leaks_scope(monkeypatch):
    html = '<script type="application/ld+json">{"@type":"ItemList","itemListElement":[{"url":"/job/12345678/analyst"}]}</script>'
    url = "https://jobs.ctgoodjobs.hk/jobs/it?page=2"
    reads = []
    original = parsers._extract_item_list_json

    def counted(value):
        reads.append(len(value))
        return original(value)

    async def fetch(_):
        return html

    monkeypatch.setattr(parsers, "_extract_item_list_json", counted)
    scraper = CTGoodJobsBrowserPageScraper(page_content_fetcher=fetch)
    response = await scraper.fetch_page_html(url, stage="category_page")
    parsed = parsers.parse_category_page(
        scraper.take_category_document(response),
        category_slug="it",
        page=2,
        url=url,
        source_classification_id="ctgoodjobs:021",
        source_classification_name="IT",
    )
    assert parsed["job_ids"] == ["12345678"]
    assert parsed["source_classification_id"] == "ctgoodjobs:021" and parsed["page"] == 2
    assert reads == [len(html)] and scraper.take_category_document(html) is html


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "text", "classification"),
    [
        (200, "Verify you are human", "waf_challenge"),
        (429, "Too many requests", "ip_blocked"),
        (403, "Access denied", "access_denied"),
    ],
)
async def test_ctgoodjobs_never_retries_a_restriction(status, text, classification):
    import httpx
    from app.scraper.ctgoodjobs.html_fetcher import fetch_html_document

    requests = []

    def reply(request):
        requests.append(request)
        return httpx.Response(status, text=text)

    async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
        with pytest.raises(ManualActionRequiredError) as raised:
            await fetch_html_document(
                "https://jobs.ctgoodjobs.hk/jobs/it",
                stage="category_page",
                client=client,
                max_attempts=4,
            )
    assert len(requests) == 1 and raised.value.classification == classification


def test_verified_tab_attach_ready_has_no_unconditional_wait():
    from unittest.mock import Mock
    from app.scraper.browser_wait import wait_for_attachment

    page, token = Mock(), Mock()
    page.evaluate.return_value = True
    wait_for_attachment(page, token)
    token.raise_if_cancelled.assert_called_once()
    page.wait_for_timeout.assert_not_called()


def test_verified_browser_does_not_infer_empty_from_a_blank_document():
    from app.sources.seek.parsers import build_seek_browser_listing_payload

    def payload(count):
        return build_seek_browser_listing_payload(
            apollo_cache=None,
            dom_cards=[],
            total_count_hint=count,
            classification_id=6281,
            page=1,
            require_empty_evidence=True,
        )

    with pytest.raises(ValueError, match="no cards"):
        payload(None)
    assert payload(0)["totalCount"] == 0
