"""Verification outranks cached vacancy markup on both priority sources."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from app.scraper.browser_wait import challenge_headers
from app.scraper.category_scraper import _VerifiedBrowserCDPListingClient
from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper
from app.scraper.jobsdb_browser_detail_scraper import JobsDBBrowserDetailScraper
from app.scraper.manual_action import ManualActionRequiredError
from app.sources.ctgoodjobs.parsers import CTDetailDocument
from app.sources.seek.parsers import extract_seek_redux_data, parse_seek_detail_page


def test_seek_ignores_references_escaped_script_text_and_empty_placeholder():
    first = {"jobdetails": {"result": {"job": {"id": "321", "content": "Analyst"}}}}
    script = "window.SEEK_REDUX_DATA=" + json.dumps(first)
    page = (
        "<script>if(window.SEEK_REDUX_DATA) { start(); } window.SEEK_REDUX_DATA = {};</script>"
        f"<script>const raw = {json.dumps(script)};</script><script>{script};</script>"
    )
    assert extract_seek_redux_data(page) == first
    assert parse_seek_detail_page(page, job_id="321")["description_html"] == "Analyst"
    assert parse_seek_detail_page(page + script.replace("321", "123"), job_id="123") is None
    assert extract_seek_redux_data("window.SEEK_REDUX_DATA; " + json.dumps(first)) is None


def test_ct_recommendation_cannot_supply_current_vacancy_body():
    def markup(data):
        return f'<script type="application/ld+json">{json.dumps(data)}</script>'

    suggestion = {"@type": "JobPosting", "description": "Another vacancy"}
    page = markup({"@type": "ItemList", "itemListElement": [suggestion]})
    assert CTDetailDocument.read(page).posting is None
    page += markup({"@type": "JobPosting", "description": " "})
    page += markup({"@type": "JobPosting", "description": "Current role"})
    assert CTDetailDocument.read(page).posting["description"] == "Current role"
    first = markup({"@type": "JobPosting", "title": "Current role", "description": ""})
    assert not CTDetailDocument.read(first + markup(suggestion)).posting["description"]


def test_header_filter_does_not_keep_session_material():
    response = SimpleNamespace(all_headers=lambda: {"Set-Cookie": "private", "CF-Mitigated": "Challenge"})
    assert challenge_headers(response) == {"cf-mitigated": "challenge"}
    assert challenge_headers(SimpleNamespace(headers={"set-cookie": "private"})) == {}
    assert not challenge_headers(None)


@pytest.mark.asyncio
@pytest.mark.parametrize("site,stage", [
    ("jobsdb", "detail_page"), ("jobstreet_sg", "detail_page"),
    ("ctgoodjobs", "category_page"), ("ctgoodjobs", "detail_page"),
])
@pytest.mark.parametrize("status", [200, 403])
async def test_explicit_header_yields_immediately_once_even_without_a_dom(site, stage, status):
    url = "https://jobs.ctgoodjobs.hk/job/321/analyst"
    scraper = (
        CTGoodJobsBrowserPageScraper(max_attempts=3) if site == "ctgoodjobs"
        else JobsDBBrowserDetailScraper(source_site=site)
    )
    page = SimpleNamespace(
        goto=Mock(return_value=SimpleNamespace(status=status, headers={"CF-Mitigated": "Challenge"})),
        url=url, evaluate=Mock(), title=Mock(), content=Mock(),
    )
    scraper._sync_page = page
    scraper._runtime_started = True
    with pytest.raises(ManualActionRequiredError) as raised:
        if site == "ctgoodjobs":
            await scraper.fetch_page_html(url, stage=stage)
        else:
            await scraper.fetch_job_detail("321")
    assert raised.value.classification == "waf_challenge"
    assert raised.value.evidence["reason"] == "cloudflare_mitigated_challenge"
    page.goto.assert_called_once()
    page.evaluate.assert_not_called()
    page.content.assert_not_called()
    page.title.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("direct", [True, False])
async def test_listing_skips_card_wait_after_positive_header(monkeypatch, direct):
    origin = "https://hk.jobsdb.com"
    client = _VerifiedBrowserCDPListingClient(source_site="jobsdb", base_url=origin)
    headers = {"CF-Mitigated": "Challenge"}
    page = SimpleNamespace(
        url=origin,
        goto=AsyncMock(return_value=SimpleNamespace(
            status=200, headers=headers if direct else {}, all_headers=AsyncMock(return_value=headers),
        )),
        title=AsyncMock(return_value=""), wait_for_function=AsyncMock(),
        evaluate=AsyncMock(), content=AsyncMock(),
    )
    monkeypatch.setattr(client, "_pick_reusable_page", AsyncMock(return_value=page))
    with pytest.raises(ManualActionRequiredError) as raised:
        await client.fetch_category_page(classification_id=1, page=2, page_url=origin + "/jobs?page=2")
    assert raised.value.classification == "waf_challenge"
    assert raised.value.evidence["reason"] == "cloudflare_mitigated_challenge"
    page.goto.assert_awaited_once()
    page.wait_for_function.assert_not_called()
    page.evaluate.assert_not_called()
    page.content.assert_not_called()
