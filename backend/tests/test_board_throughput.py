"""Offline board performance and integrity regressions for #704."""

from __future__ import annotations

import json
from types import SimpleNamespace

import httpx
import pytest

from app.services.source_verification import action_kind
from app.sources.connectors.base import SourceBlockedError
from app.sources.connectors.boards.glassdoor_hk import GlassdoorHKConnector
from app.sources.connectors.boards.indeed_hk import IndeedHKConnector
from app.sources.connectors.boards.jobmarket_hk import (
    JobMarketHKConnector,
    parse_jobmarket_hk_detail_payload,
    parse_jobmarket_hk_search_payload,
)
from app.sources.connectors.boards.wantedly import parse_wantedly_detail_html
from app.workflows.generic_source_flows import _build_manual_action_from_block
from scripts.benchmark_glassdoor_batch import check_batch


def test_pinned_glassdoor_one_native_detail_batch_for_25_unique_records():
    result = check_batch()
    assert result["operations"] == ["JobSearchResultsQuery", "JobDetails"]
    assert result["complete"] == result["unique"] == 25


def test_glassdoor_detail_warning_is_not_a_successful_empty_page():
    with pytest.raises(SourceBlockedError) as blocked:
        check_batch(detail_status=403)
    assert blocked.value.classification == "access_denied"
    assert blocked.value.http_status == 403


@pytest.mark.parametrize("source", [GlassdoorHKConnector, IndeedHKConnector])
def test_only_matching_jobspy_duplicates_can_complete_missing_evidence(source):
    connector = source()
    empty = {"id": "gd-123", "title": "Tester", "company": "Fixture"}
    full = {**empty, "description": "Review equipment."}
    other = {**full, "id": "gd-222"}
    cards = connector.parse_jobspy_rows([empty, other, full])
    assert [card.source_job_id for card in cards] == ["123", "222"]
    assert cards[0].has_full_detail and cards[0].description == "Review equipment."
    (partial,) = connector.parse_jobspy_rows([empty, {**full, "company": "Other"}])
    assert not partial.has_full_detail and not connector.hydrate_detail_from_listing(
        partial.to_listing_payload()
    )
    with pytest.raises(SourceBlockedError):
        connector.parse_jobspy_rows([other, full, {**full, "description": "Verify you are human"}])


@pytest.mark.parametrize(
    ("error", "kind"),
    [
        ("response status code 429 (blocked)", "server_wait"),
        ("HTTP 403", "access_denied"),
        ("HTTP 403 Cloudflare challenge", "verification"),
    ],
)
def test_jobspy_never_loses_failures_hidden_in_table_metadata(error, kind):
    table = SimpleNamespace(
        attrs={"errors": {"glassdoor": error + " https://example.test/private"}}
    )
    connector = GlassdoorHKConnector(scrape_fn=lambda **kwargs: table)
    with pytest.raises(SourceBlockedError) as blocked:
        connector._call_scrape_jobs(search_term="Engineer", offset=0, results_wanted=25)
    action = _build_manual_action_from_block(
        source_site="glassdoor_hk",
        stage="listing",
        exc=blocked.value,
        resume_context={},
    )
    assert (
        action_kind(
            {"stage": action.stage, "classification": action.classification, "code": action.code}
        )
        == kind
    )
    assert "private" not in str(action.evidence) + action.message


def test_jobmarket_reuse_requires_full_job_sections_and_matching_identity():
    item = {
        "_id": "12345678",
        "jobTitle": "Analyst",
        "jobDesc1": "<p>Work on systems.</p>",
        "jobDesc2": "<p>Three years of experience.</p>",
        "postStartDate": "2026-12-01",
        "employmentTypeList": ["full-time"],
        "jobIndustry": "11",
        "company": {"_id": "A01", "companyDisplayName": "Fixture"},
    }
    connector = JobMarketHKConnector()

    def card(**patch):
        return (
            parse_jobmarket_hk_search_payload(
                {"data": [{**item, **patch}]},
                classification_id="jobmarket_hk:11",
                classification_name="IT",
            )
            .cards[0]
            .to_listing_payload()
        )

    complete = card()
    hydrated = connector.hydrate_detail_from_listing(complete)
    detail = parse_jobmarket_hk_detail_payload(
        {"data": item}, source_url=complete["source_url"], fallback_card=complete
    )
    assert hydrated
    assert hydrated.to_parsed_job() == detail.to_parsed_job()
    for partial in (
        card(jobDesc2=""),
        card(jobDesc1="Short…"),
        card(company={}),
        card(jobDesc2="<p></p>"),
    ):
        assert (
            not partial["has_full_detail"]
            and connector.hydrate_detail_from_listing(partial) is None
        )
    with pytest.raises(ValueError, match="different job ID"):
        connector.hydrate_detail_from_listing({**complete, "source_job_id": "321"})
    with pytest.raises(ValueError):
        card(_id="../invalid")


@pytest.mark.asyncio
async def test_jobmarket_invalid_id_before_transport():
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: pytest.fail("HTTP not expected"))
    ) as client:
        with pytest.raises(ValueError):
            await JobMarketHKConnector().fetch_job_detail(client, {"source_job_id": "../invalid"})


def test_wantedly_no_duplicate_graph_traversal_or_foreign_apollo_fields(monkeypatch):
    from app.sources.connectors import base

    graph = {
        "@graph": [
            {"@type": "Organization", "@id": "#org", "name": "Expected"},
            {
                "@type": "JobPosting",
                "title": "Engineer",
                "description": "Long job details",
                "url": "https://www.wantedly.com/projects/12345",
                "hiringOrganization": {"@id": "#org"},
            },
        ]
    }
    next_data = {
        "props": {
            "pageProps": {
                "__apollo": {
                    "graphqlGatewayInitialState": {
                        "JobPost:45678": {
                            "id": "45678",
                            "title": "Wrong",
                            "detailDescription": {"plainBody": "Unrelated role"},
                        }
                    }
                }
            }
        }
    }
    ld = f'<script type="application/ld+json">{json.dumps(graph)}</script>'
    embedded = f'<script id="__NEXT_DATA__">{json.dumps(next_data)}</script>'
    args = {
        "source_url": "https://www.wantedly.com/projects/12345",
        "fallback_card": {"source_job_id": "12345"},
    }
    count = []
    read = base._JsonScripts.read

    def observed(parser, html):
        count.append(parser.script_id)
        return read(parser, html)

    monkeypatch.setattr(base._JsonScripts, "read", observed)
    detail = parse_wantedly_detail_html(ld + embedded, **args)
    assert (
        detail.company_name == "Expected"
        and detail.title == "Engineer"
        and detail.description == "Long job details"
    )
    assert count.count(None) == 1
    with pytest.raises(ValueError, match="different project ID"):
        parse_wantedly_detail_html(embedded, **args)
