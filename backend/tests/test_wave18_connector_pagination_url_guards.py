"""Wave 18F regression tests for connector pagination bounds, cursors, and URL joins."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

import httpx
import pytest

from app.sources.connectors.agencies.adecco_hk import AdeccoHKConnector
from app.sources.connectors.agencies.hays import HaysHKConnector, _HaysCursor
from app.sources.connectors.base import ListingCard, ListingPageResult, normalize_url
from app.sources.connectors.boards.recruit_hk import RecruitHKConnector
from app.sources.connectors.jobspy_base import JobSpySourceConnector
from app.sources.linkedin.request import (
    clamp_linkedin_start_offset,
    iter_linkedin_start_offsets,
)


@pytest.mark.parametrize(
    ("href", "base_url", "expected"),
    [
        ("javascript:void(0)", "https://example.com/jobs", "https://example.com/jobs"),
        ("  MAILTO:hr@example.com  ", "https://example.com/jobs", "https://example.com/jobs"),
        ("tel:+85212345678", "https://example.com/jobs", "https://example.com/jobs"),
        ("data:text/html,<script>", "https://example.com/jobs", "https://example.com/jobs"),
        ("#section-2", "https://example.com/jobs", "https://example.com/jobs"),
        ("http:///missing-host", "https://example.com/jobs", "https://example.com/jobs"),
        ("/jobs/123\r\n?src=list", "https://example.com/search", "https://example.com/jobs/123?src=list"),
        ("//cdn.example.com/jobs/1", "https://example.com/search", "https://cdn.example.com/jobs/1"),
        ("/jobs/1", "", "/jobs/1"),
    ],
)
def test_normalize_url_sanitizes_control_chars_fragments_and_unsafe_schemes(
    href: str,
    base_url: str,
    expected: str,
) -> None:
    assert normalize_url(href, base_url) == expected


@pytest.mark.parametrize("raw_page", [0, -3])
def test_adecco_parse_listing_response_clamps_non_positive_page_for_next_page(
    raw_page: int,
) -> None:
    connector = AdeccoHKConnector()
    payload = {
        "jobs": [
            {
                "jobId": "job-1",
                "jobTitle": "Backend Engineer",
                "jobUrl": "/en-hk/jobs/job-1",
                "cityName": "Hong Kong",
            }
        ],
        "pagination": {"total": 50},
    }

    result = connector.parse_listing_response(
        payload,
        target_native_id="all",
        target_label="All Jobs",
        page=raw_page,
    )

    assert result.has_more is True
    assert result.next_page == 2


def test_adecco_parse_listing_response_rejects_bool_page() -> None:
    connector = AdeccoHKConnector()
    with pytest.raises(ValueError, match="page"):
        connector.parse_listing_response(
            {"jobs": []},
            target_native_id="all",
            target_label="All Jobs",
            page=cast(Any, True),
        )


class _DummyJobSpyConnector(JobSpySourceConnector):
    source_site = "indeed_hk"
    jobspy_site_name = "indeed"
    results_per_page = 10

    def categories(self) -> tuple[Any, ...]:
        return ()

    def parse_jobspy_rows(
        self,
        rows: list[Mapping[str, Any]],
        *,
        classification_id: str | None = None,
        classification_name: str | None = None,
    ) -> list[ListingCard]:
        return [
            ListingCard(
                source_job_id=str(row["id"]),
                source_url=f"https://example.com/jobs/{row['id']}",
                title=f"Role {row['id']}",
                source_classification_id=classification_id,
                source_classification_name=classification_name,
            )
            for row in rows
        ]


@pytest.mark.asyncio
async def test_jobspy_clamps_non_positive_page_rejects_bool_and_validates_page_size() -> None:
    seen_offsets: list[int] = []

    class _RecordingJobSpy(_DummyJobSpyConnector):
        def _call_scrape_jobs(
            self,
            *,
            search_term: str,
            offset: int,
            results_wanted: int,
            proxies: list[str] | None = None,
        ) -> list[Mapping[str, Any]]:
            del search_term, proxies
            seen_offsets.append(offset)
            return [{"id": i} for i in range(results_wanted)]

    connector = _RecordingJobSpy()
    async with httpx.AsyncClient() as client:
        res_zero = await connector.fetch_listing_page(client, {"native_id": "all_hk"}, page=0)
        res_neg = await connector.fetch_listing_page(client, {"native_id": "all_hk"}, page=-5)
        with pytest.raises(ValueError, match="page"):
            await connector.fetch_listing_page(
                client, {"native_id": "all_hk"}, page=cast(Any, True)
            )

    assert seen_offsets == [0, 0]
    assert res_zero.next_page == 2
    assert res_neg.next_page == 2

    connector.results_per_page = 0
    async with httpx.AsyncClient() as client:
        with pytest.raises(ValueError, match="results_per_page"):
            await connector.fetch_listing_page(client, {"native_id": "all_hk"}, page=1)


@pytest.mark.asyncio
async def test_hays_stops_on_non_advancing_cursor_overshoot_and_rejects_bool_page() -> None:
    connector = HaysHKConnector()

    async def _fake_ssr(*_args: Any, **_kwargs: Any) -> str:
        return "<html></html>"

    def _fake_parse(*_args: Any, cursor: _HaysCursor, **_kwargs: Any) -> ListingPageResult:
        cursor.page = 1
        cursor.next_token = "tok-2"
        return ListingPageResult(cards=[], has_more=True, next_page=2)

    async def _fake_cursor_page(
        _client: httpx.AsyncClient,
        *,
        cursor: _HaysCursor,
        page_token: str,
        native_id: str,
        label: str,
    ) -> tuple[ListingPageResult, str | None]:
        del cursor, native_id, label
        # Echo same token while claiming has_more=True -> must raise instead of looping.
        return ListingPageResult(cards=[], has_more=True, next_page=3), page_token

    cast(Any, connector)._fetch_ssr_page = _fake_ssr
    cast(Any, connector).parse_listing_html = _fake_parse
    cast(Any, connector)._fetch_cursor_page = _fake_cursor_page

    async with httpx.AsyncClient() as client:
        with pytest.raises(ValueError, match="page"):
            await connector.fetch_listing_page(
                client, {"native_id": "all"}, page=cast(Any, True)
            )
        with pytest.raises(ValueError, match="did not advance"):
            await connector.fetch_listing_page(client, {"native_id": "all"}, page=3)


@pytest.mark.asyncio
async def test_recruit_hk_rejects_bool_and_bounds_loop_steps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import app.sources.connectors.boards.recruit_hk as recruit_mod

    connector = RecruitHKConnector()

    async def _fake_get_html(*_args: Any, **_kwargs: Any) -> tuple[str, str]:
        return (
            '<html><body><form action="/job/list">'
            '<input type="hidden" name="__VIEWSTATE" value="s0" />'
            '<a class="next-page" href="javascript:__doPostBack(\'pager\',\'Next\')">Next</a>'
            "</form></body></html>",
            "https://www.recruit.com.hk/job/list",
        )

    counter = 0

    async def _fake_post_webforms(*_args: Any, **_kwargs: Any) -> tuple[str, str]:
        nonlocal counter
        counter += 1
        return (
            f'<html><body><form action="/job/list">'
            f'<input type="hidden" name="__VIEWSTATE" value="s{counter}" />'
            '<a class="next-page" href="javascript:__doPostBack(\'pager\',\'Next\')">Next</a>'
            "</form></body></html>",
            "https://www.recruit.com.hk/job/list",
        )

    cast(Any, connector).get_html = _fake_get_html
    cast(Any, connector)._post_webforms = _fake_post_webforms

    async with httpx.AsyncClient() as client:
        with pytest.raises(ValueError, match="page"):
            await connector.fetch_listing_page(
                client, {"native_id": "26000"}, page=cast(Any, True)
            )
        res = await connector.fetch_listing_page(client, {"native_id": "26000"}, page=0)
        assert res.has_more is False
        assert res.next_page is None
        res_p3 = await connector.fetch_listing_page(client, {"native_id": "26000"}, page=3)
        assert res_p3.cards == []
        assert counter <= 3

    async with httpx.AsyncClient() as stalled_client:
        original_read_category = recruit_mod._read_category
        monkeypatch.setattr(
            recruit_mod,
            "_read_category",
            lambda html, cur, req, cid, cname: (original_read_category(html, cur, req, cid, cname)[0], None),
        )
        with pytest.raises(ValueError, match="exceeded target page limit"):
            await connector.fetch_listing_page(
                stalled_client, {"native_id": "26000"}, page=2
            )


def test_linkedin_offset_helpers_reject_bool_inputs() -> None:
    with pytest.raises(ValueError, match="boolean"):
        clamp_linkedin_start_offset(cast(Any, True))
    with pytest.raises(ValueError, match="boolean"):
        iter_linkedin_start_offsets(max_pages=cast(Any, True))
    with pytest.raises(ValueError, match="boolean"):
        iter_linkedin_start_offsets(start_offset=cast(Any, False))
    with pytest.raises(ValueError, match="boolean"):
        iter_linkedin_start_offsets(page_size=cast(Any, True))
