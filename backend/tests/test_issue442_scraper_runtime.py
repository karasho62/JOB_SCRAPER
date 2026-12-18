"""Regression tests for Issue #442 scraper runtime fixes (category_scraper & OfferToday)."""

from __future__ import annotations

from contextlib import nullcontext
from types import SimpleNamespace
from typing import Any, cast

import pytest

from app.scraper.category_scraper import (
    CategoryListScraper,
    JobsDBListingPaginationInconsistentError,
)
from app.scraper.offertoday_browser_runtime import OfferTodayBrowserRuntime
from app.sources.offertoday.listing_contract import OfferTodayBrowserContextLostError


async def _no_sleep(_seconds: float) -> None:
    return None


@pytest.mark.asyncio
async def test_resumed_final_tail_page_empty_above_801_is_terminal_not_inconsistent() -> None:
    calls: list[int] = []
    staged: list[tuple[int, int, list]] = []

    class _TailScraper(CategoryListScraper):
        def _open_listing_client(self):
            return nullcontext(None)

        async def fetch_page(self, _category, page=1, client=None):
            calls.append(page)
            return {"totalCount": 801, "pageSize": 30, "data": []}

    async def stage(**kwargs) -> None:
        staged.append((kwargs["page"], kwargs["total_pages"], kwargs["jobs"]))

    result = await _TailScraper(source_site="jobstreet_sg", sleep=_no_sleep).scrape_category(
        1200,
        max_pages=200,
        start_page=27,
        completed_pages=frozenset(range(1, 27)),
        page_sink=stage,
    )
    assert calls == [27]
    assert staged == [(27, 27, [])]
    assert result["pages_scraped"] == 1
    assert result["total_count"] == 801


@pytest.mark.asyncio
async def test_reverse_walk_empty_final_tail_page_does_not_fail_nonempty_category() -> None:
    staged: list[tuple[int, int, list[str]]] = []

    class _ReverseScraper(CategoryListScraper):
        def _open_listing_client(self):
            return nullcontext(None)

        async def fetch_page(self, _category, page=1, client=None):
            if page == 27:
                return {"totalCount": 801, "pageSize": 30, "data": []}
            return {"totalCount": 801, "pageSize": 30, "data": [{"id": f"job-{page}"}]}

    async def stage(**kwargs) -> None:
        staged.append(
            (kwargs["page"], kwargs["total_pages"], [str(j["id"]) for j in kwargs["jobs"]])
        )

    scraper = _ReverseScraper(source_site="jobstreet_sg", sleep=_no_sleep)
    scraper.reuse_first_page = True
    result = await scraper.scrape_category(1200, max_pages=200, page_sink=stage)
    assert "job-1" in result["job_ids"]
    assert "job-26" in result["job_ids"]
    assert staged[0] == (27, 27, [])


@pytest.mark.asyncio
async def test_reverse_walk_empty_interior_page_still_raises_inconsistent() -> None:
    class _InteriorGapScraper(CategoryListScraper):
        def _open_listing_client(self):
            return nullcontext(None)

        async def fetch_page(self, _category, page=1, client=None):
            if page == 2:
                return {"totalCount": 90, "pageSize": 30, "data": []}
            return {"totalCount": 90, "pageSize": 30, "data": [{"id": f"job-{page}"}]}

    scraper = _InteriorGapScraper(source_site="jobstreet_sg", sleep=_no_sleep)
    scraper.reuse_first_page = True
    with pytest.raises(JobsDBListingPaginationInconsistentError):
        await scraper.scrape_category(1200, max_pages=200)


@pytest.mark.asyncio
async def test_offertoday_target_crashed_triggers_context_lost_and_preflight_recovery() -> None:
    runtime = OfferTodayBrowserRuntime(headed=False)
    runtime._runtime_started = True

    class _CrashingPage:
        url = "https://www.offertoday.com/hk/search"

        async def evaluate(self, script, _arg=None):
            if "document.cookie" in script:
                return None
            raise RuntimeError("Page.evaluate: Target crashed")

    runtime._page = cast(Any, _CrashingPage())
    with pytest.raises(OfferTodayBrowserContextLostError):
        await runtime.fetch_listing_page({"keyword": "", "page": 1})

    restart_calls = 0

    class _HealthyPage:
        url = "https://www.offertoday.com/hk/search"

        async def evaluate(self, script, _arg=None):
            if "document.cookie" in script:
                return None
            return {
                "httpStatus": 200,
                "responseUrl": "https://www.offertoday.com/wapi/geek/recommend/search/list",
                "text": '{"code": 0, "data": {"resultList": [{"jobId": "1"}]}}',
            }

    async def _fake_restart() -> None:
        nonlocal restart_calls
        restart_calls += 1
        runtime._page = cast(Any, _HealthyPage())

    runtime.restart_after_browser_loss = _fake_restart  # type: ignore[method-assign]
    result = await runtime.require_healthy_session()
    assert restart_calls == 1
    assert result.healthy is True
    assert result.listing_result_count == 1


@pytest.mark.asyncio
async def test_offertoday_preflight_retries_invalid_payload_once_via_warmup() -> None:
    runtime = OfferTodayBrowserRuntime(headed=False)
    runtime._runtime_started = True
    warmup_calls = 0
    responses = iter(
        [
            {"httpStatus": 200, "responseUrl": "https://www.offertoday.com/hk/search", "text": "<html></html>"},
            {"httpStatus": 200, "responseUrl": "https://www.offertoday.com/wapi/geek/recommend/search/list", "text": '{"code": 0, "data": {"resultList": []}}'},
        ]
    )

    class _WarmupPage:
        url = "https://www.offertoday.com/hk/search"

        async def evaluate(self, script, _arg=None):
            if "document.cookie" in script:
                return None
            return next(responses)

    async def _fake_warmup() -> None:
        nonlocal warmup_calls
        warmup_calls += 1

    runtime._page = cast(Any, _WarmupPage())
    runtime._warmup_page = _fake_warmup  # type: ignore[method-assign]

    res = await runtime.require_healthy_session()
    assert warmup_calls == 1
    assert res.healthy is True

    # Fails closed if invalid_payload persists after warmup retry
    runtime._page = cast(
        Any,
        SimpleNamespace(
            url="https://www.offertoday.com/hk/search",
            evaluate=lambda script, _arg=None: _async_val(
                None
                if "document.cookie" in script
                else {"httpStatus": 200, "responseUrl": "https://www.offertoday.com/hk/search", "text": "<html></html>"}
            ),
        ),
    )
    with pytest.raises(RuntimeError, match="classification=invalid_payload"):
        await runtime.require_healthy_session()


async def _async_val(val):
    return val
