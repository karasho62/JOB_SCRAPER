"""Wave 5 regression tests for OfferToday browser detail/runtime recovery and RetryWindow."""

from __future__ import annotations

from typing import Any, cast

import pytest

from app.scraper.manual_action import (
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    ManualActionRequiredError,
)
from app.scraper.offertoday_browser_detail_scraper import OfferTodayBrowserDetailScraper
from app.scraper.offertoday_browser_runtime import OfferTodayBrowserRuntime
from app.scraper.retry_after import RetryWindow


class TargetClosedError(RuntimeError):
    """Test double matching Playwright TargetClosedError name."""


@pytest.mark.asyncio
async def test_offertoday_headed_detail_waits_for_manual_verification_on_waf_challenge() -> None:
    calls = 0

    async def fetcher(*, job_id: str, encrypted_job_id: str):
        nonlocal calls
        calls += 1
        if calls == 1:
            return {"code": 0, "data": None}
        return {
            "code": 0,
            "data": {
                "jobId": job_id,
                "encryptJobId": encrypted_job_id,
                "jobName": "Backend Engineer",
                "jobDesc": "<p>Build resilient systems.</p>",
                "companyName": "Acme HK",
            },
        }

    class _FakePage:
        def __init__(self) -> None:
            self.url = "https://www.offertoday.com/web/passport/cm/verify.html?code=123"
            self.waited = False

        async def goto(self, target_url: str, **_kwargs) -> None:
            if "/hk/search" in target_url:
                self.url = target_url
            else:
                self.url = "https://www.offertoday.com/web/passport/cm/verify.html?code=123"

        async def wait_for_url(self, predicate, **_kwargs) -> None:
            self.waited = True
            self.url = "https://www.offertoday.com/hk/job/enc-1"
            assert predicate(self.url) is True

    scraper = OfferTodayBrowserDetailScraper(
        detail_json_fetcher=fetcher,
        headed=True,
    )
    fake_page = _FakePage()
    cast(Any, scraper)._page = fake_page

    result = await scraper.fetch_job_detail("ot-1", encrypted_job_id="enc-1")

    assert fake_page.waited is True
    assert calls == 2
    assert result.parsed_detail is not None
    assert result.parsed_detail["title"] == "Backend Engineer"


@pytest.mark.asyncio
async def test_offertoday_reuse_open_browser_target_closed_in_warmup_raises_manual_action() -> None:
    class _ClosedPage:
        async def goto(self, *_args, **_kwargs) -> None:
            raise TargetClosedError("Target page, context or browser has been closed")

    runtime = OfferTodayBrowserRuntime(
        resume_strategy=RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    )
    runtime._page = cast(Any, _ClosedPage())

    with pytest.raises(ManualActionRequiredError) as raised:
        await runtime._warmup_page()

    assert raised.value.stage == "browser_session"
    assert "reusable OfferToday browser session" in str(raised.value)


def test_retry_window_restore_deadline_and_giant_integer_header() -> None:
    window = RetryWindow("linkedin")

    window.restore_deadline("not-a-timestamp")
    window.restore_deadline("2099-01-01T00:00:00")
    assert window.remaining() > 0

    window_huge = RetryWindow("linkedin")
    window_huge.observe("9" * 5000)
    assert window_huge.remaining() > 3600
