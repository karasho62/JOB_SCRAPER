"""Exercise real Chromium pagination with every request fulfilled locally."""

from pathlib import Path

import httpx
import pytest

from app.sources.connectors.agencies.robert_walters import RobertWaltersHKConnector
from app.sources.connectors.boards.jump_mingpao import JumpMingPaoConnector
from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

pytestmark = pytest.mark.integration

# Every direct URL returns page 1. Only the live document can reveal later jobs.
_JUMP = """
<div class="job-item"><a id="job"></a></div>
<ul class="pagination"><li class="active"><span id="num"></span></li></ul>
<a class="next" href="#" onclick="setTimeout(() => show(++n), 75); return false">Next</a>
<script>
let n = 1;
function show(page) {
    document.getElementById('num').textContent = page;
    const job = document.getElementById('job');
    job.href = '/job/detail/Jobs/2/IT2600' + page + '/dev';
    job.textContent = 'Developer ' + page;
}
show(n);
</script>
"""

_ROBERT = """
<div class="search-result"><div class="search-result-title"><h3><a id="job"></a></h3></div></div>
<ul class="searchResults-pagination-list">
<li class="searchResults-pagination-item is-active" id="num"></li>
<li class="searchResults-pagination-item" id="more" onclick="setTimeout(() => show(++n), 75)"></li></ul>
<script>
let n = 1;
function show(page) {
    document.getElementById('num').textContent = page;
    document.getElementById('more').textContent = page + 1;
    const job = document.getElementById('job');
    job.href = '/jobs/192392' + page + '-eng.html';
    job.textContent = 'Developer ' + page;
}
show(n);
</script>
"""


@pytest.mark.parametrize(
    "connector_cls,html", [(JumpMingPaoConnector, _JUMP), (RobertWaltersHKConnector, _ROBERT)]
)
async def test_js_pagination_continues_and_recovers_on_a_fresh_profile(connector_cls, html):
    target = {"native_id": "technology"}
    requests = []

    async def serve(route):
        if route.request.resource_type == "document":
            requests.append(route.request.url)
            await route.fulfill(status=200, content_type="text/html", body=html)
        else:
            await route.abort()

    async with httpx.AsyncClient() as client:
        for numbers in ((1, 2, 3, 4), (4,)):
            requests.clear()
            connector = connector_cls()
            async with GenericBrowserSourceRunner(source_site=connector.source_site) as runner:
                profile = Path(runner._temp_dir.name)
                await runner._context.route("**/*", serve)
                click = runner.click_pagination_item

                async def immediate(*, click_fn=click, **kwargs):
                    return await click_fn(**kwargs, wait_ms=0)

                runner.click_pagination_item = immediate
                ids = set()
                for page in numbers:
                    result = await connector.fetch_listing_page(
                        client, target, page, browser_runner=runner
                    )
                    assert len(result.cards) == 1
                    assert result.cards[0].title == f"Developer {page}"
                    ids.add(result.cards[0].source_job_id)
                assert len(ids) == len(numbers)
                # Direct page 1, direct page 2 and the first fallback navigation.
                # Pages 3+ reuse this tab without probing stale URLs.
                assert len(requests) == (3 if numbers[0] == 1 else 2)
            assert not profile.exists()


async def test_unchanged_results_do_not_advance_the_resume_cursor():
    async def serve(route):
        html = _JUMP.replace("setTimeout(() => show(++n), 75)", "void 0")
        await route.fulfill(content_type="text/html", body=html)

    async with GenericBrowserSourceRunner(source_site="jump_mingpao") as runner:
        await runner._context.route("**/*", serve)
        base = "https://pagination.invalid/jobs"
        runner.navigation_timeout_ms = 500
        with pytest.raises(TimeoutError, match="did not display new job cards"):
            await runner.click_pagination_item(
                base_url=base, target_page=2, item_selectors=("a.next",),
                wait_selector="a[href*='/job/detail/']", wait_ms=0,
            )
        assert not runner.can_continue_pagination(base, 3)


async def test_error_documents_are_never_parsed_as_empty_or_live_job_pages():
    from app.sources.connectors.base import SourceBlockedError

    requests = []

    async def serve(route):
        status = int(route.request.url.rsplit("/", 1)[1])
        requests.append(status)
        await route.fulfill(
            status=status,
            content_type="text/html",
            headers={"Retry-After": "120"} if status == 429 else {},
            body="<h1>Previous vacancy</h1>" + ("A" * 30_000),
        )

    async with GenericBrowserSourceRunner(source_site="jump_mingpao") as runner:
        await runner._context.route("**/*", serve)
        for status in (404, 410, 500, 403, 503, 429):
            expected = SourceBlockedError if status in {403, 429, 503} else httpx.HTTPStatusError
            with pytest.raises(expected) as failure:
                await runner.fetch_page(
                    f"https://offline.example/{status}", wait_selector=".missing",
                )
            if expected is SourceBlockedError:
                assert failure.value.http_status == status
            else:
                assert failure.value.response.status_code == status
                assert failure.value.request.url.path == f"/{status}"
        assert 100 < runner.retry_window.remaining() <= 120
        assert requests == [404, 410, 500, 403, 503, 429]
