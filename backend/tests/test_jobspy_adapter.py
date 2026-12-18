"""JobSpy fetch, normalization and error handling without contacting any job board."""

import asyncio
import threading

import httpx
import pytest
from sqlalchemy.exc import IntegrityError

from app.scraper.proxy_rotation import SourceProxyRuntime
from app.scraper.request_errors import crawl_error_message
from app.sources.connectors.base import SourceBlockedError
from app.sources.connectors.boards.glassdoor_hk import GlassdoorHKConnector
from app.sources.connectors.boards.indeed_hk import IndeedHKConnector
from app.sources.linkedin.request import fetch_linkedin_jobs_via_jobspy


async def fetch(source, scrape):
    if source == "linkedin":
        return await fetch_linkedin_jobs_via_jobspy(
            scrape_fn=scrape,
            proxy_runtime=SourceProxyRuntime(source_site=source, enabled=False),
        )
    connector = (IndeedHKConnector if source == "indeed" else GlassdoorHKConnector)(scrape_fn=scrape)
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: pytest.fail("Unexpected HTTP"))) as client:
        page = await connector.fetch_listing_page(
            client, {"native_id": "all_hk", "proxy_url": "https://example.test"}, page=1,
        )
        return [card.to_listing_payload() for card in page.cards]


@pytest.mark.parametrize("source", ["indeed", "glassdoor", "linkedin"])
async def test_one_bad_salary_does_not_discard_the_page_and_table_work_runs_off_loop(source):
    loop_thread = threading.get_ident()
    threads = []

    class Table:
        def to_dict(self, orient):
            assert orient == "records"
            threads.append(threading.get_ident())
            return [
                {
                    "id": str(110 + index), "title": "QA Analyst", "company": "Acme",
                    "min_amount": low, "max_amount": high, "currency": "HKD",
                }
                for index, (low, high) in enumerate([
                    ("NaN", "negotiable"), ("35,000.00", "40000.50"), (97.5, 120),
                    (float("inf"), float("nan")), (True, False), (None, 10000),
                ])
            ]

    def scrape(**kwargs):
        threads.append(threading.get_ident())
        return Table()

    cards = await fetch(source, scrape)
    assert len(threads) == 2 and loop_thread not in threads
    assert [card["source_job_id"] for card in cards] == [str(index) for index in range(110, 116)]
    assert [card.get("salary_range") for card in cards] == [
        None, "HKD 35,000 - 40,000.5", "HKD 97.5 - 120", None, None, "HKD 10,000",
    ]


@pytest.mark.parametrize("source", ["indeed", "linkedin"])
async def test_bad_result_does_not_commit_false_end_of_results(source):
    assert await fetch(source, lambda **kwargs: []) == []
    for response in (None, "not a table", [None], [{"unknown_field": 1}]):
        with pytest.raises(ValueError, match="JobSpy"):
            await fetch(source, lambda payload=response, **kwargs: payload)


@pytest.mark.parametrize("source", ["indeed", "glassdoor", "linkedin"])
async def test_cancel_waits_for_active_jobspy_call_before_worker_exit(source):
    started = threading.Event()
    release = threading.Event()
    completed = threading.Event()

    def scrape(**kwargs):
        started.set()
        assert release.wait(5)
        completed.set()
        return []

    task = asyncio.create_task(fetch(source, scrape))
    try:
        assert await asyncio.to_thread(started.wait, 2)
        for _ in range(2):
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=2)
    assert completed.is_set()


@pytest.mark.parametrize("source", ["indeed", "linkedin"])
@pytest.mark.parametrize("blocked", [True, False])
async def test_jobspy_diagnostics_exclude_transport_secrets(source, blocked):
    def scrape(**kwargs):
        reason = "HTTP 403" if blocked else "Not available"
        raise OSError(f"{reason} https://user:private@host.test/?key=private")

    with pytest.raises(RuntimeError) as failure:
        await fetch(source, scrape)
    if blocked and source == "indeed":
        assert isinstance(failure.value, SourceBlockedError)
        assert failure.value.evidence == {"error_type": "OSError"}
    assert "private" not in str(failure.value)
    assert failure.value.__suppress_context__


def test_operator_diagnostics_keep_status_without_urls_or_sql_values():
    url = "https://user:private@example.test/1234?token=private"
    request = httpx.Request("GET", url)
    with pytest.raises(httpx.HTTPStatusError) as failure:
        httpx.Response(500, request=request).raise_for_status()

    assert crawl_error_message(failure.value) == "Source request returned HTTP 500"
    assert crawl_error_message(httpx.ReadTimeout(url)) == "Source request timed out (ReadTimeout)"
    error = IntegrityError("INSERT ...", {"raw_data": "private"}, ValueError("private"))
    assert crawl_error_message(error) == "Database operation failed (IntegrityError)"
    assert crawl_error_message(RuntimeError(f"Page load failed at {url}")) == "Page load failed at [URL omitted]"


@pytest.mark.parametrize("source", ["linkedin", "indeed", "glassdoor"])
async def test_missing_values_cannot_merge_unrelated_jobs_or_poison_other_fields(source):
    class Missing:
        def __bool__(self):
            raise TypeError("missing values have no truth value")

        def __str__(self):
            return "<NA>"

    missing = Missing()

    def scrape(**kwargs):
        return [
            {
                "id": missing, "title": "Engineer", "company": missing, "job_url": missing,
                "job_url_direct": (
                    f"https://fixture.test/jobs/view/{number}?jk={number}"
                ),
                "date_posted": "NaT", "job_function": ["IT", missing],
                "currency": missing, "interval": missing, "min_amount": "9" * 10000,
            }
            for number in [123, 456]
        ]

    cards = await fetch(source, scrape)
    assert [card["source_job_id"] for card in cards] == ["123", "456"]
    for card in cards:
        for name in ("company_name", "posted_date", "salary_range"):
            assert not card.get(name)
        if source == "linkedin":
            assert card["job_functions"] == ["IT"]


@pytest.mark.parametrize("source", ["linkedin", "indeed"])
async def test_jobspy_table_errors_cannot_leak_records(source):
    class Table:
        def to_dict(self, orient):
            raise ValueError("private job payload")

    with pytest.raises(ValueError, match="table conversion failed") as failure:
        await fetch(source, lambda **kwargs: Table())
    assert "private" not in str(failure.value)
    assert failure.value.__suppress_context__
