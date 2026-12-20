"""Offline, deterministic replay for #701–703. No database, site or model traffic.

Run with the target revision's backend on PYTHONPATH and JOB_SCRAPER_ENV_FILE empty.
Print times for mock transport and parsing only. Do not extrapolate to live rates.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import statistics
import subprocess
import sys
import time
from contextlib import asynccontextmanager, nullcontext
from typing import Any

import httpx

from app.scraper.category_scraper import CategoryListScraper
from app.scraper.ctgoodjobs.detail_scraper import parse_detail_page
from app.scraper.ctgoodjobs.list_scraper import parse_category_page
from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper
from app.sources.seek.parsers import parse_seek_detail_page

_IDS = [str(90100000 + i) for i in range(40)]
_DESCRIPTION = "<p>Review data quality and test equipment in Hong Kong.</p>" * 32
_STATE = "structured text " * 3000
_CLASSIFICATIONS = [6281, 1200, 1210, 1220, 1230]


def _documents(source: str) -> list[tuple[str, str]]:
    fixtures = []
    for identity in _IDS:
        title = f"Test engineer {identity}"
        if source == "ctgoodjobs":
            job: dict[str, Any] = {
                "jobId": identity,
                "jobTitle": title,
                "companyName": "Fixture",
                "jobDescription": _DESCRIPTION,
            }
            payload = json.dumps({"jobContent": job, "state": _STATE})
            text = f"<script>self.__next_f.push([1,{json.dumps(payload)}]);</script>"
        else:
            job = {
                "id": identity,
                "title": title,
                "advertiser": {"name": "Fixture"},
                "content": _DESCRIPTION,
                "state": _STATE,
            }
            state = json.dumps({"jobdetails": {"result": {"job": job}}})
            text = f"<script>window.SEEK_REDUX_DATA={state};</script>"
        fixtures.append((identity, text))
    return fixtures


async def _no_delay(_: float) -> None:
    return None


async def _listing(source: str, classifications: int) -> dict[str, int]:
    keys = _CLASSIFICATIONS[:classifications]
    depth = 10 // len(keys)
    calls, pages, clients = [], [], []
    seen: set[str] = set()

    def handle(request: httpx.Request) -> httpx.Response:
        key = int(request.url.params["classification"])
        page = int(request.url.params["page"])
        calls.append((key, page))
        start = (keys.index(key) * depth + page - 1) * 31
        cards = [{"id": str(30000000 + i)} for i in range(start, start + 32)]
        return httpx.Response(200, json={"data": cards, "totalCount": 32 * depth})

    @asynccontextmanager
    async def open_client():
        clients.append(1)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handle), trust_env=False
        ) as client:
            yield client

    async def stage(*, category_id: int, page: int, jobs: list[dict], **_: Any) -> None:
        pages.append((category_id, page))
        seen.update(row["id"] for row in jobs)

    class ReplayScraper(CategoryListScraper):
        def _open_listing_client(self):
            return open_client()

    scraper = ReplayScraper(source_site=source, sleep=_no_delay)
    scraper.reuse_first_page = True
    async with getattr(scraper, "listing_session", nullcontext)():
        for key in keys:
            await scraper.scrape_category(key, max_pages=depth, page_sink=stage)
    expected = {(key, page) for key in keys for page in range(1, depth + 1)}
    assert len(calls) == len(pages) == 10 and expected == set(calls) == set(pages)
    assert len(seen) == 311
    return {
        "pages": len(pages),
        "requests": len(calls),
        "clients": len(clients),
        "unique": len(seen),
        "overlap": 320 - len(seen),
    }


async def _ct_listings() -> dict[str, int]:
    calls, identities = [], set()

    async def fetch(url: str) -> str:
        calls.append(url)
        offset = (len(calls) - 1) * 31
        items = [
            {"url": f"https://jobs.ctgoodjobs.hk/job/{80000000 + i}/sample"}
            for i in range(offset, offset + 32)
        ]
        data = {"@type": "ItemList", "numberOfItems": 32, "itemListElement": items}
        return f'<script type="application/ld+json">{json.dumps(data)}</script>'

    scraper = CTGoodJobsBrowserPageScraper(page_content_fetcher=fetch)
    for page in range(1, 11):
        url = f"https://jobs.ctgoodjobs.hk/jobs/it?page={page}"
        html = await scraper.fetch_page_html(url, stage="category_page")
        parsed = parse_category_page(
            getattr(scraper, "take_category_document", lambda value: value)(html),
            category_slug="it",
            source_classification_id="ctgoodjobs:021",
            source_classification_name="IT",
            page=page,
            url=url,
        )
        identities.update(parsed["job_ids"])
    assert len(identities) == 311 and len(calls) == 10
    return {"requests": len(calls), "unique": len(identities), "overlap": 320 - len(identities)}


async def _detail(source: str, fixtures: list[tuple[str, str]]) -> dict[str, int]:
    seen: set[str] = set()
    fetches = 0

    async def fetch(_: str) -> str:
        nonlocal fetches
        fetches += 1
        return text

    scraper = (
        CTGoodJobsBrowserPageScraper(page_content_fetcher=fetch) if source == "ctgoodjobs" else None
    )
    for identity, text in fixtures:
        if scraper:
            url = f"https://jobs.ctgoodjobs.hk/job/{identity}/sample"
            html = await scraper.fetch_page_html(url, stage="detail_page")
            prepared = getattr(scraper, "take_detail_document", lambda value: value)(html)
            row = parse_detail_page(
                prepared,
                source_classification_id="ctgoodjobs:021",
                source_classification_name="IT",
                source_classification_slug="it",
                url=url,
            )
            assert row["job_id"] == identity and row["company_name"] == "Fixture"
        else:
            parsed = parse_seek_detail_page(text, job_id=identity, site_config=source)
            assert (
                parsed
                and parsed["source_job_id"] == identity
                and parsed["advertiser_name"] == "Fixture"
            )
            row = parsed
        assert (
            row["title"] == f"Test engineer {identity}" and row["description_html"] == _DESCRIPTION
        )
        assert row["source_attribute_evidence"]
        seen.add(identity)
    assert seen == set(_IDS)
    assert fetches == (len(fixtures) if scraper else 0)
    return {
        "unique": len(seen), "missing_required": 0, "documents": len(fixtures),
        "mock_fetches": fetches,
    }


async def _replay(repeats: int, source: str) -> None:
    fixtures = _documents(source)
    for phase in (
        ("single", "detail") if source == "ctgoodjobs" else ("single", "multi", "detail")
    ):
        wall, cpu = [], []
        for sample in range(repeats + 1):
            start, cpu_start = time.perf_counter(), time.process_time()
            if phase == "detail":
                metrics = await _detail(source, fixtures)
            elif source == "ctgoodjobs":
                metrics = await _ct_listings()
            else:
                metrics = await _listing(source, 1 if phase == "single" else 5)
            if sample:
                wall.append(round((time.perf_counter() - start) * 1000, 2))
                cpu.append(round((time.process_time() - cpu_start) * 1000, 2))
        print(
            json.dumps(
                {
                    "source": source,
                    "phase": phase,
                    **metrics,
                    "wall_ms": wall,
                    "cpu_ms": cpu,
                    "median_ms": statistics.median(wall),
                }
            ),
            flush=True,
        )


def main() -> None:
    logging.disable(logging.WARNING)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, choices=range(1, 10), default=3)
    sources = ("jobsdb", "jobstreet_sg", "ctgoodjobs")
    parser.add_argument("--source", choices=sources)
    args = parser.parse_args()
    if not __debug__:
        parser.error("Keep assertions enabled to validate the replay")
    if args.source is None:
        # ru_maxrss is a process high-water mark. Start each source fresh.
        for site in sources:
            subprocess.run(
                [sys.executable, __file__, "--source", site, "--repeats", str(args.repeats)],
                check=True,
            )
        return
    asyncio.run(_replay(args.repeats, args.source))
    if sys.platform in {"linux", "darwin"}:
        import resource

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        print(
            json.dumps(
                {
                    "source": args.source,
                    "process_peak_mib": round(
                        peak / (1024 if sys.platform == "linux" else 1024**2), 2
                    )
                }
            )
        )


if __name__ == "__main__":
    main()
