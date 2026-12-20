"""Replay isolated connector workloads without remote traffic or credentials.

Run with JOB_SCRAPER_ENV_FILE empty and backend on PYTHONPATH. Export once on
a development machine with --export /tmp/connector-samples.json, then pass the
same file to both revisions with --input. The export uses only the named unit
fixtures. Do not substitute production pages. Keep the generated file private.
A connector's totals describe its sample only. Use real deployment telemetry
for site throughput, waits and scheduler metrics.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import logging
import statistics
import subprocess
import sys
import time
from contextlib import ExitStack
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx

_SAMPLES = {
    "board": {
        "indeed_hk": "indeed_hk_connector_listing_hydration_and_canonical",
        "glassdoor_hk": "glassdoor_hk_connector_and_block_handling",
        "efinancialcareers": "efinancialcareers_connector_listing_detail_and_waf",
        "cpjobs": "cpjobs_connector_listing_detail_and_waf",
        "jobmarket_hk": "jobmarket_hk_connector_listing_detail_and_waf",
        "recruit_hk": "recruit_hk_connector_postback_and_lenient_json_ld",
        "moovup": "moovup_connector_graphql_token_refresh_and_waf",
        "wantedly": "wantedly_hk_connector_next_data_detail_graph_and_waf",
        "jump_mingpao": "jump_mingpao_browser_connector_and_cloudflare_block",
        "wellfound": "wellfound_hk_browser_connector_apollo_detail_and_waf",
    },
    "ecosystem": {
        "hkstp": "hkstp_connector_fetch_hydration_canonical_and_waf",
        "hkstp_careers": "hkstp_careers_connector_fetch_pagination_division_and_waf",
        "jobs_gov_hk": "jobs_gov_hk_connector_priming_pagination_detail_and_waf",
        "gov_csb": "gov_csb_connector_fetch_hydration_canonical_and_waf",
        "cyberport": "cyberport_browser_runner_and_cloudflare_block_handling",
    },
    "core_agency": {
        "michael_page": "michael_page_listing_pagination_and_detail",
        "hays": "hays_ssr_state_cursor_pagination_and_detail",
        "randstad": "randstad_listing_pagination_and_detail",
        "robert_half": "robert_half_listing_pagination_and_aem_detail",
        "robert_walters": "robert_walters_browser_listing_and_detail",
    },
    "expanded_agency": {
        "adecco_hk": "adecco_hk_listing_pagination_and_detail",
        "ambition_hk": "ambition_hk_listing_pagination_and_detail",
        "morgan_mckinley": "morgan_mckinley_hk_rsc_listing_and_detail",
        "morgan_philips": "morgan_philips_hk_listing_pagination_and_detail",
        "links_international": "links_international_csrf_ajax_pagination_and_detail",
    },
}


def _counts(row: Any) -> tuple[bool, ...]:
    return tuple(
        bool(str(getattr(row, k, None) or "").strip())
        for k in ("source_job_id", "title", "company_name", "description")
    )


async def _record(group: str, key: str, test: str) -> list[dict[str, Any]]:
    from app.sources.connectors import get_connector

    tests = import_module(f"tests.test_stage9_{group}_connectors")
    connector = type(get_connector(key))
    listing, detail = connector.fetch_listing_page, connector.fetch_job_detail
    send = httpx.MockTransport.handle_async_request
    cases: list[dict[str, Any]] = []
    calls: list[dict[str, Any]] = []

    async def mock_send(transport, request):
        result = await send(transport, request)
        calls.append(
            {
                "kind": "http",
                "method": request.method,
                "path": request.url.path,
                "status": result.status_code,
                "body": base64.b64encode(await result.aread()).decode(),
                "headers": {
                    h: v
                    for h, v in result.headers.items()
                    if h in {"content-type", "set-cookie", "location"}
                    or h.startswith("x-pagination-")
                },
                "url": str(result.request.url)
                if getattr(result, "_request", None) is not None
                else None,
            }
        )
        return result

    async def mock_browser(runner, url, **kwargs):
        result = await browser_fetch(runner, url, **kwargs)
        calls.append(
            {
                "kind": "browser",
                "path": httpx.URL(url).path,
                "html": result.html,
                "final_url": result.final_url,
                "status": result.status_code,
            }
        )
        return result

    def jobspy(self, **kwargs):
        assert self._scrape_fn is not None
        rows = scrape(self, **kwargs)
        calls.append({"kind": "feed", "rows": rows})
        return rows

    async def fetch_listing(self, client, target, page, **kwargs):
        calls.clear()
        result = await listing(self, client, target, page, **kwargs)
        cases.append(
            {
                "kind": "listing",
                "target": target,
                "page": page,
                "responses": list(calls),
                "ids": [card.source_job_id for card in result.cards],
                "has_more": result.has_more,
            }
        )
        return result

    async def fetch_detail(self, client, card, **kwargs):
        calls.clear()
        result = await detail(self, client, card, **kwargs)
        cases.append(
            {
                "kind": "detail",
                "key": card["source_job_id"],
                "responses": list(calls),
                "id": result.source_job_id,
                "fields": _counts(result),
            }
        )
        return result

    with ExitStack() as stack:
        stack.enter_context(patch.object(httpx.MockTransport, "handle_async_request", mock_send))
        stack.enter_context(patch.object(connector, "fetch_listing_page", fetch_listing))
        stack.enter_context(patch.object(connector, "fetch_job_detail", fetch_detail))
        browser = getattr(tests, "_FakeBrowserRunner", None) or getattr(
            tests, "_StubBrowserRunner", None
        )
        if browser:
            browser_fetch = browser.fetch_page
            stack.enter_context(patch.object(browser, "fetch_page", mock_browser))
        if hasattr(connector, "_call_scrape_jobs"):
            scrape = connector._call_scrape_jobs
            stack.enter_context(patch.object(connector, "_call_scrape_jobs", jobspy))
        await getattr(tests, "test_" + test)()
    assert {case["kind"] for case in cases} == {"listing", "detail"}, key
    return cases


class Replay:
    def __init__(self):
        self.expected: list[dict[str, Any]] = []
        self.calls = 0

    def take(self, kind, path=None):
        if not self.expected:
            raise AssertionError(f"Unexpected {kind} request")
        sample = self.expected.pop(0)
        assert sample["kind"] == kind and sample.get("path") == path, kind
        self.calls += 1
        return sample

    def http(self, request: httpx.Request) -> httpx.Response:
        sample = self.take("http", request.url.path)
        assert request.method == sample["method"]
        observed = httpx.Request(request.method, sample["url"]) if sample["url"] else request
        return httpx.Response(
            sample["status"],
            content=base64.b64decode(sample["body"]),
            headers=sample["headers"],
            request=observed,
        )

    async def fetch_page(self, url, **kwargs):
        sample = self.take("browser", httpx.URL(url).path)
        return SimpleNamespace(
            html=sample["html"], status_code=sample["status"], final_url=sample["final_url"]
        )

    def feed(self, **kwargs):
        return self.take("feed")["rows"]


async def _run(key: str, cases: list[dict[str, Any]]) -> dict[str, Any]:
    from app.sources.connectors import get_connector

    transport = Replay()
    connector: Any = get_connector(key)
    if key == "moovup":
        # Exercise one expired anonymous token, identical to the fixture.
        connector = type(connector)(anonymous_token="expired-tok")
    if hasattr(connector, "_call_scrape_jobs"):
        connector._call_scrape_jobs = transport.feed
    cards: dict[str, Any] = {}
    details, valid = set(), set()
    missing = [0] * 4
    pages = rows = hydrated = listing_calls = 0
    times = {"listing": 0.0, "detail": 0.0, "first_page": 0.0, "later_pages": 0.0}
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(transport.http), trust_env=False
    ) as client:
        for case in cases:
            transport.expected = list(case["responses"])
            runner = transport if any(r["kind"] == "browser" for r in transport.expected) else None
            kind = case["kind"]
            start = time.perf_counter()
            if kind == "listing":
                calls_before = transport.calls
                page = await connector.fetch_listing_page(
                    client, dict(case["target"]), case["page"], browser_runner=runner
                )
                assert [c.source_job_id for c in page.cards] == case["ids"], key
                assert page.has_more == case["has_more"], (key, page.has_more, case["has_more"])
                page.require_page(key, case["page"])
                pages += 1
                rows += len(page.cards)
                for card in page.cards:
                    cards.setdefault(card.source_job_id, card.to_listing_payload())
                listing_calls += transport.calls - calls_before
            else:
                payload = cards[case["key"]]
                detail = None
                if connector.payload_hydrates_detail or payload.get("has_full_detail"):
                    detail = connector.hydrate_detail_from_listing(payload)
                if detail is None:
                    detail = await connector.fetch_job_detail(
                        client, payload, browser_runner=runner
                    )
                else:
                    hydrated += 1
                assert detail.source_job_id == case["id"] == case["key"], key
                details.add(detail.source_job_id)
                fields = _counts(detail)
                assert all(a or not b for a, b in zip(fields, case["fields"], strict=True)), key
                if all(fields):
                    valid.add(detail.source_job_id)
                for i, present in enumerate(fields):
                    missing[i] += int(not present)
            elapsed = (time.perf_counter() - start) * 1000
            times[kind] += elapsed
            if kind == "listing":
                times["first_page" if case["page"] == 1 else "later_pages"] += elapsed
    return dict(
        pages=pages,
        cards=rows,
        unique_cards=len(cards),
        details=len(details),
        valid=len(valid),
        missing=missing,
        hydrated=hydrated,
        listing_requests=listing_calls,
        detail_requests=transport.calls - listing_calls,
        **times,
    )


async def _time(key: str, cases: list[dict[str, Any]], repeats: int) -> None:
    await _run(key, cases)
    series: dict[str, list[float]] = {"listing": [], "detail": [], "wall": [], "cpu": []}
    source_metrics: dict[str, Any] = {}
    for _ in range(repeats):
        start, cpu = time.perf_counter(), time.process_time()
        metrics = await _run(key, cases)
        series["cpu"].append((time.process_time() - cpu) * 1000)
        series["wall"].append((time.perf_counter() - start) * 1000)
        for phase in ("listing", "detail", "first_page", "later_pages"):
            series.setdefault(phase, []).append(metrics.pop(phase))
        assert not source_metrics or source_metrics == metrics
        source_metrics = metrics
    if sys.platform in {"darwin", "linux"}:
        import resource

        source_metrics["peak_mib"] = round(
            resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            / (1024 if sys.platform == "linux" else 1024**2),
            2,
        )
    result = {k + "_ms": round(statistics.median(values), 3) for k, values in series.items()}
    print(json.dumps(dict(source=key, **source_metrics, **result)), flush=True)


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    default = Path(__file__).with_name("connector-samples.json")
    parser.add_argument("--input", type=Path, default=default)
    parser.add_argument("--export", type=Path)
    parser.add_argument("--source")
    parser.add_argument("--repeats", type=int, default=5, choices=range(1, 21))
    args = parser.parse_args()
    logging.disable(logging.WARNING)
    with patch("socket.socket.connect", side_effect=AssertionError("Offline fixtures only")):
        if args.export:
            samples = {}
            for group, fixtures in _SAMPLES.items():
                for key, test in fixtures.items():
                    samples[key] = await _record(group, key, test)
            args.export.write_text(json.dumps(samples, ensure_ascii=False), encoding="utf-8")
            return
        data = json.loads(args.input.read_text(encoding="utf-8"))
        if args.source:
            await _time(args.source, data[args.source], args.repeats)
            return
        for key in data:
            subprocess.run(
                [
                    sys.executable,
                    __file__,
                    "--source",
                    key,
                    "--input",
                    str(args.input),
                    "--repeats",
                    str(args.repeats),
                ],
                check=True,
            )


if __name__ == "__main__":
    asyncio.run(main())
