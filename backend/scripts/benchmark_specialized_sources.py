"""Offline OfferToday and LinkedIn Jobs replay. No browser, model or site traffic.

Use the same script with each revision's backend on PYTHONPATH. Two overlapping
searches produce 40 distinct jobs. Each source runs in a separate process.
"""

from __future__ import annotations

import asyncio
import json
import logging
import statistics
import subprocess
import sys
import time
from contextlib import nullcontext
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx

_IDS = [str(6000000000 + k) for k in range(40)]
_PAGES = (_IDS[:25], _IDS[15:])
_BODY = "Build safe test equipment and analyse reports in Hong Kong."


async def _offer() -> dict[str, int]:
    from app.scraper.offertoday_browser_runtime import OfferTodayBrowserRuntime
    from app.sources.offertoday.parsers import (
        parse_offertoday_detail_response,
        parse_offertoday_listing_response,
    )

    def row(key: str) -> dict[str, str]:
        return {
            "jobId": key,
            "encryptJobId": f"route-{key}",
            "jobName": f"Engineer {key}",
            "companyName": "Fixture",
            "jobDesc": f"<p>{_BODY}</p>",
        }

    probes = []
    runtime: Any = OfferTodayBrowserRuntime(headed=False)
    runtime._page = SimpleNamespace(url="https://example.test/web/passport/cm/verify")

    async def probe(*args: Any, **kwargs: Any) -> dict[str, Any]:
        probes.append(1)
        return {"code": 0, "data": {"resultList": []}}

    with patch.object(runtime, "fetch_listing_json", probe):
        result = await runtime.check_session()
        assert result.is_waf_challenge
    ids: set[str] = set()
    for page in _PAGES:
        listing = parse_offertoday_listing_response(
            {"code": 0, "data": {"resultList": [row(k) for k in page]}}
        )
        ids.update(card["job_id"] for card in listing)
    assert ids == set(_IDS)
    for key in sorted(ids):
        detail = parse_offertoday_detail_response({"code": 0, "data": row(key)})
        assert detail["title"] == f"Engineer {key}" and detail["company_name"] == "Fixture"
        assert detail["job_id"] == key and detail["description_text"] == _BODY
    return {
        "listing_inputs": 2,
        "detail_inputs": len(ids),
        "unique": len(ids),
        "missing_required": 0,
        "probes_at_challenge": len(probes),
    }


async def _linkedin() -> dict[str, int]:
    from app.scraper.proxy_rotation import SourceProxyRuntime
    from app.sources.linkedin import request
    from app.sources.linkedin.parsers import parse_linkedin_detail_html, parse_linkedin_search_cards
    from app.sources.linkedin.retry import linkedin_retry_window

    runtime = SourceProxyRuntime(source_site="linkedin", enabled=False)
    clients: list[httpx.AsyncClient] = []
    sent = []

    def response(req: httpx.Request) -> httpx.Response:
        assert "cookie" not in req.headers
        sent.append(req.url.path)
        key = req.url.path.rsplit("/", 1)[-1]
        if key in ("0", "1"):
            html = (
                "<ul>"
                + "".join(
                    f'<li><div class="base-search-card" data-entity-urn="urn:li:jobPosting:{k}">'
                    f'<a class="base-card__full-link" href="https://hk.linkedin.com/jobs/view/qa-{k}">QA</a>'
                    f'<h3 class="base-search-card__title">Engineer {k}</h3>'
                    '<h4 class="base-search-card__subtitle">Fixture</h4></div></li>'
                    for k in _PAGES[int(key)]
                )
                + "</ul>"
            )
        else:
            assert key in _IDS
            html = (
                f'<h2 class="top-card-layout__title">Engineer {key}</h2>'
                '<a class="topcard__org-name-link" href="https://www.linkedin.com/company/example">Fixture</a>'
                f'<div class="description__text"><p>{_BODY}</p></div>'
            )
        return httpx.Response(200, text=html, headers={"set-cookie": "sample=fixture; Path=/"})

    async def create(**kwargs: Any) -> httpx.AsyncClient:
        client = httpx.AsyncClient(
            transport=httpx.MockTransport(response), trust_env=False, **kwargs
        )
        clients.append(client)
        return client

    seen: set[str] = set()
    with (
        patch.object(request, "request_clients", return_value=SimpleNamespace(create=create)),
        linkedin_retry_window(),
    ):
        async with getattr(request, "linkedin_guest_session", nullcontext)():
            for page in range(2):
                result = await request.fetch_linkedin_guest_html(
                    f"https://example.test/search/{page}",
                    proxy_runtime=runtime,
                )
                cards = parse_linkedin_search_cards(result.html)
                assert len(cards) == 25
                for card in cards:
                    key = card["source_job_id"]
                    if key in seen:
                        continue
                    result = await request.fetch_linkedin_guest_html(
                        f"https://example.test/jobs/{key}",
                        kind="detail",
                        proxy_runtime=runtime,
                    )
                    detail = parse_linkedin_detail_html(result.html, source_job_id=key)
                    assert detail["source_job_id"] == key and detail["title"] == f"Engineer {key}"
                    assert detail["description"] == _BODY and detail["company_name"] == "Fixture"
                    seen.add(key)
    assert all(client.is_closed for client in clients) and len(sent) == 42 and seen == set(_IDS)
    return {
        "mock_requests": len(sent),
        "unique": len(seen),
        "clients": len(clients),
        "missing_required": 0,
    }


async def _replay(source: str) -> None:
    replay = {"offertoday": _offer, "linkedin": _linkedin}[source]
    metrics = await replay()
    wall, cpu = [], []
    for _ in range(3):
        start, cpu_start = time.perf_counter(), time.process_time()
        sample = await replay()
        assert sample == metrics
        wall.append(round((time.perf_counter() - start) * 1000, 2))
        cpu.append(round((time.process_time() - cpu_start) * 1000, 2))
    output = dict(
        source=source, **metrics, median_ms=statistics.median(wall), wall_ms=wall, cpu_ms=cpu
    )
    if sys.platform in {"darwin", "linux"}:
        import resource

        output["peak_mib"] = round(
            resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            / (1024 if sys.platform == "linux" else 1024**2),
            2,
        )
    print(json.dumps(output))


if __name__ == "__main__":
    logging.disable(logging.WARNING)
    if len(sys.argv) == 1:
        for key in ("offertoday", "linkedin"):
            subprocess.run([sys.executable, __file__, key], check=True)
    else:
        asyncio.run(_replay(sys.argv[1]))
