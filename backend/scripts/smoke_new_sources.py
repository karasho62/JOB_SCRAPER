"""Read-only live smoke verifier for all 25 declarative generic Sources (Stage 9 / Issue #351).

Usage:
    cd backend && .venv/bin/python scripts/smoke_new_sources.py --all
    cd backend && .venv/bin/python scripts/smoke_new_sources.py --http-only
    cd backend && .venv/bin/python scripts/smoke_new_sources.py --browser-only
    cd backend && .venv/bin/python scripts/smoke_new_sources.py --sources hkstp,gov_csb,michael_page
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import sys
import time
from typing import Any

import httpx

BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from app.source_classifications.adapters.generic import GenericSourceClassificationAdapter  # noqa: E402
from app.sources.connectors import get_connector  # noqa: E402
from app.sources.connectors.base import SourceBlockedError  # noqa: E402
from app.sources.connectors.browser_runner import GenericBrowserSourceRunner  # noqa: E402
from app.sources.contracts import (  # noqa: E402
    build_generic_canonical_job,
    build_generic_company_data,
)
from app.sources.registry import GENERIC_SOURCE_KEYS, get_source_spec  # noqa: E402


async def smoke_one_source(
    source_site: str,
    *,
    timeout_seconds: float = 35.0,
) -> dict[str, Any]:
    started = time.monotonic()
    spec = get_source_spec(source_site)
    if spec is None:
        return {"source_site": source_site, "status": "error", "error": "Unknown source_site"}

    try:
        connector = get_connector(source_site)
        adapter = GenericSourceClassificationAdapter(source_site, connector_factory=lambda: connector)
        catalog = adapter.discover()
        if not catalog.nodes:
            return {
                "source_site": source_site,
                "status": "error",
                "error": "No discovered classifications",
            }
        # Prefer `all` / `all_hk` node when available, otherwise first node.
        chosen_node = next(
            (n for n in catalog.nodes if n.native_id in {"all", "all_hk"}),
            catalog.nodes[0],
        )
        targets = adapter.compile(chosen_node)
        target_payload = {
            **dict(targets[0].payload),
            "classification_id": targets[0].classification_id,
            "classification_name": chosen_node.native_label,
        }

        async def _execute() -> dict[str, Any]:
            async with httpx.AsyncClient(
                timeout=20.0,
                follow_redirects=True,
                trust_env=False,
            ) as client:
                if spec.is_browser_backed:
                    async with GenericBrowserSourceRunner(
                        source_site=source_site,
                        crawl_mode="headless",
                        lightweight_page_mode=True,
                        navigation_timeout_ms=25000,
                    ) as runner:
                        page_res = await connector.fetch_listing_page(
                            client,
                            target_payload,
                            page=1,
                            browser_runner=runner,
                        )
                        detail_obj = None
                        if page_res.cards:
                            first_payload = page_res.cards[0].to_listing_payload()
                            detail_obj = connector.hydrate_detail_from_listing(first_payload)
                            if detail_obj is None:
                                detail_obj = await connector.fetch_job_detail(
                                    client,
                                    first_payload,
                                    browser_runner=runner,
                                )
                else:
                    page_res = await connector.fetch_listing_page(
                        client,
                        target_payload,
                        page=1,
                    )
                    detail_obj = None
                    if page_res.cards:
                        first_payload = page_res.cards[0].to_listing_payload()
                        if spec.payload_hydrates_detail or first_payload.get("has_full_detail"):
                            detail_obj = connector.hydrate_detail_from_listing(first_payload)
                        if detail_obj is None:
                            detail_obj = await connector.fetch_job_detail(
                                client,
                                first_payload,
                            )

            canonical_ok = False
            agency_ok = True
            sample_title = None
            sample_company = None
            sample_desc_len = 0
            if detail_obj is not None:
                canonical = build_generic_canonical_job(source_site, detail_obj.to_parsed_job())
                company_data = build_generic_company_data(canonical)
                canonical_ok = bool(
                    canonical.source_job_id
                    and canonical.title
                    and canonical.source_attribute_evidence is not None
                )
                sample_title = canonical.title[:70]
                sample_company = company_data.get("name")
                sample_desc_len = len(canonical.description or "")
                if spec.is_agency:
                    agency_ok = (
                        company_data.get("source_company_id") == "agency"
                        and company_data.get("industry") is None
                        and company_data.get("name") == spec.canonical_agency_name
                    )

            status = "passed" if (len(page_res.cards) > 0 and canonical_ok and agency_ok) else "empty_or_partial"
            return {
                "source_site": source_site,
                "group": spec.group,
                "transport": spec.transport,
                "status": status,
                "categories": len(catalog.nodes),
                "cards": len(page_res.cards),
                "has_more": page_res.has_more,
                "canonical_ok": canonical_ok,
                "agency_ok": agency_ok,
                "sample_title": sample_title,
                "sample_company": sample_company,
                "sample_desc_len": sample_desc_len,
                "elapsed_s": round(time.monotonic() - started, 2),
            }

        return await asyncio.wait_for(_execute(), timeout=timeout_seconds)
    except SourceBlockedError as exc:
        return {
            "source_site": source_site,
            "group": spec.group,
            "transport": spec.transport,
            "status": "manual_action_required",
            "classification": exc.classification,
            "http_status": exc.http_status,
            "reason": str(exc)[:140],
            "elapsed_s": round(time.monotonic() - started, 2),
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "source_site": source_site,
            "group": spec.group,
            "transport": spec.transport,
            "status": "error",
            "error": f"{type(exc).__name__}: {str(exc)[:160]}",
            "elapsed_s": round(time.monotonic() - started, 2),
        }


async def run_smoke(sources: list[str], *, concurrency: int = 4) -> list[dict[str, Any]]:
    sem = asyncio.Semaphore(max(1, concurrency))

    async def _bounded(src: str) -> dict[str, Any]:
        async with sem:
            return await smoke_one_source(src)

    return list(await asyncio.gather(*(_bounded(s) for s in sources)))


def main() -> int:
    parser = argparse.ArgumentParser(description="Live read-only smoke test for Stage 9 generic Sources")
    parser.add_argument("--sources", help="Comma-separated source_site keys")
    parser.add_argument("--all", action="store_true", help="Test all 25 generic sources")
    parser.add_argument("--http-only", action="store_true", help="Test only HTTP-only generic sources")
    parser.add_argument("--browser-only", action="store_true", help="Test only browser-backed generic sources")
    parser.add_argument("--concurrency", type=int, default=4, help="Max concurrent probes")
    parser.add_argument("--json-out", help="Optional path to write JSON report")
    args = parser.parse_args()

    if args.sources:
        targets = [s.strip().lower() for s in args.sources.split(",") if s.strip()]
    elif args.http_only:
        targets = [k for k in GENERIC_SOURCE_KEYS if not get_source_spec(k).is_browser_backed]  # type: ignore[union-attr]
    elif args.browser_only:
        targets = [k for k in GENERIC_SOURCE_KEYS if get_source_spec(k).is_browser_backed]  # type: ignore[union-attr]
    else:
        targets = list(GENERIC_SOURCE_KEYS)

    results = asyncio.run(run_smoke(targets, concurrency=args.concurrency))

    print(f"{'SOURCE':20s} | {'GRP':10s} | {'MODE':7s} | {'STATUS':22s} | {'CARDS':5s} | {'DESC':5s} | {'TIME':5s} | SAMPLE / DETAIL")
    print("-" * 120)
    for row in results:
        detail = (
            f"{row.get('sample_company') or ''} — {row.get('sample_title') or ''}"
            if row["status"] in {"passed", "empty_or_partial"}
            else (row.get("reason") or row.get("error") or "")
        )
        print(
            f"{row['source_site']:20s} | {str(row.get('group', '')):10s} | "
            f"{str(row.get('transport', '')):7s} | {row['status']:22s} | "
            f"{str(row.get('cards', '-')):5s} | {str(row.get('sample_desc_len', '-')):5s} | "
            f"{str(row.get('elapsed_s', '-')):5s} | {detail[:60]}"
        )

    if args.json_out:
        Path(args.json_out).write_text(json.dumps(results, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
