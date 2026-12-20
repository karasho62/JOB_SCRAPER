"""No external requests. Control and candidate consume identical loopback responses."""

from __future__ import annotations

import json
import logging
import os
import time
import statistics
from typing import Any
from playwright.sync_api import sync_playwright
from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper
from app.scraper.jobsdb_browser_detail_scraper import JobsDBBrowserDetailScraper
from app.scraper.ctgoodjobs.page_state import classify_ctgoodjobs_detail_page
from app.sources.ctgoodjobs.parsers import CTCategoryDocument, CTDetailDocument
from app.sources.seek.parsers import parse_seek_detail_page


def main() -> None:
    logging.disable(logging.WARNING)
    with sync_playwright() as driver:
        start = time.perf_counter()
        browser = driver.chromium.launch(headless=True, channel=os.getenv("BENCH_CHROMIUM_CHANNEL"))
        context = browser.new_context()
        print(json.dumps({"startup_ms": round((time.perf_counter() - start) * 1000, 2)}))
        page = context.new_page()
        job = {"id": "12345678", "title": "Test", "content": "Test description"}
        seek = (
            "<script>window.SEEK_REDUX_DATA="
            + json.dumps({"jobdetails": {"result": {"job": job}}})
            + ";</script>"
        )
        expired = '<section class="jd--expired">Sorry, this job has expired.</section>'
        early = '<script type="application/ld+json">{"@type":"WebSite"}</script><script>setTimeout(()=>{const s=document.createElement("script");s.type="application/ld+json";s.textContent=JSON.stringify({"@type":"JobPosting","description":"Ready"}); document.body.appendChild(s);},200)</script>'
        active = '<script type="application/ld+json">{"@type":"JobPosting","description":"Ready"}</script>'
        suggestions = '<script type="application/ld+json">{"@type":"ItemList","itemListElement":[{"url":"/job/12345678/title"}]}</script>'
        # A script reference, a placeholder or suggested vacancies can be visible
        # before the requested content. Insert the real payload only after 200ms.
        def delayed(source: str) -> str:
            encoded = json.dumps(source.replace("</script>", "")).replace("<", "\\u003c")
            return (
                "<script>setTimeout(()=>{const s=document.createElement('script');"
                f"const raw={encoded};s.type=raw.includes('ld+json')?'application/ld+json':'text/javascript';"
                "s.textContent=raw.slice(raw.indexOf('>')+1);document.body.appendChild(s);},200)</script>"
            )
        ct_json = json.dumps(
            {"jobContent": {"jobId": "12345678", "jobTitle": "Analyst", "jobDescription": "Ready"}}
        )
        streaming = (
            "<script>self.__next_f = [];self.__next_f.push([1,"
            + json.dumps(ct_json)
            + "]);</script>"
        )
        cases = {
            "streamed": streaming,
            "seek": seek,
            "expired": expired,
            "dynamic": early,
            "ready": active,
            "seek_partial": "<script>window.SEEK_REDUX_DATA = {};</script>" + delayed(seek),
            "ct_suggestions": suggestions + delayed(active),
            "ct_preview": active + delayed(suggestions),
            "ct_empty_description": active.replace("Ready", "") + delayed(active),
            "ct_challenge": "<h1>Let's confirm you are human</h1>",
        }

        def fulfill(r):
            key = r.request.url.rsplit("/", 1)[-1]
            if key not in cases:
                return r.abort()
            r.fulfill(
                status=200,
                content_type="text/html",
                body="<html><body>" + cases[key] + "</body></html>",
            )

        page.route("**/*", fulfill)
        for key in cases:
            ms = []
            usable = 0
            scraper: Any = (
                JobsDBBrowserDetailScraper() if key.startswith("seek") else CTGoodJobsBrowserPageScraper()
            )
            scraper._runtime_started = True
            scraper._sync_page = page
            url = "http://127.0.0.1:10203/job/12345678/" + key
            if key == "ct_preview":
                url = "http://127.0.0.1:10203/jobs/" + key
            for _ in range(3):
                start = time.perf_counter()
                html = scraper._fetch_page_content_sync(url)
                ms.append(round((time.perf_counter() - start) * 1000, 2))
                if key == "expired":
                    usable += int(
                        classify_ctgoodjobs_detail_page(
                            status_code=200, final_url=url, title="", html=html
                        )
                        is not None
                    )
                elif key == "streamed":
                    from app.scraper.ctgoodjobs.page_state import is_valid_ctgoodjobs_page

                    usable += int(is_valid_ctgoodjobs_page(stage="detail_page", html=html, url=url))
                elif key.startswith("seek"):
                    usable += int(parse_seek_detail_page(html, job_id="12345678") is not None)
                elif key == "ct_preview":
                    usable += int(CTCategoryDocument.read(html).valid)
                elif key == "ct_challenge":
                    usable += int("confirm you are human" in html)
                elif key in {"ct_empty_description", "ct_suggestions"}:
                    usable += int((CTDetailDocument.read(html).posting or {}).get("description") == "Ready")
                else:
                    usable += int('{"@type":"JobPosting","description":"Ready"}</script>' in html)
            print(
                json.dumps(
                    {"sample": key, "correct": usable, "ms": ms, "median": statistics.median(ms)}
                ),
                flush=True,
            )
        context.close()
        browser.close()


if __name__ == "__main__":
    main()
