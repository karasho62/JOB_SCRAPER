"""Shared HTTP-only python-jobspy connector base for Indeed HK & Glassdoor HK."""

from __future__ import annotations

from collections.abc import Callable, Mapping
import re
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx

from app.scraper.isolated_worker_pool import run_worker_io
from app.scraper.retry_after import RetryWindow
from app.sources.jobspy import jobspy_amount, jobspy_records, jobspy_text
from app.sources.connectors.base import (
    BaseSourceConnector,
    ConnectorCategory,
    ListingCard,
    ListingPageResult,
    SourceBlockedError,
    clean_text,
    normalize_listing_page,
    stable_slug_id,
)

HK_JOBSPY_VERTICALS: tuple[tuple[str, str, str], ...] = (
    ("it_tech", "Technology & IT", "software engineer OR developer OR IT"),
    ("banking_finance", "Banking & Finance", "banking OR finance OR investment"),
    ("accounting", "Accounting & Audit", "accountant OR audit OR tax"),
    ("sales_marketing", "Sales & Marketing", "sales OR marketing"),
    ("engineering", "Engineering", "engineer"),
    ("operations", "Operations & Supply Chain", "operations OR supply chain OR logistics"),
    ("hr_admin", "HR & Administration", "human resources OR admin"),
    ("design_product", "Product & Design", "product manager OR designer"),
    ("legal_compliance", "Legal & Compliance", "legal OR compliance OR counsel"),
    ("healthcare", "Healthcare & Life Sciences", "healthcare OR nurse OR medical"),
    ("all_hk", "All Hong Kong (General)", ""),
)


def _positive_jobspy_amount(raw: Any) -> tuple[str | None, float | None]:
    formatted = jobspy_amount(raw)
    if formatted is None:
        return None, None
    try:
        numeric = float(formatted.replace(",", ""))
    except ValueError:
        return None, None
    if numeric <= 0:
        return None, None
    return formatted, numeric


def _format_jobspy_salary(row: Mapping[str, Any]) -> str | None:
    min_val, min_num = _positive_jobspy_amount(row.get("min_amount"))
    max_val, max_num = _positive_jobspy_amount(row.get("max_amount"))
    currency = jobspy_text(row.get("currency")) or ""
    interval = jobspy_text(row.get("interval")) or ""
    if min_num is not None and max_num is not None and min_num > max_num:
        return None
    if min_val is None and max_val is None:
        return None
    interval_map = {
        "yearly": "per annum",
        "monthly": "per month",
        "weekly": "per week",
        "daily": "per day",
        "hourly": "per hour",
    }
    period = interval_map.get(interval.lower(), interval)
    prefix = f"{currency} " if currency else ""
    suffix = f" {period}" if period else ""
    if min_val is not None and max_val is not None:
        return clean_text(f"{prefix}{min_val} - {max_val}{suffix}")
    val = min_val if min_val is not None else max_val
    return clean_text(f"{prefix}{val}{suffix}")


def extract_jobspy_native_id(jobspy_site: str, row: Mapping[str, Any]) -> str:
    raw_id = jobspy_text(row.get("id"))
    if raw_id:
        cleaned = re.sub(r"^(?:in|gd|li|zr)-", "", raw_id, flags=re.IGNORECASE)
        if cleaned:
            return cleaned
    job_url = jobspy_text(row.get("job_url")) or jobspy_text(row.get("job_url_direct")) or ""
    if job_url:
        try:
            qs = parse_qs(urlsplit(job_url).query)
        except ValueError:
            qs = {}
        for key in ("jk", "jl", "jobListingId", "id"):
            if key in qs and qs[key]:
                return qs[key][0]
    return stable_slug_id(
        jobspy_site,
        jobspy_text(row.get("title")),
        jobspy_text(row.get("company")),
        job_url,
    )


class JobSpySourceConnector(BaseSourceConnector):
    """HTTP-only connector backed by python-jobspy with feed-hydrated details."""

    payload_hydrates_detail: bool = True
    jobspy_site: str = ""
    location_query: str = "Hong Kong"
    country_indeed: str = "Hong Kong"
    results_per_page: int = 25
    hours_old: int = 168

    def __init__(
        self,
        *,
        scrape_fn: Callable[..., Any] | None = None,
        proxies: list[str] | None = None,
    ) -> None:
        self._scrape_fn = scrape_fn
        self._proxies = list(proxies or [])

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="jobspy_vertical",
                search_term=search_term,
                country_code="HK",
            )
            for native_id, label, search_term in HK_JOBSPY_VERTICALS
        )

    def _call_scrape_jobs(
        self,
        *,
        search_term: str,
        offset: int,
        results_wanted: int,
        proxies: list[str] | None = None,
    ) -> list[Mapping[str, Any]]:
        if self._scrape_fn is not None:
            scrape_fn = self._scrape_fn
        else:
            from jobspy import scrape_jobs as scrape_fn

        kwargs: dict[str, Any] = {
            "site_name": [self.jobspy_site],
            "search_term": search_term or "Hong Kong",
            "location": self.location_query,
            "results_wanted": results_wanted,
            "offset": offset,
            "hours_old": self.hours_old,
            "country_indeed": self.country_indeed,
            "verbose": 0,
        }
        # The pinned Glassdoor adapter returns headers only by default.
        # Request its native batch, never a second per-row scraper.
        if self.jobspy_site == "glassdoor":
            kwargs["fetch_description"] = True
        resolved_proxies = proxies or self._proxies
        if resolved_proxies:
            kwargs["proxies"] = resolved_proxies

        try:
            result = scrape_fn(**kwargs)
            # JobSpy 1.5 also reports errors in DataFrame metadata, even
            # when it returns zero rows. Never log third-party strings.
            metadata = getattr(result, "attrs", None)
            if isinstance(metadata, Mapping):
                errors, warnings = metadata.get("errors"), metadata.get("warnings")
                error = errors.get(self.jobspy_site) if isinstance(errors, Mapping) else None
                if error:
                    raise RuntimeError(str(error))
                notices = warnings.get(self.jobspy_site) if isinstance(warnings, Mapping) else None
                if isinstance(notices, (list, tuple)):
                    for notice in notices:
                        if str(notice).lower().startswith(("job details:", "country_indeed ")):
                            raise RuntimeError(str(notice))
        except Exception as exc:
            # Third-party exception text can include the complete proxy address
            # or a signed URL. Keep only the category for operator diagnostics.
            import requests

            msg = str(exc).lower()
            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None)
            headers = getattr(response, "headers", {}) or {}
            if not isinstance(status, int):
                match = re.search(r"(?:^|\bhttp(?:/\d(?:\.\d)?)?\b|\bstatus(?: code)?)\s*[:=]?\s*(401|403|429|999)\b", msg)
                status = int(match.group(1)) if match else None
            classification = None
            if (headers.get("cf-mitigated") == "challenge" or
                    any(token in msg for token in ("captcha", "cloudflare challenge", "verify you are human"))):
                classification = "waf_challenge"
            elif status in {429, 999} or "too many requests" in msg or "rate limit" in msg:
                classification = "ip_blocked"
            elif status in {401, 403} or "access denied" in msg:
                classification = "access_denied"
            elif "blocked" in msg:
                classification = "source_blocked"
            if classification:
                evidence: dict[str, Any] = {"error_type": type(exc).__name__}
                wait = RetryWindow(self.source_site)
                wait.observe(headers.get("retry-after"))
                if deadline := wait.resume_deadline():
                    evidence["retry_after_utc"] = deadline
                raise SourceBlockedError(
                    f"{self.source_site} JobSpy request blocked ({classification})",
                    source_site=self.source_site, classification=classification,
                    http_status=status, evidence=evidence,
                ) from None
            if isinstance(exc, (requests.exceptions.Timeout, httpx.TimeoutException, TimeoutError)):
                raise httpx.ReadTimeout(
                    f"{self.source_site} JobSpy request timed out ({type(exc).__name__})"
                ) from None
            if isinstance(exc, requests.exceptions.ProxyError):
                raise httpx.ProxyError(
                    f"{self.source_site} JobSpy proxy request failed ({type(exc).__name__})"
                ) from None
            if isinstance(
                exc, (requests.exceptions.ConnectionError, requests.exceptions.RequestException, httpx.HTTPError)
            ):
                raise httpx.ConnectError(
                    f"{self.source_site} JobSpy network request failed ({type(exc).__name__})"
                ) from None
            raise RuntimeError(
                f"{self.source_site} JobSpy request failed ({type(exc).__name__})"
            ) from None
        return jobspy_records(result)

    def parse_jobspy_rows(
        self,
        rows: list[Mapping[str, Any]],
        *,
        classification_id: str | None = None,
        classification_name: str | None = None,
    ) -> list[ListingCard]:
        cards: list[ListingCard] = []
        positions: dict[str, int] = {}
        for row in rows:
            title = clean_text(jobspy_text(row.get("title")))
            if not title:
                continue
            source_job_id = extract_jobspy_native_id(self.jobspy_site, row)
            if not source_job_id:
                continue

            source_url = jobspy_text(row.get("job_url")) or jobspy_text(row.get("job_url_direct")) or ""
            description = jobspy_text(row.get("description"))
            company_name = clean_text(jobspy_text(row.get("company")))
            previous = positions.get(source_job_id)
            if previous is not None:
                # Keep the first rank. Only a matching, complete record may
                # replace an earlier teaser. Never merge two identities.
                prior = cards[previous]
                if (prior.description or not description or title != prior.title
                        or (prior.company_name and prior.company_name != company_name)):
                    continue
            location = clean_text(jobspy_text(row.get("location"))) or "Hong Kong"
            salary_range = _format_jobspy_salary(row)
            employment_type = clean_text(jobspy_text(row.get("job_type")))
            posted_date = jobspy_text(row.get("date_posted"))
            is_remote = row.get("is_remote")
            work_arrangement = "Remote" if is_remote is True else None
            company_industry = clean_text(jobspy_text(row.get("company_industry")))

            safe_raw: dict[str, Any] = {
                "jobspy_site": self.jobspy_site,
                "job_url_direct": jobspy_text(row.get("job_url_direct")),
                "company_url": jobspy_text(row.get("company_url")),
                "company_url_direct": jobspy_text(row.get("company_url_direct")),
                "is_remote": bool(is_remote) if isinstance(is_remote, bool) else None,
                "job_level": jobspy_text(row.get("job_level")),
                "job_function": jobspy_text(row.get("job_function")),
            }
            card = ListingCard(
                source_job_id=source_job_id,
                source_url=source_url,
                title=title,
                company_name=company_name,
                location=location,
                salary_range=salary_range,
                employment_type=employment_type,
                posted_date=posted_date,
                description=description,
                source_classification_id=classification_id,
                source_classification_name=classification_name,
                work_arrangement=work_arrangement,
                source_industry_label=company_industry,
                raw_data=safe_raw,
                has_full_detail=bool(description),
            )
            if previous is None:
                positions[source_job_id] = len(cards)
                cards.append(card)
            else:
                cards[previous] = card
        return cards

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        del client, browser_runner
        native_id = str(target.get("native_id") or "all_hk").strip()
        search_term = str(target.get("search_term") or "").strip()
        if not search_term and native_id != "all_hk":
            for cat in self.categories():
                if cat.native_id == native_id and cat.search_term:
                    search_term = cat.search_term
                    break

        classification_id = str(
            target.get("classification_id") or f"{self.source_site}:{native_id}"
        )
        classification_name = str(target.get("classification_name") or native_id)
        if isinstance(self.results_per_page, bool) or self.results_per_page <= 0:
            raise ValueError("results_per_page must be positive")
        page_num = normalize_listing_page(page)
        offset = (page_num - 1) * self.results_per_page

        proxies: list[str] | None = None
        if target.get("proxy_url"):
            proxies = [str(target["proxy_url"])]
        elif self._proxies:
            proxies = list(self._proxies)

        def fetch_and_parse() -> ListingPageResult:
            rows = self._call_scrape_jobs(
                search_term=search_term,
                offset=offset,
                results_wanted=self.results_per_page,
                proxies=proxies,
            )
            cards = self.parse_jobspy_rows(
                rows,
                classification_id=classification_id,
                classification_name=classification_name,
            )
            if rows and not cards:
                raise ValueError(f"{self.source_site} JobSpy page contained no usable postings")
            has_more = len(rows) >= self.results_per_page
            return ListingPageResult(
                cards=cards,
                has_more=has_more,
                next_page=(page_num + 1) if has_more else None,
            )

        return await run_worker_io(fetch_and_parse)
