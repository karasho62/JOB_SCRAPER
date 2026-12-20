"""Ambition Hong Kong recruitment agency connector (ADR-0012 + ADR-0017)."""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit

from bs4 import BeautifulSoup
import httpx

from app.sources.connectors.agency_base import RecruitmentAgencyConnector
from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    DEFAULT_HTTP_HEADERS,
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    SourceBlockedError,
    clean_text,
    detect_waf_or_block,
    extract_active_pagination_page,
    extract_main_description,
    format_json_ld_location,
    format_json_ld_salary,
    html_to_text,
    normalize_url,
    raise_for_browser_status,
    stable_slug_id,
)
from app.sources.connectors.agencies._detail_guards import (
    extract_raw_employment_tokens,
    format_employment_type_value,
    merge_classification_paths,
    validate_detail_html_and_description,
)
from app.sources.connectors.detail_identity import select_detail_posting

AMBITION_BASE_URL = "https://www.ambition.com.hk"
AMBITION_JOBS_URL = f"{AMBITION_BASE_URL}/jobs"

# Verified live HK disciplines from https://www.ambition.com.hk/jobs
AMBITION_HK_DISCIPLINES: tuple[tuple[str, str, str], ...] = (
    ("technology-jobs", "Technology", "/jobs/technology-jobs"),
    ("ambtech", "AmbTech", "/jobs/ambtech"),
    (
        "banking-and-financialservices-jobs",
        "Banking & Financial Services",
        "/jobs/banking-and-financialservices-jobs",
    ),
    (
        "finance-and-accounting-jobs",
        "Finance & Accounting",
        "/jobs/finance-and-accounting-jobs",
    ),
    (
        "sales-and-marketing-jobs",
        "Sales & Marketing",
        "/jobs/sales-and-marketing-jobs",
    ),
    ("human-resources", "Human Resources", "/jobs/human-resources"),
    (
        "supply-chain-and-procurement-jobs",
        "Supply Chain & Procurement",
        "/jobs/supply-chain-and-procurement-jobs",
    ),
    ("business-support", "Business Support", "/jobs/business-support"),
    ("contracting", "Contracting", "/jobs/contracting"),
    (
        "ambition-executive-search",
        "Ambition Executive Search",
        "/jobs/ambition-executive-search",
    ),
)

_DISCIPLINE_META: dict[str, tuple[str, str]] = {
    slug: (label, path) for slug, label, path in AMBITION_HK_DISCIPLINES
}
_DISCIPLINE_BY_LABEL: dict[str, str] = {
    label.lower(): slug for slug, label, _ in AMBITION_HK_DISCIPLINES
}

_JOB_ID_RE = re.compile(r"-(\d{4,})(?:[/?#]|$)")


def _extract_ambition_job_id(href: str, title: str) -> str:
    match = _JOB_ID_RE.search(href)
    if match:
        return match.group(1)
    return stable_slug_id("ambition_hk", href, title)


def _strip_label_prefix(text: str | None, prefix: str) -> str | None:
    cleaned = clean_text(text)
    if not cleaned:
        return None
    stripped = re.sub(rf"^{re.escape(prefix)}\s*:?\s*", "", cleaned, flags=re.I)
    return clean_text(stripped)


def _detect_aws_waf_or_block(
    *,
    source_site: str,
    status_code: int,
    url: str,
    body: str,
    headers: Mapping[str, str] | None = None,
) -> SourceBlockedError | None:
    lower_headers = {str(k).lower(): str(v).lower() for k, v in (headers or {}).items()}
    lower_body = (body or "")[:8000].lower()
    if (
        lower_headers.get("x-amzn-waf-action") in {"challenge", "captcha"}
        or status_code == 202
        and ("awswaf.com" in lower_body or "challenge-container" in lower_body)
        or (len(body or "") < 15000 and "awswaf.com" in lower_body)
    ):
        return SourceBlockedError(
            f"{source_site} returned AWS WAF challenge (HTTP {status_code})",
            source_site=source_site,
            classification="waf_challenge",
            blocked_url=url,
            http_status=status_code,
            evidence={
                "http_status": status_code,
                "x_amzn_waf_action": lower_headers.get("x-amzn-waf-action"),
            },
        )
    return detect_waf_or_block(
        source_site=source_site,
        status_code=status_code,
        url=url,
        body=body,
        headers=headers,
    )


class AmbitionHKConnector(RecruitmentAgencyConnector):
    """SSR HTML connector for Ambition Hong Kong (www.ambition.com.hk)."""

    source_site = "ambition_hk"
    canonical_agency_name = "Ambition"

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=slug,
                label=label,
                query_kind="ambition_discipline",
                url_path=url_path,
                country_code="HK",
            )
            for slug, label, url_path in AMBITION_HK_DISCIPLINES
        )

    def _resolve_target(self, target: Mapping[str, Any]) -> tuple[str, str, str]:
        native_id = str(target.get("native_id") or "all").strip()
        if native_id.startswith(f"{self.source_site}:"):
            native_id = native_id.split(":", 1)[1]
        meta = _DISCIPLINE_META.get(native_id)
        label = (
            clean_text(target.get("classification_name"))
            or (meta[0] if meta else ("All Jobs" if native_id == "all" else native_id))
        )
        url_path = clean_text(target.get("url_path")) or (
            meta[1] if meta else "/jobs"
        )
        return native_id, label, url_path

    async def _get_ambition_html(
        self,
        client: httpx.AsyncClient,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        browser_runner: Any = None,
        wait_selector: str | None = None,
    ) -> tuple[str, str]:
        if browser_runner is not None:
            target_url = f"{url}?{urlencode(params)}" if params else url
            result = await browser_runner.fetch_page(
                target_url,
                wait_selector=wait_selector,
            )
            blocked = _detect_aws_waf_or_block(
                source_site=self.source_site,
                status_code=result.status_code,
                url=result.final_url,
                body=result.html,
            )
            if blocked is not None:
                raise blocked
            raise_for_browser_status(self.source_site, result.final_url or target_url, result.status_code)
            return result.html, result.final_url

        response = await client.get(
            url,
            params=params,
            headers=dict(DEFAULT_HTTP_HEADERS),
            follow_redirects=True,
        )
        blocked = _detect_aws_waf_or_block(
            source_site=self.source_site,
            status_code=response.status_code,
            url=str(response.url),
            body=response.text,
            headers=response.headers,
        )
        if blocked is not None:
            raise blocked
        response.raise_for_status()
        return response.text, str(response.url)

    def parse_listing_html(
        self,
        raw_html: str,
        *,
        page: int,
        target_native_id: str,
        target_label: str,
    ) -> ListingPageResult:
        soup = BeautifulSoup(raw_html, "html.parser")
        nodes = soup.select("div.job-details")
        if not nodes:
            nodes = soup.select("li.job-result-item, article.job-result")

        cards: list[ListingCard] = []
        seen_ids: set[str] = set()

        for node in nodes:
            link = node.select_one(".job-title a[href]") or node.select_one(
                "a[href^='/job/']"
            )
            if link is None:
                continue
            href = str(link.get("href") or "").strip()
            if not href or "/apply" in href or "/save_job" in href:
                continue
            title = clean_text(link.get_text(" "))
            if not title:
                continue

            source_job_id = _extract_ambition_job_id(href, title)
            if source_job_id in seen_ids:
                continue
            seen_ids.add(source_job_id)

            source_url = normalize_url(href, AMBITION_BASE_URL)
            loc_el = node.select_one("li.results-job-location, .job-location")
            sal_el = node.select_one("li.results-salary, .job-salary")
            posted_el = node.select_one("li.results-posted-at, .date-posted")
            type_el = node.select_one("li.results-job-type, .job-type")
            desc_el = node.select_one("p.job-description, .job-description")

            posted_date = _strip_label_prefix(
                posted_el.get_text(" ") if posted_el else None,
                "Posted",
            )
            cls_native_id = target_native_id if target_native_id != "all" else None
            cls_label = target_label if target_native_id != "all" else None

            cards.append(
                self.build_agency_card(
                    source_job_id=source_job_id,
                    source_url=source_url,
                    title=title,
                    location=clean_text(loc_el.get_text(" ")) if loc_el else "Hong Kong",
                    salary_range=clean_text(sal_el.get_text(" ")) if sal_el else None,
                    employment_type=clean_text(type_el.get_text(" ")) if type_el else None,
                    posted_date=posted_date,
                    description=clean_text(desc_el.get_text(" ")) if desc_el else None,
                    classification_native_id=cls_native_id,
                    classification_label=cls_label,
                    has_full_detail=False,
                )
            )

        has_more = False
        active_page = extract_active_pagination_page(soup)
        if cards and active_page in {None, page}:
            next_link = soup.select_one("a[rel='next'][href]")
            if next_link is not None:
                next_qs = parse_qs(urlsplit(str(next_link.get("href") or "")).query)
                next_pages = next_qs.get("page")
                href = str(next_link.get("href") or "").strip()
                if (href and not href.startswith("#") and not next_link.has_attr("disabled")
                        and next_link.get("aria-disabled") != "true"
                        and (not next_pages or str(page + 1) in next_pages)):
                    has_more = True
            if not has_more:
                target_next = str(page + 1)
                for a in soup.select(".pagination a[href], nav.pagination a[href], a[href*='page=']"):
                    qs = parse_qs(urlsplit(str(a.get("href") or "")).query)
                    if (target_next in qs.get("page", []) and not a.has_attr("disabled")
                            and a.get("aria-disabled") != "true"):
                        has_more = True
                        break

        return ListingPageResult(
            cards=cards,
            has_more=has_more,
            next_page=(page + 1) if has_more else None,
            observed_page=active_page,
        )

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        native_id, label, url_path = self._resolve_target(target)
        page_num = max(1, int(page))
        url = normalize_url(url_path, AMBITION_BASE_URL)
        params = {"page": str(page_num)} if page_num > 1 else None
        raw_html, _ = await self._get_ambition_html(
            client,
            url,
            params=params,
            browser_runner=browser_runner,
            wait_selector="div.job-details, li.job-result-item, article.job-result",
        )
        return await run_worker_io(
            self.parse_listing_html,
            raw_html,
            page=page_num,
            target_native_id=native_id,
            target_label=label,
        )

    def parse_detail_html(
        self,
        raw_html: str,
        *,
        card: Mapping[str, Any],
        source_url: str | None = None,
    ) -> JobDetailData:
        soup = BeautifulSoup(raw_html, "html.parser")
        fallback_id = str(card.get("source_job_id") or "").strip()
        fallback_url = str(
            card.get("source_url") or card.get("canonical_job_url") or ""
        ).strip()
        resolved_url = str(source_url or fallback_url).strip()
        fallback_title = clean_text(card.get("title")) or ""

        posting = select_detail_posting(
            soup, card=card, source_url=resolved_url, url_pattern=_JOB_ID_RE,
        )
        ld = posting or {}

        h1 = soup.select_one("h1.job-title, h1")
        title = (
            clean_text(h1.get_text(" "))
            if h1
            else clean_text(ld.get("title"))
        ) or fallback_title

        posted_date: str | None = None
        salary_range: str | None = None
        location: str | None = None
        employment_type: str | None = None
        discipline_label: str | None = None
        discipline_slug: str | None = None
        job_ref: str | None = None

        for dd in soup.select(".job-details dl dd, dl dd"):
            classes = " ".join(dd.get("class") or []).lower()
            span = dd.find("span")
            label_text = clean_text(span.get_text(" ")) if span else ""
            full_text = clean_text(dd.get_text(" ")) or ""
            value_text = (
                _strip_label_prefix(full_text, label_text) if label_text else full_text
            )
            label_lower = (label_text or "").lower()

            if "date-posted" in classes or label_lower.startswith("posted"):
                posted_date = value_text
            elif "job-salary" in classes or label_lower.startswith("salary"):
                salary_range = value_text
            elif "job-location" in classes or label_lower.startswith("location"):
                location = value_text
            elif "job-type" in classes or label_lower.startswith("job type"):
                employment_type = value_text
            elif "discipline" in classes or label_lower.startswith("discipline"):
                discipline_label = value_text
                disc_a = dd.find("a", href=True)
                if disc_a and "/jobs/" in str(disc_a["href"]):
                    discipline_slug = str(disc_a["href"]).rstrip("/").rsplit("/", 1)[-1]
            elif "job-ref" in classes or label_lower.startswith("reference"):
                job_ref = value_text

        consultant_name: str | None = None
        consultant_email: str | None = None
        cons_card = soup.select_one(".consultant__card, .consultant")
        if cons_card is not None:
            name_node = cons_card.select_one(
                "a.cons-name, .consultant--info h5, .consultant--info a"
            )
            if name_node is not None:
                consultant_name = clean_text(name_node.get_text(" "))
            if not consultant_name:
                img = cons_card.find("img", alt=True)
                if img is not None:
                    consultant_name = clean_text(img.get("alt"))
            for a in cons_card.select("a[href^='mailto:']"):
                raw_mail = str(a.get("href") or "")[7:].split("?", 1)[0].strip()
                if raw_mail and "@" in raw_mail:
                    consultant_email = raw_mail
                    break

        desc_node = soup.select_one("div.job-description, .job-description")
        dom_desc = (
            html_to_text(str(desc_node))
            if desc_node is not None
            else html_to_text(str(ld.get("description") or ""))
        ) or extract_main_description(soup)
        description = dom_desc or clean_text(card.get("description"))
        validate_detail_html_and_description(
            source_site=self.source_site,
            soup=soup,
            has_structured_detail=bool(dom_desc),
            description=description,
        )

        if not discipline_slug and discipline_label:
            discipline_slug = _DISCIPLINE_BY_LABEL.get(discipline_label.lower())
        cls_id = discipline_slug or clean_text(card.get("source_classification_id"))
        cls_label = (
            discipline_label
            or clean_text(card.get("source_classification_name"))
            or clean_text(card.get("agency_sector"))
        )
        cls_paths = merge_classification_paths(
            self.source_site,
            (discipline_slug, discipline_slug, discipline_label),
            (
                clean_text(card.get("source_classification_id")),
                None,
                clean_text(card.get("source_classification_name")) or clean_text(card.get("agency_sector")),
            ),
        )
        emp_tokens = extract_raw_employment_tokens(
            employment_type,
            ld.get("employmentType"),
            card.get("employment_type"),
        )
        resolved_emp_type = format_employment_type_value(
            employment_type or ld.get("employmentType") or card.get("employment_type")
        )
        extra_raw: dict[str, Any] = {}
        if cls_paths:
            extra_raw["source_classifications"] = cls_paths
        if emp_tokens:
            extra_raw["employment_types"] = emp_tokens

        ld_location = format_json_ld_location(ld.get("jobLocation")) if ld else None
        ld_salary = format_json_ld_salary(ld.get("baseSalary")) if ld else None

        return self.build_agency_detail(
            source_job_id=fallback_id or _extract_ambition_job_id(resolved_url, title),
            source_url=resolved_url,
            title=title,
            description=description,
            location=location or ld_location or clean_text(card.get("location")),
            salary_range=salary_range or ld_salary or clean_text(card.get("salary_range")),
            employment_type=resolved_emp_type,
            posted_date=posted_date
            or clean_text(ld.get("datePosted"))
            or clean_text(card.get("posted_date")),
            classification_id=cls_id,
            classification_label=cls_label,
            work_arrangement=clean_text(card.get("work_arrangement")),
            job_ref=job_ref or clean_text(card.get("job_ref")),
            consultant_name=consultant_name or clean_text(card.get("consultant_name")),
            consultant_email=consultant_email or clean_text(card.get("consultant_email")),
            extra_raw=extra_raw or None,
        )

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: Any = None,
    ) -> JobDetailData:
        url = str(card.get("source_url") or card.get("canonical_job_url") or "").strip()
        if not url:
            raise ValueError("AmbitionHKConnector requires source_url to fetch detail")
        raw_html, final_url = await self._get_ambition_html(
            client,
            url,
            browser_runner=browser_runner,
            wait_selector="h1.job-title, h1, div.job-description",
        )
        return await run_worker_io(
            self.parse_detail_html, raw_html, card=card, source_url=final_url or url
        )
