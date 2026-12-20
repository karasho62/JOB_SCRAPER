"""Michael Page Hong Kong recruitment agency connector (ADR-0012 + ADR-0017)."""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any, TYPE_CHECKING

from bs4 import BeautifulSoup
import httpx

from app.sources.connectors.agency_base import RecruitmentAgencyConnector
from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    SourceBlockedError,
    clean_text,
    extract_active_pagination_page,
    extract_main_description,
    html_to_text,
    normalize_url,
    parse_json_ld_to_detail,
    stable_slug_id,
)
from app.sources.connectors.agencies._detail_guards import (
    extract_raw_employment_tokens,
    merge_classification_paths,
    validate_detail_html_and_description,
)
from app.sources.connectors.detail_identity import select_detail_posting

if TYPE_CHECKING:
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

BASE_URL = "https://www.michaelpage.com.hk"
DEFAULT_LISTING_PATH = "/jobs"
PAGE_SIZE_HINT = 30

_REF_FROM_URL_RE = re.compile(r"/ref/([a-z0-9-]+)", re.IGNORECASE)
_REF_TEXT_RE = re.compile(r"\b(JN-\d{4,6}-\d+)\b", re.IGNORECASE)
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@michaelpage[A-Za-z0-9.-]*", re.IGNORECASE)
_PAGE_PARAM_RE = re.compile(r"[?&]page=(\d+)")

MICHAEL_PAGE_CATEGORIES: tuple[tuple[str, str, str], ...] = (
    ("it", "Information Technology", "/jobs/it"),
    (
        "banking_financial_services",
        "Banking & Financial Services",
        "/jobs/banking-financial-services",
    ),
    ("finance_accounting", "Finance & Accounting", "/jobs/finance-accounting"),
    ("sales", "Sales", "/jobs/sales"),
    ("marketing", "Marketing", "/jobs/marketing"),
    ("human_resources", "Human Resources", "/jobs/human-resources"),
    (
        "procurement_supply_chain",
        "Procurement & Supply Chain",
        "/jobs/procurement-supply-chain",
    ),
    (
        "engineering_manufacturing",
        "Engineering & Manufacturing",
        "/jobs/engineering-manufacturing",
    ),
    ("legal", "Legal", "/jobs/legal"),
    ("property", "Property & Construction", "/jobs/property"),
    (
        "secretarial_business_support",
        "Secretarial & Business Support",
        "/jobs/secretarial-business-support",
    ),
    ("retail_sourcing", "Retail & Sourcing", "/jobs/retail-sourcing"),
    ("digital", "Digital", "/jobs/digital"),
    (
        "healthcare_pharmaceutical",
        "Healthcare & Life Sciences",
        "/jobs/healthcare-pharmaceutical",
    ),
    ("executive_search", "Executive Search", "/jobs/executive-search"),
)


def _extract_job_ref(url: str, fallback_text: str | None = None) -> str | None:
    match = _REF_FROM_URL_RE.search(url or "")
    if match:
        return match.group(1).upper()
    if fallback_text:
        text_match = _REF_TEXT_RE.search(fallback_text)
        if text_match:
            return text_match.group(1).upper()
    return None


def _infer_work_arrangement(*values: str | None) -> str | None:
    combined = " ".join(v for v in values if v).lower()
    if not combined:
        return None
    if "hybrid" in combined:
        return "Hybrid"
    if any(token in combined for token in ("work from home", "wfh", "remote")):
        return "Remote"
    if "on-site" in combined or "onsite" in combined:
        return "On-site"
    return None


def _extract_summary_pairs(soup: BeautifulSoup) -> dict[str, str]:
    pairs: dict[str, str] = {}
    for dl in soup.select("dl"):
        dts = dl.find_all("dt")
        dds = dl.find_all("dd")
        for dt, dd in zip(dts, dds, strict=False):
            key = clean_text(dt.get_text(" ", strip=True))
            val = clean_text(dd.get_text(" ", strip=True))
            if key and val:
                pairs[key.rstrip(":").lower()] = val
    return pairs


def _extract_total_count(soup: BeautifulSoup) -> int | None:
    node = soup.select_one("span.total-search.no-of-jobs, span.no-of-jobs, .total-search")
    if node is None:
        return None
    value = node.get_text(" ", strip=True)
    # "Showing 1–30 of 1,024 jobs" must not become 1301024.
    counts = re.findall(r"\d[\d,]*", value)
    return int(counts[-1].replace(",", "")) if counts else None


def _has_next_page(soup: BeautifulSoup, *, page: int, total_count: int | None, card_count: int) -> bool:
    return _has_next_control(
        soup, page=page, total_count=total_count, card_count=card_count,
        active_page=extract_active_pagination_page(soup),
    )


def _has_next_control(
    soup: BeautifulSoup, *, page: int, total_count: int | None,
    card_count: int, active_page: int | None,
) -> bool:
    if not card_count or (active_page is not None and active_page != page):
        return False
    # Michael Page uses 0-indexed Drupal ?page=N query params:
    # page=1 -> ?page=0 (default), page=2 -> ?page=1, so next page is ?page={page}.
    expected_next_param = page
    for anchor in soup.select('a[href*="page="], .pager__item--next a, a[rel="next"]'):
        if (anchor.has_attr("disabled") or anchor.get("aria-disabled") == "true"
                or "disabled" in (anchor.get("class") or [])
                or (anchor.parent and "disabled" in (anchor.parent.get("class") or []))):
            continue
        href = str(anchor.get("href") or "")
        match = _PAGE_PARAM_RE.search(href)
        if match:
            if int(match.group(1)) >= expected_next_param:
                return True
            continue
        rel = anchor.get("rel")
        has_next_rel = (isinstance(rel, list) and "next" in rel) or (
            isinstance(rel, str) and "next" in rel.split()
        )
        if has_next_rel and href and not href.startswith("#"):
            return True
    if total_count is not None and card_count > 0:
        return (page * PAGE_SIZE_HINT) < total_count
    return False


class MichaelPageHKConnector(RecruitmentAgencyConnector):
    """HTTP connector for Michael Page Hong Kong (Drupal Views SSR)."""

    source_site = "michael_page"
    canonical_agency_name = "Michael Page"

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="discipline",
                url_path=url_path,
                country_code="HK",
            )
            for native_id, label, url_path in MICHAEL_PAGE_CATEGORIES
        )

    def _resolve_target(self, target: Mapping[str, Any]) -> tuple[str, str, str]:
        raw_native = str(target.get("native_id") or "").strip()
        if raw_native.startswith(f"{self.source_site}:"):
            raw_native = raw_native.split(":", 1)[1]
        cat_by_id = {cat.native_id: cat for cat in self.categories()}
        matched = cat_by_id.get(raw_native)

        native_id = raw_native or "all"
        url_path = str(target.get("url_path") or "").strip()
        if not url_path:
            url_path = matched.url_path if matched and matched.url_path else DEFAULT_LISTING_PATH

        raw_label = clean_text(target.get("classification_name"))
        if raw_label and raw_label != raw_native:
            label = raw_label
        elif matched is not None:
            label = matched.label
        else:
            label = raw_label or "All Disciplines"
        return native_id, label, url_path

    def parse_listing_html(
        self,
        raw_html: str,
        *,
        classification_native_id: str,
        classification_label: str,
        page: int,
    ) -> ListingPageResult:
        soup = BeautifulSoup(raw_html, "html.parser")
        tiles = soup.select("li.views-row .job-tile")
        if not tiles:
            tiles = soup.select(".job-tile, li.views-row")

        cards: list[ListingCard] = []
        seen_ids: set[str] = set()

        for tile in tiles:
            title_link = (
                tile.select_one(".job-title h3 a[href]")
                or tile.select_one('h3 a[href*="/job-detail/"]')
                or tile.select_one('a[href*="/job-detail/"]')
            )
            if title_link is None:
                continue

            title = clean_text(title_link.get_text(" ", strip=True))
            href = str(title_link.get("href") or "").strip()
            if not title or not href:
                continue

            source_url = normalize_url(href, BASE_URL)
            job_ref = _extract_job_ref(source_url)
            title_box = tile.select_one(".job-title")
            node_id = clean_text(title_box.get("id")) if title_box else None
            source_job_id = job_ref or node_id or stable_slug_id(self.source_site, source_url, title)
            if source_job_id in seen_ids:
                continue
            seen_ids.add(source_job_id)

            loc_node = tile.select_one(".job-location")
            location = clean_text(
                loc_node.get_text(" ", strip=True) if loc_node is not None else None
            )
            emp_node = tile.select_one(".job-contract-type")
            employment_type = clean_text(
                emp_node.get_text(" ", strip=True) if emp_node is not None else None
            )
            sal_node = tile.select_one(".job-salary")
            salary_range = clean_text(
                sal_node.get_text(" ", strip=True) if sal_node is not None else None
            )

            summary_parts: list[str] = []
            summary_node = tile.select_one(".job-summary, .job_advert__job-summary-text")
            if summary_node is not None:
                summary_text = html_to_text(str(summary_node))
                if summary_text:
                    summary_parts.append(summary_text)
            bullets_node = tile.select_one(".bullet_points, .job_advert__job-desc-bullet-points")
            if bullets_node is not None:
                bullets_text = html_to_text(str(bullets_node))
                if bullets_text:
                    summary_parts.append(bullets_text)
            snippet = "\n\n".join(summary_parts) or None
            work_arrangement = _infer_work_arrangement(title, location, snippet)

            cards.append(
                self.build_agency_card(
                    source_job_id=source_job_id,
                    source_url=source_url,
                    title=title,
                    location=location or "Hong Kong",
                    salary_range=salary_range,
                    employment_type=employment_type,
                    description=snippet,
                    classification_native_id=classification_native_id,
                    classification_label=classification_label,
                    work_arrangement=work_arrangement,
                    job_ref=job_ref,
                    extra_raw={
                        "drupal_node_id": node_id,
                    },
                    has_full_detail=False,
                )
            )

        total_count = _extract_total_count(soup)
        active_page = extract_active_pagination_page(soup)
        has_more = _has_next_control(
            soup, page=page, total_count=total_count,
            card_count=len(cards), active_page=active_page,
        )
        return ListingPageResult(
            cards=cards,
            has_more=has_more,
            next_page=(page + 1) if has_more else None,
            total_count=total_count,
            observed_page=active_page,
        )

    def parse_detail_html(
        self,
        raw_html: str,
        *,
        card: Mapping[str, Any],
        source_url: str,
    ) -> JobDetailData:
        soup = BeautifulSoup(raw_html, "html.parser")
        summary = _extract_summary_pairs(soup)

        fallback_id = str(card.get("source_job_id") or "").strip()
        fallback_title = clean_text(card.get("title")) or ""

        jld_detail: JobDetailData | None = None
        posting = select_detail_posting(
            soup, card=card, source_url=source_url, url_pattern=_REF_FROM_URL_RE,
        )
        if posting:
            jld_detail = parse_json_ld_to_detail(
                posting,
                fallback_id=fallback_id or stable_slug_id(self.source_site, source_url),
                fallback_url=source_url,
                fallback_title=fallback_title,
            )

        h1 = soup.select_one("h1.job-apply-job-title, h1")
        title = (
            clean_text(h1.get_text(" ", strip=True))
            if h1 is not None
            else (jld_detail.title if jld_detail else fallback_title)
        ) or fallback_title

        # Assemble structured Michael Page job advert sections.
        section_selectors = (
            ("Highlights", ".job_advert__job-desc-bullet-points"),
            ("About Our Client", ".job_advert__job-desc-company"),
            ("Job Description", ".job_advert__job-desc-role"),
            ("The Successful Applicant", ".job_advert__job-desc-candidate"),
            ("What's on Offer", ".job_advert__job-desc-deal"),
        )
        sections: list[str] = []
        for heading, selector in section_selectors:
            node = soup.select_one(selector)
            if node is not None:
                text = html_to_text(str(node))
                if text:
                    sections.append(f"{heading}\n{text}")

        dom_description = "\n\n".join(sections) if sections else None
        if not dom_description and jld_detail and jld_detail.description:
            dom_description = jld_detail.description
        if not dom_description:
            dom_description = extract_main_description(
                soup,
                selectors=(".job-description", ".job-advert-content", ".job-detail-content"),
            )
        description = dom_description or clean_text(card.get("description"))
        validate_detail_html_and_description(
            source_site=self.source_site,
            soup=soup,
            has_structured_detail=bool(dom_description),
            description=description,
        )

        job_ref = (
            summary.get("job reference")
            or summary.get("reference")
            or _extract_job_ref(source_url, soup.get_text(" ", strip=True))
            or clean_text(card.get("job_ref"))
        )
        if job_ref:
            job_ref = job_ref.upper()

        consultant_name = (
            summary.get("consultant name")
            or summary.get("consultant")
            or clean_text(card.get("consultant_name"))
        )
        consultant_phone = summary.get("consultant phone")
        mailto = soup.select_one('a[href^="mailto:"]')
        consultant_email = None
        if mailto is not None:
            raw_href = str(mailto.get("href") or "")
            consultant_email = clean_text(raw_href.split(":", 1)[-1].split("?", 1)[0])
        if not consultant_email:
            email_match = _EMAIL_RE.search(raw_html)
            if email_match:
                consultant_email = email_match.group(0)
        if not consultant_email:
            consultant_email = clean_text(card.get("consultant_email"))

        location = (
            summary.get("location")
            or (jld_detail.location if jld_detail else None)
            or clean_text(card.get("location"))
            or "Hong Kong"
        )
        employment_type = (
            summary.get("job type")
            or summary.get("contract type")
            or (jld_detail.employment_type if jld_detail else None)
            or clean_text(card.get("employment_type"))
        )
        salary_node = soup.select_one(".job-salary, .job-header-salary")
        salary_range = (
            summary.get("salary")
            or (clean_text(salary_node.get_text(" ", strip=True)) if salary_node else None)
            or (jld_detail.salary_range if jld_detail else None)
            or clean_text(card.get("salary_range"))
        )
        posted_date = (
            (jld_detail.posted_date if jld_detail else None)
            or clean_text(card.get("posted_date"))
        )

        # ADR-0012: Discipline/Function maps to Source Classification, NEVER company.industry.
        function_label = summary.get("function")
        classification_id = clean_text(card.get("source_classification_id"))
        classification_label = (
            clean_text(card.get("source_classification_name"))
            or function_label
        )
        if not classification_id and function_label:
            slug = re.sub(r"[^a-z0-9]+", "_", function_label.lower()).strip("_")
            classification_id = slug or None

        work_arrangement = (
            (jld_detail.work_arrangement if jld_detail else None)
            or _infer_work_arrangement(title, location, description)
            or clean_text(card.get("work_arrangement"))
        )

        source_job_id = fallback_id or job_ref or stable_slug_id(self.source_site, source_url, title)
        extra_raw: dict[str, Any] = {
            "summary_fields": summary,
        }
        emp_tokens = extract_raw_employment_tokens(
            summary.get("job type"),
            summary.get("contract type"),
            posting.get("employmentType") if posting else None,
            card.get("employment_type"),
        )
        if emp_tokens:
            extra_raw["employment_types"] = emp_tokens
        cls_paths = merge_classification_paths(
            self.source_site,
            (classification_id, None, classification_label),
            (None, None, function_label),
            (None, None, summary.get("specialisation")),
        )
        if cls_paths:
            extra_raw["source_classifications"] = cls_paths
        if consultant_phone:
            extra_raw["consultant_phone"] = consultant_phone
        if summary.get("specialisation"):
            extra_raw["specialisation"] = summary["specialisation"]
        client_sector = (
            summary.get("what is your area of specialisation?")
            or summary.get("industry")
            or summary.get("sector")
        )
        if client_sector:
            extra_raw["client_sector"] = client_sector

        return self.build_agency_detail(
            source_job_id=source_job_id,
            source_url=source_url,
            title=title,
            description=description,
            location=location,
            salary_range=salary_range,
            employment_type=employment_type,
            posted_date=posted_date,
            classification_id=classification_id,
            classification_label=classification_label,
            work_arrangement=work_arrangement,
            job_ref=job_ref,
            consultant_name=consultant_name,
            consultant_email=consultant_email,
            extra_raw=extra_raw,
        )

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: GenericBrowserSourceRunner | None = None,
    ) -> ListingPageResult:
        native_id, label, url_path = self._resolve_target(target)
        url = normalize_url(url_path, BASE_URL)
        params = {"page": page - 1} if page > 1 else None
        try:
            html, _final_url = await self.get_html(
                client,
                url,
                params=params,
                browser_runner=browser_runner,
            )
        except TypeError as exc:
            if "classify_public_access_evidence" in str(exc):
                raise SourceBlockedError(
                    f"{self.source_site} blocked listing request at {url}",
                    source_site=self.source_site,
                    classification="waf_challenge",
                    blocked_url=url,
                    http_status=403,
                ) from exc
            raise
        return await run_worker_io(
            self.parse_listing_html,
            html,
            classification_native_id=native_id,
            classification_label=label,
            page=page,
        )

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: GenericBrowserSourceRunner | None = None,
    ) -> JobDetailData:
        source_url = normalize_url(
            str(card.get("source_url") or card.get("canonical_job_url") or ""),
            BASE_URL,
        )
        try:
            html, final_url = await self.get_html(
                client,
                source_url,
                browser_runner=browser_runner,
            )
        except TypeError as exc:
            if "classify_public_access_evidence" in str(exc):
                raise SourceBlockedError(
                    f"{self.source_site} blocked detail request at {source_url}",
                    source_site=self.source_site,
                    classification="waf_challenge",
                    blocked_url=source_url,
                    http_status=403,
                ) from exc
            raise
        return await run_worker_io(
            self.parse_detail_html, html, card=card, source_url=final_url or source_url,
        )
