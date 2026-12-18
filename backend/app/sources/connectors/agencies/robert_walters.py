"""Robert Walters Hong Kong browser-backed recruitment agency connector (ADR-0012 + ADR-0017)."""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any, TYPE_CHECKING
from urllib.parse import urlencode, urlsplit

from bs4 import BeautifulSoup
import httpx

from app.sources.connectors.agencies._detail_guards import (
    extract_raw_employment_tokens,
    merge_classification_paths,
)
from app.sources.connectors.agency_base import RecruitmentAgencyConnector
from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    SourceBlockedError,
    clean_text,
    extract_json_ld_job_postings,
    extract_main_description,
    format_json_ld_location,
    format_json_ld_salary,
    html_to_text,
    normalize_url,
    parse_json_ld_to_detail,
    stable_slug_id,
)
from app.sources.connectors.detail_identity import select_detail_posting

if TYPE_CHECKING:
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

BASE_URL = "https://www.robertwalters.com.hk"
DEFAULT_LISTING_PATH = "/jobs.html"
PAGE_SIZE_HINT = 10

_PERIMETERX_MARKERS = (
    "perimeterx",
    "px-captcha",
    "captcha.px-cloud.net",
    "pxu13gudvz",
    "access to this page has been denied",
    "press & hold",
    '"appid": "px',
    '"appid":"px',
)

_JOB_ID_FROM_URL_RE = re.compile(
    r"(?:/(\d{5,})-[^/?#]+(?:\.html)?|[-_/](\d{5,})(?:\.html)?/?)(?:[?#].*)?$",
    re.IGNORECASE,
)
_REF_RE = re.compile(
    r"(?:job\s*ref(?:erence)?|ref(?:erence)?)\s*[:#]?\s*([A-Z0-9][A-Z0-9/_-]{3,})",
    re.IGNORECASE,
)
_EMAIL_RE = re.compile(
    r"[A-Za-z0-9._%+-]+@robertwalters[A-Za-z0-9.-]*",
    re.IGNORECASE,
)
_PAGE_PARAM_RE = re.compile(r"[?&]p=(\d+)")
_COUNT_RE = re.compile(r"([\d,]+)\s+jobs?", re.IGNORECASE)

ROBERT_WALTERS_CATEGORIES: tuple[tuple[str, str, str], ...] = (
    ("accounting_finance", "Accounting & Finance", "/expertise/accounting-and-finance/jobs.html"),
    (
        "banking_financial_services",
        "Banking & Financial Services",
        "/jobs.html?q=&specialization=banking-financial-services",
    ),
    ("technology", "Technology & Transformation", "/jobs.html?q=&specialization=tech-transformation"),
    ("legal_compliance", "Legal & Compliance", "/jobs.html?q=&specialization=legal"),
    ("human_resources", "Human Resources", "/jobs.html?q=&specialization=human-resources"),
    ("sales_marketing", "Sales & Marketing", "/jobs.html?q=&specialization=sales-marketing"),
    (
        "supply_chain_procurement",
        "Supply Chain & Procurement",
        "/jobs.html?q=&specialization=supply-chain-procurement",
    ),
)


def _detect_perimeterx_block(
    *,
    source_site: str,
    url: str,
    body: str,
) -> SourceBlockedError | None:
    snippet = (body or "")[:16000].lower()
    if any(marker in snippet for marker in _PERIMETERX_MARKERS):
        return SourceBlockedError(
            f"{source_site} presented PerimeterX / bot access challenge at {url}",
            source_site=source_site,
            classification="waf_challenge",
            blocked_url=url,
            http_status=403,
            evidence={"provider": "perimeterx", "url": url},
        )
    return None


def _extract_rw_job_id(url: str, node: Any = None) -> str | None:
    if node is not None:
        for attr in ("data-job-id", "data-jobid", "data-advert-id", "data-advertid", "data-reference", "data-id"):
            val = clean_text(node.get(attr))
            if val:
                return val
        advert_input = node.select_one(
            "input[data-advert-id], input[data-advertid], input[name='advertId']"
        )
        if advert_input is not None:
            for attr in ("data-advert-id", "data-advertid", "value", "id"):
                val = clean_text(advert_input.get(attr))
                if val and val.isdigit():
                    return val
    match = _JOB_ID_FROM_URL_RE.search(url or "")
    if match:
        return match.group(1) or match.group(2)
    return None


def _extract_ref_from_text(text: str | None) -> str | None:
    if not text:
        return None
    match = _REF_RE.search(text)
    if match:
        return clean_text(match.group(1))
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


def _extract_total_count(soup: BeautifulSoup) -> int | None:
    for selector in (
        ".job-search-count",
        ".search-results__count",
        "[class*='results-count']",
        "[class*='job-count']",
        "h1",
    ):
        node = soup.select_one(selector)
        if node is None:
            continue
        match = _COUNT_RE.search(node.get_text(" ", strip=True))
        if match:
            digits = match.group(1).replace(",", "")
            if digits.isdigit():
                return int(digits)
    return None


_ACTIVE_PAGE_RE = re.compile(r"^(?:(?:current\s+)?page\s*)?(\d+)$", re.IGNORECASE)


def _active_pagination_page(soup: BeautifulSoup) -> int | None:
    for selector in (
        ".searchResults-pagination-item.is-active",
        ".pagination .active",
        ".pagination li.active",
        "nav.pagination .active",
        "[aria-current='page']",
    ):
        active_item = soup.select_one(selector)
        if active_item is None:
            continue
        active_text = clean_text(active_item.get_text(" ", strip=True)) or ""
        match = _ACTIVE_PAGE_RE.match(active_text)
        if match:
            return int(match.group(1))
    return None


def _is_disabled_control(node: Any) -> bool:
    if node.has_attr("disabled"):
        return True
    if str(node.get("aria-disabled") or "").strip().lower() == "true":
        return True
    classes = " ".join(node.get("class") or []).lower()
    return "disabled" in classes


def _has_next_page(
    soup: BeautifulSoup,
    *,
    active_page: int | None,
    page: int,
    total_count: int | None,
    card_count: int,
) -> bool:
    if card_count == 0:
        return False
    if active_page is not None and active_page < page:
        return False
    for anchor in soup.select(
        'a[rel="next"], .pagination__next a, a.pagination__next, a[href*="p="]'
    ):
        if _is_disabled_control(anchor):
            continue
        href = str(anchor.get("href") or "").strip()
        if not href or href.startswith("#"):
            continue
        match = _PAGE_PARAM_RE.search(href)
        if match:
            if int(match.group(1)) > page:
                return True
            continue
        rel = [str(item).lower() for item in (anchor.get("rel") or [])]
        classes = " ".join(anchor.get("class") or []).lower()
        if "next" in rel or "next" in classes:
            parsed = urlsplit(href)
            if parsed.path.rstrip("/").casefold() == "/jobs.html" and not parsed.query:
                continue
            return True
    for item in soup.select(".searchResults-pagination-item"):
        if _is_disabled_control(item):
            continue
        text = clean_text(item.get_text(" ", strip=True))
        if text and text.isdigit() and int(text) > page:
            return True
    if total_count is not None and card_count > 0:
        return (page * PAGE_SIZE_HINT) < total_count
    return False


class RobertWaltersHKConnector(RecruitmentAgencyConnector):
    """Browser-backed connector for Robert Walters Hong Kong (PerimeterX-aware, no bypass)."""

    source_site = "robert_walters"
    canonical_agency_name = "Robert Walters"

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="discipline",
                url_path=url_path,
                country_code="HK",
            )
            for native_id, label, url_path in ROBERT_WALTERS_CATEGORIES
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

    def build_listing_url(self, url_path: str, page: int) -> str:
        base = normalize_url(url_path, BASE_URL)
        if page > 1:
            sep = "&" if "?" in base else "?"
            return f"{base}{sep}{urlencode({'p': page})}"
        return base

    async def _fetch_html_checked(
        self,
        client: httpx.AsyncClient,
        url: str,
        *,
        browser_runner: GenericBrowserSourceRunner | None = None,
        wait_selector: str | None = None,
    ) -> tuple[str, str]:
        """Fetch HTML via browser_runner/HTTP and raise SourceBlockedError cleanly on WAF/PerimeterX."""
        try:
            html, final_url = await self.get_html(
                client,
                url,
                browser_runner=browser_runner,
                wait_selector=wait_selector,
            )
        except SourceBlockedError:
            raise
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code if exc.response is not None else None
            if status in {403, 429, 503}:
                raise SourceBlockedError(
                    f"{self.source_site} denied access with HTTP {status} at {url}",
                    source_site=self.source_site,
                    classification="waf_challenge",
                    blocked_url=url,
                    http_status=status,
                ) from exc
            raise

        px_block = _detect_perimeterx_block(
            source_site=self.source_site,
            url=final_url or url,
            body=html,
        )
        if px_block is not None:
            raise px_block
        return html, final_url

    def parse_listing_html(
        self,
        raw_html: str,
        *,
        classification_native_id: str,
        classification_label: str,
        page: int,
        page_url: str = f"{BASE_URL}{DEFAULT_LISTING_PATH}",
    ) -> ListingPageResult:
        px_block = _detect_perimeterx_block(
            source_site=self.source_site,
            url=page_url,
            body=raw_html,
        )
        if px_block is not None:
            raise px_block

        soup = BeautifulSoup(raw_html, "html.parser")
        cards: list[ListingCard] = []
        seen_ids: set[str] = set()

        # 1. Prefer DOM job cards when present (AEM `.search-result` + legacy selectors).
        card_nodes = soup.select(
            "div.search-result, article.job-card, div.job-card, li.job-card, "
            ".search-results__item, .rw-job-card, [data-job-id]"
        )
        for node in card_nodes:
            link = (
                node.select_one(
                    ".search-result-title h3 a[href], .search-result-title a[href], "
                    "h2 a[href], h3 a[href], a.job-card__title[href], a.job-title[href]"
                )
                or node.select_one('a[href*="/jobs/"], a[href*="/job/"]')
            )
            if link is None:
                continue

            title = clean_text(link.get_text(" ", strip=True))
            href = str(link.get("href") or "").strip()
            if not title or not href:
                continue

            source_url = normalize_url(href, BASE_URL)
            source_job_id = _extract_rw_job_id(source_url, node) or stable_slug_id(
                self.source_site, source_url, title
            )
            if source_job_id in seen_ids:
                continue
            seen_ids.add(source_job_id)

            # Extract AEM `.result-attrib` label/value pairs if present.
            attrib_map: dict[str, str] = {}
            for attrib in node.select(".result-attrib"):
                lbl_el = attrib.select_one(".attribute-label")
                val_el = attrib.select_one(".attribute-value")
                lbl = (clean_text(lbl_el.get_text(" ", strip=True)) or "").rstrip(":").lower() if lbl_el else ""
                val = clean_text(val_el.get_text(" ", strip=True)) if val_el else None
                if lbl and val:
                    attrib_map[lbl] = val

            loc_el = node.select_one(
                ".job-card__location, .job-location, [class*='location']"
            )
            sal_el = node.select_one(
                ".job-card__salary, .job-salary, [class*='salary']"
            )
            type_el = node.select_one(
                ".job-card__type, .job-contract-type, .job-type, [class*='contract']"
            )
            date_el = node.select_one(
                "time, .job-card__date, .job-date, [class*='posted']"
            )
            desc_el = node.select_one(
                ".search-result-description, .job-card__summary, .job-card__description, .job-summary, p:not(.result-attrib)"
            )
            ref_el = node.select_one("[class*='reference'], [class*='job-ref']")

            location = (
                attrib_map.get("location")
                or (clean_text(loc_el.get_text(" ", strip=True)) if loc_el else None)
                or "Hong Kong"
            )
            salary_range = (
                attrib_map.get("salary")
                or (clean_text(sal_el.get_text(" ", strip=True)) if sal_el else None)
            )
            emp_tokens = extract_raw_employment_tokens(
                attrib_map.get("contract type"),
                attrib_map.get("job type"),
                clean_text(type_el.get_text(" ", strip=True)) if type_el else None,
            )
            employment_type = ", ".join(emp_tokens) if emp_tokens else None
            posted_date = attrib_map.get("date posted")
            if not posted_date and date_el is not None:
                posted_date = clean_text(date_el.get("datetime") or date_el.get_text(" ", strip=True))
            snippet = clean_text(desc_el.get_text(" ", strip=True)) if desc_el else None
            ref_text = clean_text(ref_el.get_text(" ", strip=True)) if ref_el else None
            job_ref = (
                (_extract_ref_from_text(ref_text) or ref_text)
                if ref_text
                else _extract_ref_from_text(node.get_text(" ", strip=True))
            )

            card_extra_raw: dict[str, Any] = {}
            cls_paths = merge_classification_paths(
                self.source_site,
                (classification_native_id, classification_native_id, classification_label),
                (None, None, attrib_map.get("specialism") or attrib_map.get("discipline")),
                (
                    None,
                    None,
                    attrib_map.get("sub-specialism") or attrib_map.get("sub specialism"),
                ),
            )
            if cls_paths:
                card_extra_raw["source_classifications"] = cls_paths
            if emp_tokens:
                card_extra_raw["employment_types"] = emp_tokens

            cards.append(
                self.build_agency_card(
                    source_job_id=source_job_id,
                    source_url=source_url,
                    title=title,
                    location=location or "Hong Kong",
                    salary_range=salary_range,
                    employment_type=employment_type,
                    posted_date=posted_date,
                    description=snippet,
                    classification_native_id=classification_native_id,
                    classification_label=classification_label,
                    work_arrangement=_infer_work_arrangement(title, location, snippet),
                    job_ref=job_ref,
                    extra_raw=card_extra_raw or None,
                    has_full_detail=False,
                )
            )

        # 2. Fallback: JSON-LD JobPosting entries embedded in the listing page.
        if not cards:
            for posting in extract_json_ld_job_postings(soup):
                title = clean_text(posting.get("title"))
                if not title:
                    continue
                url = normalize_url(str(posting.get("url") or page_url), BASE_URL)
                raw_ident = posting.get("identifier")
                ident = (
                    clean_text(raw_ident.get("value"))
                    if isinstance(raw_ident, Mapping)
                    else clean_text(raw_ident)
                )
                source_job_id = (
                    ident
                    or _extract_rw_job_id(url)
                    or stable_slug_id(self.source_site, url, title)
                )
                if source_job_id in seen_ids:
                    continue
                seen_ids.add(source_job_id)

                emp_raw = posting.get("employmentType")
                jld_emp_tokens = extract_raw_employment_tokens(emp_raw)
                emp_type = ", ".join(jld_emp_tokens) if jld_emp_tokens else None
                jld_cls_paths = merge_classification_paths(
                    self.source_site,
                    (classification_native_id, classification_native_id, classification_label),
                    (None, None, clean_text(posting.get("occupationalCategory"))),
                )
                jld_extra_raw: dict[str, Any] = {}
                if jld_cls_paths:
                    jld_extra_raw["source_classifications"] = jld_cls_paths
                if jld_emp_tokens:
                    jld_extra_raw["employment_types"] = jld_emp_tokens

                cards.append(
                    self.build_agency_card(
                        source_job_id=source_job_id,
                        source_url=url,
                        title=title,
                        location=format_json_ld_location(posting.get("jobLocation")) or "Hong Kong",
                        salary_range=format_json_ld_salary(posting.get("baseSalary")),
                        employment_type=emp_type,
                        posted_date=clean_text(posting.get("datePosted")),
                        description=html_to_text(str(posting.get("description") or "")),
                        classification_native_id=classification_native_id,
                        classification_label=classification_label,
                        work_arrangement=(
                            "Remote"
                            if str(posting.get("jobLocationType") or "").upper() == "TELECOMMUTE"
                            else None
                        ),
                        job_ref=ident,
                        extra_raw=jld_extra_raw or None,
                        has_full_detail=False,
                    )
                )

        total_count = _extract_total_count(soup)
        active_page = _active_pagination_page(soup)
        has_more = _has_next_page(
            soup, active_page=active_page, page=page, total_count=total_count, card_count=len(cards)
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
        px_block = _detect_perimeterx_block(
            source_site=self.source_site,
            url=source_url,
            body=raw_html,
        )
        if px_block is not None:
            raise px_block

        soup = BeautifulSoup(raw_html, "html.parser")
        fallback_id = str(card.get("source_job_id") or "").strip()
        fallback_title = clean_text(card.get("title")) or ""

        jld_raw: dict[str, Any] = {}
        jld_detail: JobDetailData | None = None
        posting = select_detail_posting(
            soup, card=card, source_url=source_url,
            url_pattern=_JOB_ID_FROM_URL_RE,
        )
        if posting:
            jld_raw = dict(posting)
            jld_detail = parse_json_ld_to_detail(
                jld_raw,
                fallback_id=fallback_id or stable_slug_id(self.source_site, source_url),
                fallback_url=source_url,
                fallback_title=fallback_title,
            )

        h1 = soup.select_one("h1")
        title = (
            (jld_detail.title if jld_detail and jld_detail.title else None)
            or (clean_text(h1.get_text(" ", strip=True)) if h1 else None)
            or fallback_title
        )

        dom_description = extract_main_description(
            soup,
            selectors=(
                ".job-description",
                ".job-detail__description",
                ".rw-job-detail__body",
                "[class*='job-description']",
            ),
        )
        has_structured_detail = bool(jld_detail and jld_detail.description) or bool(dom_description)
        description = (
            (jld_detail.description if jld_detail else None)
            or dom_description
            or clean_text(card.get("description"))
        )
        self.validate_agency_detail_document(
            soup=soup,
            has_structured_detail=has_structured_detail,
            description=description,
        )

        # Extract key/value summary fields if present in dl/meta lists.
        summary_fields: dict[str, str] = {}
        for dl in soup.select("dl"):
            for dt, dd in zip(dl.find_all("dt"), dl.find_all("dd"), strict=False):
                k = clean_text(dt.get_text(" ", strip=True))
                v = clean_text(dd.get_text(" ", strip=True))
                if k and v:
                    summary_fields[k.rstrip(":").lower()] = v

        # Consultant details.
        consultant_node = soup.select_one(
            ".consultant-card__name, .consultant-name, .recruiter-name, [class*='consultant'] h3"
        )
        consultant_name = (
            (clean_text(consultant_node.get_text(" ", strip=True)) if consultant_node else None)
            or summary_fields.get("consultant")
            or summary_fields.get("consultant name")
            or clean_text(card.get("consultant_name"))
        )
        consultant_email: str | None = None
        mailto = soup.select_one('a[href^="mailto:"]')
        if mailto is not None:
            raw_mail = str(mailto.get("href") or "")
            candidate = clean_text(raw_mail.split(":", 1)[-1].split("?", 1)[0])
            if candidate:
                consultant_email = candidate
        if not consultant_email:
            email_match = _EMAIL_RE.search(raw_html)
            if email_match:
                consultant_email = email_match.group(0)
        if not consultant_email:
            consultant_email = clean_text(card.get("consultant_email"))

        ref_node = soup.select_one("[class*='reference'], [class*='job-ref']")
        raw_ident = jld_raw.get("identifier")
        jld_ident = (
            clean_text(raw_ident.get("value"))
            if isinstance(raw_ident, Mapping)
            else clean_text(raw_ident)
        )
        job_ref = (
            summary_fields.get("job reference")
            or summary_fields.get("reference")
            or (
                _extract_ref_from_text(ref_node.get_text(" ", strip=True))
                or clean_text(ref_node.get_text(" ", strip=True))
                if ref_node
                else None
            )
            or jld_ident
            or _extract_ref_from_text(soup.get_text(" ", strip=True))
            or clean_text(card.get("job_ref"))
        )

        location = (
            summary_fields.get("location")
            or (jld_detail.location if jld_detail else None)
            or clean_text(card.get("location"))
            or "Hong Kong"
        )
        salary_range = (
            summary_fields.get("salary")
            or (jld_detail.salary_range if jld_detail else None)
            or clean_text(card.get("salary_range"))
        )
        employment_type = (
            summary_fields.get("job type")
            or summary_fields.get("contract type")
            or (jld_detail.employment_type if jld_detail else None)
            or clean_text(card.get("employment_type"))
        )
        posted_date = (
            (jld_detail.posted_date if jld_detail else None)
            or clean_text(card.get("posted_date"))
        )

        # ADR-0012: Specialism / discipline maps to Source Classification, NEVER source_industry_label.
        discipline_label = (
            summary_fields.get("specialism")
            or summary_fields.get("discipline")
            or clean_text(jld_raw.get("industry"))
        )
        classification_id = clean_text(card.get("source_classification_id"))
        classification_label = (
            clean_text(card.get("source_classification_name"))
            or discipline_label
        )
        if not classification_id and discipline_label:
            classification_id = re.sub(r"[^a-z0-9]+", "_", discipline_label.lower()).strip("_")

        canonical_url = clean_text(jld_raw.get("url")) or source_url
        source_job_id = (
            fallback_id
            or jld_ident
            or _extract_rw_job_id(canonical_url)
            or stable_slug_id(self.source_site, canonical_url, title)
        )

        extra_raw: dict[str, Any] = {}
        if summary_fields:
            extra_raw["summary_fields"] = summary_fields
        if jld_raw.get("industry"):
            extra_raw["client_sector"] = clean_text(jld_raw.get("industry"))
        raw_occ = jld_raw.get("occupationalCategory")
        occ_cats = (
            raw_occ
            if isinstance(raw_occ, list)
            else ([raw_occ] if raw_occ else [])
        )
        cls_paths = merge_classification_paths(
            self.source_site,
            (classification_id, None, classification_label),
            (None, None, summary_fields.get("specialism")),
            (None, None, summary_fields.get("discipline")),
            (
                None,
                None,
                summary_fields.get("sub-specialism") or summary_fields.get("sub specialism"),
            ),
            *((None, None, clean_text(cat_val)) for cat_val in occ_cats),
        )
        if cls_paths:
            extra_raw["source_classifications"] = cls_paths
        emp_tokens = extract_raw_employment_tokens(
            summary_fields.get("job type"),
            summary_fields.get("contract type"),
            jld_raw.get("employmentType"),
            card.get("employment_types"),
            card.get("employment_type"),
        )
        if emp_tokens:
            extra_raw["employment_types"] = emp_tokens

        return self.build_agency_detail(
            source_job_id=source_job_id,
            source_url=canonical_url,
            title=title,
            description=description,
            location=location,
            salary_range=salary_range,
            employment_type=employment_type,
            posted_date=posted_date,
            classification_id=classification_id,
            classification_label=classification_label,
            work_arrangement=(
                (jld_detail.work_arrangement if jld_detail else None)
                or _infer_work_arrangement(title, location, description)
                or clean_text(card.get("work_arrangement"))
            ),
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
        wait_selector = "div.search-result, article.job-card, div.job-card, .search-results__item, [data-job-id]"
        url = self.build_listing_url(url_path, page)
        base_url = self.build_listing_url(url_path, 1)
        click = getattr(browser_runner, "click_pagination_item", None)
        can_continue = getattr(browser_runner, "can_continue_pagination", None)

        async def click_page():
            if not callable(click):
                return None
            return await click(
                base_url=base_url, item_selectors=(".searchResults-pagination-item",),
                target_page=page, wait_selector=wait_selector,
            )

        async def parse(html: str, final_url: str) -> ListingPageResult:
            return await run_worker_io(
                self.parse_listing_html,
                html,
                classification_native_id=native_id,
                classification_label=label,
                page=page,
                page_url=final_url or url,
            )

        clicked = None
        if page > 1 and click and can_continue and can_continue(base_url, page):
            clicked = await click_page()
        if clicked is None:
            html, final_url = await self._fetch_html_checked(
                client, url, browser_runner=browser_runner, wait_selector=wait_selector,
            )
            result = await parse(html, final_url)
            if click and result.observed_page is not None and result.observed_page < page:
                clicked = await click_page()
        if clicked is not None:
            result = await parse(clicked.html, clicked.final_url)
        result.require_page(self.source_site, page)
        return result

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
        html, final_url = await self._fetch_html_checked(
            client,
            source_url,
            browser_runner=browser_runner,
            wait_selector="h1, .job-description, .job-detail__description",
        )
        return await run_worker_io(
            self.parse_detail_html, html, card=card, source_url=final_url or source_url,
        )
