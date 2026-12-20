"""Morgan Philips Hong Kong recruitment agency connector (ADR-0012 + ADR-0017).

Morgan Philips Group is the official successor to Hudson Hong Kong.
Live HK job listings are hosted on https://jobs2.morganphilips.com/en-hk/.
"""

from __future__ import annotations

from collections.abc import Mapping
import html as html_lib
import json
import logging
import re
from typing import Any
from urllib.parse import parse_qs, urlsplit

from bs4 import BeautifulSoup
import httpx

from app.sources.connectors.agency_base import RecruitmentAgencyConnector
from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    clean_text,
    extract_active_pagination_page,
    extract_main_description,
    format_json_ld_location,
    format_json_ld_salary,
    html_to_text,
    normalize_url,
    stable_slug_id,
)
from app.sources.connectors.agencies._detail_guards import (
    extract_raw_employment_tokens,
    format_employment_type_value,
    merge_classification_paths,
    validate_detail_html_and_description,
)
from app.sources.connectors.detail_identity import select_detail_posting

MORGAN_PHILIPS_JOBS_BASE_URL = "https://jobs2.morganphilips.com"
MORGAN_PHILIPS_HK_LISTING_URL = f"{MORGAN_PHILIPS_JOBS_BASE_URL}/en-hk/"

# Verified live Function filters (`?jf=<slug>`) from https://jobs2.morganphilips.com/en-hk/
MORGAN_PHILIPS_HK_FUNCTIONS: tuple[tuple[str, str], ...] = (
    ("accounting-finance-8798", "Accounting & Finance"),
    ("banking-financial-services-8797", "Banking & Financial Services"),
    ("consulting-24480", "Consulting"),
    ("general-management-8807", "General Management"),
    ("healthcare-life-sciences-8810", "Healthcare & Life Sciences"),
    ("human-resources-8808", "Human Resources"),
    ("it-8801", "IT"),
    ("legal-8799", "Legal"),
    ("manufacturing-8804", "Manufacturing"),
    ("office-support-8809", "Office Support"),
    ("property-construction-8803", "Property & Construction"),
    ("public-services-8811", "Public Services"),
    ("sales-marketing-8800", "Sales & Marketing"),
    ("supply-chain-procurement-8806", "Supply Chain & Procurement"),
    ("technical-operations-engineering-8805", "Technical, Operations & Engineering"),
)

_FUNCTION_BY_SLUG: dict[str, str] = dict(MORGAN_PHILIPS_HK_FUNCTIONS)
logger = logging.getLogger(__name__)
_JOB_ID_RE = re.compile(r"-(\d{4,})/?$")
_POSTED_RE = re.compile(r"Posted\s+on\s*:\s*(\d{2})/(\d{2})/(\d{4})", re.I)
_REF_RE = re.compile(r"Reference\s*:\s*([A-Za-z0-9_-]+)", re.I)
_TOTAL_HEADING_RE = re.compile(r"^\s*(\d+)\b.*\bjobs?\b", re.I)
_TOTAL_JOBS_RE = re.compile(r"\b(\d+)\s+(?:[A-Za-z&/,\s]{0,40}\s+)?jobs?\s+in\b", re.I)


def _extract_morgan_philips_job_id(href: str, title: str) -> str:
    match = _JOB_ID_RE.search(href)
    if match:
        return match.group(1)
    return stable_slug_id("morgan_philips", href, title)


def _parse_dmy_posted_date(text: str | None) -> str | None:
    cleaned = clean_text(text)
    if not cleaned:
        return None
    match = _POSTED_RE.search(cleaned)
    if match:
        day, month, year = match.groups()
        return f"{year}-{month}-{day}"
    return cleaned


def _unescape_html_to_text(raw_value: str | None) -> str | None:
    """Decode Morgan Philips's HTML-entity-encoded JSON-LD descriptions safely."""
    if not raw_value:
        return None
    unescaped = html_lib.unescape(str(raw_value))
    # Some payloads double-encode entities (&amp;nbsp;, &lt;p&gt;)
    if "&lt;" in unescaped or "&gt;" in unescaped:
        unescaped = html_lib.unescape(unescaped)
    return html_to_text(unescaped)


def _extract_json_ld_person(raw_html: str) -> dict[str, Any]:
    if not raw_html or "ld+json" not in raw_html.lower():
        return {}
    soup = BeautifulSoup(raw_html, "html.parser")
    for script in soup.find_all("script", attrs={"type": re.compile(r"ld\+json", re.I)}):
        text = (script.string or script.get_text() or "").strip()
        if not text or '"Person"' not in text:
            continue
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict) and str(parsed.get("@type") or "").lower() == "person":
            return parsed
    return {}


class MorganPhilipsHKConnector(RecruitmentAgencyConnector):
    """SSR HTML + JSON-LD connector for Morgan Philips HK (jobs2.morganphilips.com/en-hk)."""

    source_site = "morgan_philips"
    canonical_agency_name = "Morgan Philips"

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=slug,
                label=label,
                query_kind="morgan_philips_function",
                url_path=f"/en-hk/?jf={slug}",
                country_code="HK",
            )
            for slug, label in MORGAN_PHILIPS_HK_FUNCTIONS
        )

    def _resolve_target(self, target: Mapping[str, Any]) -> tuple[str, str]:
        native_id = str(target.get("native_id") or "all").strip()
        if native_id.startswith(f"{self.source_site}:"):
            native_id = native_id.split(":", 1)[1]
        label = (
            clean_text(target.get("classification_name"))
            or _FUNCTION_BY_SLUG.get(native_id)
            or ("All Jobs" if native_id == "all" else native_id)
        )
        return native_id, label

    def parse_listing_html(
        self,
        raw_html: str,
        *,
        page: int,
        target_native_id: str,
        target_label: str,
    ) -> ListingPageResult:
        soup = BeautifulSoup(raw_html, "html.parser")
        wrappers = soup.select("div.joblistWrapper")
        cards: list[ListingCard] = []
        seen_ids: set[str] = set()

        for wrapper in wrappers:
            link = wrapper.select_one("h2 a[href]") or wrapper.select_one(
                "a.btn-apply[href]"
            )
            if link is None:
                continue
            href = str(link.get("href") or "").strip()
            if not href:
                continue
            title = clean_text(link.get_text(" "))
            if not title:
                continue

            source_job_id = _extract_morgan_philips_job_id(href, title)
            if source_job_id in seen_ids:
                continue
            seen_ids.add(source_job_id)

            source_url = normalize_url(href, MORGAN_PHILIPS_JOBS_BASE_URL)
            loc_el = wrapper.select_one(".search-location")
            role_el = wrapper.select_one(".search-role")
            salary_range: str | None = None
            for sal_el in wrapper.select(".search-salary"):
                candidate = clean_text(sal_el.get_text(" "))
                if candidate:
                    salary_range = candidate
                    break

            posted_date: str | None = None
            for meta_el in wrapper.select(".regular-grey-data"):
                txt = clean_text(meta_el.get_text(" "))
                if txt and "posted" in txt.lower():
                    posted_date = _parse_dmy_posted_date(txt)
                    break

            desc_el = wrapper.select_one(".jobDescription p")
            cls_native_id = target_native_id if target_native_id != "all" else None
            cls_label = target_label if target_native_id != "all" else None

            cards.append(
                self.build_agency_card(
                    source_job_id=source_job_id,
                    source_url=source_url,
                    title=title,
                    location=clean_text(loc_el.get_text(" ")) if loc_el else "Hong Kong",
                    salary_range=salary_range,
                    employment_type=clean_text(role_el.get_text(" ")) if role_el else None,
                    posted_date=posted_date,
                    description=clean_text(desc_el.get_text(" ")) if desc_el else None,
                    classification_native_id=cls_native_id,
                    classification_label=cls_label,
                    has_full_detail=False,
                )
            )

        total_count: int | None = None
        for heading in soup.select(".orderBy h1, h1"):
            heading_text = clean_text(heading.get_text(" ")) or ""
            m_head = _TOTAL_HEADING_RE.search(heading_text)
            if m_head:
                total_count = int(m_head.group(1))
                break
        if total_count is None:
            for node in soup.find_all(["h1", "h2", "p", "span"]):
                node_text = clean_text(node.get_text(" ")) or ""
                if len(node_text) <= 120:
                    total_match = _TOTAL_JOBS_RE.search(node_text)
                    if total_match:
                        total_count = int(total_match.group(1))
                        break

        has_more = False
        active_page = extract_active_pagination_page(soup)
        if cards and active_page in {None, page}:
            next_page_str = str(page + 1)
            for a in soup.select(".pagination a[href], a[href*='page=']"):
                href_val = str(a.get("href") or "")
                qs = parse_qs(urlsplit(href_val).query)
                if next_page_str in qs.get("page", []):
                    has_more = True
                    break

        return ListingPageResult(
            cards=cards,
            has_more=has_more,
            next_page=(page + 1) if has_more else None,
            observed_page=active_page,
            total_count=total_count,
        )

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        native_id, label = self._resolve_target(target)
        page_num = max(1, int(page))
        params: dict[str, str] = {}
        if native_id and native_id != "all":
            params["jf"] = native_id
        if page_num > 1:
            params["page"] = str(page_num)

        try:
            raw_html, _ = await self.get_html(
                client,
                MORGAN_PHILIPS_HK_LISTING_URL,
                params=params or None,
                browser_runner=browser_runner,
            )
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code if exc.response is not None else None
            if status_code in {404, 410} and "jf" in params:
                logger.warning(
                    "Skipping retired Morgan Philips function filter jf=%s status=%s",
                    params["jf"],
                    status_code,
                )
                return ListingPageResult(
                    cards=[],
                    has_more=False,
                    next_page=None,
                    unavailable_status=status_code,
                )
            raise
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
        person_ld = _extract_json_ld_person(raw_html)

        h1 = soup.select_one("h1")
        title = (
            clean_text(ld.get("title"))
            or (clean_text(h1.get_text(" ")) if h1 else None)
            or fallback_title
        )

        ld_desc = _unescape_html_to_text(str(ld.get("description") or ""))
        dom_desc = ld_desc or extract_main_description(
            soup,
            selectors=(".job-description", ".jobDescription", ".offer-description"),
        )
        description = dom_desc or clean_text(card.get("description"))
        validate_detail_html_and_description(
            source_site=self.source_site,
            soup=soup,
            has_structured_detail=bool(dom_desc),
            description=description,
        )

        ref_node = soup.select_one(".job-ad-reference")
        job_ref: str | None = None
        if ref_node is not None:
            ref_match = _REF_RE.search(ref_node.get_text(" "))
            job_ref = ref_match.group(1) if ref_match else clean_text(ref_node.get_text(" "))
        if not job_ref:
            raw_ident = ld.get("identifier")
            if isinstance(raw_ident, Mapping):
                job_ref = clean_text(raw_ident.get("value"))
            else:
                job_ref = clean_text(raw_ident)
        if not job_ref:
            page_ref = _REF_RE.search(soup.get_text(" "))
            if page_ref:
                job_ref = page_ref.group(1)

        consultant_name = clean_text(person_ld.get("name"))
        consultant_email = clean_text(person_ld.get("email"))
        consultant_phone = clean_text(person_ld.get("telephone"))
        contact_panel = soup.select_one(".contact-panel")
        if contact_panel is not None:
            if not consultant_name:
                for line in contact_panel.get_text("\n").splitlines():
                    cleaned_line = clean_text(line)
                    if cleaned_line and cleaned_line.lower() not in {
                        "contact",
                        "morgan philips specialist recruitment",
                    }:
                        consultant_name = cleaned_line
                        break
            if not consultant_email:
                mail_link = contact_panel.select_one("a[href^='mailto:']")
                if mail_link is not None:
                    raw_mail = str(mail_link.get("href") or "")[7:].split("?", 1)[0].strip()
                    if "@" in raw_mail:
                        consultant_email = raw_mail

        ld_location = format_json_ld_location(ld.get("jobLocation")) if ld else None
        ld_salary = format_json_ld_salary(ld.get("baseSalary")) if ld else None
        emp_type = ld.get("employmentType")
        ld_emp = format_employment_type_value(emp_type)
        emp_tokens = extract_raw_employment_tokens(
            emp_type,
            card.get("employment_type"),
        )

        cls_id = clean_text(card.get("source_classification_id"))
        occ_cat = ld.get("occupationalCategory")
        occ_labels = occ_cat if isinstance(occ_cat, list) else ([occ_cat] if occ_cat else [])
        cls_label = (
            clean_text(card.get("source_classification_name"))
            or clean_text(card.get("agency_sector"))
            or (clean_text(occ_labels[0]) if occ_labels else None)
        )
        cls_paths = merge_classification_paths(
            self.source_site,
            (
                cls_id,
                None,
                clean_text(card.get("source_classification_name")) or clean_text(card.get("agency_sector")),
            ),
            *((None, None, clean_text(cat_val)) for cat_val in occ_labels),
        )
        extra_raw: dict[str, Any] = {
            "consultant_phone": consultant_phone,
            "legacy_brand": "Hudson HK",
        }
        if cls_paths:
            extra_raw["source_classifications"] = cls_paths
        if emp_tokens:
            extra_raw["employment_types"] = emp_tokens

        return self.build_agency_detail(
            source_job_id=fallback_id or _extract_morgan_philips_job_id(resolved_url, title),
            source_url=clean_text(ld.get("url")) or resolved_url,
            title=title,
            description=description,
            location=ld_location or clean_text(card.get("location")),
            salary_range=ld_salary or clean_text(card.get("salary_range")),
            employment_type=ld_emp or clean_text(card.get("employment_type")),
            posted_date=clean_text(ld.get("datePosted"))
            or clean_text(card.get("posted_date")),
            classification_id=cls_id,
            classification_label=cls_label,
            work_arrangement=clean_text(card.get("work_arrangement")),
            job_ref=job_ref or clean_text(card.get("job_ref")),
            consultant_name=consultant_name or clean_text(card.get("consultant_name")),
            consultant_email=consultant_email or clean_text(card.get("consultant_email")),
            extra_raw=extra_raw,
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
            raise ValueError("MorganPhilipsHKConnector requires source_url to fetch detail")
        raw_html, final_url = await self.get_html(
            client,
            url,
            browser_runner=browser_runner,
        )
        return await run_worker_io(
            self.parse_detail_html, raw_html, card=card, source_url=final_url or url
        )
