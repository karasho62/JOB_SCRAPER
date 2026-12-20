"""Links International Hong Kong recruitment agency connector (ADR-0012 + ADR-0017)."""

from __future__ import annotations

from collections.abc import Mapping
import math
import re
from typing import Any
from weakref import WeakKeyDictionary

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
    clean_text,
    detect_waf_or_block,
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

LINKS_BASE_URL = "https://jobs.linksinternational.com"
LINKS_HOME_URL = f"{LINKS_BASE_URL}/"
LINKS_SEARCH_AJAX_URL = f"{LINKS_BASE_URL}/ajax/search-jobs"
LINKS_PAGE_SIZE = 10

# Verified live functional expertise options (`<select name="functional_expertises">`)
LINKS_HK_EXPERTISES: tuple[tuple[str, str], ...] = (
    ("3155", "Human Resources"),
    ("3145", "Finance and Accountancy"),
    ("3131", "Corporate Finance and Banking"),
    ("3161", "IT and Technology"),
    ("3195", "Sales"),
    ("3171", "Marketing"),
    ("3117", "Administration"),
    ("3127", "Compliance and Risk"),
    ("3102", "Legal"),
    ("3177", "Operations"),
    ("3180", "Supply Chain and Procurement"),
    ("3097", "Engineering"),
    ("3182", "Project and Program Management"),
    ("3133", "Customer Service"),
    ("3134", "Design"),
    ("3150", "General Management"),
    ("3111", "Logistics"),
    ("3197", "Manufacturing"),
    ("3112", "Merchandising/Sourcing"),
    ("3200", "Pharmaceuticals"),
    ("3201", "Medical Devices"),
)

_EXPERTISE_BY_ID: dict[str, str] = dict(LINKS_HK_EXPERTISES)
_EXPERTISE_BY_LABEL: dict[str, str] = {
    label.lower(): exp_id for exp_id, label in LINKS_HK_EXPERTISES
}
_JOB_URL_ID_RE = re.compile(r"/job/(\d+)(?:/|$)")


def _slugify_title(title: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")
    return slug or "job"


def _normalize_enum_label(value: Any) -> str | None:
    cleaned = clean_text(value)
    if not cleaned:
        return None
    mapping = {
        "PERMANENT": "Permanent",
        "CONTRACT": "Contract",
        "TEMPORARY": "Temporary",
        "TEMP_TO_PERM": "Temp-To-Perm",
        "FULL_TIME": "Full-time",
        "PART_TIME": "Part-time",
    }
    return mapping.get(cleaned.upper(), cleaned.replace("_", " ").title())


def _format_links_employment_type(item: Mapping[str, Any]) -> str | None:
    parts: list[str] = []
    for key in ("job_type", "employment_type"):
        val = _normalize_enum_label(item.get(key))
        if val and val.lower() not in {p.lower() for p in parts}:
            parts.append(val)
    return ", ".join(parts) if parts else None


def _parse_positive_float(value: Any) -> float:
    if value in (None, "") or isinstance(value, bool):
        return 0.0
    try:
        parsed = float(str(value).replace(",", "").strip())
    except ValueError:
        return 0.0
    return parsed if math.isfinite(parsed) and parsed > 0 else 0.0


def _format_links_salary(item: Mapping[str, Any]) -> str | None:
    sal_from = _parse_positive_float(item.get("salary_from"))
    sal_to = _parse_positive_float(item.get("salary_to"))
    pay_rate = _parse_positive_float(item.get("pay_rate"))
    if sal_from <= 0 and sal_to <= 0 and pay_rate <= 0:
        return None

    fmt_from = clean_text(item.get("formatted_salary_from"))
    fmt_to = clean_text(item.get("formatted_salary_to"))
    fmt_rate = clean_text(item.get("formatted_pay_rate"))
    sal_type = (clean_text(item.get("salary_type")) or "").upper()
    period_map = {"ANNUAL": "per annum", "MONTHLY": "per month"}
    suffix = f" {period_map[sal_type]}" if sal_type in period_map else ""

    if sal_from > 0 and sal_to > 0 and sal_from > sal_to:
        return None
    if sal_from > 0 and sal_to > 0:
        left = fmt_from or f"{int(sal_from):,}"
        right = fmt_to or f"{int(sal_to):,}"
        return clean_text(f"{left} - {right}{suffix}")
    if sal_from > 0:
        return clean_text(f"{fmt_from or f'{int(sal_from):,}'}+{suffix}")
    if sal_to > 0:
        return clean_text(f"Up to {fmt_to or f'{int(sal_to):,}'}{suffix}")
    if pay_rate > 0:
        return clean_text(f"{fmt_rate or f'{int(pay_rate):,}'}{suffix}")
    return None


def _extract_location_from_item(item: Mapping[str, Any]) -> str:
    loc = item.get("location")
    if isinstance(loc, Mapping):
        return (
            clean_text(loc.get("location_name"))
            or clean_text(loc.get("city"))
            or clean_text(loc.get("address"))
            or clean_text(loc.get("country"))
            or "Hong Kong"
        )
    return clean_text(loc) or "Hong Kong"


def _extract_csrf_token(raw_html: str) -> str | None:
    soup = BeautifulSoup(raw_html, "html.parser")
    meta = soup.find("meta", attrs={"name": re.compile(r"^csrf-token$", re.I)})
    if meta is not None and meta.get("content"):
        return str(meta["content"]).strip()
    inp = soup.find("input", attrs={"name": "_token"})
    if inp is not None and inp.get("value"):
        return str(inp["value"]).strip()
    return None


def _extract_urls_from_ajax_html(snippet: str) -> dict[str, str]:
    urls_by_id: dict[str, str] = {}
    if not snippet:
        return urls_by_id
    soup = BeautifulSoup(snippet, "html.parser")
    for a in soup.select("article.job .job__title a[href], a[href*='/job/']"):
        href = str(a.get("href") or "").strip()
        m = _JOB_URL_ID_RE.search(href)
        if m:
            urls_by_id[m.group(1)] = normalize_url(href, LINKS_BASE_URL)
    return urls_by_id


class LinksInternationalConnector(RecruitmentAgencyConnector):
    """CSRF-session AJAX JSON + HTML detail connector for Links International."""

    source_site = "links_international"
    canonical_agency_name = "Links International"

    def __init__(self) -> None:
        self._csrf_tokens: WeakKeyDictionary[httpx.AsyncClient, str] = WeakKeyDictionary()

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=expertise_id,
                label=label,
                query_kind="links_expertise",
                url_path="/",
                country_code="HK",
            )
            for expertise_id, label in LINKS_HK_EXPERTISES
        )

    def _resolve_target(self, target: Mapping[str, Any]) -> tuple[str, str]:
        native_id = str(target.get("native_id") or "all").strip()
        if native_id.startswith(f"{self.source_site}:"):
            native_id = native_id.split(":", 1)[1]
        label = (
            clean_text(target.get("classification_name"))
            or _EXPERTISE_BY_ID.get(native_id)
            or ("All Jobs" if native_id == "all" else native_id)
        )
        return native_id, label

    async def _ensure_csrf_token(self, client: httpx.AsyncClient) -> str:
        cached = self._csrf_tokens.get(client)
        if cached:
            return cached
        home_html, _ = await self.get_html(client, LINKS_HOME_URL)
        token = await run_worker_io(_extract_csrf_token, home_html) or ""
        if token:
            self._csrf_tokens[client] = token
        return token

    def parse_listing_response(
        self,
        data: Mapping[str, Any],
        *,
        page: int,
        target_native_id: str,
        target_label: str,
    ) -> ListingPageResult:
        html_snippet = str(data.get("html") or "")
        urls_by_id = _extract_urls_from_ajax_html(html_snippet)
        raw_items = data.get("items")
        if not isinstance(raw_items, list) and not html_snippet:
            raise ValueError("Links search returned neither items nor rendered listings")
        items = raw_items if isinstance(raw_items, list) else []

        cards: list[ListingCard] = []
        seen_ids: set[str] = set()
        cls_native_id = target_native_id if target_native_id != "all" else None
        cls_label = target_label if target_native_id != "all" else None

        for item in items:
            if not isinstance(item, Mapping):
                continue
            title = clean_text(item.get("job_title") or item.get("title"))
            if not title:
                continue
            raw_id = item.get("id")
            source_job_id = (
                str(raw_id).strip()
                if raw_id not in (None, "")
                else stable_slug_id(self.source_site, title)
            )
            if source_job_id in seen_ids:
                continue
            seen_ids.add(source_job_id)

            source_url = (
                urls_by_id.get(source_job_id)
                or f"{LINKS_BASE_URL}/job/{source_job_id}/{_slugify_title(title)}"
            )
            description = html_to_text(str(item.get("public_description") or ""))

            cards.append(
                self.build_agency_card(
                    source_job_id=source_job_id,
                    source_url=source_url,
                    title=title,
                    location=_extract_location_from_item(item),
                    salary_range=_format_links_salary(item),
                    employment_type=_format_links_employment_type(item),
                    posted_date=clean_text(item.get("published_date")),
                    description=description,
                    classification_native_id=cls_native_id,
                    classification_label=cls_label,
                    job_ref=source_job_id,
                    has_full_detail=False,
                )
            )

        # Fallback: parse rendered HTML cards if `items` was omitted
        if not cards and html_snippet:
            soup = BeautifulSoup(html_snippet, "html.parser")
            for article in soup.select("article.job"):
                link = article.select_one(".job__title a[href]")
                if link is None:
                    continue
                href = str(link.get("href") or "").strip()
                title = clean_text(link.get_text(" "))
                if not title:
                    continue
                m = _JOB_URL_ID_RE.search(href)
                source_job_id = m.group(1) if m else stable_slug_id(self.source_site, href, title)
                if source_job_id in seen_ids:
                    continue
                seen_ids.add(source_job_id)
                loc_el = article.select_one(".job__location")
                type_parts = [
                    clean_text(el.get_text(" "))
                    for el in article.select(".job__type, .job__employment-type")
                ]
                emp_type = ", ".join(p for p in type_parts if p) or None
                summary_el = article.select_one(".job__summary")
                cards.append(
                    self.build_agency_card(
                        source_job_id=source_job_id,
                        source_url=normalize_url(href, LINKS_BASE_URL),
                        title=title,
                        location=clean_text(loc_el.get_text(" ")) if loc_el else "Hong Kong",
                        employment_type=emp_type,
                        description=html_to_text(str(summary_el)) if summary_el else None,
                        classification_native_id=cls_native_id,
                        classification_label=cls_label,
                        job_ref=source_job_id,
                        has_full_detail=False,
                    )
                )

        raw_total = data.get("total")
        total_count = (
            int(raw_total)
            if (isinstance(raw_total, (int, float)) and not isinstance(raw_total, bool)
                and math.isfinite(float(raw_total)) and raw_total >= 0)
            else None
        )
        raw_more = data.get("more")
        returned_page = data.get("current_page", data.get("page"))
        if returned_page is not None and (
            not str(returned_page).isdigit() or int(returned_page) != page
        ):
            raise ValueError("Links returned a different page")
        if not cards:
            if (items or raw_more is True
                    or (total_count is not None and (page - 1) * LINKS_PAGE_SIZE < total_count)):
                raise ValueError("Links returned an empty intermediate page")
            has_more = False
        elif isinstance(raw_more, bool):
            if total_count is not None and raw_more != (page * LINKS_PAGE_SIZE < total_count):
                raise ValueError("Links next-page flag contradicts the reported total")
            has_more = raw_more
        elif total_count is not None:
            has_more = (page * LINKS_PAGE_SIZE) < total_count
        else:
            has_more = False

        return ListingPageResult(
            cards=cards,
            has_more=has_more,
            next_page=(page + 1) if has_more else None,
            total_count=total_count,
            observed_page=page if returned_page is not None else None,
        )

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        del browser_runner
        native_id, label = self._resolve_target(target)
        page_num = max(1, int(page))
        token = await self._ensure_csrf_token(client)

        form_data: dict[str, str] = {
            "_token": token,
            "location": "Hong Kong",
            "page": str(page_num),
        }
        if native_id and native_id != "all":
            form_data["functional_expertises"] = native_id

        headers = {
            **DEFAULT_HTTP_HEADERS,
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "X-Requested-With": "XMLHttpRequest",
            "Referer": LINKS_HOME_URL,
        }
        if token:
            headers["X-CSRF-TOKEN"] = token

        response = await client.post(
            LINKS_SEARCH_AJAX_URL,
            data=form_data,
            headers=headers,
            follow_redirects=True,
        )
        blocked = detect_waf_or_block(
            source_site=self.source_site,
            status_code=response.status_code,
            url=str(response.url),
            body=response.text,
            headers=response.headers,
        )
        if blocked is not None:
            raise blocked
        response.raise_for_status()
        data = await run_worker_io(response.json)
        if not isinstance(data, Mapping):
            raise ValueError("Links returned an invalid search response")
        return await run_worker_io(
            self.parse_listing_response,
            data,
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
            soup, card=card, source_url=resolved_url, url_pattern=_JOB_URL_ID_RE,
        )
        ld = posting or {}

        meta_table: dict[str, str] = {}
        consultant_email: str | None = None
        primary_table = (
            soup.select_one("article.job .job__meta table")
            or soup.select_one("#job-detail .job__meta table")
            or soup.select_one(".job__meta table")
            or soup.select_one("#job-detail table")
        )
        rows = primary_table.select("tr") if primary_table is not None else []
        for row in rows:
            th = row.find("th")
            td = row.find("td")
            if th is None or td is None:
                continue
            th_id = str(th.get("id") or "").strip().lower()
            label = (clean_text(th.get_text(" ")) or "").rstrip(":").lower()
            val = clean_text(td.get_text(" "))
            if val:
                if th_id:
                    meta_table.setdefault(th_id, val)
                if label:
                    meta_table.setdefault(label, val)
            if not consultant_email:
                mail_a = td.select_one("a[href^='mailto:']")
                if mail_a is not None:
                    raw_mail = str(mail_a.get("href") or "")[7:].split("?", 1)[0].strip()
                    if "@" in raw_mail:
                        consultant_email = raw_mail

        title = (
            meta_table.get("title")
            or meta_table.get("job title")
            or clean_text(ld.get("title"))
            or fallback_title
        )

        desc_node = soup.select_one(".job__description")
        if desc_node is not None:
            # Drop the heading "Job Description" from inside the description container
            desc_copy = BeautifulSoup(str(desc_node), "html.parser")
            heading = desc_copy.select_one("h3")
            if heading and (clean_text(heading.get_text(" ")) or "").lower() == "job description":
                heading.decompose()
            description = html_to_text(str(desc_copy))
        else:
            description = None
        dom_desc = (
            description
            or html_to_text(str(ld.get("description") or ""))
            or extract_main_description(soup)
        )
        description = dom_desc or clean_text(card.get("description"))
        validate_detail_html_and_description(
            source_site=self.source_site,
            soup=soup,
            has_structured_detail=bool(dom_desc),
            description=description,
        )

        emp_parts: list[str] = []
        for k in ("job_type", "job type", "employment_type", "emp type"):
            v = meta_table.get(k)
            if v and v.lower() not in {p.lower() for p in emp_parts}:
                emp_parts.append(v)
        ld_emp = format_employment_type_value(ld.get("employmentType"))
        employment_type = (
            ", ".join(emp_parts)
            if emp_parts
            else ld_emp
            or clean_text(card.get("employment_type"))
        )
        emp_tokens = extract_raw_employment_tokens(
            emp_parts,
            ld.get("employmentType"),
            card.get("employment_type"),
        )

        raw_salary = meta_table.get("salary")
        salary_range = (
            raw_salary
            if raw_salary and raw_salary.lower() not in {"negotiable", "0", "0.0", "0.00"}
            else None
        ) or (format_json_ld_salary(ld.get("baseSalary")) if ld else None) or clean_text(
            card.get("salary_range")
        )

        location = (
            meta_table.get("location")
            or (format_json_ld_location(ld.get("jobLocation")) if ld else None)
            or clean_text(card.get("location"))
        )
        posted_date = (
            meta_table.get("published_date")
            or meta_table.get("job published")
            or clean_text(ld.get("datePosted"))
            or clean_text(card.get("posted_date"))
        )
        job_ref = (
            meta_table.get("id")
            or meta_table.get("job id")
            or clean_text(card.get("job_ref"))
            or fallback_id
        )
        consultant_name = (
            meta_table.get("contact_name")
            or meta_table.get("contact name")
            or clean_text(card.get("consultant_name"))
        )
        consultant_email = (
            consultant_email
            or meta_table.get("contact_email")
            or meta_table.get("contact email")
            or clean_text(card.get("consultant_email"))
        )
        consultant_phone = meta_table.get("phone_number") or meta_table.get("phone number")

        detail_expertise = meta_table.get("expertise") or meta_table.get("functional expertise")
        cls_label = (
            clean_text(card.get("source_classification_name"))
            or clean_text(card.get("agency_sector"))
            or detail_expertise
        )
        cls_id = clean_text(card.get("source_classification_id")) or (
            _EXPERTISE_BY_LABEL.get(detail_expertise.lower())
            if detail_expertise
            else None
        )
        detail_exp_id = _EXPERTISE_BY_LABEL.get(detail_expertise.lower()) if detail_expertise else None
        cls_paths = merge_classification_paths(
            self.source_site,
            (
                clean_text(card.get("source_classification_id")),
                None,
                clean_text(card.get("source_classification_name")) or clean_text(card.get("agency_sector")),
            ),
            (detail_exp_id, detail_exp_id, detail_expertise),
        )
        extra_raw: dict[str, Any] = {
            "consultant_phone": consultant_phone,
            "salary_type": meta_table.get("salary type"),
        }
        if cls_paths:
            extra_raw["source_classifications"] = cls_paths
        if emp_tokens:
            extra_raw["employment_types"] = emp_tokens

        return self.build_agency_detail(
            source_job_id=fallback_id or job_ref or stable_slug_id(self.source_site, resolved_url, title),
            source_url=clean_text(ld.get("url")) or resolved_url,
            title=title,
            description=description,
            location=location,
            salary_range=salary_range,
            employment_type=employment_type,
            posted_date=posted_date,
            classification_id=cls_id,
            classification_label=cls_label,
            work_arrangement=clean_text(card.get("work_arrangement")),
            job_ref=job_ref,
            consultant_name=consultant_name,
            consultant_email=consultant_email,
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
            raise ValueError("LinksInternationalConnector requires source_url to fetch detail")
        raw_html, final_url = await self.get_html(
            client,
            url,
            browser_runner=browser_runner,
        )
        return await run_worker_io(
            self.parse_detail_html, raw_html, card=card, source_url=final_url or url
        )
