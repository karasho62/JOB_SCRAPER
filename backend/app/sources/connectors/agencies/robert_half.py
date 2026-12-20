"""Robert Half Hong Kong recruitment agency connector (ADR-0012 + ADR-0017)."""

from __future__ import annotations

from collections.abc import Mapping
import html as html_lib
import json
import math
import re
from typing import Any, TYPE_CHECKING
from urllib.parse import parse_qs, urlsplit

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
    extract_main_description,
    html_to_text,
    normalize_url,
    parse_json_ld_to_detail,
    stable_slug_id,
)
from app.sources.connectors.detail_identity import select_detail_posting

if TYPE_CHECKING:
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

BASE_URL = "https://www.roberthalf.com"
LISTING_URL = "https://www.roberthalf.com/hk/en/jobs"
PAGE_SIZE_HINT = 25

_JOB_ID_FROM_URL_RE = re.compile(r"/([0-9]+-[0-9]+-[a-z]{2,6})/?(?:[?#].*)?$", re.IGNORECASE)
_AEM_JOB_DETAILS_RE = re.compile(
    r"aemSettings\.rh_job_search\.jobDetails\s*=\s*JSON\.parse\('((?:\\.|[^'\\])*)'\)",
    re.DOTALL,
)
_JS_ESCAPE_RE = re.compile(r"\\(x[0-9a-fA-F]{2}|u[0-9a-fA-F]{4}|['\\/])")

ROBERT_HALF_CATEGORIES: tuple[tuple[str, str, str], ...] = (
    ("RHFA", "Finance & Accounting", "RHFA"),
    ("RHFSG", "Financial Services", "RHFSG"),
    ("RHT", "Technology", "RHT"),
    ("RHHR", "Human Resources & Administration", "RHHR"),
)

_LOB_LABEL_BY_CODE: dict[str, str] = {
    code: label for code, label, _ in ROBERT_HALF_CATEGORIES
}

_EMP_TYPE_MAP: dict[str, str] = {
    "contracting": "Contract",
    "contract": "Contract",
    "contractor": "Contract",
    "perm": "Permanent",
    "permanent": "Permanent",
    "temp": "Temporary",
    "temporary": "Temporary",
    "full_time": "Full-time",
    "full-time": "Full-time",
    "part_time": "Part-time",
    "part-time": "Part-time",
    "intern": "Internship",
    "internship": "Internship",
    "freelance": "Freelance",
}


def _decode_js_single_quoted_json(raw_js_string: str) -> str:
    def _replace(match: re.Match[str]) -> str:
        token = match.group(1)
        if token.startswith("x"):
            return chr(int(token[1:], 16))
        if token.startswith("u"):
            return chr(int(token[1:], 16))
        if token == "\\":
            return "\\"
        if token == "'":
            return "'"
        if token == "/":
            return "/"
        return match.group(0)

    return _JS_ESCAPE_RE.sub(_replace, raw_js_string)


def _extract_aem_job_details(raw_html: str) -> dict[str, Any] | None:
    if not raw_html or "jobDetails" not in raw_html:
        return None
    match = _AEM_JOB_DETAILS_RE.search(raw_html)
    if not match:
        return None
    decoded = _decode_js_single_quoted_json(match.group(1))
    try:
        parsed = json.loads(decoded)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, Mapping):
        return None
    response = parsed.get("jobDetailsResponse")
    if isinstance(response, Mapping):
        data = response.get("data")
        if isinstance(data, Mapping):
            jobs = data.get("jobs")
            if isinstance(jobs, list) and jobs and isinstance(jobs[0], Mapping):
                return dict(jobs[0])
    return None


def _normalize_rh_location(*parts: str | None) -> str:
    cleaned_parts: list[str] = []
    seen_lower: set[str] = set()
    for part in parts:
        text = clean_text(part)
        if not text:
            continue
        for piece in text.split(","):
            seg = clean_text(piece)
            if not seg:
                continue
            low = seg.lower()
            if low not in seen_lower:
                seen_lower.add(low)
                cleaned_parts.append(seg)
    return ", ".join(cleaned_parts) if cleaned_parts else "Hong Kong"


def _normalize_work_arrangement(raw: str | None) -> str | None:
    text = clean_text(raw)
    if not text:
        return None
    low = text.lower()
    if "hybrid" in low:
        return "Hybrid"
    if "remote" in low:
        return "Remote"
    if "on-site" in low or "onsite" in low or "office" in low:
        return "On-site"
    return text


def _normalize_employment_type(raw: str | None) -> str | None:
    text = clean_text(raw)
    if not text:
        return None
    return _EMP_TYPE_MAP.get(text.lower(), text)


def _positive_salary_token(raw: Any) -> str | None:
    if raw is None or isinstance(raw, (bool, Mapping, list, tuple)):
        return None
    text = clean_text(raw)
    if not text:
        return None
    try:
        num = float(text.replace(",", ""))
    except ValueError:
        return text
    if not math.isfinite(num) or num <= 0:
        return None
    return text


def _format_rh_salary(job: Mapping[str, Any]) -> str | None:
    min_raw = _positive_salary_token(job.get("payrate_min"))
    max_raw = _positive_salary_token(job.get("payrate_max"))
    currency = clean_text(job.get("salary_currency")) or ""
    period = clean_text(job.get("payrate_period")) or ""
    if not min_raw and not max_raw:
        return None
    currency_suffix = f" {currency}" if currency else ""
    period_suffix = f" / {period}" if period else ""
    if min_raw and max_raw:
        return clean_text(f"{min_raw} - {max_raw}{currency_suffix}{period_suffix}")
    single = min_raw or max_raw
    return clean_text(f"{single}{currency_suffix}{period_suffix}")


def _rh_observed_page(pag: Any, soup: BeautifulSoup) -> int | None:
    if pag is not None:
        for attr in ("current-page", "active-page", "page"):
            raw = clean_text(pag.get(attr))
            if raw and raw.isdigit():
                return int(raw)
        for selector in ("[aria-current='page']", ".active", ".is-active"):
            node = pag.select_one(selector)
            if node is None:
                continue
            text = clean_text(node.get_text(" ", strip=True))
            if text and text.isdigit():
                return int(text)
    node = soup.select_one("[aria-current='page']")
    if node is not None:
        text = clean_text(node.get_text(" ", strip=True))
        if text and text.isdigit():
            return int(text)
    return None


def _rh_has_next_slot(pag: Any, *, page: int) -> bool:
    if pag is None:
        return False
    next_link = pag.select_one('a[slot="next"]')
    if next_link is None:
        return False
    if next_link.has_attr("disabled") or str(next_link.get("aria-disabled") or "").strip().lower() == "true":
        return False
    if "disabled" in " ".join(next_link.get("class") or []).lower():
        return False
    href = str(next_link.get("href") or "").strip()
    if not href or href.startswith("#"):
        return False
    parsed = urlsplit(href)
    page_vals = parse_qs(parsed.query).get("pagenumber", [])
    if page_vals and str(page_vals[0]).strip().isdigit() and int(str(page_vals[0]).strip()) <= page:
        return False
    return True


def _derive_job_ref(job_id: str | None) -> str | None:
    cleaned = clean_text(job_id)
    if not cleaned:
        return None
    return re.sub(r"-[a-z]{2,6}$", "", cleaned, flags=re.IGNORECASE) or cleaned


class RobertHalfHKConnector(RecruitmentAgencyConnector):
    """HTTP connector for Robert Half Hong Kong (AEM SSR job cards + embedded jobDetails JSON)."""

    source_site = "robert_half"
    canonical_agency_name = "Robert Half"

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="line_of_business",
                search_term=lob_id,
                country_code="HK",
            )
            for native_id, label, lob_id in ROBERT_HALF_CATEGORIES
        )

    def _resolve_target(self, target: Mapping[str, Any]) -> tuple[str, str, str | None]:
        raw_native = str(target.get("native_id") or "").strip()
        if raw_native.startswith(f"{self.source_site}:"):
            raw_native = raw_native.split(":", 1)[1]
        cat_by_id = {cat.native_id: cat for cat in self.categories()}
        matched = cat_by_id.get(raw_native)

        native_id = raw_native or "all"
        lob_id: str | None = clean_text(target.get("search_term"))
        if not lob_id:
            if matched is not None and matched.search_term:
                lob_id = matched.search_term
            elif raw_native and raw_native.lower() != "all":
                lob_id = raw_native

        raw_label = clean_text(target.get("classification_name"))
        if raw_label and raw_label != raw_native:
            label = raw_label
        elif matched is not None:
            label = matched.label
        else:
            label = raw_label or "All Lines of Business"
        return native_id, label, lob_id

    def parse_listing_html(
        self,
        raw_html: str,
        *,
        classification_native_id: str,
        classification_label: str,
        page: int,
    ) -> ListingPageResult:
        soup = BeautifulSoup(raw_html, "html.parser")
        card_nodes = soup.select("#joblistings rhcl-job-card")
        if not card_nodes:
            card_nodes = soup.select("rhcl-job-card")

        cards: list[ListingCard] = []
        seen_ids: set[str] = set()

        for node in card_nodes:
            link = (
                node.select_one('a[slot="headline"][href]')
                or node.select_one('a[href*="/hk/en/job/"]')
            )
            if link is None:
                continue

            title = clean_text(link.get_text(" ", strip=True))
            href = str(link.get("href") or "").strip()
            if not title or not href:
                continue

            source_url = normalize_url(href, BASE_URL)
            attr_job_id = clean_text(node.get("job-id"))
            url_id_match = _JOB_ID_FROM_URL_RE.search(source_url)
            if (attr_job_id and url_id_match and _JOB_ID_FROM_URL_RE.search("/" + attr_job_id)
                    and attr_job_id.casefold() != url_id_match.group(1).casefold()):
                raise ValueError("Robert Half card and detail link identify different jobs")
            source_job_id = (
                attr_job_id
                or (url_id_match.group(1) if url_id_match else None)
                or stable_slug_id(self.source_site, source_url, title)
            )
            if source_job_id in seen_ids:
                continue
            seen_ids.add(source_job_id)

            slots: dict[str, Any] = {}
            for field in node.find_all("li", attrs={"data-subslot": True}):
                slots.setdefault(str(field.get("data-subslot")), field)
            loc_el = slots.get("location")
            worksite_el = slots.get("worksite")
            type_el = slots.get("type")
            salary_el = slots.get("salary")
            copy_el = slots.get("copy")
            date_el = slots.get("date")

            location = _normalize_rh_location(
                loc_el.get_text(" ", strip=True) if loc_el else None
            )
            work_arrangement = _normalize_work_arrangement(
                worksite_el.get_text(" ", strip=True) if worksite_el else None
            )
            employment_type = _normalize_employment_type(
                type_el.get_text(" ", strip=True) if type_el else None
            )
            salary_range = (
                clean_text(salary_el.get_text(" ", strip=True)) if salary_el else None
            )
            posted_date = clean_text(date_el.get_text(" ", strip=True)) if date_el else None
            description = None
            if copy_el is not None:
                unescaped = html_lib.unescape(copy_el.get_text())
                description = html_to_text(unescaped)

            job_ref = _derive_job_ref(source_job_id)

            cards.append(
                self.build_agency_card(
                    source_job_id=source_job_id,
                    source_url=source_url,
                    title=title,
                    location=location,
                    salary_range=salary_range,
                    employment_type=employment_type,
                    posted_date=posted_date,
                    description=description,
                    classification_native_id=classification_native_id,
                    classification_label=classification_label,
                    work_arrangement=work_arrangement,
                    job_ref=job_ref,
                    has_full_detail=False,
                )
            )

        pag = soup.select_one("#jobpagination rhcl-pagination, rhcl-pagination")
        observed_page = _rh_observed_page(pag, soup)
        total_count: int | None = None
        has_more = False
        if pag is not None:
            raw_total = clean_text(pag.get("total-items"))
            if raw_total and raw_total.isdigit():
                total_count = int(raw_total)
            if len(cards) > 0 and (observed_page is None or observed_page >= page):
                has_more = _rh_has_next_slot(pag, page=page) or (
                    total_count is not None and (page * PAGE_SIZE_HINT) < total_count
                )

        return ListingPageResult(
            cards=cards,
            has_more=has_more,
            next_page=(page + 1) if has_more else None,
            total_count=total_count,
            observed_page=observed_page,
        )

    def parse_detail_html(
        self,
        raw_html: str,
        *,
        card: Mapping[str, Any],
        source_url: str,
    ) -> JobDetailData:
        fallback_id = str(card.get("source_job_id") or "").strip()
        fallback_title = clean_text(card.get("title")) or ""

        aem_job = _extract_aem_job_details(raw_html)
        if aem_job is not None:
            unique_num = clean_text(aem_job.get("unique_job_number"))
            if fallback_id and unique_num and unique_num.casefold() != fallback_id.casefold():
                raise ValueError("Robert Half detail redirected to a different job ID")
            source_job_id = (
                fallback_id
                or unique_num
                or stable_slug_id(self.source_site, source_url, fallback_title)
            )
            job_ref = (
                clean_text(aem_job.get("sf_jo_number"))
                or _derive_job_ref(unique_num or source_job_id)
                or clean_text(card.get("job_ref"))
            )
            title = clean_text(aem_job.get("jobtitle")) or fallback_title
            description = (
                html_to_text(str(aem_job.get("description") or ""))
                or clean_text(aem_job.get("summary"))
                or clean_text(card.get("description"))
            )
            if not clean_text(description):
                raise ValueError(f"{self.source_site} detail page missing job description")
            location = _normalize_rh_location(
                clean_text(aem_job.get("city")),
                clean_text(aem_job.get("stateprovince")),
                clean_text(aem_job.get("branch")),
            )
            salary_range = _format_rh_salary(aem_job) or clean_text(card.get("salary_range"))
            employment_type = _normalize_employment_type(
                clean_text(aem_job.get("emptype")) or clean_text(card.get("employment_type"))
            )
            posted_date = clean_text(aem_job.get("date_posted")) or clean_text(
                card.get("posted_date")
            )
            work_arrangement = _normalize_work_arrangement(
                clean_text(aem_job.get("remote")) or clean_text(card.get("work_arrangement"))
            )
            consultant_email = (
                clean_text(aem_job.get("rh_contact_email"))
                or clean_text(aem_job.get("response_email"))
                or clean_text(card.get("consultant_email"))
            )
            consultant_name = (
                clean_text(aem_job.get("rh_contact_name"))
                or clean_text(aem_job.get("consultant_name"))
                or clean_text(card.get("consultant_name"))
            )

            lob_code = clean_text(aem_job.get("lob_code"))
            classification_id = clean_text(card.get("source_classification_id")) or lob_code
            classification_label = (
                clean_text(card.get("source_classification_name"))
                or (_LOB_LABEL_BY_CODE.get(lob_code) if lob_code else None)
                or clean_text(aem_job.get("functional_role"))
            )

            extra_raw: dict[str, Any] = {}
            if lob_code:
                extra_raw["lob_code"] = lob_code
            if aem_job.get("functional_role"):
                extra_raw["functional_role"] = clean_text(aem_job.get("functional_role"))
            if aem_job.get("industry"):
                # ADR-0012: client industry stays in raw_data, NEVER source_industry_label.
                extra_raw["client_sector"] = clean_text(aem_job.get("industry"))
            if aem_job.get("response_email"):
                extra_raw["response_email"] = clean_text(aem_job.get("response_email"))
            cls_paths = merge_classification_paths(
                self.source_site,
                (classification_id, lob_code, classification_label),
                (lob_code, lob_code, _LOB_LABEL_BY_CODE.get(lob_code) if lob_code else None),
                (None, None, clean_text(aem_job.get("functional_role"))),
            )
            if cls_paths:
                extra_raw["source_classifications"] = cls_paths
            emp_tokens = extract_raw_employment_tokens(
                employment_type,
                aem_job.get("emptype"),
                card.get("employment_types"),
                card.get("employment_type"),
            )
            if emp_tokens:
                extra_raw["employment_types"] = emp_tokens

            canonical_url = clean_text(aem_job.get("job_detail_url")) or source_url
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
                work_arrangement=work_arrangement,
                job_ref=job_ref,
                consultant_name=consultant_name,
                consultant_email=consultant_email,
                extra_raw=extra_raw,
            )

        # Fallback: JSON-LD or SSR #joblisting HTML.
        soup = BeautifulSoup(raw_html, "html.parser")
        jld_raw: dict[str, Any] = {}
        jld_detail: JobDetailData | None = None
        posting = select_detail_posting(
            soup, card=card, source_url=source_url, url_pattern=_JOB_ID_FROM_URL_RE,
        )
        if posting:
            jld_raw = dict(posting)
            jld_detail = parse_json_ld_to_detail(
                jld_raw,
                fallback_id=fallback_id or stable_slug_id(self.source_site, source_url),
                fallback_url=source_url,
                fallback_title=fallback_title,
            )

        h1 = soup.select_one("#joblisting h1, h1")
        raw_h1 = clean_text(h1.get_text(" ", strip=True)) if h1 else None
        if raw_h1:
            raw_h1 = re.sub(r"\s*\|\s*Robert Half\s*$", "", raw_h1, flags=re.IGNORECASE)
        title = (
            (jld_detail.title if jld_detail and jld_detail.title else None)
            or raw_h1
            or fallback_title
        )

        joblisting = soup.select_one("#joblisting")
        dom_description = (
            html_to_text(html_lib.unescape(joblisting.get_text("\n")))
            if joblisting is not None
            else None
        ) or extract_main_description(soup)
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

        url_id_match = _JOB_ID_FROM_URL_RE.search(source_url)
        source_job_id = (
            fallback_id
            or (url_id_match.group(1) if url_id_match else None)
            or stable_slug_id(self.source_site, source_url, title)
        )
        job_ref = clean_text(card.get("job_ref")) or _derive_job_ref(source_job_id)
        raw_jld_emp = jld_raw.get("employmentType") if jld_raw else None
        fallback_emp_tokens = extract_raw_employment_tokens(
            raw_jld_emp,
            card.get("employment_types"),
            card.get("employment_type"),
        )
        fallback_cls_paths = merge_classification_paths(
            self.source_site,
            (
                clean_text(card.get("source_classification_id")),
                None,
                clean_text(card.get("source_classification_name")),
            ),
            (
                None,
                None,
                clean_text(jld_raw.get("occupationalCategory")) if jld_raw else None,
            ),
        )
        fallback_extra: dict[str, Any] = {}
        if fallback_cls_paths:
            fallback_extra["source_classifications"] = fallback_cls_paths
        if fallback_emp_tokens:
            fallback_extra["employment_types"] = fallback_emp_tokens

        return self.build_agency_detail(
            source_job_id=source_job_id,
            source_url=source_url,
            title=title,
            description=description,
            location=(
                (jld_detail.location if jld_detail else None)
                or clean_text(card.get("location"))
                or "Hong Kong"
            ),
            salary_range=(
                (jld_detail.salary_range if jld_detail else None)
                or clean_text(card.get("salary_range"))
            ),
            employment_type=_normalize_employment_type(
                (jld_detail.employment_type if jld_detail else None)
                or clean_text(card.get("employment_type"))
            ),
            posted_date=(
                (jld_detail.posted_date if jld_detail else None)
                or clean_text(card.get("posted_date"))
            ),
            classification_id=clean_text(card.get("source_classification_id")),
            classification_label=clean_text(card.get("source_classification_name")),
            work_arrangement=(
                (jld_detail.work_arrangement if jld_detail else None)
                or clean_text(card.get("work_arrangement"))
            ),
            job_ref=job_ref,
            consultant_name=clean_text(card.get("consultant_name")),
            consultant_email=clean_text(card.get("consultant_email")),
            extra_raw=fallback_extra or None,
        )

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: GenericBrowserSourceRunner | None = None,
    ) -> ListingPageResult:
        native_id, label, lob_id = self._resolve_target(target)
        params: dict[str, Any] = {}
        if lob_id:
            params["lobid"] = lob_id
        if page > 1:
            params["pagenumber"] = page

        try:
            html, _final_url = await self.get_html(
                client,
                LISTING_URL,
                params=params or None,
                browser_runner=browser_runner,
            )
        except TypeError as exc:
            if "classify_public_access_evidence" in str(exc):
                raise SourceBlockedError(
                    f"{self.source_site} blocked listing request at {LISTING_URL}",
                    source_site=self.source_site,
                    classification="waf_challenge",
                    blocked_url=LISTING_URL,
                    http_status=403,
                ) from exc
            raise
        result = await run_worker_io(
            self.parse_listing_html,
            html,
            classification_native_id=native_id,
            classification_label=label,
            page=page,
        )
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
