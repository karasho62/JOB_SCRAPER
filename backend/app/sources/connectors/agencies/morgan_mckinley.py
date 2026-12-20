"""Morgan McKinley Hong Kong recruitment agency connector (ADR-0012 + ADR-0017)."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
import json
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
    extract_active_pagination_page,
    clean_text,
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
    split_hierarchy_labels,
    validate_detail_html_and_description,
)
from app.sources.connectors.detail_identity import select_detail_posting

MORGAN_MCKINLEY_BASE_URL = "https://www.morganmckinley.com"
MORGAN_MCKINLEY_HK_JOBS_URL = f"{MORGAN_MCKINLEY_BASE_URL}/hk/jobs"

# Verified live HK disciplines from https://www.morganmckinley.com/hk/jobs
MORGAN_MCKINLEY_HK_DISCIPLINES: tuple[tuple[str, str, str], ...] = (
    ("technology-jobs", "Technology", "/hk/jobs/discipline/technology-jobs"),
    (
        "banking-financial-services-jobs",
        "Banking & Financial Services",
        "/hk/jobs/discipline/banking-financial-services-jobs",
    ),
    (
        "accounting-finance-jobs",
        "Accounting & Finance",
        "/hk/jobs/discipline/accounting-finance-jobs",
    ),
    (
        "legal-risk-compliance-jobs",
        "Legal, Risk & Compliance",
        "/hk/jobs/discipline/legal-risk-compliance-jobs",
    ),
    (
        "sales-marketing-jobs",
        "Sales & Marketing",
        "/hk/jobs/discipline/sales-marketing-jobs",
    ),
    (
        "supply-chain-procurement-jobs",
        "Supply Chain & Procurement",
        "/hk/jobs/discipline/supply-chain-procurement-jobs",
    ),
    ("hr-jobs", "HR", "/hk/jobs/discipline/hr-jobs"),
    (
        "life-sciences-engineering-jobs",
        "Life Sciences & Engineering",
        "/hk/jobs/discipline/life-sciences-engineering-jobs",
    ),
)

_DISCIPLINE_META: dict[str, tuple[str, str]] = {
    slug: (label, path) for slug, label, path in MORGAN_MCKINLEY_HK_DISCIPLINES
}
_DISCIPLINE_BY_LABEL: dict[str, str] = {
    label.lower(): slug for slug, label, _ in MORGAN_MCKINLEY_HK_DISCIPLINES
}

_RSC_PUSH_RE = re.compile(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)', re.S)
_RSC_TEXT_CHUNK_RE = re.compile(r"^([0-9a-f]+):T[0-9a-f]+,(.*)$", re.S)
_JOB_URL_ID_RE = re.compile(r"/hk/jobs/[^/]+/[^/]+/(\d+)/?$")


def _slugify(value: str | None, fallback: str = "hong-kong") -> str:
    cleaned = clean_text(value) or ""
    slug = re.sub(r"[^a-z0-9]+", "-", cleaned.lower()).strip("-")
    return slug or fallback


def _build_job_detail_url(doc: Mapping[str, Any]) -> str:
    city = (
        clean_text(doc.get("ss_job_main_city"))
        or clean_text(doc.get("ss_job_city"))
        or "hong-kong"
    )
    title = clean_text(doc.get("ss_title")) or "job"
    nid = str(doc.get("its_nid") or "").strip()
    if nid:
        return (
            f"{MORGAN_MCKINLEY_BASE_URL}/hk/jobs/"
            f"{_slugify(city, 'hong-kong')}/{_slugify(title, 'job')}/{nid}"
        )
    return MORGAN_MCKINLEY_HK_JOBS_URL


def _rsc_chunks(raw_html: str) -> Iterator[str]:
    for match in _RSC_PUSH_RE.finditer(raw_html or ""):
        try:
            text = json.loads(f'"{match.group(1)}"')
        except json.JSONDecodeError:
            continue
        if isinstance(text, str):
            yield text


def _decode_rsc_stream(raw_html: str) -> tuple[str, dict[str, str]]:
    """Decode Next.js App Router self.__next_f.push([1, ...]) chunks and text refs."""
    decoded_chunks = list(_rsc_chunks(raw_html))
    text_refs: dict[str, str] = {}
    for text in decoded_chunks:
        m_ref = _RSC_TEXT_CHUNK_RE.match(text)
        if m_ref:
            text_refs[f"${m_ref.group(1)}"] = m_ref.group(2)

    full = "\n".join(decoded_chunks)
    # Also parse inline newline-delimited RSC text chunks (e.g. "1e:T74a,<p>...")
    lines = full.splitlines()
    for idx, line in enumerate(lines):
        m_inline = re.match(r"^([0-9a-f]+):T[0-9a-f]+,(.*)$", line)
        if m_inline:
            ref_key = f"${m_inline.group(1)}"
            if ref_key not in text_refs:
                body_parts = [m_inline.group(2)]
                for n in range(idx + 1, len(lines)):
                    next_line = lines[n]
                    if re.match(r"^[0-9a-f]+:[A-Z\[{]", next_line):
                        break
                    body_parts.append(next_line)
                text_refs[ref_key] = "\n".join(body_parts)
    return full, text_refs


def _extract_json_object_after(full_text: str, marker: str) -> dict[str, Any] | None:
    idx = full_text.find(marker)
    if idx == -1:
        return None
    match = re.compile(r"\s*:\s*(?=\{)").match(full_text, idx + len(marker))
    if match is None:
        return None
    brace_start = match.end()
    decoder = json.JSONDecoder()
    try:
        obj, _ = decoder.raw_decode(full_text, brace_start)
    except json.JSONDecodeError:
        return None
    return obj if isinstance(obj, dict) else None


def _rsc_text(value: Any) -> str | None:
    return clean_text(value) if isinstance(value, str) else None


def _category_labels(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    return [
        label for entry in value
        if (label := _rsc_text(entry)) and not re.fullmatch(r"\$[a-f0-9]+", label)
    ]


def _rsc_job_blocks(raw_html: str) -> Iterator[dict[str, Any]]:
    """Visit React children and their job props, never facets or recommended jobs."""
    # A transport chunk may split a JSON string. Only the stream has record boundaries.
    for line in "".join(_rsc_chunks(raw_html)).split("\n"):
        payload = re.sub(r"^[a-f0-9]+:", "", line).strip()
        if not payload.startswith(("[", "{")):
            continue
        try:
            stack = [json.loads(payload)]
        except (ValueError, RecursionError):
            continue
        while stack:
            item = stack.pop()
            if isinstance(item, list):
                stack.extend(item)
            elif isinstance(item, dict):
                if isinstance(item.get("job"), dict):
                    yield item["job"]
                elif any(key in item for key in ("its_nid", "ss_title", "ss_field_jobref")):
                    yield item
                if "children" in item:
                    stack.append(item["children"])


def _detail_job(raw_html: str, card: Mapping[str, Any]) -> dict[str, Any]:
    """Choose one native record. Older unwrapped pages only supply a reference or title."""
    expected = str(card.get("source_job_id") or "").strip()
    title = _rsc_text(card.get("title"))
    reference = _rsc_text(card.get("job_ref"))
    native_seen = False
    matches = []
    legacy = []
    for job in _rsc_job_blocks(raw_html):
        if "its_nid" in job:
            native_seen = True
            if expected and str(job["its_nid"]) == expected:
                matches.append(job)
            continue
        ref = _rsc_text(job.get("ss_field_jobref"))
        if ref and reference:
            if ref == reference:
                legacy.append(job)
        elif title and title == _rsc_text(job.get("ss_title")):
            legacy.append(job)
    if native_seen and not matches:
        raise ValueError("Morgan McKinley detail belongs to a different job")
    choices = matches or legacy
    if not choices:
        return {}
    if any(other != choices[0] for other in choices[1:]):
        raise ValueError("Conflicting Morgan McKinley job records")
    return choices[0]


class MorganMcKinleyHKConnector(RecruitmentAgencyConnector):
    """Next.js SSR RSC + JSON-LD connector for Morgan McKinley HK."""

    source_site = "morgan_mckinley"
    canonical_agency_name = "Morgan McKinley"

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=slug,
                label=label,
                query_kind="morgan_mckinley_discipline",
                url_path=url_path,
                country_code="HK",
            )
            for slug, label, url_path in MORGAN_MCKINLEY_HK_DISCIPLINES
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
            meta[1] if meta else "/hk/jobs"
        )
        return native_id, label, url_path

    def parse_listing_html(
        self,
        raw_html: str,
        *,
        page: int,
        target_native_id: str,
        target_label: str,
    ) -> ListingPageResult:
        full_rsc, text_refs = _decode_rsc_stream(raw_html)
        jobs_data = _extract_json_object_after(full_rsc, '"jobsData"')
        malformed = jobs_data is None and re.search(r'"jobsData"\s*:', full_rsc)

        cards: list[ListingCard] = []
        seen_ids: set[str] = set()
        total_count: int | None = None
        start = 0

        if isinstance(jobs_data, Mapping):
            raw_num = jobs_data.get("numFound")
            total_count = (
                int(raw_num)
                if isinstance(raw_num, (int, float)) and not isinstance(raw_num, bool)
                else None
            )
            raw_start = jobs_data.get("start")
            start = (
                int(raw_start)
                if isinstance(raw_start, (int, float)) and not isinstance(raw_start, bool)
                else 0
            )
            raw_docs = jobs_data.get("docs")
            if not isinstance(raw_docs, list):
                raise ValueError("Morgan McKinley embedded search is missing the job array")
            docs: list[Any] = raw_docs
            if start < 0 or (page == 1 and start > 0 and docs):
                raise ValueError("Morgan McKinley returned a different search offset")
            if page > 1 and start == 0 and docs:
                return ListingPageResult(
                    cards=[],
                    has_more=False,
                    next_page=None,
                    total_count=total_count, observed_page=1,
                )

            for doc in docs:
                if not isinstance(doc, Mapping):
                    continue
                title = clean_text(doc.get("ss_title"))
                if not title:
                    continue
                raw_nid = doc.get("its_nid")
                source_job_id = (
                    str(raw_nid).strip()
                    if raw_nid not in (None, "")
                    else clean_text(doc.get("ss_field_jobref"))
                    or stable_slug_id(self.source_site, title, doc.get("id"))
                )
                if source_job_id in seen_ids:
                    continue
                seen_ids.add(source_job_id)

                raw_desc = doc.get("ss_job_description")
                resolved_desc_html = (
                    text_refs.get(str(raw_desc), "")
                    if isinstance(raw_desc, str) and raw_desc.startswith("$")
                    else str(raw_desc or "")
                )
                description = html_to_text(resolved_desc_html)

                cat_parents = _category_labels(doc.get("sm_job_category_parent"))
                doc_cat_label = cat_parents[0] if cat_parents else None
                cls_label = doc_cat_label or (
                    target_label if target_native_id != "all" else None
                )
                cls_native_id = (
                    _DISCIPLINE_BY_LABEL.get(doc_cat_label.lower())
                    if doc_cat_label
                    else None
                ) or (target_native_id if target_native_id != "all" else None)

                cards.append(
                    self.build_agency_card(
                        source_job_id=source_job_id,
                        source_url=_build_job_detail_url(doc),
                        title=title,
                        location=clean_text(doc.get("ss_job_city"))
                        or clean_text(doc.get("ss_job_main_city"))
                        or "Hong Kong",
                        salary_range=clean_text(doc.get("ss_job_salary")),
                        employment_type=clean_text(doc.get("ss_job_type")),
                        posted_date=clean_text(doc.get("ds_created")),
                        description=description,
                        classification_native_id=cls_native_id,
                        classification_label=cls_label,
                        job_ref=clean_text(doc.get("ss_field_jobref")),
                        consultant_name=clean_text(doc.get("ss_consultant_full_name")),
                        consultant_email=clean_text(doc.get("ss_consultant_email")),
                        extra_raw={
                            "solr_id": clean_text(doc.get("id")),
                            "hide_salary": bool(doc.get("bs_field_hide_salary")),
                        },
                        has_full_detail=False,
                    )
                )

            has_more = bool(cards) and (
                total_count is not None and (start + len(docs)) < total_count
            )
            return ListingPageResult(
                cards=cards,
                has_more=has_more,
                next_page=(page + 1) if has_more else None,
                total_count=total_count,
            )

        # Fallback: parse rendered HTML links if RSC chunk was absent
        soup = BeautifulSoup(raw_html, "html.parser")
        for a in soup.select("a[href*='/hk/jobs/']"):
            href = str(a.get("href") or "").strip()
            m_nid = re.search(r"/hk/jobs/[^/]+/[^/]+/(\d+)/?$", href)
            if not m_nid:
                continue
            source_job_id = m_nid.group(1)
            if source_job_id in seen_ids:
                continue
            title = clean_text(a.get_text(" "))
            if not title:
                continue
            seen_ids.add(source_job_id)
            cards.append(
                self.build_agency_card(
                    source_job_id=source_job_id,
                    source_url=normalize_url(href, MORGAN_MCKINLEY_BASE_URL),
                    title=title,
                    location="Hong Kong",
                    classification_native_id=(
                        target_native_id if target_native_id != "all" else None
                    ),
                    classification_label=(
                        target_label if target_native_id != "all" else None
                    ),
                    has_full_detail=False,
                )
            )
        if malformed and not cards:
            raise ValueError("Morgan McKinley embedded search is malformed")
        has_more = bool(cards) and any(
            str(page + 1) in parse_qs(urlsplit(str(a.get("href"))).query).get("page", [])
            for a in soup.select("a[rel='next'][href], .pagination a[href]")
            if not a.has_attr("disabled") and a.get("aria-disabled") != "true"
        )
        return ListingPageResult(
            cards=cards, has_more=has_more, next_page=page + 1 if has_more else None,
            observed_page=extract_active_pagination_page(soup),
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
        url = normalize_url(url_path, MORGAN_MCKINLEY_BASE_URL)
        params = {"page": str(page_num)} if page_num > 1 else None
        raw_html, _ = await self.get_html(
            client,
            url,
            params=params,
            browser_runner=browser_runner,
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
            soup, card=card, source_url=resolved_url, url_pattern=_JOB_URL_ID_RE,
        )
        ld = posting or {}
        record = _detail_job(raw_html, card)

        h1_node = soup.select_one("h1")
        title = (
            clean_text(ld.get("title"))
            or _rsc_text(record.get("ss_title"))
            or clean_text(h1_node.get_text(" ") if h1_node is not None else None)
            or fallback_title
        )
        dom_description = (
            html_to_text(str(ld.get("description") or ""))
            or extract_main_description(
                soup,
                selectors=(".job-description", "[class*='job-description']", "article"),
            )
        )
        description = dom_description or clean_text(card.get("description"))
        validate_detail_html_and_description(
            source_site=self.source_site,
            soup=soup,
            has_structured_detail=bool(dom_description),
            description=description,
        )

        job_ref = (
            _rsc_text(record.get("ss_field_jobref"))
            or clean_text(
                ld.get("identifier", {}).get("value")
                if isinstance(ld.get("identifier"), Mapping)
                else ld.get("identifier")
            )
            or clean_text(card.get("job_ref"))
        )
        consultant_name = _rsc_text(
            record.get("ss_consultant_full_name")
        ) or clean_text(card.get("consultant_name"))
        consultant_email = _rsc_text(
            record.get("ss_consultant_email")
        ) or clean_text(card.get("consultant_email"))
        consultant_title = _rsc_text(record.get("ss_consultant_job_title"))

        cat_parents = _category_labels(record.get("sm_job_category_parent"))
        cat_list = _category_labels(record.get("sm_job_category_list"))
        primary_cat = cat_parents[0] if cat_parents else (cat_list[0] if cat_list else None)
        if primary_cat and ">" in primary_cat:
            primary_cat = clean_text(primary_cat.split(">", 1)[0])

        cls_label = (
            primary_cat
            or clean_text(card.get("source_classification_name"))
            or clean_text(card.get("agency_sector"))
        )
        cls_id = (
            _DISCIPLINE_BY_LABEL.get(primary_cat.lower()) if primary_cat else None
        ) or clean_text(card.get("source_classification_id"))
        all_cat_labels = split_hierarchy_labels([*cat_parents, *cat_list])
        cls_paths = merge_classification_paths(
            self.source_site,
            (cls_id, None, cls_label),
            *((_DISCIPLINE_BY_LABEL.get(lbl.lower()), None, lbl) for lbl in all_cat_labels),
        )

        salary_range = (
            _rsc_text(record.get("ss_job_salary"))
            or (format_json_ld_salary(ld.get("baseSalary")) if ld else None)
            or clean_text(card.get("salary_range"))
        )
        location = (
            _rsc_text(record.get("ss_job_city"))
            or (format_json_ld_location(ld.get("jobLocation")) if ld else None)
            or clean_text(card.get("location"))
        )
        emp_type = ld.get("employmentType")
        ld_emp = format_employment_type_value(emp_type)
        rsc_emp = _rsc_text(record.get("ss_job_type"))
        employment_type = (
            rsc_emp
            or ld_emp
            or clean_text(card.get("employment_type"))
        )
        emp_tokens = extract_raw_employment_tokens(
            rsc_emp,
            emp_type,
            card.get("employment_type"),
        )
        posted_date = (
            clean_text(ld.get("datePosted"))
            or _rsc_text(record.get("ds_created"))
            or clean_text(card.get("posted_date"))
        )
        extra_raw: dict[str, Any] = {
            "consultant_job_title": consultant_title,
            "category_hierarchy": cat_list or None,
        }
        if cls_paths:
            extra_raw["source_classifications"] = cls_paths
        if emp_tokens:
            extra_raw["employment_types"] = emp_tokens

        return self.build_agency_detail(
            source_job_id=fallback_id or stable_slug_id(self.source_site, resolved_url, title),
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
            raise ValueError("MorganMcKinleyHKConnector requires source_url to fetch detail")
        raw_html, final_url = await self.get_html(
            client,
            url,
            browser_runner=browser_runner,
        )
        return await run_worker_io(
            self.parse_detail_html, raw_html, card=card, source_url=final_url or url
        )
