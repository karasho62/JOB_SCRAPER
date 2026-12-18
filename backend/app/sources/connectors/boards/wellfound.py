"""Wellfound Hong Kong connector (browser-backed, __NEXT_DATA__ Apollo + JSON-LD detail)."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
import math
import re
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit

from bs4 import BeautifulSoup
import httpx

from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    BaseSourceConnector,
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    clean_text,
    extract_main_description,
    extract_next_data,
    normalize_url,
    parse_json_ld_to_detail,
    stable_slug_id,
)
from app.sources.connectors.boards._detail_guards import (
    has_soft_404_body,
    is_error_or_expired_heading,
    raise_if_blocked_html,
)
from app.sources.connectors.boards._evidence_helpers import attach_source_evidence
from app.sources.connectors.detail_identity import select_detail_posting

WELLFOUND_BASE_URL = "https://wellfound.com"

# Verified Wellfound HK location and role-location paths
WELLFOUND_HK_CATEGORIES: tuple[tuple[str, str, str], ...] = (
    ("all_hk", "All Hong Kong Startup Jobs", "/location/hong-kong"),
    ("software_engineer", "Software Engineer", "/role/l/software-engineer/hong-kong"),
    ("product_manager", "Product Manager", "/role/l/product-manager/hong-kong"),
    ("designer", "Designer", "/role/l/designer/hong-kong"),
    ("data_scientist", "Data Scientist", "/role/l/data-scientist/hong-kong"),
    ("marketing", "Marketing", "/role/l/marketing/hong-kong"),
    ("sales", "Sales", "/role/l/sales/hong-kong"),
    ("operations", "Operations", "/role/l/operations/hong-kong"),
    ("finance", "Finance", "/role/l/finance/hong-kong"),
)

_WELLFOUND_JOB_HREF_RE = re.compile(r"/jobs/(\d+)(?:-[^/?#]+)?", re.IGNORECASE)
_WELLFOUND_JOB_TYPE_MAP: dict[str, str] = {
    "full-time": "Full-time",
    "full_time": "Full-time",
    "part-time": "Part-time",
    "part_time": "Part-time",
    "contract": "Contract",
    "internship": "Internship",
    "cofounder": "Co-founder",
}


def _format_unix_timestamp(value: Any) -> str | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    ts = float(value)
    if not math.isfinite(ts) or ts <= 0:
        return None
    try:
        dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None
    return dt.isoformat()


def _non_bool_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    num = float(value)
    return int(num) if math.isfinite(num) else None


def _format_wellfound_work_arrangement(job: Mapping[str, Any]) -> str | None:
    remote_cfg = job.get("remoteConfig")
    if isinstance(remote_cfg, Mapping):
        kind = str(remote_cfg.get("kind") or "").upper()
        if kind == "REMOTE_ONLY":
            return "Remote"
        if kind == "ONSITE_OR_REMOTE":
            return "Hybrid / Remote"
        if kind == "ONSITE_ONLY":
            return "On-site"
    if job.get("remote") is True:
        return "Remote"
    if job.get("remote") is False:
        return "On-site"
    return None


def _format_wellfound_job_type(value: Any) -> str | None:
    raw = clean_text(value)
    if not raw:
        return None
    return _WELLFOUND_JOB_TYPE_MAP.get(raw.lower(), raw.replace("-", " ").title())


def _extract_apollo_data(next_data: Mapping[str, Any] | None) -> Mapping[str, Any]:
    if not isinstance(next_data, Mapping):
        return {}
    page_props = (
        next_data.get("props", {}).get("pageProps", {})
        if isinstance(next_data.get("props"), Mapping)
        else {}
    )
    if not isinstance(page_props, Mapping):
        return {}
    apollo_state = page_props.get("apolloState")
    if isinstance(apollo_state, Mapping):
        nested = apollo_state.get("data")
        if isinstance(nested, Mapping):
            return nested
        return apollo_state
    return {}


def parse_wellfound_listing_html(
    raw_html: str,
    *,
    base_url: str = WELLFOUND_BASE_URL,
    page: int = 1,
    classification_id: str | None = None,
    classification_name: str | None = None,
    requested_url: str | None = None,
    final_url: str | None = None,
) -> ListingPageResult:
    """Parse Wellfound HK listing HTML (__NEXT_DATA__ Apollo state + HTML fallback)."""
    raise_if_blocked_html(
        raw_html,
        source_site="wellfound",
        source_url=final_url or requested_url or base_url,
    )
    if requested_url and final_url:
        req_split = urlsplit(requested_url)
        fin_split = urlsplit(final_url)
        if req_split.path.rstrip("/").lower() != fin_split.path.rstrip("/").lower():
            return ListingPageResult(cards=[], has_more=False, next_page=None)
        if page > 1:
            fin_pages = parse_qs(fin_split.query).get("page") or []
            if str(page) not in fin_pages:
                return ListingPageResult(cards=[], has_more=False, next_page=None)

    cards: list[ListingCard] = []
    seen_ids: set[str] = set()
    total_count: int | None = None
    apollo_has_next: bool | None = None

    next_data = extract_next_data(raw_html)
    if page > 1 and isinstance(next_data, Mapping):
        page_props = (
            next_data.get("props", {}).get("pageProps", {})
            if isinstance(next_data.get("props"), Mapping)
            else {}
        )
        if isinstance(page_props, Mapping) and page_props.get("page") is not None:
            try:
                if int(page_props["page"]) != page:
                    return ListingPageResult(cards=[], has_more=False, next_page=None)
            except (TypeError, ValueError):
                pass
    apollo = _extract_apollo_data(next_data)

    if apollo:
        # Map JobListingSearchResult:<id> -> parent StartupResult metadata.
        startup_by_job_ref: dict[str, Mapping[str, Any]] = {}
        ordered_job_refs: list[str] = []

        for key, value in apollo.items():
            if not isinstance(value, Mapping):
                continue
            if str(key).startswith("StartupResult:"):
                highlighted = value.get("highlightedJobListings")
                if not isinstance(highlighted, list):
                    continue
                for ref_obj in highlighted:
                    if isinstance(ref_obj, Mapping) and isinstance(ref_obj.get("__ref"), str):
                        ref = ref_obj["__ref"]
                        startup_by_job_ref[ref] = value
                        if ref not in ordered_job_refs:
                            ordered_job_refs.append(ref)

        # Include any standalone JobListingSearchResult:* entries not linked via StartupResult.
        for key in apollo:
            if str(key).startswith("JobListingSearchResult:") and key not in ordered_job_refs:
                ordered_job_refs.append(str(key))

        # Check ROOT_QUERY for pagination metadata if present.
        root_query = apollo.get("ROOT_QUERY")
        if isinstance(root_query, Mapping):
            talent_node = root_query.get("talent")
            if isinstance(talent_node, Mapping):
                for t_key, t_val in talent_node.items():
                    if not isinstance(t_val, Mapping):
                        continue
                    if str(t_key).startswith("seoLandingPageJobSearchResults"):
                        page_count = _non_bool_int(t_val.get("pageCount"))
                        if page_count is not None:
                            apollo_has_next = page < page_count
                        total_jobs = _non_bool_int(t_val.get("totalJobCount"))
                        total_startups = _non_bool_int(t_val.get("totalStartupCount"))
                        if total_jobs is not None:
                            total_count = total_jobs
                        elif total_startups is not None and total_count is None:
                            total_count = total_startups
                        break
            for val in root_query.values():
                if isinstance(val, Mapping):
                    page_info = val.get("pageInfo") or val.get("pagination")
                    if isinstance(page_info, Mapping):
                        if apollo_has_next is None and isinstance(
                            page_info.get("hasNextPage"), bool
                        ):
                            apollo_has_next = page_info["hasNextPage"]
                    if total_count is None:
                        cand_total = _non_bool_int(val.get("totalCount"))
                        if cand_total is None:
                            cand_total = _non_bool_int(val.get("total"))
                        if cand_total is not None:
                            total_count = cand_total
                    if apollo_has_next is None:
                        page_count = _non_bool_int(val.get("pageCount"))
                        if page_count is not None:
                            apollo_has_next = page < page_count
                    if total_count is None:
                        total_jobs = _non_bool_int(val.get("totalJobCount"))
                        if total_jobs is not None:
                            total_count = total_jobs

        for ref in ordered_job_refs:
            job = apollo.get(ref)
            if not isinstance(job, Mapping):
                continue
            job_id = clean_text(job.get("id"))
            title = clean_text(job.get("title"))
            if not job_id or not title or job_id in seen_ids:
                continue
            seen_ids.add(job_id)

            slug = clean_text(job.get("slug"))
            job_path = f"/jobs/{job_id}-{slug}" if slug else f"/jobs/{job_id}"
            source_url = normalize_url(job_path, base_url)

            startup = startup_by_job_ref.get(ref) or {}
            company_name = clean_text(startup.get("name"))
            locations = job.get("locationNames")
            if isinstance(locations, list):
                loc_str = ", ".join(
                    loc_name for loc in locations if (loc_name := clean_text(loc))
                )
            else:
                loc_str = clean_text(locations) or ""

            primary_role = clean_text(job.get("primaryRoleTitle"))
            raw_card_data = attach_source_evidence(
                {
                    "wellfound_slug": slug,
                    "startup_id": clean_text(startup.get("id")),
                    "startup_slug": clean_text(startup.get("slug")),
                    "source_company_id": clean_text(startup.get("id")),
                    "high_concept": clean_text(startup.get("highConcept")),
                    "company_size": clean_text(startup.get("companySize")),
                    "primary_role_title": primary_role,
                    "years_experience_min": job.get("yearsExperienceMin"),
                    "years_experience_max": job.get("yearsExperienceMax"),
                },
                "wellfound",
                classification_id=classification_id,
                classification_name=classification_name,
                extra_classifications=[(None, primary_role)] if primary_role else (),
                employment_sources=(job.get("jobType"),),
            )

            cards.append(
                ListingCard(
                    source_job_id=job_id,
                    source_url=source_url,
                    title=title,
                    company_name=company_name,
                    location=loc_str or "Hong Kong",
                    salary_range=clean_text(job.get("compensation")),
                    employment_type=_format_wellfound_job_type(job.get("jobType")),
                    posted_date=_format_unix_timestamp(job.get("liveStartAt")),
                    source_classification_id=classification_id,
                    source_classification_name=classification_name,
                    work_arrangement=_format_wellfound_work_arrangement(job),
                    source_industry_label=primary_role,
                    raw_data=raw_card_data,
                    has_full_detail=False,
                )
            )

    # Fallback to HTML anchors if Apollo state wasn't present.
    soup = BeautifulSoup(raw_html or "", "html.parser")
    if not cards:
        for anchor in soup.find_all("a", href=_WELLFOUND_JOB_HREF_RE):
            href = str(anchor.get("href") or "").strip()
            match = _WELLFOUND_JOB_HREF_RE.search(href)
            if not match:
                continue
            job_id = match.group(1)
            title = clean_text(anchor.get_text(" ", strip=True))
            if not title or job_id in seen_ids:
                continue
            seen_ids.add(job_id)
            cards.append(
                ListingCard(
                    source_job_id=job_id,
                    source_url=normalize_url(href, base_url),
                    title=title,
                    location="Hong Kong",
                    source_classification_id=classification_id,
                    source_classification_name=classification_name,
                    raw_data=attach_source_evidence(
                        {"href": href},
                        "wellfound",
                        classification_id=classification_id,
                        classification_name=classification_name,
                    ),
                    has_full_detail=False,
                )
            )

    next_page_num = page + 1
    has_next_link = (
        soup.find("a", attrs={"rel": lambda v: bool(v and "next" in v)}) is not None
        or soup.find("a", href=re.compile(rf"[?&]page={next_page_num}(?:&|$)")) is not None
    )
    if apollo_has_next is not None:
        has_more = bool(cards) and apollo_has_next
    elif has_next_link:
        has_more = bool(cards)
    else:
        has_more = len(cards) >= 15

    return ListingPageResult(
        cards=cards,
        has_more=has_more,
        next_page=next_page_num if has_more else None,
        total_count=total_count,
    )


def parse_wellfound_detail_html(
    raw_html: str,
    *,
    source_url: str,
    fallback_card: Mapping[str, Any] | None = None,
) -> JobDetailData:
    """Parse Wellfound job detail HTML (JSON-LD JobPosting primary + HTML fallback)."""
    card = fallback_card or {}
    raise_if_blocked_html(
        raw_html,
        source_site="wellfound",
        source_url=source_url,
    )
    requested_url = str(card.get("source_url") or card.get("canonical_job_url") or "").strip()
    if (
        requested_url
        and _WELLFOUND_JOB_HREF_RE.search(urlsplit(requested_url).path)
        and not _WELLFOUND_JOB_HREF_RE.search(urlsplit(source_url or "").path)
    ):
        raise ValueError("Detail redirected away from Wellfound job page")

    match = _WELLFOUND_JOB_HREF_RE.search(source_url or "")
    fallback_id = (
        str(card.get("source_job_id") or "").strip()
        or (match.group(1) if match else stable_slug_id("wellfound", source_url))
    )
    fallback_title = clean_text(card.get("title")) or ""

    posting = select_detail_posting(
        raw_html, card=card, source_url=source_url,
        url_pattern=_WELLFOUND_JOB_HREF_RE,
    )
    if posting:
        detail = parse_json_ld_to_detail(
            posting,
            fallback_id=fallback_id,
            fallback_url=source_url,
            fallback_title=fallback_title,
        )
        card_desc = str(card.get("description") or "").strip() or None
        resolved_desc = detail.description or card_desc
        if not resolved_desc:
            raise ValueError("wellfound detail page has an empty description")
        occ_cat = clean_text(posting.get("occupationalCategory"))
        primary_role = clean_text(card.get("primary_role_title"))
        raw_detail_data = attach_source_evidence(
            {**dict(card), **detail.raw_data},
            "wellfound",
            classification_id=clean_text(card.get("source_classification_id")),
            classification_name=clean_text(card.get("source_classification_name")),
            existing_classifications=card.get("source_classifications"),
            extra_classifications=[
                item
                for item in ((None, primary_role), (None, occ_cat))
                if item[1] is not None
            ],
            employment_sources=(
                posting.get("employmentType"),
                detail.employment_type,
                card.get("employment_types"),
                card.get("employment_type"),
            ),
        )
        return JobDetailData(
            source_job_id=fallback_id or detail.source_job_id,
            source_url=detail.source_url or source_url,
            title=detail.title or fallback_title,
            description=resolved_desc,
            company_name=detail.company_name or clean_text(card.get("company_name")),
            location=detail.location or clean_text(card.get("location")) or "Hong Kong",
            salary_range=detail.salary_range or clean_text(card.get("salary_range")),
            employment_type=detail.employment_type or clean_text(card.get("employment_type")),
            posted_date=detail.posted_date or clean_text(card.get("posted_date")),
            source_classification_id=clean_text(card.get("source_classification_id")),
            source_classification_name=clean_text(card.get("source_classification_name")),
            work_arrangement=detail.work_arrangement or clean_text(card.get("work_arrangement")),
            source_industry_label=(
                detail.source_industry_label or clean_text(card.get("source_industry_label"))
            ),
            raw_data=raw_detail_data,
        )

    soup = BeautifulSoup(raw_html or "", "html.parser")
    h1 = soup.find("h1")
    h1_title = clean_text(h1.get_text(" ", strip=True)) if h1 else None
    if is_error_or_expired_heading(h1_title):
        h1_title = None
    body_text = clean_text(soup.get_text(" ", strip=True))
    if h1_title is None and has_soft_404_body(body_text):
        raise ValueError("wellfound detail page is unavailable or expired")
    description = extract_main_description(
        soup,
        selectors=(
            "[data-test='JobDescription']",
            ".job-description",
        ),
    )
    if description is None and h1_title is not None and not has_soft_404_body(body_text):
        description = extract_main_description(soup, selectors=("main",))
    card_desc = str(card.get("description") or "").strip() or None
    resolved_desc = description or card_desc
    if not resolved_desc:
        raise ValueError("wellfound detail page has an empty description")
    title = h1_title or fallback_title
    primary_role = clean_text(card.get("primary_role_title"))
    return JobDetailData(
        source_job_id=fallback_id,
        source_url=source_url,
        title=title or fallback_title,
        description=resolved_desc,
        company_name=clean_text(card.get("company_name")),
        location=clean_text(card.get("location")) or "Hong Kong",
        salary_range=clean_text(card.get("salary_range")),
        employment_type=clean_text(card.get("employment_type")),
        posted_date=clean_text(card.get("posted_date")),
        source_classification_id=clean_text(card.get("source_classification_id")),
        source_classification_name=clean_text(card.get("source_classification_name")),
        work_arrangement=clean_text(card.get("work_arrangement")),
        source_industry_label=clean_text(card.get("source_industry_label")),
        raw_data=attach_source_evidence(
            dict(card),
            "wellfound",
            classification_id=clean_text(card.get("source_classification_id")),
            classification_name=clean_text(card.get("source_classification_name")),
            existing_classifications=card.get("source_classifications"),
            extra_classifications=[(None, primary_role)] if primary_role else (),
            employment_sources=(
                card.get("employment_types"),
                card.get("employment_type"),
            ),
        ),
    )


class WellfoundHKConnector(BaseSourceConnector):
    """Browser-backed connector for Wellfound Hong Kong startup jobs.

    Uses `self.get_html(..., browser_runner=browser_runner)` and surfaces any
    Cloudflare/DataDome challenge cleanly via `SourceBlockedError` without ever
    attempting CAPTCHA bypass.
    """

    source_site = "wellfound"
    allowed_hosts = ("wellfound.com",)

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="role" if native_id != "all_hk" else "location",
                url_path=url_path,
                country_code="HK",
            )
            for native_id, label, url_path in WELLFOUND_HK_CATEGORIES
        )

    def _build_listing_url(self, target: Mapping[str, Any], page: int) -> str:
        url_path = str(target.get("url_path") or "").strip()
        if not url_path:
            native_id = str(target.get("native_id") or "all_hk").strip()
            for cat_id, _label, path in WELLFOUND_HK_CATEGORIES:
                if cat_id == native_id:
                    url_path = path
                    break
        base = normalize_url(url_path or "/location/hong-kong", WELLFOUND_BASE_URL)
        if page > 1:
            sep = "&" if "?" in base else "?"
            return f"{base}{sep}{urlencode({'page': page})}"
        return base

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        native_id = str(target.get("native_id") or "all_hk").strip()
        classification_id = str(
            target.get("classification_id") or f"{self.source_site}:{native_id}"
        )
        classification_name = str(target.get("classification_name") or native_id)
        page_num = max(1, int(page))

        url = self.validate_request_url(self._build_listing_url(target, page_num))
        raw_html, final_url = await self.get_html(
            client,
            url,
            browser_runner=browser_runner,
            wait_selector="script#__NEXT_DATA__, a[href*='/jobs/']",
        )
        return await run_worker_io(
            parse_wellfound_listing_html,
            raw_html,
            base_url=WELLFOUND_BASE_URL,
            page=page_num,
            classification_id=classification_id,
            classification_name=classification_name,
            requested_url=url,
            final_url=final_url,
        )

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: Any = None,
    ) -> JobDetailData:
        source_url = str(
            card.get("source_url") or card.get("canonical_job_url") or ""
        ).strip()
        if not source_url:
            raise ValueError("wellfound card is missing source_url")
        source_url = self.validate_request_url(source_url)
        raw_html, final_url = await self.get_html(
            client,
            source_url,
            browser_runner=browser_runner,
            wait_selector="script[type='application/ld+json'], h1",
        )
        return await run_worker_io(
            parse_wellfound_detail_html,
            raw_html,
            source_url=final_url or source_url,
            fallback_card=card,
        )
