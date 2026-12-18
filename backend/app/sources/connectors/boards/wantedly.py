"""Wantedly Hong Kong connector (Next.js __NEXT_DATA__ Apollo state + JSON-LD detail)."""

from __future__ import annotations

from collections.abc import Mapping
import json
import re
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

from bs4 import BeautifulSoup, Tag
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
    html_to_text,
    normalize_url,
    parse_json_ld_to_detail,
    stable_slug_id,
    validate_safe_path_segment,
)
from app.sources.connectors.boards._evidence_helpers import (
    extract_raw_employment_tokens,
    merge_classification_paths,
)
from app.sources.connectors.detail_identity import select_detail_posting

WANTEDLY_BASE_URL = "https://www.wantedly.com"
WANTEDLY_PROJECTS_URL = f"{WANTEDLY_BASE_URL}/projects"
WANTEDLY_PAGE_SIZE = 10

# Verified occupationTypeTrees root keys from Wantedly Apollo availableSearchItems
WANTEDLY_HK_CATEGORIES: tuple[tuple[str, str, str, str | None], ...] = (
    # (native_id, label, keyword, occupation_type)
    ("all_hk", "All Hong Kong (English)", "Hong Kong", None),
    ("hk_zh", "All Hong Kong (香港)", "香港", None),
    ("jp__engineering", "Engineering", "香港", "jp__engineering"),
    ("jp__design_and_art", "Art / Design", "香港", "jp__design_and_art"),
    (
        "jp__pm_and_web_direction",
        "Project / Product Management",
        "香港",
        "jp__pm_and_web_direction",
    ),
    ("jp__marketing", "Marketing / Public Relations", "香港", "jp__marketing"),
    ("jp__sales", "Sales / Business Development", "香港", "jp__sales"),
    ("jp__corporate", "Corporate", "香港", "jp__corporate"),
    ("jp__consulting", "Consulting", "香港", "jp__consulting"),
)

_PROJECT_HREF_RE = re.compile(r"/projects/(\d+)")
_SEARCHED_PAGE_RE = re.compile(r'"pageNumber"\s*:\s*(\d+)')
_ERROR_HEADING_RE = re.compile(
    r"\b(?:404|not\s+found|page\s+not\s+found|scheduled\s+maintenance|under\s+maintenance|"
    r"service\s+unavailable|temporarily\s+unavailable|access\s+denied)\b",
    re.IGNORECASE,
)

_HIRING_TYPE_LABELS: dict[str, str] = {
    "mid_career": "Full-time (Mid-career)",
    "newgrad": "New Graduate",
    "internship": "Internship",
    "part_time": "Part-time / Contract",
    "freelance": "Freelance",
    "side_job": "Side Job",
}


def _resolve_apollo_ref(
    node: Any,
    state: Mapping[str, Any],
) -> Mapping[str, Any] | None:
    if isinstance(node, Mapping):
        ref = node.get("__ref")
        if isinstance(ref, str) and ref in state and isinstance(state[ref], Mapping):
            return cast(Mapping[str, Any], state[ref])
        return node
    return None


def _format_wantedly_hiring_types(raw: Any) -> str | None:
    if not isinstance(raw, list):
        return clean_text(raw)
    labels: list[str] = []
    for item in raw:
        key = (
            clean_text(item.get("key") or item.get("name"))
            if isinstance(item, Mapping)
            else clean_text(item)
        )
        if not key:
            continue
        label = _HIRING_TYPE_LABELS.get(key.lower(), key.replace("_", " ").title())
        if label not in labels:
            labels.append(label)
    return ", ".join(labels) or None


def _extract_wantedly_work_arrangement(job_post: Mapping[str, Any]) -> str | None:
    tags = job_post.get("featureTags")
    if isinstance(tags, list):
        for tag in tags:
            text = (
                f"{tag.get('key', '')} {tag.get('name', '')} {tag.get('label', '')}"
                if isinstance(tag, Mapping)
                else str(tag or "")
            ).lower()
            if "full_remote" in text or "リモート" in text or "remote" in text:
                return "Remote"
    return None


def _extract_wantedly_apollo_state(
    next_data: Mapping[str, Any] | None,
) -> Mapping[str, Any] | None:
    """Safely traverse __NEXT_DATA__ props.pageProps.__apollo.graphqlGatewayInitialState."""
    current: Any = next_data
    for key in ("props", "pageProps", "__apollo", "graphqlGatewayInitialState"):
        if not isinstance(current, Mapping):
            return None
        current = current.get(key)
    return current if isinstance(current, Mapping) else None


def parse_wantedly_listing_html(
    raw_html: str,
    *,
    base_url: str = WANTEDLY_BASE_URL,
    page: int = 1,
    classification_id: str | None = None,
    classification_name: str | None = None,
) -> ListingPageResult:
    """Parse Wantedly /projects SSR HTML (__NEXT_DATA__ Apollo state + HTML fallback)."""
    cards: list[ListingCard] = []
    seen_ids: set[str] = set()
    total_count: int | None = None
    observed_page: int | None = None
    found_search_node = False

    next_data = extract_next_data(raw_html)
    if next_data is not None:
        gql = _extract_wantedly_apollo_state(next_data)
        if gql is not None:
            raw_root_query = gql.get("ROOT_QUERY")
            root_query: Mapping[str, Any] = (
                raw_root_query if isinstance(raw_root_query, Mapping) else {}
            )
            raw_index_node = root_query.get("projectIndexPageJobPostIndex")
            index_node: Mapping[str, Any] = (
                raw_index_node if isinstance(raw_index_node, Mapping) else {}
            )

            ordered_posts: list[Mapping[str, Any]] = []
            for key, val in index_node.items():
                if "searchedJobPosts" in str(key) and isinstance(val, Mapping):
                    found_search_node = True
                    page_match = _SEARCHED_PAGE_RE.search(str(key))
                    if page_match:
                        observed_page = int(page_match.group(1))
                    raw_total = val.get("totalCount")
                    if not isinstance(raw_total, bool) and isinstance(raw_total, (int, float)):
                        total_count = int(raw_total)
                    for entry in val.get("jobPosts") or []:
                        if not isinstance(entry, Mapping):
                            continue
                        resolved = _resolve_apollo_ref(entry.get("jobPost"), gql)
                        if resolved is not None:
                            ordered_posts.append(resolved)
                    break

            # Fallback to scanning JobPost:* keys directly only if the search root key is absent.
            if not ordered_posts and not found_search_node:
                for key, val in gql.items():
                    if str(key).startswith("JobPost:") and isinstance(val, Mapping):
                        ordered_posts.append(val)

            for post in ordered_posts:
                pid = clean_text(post.get("id"))
                title = clean_text(post.get("title"))
                if not pid or not title or pid in seen_ids:
                    continue
                seen_ids.add(pid)

                company = _resolve_apollo_ref(post.get("company"), gql) or {}
                company_name = clean_text(company.get("name"))
                desc_obj = post.get("detailDescription")
                description = (
                    clean_text(desc_obj.get("plainBody"))
                    if isinstance(desc_obj, Mapping)
                    else html_to_text(str(desc_obj or ""))
                )
                if isinstance(desc_obj, Mapping) and desc_obj.get("plainBody"):
                    description = str(desc_obj["plainBody"]).strip() or description

                raw_hiring_tokens = extract_raw_employment_tokens(post.get("hiringTypes"))
                occupation_name = clean_text(post.get("occupationName"))
                raw_card_data: dict[str, Any] = {
                    "occupation_name": occupation_name,
                    "total_entries_count": post.get("totalEntriesCount"),
                    "total_bookmarks_count": post.get("totalBookmarksCount"),
                }
                if raw_hiring_tokens:
                    raw_card_data["employment_types"] = raw_hiring_tokens
                cls_paths = merge_classification_paths(
                    "wantedly",
                    base_id=classification_id,
                    base_name=classification_name,
                    extra=[(None, occupation_name)] if occupation_name else (),
                )
                if cls_paths:
                    raw_card_data["source_classifications"] = cls_paths

                cards.append(
                    ListingCard(
                        source_job_id=pid,
                        source_url=f"{base_url.rstrip('/')}/projects/{pid}",
                        title=title,
                        company_name=company_name,
                        location="Hong Kong",
                        employment_type=_format_wantedly_hiring_types(post.get("hiringTypes")),
                        posted_date=clean_text(post.get("publishedAt")),
                        description=description,
                        source_classification_id=classification_id,
                        source_classification_name=classification_name,
                        work_arrangement=_extract_wantedly_work_arrangement(post),
                        raw_data=raw_card_data,
                        has_full_detail=False,
                    )
                )

    # HTML fallback if __NEXT_DATA__ wasn't present (never override an authoritative empty search).
    if not cards and not found_search_node:
        soup = BeautifulSoup(raw_html or "", "html.parser")
        for anchor in soup.find_all("a", href=_PROJECT_HREF_RE):
            href = str(anchor.get("href") or "").strip()
            match = _PROJECT_HREF_RE.search(href)
            if not match:
                continue
            pid = match.group(1)
            if pid in seen_ids:
                continue
            title = clean_text(anchor.get_text(" ", strip=True))
            if not title or len(title) < 4:
                continue
            seen_ids.add(pid)
            cards.append(
                ListingCard(
                    source_job_id=pid,
                    source_url=normalize_url(f"/projects/{pid}", base_url),
                    title=title,
                    location="Hong Kong",
                    source_classification_id=classification_id,
                    source_classification_name=classification_name,
                    has_full_detail=False,
                )
            )

    if total_count is not None:
        has_more = (page * WANTEDLY_PAGE_SIZE) < total_count and bool(cards)
    else:
        has_more = len(cards) >= WANTEDLY_PAGE_SIZE

    result = ListingPageResult(
        cards=cards,
        has_more=has_more,
        next_page=(page + 1) if has_more else None,
        total_count=total_count,
        observed_page=observed_page,
    )
    result.require_page("wantedly", page)
    return result


def _extract_wantedly_json_ld(raw_html: str) -> tuple[dict[str, Any] | None, dict[str, dict[str, Any]]]:
    """Extract JobPosting and @id->node index from Wantedly JSON-LD @graph."""
    if not raw_html or "ld+json" not in raw_html.lower():
        return None, {}
    soup = BeautifulSoup(raw_html, "html.parser")
    by_id: dict[str, dict[str, Any]] = {}
    job_posting: dict[str, Any] | None = None

    for script in soup.find_all("script", attrs={"type": re.compile(r"ld\+json", re.I)}):
        raw_text = (script.string or script.get_text() or "").strip()
        if not raw_text:
            continue
        try:
            parsed = json.loads(raw_text)
        except json.JSONDecodeError:
            continue
        nodes: list[Any] = []
        if isinstance(parsed, dict) and isinstance(parsed.get("@graph"), list):
            nodes.extend(parsed["@graph"])
        elif isinstance(parsed, list):
            nodes.extend(parsed)
        else:
            nodes.append(parsed)

        for node in nodes:
            if not isinstance(node, dict):
                continue
            node_id = node.get("@id")
            if isinstance(node_id, str) and node_id:
                by_id[node_id] = node
            node_type = node.get("@type")
            types = node_type if isinstance(node_type, list) else [node_type]
            if any(str(t or "").strip().lower() == "jobposting" for t in types):
                job_posting = node

    return job_posting, by_id


def parse_wantedly_detail_html(
    raw_html: str,
    *,
    source_url: str,
    fallback_card: Mapping[str, Any] | None = None,
) -> JobDetailData:
    """Parse Wantedly /projects/{id} detail HTML (JSON-LD @graph + Apollo + HTML fallback)."""
    card = fallback_card or {}
    match = _PROJECT_HREF_RE.search(source_url or "")
    fallback_id = (
        str(card.get("source_job_id") or "").strip()
        or (match.group(1) if match else stable_slug_id("wantedly", source_url))
    )
    fallback_title = clean_text(card.get("title")) or ""

    # Verify detail URL / JSON-LD identity before accepting Apollo or HTML fields.
    posting = select_detail_posting(
        raw_html,
        card=card,
        source_url=source_url,
        url_pattern=_PROJECT_HREF_RE,
    )

    # Also inspect __NEXT_DATA__ on detail page for rich title/company/description.
    apollo_title: str | None = None
    apollo_company: str | None = None
    apollo_desc: str | None = None
    apollo_hiring_types: Any = None
    apollo_occupation: str | None = None
    apollo_work_arrangement: str | None = None
    next_data = extract_next_data(raw_html)
    if next_data is not None:
        gql = _extract_wantedly_apollo_state(next_data)
        if gql is not None:
            job_posts = [
                val for key, val in gql.items()
                if str(key).startswith("JobPost:") and isinstance(val, Mapping)
            ]
            matched_post = next(
                (val for val in job_posts if clean_text(val.get("id")) == fallback_id),
                job_posts[0] if len(job_posts) == 1 else None,
            )
            if matched_post is not None:
                apollo_title = clean_text(matched_post.get("title"))
                comp = _resolve_apollo_ref(matched_post.get("company"), gql)
                if comp is not None:
                    apollo_company = clean_text(comp.get("name"))
                desc_obj = matched_post.get("detailDescription")
                if isinstance(desc_obj, Mapping) and desc_obj.get("plainBody"):
                    apollo_desc = str(desc_obj["plainBody"]).strip()
                apollo_hiring_types = matched_post.get("hiringTypes")
                apollo_occupation = clean_text(matched_post.get("occupationName"))
                apollo_work_arrangement = _extract_wantedly_work_arrangement(matched_post)

    _, graph_by_id = _extract_wantedly_json_ld(raw_html)
    if posting is not None:
        # Resolve @id reference in hiringOrganization (common on Wantedly @graph).
        resolved_posting = dict(posting)
        org = resolved_posting.get("hiringOrganization")
        if isinstance(org, Mapping) and "@id" in org and "name" not in org:
            ref_node = graph_by_id.get(str(org["@id"]))
            if ref_node is not None:
                resolved_posting["hiringOrganization"] = ref_node

        detail = parse_json_ld_to_detail(
            resolved_posting,
            fallback_id=fallback_id,
            fallback_url=source_url,
            fallback_title=fallback_title,
        )
        # Prefer card/Apollo full project title if JSON-LD uses a generic role title.
        resolved_title = apollo_title or fallback_title or detail.title
        resolved_company = (
            detail.company_name
            or apollo_company
            or clean_text(card.get("company_name"))
        )
        card_desc = str(card.get("description") or "").strip() or None
        desc_candidates = [
            d for d in (apollo_desc, detail.description, card_desc) if d
        ]
        resolved_desc = max(desc_candidates, key=len) if desc_candidates else None
        resolved_emp = (
            _format_wantedly_hiring_types(apollo_hiring_types)
            or detail.employment_type
            or clean_text(card.get("employment_type"))
        )
        raw_data = {**dict(card), **detail.raw_data}
        if apollo_occupation:
            raw_data["occupation_name"] = apollo_occupation
        emp_tokens = extract_raw_employment_tokens(
            apollo_hiring_types,
            posting.get("employmentType"),
            card.get("employment_types"),
            card.get("employment_type"),
        )
        if emp_tokens:
            raw_data["employment_types"] = emp_tokens
        cls_paths = merge_classification_paths(
            "wantedly",
            base_id=clean_text(card.get("source_classification_id")),
            base_name=clean_text(card.get("source_classification_name")),
            existing=card.get("source_classifications"),
            extra=[(None, apollo_occupation)] if apollo_occupation else (),
        )
        if cls_paths:
            raw_data["source_classifications"] = cls_paths
        return JobDetailData(
            source_job_id=fallback_id or detail.source_job_id,
            source_url=detail.source_url or source_url,
            title=resolved_title,
            description=resolved_desc,
            company_name=resolved_company,
            location=detail.location or clean_text(card.get("location")) or "Hong Kong",
            salary_range=detail.salary_range or clean_text(card.get("salary_range")),
            employment_type=resolved_emp,
            posted_date=detail.posted_date or clean_text(card.get("posted_date")),
            source_classification_id=clean_text(card.get("source_classification_id")),
            source_classification_name=clean_text(card.get("source_classification_name")),
            work_arrangement=(
                detail.work_arrangement
                or apollo_work_arrangement
                or clean_text(card.get("work_arrangement"))
            ),
            source_industry_label=(
                detail.source_industry_label
                or clean_text(card.get("source_industry_label"))
            ),
            raw_data=raw_data,
        )

    soup = BeautifulSoup(raw_html or "", "html.parser")
    h1 = soup.find("h1")
    h1_title = clean_text(h1.get_text(" ", strip=True)) if isinstance(h1, Tag) else None
    if h1_title and _ERROR_HEADING_RE.search(h1_title):
        h1_title = None
    extracted_desc = apollo_desc or extract_main_description(
        soup, selectors=(".project-description", "section")
    )
    if apollo_title is None and h1_title is None and extracted_desc is None:
        raise ValueError("wantedly detail page is missing job content")
    title = apollo_title or h1_title or fallback_title
    description = extracted_desc or (str(card.get("description") or "").strip() or None)
    raw_data = dict(card)
    if apollo_occupation:
        raw_data["occupation_name"] = apollo_occupation
    emp_tokens = extract_raw_employment_tokens(
        apollo_hiring_types,
        card.get("employment_types"),
        card.get("employment_type"),
    )
    if emp_tokens:
        raw_data["employment_types"] = emp_tokens
    cls_paths = merge_classification_paths(
        "wantedly",
        base_id=clean_text(card.get("source_classification_id")),
        base_name=clean_text(card.get("source_classification_name")),
        existing=card.get("source_classifications"),
        extra=[(None, apollo_occupation)] if apollo_occupation else (),
    )
    if cls_paths:
        raw_data["source_classifications"] = cls_paths
    return JobDetailData(
        source_job_id=fallback_id,
        source_url=source_url,
        title=title or fallback_title,
        description=description,
        company_name=apollo_company or clean_text(card.get("company_name")),
        location=clean_text(card.get("location")) or "Hong Kong",
        salary_range=clean_text(card.get("salary_range")),
        employment_type=(
            _format_wantedly_hiring_types(apollo_hiring_types)
            or clean_text(card.get("employment_type"))
        ),
        posted_date=clean_text(card.get("posted_date")),
        source_classification_id=clean_text(card.get("source_classification_id")),
        source_classification_name=clean_text(card.get("source_classification_name")),
        work_arrangement=apollo_work_arrangement or clean_text(card.get("work_arrangement")),
        source_industry_label=clean_text(card.get("source_industry_label")),
        raw_data=raw_data,
    )


class WantedlyHKConnector(BaseSourceConnector):
    """Direct HTTP connector for Wantedly Hong Kong listings."""

    source_site = "wantedly"
    allowed_hosts = ("wantedly.com",)

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="occupation" if occ else "keyword",
                search_term=keyword,
                country_code="HK",
            )
            for native_id, label, keyword, occ in WANTEDLY_HK_CATEGORIES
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
        native_id = str(target.get("native_id") or "all_hk").strip()
        classification_id = str(
            target.get("classification_id") or f"{self.source_site}:{native_id}"
        )
        classification_name = str(target.get("classification_name") or native_id)
        page_num = max(1, int(page))

        keyword = str(target.get("search_term") or "").strip()
        occupation_type: str | None = None
        for cat_id, _label, cat_kw, cat_occ in WANTEDLY_HK_CATEGORIES:
            if cat_id == native_id:
                if not keyword:
                    keyword = cat_kw
                occupation_type = cat_occ
                break
        if not keyword:
            keyword = "Hong Kong"

        params: dict[str, Any] = {
            "new": "true",
            "keywords": keyword,
            "order": "recent",
            "page": page_num,
        }
        if occupation_type:
            params["occupationTypes"] = occupation_type

        raw_html, final_url = await self.get_html(
            client,
            WANTEDLY_PROJECTS_URL,
            params=params,
        )
        if page_num > 1 and final_url:
            fin_split = urlsplit(final_url)
            fin_pages = parse_qs(fin_split.query).get("page") or []
            if fin_split.path.rstrip("/") != "/projects" or str(page_num) not in fin_pages:
                return ListingPageResult(cards=[], has_more=False, next_page=None)
        return await run_worker_io(
            parse_wantedly_listing_html,
            raw_html,
            base_url=WANTEDLY_BASE_URL,
            page=page_num,
            classification_id=classification_id,
            classification_name=classification_name,
        )

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: Any = None,
    ) -> JobDetailData:
        del browser_runner
        source_url = str(
            card.get("source_url") or card.get("canonical_job_url") or ""
        ).strip()
        if not source_url:
            job_id = str(card.get("source_job_id") or "").strip()
            if not job_id:
                raise ValueError("wantedly card is missing source_url and source_job_id")
            safe_job_id = validate_safe_path_segment(job_id, label="wantedly source_job_id")
            source_url = f"{WANTEDLY_BASE_URL}/projects/{safe_job_id}"
        source_url = self.validate_request_url(source_url)
        raw_html, final_url = await self.get_html(client, source_url)
        return await run_worker_io(
            parse_wantedly_detail_html,
            raw_html,
            source_url=final_url or source_url,
            fallback_card=card,
        )
