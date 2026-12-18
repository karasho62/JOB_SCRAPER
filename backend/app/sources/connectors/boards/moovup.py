"""Moovup Hong Kong connector (public anonymous token + /v2/seeker GraphQL API)."""

from __future__ import annotations

from collections.abc import Mapping
import math
from typing import Any
from urllib.parse import quote
from weakref import WeakKeyDictionary

import httpx

from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    DEFAULT_HTTP_HEADERS,
    BaseSourceConnector,
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    clean_text,
    detect_waf_or_block,
    html_to_text,
)
from app.sources.connectors.boards._evidence_helpers import (
    extract_raw_employment_tokens,
    merge_classification_paths,
)

MOOVUP_API_BASE = "https://api.moovup.com/v2"
MOOVUP_ANON_URL = f"{MOOVUP_API_BASE}/create-anonymous"
MOOVUP_GRAPHQL_URL = f"{MOOVUP_API_BASE}/seeker"
MOOVUP_WEB_BASE = "https://moovup.com/hk"
MOOVUP_PAGE_SIZE = 20

MOOVUP_HK_CATEGORIES: tuple[tuple[str, str, str | None, str | None], ...] = (
    # (native_id, label, employment_filter, search_term)
    ("all_hk", "All Hong Kong Frontline Jobs", None, None),
    ("full_time", "Full-Time Jobs", "FullTime", None),
    ("part_time", "Part-Time Jobs", "PartTime", None),
    ("temp", "Temporary / Casual Jobs", "Temp", None),
    ("fnb_catering", "Food & Beverage / Catering", None, "餐飲"),
    ("retail_sales", "Retail & Sales", None, "零售"),
    ("logistics_warehouse", "Logistics & Warehouse", None, "倉務"),
    ("driver_delivery", "Driver & Delivery", None, "司機"),
    ("customer_service", "Customer Service", None, "客戶服務"),
    ("office_admin", "Office & Admin Clerk", None, "文員"),
    ("cleaning_security", "Cleaning & Property Security", None, "保安"),
)

_MOOVUP_SEARCH_QUERY = """
query QueryJobs(
  $employment: [Employment]
  $limit: Int
  $offset: Int
  $term: String
) {
  job_search(
    employment: $employment
    limit: $limit
    offset: $offset
    term: $term
  ) {
    total
    result {
      _id
      job_name
      employment
      from_hourly_rate
      to_hourly_rate
      from_monthly_rate
      to_monthly_rate
      address {
        district_name
        district_short_code
      }
      company {
        name
      }
      slug {
        locale
        value
      }
    }
  }
}
"""

_MOOVUP_DETAIL_QUERY = """
query GetJobsByIDs($ids: [ID]) {
  get_jobs(_id: $ids) {
    _id
    published_at
    job_name
    job_description
    employment
    from_hourly_rate
    to_hourly_rate
    from_monthly_rate
    to_monthly_rate
    address {
      address
      district_name
      district_short_code
    }
    company {
      _id
      name
      about
    }
    job_types {
      category
      name
      short_code
    }
    allowances {
      name
      description
    }
    slug {
      locale
      value
    }
  }
}
"""

_EMPLOYMENT_DISPLAY: dict[str, str] = {
    "fulltime": "Full-time",
    "parttime": "Part-time",
    "temp": "Temporary",
}


def _format_moovup_salary(job: Mapping[str, Any]) -> str | None:
    def _to_float(raw: Any) -> float | None:
        if raw is None or isinstance(raw, (bool, Mapping, list, tuple)):
            return None
        try:
            num = float(raw)
        except (TypeError, ValueError):
            return None
        return num if math.isfinite(num) else None

    def _fmt_range(lo: Any, hi: Any, unit: str) -> str | None:
        lo_val = _to_float(lo)
        hi_val = _to_float(hi)
        if lo_val is not None and lo_val <= 0:
            lo_val = None
        if hi_val is not None and hi_val <= 0:
            hi_val = None
        if lo_val is None and hi_val is None:
            return None
        if lo_val is not None and hi_val is not None and lo_val > hi_val:
            return None
        if lo_val is not None and hi_val is not None and lo_val != hi_val:
            return f"HKD {int(round(lo_val)):,} - {int(round(hi_val)):,} {unit}"
        val = lo_val if lo_val is not None else hi_val
        return f"HKD {int(round(val)):,} {unit}" if val is not None else None

    monthly = _fmt_range(
        job.get("from_monthly_rate"),
        job.get("to_monthly_rate"),
        "per month",
    )
    if monthly:
        return monthly
    return _fmt_range(
        job.get("from_hourly_rate"),
        job.get("to_hourly_rate"),
        "per hour",
    )


def _format_moovup_location(job: Mapping[str, Any]) -> str:
    addresses = job.get("address")
    if isinstance(addresses, Mapping):
        addresses = [addresses]
    if isinstance(addresses, list):
        districts: list[str] = []
        for addr in addresses:
            if not isinstance(addr, Mapping):
                continue
            district = clean_text(addr.get("district_name")) or clean_text(addr.get("address"))
            if district and district not in districts:
                districts.append(district)
        if districts:
            return ", ".join(districts[:3])
    return "Hong Kong"


def _build_moovup_job_url(job_id: str, slugs: Any) -> str:
    chosen_slug: str | None = None
    if isinstance(slugs, list):
        for entry in slugs:
            if isinstance(entry, Mapping) and str(entry.get("locale") or "").lower() == "en":
                val = str(entry.get("value") or "").strip()
                if val:
                    chosen_slug = val
                    break
        if not chosen_slug:
            for entry in slugs:
                if isinstance(entry, Mapping):
                    val = str(entry.get("value") or "").strip()
                    if val:
                        chosen_slug = val
                        break
    if chosen_slug:
        return f"{MOOVUP_WEB_BASE}/en/job/{quote(chosen_slug, safe='-')}/{job_id}/"
    return f"{MOOVUP_WEB_BASE}/job/{job_id}"


def _format_moovup_employment(value: Any) -> str | None:
    raw = clean_text(value)
    if not raw:
        return None
    return _EMPLOYMENT_DISPLAY.get(raw.lower(), raw)


def _graphql_data(payload: Mapping[str, Any]) -> Mapping[str, Any]:
    # GraphQL can report a failed resolver alongside HTTP 200 and partial
    # data. Do not turn that into an empty final page or a successful detail.
    if payload.get("errors"):
        raise ValueError("Moovup GraphQL reported errors")
    data = payload.get("data", payload)
    if not isinstance(data, Mapping):
        raise ValueError("Moovup GraphQL response is missing data")
    return data


def parse_moovup_search_payload(
    payload: Mapping[str, Any],
    *,
    page: int = 1,
    page_size: int = MOOVUP_PAGE_SIZE,
    classification_id: str | None = None,
    classification_name: str | None = None,
) -> ListingPageResult:
    """Parse Moovup GraphQL job_search response into ListingPageResult."""
    job_search = _graphql_data(payload).get("job_search")
    if not isinstance(job_search, Mapping) or not isinstance(job_search.get("result"), list):
        raise ValueError("Moovup GraphQL response is missing search results")
    items = job_search["result"]

    cards: list[ListingCard] = []
    seen_ids: set[str] = set()
    for item in items:
        if not isinstance(item, Mapping):
            continue
        title = clean_text(item.get("job_name"))
        if not title:
            continue
        job_id = clean_text(item.get("_id"))
        if not job_id or job_id in seen_ids:
            continue
        seen_ids.add(job_id)

        raw_company = item.get("company")
        company: Mapping[str, Any] = raw_company if isinstance(raw_company, Mapping) else {}
        source_url = _build_moovup_job_url(job_id, item.get("slug"))

        raw_emp = clean_text(item.get("employment"))
        emp_tokens = extract_raw_employment_tokens(item.get("employment"))
        raw_card_data: dict[str, Any] = {
            "moovup_id": job_id,
            "employment_raw": raw_emp,
            "from_monthly_rate": item.get("from_monthly_rate"),
            "to_monthly_rate": item.get("to_monthly_rate"),
            "from_hourly_rate": item.get("from_hourly_rate"),
            "to_hourly_rate": item.get("to_hourly_rate"),
        }
        if emp_tokens:
            raw_card_data["employment_types"] = emp_tokens
        cls_paths = merge_classification_paths(
            "moovup",
            base_id=classification_id,
            base_name=classification_name,
        )
        if cls_paths:
            raw_card_data["source_classifications"] = cls_paths

        cards.append(
            ListingCard(
                source_job_id=job_id,
                source_url=source_url,
                title=title,
                company_name=clean_text(company.get("name")),
                location=_format_moovup_location(item),
                salary_range=_format_moovup_salary(item),
                employment_type=_format_moovup_employment(item.get("employment")),
                source_classification_id=classification_id,
                source_classification_name=classification_name,
                raw_data=raw_card_data,
                has_full_detail=False,
            )
        )

    raw_total = job_search.get("total")
    total_count = (
        int(raw_total)
        if not isinstance(raw_total, bool)
        and isinstance(raw_total, (int, float))
        and math.isfinite(float(raw_total))
        else None
    )
    offset = max(0, (page - 1) * page_size)
    if not cards and (items or (total_count is not None and total_count > offset)):
        raise ValueError("Moovup returned no usable postings for a non-empty search page")
    # Pagination advances by raw API slots, even when two cards have the same ID.
    if total_count is not None:
        has_more = offset + len(items) < total_count and bool(cards)
    else:
        has_more = len(items) >= page_size

    return ListingPageResult(
        cards=cards,
        has_more=has_more,
        next_page=(page + 1) if has_more else None,
        total_count=total_count,
    )


def parse_moovup_detail_payload(
    payload: Mapping[str, Any],
    *,
    source_url: str | None = None,
    fallback_card: Mapping[str, Any] | None = None,
) -> JobDetailData:
    """Parse Moovup GraphQL get_jobs response into JobDetailData."""
    card = fallback_card or {}
    data = _graphql_data(payload)
    jobs = data.get("get_jobs", [data])
    expected = str(card.get("source_job_id") or "").strip()
    if not isinstance(jobs, list):
        raise ValueError("Moovup GraphQL response is missing detail results")
    matches = [
        job for job in jobs
        if isinstance(job, Mapping) and clean_text(job.get("_id"))
        and (not expected or clean_text(job.get("_id")) == expected)
    ]
    if len(matches) != 1 or not clean_text(matches[0].get("job_name")):
        raise ValueError("Moovup detail did not identify one matching posting")
    item = matches[0]
    job_id = str(item["_id"]).strip()
    resolved_url = (
        source_url
        or str(card.get("source_url") or "").strip()
        or _build_moovup_job_url(job_id, item.get("slug"))
    )
    raw_company = item.get("company")
    company: Mapping[str, Any] = raw_company if isinstance(raw_company, Mapping) else {}
    raw_job_types = item.get("job_types")
    job_types: list[Any] = raw_job_types if isinstance(raw_job_types, list) else []
    categories = list(
        dict.fromkeys(
            cat
            for jt in job_types
            if isinstance(jt, Mapping) and (cat := clean_text(jt.get("category")))
        )
    )
    industry_label = ", ".join(categories) or clean_text(
        card.get("source_industry_label")
    )

    desc_parts: list[str] = []
    main_desc = html_to_text(str(item.get("job_description") or ""))
    if main_desc:
        desc_parts.append(main_desc)
    raw_allowances = item.get("allowances")
    allowances: list[Any] = raw_allowances if isinstance(raw_allowances, list) else []
    allowance_lines = [
        f"{clean_text(a.get('name'))}: {clean_text(a.get('description'))}"
        if clean_text(a.get("description"))
        else str(clean_text(a.get("name")))
        for a in allowances
        if isinstance(a, Mapping) and clean_text(a.get("name"))
    ]
    if allowance_lines:
        desc_parts.append("Allowances:\n- " + "\n- ".join(allowance_lines))
    about = html_to_text(str(company.get("about") or ""))
    if about:
        desc_parts.append(f"About Company:\n{about}")

    raw_emp = clean_text(item.get("employment"))
    emp_tokens = extract_raw_employment_tokens(
        raw_emp,
        card.get("employment_types"),
        card.get("employment_type"),
    )
    extra_job_type_paths: list[tuple[str | None, str | None]] = []
    for jt in job_types:
        if not isinstance(jt, Mapping):
            continue
        jt_code = clean_text(jt.get("short_code"))
        jt_name = clean_text(jt.get("name")) or clean_text(jt.get("category"))
        if jt_code or jt_name:
            extra_job_type_paths.append((jt_code, jt_name))
    cls_paths = merge_classification_paths(
        "moovup",
        base_id=clean_text(card.get("source_classification_id")),
        base_name=clean_text(card.get("source_classification_name")),
        existing=card.get("source_classifications"),
        extra=extra_job_type_paths,
    )
    raw_detail_data: dict[str, Any] = {
        **dict(card),
        "source_company_id": clean_text(company.get("_id")),
        "job_types": [dict(jt) for jt in job_types if isinstance(jt, Mapping)],
    }
    if raw_emp:
        raw_detail_data["employment_raw"] = raw_emp
    if emp_tokens:
        raw_detail_data["employment_types"] = emp_tokens
    if cls_paths:
        raw_detail_data["source_classifications"] = cls_paths

    return JobDetailData(
        source_job_id=job_id,
        source_url=resolved_url,
        title=clean_text(item.get("job_name")) or clean_text(card.get("title")) or "",
        description="\n\n".join(desc_parts) or html_to_text(card.get("description")),
        company_name=clean_text(company.get("name")) or clean_text(card.get("company_name")),
        location=_format_moovup_location(item) or clean_text(card.get("location")) or "Hong Kong",
        salary_range=_format_moovup_salary(item) or clean_text(card.get("salary_range")),
        employment_type=(
            _format_moovup_employment(item.get("employment"))
            or clean_text(card.get("employment_type"))
        ),
        posted_date=clean_text(item.get("published_at")) or clean_text(card.get("posted_date")),
        source_classification_id=clean_text(card.get("source_classification_id")),
        source_classification_name=clean_text(card.get("source_classification_name")),
        source_industry_label=industry_label,
        raw_data=raw_detail_data,
    )


class MoovupConnector(BaseSourceConnector):
    """Direct HTTP GraphQL connector for Moovup Hong Kong."""

    source_site = "moovup"
    allowed_hosts = ("moovup.com",)

    def __init__(self, *, anonymous_token: str | None = None) -> None:
        self._initial_token = anonymous_token
        self._anonymous_tokens: WeakKeyDictionary[httpx.AsyncClient, str] = WeakKeyDictionary()

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="employment" if emp else ("keyword" if term else "all"),
                search_term=term,
                country_code="HK",
            )
            for native_id, label, emp, term in MOOVUP_HK_CATEGORIES
        )

    def _base_api_headers(self) -> dict[str, str]:
        return {
            **DEFAULT_HTTP_HEADERS,
            "Accept": "application/json, text/plain, */*",
            "Content-Type": "application/json",
            "Origin": "https://moovup.com",
            "Referer": "https://moovup.com/hk/en/find-jobs/",
        }

    async def _ensure_anonymous_token(
        self,
        client: httpx.AsyncClient,
        *,
        force_refresh: bool = False,
    ) -> str:
        cached = self._anonymous_tokens.get(client, self._initial_token)
        if cached and not force_refresh:
            return cached
        anon_url = self.validate_request_url(MOOVUP_ANON_URL)
        response = await client.post(
            anon_url,
            json={},
            headers=self._base_api_headers(),
            follow_redirects=True,
        )
        final_url = str(response.url)
        self.validate_request_url(final_url, label="moovup redirect URL")
        blocked = detect_waf_or_block(
            source_site=self.source_site,
            status_code=response.status_code,
            url=final_url,
            body=response.text,
            headers=response.headers,
        )
        if blocked is not None:
            raise blocked
        response.raise_for_status()
        payload = await run_worker_io(response.json)
        token = (
            str(payload.get("access_token") or payload.get("token") or "").strip()
            if isinstance(payload, Mapping)
            else ""
        )
        if not token:
            raise RuntimeError("Moovup create-anonymous returned no access_token")
        self._anonymous_tokens[client] = token
        return token

    async def _post_graphql(
        self,
        client: httpx.AsyncClient,
        query: str,
        variables: Mapping[str, Any],
    ) -> Mapping[str, Any]:
        for attempt in range(2):
            token = await self._ensure_anonymous_token(
                client,
                force_refresh=(attempt > 0),
            )
            headers = {
                **self._base_api_headers(),
                "Authorization": f"Bearer {token}",
            }
            gql_url = self.validate_request_url(MOOVUP_GRAPHQL_URL)
            response = await client.post(
                gql_url,
                json={"query": query, "variables": dict(variables)},
                headers=headers,
                follow_redirects=True,
            )
            if response.status_code == 401 and attempt == 0:
                self._anonymous_tokens[client] = ""
                continue
            final_url = str(response.url)
            self.validate_request_url(final_url, label="moovup redirect URL")
            blocked = detect_waf_or_block(
                source_site=self.source_site,
                status_code=response.status_code,
                url=final_url,
                body=response.text,
                headers=response.headers,
            )
            if blocked is not None:
                raise blocked
            response.raise_for_status()
            payload = await run_worker_io(response.json)
            if not isinstance(payload, Mapping):
                raise RuntimeError("Moovup GraphQL returned non-mapping payload")
            return payload
        raise RuntimeError("Moovup GraphQL authentication failed after refresh")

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

        employment_filter: str | None = None
        search_term = str(target.get("search_term") or "").strip() or None
        for cat_id, _label, emp, term in MOOVUP_HK_CATEGORIES:
            if cat_id == native_id:
                employment_filter = emp
                if not search_term:
                    search_term = term
                break

        variables: dict[str, Any] = {
            "limit": MOOVUP_PAGE_SIZE,
            "offset": (page_num - 1) * MOOVUP_PAGE_SIZE,
        }
        if employment_filter:
            variables["employment"] = [employment_filter]
        if search_term:
            variables["term"] = search_term

        payload = await self._post_graphql(client, _MOOVUP_SEARCH_QUERY, variables)
        return await run_worker_io(
            parse_moovup_search_payload,
            payload,
            page=page_num,
            page_size=MOOVUP_PAGE_SIZE,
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
        job_id = str(card.get("source_job_id") or "").strip()
        source_url = str(
            card.get("source_url") or card.get("canonical_job_url") or ""
        ).strip()
        if not job_id:
            raise ValueError("moovup card is missing source_job_id")
        payload = await self._post_graphql(
            client,
            _MOOVUP_DETAIL_QUERY,
            {"ids": [job_id]},
        )
        return await run_worker_io(
            parse_moovup_detail_payload,
            payload,
            source_url=source_url or None,
            fallback_card=card,
        )
