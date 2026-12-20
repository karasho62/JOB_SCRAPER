from __future__ import annotations

import json
import re
from html import unescape
from typing import Any

from app.utils.run_metrics import timed
from app.job_intelligence.foundation import Provenance
from app.job_intelligence.source_attributes.adapters import SeekSourceEvidenceAdapter
from app.sources.seek.config import (
    JOBSDB_HK_CONFIG,
    SeekSiteConfig,
    get_seek_site_config,
)
from app.utils.time import utc_now


def transform_seek_job(
    raw_job: dict[str, Any],
    *,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
) -> dict[str, Any]:
    """Transform one raw SEEK v5 search item into a normalized listing dict."""
    config = get_seek_site_config(site_config)
    advertiser = raw_job.get("advertiser") or {}
    if not isinstance(advertiser, dict):
        advertiser = {}
    raw_locations = raw_job.get("locations")
    locations = raw_locations if isinstance(raw_locations, list) and raw_locations else [{}]
    first_location = locations[0] if isinstance(locations[0], dict) else {}
    raw_classifications = raw_job.get("classifications")
    classifications = (
        raw_classifications
        if isinstance(raw_classifications, list) and raw_classifications
        else [{}]
    )
    first_classification = (
        classifications[0] if isinstance(classifications[0], dict) else {}
    )
    work_arrangements_container = raw_job.get("workArrangements") or {}
    raw_work_arrangements = (
        work_arrangements_container.get("data")
        if isinstance(work_arrangements_container, dict)
        else None
    )
    work_arrangements = (
        raw_work_arrangements if isinstance(raw_work_arrangements, list) else []
    )
    branding = raw_job.get("branding") or {}
    if not isinstance(branding, dict):
        branding = {}

    source_attribute_evidence = SeekSourceEvidenceAdapter(
        source_site=config.source_site
    ).extract(
        raw_job,
        provenance=Provenance(
            method=f"{config.source_site}-listing-payload",
            source_site=config.source_site,
            evidence_refs=(
                {
                    "kind": "listing-payload",
                    "source_job_id": str(raw_job.get("id") or ""),
                },
            ),
            captured_at=utc_now(),
        ),
    )

    country_code = (
        str(first_location.get("countryCode") or "").strip().upper()
        or config.country_code
    )

    return {
        "source_site": config.source_site,
        "external_id": raw_job.get("id"),
        "title": raw_job.get("title"),
        "company_name": raw_job.get("companyName"),
        "advertiser_id": advertiser.get("id"),
        "advertiser_name": advertiser.get("description"),
        "bullet_points": raw_job.get("bulletPoints", []),
        "location": first_location.get("label"),
        "country_code": country_code,
        "salary_label": raw_job.get("salaryLabel"),
        "listing_date": raw_job.get("listingDate"),
        "listing_date_display": raw_job.get("listingDateDisplay"),
        "teaser": raw_job.get("teaser"),
        "work_types": raw_job.get("workTypes", []),
        "work_arrangements": [
            arr.get("label", {}).get("text")
            for arr in work_arrangements
            if isinstance(arr, dict)
            and isinstance(arr.get("label"), dict)
            and arr.get("label", {}).get("text")
        ],
        "classification_id": (
            first_classification.get("classification", {}).get("id")
            if isinstance(first_classification.get("classification"), dict)
            else None
        ),
        "classification_name": (
            first_classification.get("classification", {}).get("description")
            if isinstance(first_classification.get("classification"), dict)
            else None
        ),
        "logo_url": branding.get("serpLogoUrl"),
        "source_attribute_evidence": source_attribute_evidence.to_payload(),
    }


@timed("parse")
def parse_seek_search_response(
    payload: dict[str, Any],
    *,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
) -> dict[str, Any]:
    """Parse one SEEK APAC v5 listing response payload."""
    config = get_seek_site_config(site_config)
    jobs = payload.get("data") or []
    transformed = [
        transform_seek_job(job, site_config=config)
        for job in jobs
        if isinstance(job, dict)
    ]
    return {
        "source_site": config.source_site,
        "total_count": payload.get("totalCount", 0),
        "jobs": transformed,
        "raw_data": payload,
    }


_REDUX_ASSIGNMENT = re.compile(r'\bwindow\.SEEK_REDUX_DATA\s*=\s*(?=\{\s*["}])')


def extract_seek_redux_data(page_html: str) -> dict[str, Any] | None:
    """Extract the embedded `window.SEEK_REDUX_DATA` JSON object from detail HTML."""
    # A reference or empty initialization can precede the actual assignment.
    # Keep the first nonempty payload, including on an identity mismatch.
    empty: dict[str, Any] | None = None
    decoder = json.JSONDecoder()
    for assignment in _REDUX_ASSIGNMENT.finditer(page_html):
        try:
            payload, _ = decoder.raw_decode(page_html, assignment.end())
        except (ValueError, RecursionError):
            return None
        if not isinstance(payload, dict):
            return None
        if payload:
            return payload
        empty = payload
    return empty


def parse_seek_detail_redux_data(
    redux_data: dict[str, Any],
    job_id: str,
    *,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
) -> dict[str, Any] | None:
    """Parse one SEEK APAC `window.SEEK_REDUX_DATA` job detail payload."""
    config = get_seek_site_config(site_config)
    try:
        job_details_container = redux_data.get("jobdetails")
        result = (
            job_details_container.get("result")
            if isinstance(job_details_container, dict)
            else None
        )
        job = result.get("job") if isinstance(result, dict) else None

        if not job or not isinstance(job, dict):
            return None

        embedded_id = str(job.get("id") or "").strip()
        if embedded_id and embedded_id != str(job_id).strip():
            # A redirect or stale tab must never be published under another ID.
            return None

        tracking = job.get("tracking", {})
        classification_info = (
            tracking.get("classificationInfo", {})
            if isinstance(tracking, dict)
            else {}
        )
        content_html = job.get("content", "")
        listed_at = job.get("listedAt", {})
        listing_date = (
            listed_at.get("dateTimeUtc") if isinstance(listed_at, dict) else None
        )
        expires_at = job.get("expiresAt", {})
        expiry_date = (
            expires_at.get("dateTimeUtc") if isinstance(expires_at, dict) else None
        )
        work_types = job.get("workTypes", {})
        work_type = (
            work_types.get("label", "") if isinstance(work_types, dict) else ""
        )
        location = job.get("location", {})
        location_label = (
            location.get("label", "") if isinstance(location, dict) else ""
        )
        raw_country_code = (
            location.get("countryCode") if isinstance(location, dict) else None
        )
        country_code = (
            str(raw_country_code or "").strip().upper() or config.country_code
        )
        advertiser = job.get("advertiser", {})
        advertiser_id = (
            advertiser.get("id", "") if isinstance(advertiser, dict) else ""
        )
        advertiser_name = (
            advertiser.get("name", "") if isinstance(advertiser, dict) else ""
        )

        source_attribute_evidence = SeekSourceEvidenceAdapter(
            source_site=config.source_site
        ).extract(
            {
                "classifications": [
                    {
                        "classification": {
                            "id": classification_info.get("classificationId"),
                            "description": classification_info.get("classification"),
                        },
                        "subclassification": {
                            "id": classification_info.get("subClassificationId"),
                            "description": classification_info.get("subClassification"),
                        },
                    }
                ],
                "workTypes": [work_type] if work_type else [],
            },
            provenance=Provenance(
                method=f"{config.source_site}-detail-payload",
                source_site=config.source_site,
                evidence_refs=(
                    {
                        "kind": "detail-payload",
                        "source_job_id": job_id,
                    },
                ),
                captured_at=utc_now(),
            ),
        )

        return {
            "source_site": config.source_site,
            "source_job_id": job_id,
            "jobsdb_id": job_id,
            "title": job.get("title", ""),
            "abstract": job.get("abstract", ""),
            "description_html": unescape(content_html) if content_html else "",
            "classification_id": classification_info.get("classificationId"),
            "classification": classification_info.get("classification"),
            "subclassification_id": classification_info.get("subClassificationId"),
            "subclassification": classification_info.get("subClassification"),
            "location": location_label,
            "country_code": country_code,
            "work_type": work_type,
            "salary": job.get("salary"),
            "listing_date": listing_date,
            "expiry_date": expiry_date,
            "is_expired": job.get("isExpired", False),
            "advertiser_id": advertiser_id,
            "advertiser_name": advertiser_name,
            "status": job.get("status", ""),
            "scraped_at": utc_now().isoformat(),
            "source_attribute_evidence": source_attribute_evidence.to_payload(),
        }
    except (KeyError, TypeError):
        return None


@timed("parse")
def parse_seek_detail_page(
    page_html: str,
    *,
    job_id: str,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
) -> dict[str, Any] | None:
    """Extract and parse a SEEK APAC job detail page HTML."""
    redux_data = extract_seek_redux_data(page_html)
    if not redux_data:
        return None
    return parse_seek_detail_redux_data(redux_data, job_id, site_config=site_config)


_TOTAL_COUNT_NUMBER_RE = re.compile(r"(\d[\d,]*)")


def _resolve_apollo_ref(value: Any, cache: dict[str, Any]) -> Any:
    if isinstance(value, dict) and isinstance(value.get("__ref"), str):
        return cache.get(value["__ref"], value)
    return value


def _first_prefixed_str(mapping: Any, prefix: str) -> str | None:
    if not isinstance(mapping, dict):
        return None
    direct = mapping.get(prefix)
    if isinstance(direct, str) and direct.strip():
        return direct.strip()
    needle = f"{prefix}("
    for key, value in mapping.items():
        if str(key).startswith(needle) and isinstance(value, str) and value.strip():
            return value.strip()
    return None


def parse_seek_total_count_text(text: str | None) -> int | None:
    """Parse an integer total job count from a SEEK listing heading like '3,705 ... jobs'."""
    raw = str(text or "").strip()
    if not raw:
        return None
    match = _TOTAL_COUNT_NUMBER_RE.search(raw)
    if not match:
        return None
    try:
        return int(match.group(1).replace(",", ""))
    except ValueError:
        return None


def normalize_seek_apollo_job_v7(
    raw_job: dict[str, Any],
    *,
    cache: dict[str, Any],
    classification_id: int | None = None,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
) -> dict[str, Any] | None:
    """Normalize a SEEK Apollo `JobSearchV7Job` cache entry into v5-compatible listing dict."""
    config = get_seek_site_config(site_config)
    job = _resolve_apollo_ref(raw_job, cache)
    if not isinstance(job, dict):
        return None
    job_id = str(job.get("id") or "").strip()
    if not job_id:
        return None

    advertiser_raw = _resolve_apollo_ref(job.get("advertiser"), cache)
    advertiser = advertiser_raw if isinstance(advertiser_raw, dict) else {}
    org_raw = _resolve_apollo_ref(job.get("organisation"), cache)
    organisation = org_raw if isinstance(org_raw, dict) else {}
    advertiser_name = str(advertiser.get("name") or "").strip() or None
    org_name = str(organisation.get("name") or "").strip() or None
    company_name = advertiser_name or org_name

    loc_raw = _resolve_apollo_ref(job.get("location"), cache)
    location = loc_raw if isinstance(loc_raw, dict) else {}
    loc_label = None
    display_name = location.get("displayName")
    if isinstance(display_name, dict) and isinstance(display_name.get("text"), str):
        loc_label = display_name["text"].strip() or None
    if not loc_label:
        hierarchy = location.get("seoHierarchy")
        if isinstance(hierarchy, list) and hierarchy:
            first_node = hierarchy[0]
            if isinstance(first_node, dict):
                ctx_name = first_node.get("contextualName")
                if isinstance(ctx_name, dict) and isinstance(ctx_name.get("text"), str):
                    loc_label = ctx_name["text"].strip() or None
    country_code = str(location.get("countryCode") or "").strip().upper() or config.country_code

    raw_categories = job.get("categories") or []
    resolved_categories: list[dict[str, str]] = []
    for item in raw_categories:
        cat = _resolve_apollo_ref(item, cache)
        if not isinstance(cat, dict):
            continue
        cat_id = str(cat.get("id") or "").strip()
        cat_label = _first_prefixed_str(cat, "label") or ""
        if cat_id or cat_label:
            resolved_categories.append({"id": cat_id, "description": cat_label})

    main_cat: dict[str, str] | None = None
    sub_cat: dict[str, str] | None = None
    target_cat_id = str(classification_id) if classification_id is not None else None
    if resolved_categories:
        if target_cat_id:
            for entry in resolved_categories:
                if entry["id"] == target_cat_id:
                    main_cat = entry
                elif sub_cat is None:
                    sub_cat = entry
        if main_cat is None:
            main_cat = resolved_categories[-1]
            if len(resolved_categories) > 1:
                sub_cat = resolved_categories[0]

    classifications_payload: list[dict[str, Any]] = []
    if main_cat is not None:
        cls_item: dict[str, Any] = {"classification": main_cat}
        if sub_cat is not None and sub_cat != main_cat:
            cls_item["subclassification"] = sub_cat
        classifications_payload.append(cls_item)

    raw_cjs = job.get("cjs")
    cjs: dict[str, Any] = raw_cjs if isinstance(raw_cjs, dict) else {}
    work_types: list[str] = []
    for wt in cjs.get("workTypes") or []:
        wt_name = _first_prefixed_str(wt, "name")
        if wt_name:
            work_types.append(wt_name)

    arrangements_data: list[dict[str, Any]] = []
    for item in job.get("workArrangements") or []:
        arr = _resolve_apollo_ref(item, cache)
        if not isinstance(arr, dict):
            continue
        arr_label = arr.get("label")
        text = arr_label.get("text") if isinstance(arr_label, dict) else None
        if isinstance(text, str) and text.strip():
            arrangements_data.append({"label": {"text": text.strip()}})

    raw_cjs_salary = cjs.get("salary")
    cjs_salary: dict[str, Any] = raw_cjs_salary if isinstance(raw_cjs_salary, dict) else {}
    raw_public_salary = job.get("salary")
    public_salary: dict[str, Any] = raw_public_salary if isinstance(raw_public_salary, dict) else {}
    salary_label = str(cjs_salary.get("displayValue") or "").strip() or None
    if salary_label is None and not bool(cjs_salary.get("hideSalary")):
        s_min = public_salary.get("min")
        s_max = public_salary.get("max")
        s_cur = str(public_salary.get("currency") or "").strip()
        s_period = str(public_salary.get("period") or "").strip()
        if isinstance(s_min, (int, float)) and isinstance(s_max, (int, float)):
            suffix = f" per {s_period}" if s_period else ""
            if s_cur:
                salary_label = f"{s_cur} {int(s_min):,} – {int(s_max):,}{suffix}"
            else:
                salary_label = f"${int(s_min):,} – ${int(s_max):,}{suffix}"

    raw_product = cjs.get("product")
    product: dict[str, Any] = raw_product if isinstance(raw_product, dict) else {}
    bullets = [
        str(b).strip()
        for b in (product.get("bullets") or [])
        if isinstance(b, str) and b.strip()
    ]
    raw_branding = product.get("branding")
    branding_raw: dict[str, Any] = raw_branding if isinstance(raw_branding, dict) else {}
    logo_url = str(branding_raw.get("companyLogoURL") or "").strip() or None

    raw_listed_at = job.get("listedAt")
    listed_at: dict[str, Any] = raw_listed_at if isinstance(raw_listed_at, dict) else {}
    listing_date = str(listed_at.get("dateTimeUtc") or "").strip() or None
    listing_date_display = _first_prefixed_str(listed_at, "label")

    return {
        "id": job_id,
        "title": str(job.get("title") or "").strip() or None,
        "companyName": company_name,
        "advertiser": {
            "id": str(advertiser.get("id") or "").strip() or None,
            "description": advertiser_name,
        },
        "bulletPoints": bullets,
        "locations": [{"label": loc_label, "countryCode": country_code}],
        "salaryLabel": salary_label,
        "listingDate": listing_date,
        "listingDateDisplay": listing_date_display,
        "teaser": str(job.get("abstract") or "").strip() or None,
        "workTypes": work_types,
        "workArrangements": {"data": arrangements_data},
        "classifications": classifications_payload,
        "branding": {"serpLogoUrl": logo_url} if logo_url else {},
    }


def _normalize_seek_dom_card(
    card: dict[str, Any],
    *,
    classification_id: int | None = None,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
) -> dict[str, Any] | None:
    config = get_seek_site_config(site_config)
    job_id = str(card.get("id") or "").strip()
    if not job_id:
        return None
    company = str(card.get("company") or "").strip() or None
    classification_name = (
        str(card.get("classification") or "").strip().strip("()") or None
    )
    subclassification_name = str(card.get("subClassification") or "").strip() or None
    classifications_payload: list[dict[str, Any]] = []
    if classification_id is not None or classification_name:
        cls_item: dict[str, Any] = {
            "classification": {
                "id": str(classification_id) if classification_id is not None else "",
                "description": classification_name or "",
            }
        }
        if subclassification_name:
            cls_item["subclassification"] = {"id": "", "description": subclassification_name}
        classifications_payload.append(cls_item)
    return {
        "id": job_id,
        "title": str(card.get("title") or "").strip() or None,
        "companyName": company,
        "advertiser": {"id": None, "description": company},
        "bulletPoints": [],
        "locations": [
            {
                "label": str(card.get("location") or "").strip() or None,
                "countryCode": config.country_code,
            }
        ],
        "salaryLabel": str(card.get("salary") or "").strip() or None,
        "listingDate": None,
        "listingDateDisplay": str(card.get("listingDate") or "").strip() or None,
        "teaser": str(card.get("teaser") or "").strip() or None,
        "workTypes": [],
        "workArrangements": {"data": []},
        "classifications": classifications_payload,
        "branding": {},
    }


def _match_apollo_search_entry(
    cache: dict[str, Any],
    *,
    classification_id: int,
    page: int,
    dom_job_ids: set[str],
) -> dict[str, Any] | None:
    root = cache.get("ROOT_QUERY")
    if not isinstance(root, dict):
        return None
    candidates: list[tuple[int, dict[str, Any]]] = []
    target_cat = str(classification_id)
    for key, entry in root.items():
        if not str(key).startswith("jobSearch") or not isinstance(entry, dict):
            continue
        results = entry.get("results")
        if not isinstance(results, dict):
            continue
        jobs = results.get("jobs")
        if not isinstance(jobs, list):
            continue
        raw_pagination = results.get("pagination")
        pagination: dict[str, Any] = raw_pagination if isinstance(raw_pagination, dict) else {}
        entry_page = pagination.get("page")
        entry_job_ids: set[str] = set()
        for item in jobs:
            resolved = _resolve_apollo_ref(item, cache)
            if isinstance(resolved, dict) and resolved.get("id"):
                entry_job_ids.add(str(resolved["id"]).strip())
        score = 0
        if dom_job_ids and entry_job_ids:
            overlap = len(dom_job_ids & entry_job_ids)
            score += overlap * 10
        if entry_page == page:
            score += 5
        if f'"{target_cat}"' in str(key):
            score += 3
        candidates.append((score, entry))
    if not candidates:
        return None
    candidates.sort(key=lambda pair: pair[0], reverse=True)
    return candidates[0][1]


def build_seek_browser_listing_payload(
    *,
    apollo_cache: dict[str, Any] | None,
    dom_cards: list[dict[str, Any]],
    total_count_hint: int | None,
    classification_id: int,
    page: int,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
    require_empty_evidence: bool = False,
) -> dict[str, Any]:
    """Build a v5-compatible SEEK listing page payload from Apollo cache + rendered DOM cards."""
    cache = apollo_cache if isinstance(apollo_cache, dict) else {}
    jobs_by_id: dict[str, dict[str, Any]] = {}
    for key, value in cache.items():
        if str(key).startswith("JobSearchV7Job:") and isinstance(value, dict):
            jid = str(value.get("id") or "").strip()
            if jid:
                jobs_by_id[jid] = value

    root = cache.get("ROOT_QUERY")
    if isinstance(root, dict):
        for key, entry in root.items():
            if not str(key).startswith("jobSearch") or not isinstance(entry, dict):
                continue
            results = entry.get("results")
            if not isinstance(results, dict):
                continue
            for item in results.get("jobs") or []:
                resolved = _resolve_apollo_ref(item, cache)
                if isinstance(resolved, dict):
                    jid = str(resolved.get("id") or "").strip()
                    if jid and jid not in jobs_by_id:
                        jobs_by_id[jid] = resolved

    dom_job_ids = {
        str(card.get("id") or "").strip()
        for card in dom_cards
        if isinstance(card, dict) and str(card.get("id") or "").strip()
    }
    matched_entry = _match_apollo_search_entry(
        cache,
        classification_id=classification_id,
        page=page,
        dom_job_ids=dom_job_ids,
    )

    items: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    if dom_cards:
        for card in dom_cards:
            if not isinstance(card, dict):
                continue
            jid = str(card.get("id") or "").strip()
            if not jid or jid in seen_ids:
                continue
            seen_ids.add(jid)
            apollo_job = jobs_by_id.get(jid)
            normalized = (
                normalize_seek_apollo_job_v7(
                    apollo_job,
                    cache=cache,
                    classification_id=classification_id,
                    site_config=site_config,
                )
                if apollo_job is not None
                else None
            )
            if normalized is None:
                normalized = _normalize_seek_dom_card(
                    card,
                    classification_id=classification_id,
                    site_config=site_config,
                )
            else:
                # Fill any missing visible fields (e.g. displayed salary text) from DOM card
                if not normalized.get("salaryLabel") and card.get("salary"):
                    normalized["salaryLabel"] = str(card["salary"]).strip() or None
                if not normalized.get("companyName") and card.get("company"):
                    normalized["companyName"] = str(card["company"]).strip() or None
            if normalized is not None:
                items.append(normalized)
    elif matched_entry is not None:
        results = matched_entry.get("results") or {}
        for raw_item in results.get("jobs") or []:
            normalized = normalize_seek_apollo_job_v7(
                raw_item,
                cache=cache,
                classification_id=classification_id,
                site_config=site_config,
            )
            if normalized is not None and normalized["id"] not in seen_ids:
                seen_ids.add(normalized["id"])
                items.append(normalized)

    pagination = (
        matched_entry.get("results", {}).get("pagination")
        if isinstance(matched_entry, dict) and isinstance(matched_entry.get("results"), dict)
        else None
    )
    metadata_sol = (
        matched_entry.get("metadata", {}).get("sol")
        if isinstance(matched_entry, dict) and isinstance(matched_entry.get("metadata"), dict)
        else None
    )

    page_size = 30
    if isinstance(pagination, dict) and isinstance(pagination.get("pageSize"), int) and pagination["pageSize"] > 0:
        page_size = pagination["pageSize"]
    elif len(items) > 0:
        page_size = len(items)

    total_count: int | None = None
    if isinstance(pagination, dict) and type(pagination.get("resultCount")) is int:
        total_count = pagination["resultCount"]
    elif isinstance(metadata_sol, dict) and type(metadata_sol.get("totalJobCount")) is int:
        total_count = metadata_sol["totalJobCount"]
    elif isinstance(total_count_hint, int) and total_count_hint >= 0:
        total_count = total_count_hint
    elif require_empty_evidence and not items:
        raise ValueError("Browser listing has no cards or explicit vacancy count")
    else:
        total_count = len(items)

    return {
        "totalCount": int(total_count),
        "pageSize": int(page_size),
        "data": items,
    }


__all__ = [
    "build_seek_browser_listing_payload",
    "extract_seek_redux_data",
    "normalize_seek_apollo_job_v7",
    "parse_seek_detail_page",
    "parse_seek_detail_redux_data",
    "parse_seek_search_response",
    "parse_seek_total_count_text",
    "transform_seek_job",
]
