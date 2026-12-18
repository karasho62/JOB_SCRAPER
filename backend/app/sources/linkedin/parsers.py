from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import unquote, urlsplit

from bs4 import BeautifulSoup, Tag

from app.sources.linkedin.constants import LINKEDIN_JOB_VIEW_BASE_URL
from app.utils.source_identity import strip_source_prefix

_JOB_URN_RE = re.compile(r"urn:li:jobPosting:(\d+)", re.IGNORECASE)
_JOB_VIEW_URL_RE = re.compile(r"/jobs/view/(?:[^/?#]*-)?(\d+)(?:[/?#]|$)", re.IGNORECASE)
_COMPANY_SLUG_RE = re.compile(r"/company/([^/?#]+)", re.IGNORECASE)
_WORKPLACE_RE = re.compile(r"\b(on-?site|hybrid|remote)\b", re.IGNORECASE)
_JOB_FUNCTION_SPLIT_RE = re.compile(r"\s*,\s*(?:and\s+)?|\s+and\s+", re.IGNORECASE)


def _clean_text(node: Tag | None) -> str | None:
    if node is None:
        return None
    text = " ".join(node.get_text(" ", strip=True).split())
    return text or None


def _extract_numeric_job_id(
    *,
    urn: str | None = None,
    href: str | None = None,
    fallback: str | int | None = None,
) -> str | None:
    for candidate in (urn, href):
        if not candidate:
            continue
        urn_match = _JOB_URN_RE.search(candidate)
        if urn_match:
            return urn_match.group(1)
        url_match = _JOB_VIEW_URL_RE.search(candidate)
        if url_match:
            return url_match.group(1)
    if fallback is not None:
        stripped = strip_source_prefix(str(fallback), "linkedin")
        if stripped.isdigit():
            return stripped
    return None


def _extract_company_slug(href: str | None) -> str | None:
    if not href:
        return None
    match = _COMPANY_SLUG_RE.search(href)
    if not match:
        return None
    slug = unquote(match.group(1)).strip().strip("/").lower()
    return slug or None


def _normalize_country_code(
    country_code: str | None,
    *,
    location: str | None = None,
) -> str:
    if isinstance(country_code, str) and len(country_code.strip()) == 2:
        return country_code.strip().upper()
    loc_lower = str(location or "").lower()
    if "singapore" in loc_lower:
        return "SG"
    if "hong kong" in loc_lower:
        return "HK"
    return "HK"


def _normalize_workplace_type(text: str | None) -> str | None:
    if not text:
        return None
    match = _WORKPLACE_RE.search(text)
    if not match:
        return None
    token = match.group(1).lower().replace(" ", "")
    if token in {"onsite", "on-site"}:
        return "On-site"
    if token == "hybrid":
        return "Hybrid"
    if token == "remote":
        return "Remote"
    return None


def _split_job_functions(raw_value: str | None) -> list[str]:
    if not raw_value:
        return []
    cleaned = " ".join(raw_value.split())
    if not cleaned:
        return []
    parts = [
        item.strip()
        for item in _JOB_FUNCTION_SPLIT_RE.split(cleaned)
        if item and item.strip()
    ]
    return list(dict.fromkeys(parts))


def _iter_json_ld_candidates(payload: Any) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    queue = list(payload) if isinstance(payload, list) else [payload]
    while queue:
        item = queue.pop(0)
        if isinstance(item, dict):
            candidates.append(item)
            graph = item.get("@graph")
            if isinstance(graph, list):
                queue.extend(graph)
        elif isinstance(item, list):
            queue.extend(item)
    return candidates


def _is_job_posting_type(raw_type: Any) -> bool:
    if isinstance(raw_type, list):
        return any(str(item or "").strip().lower() == "jobposting" for item in raw_type)
    return str(raw_type or "").strip().lower() == "jobposting"


def _extract_json_ld_job_posting(soup: BeautifulSoup) -> dict[str, Any]:
    for script in soup.find_all("script", attrs={"type": "application/ld+json"}):
        raw = script.string or script.get_text()
        if not raw or not raw.strip():
            continue
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            continue
        for candidate in _iter_json_ld_candidates(parsed):
            if _is_job_posting_type(candidate.get("@type")):
                return candidate
    return {}


def parse_linkedin_search_cards(
    html: str,
    *,
    country_code: str = "HK",
) -> list[dict[str, Any]]:
    """Parse LinkedIn guest search HTML (25-card batch) into normalized listing dicts."""

    soup = BeautifulSoup(html or "", "html.parser")
    cards = soup.select("div.base-search-card, div.job-search-card, li > div.base-card")
    seen_ids: set[str] = set()
    results: list[dict[str, Any]] = []

    for card in cards:
        urn = str(
            card.get("data-entity-urn")
            or card.get("data-occludable-job-id")
            or ""
        ).strip()
        link = card.select_one("a.base-card__full-link, a.base-search-card--link, a[href*='/jobs/view/']")
        href = str(link.get("href") or "").strip() if link is not None else ""
        source_job_id = _extract_numeric_job_id(urn=urn, href=href)
        if not source_job_id or source_job_id in seen_ids:
            continue
        seen_ids.add(source_job_id)

        title = _clean_text(
            card.select_one("h3.base-search-card__title")
        ) or _clean_text(link)
        subtitle_link = card.select_one(
            "h4.base-search-card__subtitle a, a.hidden-nested-link"
        )
        company_name = _clean_text(subtitle_link) or _clean_text(
            card.select_one("h4.base-search-card__subtitle")
        )
        company_href = (
            str(subtitle_link.get("href") or "").strip()
            if subtitle_link is not None
            else None
        )
        company_slug = _extract_company_slug(company_href)

        location = _clean_text(card.select_one("span.job-search-card__location"))
        workplace_tag = _clean_text(
            card.select_one("span.workplace-type, span.job-search-card__workplace-type")
        )
        workplace_type = _normalize_workplace_type(workplace_tag) or _normalize_workplace_type(
            location
        )
        salary_range = _clean_text(card.select_one("span.job-search-card__salary-info"))

        time_el = card.select_one("time")
        posted_date: str | None = None
        if time_el is not None:
            posted_date = str(time_el.get("datetime") or "").strip() or _clean_text(
                time_el
            )

        resolved_country = _normalize_country_code(country_code, location=location)
        canonical_url = f"{LINKEDIN_JOB_VIEW_BASE_URL}/{source_job_id}"

        results.append(
            {
                "source_site": "linkedin",
                "source_job_id": source_job_id,
                "source_url": canonical_url,
                "canonical_job_url": canonical_url,
                "title": title or "",
                "company_name": company_name,
                "company_slug": company_slug,
                "location": location,
                "country_code": resolved_country,
                "posted_date": posted_date,
                "salary_range": salary_range,
                "description": None,
                "employment_type": None,
                "job_functions": [],
                "workplace_type": workplace_type,
                "source_industry_label": None,
            }
        )

    return results


class LinkedInDetailIdentityError(ValueError):
    """A redirect or a primary detail element identifies another posting."""


def _detail_job_id(
    soup: BeautifulSoup, json_ld: dict[str, Any], source_job_id: str | int, response_url: str | None,
) -> str:
    # Recommendations have their own posting URNs and links. Never treat the
    # first arbitrary job link on a detail page as the current job.
    requested = strip_source_prefix(str(source_job_id), "linkedin")
    title = soup.select_one(".top-card-layout__title, .topcard__title")
    primary = title.find_parent(attrs={"data-entity-urn": _JOB_URN_RE}) if title else None
    if primary is None:
        primary = soup.select_one(
            ".top-card-layout[data-entity-urn], .topcard[data-entity-urn], main[data-entity-urn]"
        )
    if primary is not None:
        found = _extract_numeric_job_id(urn=str(primary.get("data-entity-urn") or ""))
        if found and found != requested:
            raise LinkedInDetailIdentityError("LinkedIn detail posting ID differs from the requested job")

    urls = [response_url, json_ld.get("url")]
    for element in soup.select('link[rel~="canonical"][href], meta[property="og:url"][content]'):
        urls.append(element.get("href") or element.get("content"))
    for url in urls:
        if not isinstance(url, str) or not url:
            continue
        try:
            path = urlsplit(url).path
        except ValueError:
            continue
        match = _JOB_VIEW_URL_RE.search(path) or re.search(r"/jobs-guest/jobs/api/jobPosting/(\d+)/?$", path)
        if match and match.group(1) != requested:
            raise LinkedInDetailIdentityError("LinkedIn detail URL differs from the requested job")
    return requested


def parse_linkedin_detail_html(
    html: str,
    *,
    source_job_id: str | int,
    country_code: str = "HK",
    response_url: str | None = None,
) -> dict[str, Any]:
    """Parse LinkedIn guest `/jobs-guest/jobs/api/jobPosting/{id}` detail HTML."""

    soup = BeautifulSoup(html or "", "html.parser")
    json_ld = _extract_json_ld_job_posting(soup)

    resolved_job_id = _detail_job_id(soup, json_ld, source_job_id, response_url)

    title = (
        _clean_text(
            soup.select_one(
                "h1.top-card-layout__title, h2.top-card-layout__title, h1.topcard__title, h2.topcard__title"
            )
        )
        or (str(json_ld.get("title")).strip() if json_ld.get("title") else None)
        or ""
    )

    org_link = soup.select_one(
        "a.topcard__org-name-link, a.sub-nav-cta__optional-url, a[href*='/company/']"
    )
    company_name = _clean_text(org_link) or _clean_text(
        soup.select_one("span.topcard__flavor")
    )
    if not company_name and isinstance(json_ld.get("hiringOrganization"), dict):
        company_name = (
            str(json_ld["hiringOrganization"].get("name") or "").strip() or None
        )
    company_href = (
        str(org_link.get("href") or "").strip() if org_link is not None else None
    )
    if not company_href and isinstance(json_ld.get("hiringOrganization"), dict):
        company_href = (
            str(json_ld["hiringOrganization"].get("sameAs") or "").strip() or None
        )
    company_slug = _extract_company_slug(company_href)

    location = _clean_text(
        soup.select_one(
            "span.topcard__flavor--bullet, span.sub-nav-cta__meta-text, span.job-search-card__location"
        )
    )
    salary_range = _clean_text(
        soup.select_one(
            "div.salary.compensation__salary, div.compensation__salary, span.job-search-card__salary-info"
        )
    )

    time_el = soup.select_one("time")
    posted_date: str | None = None
    if time_el is not None:
        posted_date = str(time_el.get("datetime") or "").strip() or _clean_text(time_el)
    if not posted_date and json_ld.get("datePosted"):
        posted_date = str(json_ld["datePosted"]).strip() or None
    if not posted_date:
        posted_date = _clean_text(soup.select_one("span.posted-time-ago__text"))

    description_node = soup.select_one(
        "div.show-more-less-html__markup, div.description__text"
    )
    description_html = (
        description_node.decode_contents().strip()
        if description_node is not None
        else None
    )
    description_text = _clean_text(description_node)
    if not description_text and isinstance(json_ld.get("description"), str):
        description_text = (
            " ".join(
                BeautifulSoup(json_ld["description"], "html.parser")
                .get_text(" ", strip=True)
                .split()
            )
            or None
        )

    criteria: dict[str, str] = {}
    for item in soup.select("li.description__job-criteria-item"):
        header = _clean_text(item.select_one("h3.description__job-criteria-subheader"))
        value = _clean_text(item.select_one("span.description__job-criteria-text"))
        if header and value:
            criteria[header.lower()] = value

    employment_type = criteria.get("employment type")
    if not employment_type:
        raw_employment_type = json_ld.get("employmentType")
        if isinstance(raw_employment_type, str) and raw_employment_type.strip():
            employment_type = raw_employment_type.strip().replace("_", "-").title()
        elif isinstance(raw_employment_type, list):
            formatted = [
                str(item).strip().replace("_", "-").title()
                for item in raw_employment_type
                if isinstance(item, str) and item.strip()
            ]
            if formatted:
                employment_type = ", ".join(formatted)

    seniority_level = criteria.get("seniority level")
    job_functions = _split_job_functions(criteria.get("job function"))
    source_industry_label = criteria.get("industries") or criteria.get("industry")

    workplace_raw = (
        _clean_text(
            soup.select_one(
                "span.workplace-type, span.topcard__workplace-type, span.job-details-jobs-unified-top-card__workplace-type"
            )
        )
        or criteria.get("workplace type")
        or location
    )
    workplace_type = _normalize_workplace_type(workplace_raw)
    if workplace_type is None and str(json_ld.get("jobLocationType") or "").upper() == "TELECOMMUTE":
        workplace_type = "Remote"

    resolved_country = _normalize_country_code(country_code, location=location)
    canonical_url = f"{LINKEDIN_JOB_VIEW_BASE_URL}/{resolved_job_id}"

    return {
        "source_site": "linkedin",
        "source_job_id": resolved_job_id,
        "source_url": canonical_url,
        "canonical_job_url": canonical_url,
        "title": title,
        "company_name": company_name,
        "company_slug": company_slug,
        "location": location,
        "country_code": resolved_country,
        "posted_date": posted_date,
        "salary_range": salary_range,
        "description": description_text,
        "description_html": description_html,
        "employment_type": employment_type,
        "seniority_level": seniority_level,
        "job_functions": job_functions,
        "workplace_type": workplace_type,
        "source_industry_label": source_industry_label,
    }
