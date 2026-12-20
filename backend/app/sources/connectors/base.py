"""Shared contracts, parsing helpers, and base class for generic Source connectors (ADR-0017)."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
import hashlib
import html as html_lib
from html.parser import HTMLParser
import ipaddress
import json
import math
import re
from typing import Any, TYPE_CHECKING
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup
import httpx

from app.scraper.access_block import classify_public_access_evidence
from app.scraper.isolated_worker_pool import run_worker_io

if TYPE_CHECKING:
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

DEFAULT_HTTP_HEADERS: dict[str, str] = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-HK,en;q=0.9,zh-HK;q=0.8,zh-TW;q=0.7",
}

_WAF_TITLE_MARKERS = (
    "just a moment",
    "attention required",
    "access denied",
    "access to this page has been denied",
    "security check",
    "verify you are human",
    "are you a robot",
    "cloudflare",
    "ddos-guard",
    "perimeterx",
)

_WAF_BODY_MARKERS = (
    "cf-browser-verification",
    "cf_chl_opt",
    "challenge-platform",
    "px-captcha",
    "_cf_chl_tk",
    "please enable js and disable any ad blocker",
)


class VacancyExpiredError(ValueError):
    """Explicit removal notice on an otherwise successful HTTP detail response."""


class SourceBlockedError(RuntimeError):
    """Raised when a Source presents a WAF/Cloudflare/Turnstile/403 access challenge."""

    def __init__(
        self,
        message: str,
        *,
        source_site: str,
        classification: str = "waf_challenge",
        blocked_url: str | None = None,
        http_status: int | None = None,
        evidence: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.source_site = source_site
        self.classification = classification
        self.blocked_url = blocked_url
        self.http_status = http_status
        self.evidence = dict(evidence or {})


@dataclass(frozen=True)
class ConnectorCategory:
    """One selectable top-level Source Classification owned by a connector."""

    native_id: str
    label: str
    query_kind: str = "category"
    url_path: str | None = None
    search_term: str | None = None
    country_code: str = "HK"


@dataclass(frozen=True)
class ListingCard:
    """One job listing row extracted from a listing/feed response."""

    source_job_id: str
    source_url: str
    title: str
    company_name: str | None = None
    location: str | None = None
    salary_range: str | None = None
    employment_type: str | None = None
    posted_date: str | None = None
    description: str | None = None
    source_classification_id: str | None = None
    source_classification_name: str | None = None
    work_arrangement: str | None = None
    source_industry_label: str | None = None
    raw_data: dict[str, Any] = field(default_factory=dict)
    has_full_detail: bool = False

    def to_listing_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            **dict(self.raw_data),
            "source_job_id": self.source_job_id,
            "source_url": self.source_url,
            "canonical_job_url": self.source_url,
            "title": self.title,
            "company_name": self.company_name,
            "location": self.location,
            "salary_range": self.salary_range,
            "employment_type": self.employment_type,
            "posted_date": self.posted_date,
            "description": self.description,
            "source_classification_id": self.source_classification_id,
            "source_classification_name": self.source_classification_name,
            "work_arrangement": self.work_arrangement,
            "has_full_detail": self.has_full_detail,
        }
        if self.source_industry_label:
            payload["source_industry_label"] = self.source_industry_label
        return payload


@dataclass(frozen=True)
class ListingPageResult:
    """One page of listing cards returned by a SourceConnector."""

    cards: list[ListingCard]
    has_more: bool = False
    next_page: int | None = None
    total_count: int | None = None
    # Only set when the page itself identifies its position, never from the URL we sent.
    observed_page: int | None = None
    # A retired search category has no valid market count. It is distinct
    # from a confirmed empty response, including in smoke and checkpoints.
    unavailable_status: int | None = None

    def require_page(self, source_site: str, requested: int) -> None:
        if self.observed_page is not None and self.observed_page != requested:
            raise ValueError(
                f"{source_site} returned page {self.observed_page} when page {requested} was requested"
            )


@dataclass(frozen=True)
class JobDetailData:
    """Full job detail record ready for build_generic_canonical_job()."""

    source_job_id: str
    source_url: str
    title: str
    description: str | None = None
    company_name: str | None = None
    location: str | None = None
    salary_range: str | None = None
    employment_type: str | None = None
    posted_date: str | None = None
    source_classification_id: str | None = None
    source_classification_name: str | None = None
    work_arrangement: str | None = None
    source_industry_label: str | None = None
    raw_data: dict[str, Any] = field(default_factory=dict)

    def to_parsed_job(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            **dict(self.raw_data),
            "source_job_id": self.source_job_id,
            "source_url": self.source_url,
            "canonical_job_url": self.source_url,
            "title": self.title,
            "description": self.description,
            "company_name": self.company_name,
            "location": self.location,
            "salary_range": self.salary_range,
            "employment_type": self.employment_type,
            "posted_date": self.posted_date,
            "source_classification_id": self.source_classification_id,
            "source_classification_name": self.source_classification_name,
            "work_arrangement": self.work_arrangement,
        }
        if self.source_industry_label:
            payload["source_industry_label"] = self.source_industry_label
        return payload


def require_job_rows(payload: Any, field: str, source_site: str) -> list[Mapping[str, Any]]:
    """Only an explicit empty array can signal an empty API page."""
    if not isinstance(payload, Mapping) or payload.get("success") is False:
        raise ValueError(f"{source_site} returned an unsuccessful listing response")
    rows = payload.get(field)
    if not isinstance(rows, list) or any(not isinstance(row, Mapping) for row in rows):
        raise ValueError(f"{source_site} returned an invalid {field} array")
    return rows


def clean_text(value: Any) -> str | None:
    if value is None:
        return None
    text = html_lib.unescape(str(value))
    normalized = " ".join(text.split()).strip()
    return normalized or None


def html_to_text(raw_html: str | None) -> str | None:
    if not raw_html or not isinstance(raw_html, str):
        return None
    if "<" not in raw_html and ">" not in raw_html:
        return clean_text(raw_html)
    soup = BeautifulSoup(raw_html, "html.parser")
    for tag in soup(["script", "style", "noscript", "svg"]):
        tag.decompose()
    lines = [
        " ".join(line.split())
        for line in soup.get_text("\n").splitlines()
    ]
    cleaned = "\n".join(line for line in lines if line)
    return cleaned or None


_URL_DISALLOWED_CHARS_RE = re.compile(r"[\s\x00-\x1f\x7f\\]")
_DNS_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_RESERVED_INTERNAL_TLDS = frozenset({"localhost", "local", "internal", "arpa"})
_UNSAFE_PATH_SEGMENT_RE = re.compile(r"[\s/\\?#]")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")


def validate_connector_url(
    url: str | None,
    *,
    allowed_hosts: tuple[str, ...] = (),
    label: str = "Source URL",
) -> str:
    """Validate that a connector request URL uses http(s) and targets a safe public host."""
    if not isinstance(url, str):
        raise ValueError(f"{label} must be a string")
    cleaned = url.strip()
    if not cleaned:
        raise ValueError(f"{label} must not be empty")
    if _URL_DISALLOWED_CHARS_RE.search(cleaned):
        raise ValueError(f"{label} contains disallowed whitespace or control characters")

    parsed = urlsplit(cleaned)
    if parsed.scheme.lower() not in {"http", "https"}:
        raise ValueError(f"{label} must use http or https")
    if not parsed.netloc:
        raise ValueError(f"{label} must include a host")
    if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc:
        raise ValueError(f"{label} must not include userinfo credentials")

    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"{label} specifies an invalid port") from exc
    if port is not None and port not in {80, 443}:
        raise ValueError(f"{label} must not specify a non-standard port")
    if "[" in parsed.netloc or "]" in parsed.netloc:
        raise ValueError(f"{label} must not use an IP literal host")

    raw_host = (parsed.hostname or "").lower()
    normalized_host = raw_host[:-1] if raw_host.endswith(".") else raw_host
    if (
        not normalized_host
        or normalized_host.startswith(".")
        or normalized_host.endswith(".")
        or ".." in normalized_host
    ):
        raise ValueError(f"{label} has an invalid hostname")
    try:
        ipaddress.ip_address(normalized_host)
    except ValueError:
        pass
    else:
        raise ValueError(f"{label} must not use an IP literal host")

    labels = normalized_host.split(".")
    if len(labels) < 2 or not all(_DNS_LABEL_RE.fullmatch(part) for part in labels):
        raise ValueError(f"{label} contains invalid or non-public hostname characters")
    if labels[-1] in _RESERVED_INTERNAL_TLDS:
        raise ValueError(f"{label} must not target an internal hostname")

    if allowed_hosts:
        allowed_norm = tuple(h.strip().lower().lstrip(".") for h in allowed_hosts if h.strip())
        if not any(
            normalized_host == host or normalized_host.endswith(f".{host}")
            for host in allowed_norm
        ):
            raise ValueError(f"{label} host {normalized_host!r} is outside allowed Source domains")
    return cleaned


def validate_safe_path_segment(value: Any, *, label: str = "source_job_id") -> str:
    """Validate that a dynamic path segment (such as source_job_id) contains no traversal chars."""
    text = str(value or "").strip()
    if not text or ".." in text or _UNSAFE_PATH_SEGMENT_RE.search(text):
        raise ValueError(f"{label} contains invalid path characters")
    return text


def normalize_listing_page(page: Any, *, label: str = "page") -> int:
    """Normalize a 1-based listing page number while rejecting booleans."""
    if isinstance(page, bool):
        raise ValueError(f"{label} must be an integer, not bool")
    try:
        return max(1, int(page))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{label} must be an integer") from exc


def normalize_url(href: str | None, base_url: str) -> str:
    raw = _CONTROL_CHARS_RE.sub("", str(href or "")).strip()
    if not raw or raw.startswith("#"):
        return base_url
    joined = urljoin(base_url, raw)
    parsed = urlsplit(joined)
    scheme = parsed.scheme.lower()
    if scheme and scheme not in {"http", "https"}:
        return base_url
    if scheme in {"http", "https"} and not parsed.netloc:
        return base_url
    return joined


def stable_slug_id(*parts: Any, prefix: str = "") -> str:
    joined = "|".join(str(part or "").strip().lower() for part in parts if str(part or "").strip())
    digest = hashlib.sha1(joined.encode("utf-8")).hexdigest()[:16]
    return f"{prefix}{digest}" if prefix else digest


def raise_for_browser_status(source_site: str, url: str, status_code: int | None) -> None:
    """Raise httpx.HTTPStatusError for >=400 browser responses after WAF checks."""
    if not isinstance(status_code, int) or isinstance(status_code, bool):
        return
    if status_code >= 400:
        request = httpx.Request("GET", url)
        raise httpx.HTTPStatusError(
            f"{source_site} navigation returned HTTP {status_code}",
            request=request,
            response=httpx.Response(status_code, request=request),
        )


_ACTIVE_PAGE_RE = re.compile(r"^(?:(?:current\s+)?page\s*)?(\d+)$", re.IGNORECASE)


def extract_active_pagination_page(
    soup: BeautifulSoup,
    selectors: tuple[str, ...] = (
        ".pagination .active",
        ".pagination li.active",
        "nav.pagination .active",
        ".pager__item--current",
        ".pager__item.is-active",
        "[aria-current='page']",
    ),
) -> int | None:
    """Return the active 1-based pagination number when explicitly marked in HTML."""
    if not selectors:
        return None
    # One pass also handles repeated top/bottom controls without six full
    # DOM traversals when there is no active marker.
    nodes = list(soup.select(", ".join(selectors)))
    if len(nodes) > 1:
        # Preserve the site's more specific pagination marker over unrelated
        # aria-current controls outside the results section.
        nodes = [node for sel in selectors if (node := soup.select_one(sel)) is not None]
    for node in nodes:
        text = clean_text(node.get_text(" ", strip=True)) or ""
        match = _ACTIVE_PAGE_RE.match(text)
        if match:
            return int(match.group(1))
    return None


def detect_waf_or_block(
    *,
    source_site: str,
    status_code: int,
    url: str,
    body: str,
    headers: Mapping[str, str] | None = None,
) -> SourceBlockedError | None:
    """Detect WAF / Cloudflare / Turnstile / 403 challenges without ever attempting bypass."""
    lower_headers = {str(k).lower(): str(v).lower() for k, v in (headers or {}).items()}
    snippet = (body or "")[:12000]
    lower_snippet = snippet.lower()
    title_match = re.search(r"<title[^>]*>(.*?)</title>", snippet, re.IGNORECASE | re.DOTALL)
    cleaned_title = clean_text(title_match.group(1)) if title_match else None
    title = cleaned_title.lower() if cleaned_title else ""

    if lower_headers.get("cf-mitigated") == "challenge":
        return SourceBlockedError(
            f"{source_site} returned Cloudflare challenge (HTTP {status_code})",
            source_site=source_site,
            classification="waf_challenge",
            blocked_url=url,
            http_status=status_code,
            evidence={"cf_mitigated": "challenge", "title": title},
        )

    if any(marker in title for marker in _WAF_TITLE_MARKERS):
        classification = "access_denied" if status_code == 403 and "denied" in title else "waf_challenge"
        return SourceBlockedError(
            f"{source_site} presented access challenge ({title or status_code})",
            source_site=source_site,
            classification=classification,
            blocked_url=url,
            http_status=status_code,
            evidence={"title": title, "http_status": status_code},
        )

    # A long error document is still a server refusal. Never pass it to a
    # browser connector as an empty (or stale) successful jobs page.
    if status_code in {403, 429, 503}:
        evidence = classify_public_access_evidence(
            status_code=status_code,
            final_url=url,
            title=title,
            text=snippet[:4000],
            headers=headers,
        )
        classification = evidence.classification if evidence is not None else (
            "waf_challenge" if status_code == 403 else "source_blocked"
        )
        block_evidence: dict[str, Any] = {"http_status": status_code, "title": title}
        if evidence is not None:
            block_evidence["reason"] = evidence.reason
        return SourceBlockedError(
            f"{source_site} blocked request with HTTP {status_code}",
            source_site=source_site,
            classification=classification,
            blocked_url=url,
            http_status=status_code,
            evidence=block_evidence,
        )

    # Challenge-only 200 pages (very short HTML dominated by challenge scripts)
    if len(body or "") < 15000 and any(marker in lower_snippet for marker in _WAF_BODY_MARKERS):
        return SourceBlockedError(
            f"{source_site} returned an interactive bot challenge page",
            source_site=source_site,
            classification="waf_challenge",
            blocked_url=url,
            http_status=status_code,
            evidence={"http_status": status_code, "title": title},
        )
    return None


def _job_postings(
    node: Any, *, in_list: bool = False,
) -> Iterator[tuple[dict[str, Any], bool]]:
    if isinstance(node, list):
        for item in node:
            yield from _job_postings(item, in_list=in_list)
    elif isinstance(node, dict):
        node_type = node.get("@type")
        types = node_type if isinstance(node_type, list) else [node_type]
        if any(str(t or "").strip().lower() == "jobposting" for t in types):
            yield node, in_list
        for key in ("@graph", "mainEntity", "itemListElement", "item"):
            if key in node:
                yield from _job_postings(
                    node[key], in_list=in_list or key in ("itemListElement", "item"),
                )


_LD_TYPE = re.compile(r"ld\+json", re.I)


class _JsonScripts(HTMLParser):
    """Read script text without constructing an HTML tree for the rest of the page."""

    def __init__(self, script_id: str | None = None):
        super().__init__()
        self.script_id = script_id
        self.values: list[str] = []
        self._parts: list[str] | None = None

    def handle_starttag(self, tag, attrs):
        if tag != "script":
            return
        attributes = dict(attrs)
        if self.script_id:
            if not self.values and attributes.get("id") == self.script_id:
                self._parts = []
        elif _LD_TYPE.search(attributes.get("type") or ""):
            self._parts = []

    def handle_data(self, data):
        if self._parts is not None:
            self._parts.append(data)

    def handle_endtag(self, tag):
        if tag == "script" and self._parts is not None:
            self.values.append("".join(self._parts))
            self._parts = None

    def read(self, html: str) -> list[str]:
        self.feed(html)
        self.close()
        return self.values


def iter_json_ld_job_postings(
    raw_html: str | BeautifulSoup, *, strict: bool = True,
    graph_by_id: dict[str, dict[str, Any]] | None = None,
) -> Iterator[tuple[dict[str, Any], bool]]:
    """Reuse a connector's DOM, or only collect scripts until fallback HTML is needed."""
    if isinstance(raw_html, BeautifulSoup):
        scripts = raw_html.find_all("script", attrs={"type": _LD_TYPE})
        texts = [script.string or script.get_text() or "" for script in scripts]
    elif raw_html and _LD_TYPE.search(raw_html):
        texts = _JsonScripts().read(raw_html)
    else:
        return
    for raw_text in texts:
        try:
            parsed = json.loads(raw_text.strip(), strict=strict)
        except (ValueError, RecursionError):
            continue
        if graph_by_id is not None:
            nodes = parsed.get("@graph", [parsed]) if isinstance(parsed, dict) else parsed
            if isinstance(nodes, list):
                for node in nodes:
                    if isinstance(node, dict) and isinstance(node.get("@id"), str) and node["@id"]:
                        graph_by_id[node["@id"]] = node
        yield from _job_postings(parsed)


def extract_json_ld_job_postings(
    raw_html: str | BeautifulSoup, *, strict: bool = True,
) -> list[dict[str, Any]]:
    return [job for job, _ in iter_json_ld_job_postings(raw_html, strict=strict)]


_NUMERIC_SALARY_TOKEN_RE = re.compile(
    r"^(?:[+-]?(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d+)?|[+-]?inf|nan)$",
    re.IGNORECASE,
)


def _clean_salary_amount_text(raw: Any) -> tuple[str | None, float | None]:
    """Return `(formatted_text, numeric_value)` while rejecting bool/non-finite/non-positive numbers."""
    if raw is None or isinstance(raw, bool):
        return None, None
    if isinstance(raw, (int, float)):
        num = float(raw)
        if not math.isfinite(num) or num <= 0:
            return None, None
        text = str(int(raw)) if isinstance(raw, int) or num.is_integer() else str(raw)
        return text, num
    if not isinstance(raw, str):
        return None, None
    cleaned = clean_text(raw)
    if not cleaned:
        return None, None
    if _NUMERIC_SALARY_TOKEN_RE.fullmatch(cleaned):
        try:
            num = float(cleaned.replace(",", ""))
        except ValueError:
            return None, None
        if not math.isfinite(num) or num <= 0:
            return None, None
        return cleaned, num
    return cleaned, None


def format_json_ld_salary(base_salary: Any) -> str | None:
    if base_salary is None or isinstance(base_salary, bool):
        return None
    if isinstance(base_salary, str):
        text, _ = _clean_salary_amount_text(base_salary)
        return text
    if not isinstance(base_salary, Mapping):
        return None
    raw_currency = base_salary.get("currency")
    currency = clean_text(raw_currency) if isinstance(raw_currency, str) else ""
    currency = currency or ""
    value = base_salary.get("value")
    if isinstance(value, Mapping):
        min_text, min_num = _clean_salary_amount_text(value.get("minValue"))
        max_text, max_num = _clean_salary_amount_text(value.get("maxValue"))
        single_text, _ = _clean_salary_amount_text(value.get("value"))
        if min_num is not None and max_num is not None and min_num > max_num:
            return None
        raw_unit = value.get("unitText")
        unit = clean_text(raw_unit) if isinstance(raw_unit, str) else ""
        unit_suffix = f" per {unit.lower()}" if unit else ""
        if min_text is not None and max_text is not None:
            return clean_text(f"{currency} {min_text} - {max_text}{unit_suffix}")
        if min_text is not None:
            return clean_text(f"{currency} {min_text}+{unit_suffix}")
        if max_text is not None:
            return clean_text(f"{currency} Up to {max_text}{unit_suffix}")
        if single_text is not None:
            return clean_text(f"{currency} {single_text}{unit_suffix}")
    elif value is not None:
        single_text, _ = _clean_salary_amount_text(value)
        if single_text is not None:
            return clean_text(f"{currency} {single_text}")
    return None


def format_json_ld_location(job_location: Any) -> str | None:
    if isinstance(job_location, str):
        return clean_text(job_location)
    if isinstance(job_location, list) and job_location:
        return format_json_ld_location(job_location[0])
    if isinstance(job_location, Mapping):
        addr = job_location.get("address")
        if isinstance(addr, str):
            return clean_text(addr)
        if isinstance(addr, Mapping):
            parts = [
                clean_text(addr.get(k))
                for k in ("addressLocality", "addressRegion", "addressCountry")
            ]
            joined = ", ".join(p for p in parts if p)
            if joined:
                return joined
        return clean_text(job_location.get("name"))
    return None


def parse_json_ld_to_detail(
    posting: Mapping[str, Any],
    *,
    fallback_id: str,
    fallback_url: str,
    fallback_title: str = "",
) -> JobDetailData:
    raw_ident = posting.get("identifier")
    if isinstance(raw_ident, Mapping):
        ident = clean_text(raw_ident.get("value"))
    else:
        ident = clean_text(raw_ident)
    org = posting.get("hiringOrganization")
    company_name = (
        clean_text(org.get("name"))
        if isinstance(org, Mapping)
        else clean_text(org)
    )
    emp_type = posting.get("employmentType")
    if isinstance(emp_type, list):
        employment_type = ", ".join(str(x).strip() for x in emp_type if str(x).strip()) or None
    else:
        employment_type = clean_text(emp_type)

    work_arrangement = clean_text(posting.get("jobLocationType"))
    if work_arrangement and work_arrangement.upper() == "TELECOMMUTE":
        work_arrangement = "Remote"

    return JobDetailData(
        source_job_id=ident or fallback_id,
        source_url=normalize_url(clean_text(posting.get("url")), fallback_url),
        title=clean_text(posting.get("title")) or fallback_title,
        description=html_to_text(str(posting.get("description") or "")),
        company_name=company_name,
        location=format_json_ld_location(posting.get("jobLocation")) or "Hong Kong",
        salary_range=format_json_ld_salary(posting.get("baseSalary")),
        employment_type=employment_type,
        posted_date=clean_text(posting.get("datePosted")),
        work_arrangement=work_arrangement,
        source_industry_label=clean_text(posting.get("industry")),
        raw_data={"json_ld": dict(posting)},
    )


def _script_json(raw_html: str, script_id: str) -> Any:
    if not raw_html or script_id not in raw_html:
        return None
    values = _JsonScripts(script_id).read(raw_html)
    if not values:
        return None
    try:
        return json.loads(values[0].strip())
    except (ValueError, RecursionError):
        return None


def extract_next_data(raw_html: str) -> dict[str, Any] | None:
    data = _script_json(raw_html, "__NEXT_DATA__")
    return data if isinstance(data, dict) else None


def extract_nuxt_data(raw_html: str) -> Any:
    return _script_json(raw_html, "__NUXT_DATA__")


def extract_main_description(soup: BeautifulSoup, selectors: tuple[str, ...] = ()) -> str | None:
    for selector in selectors:
        node = soup.select_one(selector)
        if node is not None:
            text = html_to_text(str(node))
            if text and len(text) >= 40:
                return text
    for fallback in ("article", "main", "[role='main']"):
        node = soup.select_one(fallback)
        if node is not None:
            text = html_to_text(str(node))
            if text and len(text) >= 60:
                return text
    return None


class BaseSourceConnector(ABC):
    """Base contract for every generic external job Source connector (ADR-0017)."""

    source_site: str
    payload_hydrates_detail: bool = False
    allowed_hosts: tuple[str, ...] = ()

    def validate_request_url(
        self,
        url: str | None,
        *,
        label: str | None = None,
        enforce_allowed_hosts: bool = True,
    ) -> str:
        """Validate outbound Source URLs against scheme, internal-host, and Source domain rules."""
        return validate_connector_url(
            url,
            allowed_hosts=self.allowed_hosts if enforce_allowed_hosts else (),
            label=label or f"{self.source_site} URL",
        )

    @abstractmethod
    def categories(self) -> tuple[ConnectorCategory, ...]:
        """Return top-level selectable Source Classifications for this Source."""

    @abstractmethod
    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: GenericBrowserSourceRunner | None = None,
    ) -> ListingPageResult:
        """Fetch and parse one listing page for a frozen Query Target."""

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: GenericBrowserSourceRunner | None = None,
    ) -> JobDetailData:
        """Fetch full job detail. Feed-complete connectors may rely on hydrate_detail_from_listing."""
        hydrated = self.hydrate_detail_from_listing(card)
        if hydrated is not None:
            return hydrated
        raise NotImplementedError(
            f"{self.source_site} requires fetch_job_detail implementation"
        )

    def hydrate_detail_from_listing(
        self,
        card: Mapping[str, Any],
    ) -> JobDetailData | None:
        """Hydrate JobDetailData directly from a feed-complete listing_payload with zero HTTP calls."""
        has_full = bool(card.get("has_full_detail")) or self.payload_hydrates_detail
        description = clean_text(card.get("description"))
        if not has_full and not description:
            return None
        source_job_id = str(card.get("source_job_id") or "").strip()
        source_url = str(
            card.get("source_url") or card.get("canonical_job_url") or ""
        ).strip()
        title = clean_text(card.get("title")) or ""
        if not source_job_id or not title:
            return None
        return JobDetailData(
            source_job_id=source_job_id,
            source_url=source_url,
            title=title,
            description=str(card.get("description") or "").strip() or None,
            company_name=clean_text(card.get("company_name")),
            location=clean_text(card.get("location")),
            salary_range=clean_text(card.get("salary_range")),
            employment_type=clean_text(card.get("employment_type")),
            posted_date=clean_text(card.get("posted_date")),
            source_classification_id=clean_text(card.get("source_classification_id")),
            source_classification_name=clean_text(card.get("source_classification_name")),
            work_arrangement=clean_text(card.get("work_arrangement")),
            source_industry_label=clean_text(card.get("source_industry_label")),
            raw_data=dict(card),
        )

    async def get_html(
        self,
        client: httpx.AsyncClient,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        browser_runner: GenericBrowserSourceRunner | None = None,
        wait_selector: str | None = None,
    ) -> tuple[str, str]:
        """Fetch HTML via browser_runner (if browser-backed) or httpx, raising SourceBlockedError on WAF."""
        validated_url = self.validate_request_url(url, enforce_allowed_hosts=False)
        if browser_runner is not None:
            result = await browser_runner.fetch_page(
                validated_url,
                wait_selector=wait_selector,
            )
            if result.final_url:
                self.validate_request_url(
                    result.final_url,
                    label=f"{self.source_site} redirect URL",
                    enforce_allowed_hosts=False,
                )
            blocked = detect_waf_or_block(
                source_site=self.source_site,
                status_code=result.status_code,
                url=result.final_url,
                body=result.html,
            )
            if blocked is not None:
                raise blocked
            raise_for_browser_status(
                self.source_site, result.final_url or validated_url, result.status_code
            )
            return result.html, result.final_url

        merged_headers = {**DEFAULT_HTTP_HEADERS, **(dict(headers or {}))}
        response = await client.get(
            validated_url,
            params=params,
            headers=merged_headers,
            follow_redirects=True,
        )
        final_url = str(response.url)
        self.validate_request_url(
            final_url,
            label=f"{self.source_site} redirect URL",
            enforce_allowed_hosts=False,
        )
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
        return response.text, final_url

    async def get_json(
        self,
        client: httpx.AsyncClient,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Any:
        validated_url = self.validate_request_url(url, enforce_allowed_hosts=False)
        merged_headers = {
            **DEFAULT_HTTP_HEADERS,
            "Accept": "application/json, text/plain, */*",
            **(dict(headers or {})),
        }
        response = await client.get(
            validated_url,
            params=params,
            headers=merged_headers,
            follow_redirects=True,
        )
        final_url = str(response.url)
        self.validate_request_url(
            final_url,
            label=f"{self.source_site} redirect URL",
            enforce_allowed_hosts=False,
        )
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
        return await run_worker_io(response.json)

    async def smoke_target(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        *,
        browser_runner: GenericBrowserSourceRunner | None = None,
    ) -> dict[str, Any]:
        try:
            page_result = await self.fetch_listing_page(
                client,
                target,
                page=1,
                browser_runner=browser_runner,
            )
            if page_result.unavailable_status is not None:
                return {
                    "status": "unavailable",
                    "source_site": self.source_site,
                    "http_status": page_result.unavailable_status,
                    "cards_count": 0,
                }
            return {
                "status": "passed",
                "source_site": self.source_site,
                "cards_count": len(page_result.cards),
                "has_more": page_result.has_more,
            }
        except SourceBlockedError as exc:
            return {
                "status": "blocked",
                "source_site": self.source_site,
                "classification": exc.classification,
                "http_status": exc.http_status,
                "blocked_url": exc.blocked_url,
                "reason": str(exc),
            }
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code if exc.response is not None else None
            if status_code in {404, 410}:
                return {
                    "status": "unavailable",
                    "source_site": self.source_site,
                    "http_status": status_code,
                    "reason": str(exc),
                }
            raise
