from __future__ import annotations

import json
from typing import Any
from urllib.parse import urlsplit


from app.sources.registry import ALL_SOURCE_SPECS

_SOURCE_JOB_BASE_URLS: dict[str, str] = {
    spec.key: spec.base_job_url
    for spec in ALL_SOURCE_SPECS
    if spec.base_job_url
}


def build_job_url(source_site: str | None, job_id: str | None) -> str | None:
    """Build a canonical source job URL from ``source_site`` and compat/raw ``job_id``."""
    return resolve_original_job_url(
        job_id=job_id,
        source_site=source_site,
        raw_data=None,
    )


def _has_control_chars(value: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in value)


def _clean_http_url(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    candidate = value.strip()
    if not candidate or _has_control_chars(candidate) or any(ch.isspace() for ch in candidate):
        return None
    try:
        parsed = urlsplit(candidate)
        port = parsed.port
    except ValueError:
        return None
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
        return None
    if port is not None and port <= 0:
        return None
    if "://" not in candidate:
        return None
    return f"{scheme}://{candidate.split('://', 1)[1]}"


def resolve_original_job_url(
    *,
    job_id: str | None,
    source_site: str | None,
    raw_data: Any = None,
) -> str | None:
    """Resolve a collected Job's URL; Manual Entry has no Source post."""
    raw_source = source_site.strip().lower() if isinstance(source_site, str) else ""
    source = raw_source or "jobsdb"
    if source == "manual":
        return None
    if isinstance(raw_data, str):
        try:
            raw_data = json.loads(raw_data)
        except json.JSONDecodeError:
            raw_data = None
    if source == "social_post":
        if isinstance(raw_data, dict):
            return _clean_http_url(raw_data.get("post_url"))
        return None
    cleaned_job_id = job_id.strip() if isinstance(job_id, str) else ""
    if not cleaned_job_id:
        return None
    if isinstance(raw_data, dict):
        for key in ("canonical_job_url", "job_url", "url"):
            cleaned_url = _clean_http_url(raw_data.get(key))
            if cleaned_url is not None:
                return cleaned_url
    prefix = f"{source}:"
    identity = (
        cleaned_job_id[len(prefix) :].strip()
        if cleaned_job_id.lower().startswith(prefix)
        else cleaned_job_id
    )
    if not identity or _has_control_chars(identity) or any(ch.isspace() for ch in identity):
        return None
    base_url = _SOURCE_JOB_BASE_URLS.get(source)
    if base_url is None:
        return None
    if base_url.endswith("="):
        return f"{base_url}{identity}"
    return f"{base_url.rstrip('/')}/{identity}"
