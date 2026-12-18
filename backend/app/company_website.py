from __future__ import annotations

import re
from urllib.parse import urlsplit, urlunsplit

_EXPLICIT_SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")
_INVALID_WEBSITE_MSG = "website must be a valid HTTP or HTTPS URL"


def _has_control_or_space(value: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in value)


def normalize_company_website(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(_INVALID_WEBSITE_MSG)
    raw = value.strip()
    if not raw:
        return None
    if _has_control_or_space(raw):
        raise ValueError(_INVALID_WEBSITE_MSG)
    if _EXPLICIT_SCHEME_RE.match(raw) and "://" not in raw:
        raise ValueError(_INVALID_WEBSITE_MSG)
    candidate = raw if "://" in raw else f"https://{raw}"
    try:
        parsed = urlsplit(candidate)
        port = parsed.port
    except ValueError as exc:
        raise ValueError(_INVALID_WEBSITE_MSG) from exc
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError(_INVALID_WEBSITE_MSG)
    if port is not None and port <= 0:
        raise ValueError(_INVALID_WEBSITE_MSG)
    raw_host = parsed.hostname.lower().rstrip(".")
    if not raw_host or raw_host.startswith(".") or ".." in raw_host:
        raise ValueError(_INVALID_WEBSITE_MSG)
    if ":" in raw_host:
        netloc_host = f"[{raw_host}]"
    else:
        try:
            netloc_host = raw_host.encode("idna").decode("ascii")
        except UnicodeError as exc:
            raise ValueError(_INVALID_WEBSITE_MSG) from exc
    host = f"{netloc_host}:{port}" if port is not None else netloc_host
    return urlunsplit(
        (
            scheme,
            host,
            parsed.path.rstrip("/"),
            parsed.query,
            "",
        )
    )


__all__ = ["normalize_company_website"]
