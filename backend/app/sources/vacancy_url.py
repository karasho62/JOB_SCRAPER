"""Identity checks for the numeric /job/<id> routes used by SEEK and CTgoodjobs."""

from __future__ import annotations

import re
from urllib.parse import unquote, urlsplit


class VacancyRedirectError(ValueError):
    def __init__(self) -> None:
        # A redirect destination can contain tokens, session IDs and user data.
        super().__init__("Redirect did not preserve the requested vacancy")


def _vacancy(url: str) -> tuple[str, str, int, str] | None:
    if not url or "\\" in url or any(char in url for char in ("\n", "\r", "\t")):
        return None
    try:
        parts = urlsplit(url)
        host, port = parts.hostname, parts.port
    except ValueError:
        return None
    if parts.scheme not in {"http", "https"} or not host or parts.username is not None:
        return None
    match = re.match(r"^/job/([0-9]+)(?:/|$)", parts.path)
    if not match or any(part in (".", "..") for part in unquote(parts.path).split("/")):
        return None
    if port is None:
        port = 443 if parts.scheme == "https" else 80
    return parts.scheme, host, port, match.group(1)


def same_vacancy(requested: str, final: str) -> bool:
    """Accept a canonical slug or tracking change on the same origin and vacancy."""
    if requested == final:
        return True
    expected = _vacancy(requested)
    return expected is not None and expected == _vacancy(final)


def vacancy_id(url: str, origin: str) -> str | None:
    job = _vacancy(url)
    if job is None:
        return None
    if job[:3] != ("https", urlsplit(origin).hostname, 443):
        return None
    return job[3]
