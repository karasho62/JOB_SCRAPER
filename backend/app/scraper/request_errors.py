"""Short diagnostics suitable for crawl events and listing error fields."""

import re

import httpx
from sqlalchemy.exc import SQLAlchemyError


_URL = re.compile(r"\b(?:https?|wss?|socks[45]h?|postgres(?:ql)?(?:\+\w+)?)://\S+", re.I)


def crawl_error_message(exc: Exception) -> str:
    # Transport messages can include full query strings, proxy credentials
    # and server-controlled content. DB errors can contain entire job payloads.
    name = type(exc).__name__
    if isinstance(exc, httpx.HTTPStatusError):
        return f"Source request returned HTTP {exc.response.status_code}"
    if isinstance(exc, httpx.TimeoutException):
        return f"Source request timed out ({name})"
    if isinstance(exc, (httpx.HTTPError, httpx.InvalidURL)):
        return f"Source request failed ({name})"
    if isinstance(exc, SQLAlchemyError):
        return f"Database operation failed ({name})"
    return _URL.sub("[URL omitted]", str(exc))[:1000] or name
