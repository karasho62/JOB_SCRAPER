"""Select only source-owned navigation targets in a verified browser."""

from collections.abc import Iterator
from typing import Any, Literal
from urllib.parse import SplitResult, urlsplit


def page_is_closed(page: Any) -> bool:
    try:
        is_closed = getattr(page, "is_closed", None)
        return bool(is_closed()) if callable(is_closed) else False
    except Exception:
        return True


def has_other_open_tab(context: Any, page: Any) -> bool:
    return any(
        tab is not page and not page_is_closed(tab)
        for tab in (getattr(context, "pages", ()) or ())
    )


def _open_web_tabs(context: Any) -> Iterator[tuple[Any, SplitResult]]:
    for page in (getattr(context, "pages", ()) or ()):
        if page_is_closed(page):
            continue
        try:
            url = urlsplit(str(getattr(page, "url", "") or ""))
        except ValueError:
            continue
        if url.scheme in {"https", "http"} and url.hostname and url.username is None and url.password is None:
            yield page, url


def sync_source_tab(context: Any, origin: str) -> tuple[Any, bool]:
    """Return an existing matching tab or a new tab owned by the current worker."""
    source = urlsplit(origin)
    for page, url in _open_web_tabs(context):
        if source.scheme == url.scheme and source.netloc.lower() == url.netloc.lower():
            return page, False
    return context.new_page(), True


def linkedin_tab(context: Any, purpose: Literal["jobs", "social"]) -> Any | None:
    """Do not navigate unrelated tabs or cross the Jobs and Social boundary."""
    sections = {"jobs", "jobs-guest"} if purpose == "jobs" else {"feed", "posts", "search"}
    for page, url in _open_web_tabs(context):
        host = (url.hostname or "").rstrip(".").lower()
        if url.scheme != "https" or not (host == "linkedin.com" or host.endswith(".linkedin.com")):
            continue
        section = url.path.lstrip("/").partition("/")[0]
        if section in sections and (section != "search" or url.path.startswith("/search/results/content")):
            return page
    return None
