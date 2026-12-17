"""Share one server-directed wait between the HTTP and browser workers of a run."""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

from app.scraper.retry_after import RetryWindow


_window: ContextVar[RetryWindow | None] = ContextVar("linkedin_retry_window", default=None)


def request_retry_window() -> RetryWindow:
    return _window.get() or RetryWindow("LinkedIn")


@contextmanager
def linkedin_retry_window() -> Iterator[None]:
    token = _window.set(RetryWindow("LinkedIn"))
    try:
        yield
    finally:
        _window.reset(token)
