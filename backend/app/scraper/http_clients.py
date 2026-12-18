"""HTTP client construction scoped to one crawl, independent of session cookies."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
from collections.abc import Iterator
import ssl
from threading import Lock
from typing import Any, cast

import httpx

from app.utils.async_work import await_owned


class CrawlHttpClients:
    """Reuse the default CA store only. Every client owns its transport and cookies."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._verify: ssl.SSLContext | None = None

    def _build(self, options: dict[str, Any]) -> httpx.AsyncClient:
        # Explicit trust configuration always belongs to that one client.
        if not {"verify", "cert", "transport", "trust_env"}.intersection(options):
            with self._lock:
                if self._verify is None:
                    self._verify = httpx.create_ssl_context()
                options["verify"] = self._verify
        options.setdefault("trust_env", False)
        return httpx.AsyncClient(**options)

    async def create(self, **options: Any) -> httpx.AsyncClient:
        # Reading the CA bundle and resolving environment proxy settings are
        # synchronous. Cancellation cannot abandon a newly constructed client.
        building = asyncio.create_task(asyncio.to_thread(self._build, options))
        try:
            return cast(httpx.AsyncClient, await await_owned(building))
        except asyncio.CancelledError:
            if not building.cancelled() and building.exception() is None:
                await await_owned(asyncio.create_task(building.result().aclose()))
            raise


_clients: ContextVar[CrawlHttpClients | None] = ContextVar("crawl_http_clients", default=None)


@contextmanager
def crawl_http_clients() -> Iterator[None]:
    token = _clients.set(CrawlHttpClients())
    try:
        yield
    finally:
        _clients.reset(token)


def request_clients() -> CrawlHttpClients:
    return _clients.get() or CrawlHttpClients()


class OwnedHttpClient:
    """Let an entered client finish closing even when a pool cancels twice."""

    def __init__(self, client: httpx.AsyncClient):
        self.client = client

    async def __aenter__(self) -> httpx.AsyncClient:
        try:
            await self.client.__aenter__()
        except BaseException:
            await await_owned(asyncio.create_task(self.client.aclose()))
            raise
        return self.client

    async def __aexit__(self, *exc_info):
        return await await_owned(asyncio.create_task(self.client.__aexit__(*exc_info)))
