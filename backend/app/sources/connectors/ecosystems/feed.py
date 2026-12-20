"""A consistent public vacancy snapshot for one multi-category listing run."""

from __future__ import annotations

import asyncio
from abc import abstractmethod
from copy import copy
from typing import Any, Generic, Self, TypeVar
from collections.abc import Mapping

import httpx

from app.sources.connectors.base import BaseSourceConnector, JobDetailData, clean_text

Payload = TypeVar("Payload")


class PublicFeedConnector(BaseSourceConnector, Generic[Payload]):
    """Share only the unfiltered dataset, never the worker's client or session."""

    payload_hydrates_detail = True
    _shared = False
    _snapshot: asyncio.Task[Payload] | None = None

    def for_listing_run(self) -> Self:
        # The caller can inject and reuse a connector. Never retain feed data on
        # that object, at module level, across event loops or on disk.
        clone = copy(self)
        clone._shared = True
        clone._snapshot = None
        return clone

    @abstractmethod
    async def _download(self, client: httpx.AsyncClient) -> Payload:
        """Fetch and validate the complete public dataset."""

    async def load_feed(self, client: httpx.AsyncClient) -> Payload:
        if not self._shared:
            return await self._download(client)
        if self._snapshot is None:
            # All workers run on the same loop. Publish the task before the
            # first await, including for empty, refused and failed downloads.
            self._snapshot = asyncio.create_task(self._download(client))
        return await self._snapshot

    def hydrate_detail_from_listing(self, card: Mapping[str, Any]) -> JobDetailData | None:
        if not clean_text(card.get("description")):
            return None
        return super().hydrate_detail_from_listing(card)
