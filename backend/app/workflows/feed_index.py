"""Keep feed details in their original index groups across concurrent runs."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer


class FeedIndexWindow:
    """Reserve space for in-flight details without serializing their writes.

    Each worker can append at most one ID. When the buffer is almost full,
    admitting a later item before a slow earlier one can change two entire
    ONNX inputs. Wait in queue order only at that boundary. Failed, duplicate
    and cancelled items return their reservations without filling a slot.
    """

    def __init__(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._turn = asyncio.Lock()
        self._changed = asyncio.Event()
        self._active = 0

    async def acquire(self, buffer: BatchedMeilisearchSyncBuffer) -> None:
        async with self._turn:
            while self._active >= buffer.available_batch_slots:
                self._changed.clear()
                await self._changed.wait()
            self._active += 1

    def release(self) -> None:
        self._active -= 1
        self._changed.set()

    def batch_started(self) -> None:
        # The sync callback runs on a thread, after the buffer has been
        # emptied. The next group can start while the last group is indexed.
        self._loop.call_soon_threadsafe(self._changed.set)
