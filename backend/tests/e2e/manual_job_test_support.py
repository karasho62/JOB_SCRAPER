from __future__ import annotations

from collections.abc import Mapping
from typing import Any


class PrefixedRedis:
    """Real Redis operations confined to unique test-owned stream keys."""

    def __init__(self, client: Any, prefix: str) -> None:
        self.client = client
        self.prefix = prefix

    def xadd(self, key: str, fields: Mapping[Any, Any]) -> Any:
        return self.client.xadd(self.prefix + key, fields)

    def xgroup_create(self, key: str, group: str, **kwargs: Any) -> Any:
        return self.client.xgroup_create(self.prefix + key, group, **kwargs)

    def xreadgroup(
        self,
        group: str,
        consumer: str,
        streams: Mapping[str, Any],
        **kwargs: Any,
    ) -> Any:
        return self.client.xreadgroup(
            group,
            consumer,
            {self.prefix + key: value for key, value in streams.items()},
            **kwargs,
        )

    def xack(self, key: str, group: str, message: Any) -> Any:
        return self.client.xack(self.prefix + key, group, message)

    def xautoclaim(self, key: str, group: str, consumer: str, **kwargs: Any) -> Any:
        return self.client.xautoclaim(self.prefix + key, group, consumer, **kwargs)
