"""Ordinary, current Source classifications and query adapters."""

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from app.source_classifications.adapters import (
        CTgoodjobsSourceClassificationAdapter,
        JobsDBSourceClassificationAdapter,
        OfferTodaySourceClassificationAdapter,
        SourceClassificationAdapter,
    )

__all__ = [
    "CTgoodjobsSourceClassificationAdapter",
    "JobsDBSourceClassificationAdapter",
    "OfferTodaySourceClassificationAdapter",
    "SourceClassificationAdapter",
]


def __getattr__(name: str) -> Any:
    """Keep the public aliases without starting discovery on domain import."""
    if name not in __all__:
        raise AttributeError(name)
    from app.source_classifications import adapters

    return getattr(adapters, name)
