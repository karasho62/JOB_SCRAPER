"""Offline Source Classification label normalization and bundled catalog fallback."""

from __future__ import annotations

from threading import Lock

_BUNDLED_LABELS_LOCK = Lock()
_BUNDLED_CLASSIFICATION_LABELS: dict[str, str] | None = None


def _extract_native_id(classification_id: str) -> str:
    return (
        classification_id.split(":", 1)[1].strip()
        if ":" in classification_id
        else classification_id.strip()
    )


def is_raw_source_classification_label(
    classification_id: str,
    label: str | None,
) -> bool:
    """Return True when a Source Classification label is missing or just a raw code/ID."""
    cleaned = str(label or "").strip()
    if not cleaned:
        return True
    native_id = _extract_native_id(classification_id)
    return (
        cleaned.isdigit()
        or cleaned.casefold() == native_id.casefold()
        or cleaned.casefold() == classification_id.strip().casefold()
    )


def _load_bundled_labels() -> dict[str, str]:
    from app.scraper.ctgoodjobs.category_registry import get_static_ctgoodjobs_categories
    from app.source_classifications.adapters import (
        CTgoodjobsSourceClassificationAdapter,
        GenericSourceClassificationAdapter,
        JobsDBSourceClassificationAdapter,
        LinkedInSourceClassificationAdapter,
        OfferTodaySourceClassificationAdapter,
        SeekSourceClassificationAdapter,
    )
    from app.source_classifications.adapters.base import SourceClassificationAdapter
    from app.sources.registry import GENERIC_SOURCE_KEYS
    from app.sources.seek.config import JOBSTREET_SG_CONFIG

    adapters: tuple[SourceClassificationAdapter, ...] = (
        JobsDBSourceClassificationAdapter(),
        SeekSourceClassificationAdapter(JOBSTREET_SG_CONFIG),
        CTgoodjobsSourceClassificationAdapter(
            category_provider=get_static_ctgoodjobs_categories,
        ),
        OfferTodaySourceClassificationAdapter(live_discovery=False),
        LinkedInSourceClassificationAdapter(),
        *(
            GenericSourceClassificationAdapter(source_key)
            for source_key in GENERIC_SOURCE_KEYS
        ),
    )
    labels: dict[str, str] = {}
    for adapter in adapters:
        catalog = adapter.discover()
        for node in catalog.nodes:
            cid = node.classification_id
            label = str(node.native_label or "").strip()
            if cid and label and not is_raw_source_classification_label(cid, label):
                labels.setdefault(cid, label)
    return labels


def get_bundled_source_classification_labels() -> dict[str, str]:
    """Return cached offline classification_id -> label mappings across all adapters."""
    global _BUNDLED_CLASSIFICATION_LABELS
    cached = _BUNDLED_CLASSIFICATION_LABELS
    if cached is not None:
        return cached
    with _BUNDLED_LABELS_LOCK:
        cached = _BUNDLED_CLASSIFICATION_LABELS
        if cached is None:
            cached = _load_bundled_labels()
            _BUNDLED_CLASSIFICATION_LABELS = cached
    return cached


def resolve_source_classification_label(
    classification_id: str,
    node_label: str | None,
    registry_label: str | None = None,
) -> str:
    """Resolve raw numeric/slug source classification labels using registry and bundled catalogs."""
    cleaned = str(node_label or "").strip()
    native_id = _extract_native_id(classification_id)
    if cleaned and not is_raw_source_classification_label(classification_id, cleaned):
        return cleaned

    reg_cleaned = str(registry_label or "").strip()
    if reg_cleaned and not is_raw_source_classification_label(
        classification_id, reg_cleaned
    ):
        return reg_cleaned

    bundled_label = get_bundled_source_classification_labels().get(classification_id)
    if bundled_label:
        return bundled_label

    return cleaned or reg_cleaned or native_id or classification_id


__all__ = [
    "get_bundled_source_classification_labels",
    "is_raw_source_classification_label",
    "resolve_source_classification_label",
]
