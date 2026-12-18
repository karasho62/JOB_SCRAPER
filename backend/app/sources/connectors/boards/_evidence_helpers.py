"""Shared Source Classification Path & Source Employment Label evidence helpers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import re
from typing import Any

from app.sources.connectors.base import clean_text, stable_slug_id

_EMP_SPLIT_RE = re.compile(r"\s*[,/|、]\s*")
_NON_SLUG_RE = re.compile(r"[^a-z0-9_]+")


def extract_raw_employment_tokens(
    *sources: Any,
    split_strings: bool = True,
) -> list[str]:
    """Flatten raw Source employment values into ordered, deduplicated labels/codes."""
    tokens: list[str] = []
    seen: set[str] = set()

    def _add(raw_text: str | None) -> None:
        cleaned = clean_text(raw_text)
        if not cleaned or cleaned in {"-", "--", "N/A", "n/a"}:
            return
        lowered = cleaned.lower()
        if lowered not in seen:
            seen.add(lowered)
            tokens.append(cleaned)

    def _visit(value: Any) -> None:
        if value is None or isinstance(value, bool):
            return
        if isinstance(value, (list, tuple)):
            for item in value:
                _visit(item)
            return
        if isinstance(value, Mapping):
            candidate = (
                value.get("key")
                or value.get("code")
                or value.get("name")
                or value.get("label")
                or value.get("value")
            )
            _visit(candidate)
            return
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return
            if split_strings:
                for part in _EMP_SPLIT_RE.split(text):
                    _add(part)
            else:
                _add(text)
            return
        _add(str(value))

    for source in sources:
        _visit(source)
    return tokens


def _slug_native_id(text: str) -> str:
    slug = _NON_SLUG_RE.sub("_", text.strip().lower()).strip("_")
    return slug or f"u_{stable_slug_id(text)}"


def merge_classification_paths(
    source_site: str,
    *,
    base_id: str | None = None,
    base_name: str | None = None,
    existing: Any = None,
    extra: Sequence[tuple[str | None, str | None]] = (),
) -> list[dict[str, Any]]:
    """Build ordered, deduped Source Classification Path entries for GenericSourceEvidenceAdapter."""
    site = source_site.strip().lower()
    paths: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    def _append(raw_id: Any, raw_label: Any, *, primary: bool = False) -> None:
        cls_id = clean_text(raw_id) if raw_id is not None else None
        label = clean_text(raw_label) if raw_label is not None else None
        if not cls_id:
            if not label:
                return
            cls_id = _slug_native_id(label)
        if cls_id.lower().startswith(f"{site}:"):
            native_id = cls_id.split(":", 1)[1].strip()
            cls_id = f"{site}:{native_id}"
        else:
            native_id = cls_id.strip()
            cls_id = f"{site}:{native_id}"
        if not native_id:
            return
        dedupe_key = cls_id.lower()
        if dedupe_key in seen_ids:
            return
        seen_ids.add(dedupe_key)
        paths.append(
            {
                "classification_id": cls_id,
                "native_id": native_id,
                "label": label or native_id,
                "primary": primary,
            }
        )

    if isinstance(existing, (list, tuple)):
        for entry in existing:
            if isinstance(entry, Mapping):
                _append(
                    entry.get("classification_id") or entry.get("native_id"),
                    entry.get("label") or entry.get("name"),
                    primary=bool(entry.get("primary")),
                )

    _append(base_id, base_name, primary=False)
    for extra_id, extra_label in extra:
        _append(extra_id, extra_label, primary=False)

    return paths


def attach_source_evidence(
    raw_data: dict[str, Any],
    source_site: str,
    *,
    classification_id: str | None = None,
    classification_name: str | None = None,
    existing_classifications: Any = None,
    extra_classifications: Sequence[tuple[str | None, str | None]] = (),
    employment_sources: Sequence[Any] = (),
) -> dict[str, Any]:
    """Attach preserved Source Classification Paths and Source Employment Labels to raw_data."""
    if employment_sources:
        emp_tokens = extract_raw_employment_tokens(*employment_sources)
        if emp_tokens:
            raw_data["employment_types"] = emp_tokens
    cls_paths = merge_classification_paths(
        source_site,
        base_id=classification_id,
        base_name=classification_name,
        existing=existing_classifications,
        extra=extra_classifications,
    )
    if cls_paths:
        raw_data["source_classifications"] = cls_paths
    return raw_data
