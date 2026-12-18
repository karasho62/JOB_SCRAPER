"""Shared detail-validation and evidence helpers for HK recruitment agency connectors."""

from __future__ import annotations

from collections.abc import Sequence
import re
from typing import Any

from app.sources.connectors.base import clean_text

_SOFT_404_HEADING_RE = re.compile(
    r"\b(?:404|page not found|job not found|job has expired|no longer available|"
    r"position has been filled|vacancy has been filled|job expired)\b",
    re.IGNORECASE,
)
_EMP_SPLIT_RE = re.compile(r"\s*[,/|、]\s*")


def extract_raw_employment_tokens(*values: Any) -> list[str]:
    """Flatten and deduplicate ordered Source Employment Labels without stringifying lists."""
    tokens: list[str] = []
    seen: set[str] = set()

    def _add_token(raw_val: Any) -> None:
        cleaned = clean_text(raw_val)
        if not cleaned:
            return
        for part in _EMP_SPLIT_RE.split(cleaned):
            item = clean_text(part)
            if item and item.casefold() not in seen:
                seen.add(item.casefold())
                tokens.append(item)

    for value in values:
        if value is None:
            continue
        if isinstance(value, (list, tuple)):
            for entry in value:
                _add_token(entry)
        else:
            _add_token(value)
    return tokens


def format_employment_type_value(*values: Any) -> str | None:
    """Join raw employment tokens while preserving order and avoiding list repr strings."""
    tokens = extract_raw_employment_tokens(*values)
    return ", ".join(tokens) if tokens else None


def split_hierarchy_labels(raw_values: Sequence[str]) -> list[str]:
    """Expand 'Parent > Child' taxonomy strings into individual non-empty labels."""
    labels: list[str] = []
    seen: set[str] = set()
    for raw in raw_values:
        cleaned = clean_text(raw)
        if not cleaned:
            continue
        parts = [clean_text(part) for part in cleaned.split(">")] if ">" in cleaned else [cleaned]
        for part in parts:
            if part and part.casefold() not in seen:
                seen.add(part.casefold())
                labels.append(part)
    return labels


def merge_classification_paths(
    source_site: str,
    *entries: tuple[str | None, str | None, str | None],
) -> list[dict[str, Any]]:
    """Build deduplicated Source Classification Path entries with primary=False."""
    prefix = f"{str(source_site).strip().lower()}:"
    paths: list[dict[str, Any]] = []
    seen: set[str] = set()

    for raw_cls_id, raw_native_id, raw_label in entries:
        cls_id = clean_text(raw_cls_id)
        native_id = clean_text(raw_native_id)
        label = clean_text(raw_label)

        if cls_id and cls_id.startswith(prefix):
            native_id = native_id or cls_id[len(prefix):]
        elif cls_id:
            native_id = native_id or cls_id
            cls_id = f"{prefix}{cls_id}"
        elif native_id:
            if native_id.startswith(prefix):
                cls_id = native_id
                native_id = native_id[len(prefix):]
            else:
                cls_id = f"{prefix}{native_id}"
        elif label:
            slug = re.sub(r"[^a-z0-9]+", "_", label.lower()).strip("_")
            if not slug:
                continue
            native_id = slug
            cls_id = f"{prefix}{slug}"
        else:
            continue

        if cls_id in seen:
            continue
        seen.add(cls_id)
        paths.append(
            {
                "classification_id": cls_id,
                "native_id": native_id,
                "label": label or native_id,
                "primary": False,
            }
        )
    return paths


def validate_detail_html_and_description(
    *,
    source_site: str,
    soup: Any,
    has_structured_detail: bool,
    description: str | None,
) -> None:
    """Reject soft-404/expired agency pages and empty detail descriptions."""
    if not has_structured_detail:
        heading_parts = [
            clean_text(node.get_text(" ", strip=True))
            for node in soup.select("title, h1, h2")
        ]
        body_text = clean_text(soup.get_text(" ", strip=True)) or ""
        probe = " ".join(p for p in (*heading_parts, body_text[:600]) if p)
        if probe and _SOFT_404_HEADING_RE.search(probe):
            raise ValueError(
                f"{source_site} detail page unavailable (soft 404/expired)"
            )
    if not clean_text(description):
        raise ValueError(f"{source_site} detail page missing job description")
