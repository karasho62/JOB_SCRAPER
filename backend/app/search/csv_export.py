"""Metadata and defensive serialization helpers for CSV exports."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import re
from typing import Any

JOB_SEARCH_EXPORT_MAX_ROWS = 10000
JOB_SEARCH_EXPORT_FILENAME = "job-search-export.csv"
EXPORT_ROW_COUNT_HEADER = "X-Export-Row-Count"

_FORMULA_PREFIX_CHARS = ("=", "+", "-", "@")
_FORMULA_START_CHARS = ("\t", "\r", *_FORMULA_PREFIX_CHARS)
_LONE_SURROGATE_RE = re.compile(r"[\ud800-\udfff]")


def sanitize_utf8_text(value: str) -> str:
    """Strip NUL bytes and replace lone UTF-16 surrogates with U+FFFD."""
    cleaned = _LONE_SURROGATE_RE.sub("\ufffd", value.replace("\x00", ""))
    try:
        cleaned.encode("utf-8")
        return cleaned
    except UnicodeEncodeError:
        return cleaned.encode("utf-8", errors="replace").decode("utf-8")


def sanitize_csv_cell(value: Any) -> str:
    """Make one CSV cell UTF-8 safe and immune to spreadsheet formula evaluation."""
    if value is None:
        return ""
    text = sanitize_utf8_text(str(value))
    if not text:
        return ""
    if text[0] in _FORMULA_START_CHARS or text.lstrip(" ").startswith(_FORMULA_PREFIX_CHARS):
        return f"'{text}"
    return text


def sanitize_csv_row(row: Mapping[str, Any]) -> dict[str, str]:
    """Sanitize every cell in a CSV export mapping."""
    return {key: sanitize_csv_cell(val) for key, val in row.items()}


@dataclass(frozen=True)
class JobSearchCsvExport:
    content: str | bytes
    row_count: int | None
