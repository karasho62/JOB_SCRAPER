"""Normalize the optional JobSpy adapter's tabular response without importing pandas."""

from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation
import math
import re
from typing import Any


def jobspy_records(result: Any) -> list[Mapping[str, Any]]:
    if hasattr(result, "to_dict"):
        try:
            result = result.to_dict(orient="records")
        except Exception as exc:
            raise ValueError(f"JobSpy table conversion failed ({type(exc).__name__})") from None
    if not isinstance(result, Sequence) or isinstance(result, (str, bytes)):
        raise ValueError("JobSpy did not return a table")
    if any(not isinstance(row, Mapping) for row in result):
        raise ValueError("JobSpy returned an unreadable record")
    return list(result)


def jobspy_text(value: Any) -> str | None:
    """Pandas missing values must not become IDs or strings like '<NA>' and 'NaT'."""
    if value is None or isinstance(value, bool) or (isinstance(value, float) and not math.isfinite(value)):
        return None
    text = str(value).strip()
    if not text or text.casefold() in {"nan", "none", "nat", "<na>", "null"}:
        return None
    return text


_AMOUNT = re.compile(r"(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)(?:\.[0-9]+)?")


def jobspy_amount(value: Any) -> str | None:
    """Ignore missing or malformed evidence without losing the entire page."""
    if value is None:
        return None
    try:
        raw = str(value).strip()
    except (ValueError, TypeError):
        return None
    if len(raw) > 64 or not _AMOUNT.fullmatch(raw):
        return None
    try:
        amount = Decimal(raw.replace(",", ""))
    except InvalidOperation:
        return None
    formatted = format(amount, ",f")
    return formatted.rstrip("0").rstrip(".") if "." in formatted else formatted
