"""Supported salary currencies, explicit evidence, effective projection, and monthly bounds."""

from __future__ import annotations

from dataclasses import dataclass
import math
import re

from app.sources.registry import ALL_SOURCE_SPECS

SUPPORTED_SALARY_CURRENCIES = frozenset(
    {"AUD", "CAD", "CNY", "EUR", "GBP", "HKD", "JPY", "SGD", "USD"}
)

COUNTRY_DEFAULT_CURRENCY: dict[str, str] = {
    "HK": "HKD",
    "SG": "SGD",
}

SOURCE_DEFAULT_COUNTRY: dict[str, str] = {
    **{spec.key: spec.country_code for spec in ALL_SOURCE_SPECS},
    "manual": "HK",
}

_CURRENCY_ALIASES: dict[str, str] = {
    "HK$": "HKD",
    "US$": "USD",
    "S$": "SGD",
    "SG$": "SGD",
    "A$": "AUD",
    "AU$": "AUD",
    "CA$": "CAD",
}

# Note: bare "$" is intentionally NOT matched so Source Salary Currency remains NULL
# unless an explicit ISO code or unambiguous regional prefix (HK$, S$, SG$, US$, A$, AU$, CA$)
# is present. Single-letter "C$" remains unmapped (None) as ambiguous per regression tests.
_CURRENCY_EVIDENCE = re.compile(
    r"(?<![A-Za-z])(?:"
    + "|".join(sorted(SUPPORTED_SALARY_CURRENCIES))
    + r")(?![A-Za-z])"
    + r"|(?<![A-Za-z])(?:HK|US|SG|AU|CA)\s*\$"
    + r"|(?<![A-Za-z])(?-i:S|A)\s*\$"
    + r"|(?<![A-Za-z])[A-Za-z]{1,4}\$"
    + r"|(?<![A-Za-z])(?-i:[A-Z]{3})\s*\$",
    re.IGNORECASE,
)

_PERIOD_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "monthly",
        re.compile(
            r"(?:"
            r"\bper\s+(?:month|mth|mo)\b"
            r"|/\s*(?:month|mth|mo)\b"
            r"|\bp\.?\s*m\.?(?=\s|$|[),;/])"
            r"|\bmonthly\b"
            r"|月薪|每月|/\s*月"
            r")",
            re.IGNORECASE,
        ),
    ),
    (
        "annual",
        re.compile(
            r"(?:"
            r"\bper\s+(?:annum|year|yr)\b"
            r"|/\s*(?:annum|year|yr)\b"
            r"|\bp\.?\s*a\.?(?=\s|$|[),;/])"
            r"|\b(?:annual|annually|yearly)\b"
            r"|年薪|每年|/\s*年"
            r")",
            re.IGNORECASE,
        ),
    ),
    (
        "weekly",
        re.compile(
            r"(?:"
            r"\bper\s+(?:week|wk)\b"
            r"|/\s*(?:week|wk)\b"
            r"|(?<!bi-)(?<!bi\s)(?<!semi-)(?<!semi\s)\bweekly\b"
            r"|(?<![雙兩])[週周]薪|(?<![雙兩])每[週周]|/\s*(?<![雙兩])[週周]"
            r")",
            re.IGNORECASE,
        ),
    ),
    (
        "biweekly",
        re.compile(
            r"(?:"
            r"\b(?:bi-?weekly|fortnight(?:ly)?)\b"
            r"|\bper\s+fortnight\b"
            r"|\bevery\s+(?:2|two)\s+weeks?\b"
            r"|(?:雙|兩)[週周]"
            r")",
            re.IGNORECASE,
        ),
    ),
    (
        "daily",
        re.compile(
            r"(?:"
            r"\bper\s+day\b"
            r"|/\s*day\b"
            r"|\bdaily\b"
            r"|日薪|每日|/\s*日"
            r")",
            re.IGNORECASE,
        ),
    ),
    (
        "hourly",
        re.compile(
            r"(?:"
            r"\bper\s+(?:hour|hr)\b"
            r"|/\s*(?:hour|hr)\b"
            r"|\bhourly\b"
            r"|時薪|每小時|/\s*小時"
            r")",
            re.IGNORECASE,
        ),
    ),
)

_GLOBAL_USD_REMOTE_HINT_RE = re.compile(
    r"\b(?:global\s+remote|us\s+remote|remote\s+us|usd\s+equivalent)\b",
    re.IGNORECASE,
)

# Bare-$ high-value outlier thresholds (ADR-0013):
# When a bare-$ label lacks an explicit currency prefix and exceeds local typical bands,
# withhold local HKD/SGD inference rather than mislabeling an executive/USD package.
_BARE_DOLLAR_OUTLIER_THRESHOLDS: dict[str, dict[str, int]] = {
    "SG": {
        "annual": 250_000,
        "monthly": 25_000,
        "unknown": 250_000,
    },
    "HK": {
        "annual": 2_000_000,
        "monthly": 200_000,
        "unknown": 2_000_000,
    },
}

_IMPLICIT_MONTHLY_UPPER_BOUNDS: dict[str, int] = {
    "HKD": 150_000,
    "SGD": 30_000,
}

_VALID_PERIODS = frozenset(
    {"monthly", "annual", "weekly", "biweekly", "daily", "hourly"}
)


@dataclass(frozen=True)
class SalaryProjection:
    """Derived Effective Salary Currency and Normalized Monthly Salary projection."""

    salary_currency: str | None
    effective_salary_currency: str | None
    currency_inferred: bool
    salary_period: str | None
    normalized_monthly_salary_min: int | None
    normalized_monthly_salary_max: int | None


def salary_currency_evidence(label: str) -> frozenset[str | None]:
    """Extract explicit currency markers from a salary label.

    Bare '$' returns an empty frozenset. Unrecognized alphabetic '$' prefixes
    (such as 'C$' or 'NZD $') yield None so callers distinguish them from bare '$'.
    """
    if not isinstance(label, str) or not label:
        return frozenset()
    return frozenset(
        _CURRENCY_ALIASES.get(value, value)
        if value in _CURRENCY_ALIASES or value in SUPPORTED_SALARY_CURRENCIES
        else None
        for match in _CURRENCY_EVIDENCE.finditer(label)
        for value in [re.sub(r"\s+", "", match.group()).upper()]
    )


def detect_salary_period(text: str | None) -> str | None:
    """Detect explicit pay period from a salary label."""
    if not text or not isinstance(text, str):
        return None
    matched = [
        period for period, pattern in _PERIOD_PATTERNS if pattern.search(text)
    ]
    if len(matched) == 1:
        return matched[0]
    return None


def resolve_default_country_code(
    *,
    country_code: str | None = None,
    source_site: str | None = None,
) -> str | None:
    """Resolve two-letter ISO country code from explicit input or source default."""
    if isinstance(country_code, str) and len(country_code.strip()) == 2:
        return country_code.strip().upper()
    if isinstance(source_site, str) and source_site.strip():
        return SOURCE_DEFAULT_COUNTRY.get(source_site.strip().lower())
    return None


def _is_bare_dollar_outlier(
    *,
    salary_label: str | None,
    salary_min: int | None,
    salary_max: int | None,
    salary_period: str | None,
    country_code: str,
) -> bool:
    if salary_label and _GLOBAL_USD_REMOTE_HINT_RE.search(salary_label):
        return True
    amounts = [v for v in (salary_min, salary_max) if v is not None]
    if not amounts:
        return False
    peak = max(amounts)
    thresholds = _BARE_DOLLAR_OUTLIER_THRESHOLDS.get(country_code)
    if not thresholds:
        return False
    period_key = salary_period if salary_period in {"annual", "monthly"} else "unknown"
    return peak >= thresholds[period_key]


def _sanitize_salary_bound(value: int | float | None) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    try:
        numeric = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return numeric if numeric >= 0 else None


def resolve_effective_salary_and_monthly(
    *,
    salary_label: str | None = None,
    salary_min: int | None = None,
    salary_max: int | None = None,
    salary_currency: str | None = None,
    salary_period: str | None = None,
    country_code: str | None = None,
    source_site: str | None = None,
) -> SalaryProjection:
    """Project Effective Salary Currency (ADR-0007) and Normalized Monthly Salary (ADR-0013).

    Raw salary_currency (Source Salary Currency) is preserved untouched.
    Never performs cross-currency FX conversion.
    """
    clean_min = _sanitize_salary_bound(salary_min)
    clean_max = _sanitize_salary_bound(salary_max)

    explicit_currency: str | None = None
    if isinstance(salary_currency, str) and salary_currency.strip():
        explicit_currency = salary_currency.strip().upper()

    resolved_period: str | None = None
    if isinstance(salary_period, str) and salary_period.strip().lower() in _VALID_PERIODS:
        resolved_period = salary_period.strip().lower()
    else:
        resolved_period = detect_salary_period(salary_label)

    resolved_country = resolve_default_country_code(
        country_code=country_code,
        source_site=source_site,
    )
    local_currency = COUNTRY_DEFAULT_CURRENCY.get(resolved_country or "")

    has_numeric_bounds = clean_min is not None or clean_max is not None
    has_bare_dollar = (
        explicit_currency is None
        and isinstance(salary_label, str)
        and "$" in salary_label
        and not salary_currency_evidence(salary_label)
    )

    if explicit_currency is not None:
        effective_currency: str | None = explicit_currency
        currency_inferred = False
    elif (
        has_bare_dollar
        and has_numeric_bounds
        and local_currency is not None
        and resolved_country is not None
    ):
        if _is_bare_dollar_outlier(
            salary_label=salary_label,
            salary_min=clean_min,
            salary_max=clean_max,
            salary_period=resolved_period,
            country_code=resolved_country,
        ):
            effective_currency = None
            currency_inferred = False
        else:
            effective_currency = local_currency
            currency_inferred = True
    else:
        effective_currency = None
        currency_inferred = False

    normalized_min: int | None = None
    normalized_max: int | None = None
    if has_numeric_bounds:
        if resolved_period == "monthly":
            normalized_min = clean_min
            normalized_max = clean_max
        elif resolved_period == "annual":
            normalized_min = (
                round(clean_min / 12) if clean_min is not None else None
            )
            normalized_max = (
                round(clean_max / 12) if clean_max is not None else None
            )
        elif resolved_period is None and effective_currency in _IMPLICIT_MONTHLY_UPPER_BOUNDS:
            peak = max(v for v in (clean_min, clean_max) if v is not None)
            if peak < _IMPLICIT_MONTHLY_UPPER_BOUNDS[effective_currency]:
                normalized_min = clean_min
                normalized_max = clean_max

    return SalaryProjection(
        salary_currency=explicit_currency,
        effective_salary_currency=effective_currency,
        currency_inferred=currency_inferred,
        salary_period=resolved_period,
        normalized_monthly_salary_min=normalized_min,
        normalized_monthly_salary_max=normalized_max,
    )


__all__ = [
    "COUNTRY_DEFAULT_CURRENCY",
    "SOURCE_DEFAULT_COUNTRY",
    "SUPPORTED_SALARY_CURRENCIES",
    "SalaryProjection",
    "detect_salary_period",
    "resolve_default_country_code",
    "resolve_effective_salary_and_monthly",
    "salary_currency_evidence",
]
