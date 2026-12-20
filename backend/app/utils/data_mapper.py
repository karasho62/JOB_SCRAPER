"""
Data Mapper - Utilities for transforming scraped data to database schema.

Handles data transformation, validation, and field mapping.
"""

import logging
import re
from typing import Dict, Any, List, Optional, Tuple
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from app.utils.salary_currency import (
    resolve_default_country_code,
    resolve_effective_salary_and_monthly,
    salary_currency_evidence,
)
from app.utils.source_identity import (
    build_compat_company_id,
    build_compat_job_id,
    normalize_source_site,
    strip_source_prefix,
)

logger = logging.getLogger(__name__)

_ENGLISH_MONTHS = {
    alias: index
    for index, name in enumerate(
        "january february march april may june july august september october november december".split(),
        start=1,
    )
    for alias in (name, name[:3])
}


def parse_english_listing_day(value: str) -> datetime | None:
    """Read an explicit calendar day independently of the NAS process locale."""
    parts = re.fullmatch(r"([0-9]{1,2})\s+([a-zA-Z]{3,9})\s+([0-9]{4})", value.strip())
    if parts is None:
        return None
    month = _ENGLISH_MONTHS.get(parts[2].lower())
    if month is None:
        return None
    try:
        return datetime(int(parts[3]), month, int(parts[1]))
    except ValueError:
        return None


def _namespace_source_id(source_site: str, raw_value: Any) -> Any:
    if not isinstance(raw_value, str):
        return raw_value
    normalized = raw_value.strip()
    if not normalized:
        return normalized
    normalized_source = normalize_source_site(source_site)
    if normalized_source == "jobsdb":
        return strip_source_prefix(normalized, normalized_source)
    compat = build_compat_job_id(normalized_source, normalized)
    if compat.startswith(f"{normalized_source}:"):
        return compat
    raw_id = strip_source_prefix(normalized, normalized_source)
    return f"{normalized_source}:{raw_id}"


def _namespace_company_id(source_site: str, raw_value: Any) -> Any:
    if not isinstance(raw_value, str):
        return raw_value
    normalized = raw_value.strip()
    if not normalized:
        return normalized
    normalized_source = normalize_source_site(source_site)
    if normalized_source == "jobsdb":
        return strip_source_prefix(normalized, normalized_source)
    compat = build_compat_company_id(normalized_source, normalized)
    if compat.startswith(f"{normalized_source}:"):
        return compat
    raw_id = strip_source_prefix(normalized, normalized_source)
    return f"{normalized_source}:{raw_id}"


def _namespace_ctgoodjobs_id(raw_value: Any) -> Any:
    return _namespace_source_id("ctgoodjobs", raw_value)


def parse_listing_date(date_string: Optional[str]) -> Optional[datetime]:
    """
    Parse listing date string to datetime object.

    Handles ISO timestamps, English calendar dates and relative listing ages.

    OfferToday formats:
    - "\u767c\u5e03\u65bc3\u500b\u6708\u524d" (published 3 months ago)
    - "\u66f4\u65b0\u65bc3\u500b\u6708\u524d" (updated 3 months ago)
    - "\u767c\u5e03\u65bc06-15" (published on Jun 15)
    - "\u66f4\u65b0\u65bc06-24" (updated on Jun 24)

    Args:
        date_string: Date string to parse

    Returns:
        datetime object or None if parsing fails
    """
    if not isinstance(date_string, str) or not date_string.strip():
        return None

    # Try OfferToday Chinese relative date formats first
    if "\u6708" in date_string:  # contains "月"
        # e.g., "發布於3個月前", "更新於近3個月"
        m = re.search(r"(\d+)\u500b\u6708", date_string)  # "X個月"
        if m:
            months = int(m.group(1))
            now = datetime.now(timezone.utc)
            is_nearly = "\u8fd1" in date_string  # "近" — nearly
            days = int(months * 30 * 0.85) if is_nearly else months * 30
            try:
                return datetime(now.year, now.month, now.day) - timedelta(days=days)
            except OverflowError:
                return None
        return None

    stripped = date_string.strip()

    # Parse full ISO 8601 dates/datetimes (e.g. "2024-03-15", "2024-03-15T10:30:00Z")
    # BEFORE checking short MM-DD patterns so YYYY-MM-DD never loses its year.
    try:
        iso_candidate = (
            stripped[:-1] + "+00:00" if stripped.endswith("Z") else stripped
        )
        return datetime.fromisoformat(iso_candidate)
    except (ValueError, TypeError):
        pass

    calendar_day = parse_english_listing_day(stripped)
    if calendar_day is not None:
        return calendar_day

    # Parse English relative dates from LinkedIn / SEEK DOM cards
    # e.g. "just now", "today", "yesterday", "24 minutes ago", "3 hours ago",
    # "4 days ago", "2 weeks ago", "1 month ago", "8h ago", "18d ago"
    rel_clean = re.sub(r"[•·].*$", "", stripped).strip().lower()
    now_utc = datetime.now(timezone.utc)
    chinese_age = re.fullmatch(r"([0-9]{1,5})\s*(天|小時|小时|分鐘|分钟)前", rel_clean)
    if chinese_age:
        minutes_per_unit = {"天": 1440, "小時": 60, "小时": 60, "分鐘": 1, "分钟": 1}
        delta = timedelta(minutes=int(chinese_age[1]) * minutes_per_unit[chinese_age[2]])
        return (now_utc - delta).replace(tzinfo=None)
    if rel_clean in {"just now", "today", "0 minutes ago", "0 hours ago"}:
        return now_utc.replace(tzinfo=None)
    if rel_clean == "yesterday":
        return (now_utc - timedelta(days=1)).replace(tzinfo=None)
    rel_match = re.fullmatch(
        r"(?:reposted\s+|posted\s+)?(\d+)\+?\s*(s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hrs|hour|hours|d|day|days|w|wk|wks|week|weeks|mo|mon|month|months|y|yr|yrs|year|years)\s+ago",
        rel_clean,
    )
    if rel_match:
        amount = int(rel_match.group(1))
        unit = rel_match.group(2)
        try:
            if unit in {"s", "sec", "secs", "second", "seconds"}:
                delta = timedelta(seconds=amount)
            elif unit in {"m", "min", "mins", "minute", "minutes"}:
                delta = timedelta(minutes=amount)
            elif unit in {"h", "hr", "hrs", "hour", "hours"}:
                delta = timedelta(hours=amount)
            elif unit in {"d", "day", "days"}:
                delta = timedelta(days=amount)
            elif unit in {"w", "wk", "wks", "week", "weeks"}:
                delta = timedelta(weeks=amount)
            elif unit in {"mo", "mon", "month", "months"}:
                delta = timedelta(days=amount * 30)
            else:
                delta = timedelta(days=amount * 365)
            return (now_utc - delta).replace(tzinfo=None)
        except OverflowError:
            return None

    # Try OfferToday short date formats: "發布於06-15", "更新於06-24"
    short_m = re.search(r"(?<!\d)(\d{2})-(\d{2})$", stripped)
    if short_m:
        month = int(short_m.group(1))
        day = int(short_m.group(2))
        now = datetime.now(timezone.utc)
        year = now.year
        # If the parsed month/day is in the future relative to today, roll back to previous year
        if (month, day) > (now.month, now.day):
            year = now.year - 1
        try:
            return datetime(year, month, day)
        except ValueError:
            return None

    logger.warning("Failed to parse listing date (length=%d)", len(stripped))
    return None


def join_work_types(work_types: Optional[List[str]]) -> Optional[str]:
    """
    Convert work types array to comma-separated string.

    Args:
        work_types: List of work type strings (e.g., ["Full-time", "Permanent"])

    Returns:
        Comma-separated string or None if empty
    """
    if not work_types:
        return None

    try:
        return ", ".join(str(wt) for wt in work_types if wt)
    except Exception as e:
        logger.warning(f"Failed to join work types: {e}")
        return None


def parse_salary_range(
    salary_label: Optional[str],
) -> Tuple[Optional[int], Optional[int], Optional[str]]:
    """
    Parse salary label string into min, max, and currency.

    Handles formats:
    - "HK$30,000 - HK$40,000"
    - "S$5,000 - S$7,000 per month"
    - "SGD 4,000 - 6,000"
    - "SGD 72,000 - 84,000 per annum"
    - "$5,000 - $7,000 per month" (bare '$' -> salary_currency=None)
    - "HK$30K - HK$40K"
    - "HK$25.5K - HK$30K"
    - "Negotiable"
    - None or empty

    Args:
        salary_label: Raw salary string from a collected Source

    Returns:
        Tuple of (salary_min, salary_max, explicitly evidenced currency).
        Unknown currency stays None; mixed currencies have no comparable bounds.
        Original units remain in the label, without pay-period conversion.
        Numeric bounds require complete, exact stored-integer amount evidence.
    """
    if not isinstance(salary_label, str) or not salary_label.strip():
        return None, None, None

    # Clean the string
    salary_str = salary_label.strip()
    currencies = salary_currency_evidence(salary_str)
    if len(currencies) > 1:
        return None, None, None
    currency = next(iter(currencies), None)

    # Check for non-numeric salary labels
    if salary_str.lower() in ['negotiable', 'competitive', 'not specified', '']:
        return None, None, currency

    if '$' in salary_str:
        # Consume complete monetary tokens; never accept 25 as the prefix of 25.5K.
        matches = list(
            re.finditer(
                r'\$\s*([+-]?[\d.,]+)(?:\s*([Kk]))?(?![A-Za-z\d_.,])',
                salary_str,
            )
        )
        if not 1 <= len(matches) <= 2 or len(matches) != salary_str.count('$'):
            return None, None, currency
        raw_values = [_parse_salary_value(match[1], match[2]) for match in matches]
        values = [value for value in raw_values if value is not None]
        if len(values) != len(raw_values):
            return None, None, currency
        if len(values) == 2:
            separator = salary_str[matches[0].end():matches[1].start()]
            if not re.fullmatch(
                r'\s*(?:[-–—]|to|至)\s*(?:[A-Za-z]{1,4}\s*)?',
                separator,
                re.IGNORECASE,
            ):
                return None, None, currency
            if values[0] > values[1]:
                return None, None, currency
            return values[0], values[1], currency
        # An unsupported second range endpoint is not evidence of an exact salary.
        if re.match(r'\s*(?:[-–—]|to\b|至)',
                    salary_str[matches[0].end():], re.IGNORECASE):
            return None, None, currency
        return values[0], values[0], currency

    if currency is not None:
        iso_token = re.escape(currency)
        iso_match = re.search(
            rf'(?<![A-Za-z]){iso_token}\s*'
            r'([+-]?[\d.,]+)(?:\s*([Kk]))?(?![A-Za-z\d_.,])'
            r'(?:\s*(?:[-–—]|to\b|至)\s*'
            rf'(?:{iso_token}\s*)?'
            r'([+-]?[\d.,]+)(?:\s*([Kk]))?(?![A-Za-z\d_.,]))?',
            salary_str,
            re.IGNORECASE,
        )
        if not iso_match:
            return None, None, currency
        trailing = salary_str[iso_match.end():]
        # Reject extra currency mentions (e.g. "+ SGD 1,000 bonus") or extra numeric add-ons.
        if re.search(rf'(?<![A-Za-z]){iso_token}(?![A-Za-z])', trailing, re.IGNORECASE):
            return None, None, currency
        if re.match(r'\s*(?:\+|plus\b)\s*[\d.,]+', trailing, re.IGNORECASE):
            return None, None, currency
        first_val = _parse_salary_value(iso_match.group(1), iso_match.group(2))
        if first_val is None:
            return None, None, currency
        if iso_match.group(3) is not None:
            second_val = _parse_salary_value(iso_match.group(3), iso_match.group(4))
            if second_val is None or first_val > second_val:
                return None, None, currency
            return first_val, second_val, currency
        if re.match(r'\s*(?:[-–—]|to\b|至)', trailing, re.IGNORECASE):
            return None, None, currency
        return first_val, first_val, currency

    return None, None, currency


def _parse_salary_value(amount_str: str, suffix: Optional[str]) -> Optional[int]:
    """Return an exact nonnegative amount representable by the stored Integer."""
    try:
        if not re.fullmatch(r'[+-]?(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d+)?', amount_str):
            return None
        numerator, denominator = Decimal(amount_str.replace(',', '')).as_integer_ratio()
        if suffix:
            if suffix.lower() != 'k':
                return None
            numerator *= 1000
        value, remainder = divmod(numerator, denominator)
        return value if remainder == 0 and 0 <= value <= 2147483647 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def map_scraped_company_to_db(
    scraped_job: Dict[str, Any],
    *,
    source_site: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Extract company data from scraped job and map to Company schema.

    Handles both list API format and detail scraper format across SEEK sites.
    """
    try:
        resolved_source = normalize_source_site(
            source_site or scraped_job.get("source_site") or "jobsdb"
        )
        raw_company_id = scraped_job.get("advertiser_id") or scraped_job.get("company_id")
        source_company_id = (
            strip_source_prefix(raw_company_id, resolved_source)
            if isinstance(raw_company_id, str) and raw_company_id.strip()
            else raw_company_id
        )
        compat_company_id = (
            _namespace_company_id(resolved_source, str(source_company_id))
            if source_company_id is not None and str(source_company_id).strip()
            else source_company_id
        )
        advertiser = scraped_job.get("advertiser")
        advertiser_name = (
            advertiser.get("name") if isinstance(advertiser, dict) else None
        )
        company_data = {
            "source_site": resolved_source,
            "source_company_id": source_company_id,
            "company_id": compat_company_id,
            "name": (
                scraped_job.get("company_name") or
                scraped_job.get("advertiser_name") or
                advertiser_name or
                "Unknown Company"
            ),
            "location": scraped_job.get("location"),
        }
        return company_data
    except Exception as e:
        logger.error(f"Error mapping company data: {e}")
        raise


def map_scraped_job_to_db(
    scraped_job: Dict[str, Any],
    company_id: str,
    *,
    source_site: Optional[str] = None,
    country_code: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Transform scraped job data to Job database schema.

    Handles both list API format and detail scraper format across SEEK sites.
    Preserves raw salary_min/max/period/currency while projecting effective
    currency and normalized monthly salary bounds.
    """
    try:
        resolved_source = normalize_source_site(
            source_site or scraped_job.get("source_site") or "jobsdb"
        )
        resolved_country = resolve_default_country_code(
            country_code=country_code or scraped_job.get("country_code"),
            source_site=resolved_source,
        ) or "HK"

        # Handle work_type (detail scraper) vs work_types (list API)
        work_type = scraped_job.get("work_type")
        if not work_type:
            work_type = join_work_types(scraped_job.get("work_types"))

        # Handle description: detail scraper has description_html, list API has teaser
        description = (
            scraped_job.get("description_html") or
            scraped_job.get("abstract") or
            scraped_job.get("teaser")
        )

        # Parse salary range
        salary_label = scraped_job.get("salary_label") or scraped_job.get("salary")
        salary_min, salary_max, salary_currency = parse_salary_range(
            salary_label if isinstance(salary_label, str) else None
        )
        projection = resolve_effective_salary_and_monthly(
            salary_label=salary_label if isinstance(salary_label, str) else None,
            salary_min=salary_min,
            salary_max=salary_max,
            salary_currency=salary_currency,
            salary_period=scraped_job.get("salary_period"),
            country_code=resolved_country,
            source_site=resolved_source,
        )

        raw_job_id = (
            scraped_job.get("external_id")
            or scraped_job.get("source_job_id")
            or scraped_job.get("jobsdb_id")
        )
        source_job_id = (
            strip_source_prefix(raw_job_id, resolved_source)
            if isinstance(raw_job_id, str) and raw_job_id.strip()
            else raw_job_id
        )
        compat_job_id = (
            _namespace_source_id(resolved_source, str(source_job_id))
            if source_job_id is not None and str(source_job_id).strip()
            else source_job_id
        )

        job_data = {
            # job_id: detail scraper uses jobsdb_id, list API uses external_id
            "job_id": compat_job_id,
            "source_site": resolved_source,
            "source_job_id": source_job_id,
            "company_id": company_id,
            "title": scraped_job.get("title"),
            "description": description,
            "salary_range": salary_label,
            "salary_min": salary_min,
            "salary_max": salary_max,
            "salary_currency": salary_currency,
            "salary_period": projection.salary_period,
            "effective_salary_currency": projection.effective_salary_currency,
            "currency_inferred": projection.currency_inferred,
            "normalized_monthly_salary_min": projection.normalized_monthly_salary_min,
            "normalized_monthly_salary_max": projection.normalized_monthly_salary_max,
            "country_code": resolved_country,
            "location": scraped_job.get("location"),
            "employment_type": work_type,
            "source_classification_id": scraped_job.get("classification_id"),
            "source_classification_name": (
                scraped_job.get("classification_name") or scraped_job.get("classification")
            ),
            "source_subclassification_id": scraped_job.get("subclassification_id"),
            "source_subclassification_name": scraped_job.get("subclassification"),
            "posted_date": parse_listing_date(scraped_job.get("listing_date")),
            "raw_data": scraped_job,
        }
        return job_data
    except Exception as e:
        logger.error(f"Error mapping job data: {e}")
        raise


def map_source_scraped_company_to_db(scraped_job: Dict[str, Any]) -> Dict[str, Any]:
    """Source-aware wrapper for company mapping.

    Source job classifications are never Company Industry evidence.
    """
    source_site = scraped_job.get("source_site")
    company_data = map_scraped_company_to_db(scraped_job, source_site=source_site)
    if source_site == "ctgoodjobs":
        company_data["source_site"] = "ctgoodjobs"
        company_data["source_company_id"] = str(scraped_job.get("company_id") or "").strip() or None
        company_data["company_id"] = _namespace_ctgoodjobs_id(company_data.get("company_id"))
    return company_data


def _parse_optional_iso_datetime(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        parsed = parse_listing_date(value)
        if parsed is not None:
            return parsed
        # CTgoodjobs dates are often ISO-like but without trailing Z.
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            return None
    return None


def map_ctgoodjobs_scraped_job_to_db(
    scraped_job: Dict[str, Any],
    company_id: str,
    *,
    country_code: Optional[str] = None,
) -> Dict[str, Any]:
    """Map a CTgoodjobs merged payload into the Job DB schema."""
    resolved_source = scraped_job.get("source_site") or "ctgoodjobs"
    resolved_country = resolve_default_country_code(
        country_code=country_code or scraped_job.get("country_code"),
        source_site=resolved_source,
    ) or "HK"
    salary_label = scraped_job.get("salary_range") or scraped_job.get("salary")
    parsed_salary_min, parsed_salary_max, parsed_salary_currency = parse_salary_range(
        salary_label if isinstance(salary_label, str) else None
    )

    salary_min = scraped_job.get("salary_min")
    if not isinstance(salary_min, int) or isinstance(salary_min, bool):
        salary_min = parsed_salary_min

    salary_max = scraped_job.get("salary_max")
    if not isinstance(salary_max, int) or isinstance(salary_max, bool):
        salary_max = parsed_salary_max

    salary_currency = scraped_job.get("salary_currency")
    if not isinstance(salary_currency, str) or not salary_currency.strip():
        salary_currency = parsed_salary_currency
    else:
        salary_currency = salary_currency.strip().upper()

    projection = resolve_effective_salary_and_monthly(
        salary_label=salary_label if isinstance(salary_label, str) else None,
        salary_min=salary_min,
        salary_max=salary_max,
        salary_currency=salary_currency,
        salary_period=scraped_job.get("salary_period"),
        country_code=resolved_country,
        source_site=resolved_source,
    )

    description = (
        scraped_job.get("description_html")
        or scraped_job.get("description_text")
        or scraped_job.get("description")
    )

    return {
        "job_id": scraped_job.get("job_id"),
        "source_site": resolved_source,
        "source_job_id": str(scraped_job.get("job_id") or "").removeprefix("ctgoodjobs:"),
        "company_id": company_id,
        "title": scraped_job.get("title"),
        "description": description,
        "salary_range": salary_label,
        "salary_min": salary_min,
        "salary_max": salary_max,
        "salary_currency": salary_currency,
        "salary_period": projection.salary_period,
        "effective_salary_currency": projection.effective_salary_currency,
        "currency_inferred": projection.currency_inferred,
        "normalized_monthly_salary_min": projection.normalized_monthly_salary_min,
        "normalized_monthly_salary_max": projection.normalized_monthly_salary_max,
        "country_code": resolved_country,
        "experience_min_years": scraped_job.get("experience_min_years"),
        "experience_max_years": scraped_job.get("experience_max_years"),
        "location": scraped_job.get("location"),
        "employment_type": scraped_job.get("employment_type"),
        "source_classification_id": scraped_job.get("source_classification_id"),
        "source_classification_name": scraped_job.get("source_classification_name"),
        "source_subclassification_id": scraped_job.get("source_subclassification_id"),
        "source_subclassification_name": scraped_job.get("source_subclassification_name"),
        "posted_date": _parse_optional_iso_datetime(scraped_job.get("posted_date")),
        "raw_data": scraped_job,
    }


def map_source_scraped_job_to_db(scraped_job: Dict[str, Any], company_id: str) -> Dict[str, Any]:
    """Source-aware wrapper for job mapping.

    JobsDB mapping behavior must remain unchanged when `source_site` is absent.
    """
    if scraped_job.get("source_site") == "ctgoodjobs":
        return map_ctgoodjobs_scraped_job_to_db(scraped_job, company_id)
    return map_scraped_job_to_db(scraped_job, company_id)
