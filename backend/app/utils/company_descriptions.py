"""Usable Company description semantics shared by SQL and execution.

The character set matches the frontend's ECMAScript String.trim(), including
BOM and Unicode spaces. Zero-width space is retained as content.
"""

from sqlalchemy import func

COMPANY_DESCRIPTION_WHITESPACE = (
    "\t\n\v\f\r \u00a0\u1680"
    "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a"
    "\u2028\u2029\u202f\u205f\u3000\ufeff"
)


def has_company_description(description: str | None) -> bool:
    return bool((description or "").strip(COMPANY_DESCRIPTION_WHITESPACE))


def company_description_present_clause(column):
    """NULL-safe SQL equivalent of has_company_description."""
    return (
        func.length(
            func.trim(func.coalesce(column, ""), COMPANY_DESCRIPTION_WHITESPACE)
        )
        > 0
    )


def effective_company_description(company: object) -> str | None:
    """Prefer the shared description while retaining unlinked and legacy data."""
    if company is None:
        return None
    if getattr(company, "canonical_employer_id", None) is not None:
        employer = getattr(company, "canonical_employer", None)
        if employer is not None:
            employer_description = getattr(employer, "ai_description", None)
            if isinstance(employer_description, str) and has_company_description(
                employer_description
            ):
                return employer_description
    company_description = getattr(company, "ai_description", None)
    return company_description if isinstance(company_description, str) else None
