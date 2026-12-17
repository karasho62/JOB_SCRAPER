"""SQL text expressions that agree with application-side string operations."""

from sqlalchemy import func

# SQL TRIM removes ordinary spaces by default. Python str.strip() also
# removes tabs, separator controls, non-breaking and ideographic spaces.
PYTHON_WHITESPACE = (
    "\t\n\v\f\r\x1c\x1d\x1e\x1f \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004"
    "\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"
)


def stripped_length(column):
    """NULL-safe SQL equivalent of len((value or "").strip())."""
    return func.length(func.trim(func.coalesce(column, ""), PYTHON_WHITESPACE))


def escape_like_literal(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
