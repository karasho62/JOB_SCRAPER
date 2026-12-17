from datetime import UTC, datetime


def utc_now() -> datetime:
    """Return a timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def utc_now_naive() -> datetime:
    """UTC wall time for existing TIMESTAMP WITHOUT TIME ZONE columns."""
    return utc_now().replace(tzinfo=None)


def as_utc(value: datetime) -> datetime:
    """Normalize database timestamps to timezone-aware UTC.

    SQLite commonly returns a naive value even for ``timezone=True`` columns;
    those values were originally persisted as UTC by this application.
    """
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def posted_date_sort_key(value: datetime | None) -> tuple[bool, datetime]:
    """Return a comparable UTC key for an optional stored posting date.

    ``jobs.posted_date`` is a timezone-free calendar value, while some
    in-memory fixtures and service boundaries may provide an aware datetime.
    Ranking must compare both shapes without changing the stored or serialized
    evidence. Missing dates sort after every supplied date when callers sort
    this key in descending order.
    """

    return (
        value is not None,
        as_utc(value) if value is not None else datetime.min.replace(tzinfo=UTC),
    )
