"""Representable PostgreSQL LIMIT/OFFSET counts, independent of page caps."""

POSTGRESQL_MAX_LIMIT = 2**63 - 1


def page_offset(page: int, page_size: int) -> int:
    """Validate the offset pair after callers validate positive page/size."""
    offset = (page - 1) * page_size
    if offset > POSTGRESQL_MAX_LIMIT:
        raise ValueError("page exceeds the supported offset for page_size")
    return offset


def query_page_offset(page: int, page_size: int) -> int:
    """Give query callers the same domain with a readable query.page error."""
    try:
        return page_offset(page, page_size)
    except ValueError as error:
        # Worker schemas use page_offset without an HTTP application.
        from fastapi.exceptions import RequestValidationError

        raise RequestValidationError([{
            "type": "value_error",
            "loc": ("query", "page"),
            "msg": f"Value error, {error}",
            "input": page,
            "ctx": {"error": error},
        }]) from error
