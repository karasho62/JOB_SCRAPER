"""Shared canonical seniority fallback bounds for experience-year filtering."""

from __future__ import annotations

EXPERIENCE_LEVEL_FALLBACK_BOUNDS: dict[str, tuple[int | None, int | None]] = {
    # Matches backend/app/ai/schemas.py SENIORITY_DEFAULT_EXPERIENCE_BOUNDS plus
    # historical short aliases and virtual [0, 1] for explicit "not_specified".
    "not_specified": (0, 1),
    "internship": (0, 1),
    "entry_level": (0, 2),
    "entry": (0, 2),
    "junior_level": (1, 3),
    "junior": (1, 3),
    "mid_level": (3, 5),
    "mid": (3, 5),
    "senior_level": (5, None),
    "senior": (5, None),
    "lead_level": (7, None),
    "lead": (7, None),
    "manager_level": (5, None),
    "manager": (5, None),
    "director_level": (8, None),
    "director": (8, None),
    "executive_level": (10, None),
    "executive": (10, None),
}


def experience_levels_matching_window(
    query_from: int | None,
    query_to: int | None,
) -> tuple[str, ...]:
    """Return experience levels whose canonical fallback bounds overlap [query_from, query_to]."""
    matched: list[str] = []
    for level, (fallback_min, fallback_max) in EXPERIENCE_LEVEL_FALLBACK_BOUNDS.items():
        if query_from is not None and fallback_max is not None and fallback_max < query_from:
            continue
        if query_to is not None and fallback_min is not None and fallback_min > query_to:
            continue
        matched.append(level)
    return tuple(matched)
