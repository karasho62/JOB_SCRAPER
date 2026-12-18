"""Shared canonical seniority fallback bounds for experience-year filtering and enrichment."""

from __future__ import annotations

# Single canonical mapping from AI Enrichment experience_level to inclusive numeric year bounds.
SENIORITY_DEFAULT_EXPERIENCE_BOUNDS: dict[str, tuple[int, int | None]] = {
    "internship": (0, 1),
    "entry_level": (0, 2),
    "junior_level": (1, 3),
    "mid_level": (3, 5),
    "senior_level": (5, None),
    "lead_level": (7, None),
    "manager_level": (5, None),
    "director_level": (8, None),
    "executive_level": (10, None),
}

EXPERIENCE_LEVEL_ALIASES: dict[str, str] = {
    "not specified": "not_specified",
    "not-specified": "not_specified",
    "intern": "internship",
    "entry": "entry_level",
    "junior": "junior_level",
    "mid": "mid_level",
    "senior": "senior_level",
    "lead": "lead_level",
    "manager": "manager_level",
    "director": "director_level",
    "executive": "executive_level",
}

EXPERIENCE_LEVEL_FALLBACK_BOUNDS: dict[str, tuple[int | None, int | None]] = {
    # Virtual [0, 1] for explicit "not_specified" plus all canonical seniority defaults
    # and historical short aliases so search filters stay consistent across pre/post backfill rows.
    "not_specified": (0, 1),
    **SENIORITY_DEFAULT_EXPERIENCE_BOUNDS,
    **{
        alias: SENIORITY_DEFAULT_EXPERIENCE_BOUNDS[canonical]
        for alias, canonical in EXPERIENCE_LEVEL_ALIASES.items()
        if canonical in SENIORITY_DEFAULT_EXPERIENCE_BOUNDS
    },
}


def normalize_experience_level(value: object) -> str:
    """Normalize raw or historical short-alias seniority strings to canonical ExperienceLevel."""
    if value is None:
        return "not_specified"
    cleaned = str(value).strip().lower()
    if not cleaned:
        return "not_specified"
    return EXPERIENCE_LEVEL_ALIASES.get(cleaned, cleaned)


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
