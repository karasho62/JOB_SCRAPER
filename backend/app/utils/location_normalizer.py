from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Optional

from app.utils.salary_currency import resolve_default_country_code

# Hong Kong regions
REGION_HONG_KONG_WIDE = "Hong Kong-wide"
REGION_HONG_KONG_ISLAND = "Hong Kong Island"
REGION_KOWLOON = "Kowloon"
REGION_NEW_TERRITORIES = "New Territories"

# Singapore planning regions
REGION_SG_ISLANDWIDE = "Islandwide"
REGION_SG_CENTRAL = "Central"
REGION_SG_EAST = "East"
REGION_SG_NORTH = "North"
REGION_SG_NORTH_EAST = "North-East"
REGION_SG_WEST = "West"

REGION_OTHER = "Other"

HK_REGION_ORDER = [
    REGION_HONG_KONG_WIDE,
    REGION_HONG_KONG_ISLAND,
    REGION_KOWLOON,
    REGION_NEW_TERRITORIES,
    REGION_OTHER,
]

SG_REGION_ORDER = [
    REGION_SG_ISLANDWIDE,
    REGION_SG_CENTRAL,
    REGION_SG_EAST,
    REGION_SG_NORTH,
    REGION_SG_NORTH_EAST,
    REGION_SG_WEST,
    REGION_OTHER,
]

REGION_ORDER = [
    REGION_HONG_KONG_WIDE,
    REGION_HONG_KONG_ISLAND,
    REGION_KOWLOON,
    REGION_NEW_TERRITORIES,
    REGION_SG_ISLANDWIDE,
    REGION_SG_CENTRAL,
    REGION_SG_EAST,
    REGION_SG_NORTH,
    REGION_SG_NORTH_EAST,
    REGION_SG_WEST,
    REGION_OTHER,
]

REGION_ORDER_BY_COUNTRY = {
    "HK": HK_REGION_ORDER,
    "SG": SG_REGION_ORDER,
}

DISTRICT_TO_REGION = {
    "Central and Western District": REGION_HONG_KONG_ISLAND,
    "Eastern District": REGION_HONG_KONG_ISLAND,
    "Southern District": REGION_HONG_KONG_ISLAND,
    "Wan Chai District": REGION_HONG_KONG_ISLAND,
    "Kowloon City District": REGION_KOWLOON,
    "Kwun Tong District": REGION_KOWLOON,
    "Sham Shui Po District": REGION_KOWLOON,
    "Wong Tai Sin District": REGION_KOWLOON,
    "Yau Tsim Mong District": REGION_KOWLOON,
    "Islands District": REGION_NEW_TERRITORIES,
    "Kwai Tsing District": REGION_NEW_TERRITORIES,
    "North District": REGION_NEW_TERRITORIES,
    "Sai Kung District": REGION_NEW_TERRITORIES,
    "Sha Tin District": REGION_NEW_TERRITORIES,
    "Tai Po District": REGION_NEW_TERRITORIES,
    "Tsuen Wan District": REGION_NEW_TERRITORIES,
    "Tuen Mun District": REGION_NEW_TERRITORIES,
    "Yuen Long District": REGION_NEW_TERRITORIES,
}

SPECIAL_REGION_VALUES = {
    "Hong Kong SAR": REGION_HONG_KONG_WIDE,
    "Hong Kong": REGION_HONG_KONG_WIDE,
    REGION_HONG_KONG_ISLAND: REGION_HONG_KONG_ISLAND,
    REGION_KOWLOON: REGION_KOWLOON,
    REGION_NEW_TERRITORIES: REGION_NEW_TERRITORIES,
    "Others": REGION_OTHER,
    REGION_OTHER: REGION_OTHER,
}

# Singapore area/town -> planning region mapping
SG_DISTRICT_TO_REGION = {
    # West
    "Jurong East": REGION_SG_WEST,
    "Jurong West": REGION_SG_WEST,
    "Jurong": REGION_SG_WEST,
    "Tuas": REGION_SG_WEST,
    "Clementi": REGION_SG_WEST,
    "Bukit Batok": REGION_SG_WEST,
    "Boon Lay": REGION_SG_WEST,
    "Bukit Panjang": REGION_SG_WEST,
    "Choa Chu Kang": REGION_SG_WEST,
    "Pioneer": REGION_SG_WEST,
    # Central
    "Orchard": REGION_SG_CENTRAL,
    "Raffles Place": REGION_SG_CENTRAL,
    "Marina Bay": REGION_SG_CENTRAL,
    "Tanjong Pagar": REGION_SG_CENTRAL,
    "Novena": REGION_SG_CENTRAL,
    "Bishan": REGION_SG_CENTRAL,
    "Toa Payoh": REGION_SG_CENTRAL,
    "Queenstown": REGION_SG_CENTRAL,
    "One-North": REGION_SG_CENTRAL,
    "HarbourFront": REGION_SG_CENTRAL,
    "Bugis": REGION_SG_CENTRAL,
    "City Hall": REGION_SG_CENTRAL,
    "Clarke Quay": REGION_SG_CENTRAL,
    "Outram": REGION_SG_CENTRAL,
    "Shenton Way": REGION_SG_CENTRAL,
    "Downtown Core": REGION_SG_CENTRAL,
    "Kallang": REGION_SG_CENTRAL,
    "Bukit Merah": REGION_SG_CENTRAL,
    "Bukit Timah": REGION_SG_CENTRAL,
    "Newton": REGION_SG_CENTRAL,
    "River Valley": REGION_SG_CENTRAL,
    "Dhoby Ghaut": REGION_SG_CENTRAL,
    "Rochor": REGION_SG_CENTRAL,
    "Geylang": REGION_SG_CENTRAL,
    "Marine Parade": REGION_SG_CENTRAL,
    # East
    "Changi": REGION_SG_EAST,
    "Changi Business Park": REGION_SG_EAST,
    "Tampines": REGION_SG_EAST,
    "Bedok": REGION_SG_EAST,
    "Pasir Ris": REGION_SG_EAST,
    "Paya Lebar": REGION_SG_EAST,
    "Eunos": REGION_SG_EAST,
    "Ubi": REGION_SG_EAST,
    "Kaki Bukit": REGION_SG_EAST,
    # North
    "Woodlands": REGION_SG_NORTH,
    "Yishun": REGION_SG_NORTH,
    "Sembawang": REGION_SG_NORTH,
    "Admiralty": REGION_SG_NORTH,
    "Mandai": REGION_SG_NORTH,
    "Sungei Kadut": REGION_SG_NORTH,
    # North-East
    "Punggol": REGION_SG_NORTH_EAST,
    "Sengkang": REGION_SG_NORTH_EAST,
    "Hougang": REGION_SG_NORTH_EAST,
    "Serangoon": REGION_SG_NORTH_EAST,
    "Ang Mo Kio": REGION_SG_NORTH_EAST,
    "Seletar": REGION_SG_NORTH_EAST,
}

SG_SPECIAL_REGION_VALUES = {
    "Singapore": REGION_SG_ISLANDWIDE,
    "Singapore-wide": REGION_SG_ISLANDWIDE,
    "All Singapore": REGION_SG_ISLANDWIDE,
    "Republic of Singapore": REGION_SG_ISLANDWIDE,
    REGION_SG_ISLANDWIDE: REGION_SG_ISLANDWIDE,
    REGION_SG_CENTRAL: REGION_SG_CENTRAL,
    "Central Region": REGION_SG_CENTRAL,
    REGION_SG_EAST: REGION_SG_EAST,
    "East Region": REGION_SG_EAST,
    REGION_SG_NORTH: REGION_SG_NORTH,
    "North Region": REGION_SG_NORTH,
    REGION_SG_NORTH_EAST: REGION_SG_NORTH_EAST,
    "North East": REGION_SG_NORTH_EAST,
    "Northeast": REGION_SG_NORTH_EAST,
    "North-East Region": REGION_SG_NORTH_EAST,
    "North East Region": REGION_SG_NORTH_EAST,
    REGION_SG_WEST: REGION_SG_WEST,
    "West Region": REGION_SG_WEST,
    "Others": REGION_OTHER,
    REGION_OTHER: REGION_OTHER,
}

_SG_DISTRICT_LOOKUP: dict[str, tuple[str, str]] = {
    district.casefold(): (district, region)
    for district, region in SG_DISTRICT_TO_REGION.items()
}

_SG_SPECIAL_LOOKUP: dict[str, str] = {
    label.casefold(): region for label, region in SG_SPECIAL_REGION_VALUES.items()
}

_HK_DISTRICT_LOOKUP: dict[str, str] = {
    district.casefold(): district for district in DISTRICT_TO_REGION
}

_HK_SPECIAL_LOOKUP: dict[str, str] = {
    label.casefold(): region for label, region in SPECIAL_REGION_VALUES.items()
}

# Districts that exist in both Hong Kong and Singapore and must NOT trigger
# Singapore auto-detection when country_code is omitted.
_AMBIGUOUS_HK_SG_MARKERS = frozenset({"admiralty", "city hall"})

# Unambiguous Singapore markers that identify SG even when country_code is omitted.
_UNAMBIGUOUS_SG_MARKERS = frozenset(
    {
        *(
            district.casefold()
            for district in SG_DISTRICT_TO_REGION
            if district.casefold() not in _AMBIGUOUS_HK_SG_MARKERS
        ),
        "singapore",
        "singapore-wide",
        "all singapore",
        "republic of singapore",
        "islandwide",
        "north-east",
        "north east",
        "northeast",
        "central region",
        "east region",
        "north region",
        "north-east region",
        "west region",
    }
)


@dataclass(frozen=True)
class NormalizedLocation:
    region: str
    district: Optional[str]
    raw: str
    country_code: str = "HK"


_LOCATION_SPLIT_RE = re.compile(r"[,;/]")


def _split_location_parts(value: str) -> list[str]:
    return [part.strip() for part in _LOCATION_SPLIT_RE.split(value) if part.strip()]


def _looks_like_singapore_location(value: str) -> bool:
    if not value:
        return False
    lowered = value.casefold()
    if lowered in _UNAMBIGUOUS_SG_MARKERS:
        return True
    parts = [part.casefold() for part in _split_location_parts(value)]
    return any(part in _UNAMBIGUOUS_SG_MARKERS for part in parts)


def _normalize_sg_location(value: str) -> NormalizedLocation:
    if not value:
        return NormalizedLocation(
            region=REGION_OTHER,
            district=None,
            raw=value,
            country_code="SG",
        )

    lowered = value.casefold()
    if lowered in _SG_DISTRICT_LOOKUP:
        district, region = _SG_DISTRICT_LOOKUP[lowered]
        return NormalizedLocation(
            region=region,
            district=district,
            raw=value,
            country_code="SG",
        )
    if lowered in _SG_SPECIAL_LOOKUP:
        return NormalizedLocation(
            region=_SG_SPECIAL_LOOKUP[lowered],
            district=None,
            raw=value,
            country_code="SG",
        )

    parts = _split_location_parts(value)
    matched_district: str | None = None
    matched_region: str | None = None
    for part in parts:
        part_key = part.casefold()
        if matched_district is None and part_key in _SG_DISTRICT_LOOKUP:
            matched_district, district_region = _SG_DISTRICT_LOOKUP[part_key]
            matched_region = district_region
        elif part_key in _SG_SPECIAL_LOOKUP:
            special_region = _SG_SPECIAL_LOOKUP[part_key]
            if (
                matched_region is None
                or (
                    matched_region == REGION_OTHER
                    and special_region != REGION_OTHER
                )
                or (
                    matched_region == REGION_SG_ISLANDWIDE
                    and special_region not in {REGION_SG_ISLANDWIDE, REGION_OTHER}
                )
            ):
                matched_region = special_region

    if matched_region is not None:
        return NormalizedLocation(
            region=matched_region,
            district=matched_district,
            raw=value,
            country_code="SG",
        )

    return NormalizedLocation(
        region=REGION_OTHER,
        district=None,
        raw=value,
        country_code="SG",
    )


def normalize_location(
    raw: Optional[str],
    *,
    country_code: Optional[str] = None,
    source_site: Optional[str] = None,
) -> NormalizedLocation:
    value = raw.strip() if isinstance(raw, str) else ""
    resolved_country = resolve_default_country_code(
        country_code=country_code,
        source_site=source_site,
    )
    if resolved_country is None:
        resolved_country = "SG" if _looks_like_singapore_location(value) else "HK"

    if resolved_country == "SG":
        return _normalize_sg_location(value)

    lowered_value = value.casefold()
    if lowered_value in _HK_SPECIAL_LOOKUP:
        return NormalizedLocation(
            region=_HK_SPECIAL_LOOKUP[lowered_value],
            district=None,
            raw=value,
            country_code=resolved_country,
        )

    district = _extract_district(value)
    if district:
        return NormalizedLocation(
            region=DISTRICT_TO_REGION[district],
            district=district,
            raw=value,
            country_code=resolved_country,
        )

    parts = _split_location_parts(value)
    if len(parts) > 1:
        matched_hk_region: str | None = None
        for part in parts:
            part_region = _HK_SPECIAL_LOOKUP.get(part.casefold())
            if part_region is None:
                continue
            if (
                matched_hk_region is None
                or (
                    matched_hk_region == REGION_OTHER
                    and part_region != REGION_OTHER
                )
                or (
                    matched_hk_region == REGION_HONG_KONG_WIDE
                    and part_region not in {REGION_HONG_KONG_WIDE, REGION_OTHER}
                )
            ):
                matched_hk_region = part_region
        if matched_hk_region is not None:
            return NormalizedLocation(
                region=matched_hk_region,
                district=None,
                raw=value,
                country_code=resolved_country,
            )

    return NormalizedLocation(
        region=REGION_OTHER,
        district=None,
        raw=value,
        country_code=resolved_country,
    )


def _extract_district(value: str) -> Optional[str]:
    if not value:
        return None

    direct = _HK_DISTRICT_LOOKUP.get(value.casefold())
    if direct:
        return direct

    for part in _split_location_parts(value):
        candidate = _HK_DISTRICT_LOOKUP.get(part.casefold())
        if candidate:
            return candidate

    return None


__all__ = [
    "DISTRICT_TO_REGION",
    "HK_REGION_ORDER",
    "NormalizedLocation",
    "REGION_HONG_KONG_ISLAND",
    "REGION_HONG_KONG_WIDE",
    "REGION_KOWLOON",
    "REGION_NEW_TERRITORIES",
    "REGION_ORDER",
    "REGION_ORDER_BY_COUNTRY",
    "REGION_OTHER",
    "REGION_SG_CENTRAL",
    "REGION_SG_EAST",
    "REGION_SG_ISLANDWIDE",
    "REGION_SG_NORTH",
    "REGION_SG_NORTH_EAST",
    "REGION_SG_WEST",
    "SG_DISTRICT_TO_REGION",
    "SG_REGION_ORDER",
    "SG_SPECIAL_REGION_VALUES",
    "SPECIAL_REGION_VALUES",
    "normalize_location",
]
