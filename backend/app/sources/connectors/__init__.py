"""Connector registry mapping generic source_site keys to BaseSourceConnector factories."""

from __future__ import annotations

from collections.abc import Callable
from importlib import import_module
from typing import cast

from app.sources.connectors.base import BaseSourceConnector

_CONNECTOR_PATHS: dict[str, tuple[str, str]] = {
    # Ecosystems (5)
    "hkstp": ("app.sources.connectors.ecosystems.hkstp", "HKSTPOpenDataConnector"),
    "hkstp_careers": (
        "app.sources.connectors.ecosystems.hkstp_careers",
        "HKSTPCareersConnector",
    ),
    "jobs_gov_hk": (
        "app.sources.connectors.ecosystems.jobs_gov_hk",
        "JobsGovHKConnector",
    ),
    "gov_csb": ("app.sources.connectors.ecosystems.gov_csb", "GovCSBConnector"),
    "cyberport": ("app.sources.connectors.ecosystems.cyberport", "CyberportConnector"),
    # Job Boards (10)
    "indeed_hk": ("app.sources.connectors.boards.indeed_hk", "IndeedHKConnector"),
    "glassdoor_hk": (
        "app.sources.connectors.boards.glassdoor_hk",
        "GlassdoorHKConnector",
    ),
    "efinancialcareers": (
        "app.sources.connectors.boards.efinancialcareers",
        "EFinancialCareersConnector",
    ),
    "cpjobs": ("app.sources.connectors.boards.cpjobs", "CPJobsConnector"),
    "jobmarket_hk": (
        "app.sources.connectors.boards.jobmarket_hk",
        "JobMarketHKConnector",
    ),
    "recruit_hk": ("app.sources.connectors.boards.recruit_hk", "RecruitHKConnector"),
    "moovup": ("app.sources.connectors.boards.moovup", "MoovupConnector"),
    "wantedly": ("app.sources.connectors.boards.wantedly", "WantedlyHKConnector"),
    "jump_mingpao": (
        "app.sources.connectors.boards.jump_mingpao",
        "JumpMingPaoConnector",
    ),
    "wellfound": ("app.sources.connectors.boards.wellfound", "WellfoundHKConnector"),
    # Recruitment Agencies (10)
    "michael_page": (
        "app.sources.connectors.agencies.michael_page",
        "MichaelPageHKConnector",
    ),
    "hays": ("app.sources.connectors.agencies.hays", "HaysHKConnector"),
    "randstad": ("app.sources.connectors.agencies.randstad", "RandstadHKConnector"),
    "robert_half": (
        "app.sources.connectors.agencies.robert_half",
        "RobertHalfHKConnector",
    ),
    "robert_walters": (
        "app.sources.connectors.agencies.robert_walters",
        "RobertWaltersHKConnector",
    ),
    "adecco_hk": ("app.sources.connectors.agencies.adecco_hk", "AdeccoHKConnector"),
    "ambition_hk": (
        "app.sources.connectors.agencies.ambition_hk",
        "AmbitionHKConnector",
    ),
    "morgan_mckinley": (
        "app.sources.connectors.agencies.morgan_mckinley",
        "MorganMcKinleyHKConnector",
    ),
    "morgan_philips": (
        "app.sources.connectors.agencies.morgan_philips",
        "MorganPhilipsHKConnector",
    ),
    "links_international": (
        "app.sources.connectors.agencies.links_international",
        "LinksInternationalConnector",
    ),
}

_CUSTOM_FACTORIES: dict[str, Callable[[], BaseSourceConnector]] = {}


def register_connector_factory(
    source_site: str,
    factory: Callable[[], BaseSourceConnector],
) -> None:
    _CUSTOM_FACTORIES[str(source_site).strip().lower()] = factory


def get_connector(source_site: str) -> BaseSourceConnector:
    normalized = str(source_site or "").strip().lower()
    if normalized in _CUSTOM_FACTORIES:
        return _CUSTOM_FACTORIES[normalized]()
    target = _CONNECTOR_PATHS.get(normalized)
    if target is None:
        raise KeyError(f"No generic connector registered for source_site={source_site!r}")
    module_path, class_name = target
    module = import_module(module_path)
    cls = getattr(module, class_name)
    return cast(BaseSourceConnector, cls())


def list_registered_connector_keys() -> tuple[str, ...]:
    return tuple(dict.fromkeys([*_CONNECTOR_PATHS.keys(), *_CUSTOM_FACTORIES.keys()]))
