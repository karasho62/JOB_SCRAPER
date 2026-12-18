"""Indeed HK connector backed by python-jobspy HTTP API (ADR-0017)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from app.sources.connectors.base import ListingCard
from app.sources.connectors.boards._jobspy_hk import HKJobSpyConnector


class IndeedHKConnector(HKJobSpyConnector):
    """HTTP-only Indeed Hong Kong connector via python-jobspy."""

    source_site = "indeed_hk"
    jobspy_site = "indeed"
    default_job_url_prefix = "https://hk.indeed.com/viewjob?jk="
    location_query = "Hong Kong"
    country_indeed = "Hong Kong"
    results_per_page = 25
    hours_old = 168


def parse_indeed_hk_rows(
    rows: list[Mapping[str, Any]],
    *,
    classification_id: str | None = None,
    classification_name: str | None = None,
) -> list[ListingCard]:
    """Pure parser converting raw Indeed HK jobspy records into ListingCards."""
    return IndeedHKConnector().parse_jobspy_rows(
        rows,
        classification_id=classification_id,
        classification_name=classification_name,
    )
