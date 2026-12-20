"""Run the pinned JobSpy adapter with fake local session and fixture responses only."""

from __future__ import annotations

import json
import time
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

from app.sources.connectors.boards.glassdoor_hk import GlassdoorHKConnector


def check_batch(size: int = 25, detail_status: int = 200) -> dict[str, Any]:
    import jobspy.glassdoor as implementation
    from jobspy.model import JobPost

    operations: list[str] = []
    ids = list(range(1001, 1001 + size))

    def graph(_self, operation, query, variables):
        operations.append(operation)
        if operation == "JobSearchResultsQuery":
            data = {
                "jobListings": {
                    "jobListings": [{"jobview": {"job": {"listingId": k}}} for k in ids]
                }
            }
            return SimpleNamespace(status_code=200, json=lambda: [{"data": data}])
        assert operation == "JobDetails"
        details = {
            f"j{k}": {"job": {"description": f"<p>Fixture requirements {k}</p>"}} for k in ids
        }
        return SimpleNamespace(status_code=detail_status, json=lambda: [{"data": details}])

    def job(_self, raw):
        key = raw["job"]["listingId"]
        return JobPost(
            id=f"gd-{key}",
            title=f"Engineer {key}",
            company="Fixture",
            job_url=f"https://example.test/job/{key}",
        )

    with (
        patch.object(implementation, "create_session", return_value=object()),
        patch.object(implementation.Glassdoor, "_search_variables", return_value={}),
        patch.object(implementation.Glassdoor, "_graph", graph),
        patch.object(implementation.Glassdoor, "_process_job", job),
        patch("socket.socket.connect", side_effect=AssertionError("offline fixture")),
    ):
        connector = GlassdoorHKConnector()
        start = time.perf_counter()
        rows = connector._call_scrape_jobs(search_term="Engineer", offset=0, results_wanted=size)
        cards = connector.parse_jobspy_rows(rows)
        usable = [
            d for c in cards if (d := connector.hydrate_detail_from_listing(c.to_listing_payload()))
        ]
        elapsed = (time.perf_counter() - start) * 1000
        assert len(cards) == size
        assert all(c.description and c.source_job_id in c.description for c in usable)
        return dict(
            operations=operations,
            unique=len({c.source_job_id for c in cards}),
            complete=len(usable),
            elapsed_ms=round(elapsed, 2),
        )


if __name__ == "__main__":
    print(json.dumps([check_batch() for _ in range(3)]))
