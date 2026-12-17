"""OfferToday identity evidence relevant to one frozen detail selection."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.utils.sql_patterns import PYTHON_WHITESPACE


# OfferToday detail URLs can use the fallback jobId or an explicit encryptJobId.
# Filter on a superset of possible routes only. Keep *every* observation for
# competing jobs: a previously seen fallback can be superseded, or a second
# explicit route can invalidate the competitor. The domain parser still decides
# which evidence is valid and whether a collision exists.
_EVIDENCE = text("""
    WITH observations AS MATERIALIZED (
        SELECT ob.value AS payload, ob.value ->> 'source_job_id' AS source_id
        FROM crawl_job_events ev
        JOIN crawl_jobs job ON job.id = ev.crawl_job_id
        CROSS JOIN LATERAL json_array_elements(
            CASE WHEN json_typeof(ev.payload -> 'observations') = 'array'
                 THEN ev.payload -> 'observations' ELSE '[]'::json END
        ) ob
        WHERE ev.event_type = 'crawl.listing_observed' AND job.source_site = 'offertoday'
    ), hints AS MATERIALIZED (
        SELECT btrim(source_id, :spaces) AS job_key,
               coalesce(
                   nullif(btrim(payload ->> 'encryptJobId', :spaces), ''),
                   nullif(btrim(payload ->> 'encrypted_job_id', :spaces), ''),
                   nullif(btrim(payload #>> '{raw_data,encryptJobId}', :spaces), ''),
                   btrim(source_id, :spaces)
               ) AS route
        FROM (
            SELECT source_job_id AS source_id, listing_payload AS payload
            FROM crawl_job_listings WHERE source_site = 'offertoday'
            UNION ALL
            SELECT source_id, payload FROM observations
        ) raw
    ), related AS MATERIALIZED (
        SELECT DISTINCT candidate.job_key
        FROM hints AS candidate
        WHERE candidate.route IN (
            SELECT selected.route FROM hints AS selected
            WHERE selected.job_key = ANY(CAST(:source_ids AS text[]))
        )
    )
    SELECT listing.id, listing.source_job_id, listing.listing_payload
    FROM crawl_job_listings listing
    JOIN related ON related.job_key = btrim(listing.source_job_id, :spaces)
    WHERE listing.source_site = 'offertoday'
    UNION ALL
    SELECT NULL, obs.source_id, obs.payload
    FROM observations obs
    JOIN related ON related.job_key = btrim(obs.source_id, :spaces)
""")


def related_offertoday_identity_evidence(
    db: Session, source_job_ids: Iterable[str],
) -> tuple[list[Any], list[dict[str, Any]]]:
    """Return only relevant identities without loading descriptions or detail JSON."""
    keys = list(dict.fromkeys(source_job_ids))
    if not keys:
        return [], []
    history = []
    observations = []
    required = {"job_id", "encrypted_job_id", "encrypted_job_id_source"}
    for row in db.execute(_EVIDENCE, {"source_ids": keys, "spaces": PYTHON_WHITESPACE}):
        if row.id is not None:
            history.append(row)
        elif isinstance(row.listing_payload, Mapping) and required.issubset(row.listing_payload):
            observations.append(dict(row.listing_payload))
    return history, observations
