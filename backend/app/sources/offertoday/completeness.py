from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any


def is_complete_offertoday_job(job: Any) -> bool:
    """Return whether a published OfferToday Job has all required detail fields."""

    return str(getattr(job, "source_site", "") or "").strip().lower() == "offertoday" and (
        has_required_detail_fields(
            getattr(job, "source_job_id", None), getattr(job, "title", None),
            getattr(job, "company_id", None),
            description_present=bool(str(getattr(job, "description", "") or "").strip()),
        )
    )


def has_required_detail_fields(source_job_id, title, company_id, *, description_present: bool) -> bool:
    return bool(
        str(source_job_id or "").strip()
        and str(title or "").strip()
        and company_id is not None
        and bool(str(company_id).strip())
        and description_present
    )


@dataclass(frozen=True, slots=True)
class PublishedListingEvidence:
    identity: dict[str, Any]
    complete: bool


def identity_fields(raw: Any) -> dict[str, Any]:
    """Keep exactly the fields consumed by resolve_offertoday_listing_identity.

    In particular an explicit null provenance must remain distinct from an
    absent one, and a nested alias can disagree with a top-level value.
    """
    if not isinstance(raw, Mapping):
        return {}
    fields = {
        key: raw[key] for key in (
            "jobId", "job_id", "encryptJobId", "encrypted_job_id", "encrypted_job_id_source",
        ) if key in raw
    }
    nested = raw.get("raw_data")
    if isinstance(nested, Mapping):
        fields["raw_data"] = {
            key: nested[key] for key in ("jobId", "encryptJobId") if key in nested
        }
    return fields
