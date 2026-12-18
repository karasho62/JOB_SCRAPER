"""Read authored targets and their catalog fingerprint from the same SQL snapshot."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import and_, or_, select
from sqlalchemy.orm import Session

from app.models.linkedin_coverage import LinkedInKeywordEntry
from app.models.offertoday_coverage import OfferTodayKeywordEntry
from app.models.source_classification import SourceClassification
from app.source_classifications.domain import payload_fingerprint
from app.utils.time import as_utc


@dataclass(frozen=True, slots=True)
class KeywordCatalogSnapshot:
    fingerprint: str
    updated_at: datetime | None
    enabled: dict[str, tuple[tuple[str, str], ...]]
    items: tuple[dict[str, Any], ...]


def read_keyword_catalog(
    db: Session, *, source_site: str, include_evidence: bool = False, for_update: bool = False,
) -> KeywordCatalogSnapshot:
    """Include empty active packs and retain authored rows on inactive classifications."""
    entry: type[Any] = {"linkedin": LinkedInKeywordEntry, "offertoday": OfferTodayKeywordEntry}[source_site]
    owner = SourceClassification
    active = and_(owner.is_active.is_(True), owner.is_top_level.is_(True))
    columns = [
        owner.classification_id, active.label("active_pack"),
        entry.keyword, entry.normalized_keyword, entry.enabled, entry.notes, entry.updated_at,
    ]
    if include_evidence:
        columns.extend([
            entry.id, owner.label.label("classification_label"),
            entry.last_new_job_ids, entry.last_duplicate_rate, entry.last_run_at,
        ])
    statement = (
        select(*columns)
        .select_from(owner)
        .join(entry, entry.source_classification_id == owner.id, isouter=not for_update)
        .where(owner.source_site == source_site, or_(active, entry.id.is_not(None)))
    )
    active_ids = set()
    if for_update:
        # A lock cannot cover the nullable side of an outer join. Preserve the
        # CSV confirmation locks on both entries and their owning classifications.
        statement = statement.order_by(entry.id).with_for_update()
    else:
        statement = statement.order_by(owner.classification_id, entry.normalized_keyword)

    updated_at = None
    enabled: dict[str, list[tuple[str, str]]] = {}
    authored = []
    items = []
    for key, is_active, keyword, normalized, is_enabled, notes, changed, *evidence in db.execute(statement):
        if is_active:
            active_ids.add(key)
            enabled.setdefault(key, [])
        if normalized is None:  # active classification without any authored entries
            continue
        timestamp = as_utc(changed)
        if updated_at is None or timestamp > updated_at:
            updated_at = timestamp
        record = {
            "classification_id": key, "keyword": keyword,
            "normalized_keyword": normalized, "enabled": is_enabled, "notes": notes,
        }
        authored.append(record)
        if is_active and is_enabled:
            enabled[key].append((keyword, normalized))
        if include_evidence:
            entry_id, label, count, duplicate_rate, last_run = evidence
            items.append({
                **record, "id": str(entry_id), "classification_label": label,
                "updated_at": timestamp, "last_new_job_ids": count,
                "last_duplicate_rate": duplicate_rate,
                "last_run_at": as_utc(last_run) if last_run is not None else None,
            })
    if for_update:
        active_ids = set(db.scalars(select(owner.classification_id).where(
            owner.source_site == source_site, active,
        )))
    # Python ordering keeps digests stable across database collations.
    authored.sort(key=lambda row: (row["classification_id"], row["normalized_keyword"]))
    fingerprint = payload_fingerprint({
        "active_top_level_classification_ids": sorted(active_ids), "entries": authored,
    })
    return KeywordCatalogSnapshot(
        fingerprint=fingerprint, updated_at=updated_at,
        enabled={key: tuple(values) for key, values in enabled.items()}, items=tuple(items),
    )
