"""Bounded runtime evidence updates for source classification keyword packs."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import (
    JSON, DateTime, Float, Integer, String, and_, column, func, literal, or_, select, tuple_, update,
)
from sqlalchemy.orm import Session, load_only
from sqlalchemy.orm.attributes import flag_modified

from app.models.linkedin_coverage import LinkedInKeywordEntry
from app.models.offertoday_coverage import OfferTodayKeywordEntry
from app.models.source_classification import SourceClassification
from app.utils.time import as_utc, utc_now


@dataclass(frozen=True, slots=True)
class KeywordEvidence:
    classification_id: str
    normalized_keyword: str
    newly_contributed_job_ids: int
    duplicate_rate: float
    run_at: datetime | None = None


def _record_postgres_batch(db, entry, filters, batch) -> int:
    """Use one UPDATE, including for psycopg2, which loops over executemany."""
    evidence = (
        func.json_to_recordset(literal(batch, type_=JSON))
        .table_valued(
            column("owner", String), column("term", String), column("job_count", Integer),
            column("duplicate_rate", Float), column("run_at", DateTime(timezone=True)),
        )
        .render_derived(name="evidence", with_types=True)
    )
    matches = (
        select(
            entry.id.label("entry_id"), evidence.c.job_count, evidence.c.duplicate_rate,
            evidence.c.run_at,
        )
        .select_from(entry)
        .join(SourceClassification, SourceClassification.id == entry.source_classification_id)
        .join(evidence, and_(
            SourceClassification.classification_id == evidence.c.owner,
            entry.normalized_keyword == evidence.c.term,
        ))
        .where(*filters, or_(entry.last_run_at.is_(None), entry.last_run_at <= evidence.c.run_at))
        .order_by(entry.id)
        .with_for_update(of=entry)
        .cte("matches")
    )
    statement = (
        update(entry)
        .where(entry.id == matches.c.entry_id)
        .values(
            last_new_job_ids=matches.c.job_count,
            last_duplicate_rate=matches.c.duplicate_rate,
            last_run_at=matches.c.run_at,
            updated_at=entry.updated_at,
        )
        .returning(entry)
        .execution_options(populate_existing=True, synchronize_session=False)
    )
    return len(db.scalars(statement).all())


def record_keyword_evidence(
    db: Session, *, source_site: str, updates: Sequence[KeywordEvidence],
) -> int:
    """Lock matching entries only and leave authored keyword metadata intact."""
    entry: type[Any] = {"linkedin": LinkedInKeywordEntry, "offertoday": OfferTodayKeywordEntry}[source_site]
    if not updates:
        return 0
    now = utc_now()
    by_key: dict[tuple[str, str], tuple[datetime, KeywordEvidence]] = {}
    for item in updates:
        key = (item.classification_id, item.normalized_keyword)
        timestamp = as_utc(item.run_at or now)
        if key not in by_key or timestamp >= by_key[key][0]:
            by_key[key] = timestamp, item

    keys = sorted(by_key)
    db.flush()
    recorded = 0
    filters = (
        SourceClassification.source_site == source_site,
        SourceClassification.is_top_level.is_(True),
        SourceClassification.is_active.is_(True),
    )
    for offset in range(0, len(keys), 400):
        chunk = keys[offset:offset + 400]
        if db.get_bind().dialect.name == "postgresql":
            batch = []
            for key in chunk:
                timestamp, item = by_key[key]
                batch.append({
                    "owner": key[0], "term": key[1],
                    "job_count": max(0, int(item.newly_contributed_job_ids)),
                    "duplicate_rate": min(1.0, max(0.0, float(item.duplicate_rate))),
                    "run_at": timestamp.isoformat(),
                })
            recorded += _record_postgres_batch(db, entry, filters, batch)
            continue
        query = (
            select(entry, SourceClassification.classification_id)
            .join(SourceClassification, SourceClassification.id == entry.source_classification_id)
            .options(load_only(
                entry.id, entry.normalized_keyword, entry.last_run_at, entry.updated_at,
            ))
            .where(
                *filters,
                tuple_(SourceClassification.classification_id, entry.normalized_keyword).in_(chunk),
            )
            .order_by(SourceClassification.classification_id, entry.normalized_keyword)
            .execution_options(populate_existing=True)
            .with_for_update(of=entry)
        )
        for row, classification_id in db.execute(query):
            timestamp, item = by_key[classification_id, row.normalized_keyword]
            if row.last_run_at is not None and as_utc(row.last_run_at) > timestamp:
                continue
            row.last_new_job_ids = max(0, int(item.newly_contributed_job_ids))
            row.last_duplicate_rate = min(1.0, max(0.0, float(item.duplicate_rate)))
            row.last_run_at = timestamp
            # Include the locked timestamp explicitly to suppress onupdate.
            # It is part of the authored catalog snapshot in dispatch plans.
            flag_modified(row, "updated_at")
            recorded += 1
        db.flush()
    return recorded
