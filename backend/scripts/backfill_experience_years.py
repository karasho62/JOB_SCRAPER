#!/usr/bin/env python3
"""Safe, idempotent CLI to backfill numeric experience-year bounds on enriched Jobs (Refs #61).

Repairs active Jobs in the Published Job Corpus that currently have a specified
AI Enrichment seniority (`experience_level != "not_specified"`) with both
`experience_min_years` and `experience_max_years` NULL:
1. Explicit career-experience year expressions in `experience_summary`,
   `experience_evidence`, or `description` populate numeric bounds first.
2. Otherwise, canonical `SENIORITY_DEFAULT_EXPERIENCE_BOUNDS` populate defaults
   and historical short aliases (e.g. `"senior"`) are canonicalized.
3. Genuinely unspecified (`experience_level == "not_specified"`), soft-deleted
   Jobs, and Operator-Authored Job Facts are preserved untouched.

Usage:
    python -m scripts.backfill_experience_years [--dry-run] [--batch-size 500]
    python -m scripts.backfill_experience_years --apply [--batch-size 500] [--reindex-meilisearch]
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import Any, cast
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session, defer, noload

BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from app.ai.schemas import (  # noqa: E402
    normalize_experience_level,
    resolve_experience_bounds,
)
from app.config import settings  # noqa: E402
from app.database import SessionLocal, runtime_table_names  # noqa: E402
from app.models.job import Job  # noqa: E402
from app.models.manual_job import ManualJobEvidence  # noqa: E402
from app.models.social_hiring import SocialPostJobEvidence  # noqa: E402
from app.search.meilisearch_service import (  # noqa: E402
    MeilisearchSyncService,
    suppress_post_commit_meilisearch_sync,
)

logger = logging.getLogger(__name__)


def _load_operator_authored_fields(
    db: Session,
    job_ids: list[UUID],
) -> dict[UUID, set[str]]:
    """Return Operator-Authored Job Fact field names keyed by Job UUID."""
    if not job_ids:
        return {}
    tables = runtime_table_names(db)
    by_job: dict[UUID, set[str]] = {}
    for model in (ManualJobEvidence, SocialPostJobEvidence):
        if model.__tablename__ not in tables:
            continue
        rows = db.execute(
            select(model.job_id, model.operator_authored_fields).where(
                model.job_id.in_(job_ids)
            )
        ).all()
        for job_id, fields in rows:
            if not isinstance(fields, list):
                continue
            by_job.setdefault(job_id, set()).update(
                str(field).strip() for field in fields if str(field).strip()
            )
    return by_job


def _normalize_evidence(raw: Any) -> list[str]:
    if not isinstance(raw, list):
        return []
    return [item.strip() for item in raw if isinstance(item, str) and item.strip()][:3]


def backfill_experience_years(
    db: Session,
    *,
    apply: bool = False,
    batch_size: int = 500,
) -> tuple[dict[str, int], list[UUID]]:
    """Scan and optionally repair level-only Jobs in keyset-paginated batches."""
    if batch_size < 1:
        raise ValueError("batch_size must be at least 1")

    counts = {
        "scanned": 0,
        "updated": 0,
        "updated_from_text": 0,
        "updated_from_seniority_default": 0,
        "skipped_not_specified": 0,
        "skipped_operator_authored": 0,
        "unresolved": 0,
        "batches": 0,
    }
    updated_job_ids: list[UUID] = []
    last_id: UUID | None = None

    with suppress_post_commit_meilisearch_sync(db):
        while True:
            stmt = (
                select(Job)
                .options(noload("*"), defer(Job.raw_data))
                .where(
                    Job.is_deleted.is_(False),
                    Job.experience_level.is_not(None),
                    Job.experience_level != "not_specified",
                    Job.experience_min_years.is_(None),
                    Job.experience_max_years.is_(None),
                )
                .order_by(Job.id.asc())
                .limit(batch_size)
            )
            if last_id is not None:
                stmt = stmt.where(Job.id > last_id)

            batch = list(db.scalars(stmt).all())
            if not batch:
                break

            counts["batches"] += 1
            last_id = cast(UUID, batch[-1].id)
            counts["scanned"] += len(batch)

            operator_fields_by_job = _load_operator_authored_fields(
                db, [cast(UUID, job.id) for job in batch]
            )
            batch_dirty = False

            for job in batch:
                canonical_level = normalize_experience_level(job.experience_level)
                if canonical_level == "not_specified":
                    counts["skipped_not_specified"] += 1
                    continue

                operator_fields = operator_fields_by_job.get(cast(UUID, job.id), set())
                lock_min = "experience_min_years" in operator_fields
                lock_max = "experience_max_years" in operator_fields
                if lock_min and lock_max:
                    counts["skipped_operator_authored"] += 1
                    continue

                summary = (
                    job.experience_summary.strip() or None
                    if isinstance(job.experience_summary, str)
                    else None
                )
                evidence = _normalize_evidence(job.experience_evidence)
                resolved_min, resolved_max, source = resolve_experience_bounds(
                    canonical_level,
                    None,
                    None,
                    summary=summary,
                    evidence=evidence,
                    description=job.description,
                )
                if source == "unspecified" or (
                    resolved_min is None and resolved_max is None
                ):
                    counts["unresolved"] += 1
                    continue

                next_min = None if lock_min else resolved_min
                next_max = None if lock_max else resolved_max
                if next_min is None and next_max is None:
                    counts["skipped_operator_authored"] += 1
                    continue

                if (
                    job.experience_level == canonical_level
                    and job.experience_min_years == next_min
                    and job.experience_max_years == next_max
                ):
                    continue

                if apply:
                    job.experience_level = canonical_level
                    if not lock_min:
                        job.experience_min_years = next_min
                    if not lock_max:
                        job.experience_max_years = next_max
                    batch_dirty = True

                counts["updated"] += 1
                if source == "text":
                    counts["updated_from_text"] += 1
                elif source == "seniority_default":
                    counts["updated_from_seniority_default"] += 1
                updated_job_ids.append(cast(UUID, job.id))

            if apply and batch_dirty:
                db.commit()
            elif not apply:
                # Release read snapshot between batches during dry-run scans.
                db.rollback()

    return counts, updated_job_ids


def run_backfill(
    *,
    db: Session | None = None,
    service: MeilisearchSyncService | None = None,
    apply: bool = False,
    batch_size: int = 500,
    reindex_meilisearch: bool = False,
) -> dict[str, Any]:
    """Run idempotent experience-year backfill and optional Meilisearch sync."""
    owns_session = db is None
    session = SessionLocal() if db is None else db
    try:
        counts, updated_job_ids = backfill_experience_years(
            session,
            apply=apply,
            batch_size=batch_size,
        )
        meilisearch_indexed = 0
        meilisearch_deleted = 0
        if apply and reindex_meilisearch and updated_job_ids:
            target_service = service or MeilisearchSyncService()
            sync_result = target_service.sync_job_ids(
                session,
                updated_job_ids,
                batch_size=batch_size,
                wait=True,
            )
            meilisearch_indexed = int(sync_result.get("indexed", 0))
            meilisearch_deleted = int(sync_result.get("deleted", 0))

        return {
            "dry_run": not apply,
            **counts,
            "meilisearch_indexed": meilisearch_indexed,
            "meilisearch_deleted": meilisearch_deleted,
        }
    finally:
        if owns_session:
            session.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Safely and idempotently backfill numeric experience-year bounds on "
            "active AI-enriched Jobs with level-only experience metadata."
        )
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Scan and report affected Jobs without writing DB or Meilisearch changes (default).",
    )
    mode.add_argument(
        "--apply",
        action="store_true",
        help="Persist repaired experience bounds to PostgreSQL (and Meilisearch if requested).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Number of Jobs scanned and committed per batch (default: 500).",
    )
    parser.add_argument(
        "--reindex-meilisearch",
        action="store_true",
        help="Sync updated Jobs to Meilisearch when running with --apply.",
    )
    parser.add_argument(
        "--url",
        default=None,
        help=f"Meilisearch URL override (default: {settings.meilisearch_url}).",
    )
    parser.add_argument(
        "--api-key",
        default=None,
        help="Meilisearch master/admin API key override.",
    )
    parser.add_argument(
        "--index",
        default=None,
        help=f"Meilisearch index name override (default: {settings.meilisearch_index_name}).",
    )
    parser.add_argument(
        "--embedding-backend",
        default=None,
        choices=["gemini", "onnx", "none"],
        help=f"Embedding backend override (default: {settings.embedding_backend}).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = build_parser().parse_args(argv)
    if args.batch_size < 1:
        raise SystemExit("--batch-size must be at least 1")

    apply = bool(args.apply)
    service = (
        MeilisearchSyncService(
            url=args.url,
            api_key=args.api_key,
            index_name=args.index,
            embedding_backend=args.embedding_backend,
        )
        if (apply and args.reindex_meilisearch)
        else None
    )
    summary = run_backfill(
        service=service,
        apply=apply,
        batch_size=args.batch_size,
        reindex_meilisearch=bool(args.reindex_meilisearch),
    )
    logger.info(
        "Experience backfill complete: dry_run=%s scanned=%d updated=%d "
        "(text=%d seniority_default=%d) skipped_not_specified=%d "
        "skipped_operator_authored=%d unresolved=%d batches=%d "
        "meilisearch_indexed=%d meilisearch_deleted=%d",
        summary["dry_run"],
        summary["scanned"],
        summary["updated"],
        summary["updated_from_text"],
        summary["updated_from_seniority_default"],
        summary["skipped_not_specified"],
        summary["skipped_operator_authored"],
        summary["unresolved"],
        summary["batches"],
        summary["meilisearch_indexed"],
        summary["meilisearch_deleted"],
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
