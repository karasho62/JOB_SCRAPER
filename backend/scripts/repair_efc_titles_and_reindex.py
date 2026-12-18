#!/usr/bin/env python3
"""Idempotent CLI to repair corrupted eFinancialCareers titles and reindex Meilisearch.

Usage:
    python -m scripts.repair_efc_titles_and_reindex [--batch-size 500] [--dry-run] [--reset]
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.orm import Session, undefer

BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from app.config import settings  # noqa: E402
from app.database import SessionLocal  # noqa: E402
from app.models.crawl_job_listing import CrawlJobListing  # noqa: E402
from app.models.job import Job  # noqa: E402
from app.search.meilisearch_service import (  # noqa: E402
    MeilisearchSyncService,
    suppress_post_commit_meilisearch_sync,
)
from app.sources.connectors.base import clean_text  # noqa: E402
from app.sources.connectors.boards.efinancialcareers import (  # noqa: E402
    is_efc_maintenance_or_banner_title,
)

logger = logging.getLogger(__name__)


def _extract_clean_listing_title(payload: Any) -> str | None:
    if not isinstance(payload, dict):
        return None
    candidate = clean_text(payload.get("title"))
    if not candidate or is_efc_maintenance_or_banner_title(candidate):
        return None
    return candidate


def repair_corrupted_efc_titles(
    db: Session,
    *,
    dry_run: bool = False,
) -> dict[str, int]:
    """Restore corrupted eFinancialCareers job titles from latest clean listing payloads."""
    corrupted_jobs = list(
        db.scalars(
            select(Job)
            .options(undefer(Job.source_site), undefer(Job.source_job_id))
            .where(
                Job.source_site == "efinancialcareers",
                or_(
                    Job.title.ilike("%Scheduled Maintenance%"),
                    Job.title.ilike("%Under Maintenance%"),
                    Job.title.ilike("%Access Denied%"),
                ),
            )
            .order_by(Job.id.asc())
        ).all()
    )
    if not corrupted_jobs:
        return {"scanned": 0, "repaired": 0, "unrecoverable": 0}

    source_job_ids = list(
        dict.fromkeys(
            str(job.source_job_id)
            for job in corrupted_jobs
            if getattr(job, "source_job_id", None)
        )
    )
    best_titles_by_source_id: dict[str, str] = {}
    if source_job_ids:
        listing_rows = db.execute(
            select(CrawlJobListing.source_job_id, CrawlJobListing.listing_payload)
            .where(
                CrawlJobListing.source_site == "efinancialcareers",
                CrawlJobListing.source_job_id.in_(source_job_ids),
            )
            .order_by(CrawlJobListing.created_at.desc(), CrawlJobListing.id.desc())
        ).all()
        for source_job_id, listing_payload in listing_rows:
            if source_job_id in best_titles_by_source_id:
                continue
            clean_title = _extract_clean_listing_title(listing_payload)
            if clean_title:
                best_titles_by_source_id[str(source_job_id)] = clean_title

    repaired = 0
    unrecoverable = 0
    with suppress_post_commit_meilisearch_sync(db):
        for job in corrupted_jobs:
            clean_title = best_titles_by_source_id.get(str(job.source_job_id or ""))
            if not clean_title:
                unrecoverable += 1
                continue
            if not dry_run:
                job.title = clean_title
                updated_raw = dict(job.raw_data) if isinstance(job.raw_data, dict) else {}
                updated_raw["title"] = clean_title
                job.raw_data = updated_raw
            repaired += 1

        if dry_run:
            db.rollback()
        elif repaired > 0:
            db.commit()

    return {
        "scanned": len(corrupted_jobs),
        "repaired": repaired,
        "unrecoverable": unrecoverable,
    }


def run_repair_and_reindex(
    *,
    db: Session | None = None,
    service: MeilisearchSyncService | None = None,
    batch_size: int = 500,
    reset_index: bool = False,
    dry_run: bool = False,
    skip_repair: bool = False,
    skip_reindex: bool = False,
) -> dict[str, Any]:
    """Run idempotent eFinancialCareers title repair and full Meilisearch reindex."""
    owns_session = db is None
    session = SessionLocal() if db is None else db
    try:
        repair_summary = (
            {"scanned": 0, "repaired": 0, "unrecoverable": 0}
            if skip_repair
            else repair_corrupted_efc_titles(session, dry_run=dry_run)
        )
        if dry_run or skip_reindex:
            reindex_summary = {
                "indexed": 0,
                "deleted": 0,
                "batches": 0,
                "total_in_index": 0,
            }
        else:
            target_service = service or MeilisearchSyncService()
            target_service.ensure_index_settings(wait=True)
            reindex_summary = target_service.reindex_all(
                session,
                batch_size=batch_size,
                reset_index=reset_index,
                wait=True,
            )
        return {
            "dry_run": dry_run,
            "repair": repair_summary,
            "reindex": reindex_summary,
        }
    finally:
        if owns_session:
            session.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Idempotently repair corrupted eFinancialCareers maintenance titles "
            "and rebuild the Meilisearch jobs index."
        )
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Number of PostgreSQL jobs indexed per Meilisearch batch (default: 500).",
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
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Clear all existing documents in Meilisearch before reindexing.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Scan and report repairable rows without writing DB or Meilisearch changes.",
    )
    parser.add_argument(
        "--skip-repair",
        action="store_true",
        help="Skip eFinancialCareers title repair and only run Meilisearch reindex.",
    )
    parser.add_argument(
        "--skip-reindex",
        action="store_true",
        help="Only repair eFinancialCareers titles in PostgreSQL without reindexing.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = build_parser().parse_args(argv)
    service = (
        None
        if (args.dry_run or args.skip_reindex)
        else MeilisearchSyncService(
            url=args.url,
            api_key=args.api_key,
            index_name=args.index,
            embedding_backend=args.embedding_backend,
        )
    )
    result = run_repair_and_reindex(
        service=service,
        batch_size=args.batch_size,
        reset_index=args.reset,
        dry_run=args.dry_run,
        skip_repair=args.skip_repair,
        skip_reindex=args.skip_reindex,
    )
    repair = result["repair"]
    reindex = result["reindex"]
    logger.info(
        "EFC repair scanned=%d repaired=%d unrecoverable=%d | Meilisearch indexed=%d deleted=%d batches=%d total_in_index=%d",
        repair["scanned"],
        repair["repaired"],
        repair["unrecoverable"],
        reindex["indexed"],
        reindex["deleted"],
        reindex["batches"],
        reindex["total_in_index"],
    )
    print(
        f"Repair(dry_run={result['dry_run']}): scanned={repair['scanned']} "
        f"repaired={repair['repaired']} unrecoverable={repair['unrecoverable']} | "
        f"Reindex: indexed={reindex['indexed']} deleted={reindex['deleted']} "
        f"batches={reindex['batches']} total_in_index={reindex['total_in_index']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
