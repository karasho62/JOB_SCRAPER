#!/usr/bin/env python3
"""Idempotent CLI to rebuild the Meilisearch `jobs` index from PostgreSQL (ADR-0006).

Usage:
    python -m scripts.reindex_meilisearch [--batch-size 500] [--reset]
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from app.config import settings  # noqa: E402
from app.database import SessionLocal  # noqa: E402
from app.search.meilisearch_service import MeilisearchSyncService  # noqa: E402

logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Rebuild the Meilisearch jobs index idempotently from all non-deleted "
            "PostgreSQL Job rows."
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
        help="Clear all existing documents in the target Meilisearch index before reindexing.",
    )
    return parser


def run_reindex(
    *,
    db=None,
    service: MeilisearchSyncService | None = None,
    batch_size: int = 500,
    reset_index: bool = False,
) -> dict[str, int]:
    """Execute an idempotent full reindex from PostgreSQL into Meilisearch."""
    target_service = service or MeilisearchSyncService()
    owns_session = db is None
    session = SessionLocal() if owns_session else db
    try:
        return target_service.reindex_all(
            session,
            batch_size=batch_size,
            reset_index=reset_index,
            wait=True,
        )
    finally:
        if owns_session:
            session.close()


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = build_parser().parse_args(argv)
    service = MeilisearchSyncService(
        url=args.url,
        api_key=args.api_key,
        index_name=args.index,
        embedding_backend=args.embedding_backend,
    )
    summary = run_reindex(
        service=service,
        batch_size=args.batch_size,
        reset_index=args.reset,
    )
    logger.info(
        "Meilisearch reindex completed index=%s indexed=%d deleted=%d batches=%d total_in_index=%d",
        service.index_name,
        summary["indexed"],
        summary["deleted"],
        summary["batches"],
        summary["total_in_index"],
    )
    print(
        f"Reindexed {summary['indexed']} jobs into '{service.index_name}' "
        f"(batches={summary['batches']}, deleted={summary['deleted']}, "
        f"total_in_index={summary['total_in_index']})."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
