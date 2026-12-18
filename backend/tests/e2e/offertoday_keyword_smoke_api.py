"""Actual keyword API canary; standalone owned PostgreSQL only, no workers."""

from __future__ import annotations

from datetime import UTC, datetime
import os
from pathlib import Path
import sys
from typing import Any, cast

from sqlalchemy import delete, inspect, select
from sqlalchemy.engine import make_url

# Refuse before importing app.database (which opens the configured engine).
OWNED_DATABASE = "keyword_review_browser_test"
database_url = make_url(os.environ["DATABASE_URL"])
if database_url.database != OWNED_DATABASE or not OWNED_DATABASE.endswith("_test"):
    raise RuntimeError("Keyword browser canary requires its exact owned _test database")
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from fastapi import FastAPI  # noqa: E402
import uvicorn  # noqa: E402

from app.api.offertoday_keyword_packs import router  # noqa: E402
from app.database import SessionLocal, engine  # noqa: E402
from app.models.offertoday_coverage import (  # noqa: E402
    OFFERTODAY_COVERAGE_TABLES,
    OfferTodayKeywordCsvReview,
    OfferTodayKeywordEntry,
    OfferTodayKeywordMutationLog,
)
from app.models.source_classification import SourceClassification  # noqa: E402
from app.services.offertoday_keyword_catalog import OfferTodayKeywordCatalog  # noqa: E402


app = FastAPI()
app.include_router(router, prefix="/api")


def snapshot() -> dict:
    with SessionLocal() as db:
        return {
            "items": OfferTodayKeywordCatalog(db).list_entries(),
            "reviews": [
                {"consumed": row.consumed_at is not None, "diff": row.diff}
                for row in db.scalars(
                    select(OfferTodayKeywordCsvReview).order_by(
                        OfferTodayKeywordCsvReview.created_at
                    )
                )
            ],
            "logs": [
                {
                    "added": row.added_count,
                    "updated": row.updated_count,
                    "disabled": row.disabled_count,
                    "csv_hash": row.csv_hash,
                }
                for row in db.scalars(
                    select(OfferTodayKeywordMutationLog).order_by(
                        OfferTodayKeywordMutationLog.created_at
                    )
                )
            ],
        }


@app.get("/health")
def health() -> dict:
    return {"ok": True, "owned_database": OWNED_DATABASE}


@app.get("/__test/snapshot")
def read_snapshot() -> dict:
    return snapshot()


@app.post("/__test/reset")
def reset() -> dict:
    with SessionLocal() as db:
        for model in (
            OfferTodayKeywordMutationLog,
            OfferTodayKeywordCsvReview,
            OfferTodayKeywordEntry,
            SourceClassification,
        ):
            db.execute(delete(model))
        classification = SourceClassification(
            source_site="offertoday",
            classification_id="offertoday:118000",
            native_id="118000",
            label="Information Technology",
            depth=0,
            is_top_level=True,
            is_active=True,
            query_metadata={},
        )
        db.add(classification)
        db.flush()
        for keyword, notes in (
            ("Python", "Original Python notes"),
            ("SQL", "Original SQL notes"),
            ("Java", "Unchanged Java notes"),
            ("Rust", "Omitted Rust notes"),
        ):
            db.add(
                OfferTodayKeywordEntry(
                    source_classification_id=classification.id,
                    keyword=keyword,
                    normalized_keyword=keyword.casefold(),
                    enabled=True,
                    notes=notes,
                    created_by="seed",
                    updated_by="seed",
                    last_new_job_ids=7,
                    last_duplicate_rate=cast(Any, 0.25),
                    last_run_at=datetime(2026, 7, 29, tzinfo=UTC),
                )
            )
        db.commit()
    return snapshot()


@app.post("/__test/change")
def make_review_stale() -> dict:
    with SessionLocal() as db:
        row = db.scalar(
            select(OfferTodayKeywordEntry).where(
                OfferTodayKeywordEntry.normalized_keyword == "python"
            )
        )
        row.notes = "Concurrent authored change"
        db.commit()
    return snapshot()


if __name__ == "__main__":
    if inspect(engine).get_table_names():
        raise RuntimeError("Keyword canary startup requires its empty owned database")
    SourceClassification.metadata.create_all(
        engine,
        tables=(SourceClassification.__table__, *OFFERTODAY_COVERAGE_TABLES),
    )
    reset()
    uvicorn.run(app, host="0.0.0.0", port=8015)
