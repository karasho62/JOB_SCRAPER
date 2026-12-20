"""Timing boundaries shared by the interactive job and company workers."""
from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
import math

from sqlalchemy.orm import Session

from app.database import runtime_table_names
from app.models.unattended import RunMeasurement
from app.utils.async_work import run_sync_step
from app.utils.run_metrics import Totals, Workload, capture_totals, measure_process, save_totals, timed


def record_selection(db: Session, workload: Workload, run_id: str, totals: Totals) -> None:
    """Keep selection counters in the same transaction as the newly created run."""
    if "run_measurements" in runtime_table_names(db):
        row = RunMeasurement()
        row.workload = workload
        row.run_id = run_id
        row.counters = totals.snapshot()
        db.add(row)


@asynccontextmanager
async def measure_execution(db: Session, workload: Workload, run_id: str) -> AsyncIterator[None]:
    """Save aggregate metrics after all transactions and indexing have drained."""
    # Reservation-only control flows never need the provider SDK.
    from app.ai.attempt_window import provider_window

    with capture_totals() as totals, provider_window() as window:
        try:
            with measure_process(totals), timed("active"):
                yield
        finally:
            if window.blocked:
                totals.increment("provider_blocked")
            if window.retry_after:
                totals.increment("provider_cooldown_seconds", math.ceil(window.retry_after))
            # Never issue instrumentation SQL on the caller's possibly failed session.
            if db.info.get("migrated_schema") or "run_measurements" in db.info.get("runtime_table_names", ()):
                bind = db.get_bind()
                await run_sync_step(save_totals, workload, run_id, lambda: Session(bind), totals)
