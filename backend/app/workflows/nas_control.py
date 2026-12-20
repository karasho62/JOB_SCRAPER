"""Short, bounded maintenance-aware checks. Never run a crawler or a model inline."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from prefect import flow

from app.database import SessionLocal
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.deferred_schedules import catch_up_one
from app.services.dispatch_gate import dispatch_permit
from app.services.job_automation import tick
from app.services.source_verification import recover_one

logger = logging.getLogger(__name__)


def _check(name: str, callback: Callable[..., str], *args: Any) -> str:
    try:
        return callback(*args)
    except Exception as exc:
        # A broken source must not prevent other queues from progressing.
        logger.error("NAS control %s failed (%s)", name, type(exc).__name__)
        return "error"


def _reconcile(factory: Any, dispatch: CrawlJobDispatchService) -> str:
    with factory() as db:
        dispatch.reconcile_terminal_cancelling_jobs(db)
        return dispatch.repair_schedule_delivery(db)


@flow(name="nas-control-flow", log_prints=True)
def nas_control_flow(*, session_factory: Any = None) -> dict[str, str]:
    with dispatch_permit() as permitted:
        if not permitted:
            return {"status": "maintenance"}
        factory = session_factory or SessionLocal
        dispatch = CrawlJobDispatchService()
        delivery = _check("delivery", _reconcile, factory, dispatch)
        recovery = _check("recovery", recover_one, factory, dispatch)
        catch_up = (
            "deferred"
            if recovery == "resumed" or delivery == "dispatched"
            else _check("catch_up", catch_up_one, factory, dispatch)
        )
        jobs = _check("jobs", tick, factory)
        return {"delivery": delivery, "recovery": recovery, "catch_up": catch_up, "jobs": jobs}
