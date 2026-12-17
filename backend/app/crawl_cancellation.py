from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
import os
from typing import Iterator


CANCELLABLE_CRAWL_JOB_STATUSES = frozenset(
    {"queued", "dispatching", "running", "manual_action_required"}
)
ACTIVE_MANUAL_DETAIL_STATUSES = frozenset(
    {*CANCELLABLE_CRAWL_JOB_STATUSES, "cancelling"}
)
CANCELLATION_PROTECTED_STATUSES = frozenset({"cancelling", "cancelled"})
TERMINAL_CRAWL_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})

ACTIVE_EXECUTION_STATUSES = frozenset({"launching", "running", "stop_requested"})
TERMINAL_EXECUTION_STATUSES = frozenset(
    {"exited", "terminated", "launch_failed", "stale"}
)


class CrawlCancellationRequested(RuntimeError):
    """Cooperative stop signal for a worker that cannot continue its run."""


class CrawlOwnerChanged(CrawlCancellationRequested):
    """A newer Prefect execution now owns this crawl."""

    def __init__(self, crawl_job_id, status):
        super().__init__(f"Crawl job {crawl_job_id} now belongs to another flow")
        self.status = status


PREFECT_CRAWL_OWNER_ENV = "CRAWL_PREFECT_OWNER"
_flow_owner: ContextVar[tuple[str, str] | None] = ContextVar("crawl_flow_owner", default=None)


@contextmanager
def crawl_flow_owner(crawl_job_id, flow_run_id: str | None) -> Iterator[None]:
    token = _flow_owner.set((str(crawl_job_id), flow_run_id) if flow_run_id else None)
    try:
        yield
    finally:
        _flow_owner.reset(token)


def expected_flow_owner(crawl_job_id) -> str | None:
    """Keep a single CrawlJob fence through async workers and the standalone CLI."""
    owner = _flow_owner.get()
    if owner is None:
        key, _, value = os.environ.get(PREFECT_CRAWL_OWNER_ENV, "").partition(":")
        if not value:
            return None
        owner = key, value
    return owner[1] if owner[0] == str(crawl_job_id) else None


def require_flow_owner(crawl_job_id, flow_run_id, status) -> None:
    expected = expected_flow_owner(crawl_job_id)
    if expected and expected != flow_run_id:
        raise CrawlOwnerChanged(crawl_job_id, status)


def require_active_worker(status: str | None, crawl_job_id, *, allow_manual_wait: bool = False) -> None:
    """A browser can wait for an operator without accepting any further writes."""
    if (
        status in CANCELLATION_PROTECTED_STATUSES
        or status in TERMINAL_CRAWL_JOB_STATUSES
        or (status == "manual_action_required" and not allow_manual_wait)
    ):
        raise CrawlCancellationRequested(
            f"Crawl job {crawl_job_id} no longer accepts worker updates ({status})"
        )


def runtime_transition_allowed(*, current_status: str, next_status: str) -> bool:
    """Keep a terminal result immutable even when a late worker repeats the same event."""

    current = str(current_status or "").strip().lower()
    next_value = str(next_status or "").strip().lower()
    # The control plane explicitly transitions a paused job to dispatching
    # on resume. A late worker must not clear or replace the current action.
    if current in TERMINAL_CRAWL_JOB_STATUSES or current == "manual_action_required":
        return False
    if current in CANCELLATION_PROTECTED_STATUSES:
        return next_value == current
    return True


def can_request_cancellation(
    *, trigger_type: str, status: str, schedule_id=None
) -> bool:
    return (
        str(trigger_type or "").strip().lower() == "manual"
        and schedule_id is None
        and str(status or "").strip().lower() in CANCELLABLE_CRAWL_JOB_STATUSES
    )
