"""Per-execution aggregate measurements. Timings may overlap across workers.

Do not place payloads, URLs, exception messages, model names or externally
supplied labels here. A completed worker segment is a single, best-effort
transaction, independent of the work it measures.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
import logging
import sys
from threading import Lock
from time import perf_counter_ns, process_time_ns
from typing import Any, Literal, ParamSpec, TypeVar, get_args

logger = logging.getLogger(__name__)
Workload = Literal["crawl", "job_ai", "company_ai"]
Stage = Literal[
    "active", "subprocess", "browser_start", "browser_stop", "navigate", "ready", "parse",
    "http", "pace", "retry_wait", "listing", "detail", "stage", "publish", "index",
    "selection", "preflight", "prepare", "inference", "search", "followup", "embedding", "vector_lookup",
]
Count = Literal[
    "copies_deferred",
    "gateway_cost_reports", "gateway_cost_nanos",
    "provider_cooldown_seconds", "provider_blocked", "provider_calls", "input_reports", "output_reports", "reused", "generated", "input_tokens", "output_tokens", "cached_tokens",
    "initial_requests", "validation_retries", "empty_response_retries", "parameter_retries",
    "throttled", "auth_errors", "timeouts", "retries", "unsupported", "cache_hits",
    "second_search", "unchanged_evidence", "failed", "published", "http_attempts",
    "vectors_computed", "vectors_reused", "recaptured_evidence_matches",
]
_STAGES = frozenset(get_args(Stage))
_COUNTS = frozenset(get_args(Count))
_PEAKS = frozenset({"worker_peak_rss_kib", "subprocess_peak_rss_kib"})
_P = ParamSpec("_P")
_T = TypeVar("_T")


class Totals:
    def __init__(self) -> None:
        self._lock = Lock()
        self._counts: Counter[str] = Counter()

    def increment(self, name: Count, amount: int = 1) -> None:
        if name in _COUNTS and isinstance(amount, int) and amount > 0:
            with self._lock:
                self._counts[name] += amount

    def record(self, name: Stage, elapsed_ns: int, *, failed: bool = False) -> None:
        if name not in _STAGES:
            return
        with self._lock:
            self._counts[name + "_calls"] += 1
            self._counts[name + "_us"] += max(0, elapsed_ns // 1000)
            if failed:
                self._counts[name + "_errors"] += 1

    def record_process(self, *, standalone: bool, cpu_ns: int, peak_kib: int | None) -> None:
        prefix = "subprocess" if standalone else "worker"
        with self._lock:
            self._counts[prefix + "_cpu_us"] += max(0, cpu_ns // 1000)
            if peak_kib is not None and peak_kib > 0:
                name = prefix + "_peak_rss_kib"
                self._counts[name] = max(self._counts[name], peak_kib)

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._counts)


_current: ContextVar[Totals | None] = ContextVar("run_totals", default=None)


def _peak_rss_kib() -> int | None:
    if sys.platform not in {"linux", "darwin"}:
        return None
    try:
        import resource

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return int(peak // 1024 if sys.platform == "darwin" else peak)
    except (ImportError, OSError, AttributeError, ValueError):
        return None


@contextmanager
def measure_process(totals: Totals, *, standalone: bool = False) -> Iterator[None]:
    """Process CPU over this segment and the process lifetime peak, excluding children."""
    started = process_time_ns()
    try:
        yield
    finally:
        totals.record_process(
            standalone=standalone,
            cpu_ns=process_time_ns() - started,
            peak_kib=_peak_rss_kib(),
        )


def increment(name: Count, amount: int = 1) -> None:
    totals = _current.get()
    if totals is not None:
        totals.increment(name, amount)


@contextmanager
def timed(name: Stage) -> Iterator[None]:
    totals = _current.get()
    if totals is None:
        yield
        return
    start = perf_counter_ns()
    failed = True
    try:
        yield
        failed = False
    finally:
        totals.record(name, perf_counter_ns() - start, failed=failed)


def timed_async(name: Stage) -> Callable[[Callable[_P, Awaitable[_T]]], Callable[_P, Awaitable[_T]]]:
    def decorate(operation: Callable[_P, Awaitable[_T]]) -> Callable[_P, Awaitable[_T]]:
        @wraps(operation)
        async def run(*args: _P.args, **kwargs: _P.kwargs) -> _T:
            with timed(name):
                return await operation(*args, **kwargs)

        return run
    return decorate


def measured_worker(operation: Callable[_P, _T]) -> Callable[_P, _T]:
    """Carry only the counters into a dedicated Playwright/model thread."""
    totals = _current.get()
    if totals is None:
        return operation

    def run(*args: _P.args, **kwargs: _P.kwargs) -> _T:
        token = _current.set(totals)
        try:
            return operation(*args, **kwargs)
        finally:
            _current.reset(token)

    return run


def save_totals(workload: Workload, run_id: str, session_factory: Any, totals: Totals) -> None:
    """Append counters to a run across resumes. Never interfere with its result."""
    try:
        from sqlalchemy import text
        from sqlalchemy.dialects.postgresql import insert

        from app.models.unattended import RunMeasurement

        with session_factory() as db, db.begin():
            key = {"workload": workload, "run_id": str(run_id)}
            if db.get_bind().dialect.name == "postgresql":
                db.execute(text("SET LOCAL lock_timeout = '500ms'"))
                db.execute(text("SET LOCAL statement_timeout = '2s'"))
                db.execute(insert(RunMeasurement).values(**key, counters={}).on_conflict_do_nothing())
            row = db.get(RunMeasurement, key, with_for_update=True)
            if row is None:  # non-PostgreSQL test stores
                row = RunMeasurement()
                row.workload = workload
                row.run_id = str(run_id)
                row.counters = {}
                db.add(row)
            merged: Counter[str] = Counter(row.counters)
            for name, value in totals.snapshot().items():
                if name in _PEAKS:
                    merged[name] = max(merged[name], value)
                else:
                    merged[name] += value
            row.counters = dict(merged)
    except Exception as exc:
        logger.warning("Could not record %s measurements (%s)", workload, type(exc).__name__)


@contextmanager
def measure_run(
    workload: Workload, run_id: str, session_factory: Any, *, totals: Totals | None = None,
) -> Iterator[Totals]:
    active = totals or Totals()
    token = _current.set(active)
    try:
        with measure_process(active), timed("active"):
            yield active
    finally:
        _current.reset(token)
        save_totals(workload, run_id, session_factory, active)


@contextmanager
def capture_totals() -> Iterator[Totals]:
    """Collect work in memory for a caller-owned transaction or asynchronous flush."""
    totals = Totals()
    token = _current.set(totals)
    try:
        yield totals
    finally:
        _current.reset(token)


@contextmanager
def measure_crawl_subprocess(argv: list[str]) -> Iterator[None]:
    """Join the parent run only for its exact, owned standalone command.

    Context variables do not cross exec. Parent active time already contains
    this segment, so store a distinct nested duration instead of two actives.
    """
    from uuid import UUID

    from app.crawl_cancellation import expected_flow_owner

    key = argv[1] if len(argv) == 2 and argv[0] == "--crawl-job-id" else None
    if not key or not expected_flow_owner(key):
        yield
        return
    try:
        canonical = str(UUID(key))
    except ValueError:
        yield
        return
    from app.database import SessionLocal

    with capture_totals() as totals:
        try:
            with measure_process(totals, standalone=True), timed("subprocess"):
                yield
        finally:
            save_totals("crawl", canonical, SessionLocal, totals)
