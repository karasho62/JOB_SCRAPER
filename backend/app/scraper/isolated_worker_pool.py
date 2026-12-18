"""Shared coordination and profile-isolation primitives for Isolated Crawl Workers (ADR-0015)."""

from __future__ import annotations

import asyncio
import random
import re
from typing import Any, Callable, Coroutine, Iterable, ParamSpec, TypeVar, cast

from app.manual_actions.live_browser_registry import (
    LiveBrowserRegistry,
    get_live_browser_registry,
    is_live_browser_session,
    normalize_browser_profile_path,
)
from app.scraper.manual_action import ManualActionRequiredError
from app.services.crawl_cancellation_token import CrawlCancellationRequested
from app.utils.async_work import await_owned

MAX_ISOLATED_WORKERS = 10
WORKER_STARTUP_STAGGER_MIN_SECONDS = 1.5
WORKER_STARTUP_STAGGER_MAX_SECONDS = 3.0
_WORKER_SUFFIX_RE = re.compile(r"-w(?:[2-9]|10)$")


def strip_worker_profile_suffix(profile_path: str) -> str:
    cleaned = str(profile_path or "").strip().rstrip("/\\")
    if not cleaned:
        return ""
    return _WORKER_SUFFIX_RE.sub("", cleaned)


def clamp_worker_count(value: Any, *, default: int = 1) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return max(1, min(parsed, MAX_ISOLATED_WORKERS))


def derive_worker_profile_path(base_profile_path: str, worker_index: int) -> str:
    """Return an isolated profile directory path for worker slot 1..N.

    Worker slot 1 uses ``base_profile_path`` directly for backward compatibility
    with single-worker sessions; worker slots 2..N use sibling ``-w<n>`` paths
    under the same parent directory so task ownership and cleanup remain intact.
    """
    cleaned = str(base_profile_path or "").strip().rstrip("/\\")
    if not cleaned:
        return ""
    if int(worker_index) <= 1:
        return cleaned
    return f"{cleaned}-w{int(worker_index)}"


def derive_worker_profile_paths(
    base_profile_path: str,
    worker_count: int,
) -> list[str]:
    count = clamp_worker_count(worker_count, default=1)
    cleaned = str(base_profile_path or "").strip().rstrip("/\\")
    if not cleaned:
        return []
    return [derive_worker_profile_path(cleaned, idx) for idx in range(1, count + 1)]


def derive_worker_task_id(
    crawl_job_id: str | None,
    worker_index: int,
) -> str | None:
    cleaned = str(crawl_job_id or "").strip()
    if not cleaned:
        return None
    if int(worker_index) <= 1:
        return cleaned
    return f"{cleaned}-w{int(worker_index)}"


def discover_reusable_worker_slots(
    base_profile_path: str,
    *,
    requested_workers: int,
    registry: LiveBrowserRegistry | None = None,
) -> list[tuple[int, str]]:
    """Read one consistent snapshot and take at most one worker per CDP port."""
    candidates = derive_worker_profile_paths(base_profile_path, requested_workers)
    if not candidates:
        return []
    reg = registry or get_live_browser_registry()
    sessions = {
        normalize_browser_profile_path(row.browser_profile_path): row
        for row in reg.list_sessions()
    }
    ports: set[int] = set()
    slots = []
    for index, profile in enumerate(candidates, start=1):
        session = sessions.get(normalize_browser_profile_path(profile))
        if not is_live_browser_session(session) or session.debug_port in ports:
            continue
        ports.add(session.debug_port)
        slots.append((index, profile))
    return slots


def discover_reusable_worker_profiles(
    base_profile_path: str,
    *,
    requested_workers: int,
    registry: LiveBrowserRegistry | None = None,
) -> list[str]:
    """Return verified profiles in their original worker order."""
    slots = discover_reusable_worker_slots(
        base_profile_path, requested_workers=requested_workers, registry=registry
    )
    return [profile for _, profile in slots]


def worker_startup_delay_seconds(
    worker_index: int,
    *,
    uniform_fn: Callable[[float, float], float] = random.uniform,
) -> float:
    idx = int(worker_index)
    if idx <= 1:
        return 0.0
    return sum(
        float(
            uniform_fn(
                WORKER_STARTUP_STAGGER_MIN_SECONDS,
                WORKER_STARTUP_STAGGER_MAX_SECONDS,
            )
        )
        for _ in range(idx - 1)
    )


_P = ParamSpec("_P")
_T = TypeVar("_T")


async def run_worker_io(
    operation: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs
) -> _T:
    """Finish a started transaction before cancellation propagates to the run.

    Cancelling to_thread does not stop the underlying thread. Joining it keeps
    a final search flush from racing a late commit or buffer.add().
    """
    return cast(
        _T,
        await await_owned(asyncio.create_task(asyncio.to_thread(operation, *args, **kwargs))),
    )


class WorkerPoolStopped(CrawlCancellationRequested):
    """Internal control-flow signal when a sibling worker triggered Stop-All."""


class CoordinatorCancellationToken:
    """Wrap a CrawlCancellationToken so sleeps wake immediately on Stop-All."""

    def __init__(
        self,
        base_token: Any,
        coordinator: "IsolatedWorkerPoolCoordinator",
    ) -> None:
        self._base_token = base_token
        self._coordinator = coordinator
        self.cancellation_token = self

    def is_cancelled(self) -> bool:
        return bool(
            self._coordinator.should_stop()
            or (
                hasattr(self._base_token, "is_cancelled")
                and self._base_token.is_cancelled()
            )
        )

    def raise_if_cancelled(self) -> None:
        if self._coordinator.should_stop():
            raise WorkerPoolStopped()
        if hasattr(self._base_token, "raise_if_cancelled"):
            self._base_token.raise_if_cancelled()
        if self._coordinator.should_stop():
            raise WorkerPoolStopped()

    async def sleep(self, seconds: float) -> None:
        remaining = max(float(seconds), 0.0)
        while remaining > 0:
            await run_worker_io(self.raise_if_cancelled)
            step = min(remaining, 1.0)
            try:
                await asyncio.wait_for(
                    self._coordinator.stop_event.wait(),
                    timeout=step,
                )
                await run_worker_io(self.raise_if_cancelled)
            except asyncio.TimeoutError:
                remaining -= step
        await run_worker_io(self.raise_if_cancelled)


class IsolatedWorkerPoolCoordinator:
    """Coordinate immediate Stop-All braking across Isolated Crawl Workers."""

    def __init__(self) -> None:
        self.stop_event = asyncio.Event()
        self.first_manual_action: ManualActionRequiredError | None = None
        self.first_unexpected_error: BaseException | None = None
        self.cancelled: bool = False
        self._active_workers: set[asyncio.Task[None]] = set()
        self._stopping_worker: asyncio.Task[None] | None = None

    def should_stop(self) -> bool:
        return self.stop_event.is_set()

    def _signal_stop(self) -> None:
        if self._active_workers and not self.should_stop():
            task = asyncio.current_task()
            if task in self._active_workers:
                self._stopping_worker = task
        self.stop_event.set()

    def signal_manual_action(self, exc: ManualActionRequiredError) -> None:
        if self.first_manual_action is None:
            self.first_manual_action = exc
        self._signal_stop()

    def signal_cancel(self) -> None:
        self.cancelled = True
        self._signal_stop()

    def signal_error(self, exc: BaseException) -> None:
        if self.first_unexpected_error is None:
            self.first_unexpected_error = exc
        self._signal_stop()

    async def run_workers(
        self,
        worker: Callable[[int], Coroutine[Any, Any, None]],
        count: int,
        *,
        cancel_check: Callable[[], bool] | None = None,
    ) -> None:
        """Stop and join every sibling before the caller releases run resources."""
        if count < 1 or self.should_stop():
            return
        pending = self._active_workers
        stopped = asyncio.create_task(self.stop_event.wait())
        try:
            if cancel_check is not None and await run_worker_io(cancel_check):
                self.signal_cancel()
                return
            for index in range(1, count + 1):
                pending.add(asyncio.create_task(worker(index)))

            # Poll once per pool, including when every worker is pacing or
            # waiting for a browser slot. Never block the event loop on SQL.
            loop = asyncio.get_running_loop()
            next_poll = loop.time() + 0.5
            while pending and not self.should_stop():
                done, _ = await asyncio.wait(
                    pending | {stopped},
                    timeout=max(0.0, next_poll - loop.time()) if cancel_check else None,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                done.discard(stopped)
                pending.difference_update(done)
                # Retrieve all exceptions even if several workers failed together.
                errors = [task.exception() for task in done if not task.cancelled()]
                for error in errors:
                    if error is not None:
                        raise error
                if self.first_unexpected_error is not None:
                    raise self.first_unexpected_error
                if any(task.cancelled() for task in done):
                    raise asyncio.CancelledError
                if cancel_check and not self.should_stop() and (not pending or loop.time() >= next_poll):
                    if await run_worker_io(cancel_check):
                        self.signal_cancel()
                    next_poll = loop.time() + 0.5
        except asyncio.CancelledError:
            self.signal_cancel()
            raise
        except BaseException as exc:
            self.signal_error(exc)
            raise
        finally:
            # A worker can signal a pause and then be busy closing a browser.
            # Wake siblings immediately without interrupting that worker's exit.
            stopped.cancel()
            for task in pending:
                if task is not self._stopping_worker:
                    task.cancel()
            try:
                await await_owned(asyncio.gather(stopped, *pending, return_exceptions=True))
            finally:
                pending.clear()
                self._stopping_worker = None
        # A lease monitor can stop the pool while workers are still closing.
        if self.first_unexpected_error is not None:
            raise self.first_unexpected_error

    async def run_slots(
        self,
        worker: Callable[[int, str | None], Coroutine[Any, Any, None]],
        slots: Iterable[tuple[int, str | None]],
    ) -> None:
        """Drain fetched results on a cooperative stop in standalone browser runs.

        The caller handles the first manual pause or worker failure. Errors
        during worker setup must also stop siblings before the final sync.
        """
        async def guarded(index: int, profile: str | None) -> None:
            try:
                await worker(index, profile)
            except WorkerPoolStopped:
                return
            except CrawlCancellationRequested:
                self.signal_cancel()
            except ManualActionRequiredError as exc:
                self.signal_manual_action(exc)
            except Exception as exc:
                self.signal_error(exc)

        tasks = [asyncio.create_task(guarded(*slot)) for slot in slots]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            self.signal_cancel()
            for task in tasks:
                if not task.done():
                    task.cancel()
            await await_owned(asyncio.gather(*tasks, return_exceptions=True))
            raise

    async def wait_stagger(
        self,
        worker_index: int,
        *,
        cancellation_token: Any | None = None,
        sleep_fn: Callable[[float], Any] | None = None,
        uniform_fn: Callable[[float, float], float] = random.uniform,
    ) -> bool:
        """Sleep staggered startup delay in short chunks; return False if stopped."""
        if self.should_stop():
            return False
        delay = worker_startup_delay_seconds(worker_index, uniform_fn=uniform_fn)
        if delay <= 0:
            return not self.should_stop()
        if sleep_fn is not None:
            maybe = sleep_fn(delay)
            if asyncio.iscoroutine(maybe):
                await maybe
            return not self.should_stop()
        remaining = delay
        while remaining > 0 and not self.should_stop():
            if cancellation_token is not None:
                await run_worker_io(cancellation_token.raise_if_cancelled)
            step = min(remaining, 0.25)
            try:
                await asyncio.wait_for(self.stop_event.wait(), timeout=step)
                return False
            except asyncio.TimeoutError:
                remaining -= step
        return not self.should_stop()
