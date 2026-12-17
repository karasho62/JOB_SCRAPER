"""Hard elastic Global Browser Worker Budget coordinator (ADR-0016)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from datetime import datetime, timedelta
import logging
import os
import threading
from typing import Any, AsyncIterator, Callable, Iterator
from uuid import uuid4

from sqlalchemy import or_, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import OperationalError, ProgrammingError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.database import SessionLocal
from app.utils.async_work import await_owned
from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
from app.scraper.isolated_worker_pool import (
    IsolatedWorkerPoolCoordinator,
    WorkerPoolStopped,
    run_worker_io,
)
from app.services.scraper_pacing_settings_service import (
    ScraperPacingSettingsService,
    is_browser_backed_source,
)
from app.utils.time import utc_now_naive

logger = logging.getLogger(__name__)

DEFAULT_SLOT_LEASE_TTL_SECONDS = 180.0
DEFAULT_SLOT_HEARTBEAT_INTERVAL_SECONDS = 30.0
DEFAULT_QUEUE_POLL_INTERVAL_SECONDS = 0.25
BROWSER_WORKER_BUDGET_ADVISORY_LOCK_KEY = 73501601

_SQLITE_FALLBACK_LOCK = threading.Lock()


# A paused flow and its replacement share the same CrawlJob. The prefix
# travels with both in-process workers and the standalone script subprocess.
BROWSER_LEASE_OWNER_ENV = "CRAWL_BROWSER_LEASE_OWNER"
_lease_owner: ContextVar[str | None] = ContextVar("crawl_browser_lease_owner", default=None)


def _lease_owner_prefix() -> str | None:
    owner = _lease_owner.get() or os.environ.get(BROWSER_LEASE_OWNER_ENV, "")
    if len(owner) == 32 and all(c in "0123456789abcdef" for c in owner):
        return f"r{owner}:"
    return None


@contextmanager
def browser_worker_scope(crawl_job_id: str) -> Iterator[str]:
    """Clean up this invocation's leases, leaving any replacement flow alone."""
    owner = uuid4().hex
    token = _lease_owner.set(owner)
    try:
        yield owner
    finally:
        try:
            get_browser_worker_budget_coordinator().release_all_for_crawl_job_sync(crawl_job_id)
        except Exception:
            logger.warning("Browser lease cleanup failed for crawl_job_id=%s", crawl_job_id, exc_info=True)
        finally:
            _lease_owner.reset(token)


def should_consume_browser_budget(source_site: str | None) -> bool:
    """Return True for browser-backed Sources; HTTP-only Sources (e.g. linkedin) bypass."""
    return is_browser_backed_source(source_site)


def _is_missing_lease_table_error(exc: Exception) -> bool:
    message = str(exc or "").lower()
    return (
        "browser_worker_slot_leases" in message
        and ("no such table" in message or "does not exist" in message or "undefinedtable" in message)
    )


class BrowserWorkerLeaseLost(RuntimeError):
    """The worker can no longer prove it owns a live global browser slot."""


class GlobalBrowserWorkerBudgetCoordinator:
    """Enforce hard elastic 1-slot-per-browser-worker budget across all Sources.

    Backed by PostgreSQL atomic leases (`browser_worker_slot_leases`) serialized
    via `pg_advisory_xact_lock` on PostgreSQL (or a process lock on SQLite).
    Every browser-backed Isolated Crawl Worker (including `reuse_open_browser`)
    acquires `1` slot elastically, refreshes its lease heartbeat while running,
    and releases immediately on completion, `manual_action_required`, cancellation,
    Stop-All, or error. Crashed workers auto-expire via `expires_at`.
    """

    def __init__(
        self,
        *,
        session_factory: Callable[[], Session] = SessionLocal,
        lease_ttl_seconds: float = DEFAULT_SLOT_LEASE_TTL_SECONDS,
        heartbeat_interval_seconds: float = DEFAULT_SLOT_HEARTBEAT_INTERVAL_SECONDS,
        poll_interval_seconds: float = DEFAULT_QUEUE_POLL_INTERVAL_SECONDS,
        clock: Callable[[], datetime] = utc_now_naive,
    ) -> None:
        self._session_factory = session_factory
        self._lease_ttl_seconds = max(float(lease_ttl_seconds), 5.0)
        self._heartbeat_interval_seconds = min(
            max(float(heartbeat_interval_seconds), 0.5), self._lease_ttl_seconds / 3,
        )
        self._poll_interval_seconds = max(float(poll_interval_seconds), 0.02)
        self._clock = clock
        self._is_postgresql: bool | None = None

    def _detect_is_postgresql(self) -> bool:
        if self._is_postgresql is not None:
            return self._is_postgresql
        kw = getattr(self._session_factory, "kw", None)
        if isinstance(kw, dict) and kw.get("bind") is not None:
            dialect_name = getattr(getattr(kw["bind"], "dialect", None), "name", "")
            self._is_postgresql = dialect_name == "postgresql"
            return self._is_postgresql
        db = self._session_factory()
        try:
            dialect_name = getattr(getattr(db.get_bind(), "dialect", None), "name", "")
            self._is_postgresql = dialect_name == "postgresql"
            return self._is_postgresql
        finally:
            db.close()

    def _acquire_db_lock(self, db: Session) -> bool:
        """Acquire transaction-scoped advisory lock on PostgreSQL; returns True if PG."""
        bind = db.get_bind()
        dialect_name = getattr(getattr(bind, "dialect", None), "name", "")
        if dialect_name == "postgresql":
            db.execute(
                text("SELECT pg_advisory_xact_lock(:key)"),
                {"key": BROWSER_WORKER_BUDGET_ADVISORY_LOCK_KEY},
            )
            return True
        return False

    def _try_acquire_or_enqueue_sync(
        self,
        *,
        lease_id: str,
        crawl_job_id: str,
        source_site: str,
        worker_index: int,
    ) -> tuple[bool, int, int, bool]:
        """Atomically reap stale leases and claim 1 active slot or register queued.

        Returns ``(acquired, active_count, budget, table_available)``.
        """
        def _execute_in_session() -> tuple[bool, int, int, bool]:
            db = self._session_factory()
            try:
                self._acquire_db_lock(db)
                now = self._clock()
                expires_at = now + timedelta(seconds=self._lease_ttl_seconds)
                db.query(BrowserWorkerSlotLease).filter(
                    BrowserWorkerSlotLease.expires_at <= now
                ).delete(synchronize_session=False)

                snapshot = ScraperPacingSettingsService(db).get_browser_worker_budget_snapshot(
                    now=now, exclude_lease_id=lease_id,
                )
                budget = snapshot["global_browser_worker_budget"]
                active_count = snapshot["active_browser_workers"]
                acquired = active_count < budget
                status = "active" if acquired else "queued"
                insert = pg_insert if self._detect_is_postgresql() else sqlite_insert
                claim = insert(BrowserWorkerSlotLease).values(
                    lease_id=lease_id,
                    crawl_job_id=crawl_job_id[:64],
                    source_site=source_site,
                    worker_index=max(1, int(worker_index)),
                    acquired_at=now, status=status, heartbeat_at=now, expires_at=expires_at,
                )
                # Polling for capacity should not rewrite the queued row four
                # times per second. Renew only once per third of its TTL.
                db.execute(claim.on_conflict_do_update(
                    index_elements=["lease_id"],
                    set_={"status": status, "heartbeat_at": now, "expires_at": expires_at},
                    where=None if acquired else or_(
                        BrowserWorkerSlotLease.status != status,
                        BrowserWorkerSlotLease.heartbeat_at <= (
                            now - timedelta(seconds=self._lease_ttl_seconds / 3)
                        ),
                    ),
                ))
                db.commit()
                return acquired, active_count + int(acquired), budget, True
            except (OperationalError, ProgrammingError) as exc:
                db.rollback()
                if not self._detect_is_postgresql() and _is_missing_lease_table_error(exc):
                    logger.debug(
                        "BrowserWorkerSlotLease table unavailable; skipping budget gate"
                    )
                    return True, 0, 0, False
                raise
            except Exception:
                db.rollback()
                raise
            finally:
                db.close()

        if not self._detect_is_postgresql():
            with _SQLITE_FALLBACK_LOCK:
                return _execute_in_session()
        return _execute_in_session()

    def _heartbeat_sync(self, lease_id: str) -> bool | None:
        """True renews ownership, False proves loss, None indicates a transient error."""
        def _renew() -> bool | None:
            db = self._session_factory()
            try:
                now = self._clock()
                updated = (
                    db.query(BrowserWorkerSlotLease)
                    .filter(
                        BrowserWorkerSlotLease.lease_id == lease_id,
                        BrowserWorkerSlotLease.status == "active",
                        BrowserWorkerSlotLease.expires_at > now,
                    )
                    .update(
                        {
                            BrowserWorkerSlotLease.heartbeat_at: now,
                            BrowserWorkerSlotLease.expires_at: (
                                now + timedelta(seconds=self._lease_ttl_seconds)
                            ),
                        },
                        synchronize_session=False,
                    )
                )
                db.commit()
                return bool(updated)
            except SQLAlchemyError as exc:
                db.rollback()
                logger.warning(
                    "Browser budget heartbeat unavailable lease=%s error_type=%s",
                    lease_id, type(exc).__name__,
                )
                return None
            finally:
                db.close()

        if not self._detect_is_postgresql():
            with _SQLITE_FALLBACK_LOCK:
                return _renew()
        return _renew()

    def _release_sync(self, lease_id: str) -> None:
        def _delete_in_session() -> None:
            db = self._session_factory()
            try:
                self._acquire_db_lock(db)
                db.query(BrowserWorkerSlotLease).filter(
                    BrowserWorkerSlotLease.lease_id == lease_id
                ).delete(synchronize_session=False)
                db.commit()
            except SQLAlchemyError as exc:
                db.rollback()
                if not _is_missing_lease_table_error(exc):
                    logger.warning(
                        "Browser budget slot release failed lease=%s error_type=%s",
                        lease_id,
                        type(exc).__name__,
                    )
            finally:
                db.close()

        if not self._detect_is_postgresql():
            with _SQLITE_FALLBACK_LOCK:
                _delete_in_session()
            return
        _delete_in_session()

    def release_all_for_crawl_job_sync(self, crawl_job_id: str | None) -> int:
        normalized = str(crawl_job_id or "").strip()[:64]
        if not normalized:
            return 0

        def _delete_all_in_session() -> int:
            db = self._session_factory()
            try:
                self._acquire_db_lock(db)
                owned = db.query(BrowserWorkerSlotLease).filter(
                    BrowserWorkerSlotLease.crawl_job_id == normalized,
                )
                prefix = _lease_owner_prefix()
                if prefix:
                    owned = owned.filter(BrowserWorkerSlotLease.lease_id.startswith(prefix))
                deleted = owned.delete(synchronize_session=False)
                db.commit()
                return int(deleted or 0)
            except SQLAlchemyError:
                db.rollback()
                return 0
            finally:
                db.close()

        if not self._detect_is_postgresql():
            with _SQLITE_FALLBACK_LOCK:
                return _delete_all_in_session()
        return _delete_all_in_session()

    def snapshot_sync(self) -> dict[str, int]:
        # A snapshot filters expired rows in SQL. Reaping belongs to the
        # serialized writer, and a shared SQLite connection must not roll back
        # another thread's in-flight claim when its reader closes.
        def _read() -> dict[str, int]:
            with self._session_factory() as db:
                return ScraperPacingSettingsService(db).get_browser_worker_budget_snapshot(
                    now=self._clock()
                )

        if not self._detect_is_postgresql():
            with _SQLITE_FALLBACK_LOCK:
                return _read()
        return _read()

    async def _sleep_interruptibly(
        self, coordinator: IsolatedWorkerPoolCoordinator | None,
    ) -> None:
        # The acquisition loop checks cancellation and drained work before
        # each poll. Avoid tripling those SQL checks around every sleep.
        if coordinator is None:
            await asyncio.sleep(self._poll_interval_seconds)
            return
        try:
            await asyncio.wait_for(
                coordinator.stop_event.wait(), timeout=self._poll_interval_seconds,
            )
        except asyncio.TimeoutError:
            return
        raise WorkerPoolStopped()

    @asynccontextmanager
    async def acquire_slot(
        self,
        *,
        source_site: str,
        crawl_job_id: str | None,
        worker_index: int = 1,
        cancellation_token: Any | None = None,
        coordinator: IsolatedWorkerPoolCoordinator | None = None,
        stop_waiting_if: Callable[[], bool] | None = None,
    ) -> AsyncIterator[str | None]:
        """Acquire 1 elastic browser slot; release immediately on exit, pause, or cancel."""
        normalized_source = str(source_site or "").strip().lower()
        if not should_consume_browser_budget(normalized_source):
            yield None
            return

        job_key = (str(crawl_job_id or "standalone").strip() or "standalone")[:64]
        prefix = _lease_owner_prefix() or f"{job_key[:32]}:"
        lease_id = f"{prefix}w{int(worker_index)}:{uuid4().hex[:12]}"
        lease_may_exist = False
        heartbeat_task: asyncio.Task[None] | None = None
        expiry_timer: asyncio.TimerHandle | None = None
        logged_queued = False
        loop = asyncio.get_running_loop()

        try:
            while True:
                if cancellation_token is not None and hasattr(
                    cancellation_token, "raise_if_cancelled"
                ):
                    await run_worker_io(cancellation_token.raise_if_cancelled)
                if coordinator is not None and coordinator.should_stop():
                    raise WorkerPoolStopped()
                if stop_waiting_if is not None and stop_waiting_if():
                    raise WorkerPoolStopped()

                lease_may_exist = True
                # Join the transaction even across repeated cancellation. A
                # delayed INSERT must never run after our final DELETE.
                acquire_started = loop.time()
                acquired, active_count, budget, table_available = await run_worker_io(
                    self._try_acquire_or_enqueue_sync,
                    lease_id=lease_id,
                    crawl_job_id=job_key,
                    source_site=normalized_source,
                    worker_index=int(worker_index),
                )
                if not table_available:
                    lease_may_exist = False
                    yield None
                    return
                if acquired:
                    # If this worker waited in the queue and work was already drained
                    # (or the pool stopped) while waiting, release immediately without
                    # launching an idle browser.
                    if cancellation_token is not None and hasattr(
                        cancellation_token, "raise_if_cancelled"
                    ):
                        await run_worker_io(cancellation_token.raise_if_cancelled)
                    if (coordinator is not None and coordinator.should_stop()) or (
                        stop_waiting_if is not None and stop_waiting_if()
                    ):
                        raise WorkerPoolStopped()
                    logger.info(
                        "Browser worker budget slot acquired source=%s crawl_job_id=%s worker_index=%s active=%s/%s",
                        normalized_source,
                        job_key,
                        worker_index,
                        active_count,
                        budget,
                    )
                    break

                if not logged_queued:
                    logged_queued = True
                    logger.info(
                        "Browser worker queued waiting for global budget source=%s crawl_job_id=%s worker_index=%s active=%s/%s",
                        normalized_source,
                        job_key,
                        worker_index,
                        active_count,
                        budget,
                    )
                await self._sleep_interruptibly(coordinator)

            stop_heartbeat = asyncio.Event()
            owner = asyncio.current_task()
            lost: BrowserWorkerLeaseLost | None = None

            def lose_lease() -> None:
                nonlocal lost
                if stop_heartbeat.is_set() or lost is not None:
                    return
                if coordinator is not None and coordinator.should_stop():
                    return
                if owner is not None and owner.cancelling():
                    return
                lost = BrowserWorkerLeaseLost(
                    f"Browser worker lease lost for {normalized_source} worker {worker_index}"
                )
                logger.error("%s (crawl_job_id=%s)", lost, job_key)
                if coordinator is not None:
                    coordinator.signal_error(lost)
                if owner is not None and not owner.done():
                    owner.cancel(lost)

            def arm_deadline(started: float) -> None:
                nonlocal expiry_timer
                if expiry_timer is not None:
                    expiry_timer.cancel()
                # A stalled database call must not keep a browser running past
                # its last confirmed TTL. Use monotonic time, not the host clock.
                expiry_timer = loop.call_at(started + self._lease_ttl_seconds, lose_lease)

            async def _heartbeat_loop() -> None:
                interval = self._heartbeat_interval_seconds
                while not stop_heartbeat.is_set() and lost is None:
                    try:
                        await asyncio.wait_for(stop_heartbeat.wait(), timeout=interval)
                        return
                    except asyncio.TimeoutError:
                        pass
                    started = loop.time()
                    try:
                        ok = await run_worker_io(self._heartbeat_sync, lease_id)
                    except Exception:
                        logger.exception("Browser heartbeat crashed for %s", normalized_source)
                        lose_lease()
                        return
                    if stop_heartbeat.is_set() or lost is not None:
                        return
                    if ok is False:
                        lose_lease()
                        return
                    if ok is None:
                        interval = min(self._heartbeat_interval_seconds, 1.0)
                        continue
                    interval = self._heartbeat_interval_seconds
                    arm_deadline(started)

            arm_deadline(acquire_started)
            heartbeat_task = asyncio.create_task(_heartbeat_loop())
            try:
                yield lease_id
            except asyncio.CancelledError as exc:
                if (
                    lost is not None and exc.args == (lost,) and owner is asyncio.current_task()
                    and owner is not None and owner.uncancel() == 0
                ):
                    raise lost from exc
                raise
            else:
                if lost is not None:
                    raise lost
        finally:
            try:
                if expiry_timer is not None:
                    expiry_timer.cancel()
                if heartbeat_task is not None:
                    stop_heartbeat.set()
                    # Wake the sleeper, then join any active heartbeat query.
                    await await_owned(heartbeat_task)
            finally:
                if lease_may_exist:
                    await run_worker_io(self._release_sync, lease_id)
                    logger.info(
                        "Browser worker budget slot released source=%s crawl_job_id=%s worker_index=%s lease_id=%s",
                        normalized_source, job_key, worker_index, lease_id,
                    )


_DEFAULT_COORDINATOR: GlobalBrowserWorkerBudgetCoordinator | None = None


def get_browser_worker_budget_coordinator() -> GlobalBrowserWorkerBudgetCoordinator:
    global _DEFAULT_COORDINATOR
    if _DEFAULT_COORDINATOR is None:
        _DEFAULT_COORDINATOR = GlobalBrowserWorkerBudgetCoordinator()
    return _DEFAULT_COORDINATOR
