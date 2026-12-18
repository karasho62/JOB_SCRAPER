"""Domain service for Social Hiring Posts capture watchlists, daily safety budgets, and run execution."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from contextlib import aclosing
from datetime import UTC, datetime
from decimal import Decimal
from itertools import batched
import logging
import math
from typing import Any, cast
from uuid import UUID
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.ai.gateway import LLMProfileNotReadyError, safe_llm_error_message
from app.services.ai_runtime_settings_service import ProfileRuntimeNotReadyError
from app.leads.cdp_provider import (
    CaptureExecutionStats,
    LinkedInCdpBrowserPostsProvider,
    LinkedInSocialAuthRequiredError,
    LinkedInSocialBrowserUnavailableError,
    LinkedInSocialRateLimitedError,
)
from app.leads.discovery import build_post_discovery_provider
from app.leads.triage_service import SocialHiringTriageService
from app.models.social_hiring import (
    ACTIVE_SOCIAL_CAPTURE_RUN_STATUSES,
    SOCIAL_CAPTURE_DATE_POSTED_OPTIONS,
    SOCIAL_CAPTURE_HOME_FEED_PREFILTER_MODES,
    SOCIAL_CAPTURE_PROVIDERS,
    SOCIAL_CAPTURE_SORT_BY_OPTIONS,
    SocialCaptureConfig,
    SocialCaptureRun,
    SocialHiringPost,
)
from app.utils.async_work import run_sync_step
from app.utils.time import utc_now
from app.workflows.schedule_sync import (
    sync_social_capture_schedule,
    validate_cron_expression,
)

logger = logging.getLogger(__name__)


def _int_attr(value: int | None, default: int) -> int:
    return int(value) if value is not None else default


def _parse_bounded_int(raw: Any, *, field_name: str, low: int, high: int) -> int:
    if isinstance(raw, bool) or (
        isinstance(raw, float) and (not math.isfinite(raw) or not raw.is_integer())
    ):
        raise SocialCaptureError(
            "INVALID_PACING_LIMIT",
            f"{field_name} must be an integer between {low} and {high}",
            status_code=422,
        )
    try:
        val = int(raw)
    except (TypeError, ValueError, OverflowError) as exc:
        raise SocialCaptureError(
            "INVALID_PACING_LIMIT",
            f"{field_name} must be an integer between {low} and {high}",
            status_code=422,
        ) from exc
    if not (low <= val <= high):
        raise SocialCaptureError(
            "INVALID_PACING_LIMIT",
            f"{field_name} must be between {low} and {high}",
            status_code=422,
        )
    return val


def _parse_finite_float(raw: Any, *, code: str, message: str) -> float:
    if isinstance(raw, bool):
        raise SocialCaptureError(code, message, status_code=422)
    try:
        val = float(raw)
    except (TypeError, ValueError, OverflowError) as exc:
        raise SocialCaptureError(code, message, status_code=422) from exc
    if not math.isfinite(val):
        raise SocialCaptureError(code, message, status_code=422)
    return val


def _float_attr(value: object, default: float) -> float:
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float, Decimal, str)):
        try:
            parsed = float(value)
        except (TypeError, ValueError, OverflowError):
            return default
        if math.isfinite(parsed):
            return parsed
    return default


BUDGET_COUNTED_RUN_STATUSES: tuple[str, ...] = (
    "queued",
    "running",
    "completed",
    "paused_auth_required",
    "rate_limited",
)

DEFAULT_WATCHLIST_PRESETS: tuple[str, ...] = (
    '"We are hiring" "Hong Kong" engineer',
    '"Hiring" "Hong Kong" developer OR software OR data',
    '"We are hiring" "Hong Kong" finance OR fintech OR product',
    '"We are hiring" "Singapore" software engineer',
)


class SocialCaptureError(RuntimeError):
    """Structured domain error for social capture configuration and dispatch."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        status_code: int = 400,
        extra: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.extra = dict(extra or {})

    def to_detail(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            **self.extra,
        }


def _normalize_queries(raw_queries: Sequence[Any] | None) -> list[str]:
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in raw_queries or ():
        text = " ".join(str(item or "").split()).strip()
        if not text:
            continue
        key = text.lower()
        if key in seen:
            continue
        seen.add(key)
        cleaned.append(text[:200])
        if len(cleaned) >= 20:
            break
    return cleaned


def _local_day_start_utc(timezone_name: str, now: datetime | None = None) -> datetime:
    reference = now if now is not None else datetime.now(UTC)
    if reference.tzinfo is None:
        reference = reference.replace(tzinfo=UTC)
    try:
        tz = ZoneInfo(str(timezone_name or "Asia/Hong_Kong"))
    except (ZoneInfoNotFoundError, KeyError, ValueError):
        tz = ZoneInfo("Asia/Hong_Kong")
    local_now = reference.astimezone(tz)
    local_start = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    return local_start.astimezone(UTC)


def _is_fatal_triage_error(exc: Exception) -> bool:
    """Return True for non-retryable AI runtime/auth failures that should abort the triage loop."""
    current: BaseException | None = exc
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, (ProfileRuntimeNotReadyError, LLMProfileNotReadyError)):
            return True
        if getattr(current, "abort_run", False):
            return True
        if getattr(current, "status_code", None) in {401, 403}:
            return True
        if type(current).__name__ in {"AuthenticationError", "PermissionDeniedError"}:
            return True
        current = current.__cause__ or current.__context__
    return False


class SocialCaptureService:
    """Manage singleton SocialCaptureConfig and authoritative SocialCaptureRun records."""

    def __init__(self, db: Session) -> None:
        self.db = db

    def get_or_create_config(self) -> SocialCaptureConfig:
        config = self.db.get(SocialCaptureConfig, 1)
        if config is None:
            config = SocialCaptureConfig(
                id=1,
                provider="linkedin_cdp",
                queries=[],
                date_posted="past-week",
                sort_by="date_posted",
                include_home_feed=True,
                home_feed_prefilter_mode="broad_bilingual",
                max_queries_per_run=5,
                max_posts_per_query=20,
                max_home_feed_posts=30,
                max_new_posts_per_run=60,
                max_runs_per_day=4,
                # Column(Float) leaves SQLAlchemy's _N TypeVar unbound until mapped.
                scroll_delay_min_s=cast(Any, 2.5),
                scroll_delay_max_s=cast(Any, 6.0),
                query_delay_min_s=cast(Any, 6.0),
                query_delay_max_s=cast(Any, 12.0),
                schedule_enabled=False,
                cron_expression=None,
                timezone="Asia/Hong_Kong",
                updated_at=utc_now(),
            )
            self.db.add(config)
            try:
                self.db.commit()
            except IntegrityError:
                # A second API process may have initialized the singleton first.
                self.db.rollback()
                config = self.db.get(SocialCaptureConfig, 1)
                if config is None:
                    raise
            else:
                self.db.refresh(config)
        return config

    def count_runs_today(
        self,
        *,
        timezone_name: str = "Asia/Hong_Kong",
        now: datetime | None = None,
    ) -> int:
        day_start = _local_day_start_utc(timezone_name, now=now)
        count = (
            self.db.query(func.count(SocialCaptureRun.id))
            .filter(
                SocialCaptureRun.created_at >= day_start,
                SocialCaptureRun.status.in_(BUDGET_COUNTED_RUN_STATUSES),
                SocialCaptureRun.stop_reason.is_distinct_from("daily_budget_exhausted"),
            )
            .scalar()
        )
        return int(count or 0)

    def get_active_run(self) -> SocialCaptureRun | None:
        return (
            self.db.query(SocialCaptureRun)
            .populate_existing()
            .filter(SocialCaptureRun.status.in_(ACTIVE_SOCIAL_CAPTURE_RUN_STATUSES))
            .order_by(SocialCaptureRun.created_at.desc())
            .first()
        )

    def update_config(
        self,
        patch: dict[str, Any],
        *,
        sync_prefect: bool = True,
    ) -> tuple[SocialCaptureConfig, dict[str, Any]]:
        config = self.get_or_create_config()

        if "provider" in patch and patch["provider"] is not None:
            provider = str(patch["provider"]).strip().lower()
            if provider not in SOCIAL_CAPTURE_PROVIDERS:
                raise SocialCaptureError(
                    "INVALID_PROVIDER",
                    f"Unsupported provider {provider!r}",
                    status_code=422,
                )
            config.provider = provider

        if "queries" in patch and patch["queries"] is not None:
            config.queries = _normalize_queries(patch["queries"])

        if "date_posted" in patch and patch["date_posted"] is not None:
            date_posted = str(patch["date_posted"]).strip().lower()
            if date_posted not in SOCIAL_CAPTURE_DATE_POSTED_OPTIONS:
                raise SocialCaptureError(
                    "INVALID_DATE_POSTED",
                    f"Unsupported date_posted {date_posted!r}",
                    status_code=422,
                )
            config.date_posted = date_posted

        if "sort_by" in patch and patch["sort_by"] is not None:
            sort_by = str(patch["sort_by"]).strip().lower()
            if sort_by not in SOCIAL_CAPTURE_SORT_BY_OPTIONS:
                raise SocialCaptureError(
                    "INVALID_SORT_BY",
                    f"Unsupported sort_by {sort_by!r}",
                    status_code=422,
                )
            config.sort_by = sort_by

        if "include_home_feed" in patch and patch["include_home_feed"] is not None:
            config.include_home_feed = bool(patch["include_home_feed"])

        if (
            "home_feed_prefilter_mode" in patch
            and patch["home_feed_prefilter_mode"] is not None
        ):
            mode = str(patch["home_feed_prefilter_mode"]).strip().lower()
            if mode not in SOCIAL_CAPTURE_HOME_FEED_PREFILTER_MODES:
                raise SocialCaptureError(
                    "INVALID_PREFILTER_MODE",
                    f"Unsupported home_feed_prefilter_mode {mode!r}",
                    status_code=422,
                )
            config.home_feed_prefilter_mode = mode

        int_bounds: dict[str, tuple[int, int]] = {
            "max_queries_per_run": (1, 10),
            "max_posts_per_query": (1, 50),
            "max_home_feed_posts": (0, 60),
            "max_new_posts_per_run": (1, 80),
            "max_runs_per_day": (1, 8),
        }
        for field_name, (low, high) in int_bounds.items():
            if field_name in patch and patch[field_name] is not None:
                val = _parse_bounded_int(
                    patch[field_name], field_name=field_name, low=low, high=high,
                )
                setattr(config, field_name, val)

        scroll_msg = (
            "scroll_delay_min_s must be in [1.5, 15.0] and scroll_delay_max_s in [scroll_delay_min_s, 20.0]"
        )
        next_scroll_min = (
            _parse_finite_float(
                patch["scroll_delay_min_s"],
                code="INVALID_SCROLL_DELAY",
                message=scroll_msg,
            )
            if "scroll_delay_min_s" in patch and patch["scroll_delay_min_s"] is not None
            else _float_attr(config.scroll_delay_min_s, 2.5)
        )
        next_scroll_max = (
            _parse_finite_float(
                patch["scroll_delay_max_s"],
                code="INVALID_SCROLL_DELAY",
                message=scroll_msg,
            )
            if "scroll_delay_max_s" in patch and patch["scroll_delay_max_s"] is not None
            else _float_attr(config.scroll_delay_max_s, 6.0)
        )
        if not (1.5 <= next_scroll_min <= 15.0) or not (
            next_scroll_min <= next_scroll_max <= 20.0
        ):
            raise SocialCaptureError(
                "INVALID_SCROLL_DELAY",
                scroll_msg,
                status_code=422,
            )
        config.scroll_delay_min_s = cast(Any, next_scroll_min)
        config.scroll_delay_max_s = cast(Any, next_scroll_max)

        query_msg = (
            "query_delay_min_s must be in [3.0, 30.0] and query_delay_max_s in [query_delay_min_s, 60.0]"
        )
        next_query_min = (
            _parse_finite_float(
                patch["query_delay_min_s"],
                code="INVALID_QUERY_DELAY",
                message=query_msg,
            )
            if "query_delay_min_s" in patch and patch["query_delay_min_s"] is not None
            else _float_attr(config.query_delay_min_s, 6.0)
        )
        next_query_max = (
            _parse_finite_float(
                patch["query_delay_max_s"],
                code="INVALID_QUERY_DELAY",
                message=query_msg,
            )
            if "query_delay_max_s" in patch and patch["query_delay_max_s"] is not None
            else _float_attr(config.query_delay_max_s, 12.0)
        )
        if not (3.0 <= next_query_min <= 30.0) or not (
            next_query_min <= next_query_max <= 60.0
        ):
            raise SocialCaptureError(
                "INVALID_QUERY_DELAY",
                query_msg,
                status_code=422,
            )
        config.query_delay_min_s = cast(Any, next_query_min)
        config.query_delay_max_s = cast(Any, next_query_max)

        if "timezone" in patch and patch["timezone"] is not None:
            raw_tz = patch["timezone"]
            if not isinstance(raw_tz, str):
                raise SocialCaptureError(
                    "INVALID_TIMEZONE",
                    f"Invalid timezone {raw_tz!r}",
                    status_code=422,
                )
            tz_name = raw_tz.strip()
            if not tz_name:
                raise SocialCaptureError(
                    "INVALID_TIMEZONE",
                    f"Invalid timezone {raw_tz!r}",
                    status_code=422,
                )
            try:
                ZoneInfo(tz_name)
            except (ZoneInfoNotFoundError, KeyError, ValueError) as exc:
                raise SocialCaptureError(
                    "INVALID_TIMEZONE",
                    f"Invalid timezone {tz_name!r}",
                    status_code=422,
                ) from exc
            config.timezone = tz_name

        if "cron_expression" in patch:
            raw_cron = patch["cron_expression"]
            cleaned_cron = str(raw_cron).strip() if raw_cron is not None else ""
            config.cron_expression = cleaned_cron or None

        if "schedule_enabled" in patch and patch["schedule_enabled"] is not None:
            config.schedule_enabled = bool(patch["schedule_enabled"])

        timezone_name = config.timezone or "Asia/Hong_Kong"
        if config.cron_expression:
            try:
                validate_cron_expression(config.cron_expression, timezone_name)
            except ValueError as exc:
                raise SocialCaptureError(
                    "INVALID_CRON_EXPRESSION",
                    str(exc),
                    status_code=422,
                ) from exc
        elif config.schedule_enabled:
            raise SocialCaptureError(
                "CRON_REQUIRED_FOR_SCHEDULE",
                "cron_expression is required when schedule_enabled is true",
                status_code=422,
            )

        config.updated_at = utc_now()
        self.db.commit()
        self.db.refresh(config)

        sync_summary: dict[str, Any] = {"synced": False, "reason": "skipped"}
        if sync_prefect:
            sync_summary = sync_social_capture_schedule(config)
        return config, sync_summary

    def create_capture_run(
        self,
        *,
        trigger_source: str = "manual",
        overrides: dict[str, Any] | None = None,
    ) -> SocialCaptureRun:
        self.get_or_create_config()
        try:
            # Serialize the active-run check, daily count and reservation. Always
            # refresh the singleton after a concurrent operator configuration edit.
            config = self.db.execute(
                select(SocialCaptureConfig)
                .where(SocialCaptureConfig.id == 1)
                .with_for_update()
                .execution_options(populate_existing=True)
            ).scalar_one()
            return self._reserve_capture(config, trigger_source, dict(overrides or {}))
        except IntegrityError as exc:
            self.db.rollback()
            active = self.get_active_run()
            if active is None:
                raise
            active_id = str(active.id)
            self.db.rollback()
            raise SocialCaptureError(
                "CAPTURE_RUN_ALREADY_ACTIVE",
                f"A social capture run ({active_id}) is already active.",
                status_code=409,
                extra={"active_run_id": active_id},
            ) from exc
        except Exception:
            self.db.rollback()
            raise

    def _reserve_capture(
        self, config: SocialCaptureConfig, trigger_source: str, override_map: dict[str, Any],
    ) -> SocialCaptureRun:
        active_run = self.get_active_run()
        if active_run is not None:
            raise SocialCaptureError(
                "CAPTURE_RUN_ALREADY_ACTIVE",
                f"A social capture run ({active_run.id}) is already {active_run.status}.",
                status_code=409,
                extra={"active_run_id": str(active_run.id)},
            )

        provider = (
            str(override_map.get("provider") or config.provider or "linkedin_cdp")
            .strip()
            .lower()
        )
        if provider not in SOCIAL_CAPTURE_PROVIDERS:
            raise SocialCaptureError(
                "INVALID_PROVIDER",
                f"Unsupported provider {provider!r}",
                status_code=422,
            )

        raw_queries = (
            override_map["queries"]
            if "queries" in override_map and override_map["queries"] is not None
            else (config.queries or [])
        )
        max_queries = _int_attr(config.max_queries_per_run, 5)
        queries = _normalize_queries(raw_queries)[:max_queries]

        date_posted = (
            str(override_map.get("date_posted") or config.date_posted or "past-week")
            .strip()
            .lower()
        )
        sort_by = (
            str(override_map.get("sort_by") or config.sort_by or "date_posted")
            .strip()
            .lower()
        )
        include_home_feed = (
            bool(override_map["include_home_feed"])
            if "include_home_feed" in override_map
            and override_map["include_home_feed"] is not None
            else bool(config.include_home_feed)
        )
        if provider != "linkedin_cdp":
            include_home_feed = False

        max_home_feed_posts = (
            _int_attr(config.max_home_feed_posts, 30) if include_home_feed else 0
        )
        if not queries and max_home_feed_posts <= 0:
            raise SocialCaptureError(
                "EMPTY_CAPTURE_TARGETS",
                "Configure at least one watchlist query or enable Home Feed capture before running.",
                status_code=422,
            )

        timezone_name = config.timezone or "Asia/Hong_Kong"
        max_runs_per_day = _int_attr(config.max_runs_per_day, 4)
        runs_today = self.count_runs_today(timezone_name=timezone_name)
        if runs_today >= max_runs_per_day:
            if trigger_source == "scheduled":
                now = utc_now()
                skipped_run = SocialCaptureRun(
                    trigger_source="scheduled",
                    provider=provider,
                    status="completed",
                    config_snapshot={
                        "provider": provider,
                        "queries": queries,
                        "date_posted": date_posted,
                        "sort_by": sort_by,
                        "include_home_feed": include_home_feed,
                        "max_runs_per_day": max_runs_per_day,
                    },
                    stop_reason="daily_budget_exhausted",
                    error_message=(
                        f"Daily capture budget reached ({runs_today}/{max_runs_per_day}). "
                        "Scheduled run skipped safely."
                    ),
                    started_at=now,
                    completed_at=now,
                    created_at=now,
                    updated_at=now,
                )
                self.db.add(skipped_run)
                self.db.commit()
                self.db.refresh(skipped_run)
                return skipped_run
            raise SocialCaptureError(
                "DAILY_CAPTURE_BUDGET_EXHAUSTED",
                (
                    f"Daily capture run limit reached ({runs_today}/{max_runs_per_day} runs today). "
                    "Increase max_runs_per_day in Watchlist Settings or wait until tomorrow."
                ),
                status_code=409,
                extra={
                    "runs_today": runs_today,
                    "max_runs_per_day": max_runs_per_day,
                },
            )

        raw_max_posts = override_map.get("max_posts_per_query")
        max_posts_per_query = (
            int(raw_max_posts)
            if raw_max_posts is not None
            else _int_attr(config.max_posts_per_query, 20)
        )
        snapshot: dict[str, Any] = {
            "provider": provider,
            "queries": queries,
            "date_posted": date_posted,
            "sort_by": sort_by,
            "include_home_feed": include_home_feed,
            "home_feed_prefilter_mode": config.home_feed_prefilter_mode,
            "max_queries_per_run": max_queries,
            "max_posts_per_query": max_posts_per_query,
            "max_home_feed_posts": max_home_feed_posts,
            "max_new_posts_per_run": _int_attr(config.max_new_posts_per_run, 60),
            "scroll_delay_min_s": _float_attr(config.scroll_delay_min_s, 2.5),
            "scroll_delay_max_s": _float_attr(config.scroll_delay_max_s, 6.0),
            "query_delay_min_s": _float_attr(config.query_delay_min_s, 6.0),
            "query_delay_max_s": _float_attr(config.query_delay_max_s, 12.0),
            "include_pending": bool(override_map.get("include_pending", True)),
        }

        now = utc_now()
        run = SocialCaptureRun(
            trigger_source=trigger_source,
            provider=provider,
            status="queued",
            config_snapshot=snapshot,
            created_at=now,
            updated_at=now,
        )
        self.db.add(run)
        self.db.commit()
        self.db.refresh(run)
        return run

    def list_recent_runs(self, *, limit: int = 10) -> list[SocialCaptureRun]:
        capped = max(1, min(int(limit), 50))
        return (
            self.db.query(SocialCaptureRun)
            .order_by(SocialCaptureRun.created_at.desc())
            .limit(capped)
            .all()
        )

    def _claim_capture(self, run_id: UUID) -> tuple[dict[str, Any] | None, dict[str, Any]]:
        # Prefect may deliver a run more than once. Only the worker performing
        # this transition owns the browser and may finalize the run.
        now = utc_now()
        row = self.db.execute(
            update(SocialCaptureRun)
            .where(SocialCaptureRun.id == run_id, SocialCaptureRun.status == "queued")
            .values(status="running", started_at=now, updated_at=now)
            .returning(SocialCaptureRun.config_snapshot, SocialCaptureRun.provider)
        ).first()
        if row is not None:
            snapshot = dict(row.config_snapshot or {})
            snapshot.setdefault("provider", row.provider)
            self.db.commit()
            return snapshot, {}
        run = self.db.get(SocialCaptureRun, run_id, populate_existing=True)
        state: dict[str, Any] = {"run_id": str(run_id), "status": "not_found"}
        if run is not None:
            state.update(
                status=run.status, stop_reason=run.stop_reason,
                posts_ingested=int(run.posts_ingested or 0),
                leads_created=int(run.leads_created or 0),
            )
        self.db.rollback()
        return None, state

    def _finish_capture(
        self, run_id: UUID, status: str, *, reason: str | None = None,
        error: str | None = None, **metrics: int,
    ) -> dict[str, Any]:
        # Clear a failed triage transaction before recording the final outcome.
        self.db.rollback()
        now = utc_now()
        self.db.execute(
            update(SocialCaptureRun)
            .where(SocialCaptureRun.id == run_id, SocialCaptureRun.status == "running")
            .values(
                status=status, stop_reason=reason, error_message=error,
                completed_at=now, updated_at=now, **metrics,
            )
        )
        self.db.commit()
        return {
            "run_id": str(run_id), "status": status, "error": error,
            "posts_ingested": 0, "leads_created": 0, **metrics,
            **({"stop_reason": reason} if reason else {}),
        }

    def _existing_urns(self, urns: Sequence[str]) -> set[str]:
        existing: set[str] = set()
        try:
            for batch in batched(dict.fromkeys(urns), 500):
                existing.update(self.db.scalars(
                    select(SocialHiringPost.activity_urn).where(SocialHiringPost.activity_urn.in_(batch))
                ))
            return existing
        finally:
            # Never hold a connection across the next scroll or pacing delay.
            self.db.rollback()

    def _pending_page(
        self, cutoff: datetime, cursor: tuple[datetime, UUID] | None,
    ) -> list[tuple[datetime, UUID]]:
        post = SocialHiringPost
        statement = select(post.discovered_at, post.id).where(
            post.triage_status == "pending", post.discovered_at <= cutoff,
        )
        if cursor is not None:
            stamp, last_id = cursor
            statement = statement.where(
                (post.discovered_at > stamp) |
                ((post.discovered_at == stamp) & (post.id > last_id))
            )
        try:
            return [
                (stamp, post_id) for stamp, post_id in self.db.execute(
                    statement.order_by(post.discovered_at, post.id).limit(200)
                )
            ]
        finally:
            self.db.rollback()

    async def execute_capture_run(
        self,
        run_id: UUID,
        *,
        provider_instance: Any = None,
        intent_client: Any = None,
        extraction_client: Any = None,
        outbound_router: Callable[[list[dict[str, str]], Session], Any] | None = None,
        image_ocr_fn: Callable[[list[str]], Any] | None = None,
    ) -> dict[str, Any]:
        claimed = False

        def claim() -> tuple[dict[str, Any] | None, dict[str, Any]]:
            nonlocal claimed
            snapshot, state = self._claim_capture(run_id)
            claimed = snapshot is not None
            return snapshot, state

        try:
            snapshot, state = await run_sync_step(claim)
            if snapshot is None:
                return cast(dict[str, Any], state)
            return await self._execute_claimed_capture(
                run_id, snapshot, provider_instance=provider_instance,
                intent_client=intent_client, extraction_client=extraction_client,
                outbound_router=outbound_router, image_ocr_fn=image_ocr_fn,
            )
        except (asyncio.CancelledError, Exception) as exc:
            if claimed:
                await run_sync_step(
                    self._finish_capture, run_id, "failed", reason=type(exc).__name__,
                    error="Capture interrupted" if isinstance(exc, asyncio.CancelledError)
                    else safe_llm_error_message(exc),
                )
            raise

    async def _execute_claimed_capture(
        self, run_id: UUID, snapshot: dict[str, Any], *, provider_instance: Any,
        intent_client: Any, extraction_client: Any, outbound_router: Any, image_ocr_fn: Any,
    ) -> dict[str, Any]:
        provider_name = str(snapshot.get("provider") or "linkedin_cdp").lower()
        queries = [str(q).strip() for q in (snapshot.get("queries") or []) if str(q).strip()]
        limit_per_query = int(snapshot.get("max_posts_per_query") or 20)
        date_posted = str(snapshot.get("date_posted") or "past-week")

        stats = CaptureExecutionStats()
        transient_images: dict[str, list[str]] = {}

        try:
            if provider_instance is not None:
                provider = provider_instance
            elif provider_name == "linkedin_cdp":
                provider = LinkedInCdpBrowserPostsProvider(
                    date_posted=date_posted,
                    sort_by=str(snapshot.get("sort_by") or "date_posted"),
                    include_home_feed=bool(snapshot.get("include_home_feed", True)),
                    home_feed_prefilter_mode=str(
                        snapshot.get("home_feed_prefilter_mode") or "broad_bilingual"
                    ),
                    max_queries_per_run=int(snapshot.get("max_queries_per_run") or 5),
                    max_posts_per_query=limit_per_query,
                    max_home_feed_posts=_int_attr(snapshot.get("max_home_feed_posts"), 30),
                    max_new_posts_per_run=int(snapshot.get("max_new_posts_per_run") or 60),
                    scroll_delay_min_s=float(snapshot.get("scroll_delay_min_s") or 2.5),
                    scroll_delay_max_s=float(snapshot.get("scroll_delay_max_s") or 6.0),
                    query_delay_min_s=float(snapshot.get("query_delay_min_s") or 6.0),
                    query_delay_max_s=float(snapshot.get("query_delay_max_s") or 12.0),
                    lookup_existing_urns=self._existing_urns,
                )
            elif provider_name in {"serper", "brave"}:
                provider = build_post_discovery_provider(
                    provider_name,
                    date_posted=date_posted,
                )
            else:
                provider = build_post_discovery_provider(provider_name)

            if hasattr(provider, "discover_with_stats"):
                discovered, stats = await provider.discover_with_stats(
                    queries,
                    limit_per_query=limit_per_query,
                )
                transient_images = dict(stats.transient_image_data_uris or {})
            else:
                discovered = await provider.discover(
                    queries,
                    limit_per_query=limit_per_query,
                )
                stats.queries_executed = len(queries)
                stats.cards_scanned = len(discovered)
                stats.posts_captured = len(discovered)
        except (
            LinkedInSocialBrowserUnavailableError,
            LinkedInSocialAuthRequiredError,
            LinkedInSocialRateLimitedError,
        ) as exc:
            if isinstance(exc, LinkedInSocialBrowserUnavailableError):
                status = "skipped_browser_unavailable"
            elif isinstance(exc, LinkedInSocialAuthRequiredError):
                status = "paused_auth_required"
            else:
                status = "rate_limited"
            return cast(
                dict[str, Any],
                await run_sync_step(
                    self._finish_capture, run_id, status, reason=exc.reason, error=str(exc),
                ),
            )
        except Exception as exc:
            logger.exception("Social capture run %s failed during discovery", run_id)
            return cast(
                dict[str, Any],
                await run_sync_step(
                    self._finish_capture, run_id, "failed", reason=type(exc).__name__,
                    error=safe_llm_error_message(exc),
                ),
            )

        triage_service = SocialHiringTriageService(
            self.db,
            intent_client=intent_client,
            extraction_client=extraction_client,
            outbound_router=outbound_router,
            image_ocr_fn=image_ocr_fn,
        )

        def persist():
            posts = triage_service.ingest_discovered_posts(discovered)
            return {post.id: post.activity_urn for post in posts}

        urn_by_post_id = await run_sync_step(persist)
        duplicate_during_ingest = max(0, len(discovered) - len(urn_by_post_id))

        async def target_ids():
            for post_id in urn_by_post_id:
                yield post_id
            if not snapshot.get("include_pending", True):
                return
            cutoff, cursor = utc_now(), None
            while page := await run_sync_step(self._pending_page, cutoff, cursor):
                for _, post_id in page:
                    if post_id not in urn_by_post_id:
                        yield post_id
                cursor = page[-1]

        total_leads_created = 0
        total_auto_promoted = 0
        triage_successes = 0
        triage_failures = 0
        fatal_triage_reason: str | None = None
        last_triage_error: str | None = None

        async with aclosing(target_ids()) as post_targets:
            async for post_id in post_targets:
                urn = urn_by_post_id.get(post_id)
                override_images = transient_images.get(urn) if urn else None
                try:
                    outcome = await triage_service.triage_post(
                        post_id,
                        override_vision_image_urls=override_images,
                    )
                    if outcome.get("status") != "not_found":
                        triage_successes += 1
                    total_leads_created += int(outcome.get("leads_created") or 0)
                    total_auto_promoted += int(outcome.get("auto_promoted_count") or 0)
                except Exception as exc:  # noqa: BLE001
                    await run_sync_step(self.db.rollback)
                    triage_failures += 1
                    last_triage_error = safe_llm_error_message(exc)
                    logger.warning(
                        "Triage failed for SocialHiringPost %s inside capture run %s: %s",
                        post_id,
                        run_id,
                        type(exc).__name__,
                    )
                    if _is_fatal_triage_error(exc):
                        fatal_triage_reason = type(exc).__name__
                        logger.warning(
                            "Aborting remaining triage in capture run %s due to fatal error %s",
                            run_id,
                            fatal_triage_reason,
                        )
                        break

        if fatal_triage_reason is not None:
            final_status = "failed"
            stop_reason: str | None = fatal_triage_reason
            error_message: str | None = (
                f"AI triage aborted after {triage_failures} failure(s): {last_triage_error}"
            )
        elif triage_failures > 0 and triage_successes == 0:
            final_status = "failed"
            stop_reason = "triage_failed"
            error_message = (
                f"{triage_failures} post(s) failed AI triage: {last_triage_error}"
            )
        elif triage_failures > 0:
            final_status = "completed"
            stop_reason = "partial_triage_failures"
            error_message = (
                f"{triage_failures} post(s) failed AI triage: {last_triage_error}"
            )
        else:
            final_status = "completed"
            stop_reason = None
            error_message = None

        return cast(
            dict[str, Any],
            await run_sync_step(
                self._finish_capture, run_id, final_status,
                reason=stop_reason,
                error=error_message,
                queries_executed=int(stats.queries_executed),
                cards_scanned=int(stats.cards_scanned),
                skipped_promoted=int(stats.skipped_promoted),
                skipped_duplicate=int(stats.skipped_duplicate) + duplicate_during_ingest,
                skipped_prefilter=int(stats.skipped_prefilter),
                posts_ingested=len(urn_by_post_id),
                leads_created=total_leads_created,
                auto_promoted_count=total_auto_promoted,
            ),
        )


__all__ = [
    "BUDGET_COUNTED_RUN_STATUSES",
    "DEFAULT_WATCHLIST_PRESETS",
    "SocialCaptureError",
    "SocialCaptureService",
]
