from __future__ import annotations

from datetime import datetime, timezone
import logging
import math
from dataclasses import dataclass
from typing import Any, Literal, cast

from sqlalchemy import func, literal, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.crawl_modes import normalize_source_site
from app.database import runtime_table_names
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
from app.models.scraper_pacing_settings import ScraperPacingSettings
from app.schemas.scraper_pacing import (
    DEFAULT_GLOBAL_BROWSER_WORKER_BUDGET,
    MAX_GLOBAL_BROWSER_WORKER_BUDGET,
    MAX_WORKER_CONCURRENCY,
    MIN_GLOBAL_BROWSER_WORKER_BUDGET,
    DetailPacingConfig,
    ListingPacingConfig,
    ScraperPacingSettingsUpdate,
)
from app.services.source_sites import (
    ACTIVE_CRAWL_SOURCE_SITES,
    SUPPORTED_SOURCE_SITES,
)
from app.sources.registry import (
    ALL_SOURCE_SPECS,
    list_browser_backed_source_keys,
    list_http_only_source_keys,
)

logger = logging.getLogger(__name__)

PacingPhase = Literal["detail", "listing"]
DEFAULT_WORKER_CONCURRENCY = 1
BROWSER_BACKED_SOURCES: frozenset[str] = list_browser_backed_source_keys()
HTTP_ONLY_SOURCES: frozenset[str] = list_http_only_source_keys()

SUPPORTED_PACING_SOURCES = ACTIVE_CRAWL_SOURCE_SITES
DEFAULT_DETAIL_PACING = DetailPacingConfig(
    interval_min_seconds=1.0,
    interval_max_seconds=3.0,
    burst_size=20,
    burst_pause_seconds=30.0,
)
DEFAULT_LISTING_PACING = ListingPacingConfig(
    interval_min_seconds=3.0,
    interval_max_seconds=6.0,
    burst_size=15,
    burst_pause_seconds=30.0,
)
POLITE_PACING_BY_SOURCE: dict[str, DetailPacingConfig] = {
    spec.key: DetailPacingConfig(
        interval_min_seconds=spec.polite_detail_pacing[0],
        interval_max_seconds=spec.polite_detail_pacing[1],
        burst_size=spec.polite_detail_pacing[2],
        burst_pause_seconds=spec.polite_detail_pacing[3],
    )
    for spec in ALL_SOURCE_SPECS
}
POLITE_LISTING_PACING_BY_SOURCE: dict[str, ListingPacingConfig] = {
    spec.key: ListingPacingConfig(
        interval_min_seconds=spec.polite_listing_pacing[0],
        interval_max_seconds=spec.polite_listing_pacing[1],
        burst_size=spec.polite_listing_pacing[2],
        burst_pause_seconds=spec.polite_listing_pacing[3],
    )
    for spec in ALL_SOURCE_SPECS
}
BALANCED_PACING_BY_SOURCE: dict[str, DetailPacingConfig] = {
    spec.key: DetailPacingConfig(
        interval_min_seconds=spec.balanced_detail_pacing[0],
        interval_max_seconds=spec.balanced_detail_pacing[1],
        burst_size=spec.balanced_detail_pacing[2],
        burst_pause_seconds=spec.balanced_detail_pacing[3],
    )
    for spec in ALL_SOURCE_SPECS
}
BALANCED_LISTING_PACING_BY_SOURCE: dict[str, ListingPacingConfig] = {
    spec.key: ListingPacingConfig(
        interval_min_seconds=spec.balanced_listing_pacing[0],
        interval_max_seconds=spec.balanced_listing_pacing[1],
        burst_size=spec.balanced_listing_pacing[2],
        burst_pause_seconds=spec.balanced_listing_pacing[3],
    )
    for spec in ALL_SOURCE_SPECS
}
BALANCED_DETAIL_CONCURRENCY_BY_SOURCE: dict[str, int] = {
    spec.key: spec.balanced_detail_concurrency for spec in ALL_SOURCE_SPECS
}
BALANCED_LISTING_CONCURRENCY_BY_SOURCE: dict[str, int] = {
    spec.key: spec.balanced_listing_concurrency for spec in ALL_SOURCE_SPECS
}


def is_browser_backed_source(source_site: str | None) -> bool:
    normalized = str(source_site or "").strip().lower()
    return normalized in BROWSER_BACKED_SOURCES


def _coerce_non_bool_int(value: Any, *, default: int) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, float) and (not math.isfinite(value) or not value.is_integer()):
        return default
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def clamp_global_browser_worker_budget(
    value: Any,
    *,
    default: int = DEFAULT_GLOBAL_BROWSER_WORKER_BUDGET,
) -> int:
    parsed = _coerce_non_bool_int(value, default=default)
    return max(
        MIN_GLOBAL_BROWSER_WORKER_BUDGET,
        min(parsed, MAX_GLOBAL_BROWSER_WORKER_BUDGET),
    )


def get_balanced_pacing(source_site: str) -> DetailPacingConfig:
    normalized = ScraperPacingSettingsService.normalize_supported_source(source_site)
    return BALANCED_PACING_BY_SOURCE.get(normalized, DEFAULT_DETAIL_PACING)


def get_balanced_listing_pacing(source_site: str) -> ListingPacingConfig:
    normalized = ScraperPacingSettingsService.normalize_supported_source(source_site)
    return BALANCED_LISTING_PACING_BY_SOURCE.get(normalized, DEFAULT_LISTING_PACING)


def get_balanced_concurrency(
    source_site: str,
    *,
    phase: PacingPhase = "detail",
) -> int:
    normalized = ScraperPacingSettingsService.normalize_supported_source(source_site)
    mapping = (
        BALANCED_LISTING_CONCURRENCY_BY_SOURCE
        if phase == "listing"
        else BALANCED_DETAIL_CONCURRENCY_BY_SOURCE
    )
    return clamp_worker_concurrency(mapping.get(normalized, DEFAULT_WORKER_CONCURRENCY))


def get_polite_pacing(source_site: str) -> DetailPacingConfig:
    normalized = ScraperPacingSettingsService.normalize_supported_source(source_site)
    return POLITE_PACING_BY_SOURCE.get(normalized, DEFAULT_DETAIL_PACING)


def get_polite_listing_pacing(source_site: str) -> ListingPacingConfig:
    normalized = ScraperPacingSettingsService.normalize_supported_source(source_site)
    return POLITE_LISTING_PACING_BY_SOURCE.get(normalized, DEFAULT_LISTING_PACING)


def clamp_worker_concurrency(value: Any, *, default: int = DEFAULT_WORKER_CONCURRENCY) -> int:
    parsed = _coerce_non_bool_int(value, default=default)
    return max(1, min(parsed, MAX_WORKER_CONCURRENCY))


@dataclass(frozen=True, slots=True)
class ResolvedDetailPacing:
    interval_min_seconds: float
    interval_max_seconds: float
    burst_size: int
    burst_pause_seconds: float
    concurrency: int = DEFAULT_WORKER_CONCURRENCY
    lightweight_page_mode: bool = False

    def to_payload(self) -> dict[str, float | int]:
        return {
            "interval_min_seconds": self.interval_min_seconds,
            "interval_max_seconds": self.interval_max_seconds,
            "burst_size": self.burst_size,
            "burst_pause_seconds": self.burst_pause_seconds,
        }

    @classmethod
    def from_payload(
        cls,
        payload: Any,
        *,
        phase: PacingPhase = "detail",
        concurrency: int = DEFAULT_WORKER_CONCURRENCY,
        lightweight_page_mode: bool = False,
    ) -> "ResolvedDetailPacing":
        schema = ListingPacingConfig if phase == "listing" else DetailPacingConfig
        config = schema.model_validate(payload)
        return cls(
            **config.model_dump(),
            concurrency=clamp_worker_concurrency(concurrency),
            lightweight_page_mode=bool(lightweight_page_mode),
        )


class ScraperPacingSettingsService:
    def __init__(self, db: Session):
        self.db = db

    @staticmethod
    def normalize_supported_source(source_site: str) -> str:
        raw = str(source_site or "").strip()
        if not raw:
            raise ValueError("Unsupported scraper pacing source: source_site cannot be empty")
        normalized = normalize_source_site(raw)
        if normalized not in SUPPORTED_SOURCE_SITES:
            raise ValueError(f"Unsupported scraper pacing source: {source_site}")
        return normalized

    def list_settings(self) -> list[ScraperPacingSettings]:
        rows: dict[str, ScraperPacingSettings] = {
            str(row.source_site): row
            for row in self.db.query(ScraperPacingSettings)
            .filter(ScraperPacingSettings.source_site.in_(SUPPORTED_PACING_SOURCES))
            .all()
        }
        return [self._get_or_create(source, rows.get(source)) for source in SUPPORTED_PACING_SOURCES]

    def resolve(
        self,
        source_site: str,
        *,
        phase: PacingPhase = "detail",
        for_update: bool = False,
    ) -> ResolvedDetailPacing:
        source = self.normalize_supported_source(source_site)
        query = self.db.query(ScraperPacingSettings).filter(
            ScraperPacingSettings.source_site == source
        )
        if for_update:
            query = query.with_for_update()
        row = query.one_or_none()
        if row is None:
            logger.warning("SCRAPER_PACING_DEFAULT_FALLBACK source=%s phase=%s", source, phase)
            default_cfg = DEFAULT_LISTING_PACING if phase == "listing" else DEFAULT_DETAIL_PACING
            return ResolvedDetailPacing.from_payload(default_cfg.model_dump(), phase=phase)
        return self._resolved_from_row(row, phase=phase)

    def resolve_listing(
        self,
        source_site: str,
        *,
        for_update: bool = False,
    ) -> ResolvedDetailPacing:
        return self.resolve(source_site, phase="listing", for_update=for_update)

    def resolve_concurrency(
        self,
        source_site: str,
        *,
        phase: PacingPhase = "detail",
        for_update: bool = False,
    ) -> int:
        return self.resolve(source_site, phase=phase, for_update=for_update).concurrency

    def resolve_lightweight_page_mode(
        self,
        source_site: str,
        *,
        for_update: bool = False,
    ) -> bool:
        normalized = self.normalize_supported_source(source_site)
        if not is_browser_backed_source(normalized):
            return False
        return bool(
            self.resolve(normalized, phase="detail", for_update=for_update).lightweight_page_mode
        )

    @staticmethod
    def _budget_query():
        return select(AppRuntimeSettings.global_browser_worker_budget).where(
            AppRuntimeSettings.id == 1
        )

    def get_global_browser_worker_budget(self) -> int:
        if AppRuntimeSettings.__tablename__ not in runtime_table_names(self.db):
            return DEFAULT_GLOBAL_BROWSER_WORKER_BUDGET
        return clamp_global_browser_worker_budget(self.db.scalar(self._budget_query()))

    def set_global_browser_worker_budget(self, budget: int) -> int:
        if isinstance(budget, bool):
            raise ValueError(
                f"global_browser_worker_budget must be between "
                f"{MIN_GLOBAL_BROWSER_WORKER_BUDGET} and {MAX_GLOBAL_BROWSER_WORKER_BUDGET}"
            )
        clamped = clamp_global_browser_worker_budget(budget)
        if int(budget) < MIN_GLOBAL_BROWSER_WORKER_BUDGET or int(budget) > MAX_GLOBAL_BROWSER_WORKER_BUDGET:
            raise ValueError(
                f"global_browser_worker_budget must be between "
                f"{MIN_GLOBAL_BROWSER_WORKER_BUDGET} and {MAX_GLOBAL_BROWSER_WORKER_BUDGET}"
            )
        row = (
            self.db.query(AppRuntimeSettings)
            .filter(AppRuntimeSettings.id == 1)
            .with_for_update()
            .one_or_none()
        )
        if row is None:
            row = AppRuntimeSettings(id=1, global_browser_worker_budget=clamped)
            try:
                with self.db.begin_nested():
                    self.db.add(row)
                    self.db.flush()
            except IntegrityError:
                row = (
                    self.db.query(AppRuntimeSettings)
                    .filter(AppRuntimeSettings.id == 1)
                    .with_for_update()
                    .one()
                )
                row.global_browser_worker_budget = clamped
                self.db.flush()
        else:
            row.global_browser_worker_budget = clamped
            self.db.flush()
        return clamped

    def get_browser_worker_budget_snapshot(
        self,
        *,
        now: datetime | None = None,
        exclude_lease_id: str | None = None,
    ) -> dict[str, int]:
        """Observe limits and occupancy in one read, including live budget changes."""
        effective_now = now or datetime.now(timezone.utc).replace(tzinfo=None)
        # Acquiring on PostgreSQL requires the migrated tables. A failed read
        # must never grant the default budget or assume zero busy workers.
        partial_schema = (
            exclude_lease_id is None or self.db.get_bind().dialect.name != "postgresql"
        )
        tables = runtime_table_names(self.db) if partial_schema else None
        if tables is not None and BrowserWorkerSlotLease.__tablename__ not in tables:
            return {
                "global_browser_worker_budget": self.get_global_browser_worker_budget(),
                "active_browser_workers": 0,
                "queued_browser_workers": 0,
            }
        budget_value = (
            self._budget_query().scalar_subquery()
            if tables is None or AppRuntimeSettings.__tablename__ in tables
            else literal(DEFAULT_GLOBAL_BROWSER_WORKER_BUDGET)
        )
        lease = BrowserWorkerSlotLease
        query = select(
            budget_value,
            func.count().filter(lease.status == "active"),
            func.count().filter(lease.status == "queued"),
        ).select_from(lease).where(lease.expires_at > effective_now)
        if exclude_lease_id is not None:
            query = query.where(lease.lease_id != exclude_lease_id)
        budget, active, queued = self.db.execute(query).one()
        return {
            "global_browser_worker_budget": clamp_global_browser_worker_budget(budget),
            "active_browser_workers": int(active),
            "queued_browser_workers": int(queued),
        }

    def update(self, source_site: str, payload: dict[str, Any]) -> ScraperPacingSettings:
        source = self.normalize_supported_source(source_site)
        validated = ScraperPacingSettingsUpdate.model_validate(payload)
        row = (
            self.db.query(ScraperPacingSettings)
            .filter(ScraperPacingSettings.source_site == source)
            .with_for_update()
            .one_or_none()
        )
        row = self._get_or_create(source, row)
        row.interval_min_seconds = cast(Any, validated.interval_min_seconds)
        row.interval_max_seconds = cast(Any, validated.interval_max_seconds)
        row.burst_size = validated.burst_size
        row.burst_pause_seconds = cast(Any, validated.burst_pause_seconds)

        has_listing_update = any(
            getattr(validated, field) is not None
            for field in (
                "listing_interval_min_seconds",
                "listing_interval_max_seconds",
                "listing_burst_size",
                "listing_burst_pause_seconds",
            )
        )
        if has_listing_update:
            listing_cfg = ListingPacingConfig(
                interval_min_seconds=(
                    validated.listing_interval_min_seconds
                    if validated.listing_interval_min_seconds is not None
                    else float(cast(Any, row.listing_interval_min_seconds))
                ),
                interval_max_seconds=(
                    validated.listing_interval_max_seconds
                    if validated.listing_interval_max_seconds is not None
                    else float(cast(Any, row.listing_interval_max_seconds))
                ),
                burst_size=(
                    validated.listing_burst_size
                    if validated.listing_burst_size is not None
                    else int(cast(Any, row.listing_burst_size))
                ),
                burst_pause_seconds=(
                    validated.listing_burst_pause_seconds
                    if validated.listing_burst_pause_seconds is not None
                    else float(cast(Any, row.listing_burst_pause_seconds))
                ),
            )
            row.listing_interval_min_seconds = cast(Any, listing_cfg.interval_min_seconds)
            row.listing_interval_max_seconds = cast(Any, listing_cfg.interval_max_seconds)
            row.listing_burst_size = listing_cfg.burst_size
            row.listing_burst_pause_seconds = cast(Any, listing_cfg.burst_pause_seconds)

        if validated.listing_concurrency is not None:
            row.listing_concurrency = int(validated.listing_concurrency)
        if validated.detail_concurrency is not None:
            row.detail_concurrency = int(validated.detail_concurrency)
        if validated.lightweight_page_mode is not None:
            row.lightweight_page_mode = (
                bool(validated.lightweight_page_mode)
                if is_browser_backed_source(source)
                else False
            )

        self.db.flush()
        return row

    def reset(self, source_site: str) -> ScraperPacingSettings:
        return self.update(
            source_site,
            {
                **DEFAULT_DETAIL_PACING.model_dump(),
                "listing_interval_min_seconds": DEFAULT_LISTING_PACING.interval_min_seconds,
                "listing_interval_max_seconds": DEFAULT_LISTING_PACING.interval_max_seconds,
                "listing_burst_size": DEFAULT_LISTING_PACING.burst_size,
                "listing_burst_pause_seconds": DEFAULT_LISTING_PACING.burst_pause_seconds,
                "listing_concurrency": DEFAULT_WORKER_CONCURRENCY,
                "detail_concurrency": DEFAULT_WORKER_CONCURRENCY,
                "lightweight_page_mode": False,
            },
        )

    def apply_polite_preset(
        self,
        source_site: str | None = None,
    ) -> list[ScraperPacingSettings]:
        def _preset_payload(src: str) -> dict[str, Any]:
            detail = get_polite_pacing(src)
            listing = get_polite_listing_pacing(src)
            return {
                **detail.model_dump(),
                "listing_interval_min_seconds": listing.interval_min_seconds,
                "listing_interval_max_seconds": listing.interval_max_seconds,
                "listing_burst_size": listing.burst_size,
                "listing_burst_pause_seconds": listing.burst_pause_seconds,
                "listing_concurrency": DEFAULT_WORKER_CONCURRENCY,
                "detail_concurrency": DEFAULT_WORKER_CONCURRENCY,
                "lightweight_page_mode": False,
            }

        if source_site is not None:
            normalized = self.normalize_supported_source(source_site)
            return [self.update(normalized, _preset_payload(normalized))]
        return [
            self.update(source, _preset_payload(source))
            for source in SUPPORTED_PACING_SOURCES
        ]

    def apply_balanced_preset(
        self,
        source_site: str | None = None,
    ) -> list[ScraperPacingSettings]:
        def _preset_payload(src: str) -> dict[str, Any]:
            detail = get_balanced_pacing(src)
            listing = get_balanced_listing_pacing(src)
            return {
                **detail.model_dump(),
                "listing_interval_min_seconds": listing.interval_min_seconds,
                "listing_interval_max_seconds": listing.interval_max_seconds,
                "listing_burst_size": listing.burst_size,
                "listing_burst_pause_seconds": listing.burst_pause_seconds,
                "listing_concurrency": get_balanced_concurrency(src, phase="listing"),
                "detail_concurrency": get_balanced_concurrency(src, phase="detail"),
                "lightweight_page_mode": False,
            }

        if source_site is not None:
            normalized = self.normalize_supported_source(source_site)
            return [self.update(normalized, _preset_payload(normalized))]
        return [
            self.update(source, _preset_payload(source))
            for source in SUPPORTED_PACING_SOURCES
        ]

    def _get_or_create(
        self,
        source: str,
        row: ScraperPacingSettings | None,
    ) -> ScraperPacingSettings:
        if row is not None:
            return row
        candidate = ScraperPacingSettings(
            source_site=source,
            **DEFAULT_DETAIL_PACING.model_dump(),
            listing_interval_min_seconds=cast(Any, DEFAULT_LISTING_PACING.interval_min_seconds),
            listing_interval_max_seconds=cast(Any, DEFAULT_LISTING_PACING.interval_max_seconds),
            listing_burst_size=DEFAULT_LISTING_PACING.burst_size,
            listing_burst_pause_seconds=cast(Any, DEFAULT_LISTING_PACING.burst_pause_seconds),
            listing_concurrency=DEFAULT_WORKER_CONCURRENCY,
            detail_concurrency=DEFAULT_WORKER_CONCURRENCY,
            lightweight_page_mode=False,
        )
        try:
            with self.db.begin_nested():
                self.db.add(candidate)
                self.db.flush()
            return candidate
        except IntegrityError:
            existing = (
                self.db.query(ScraperPacingSettings)
                .filter(ScraperPacingSettings.source_site == source)
                .one()
            )
            return existing

    @staticmethod
    def _resolved_from_row(
        row: ScraperPacingSettings,
        *,
        phase: PacingPhase = "detail",
    ) -> ResolvedDetailPacing:
        lightweight = (
            bool(getattr(row, "lightweight_page_mode", False))
            if is_browser_backed_source(getattr(row, "source_site", None))
            else False
        )
        if phase == "listing":
            return ResolvedDetailPacing.from_payload(
                {
                    "interval_min_seconds": row.listing_interval_min_seconds,
                    "interval_max_seconds": row.listing_interval_max_seconds,
                    "burst_size": row.listing_burst_size,
                    "burst_pause_seconds": row.listing_burst_pause_seconds,
                },
                phase="listing",
                concurrency=clamp_worker_concurrency(
                    getattr(row, "listing_concurrency", DEFAULT_WORKER_CONCURRENCY)
                ),
                lightweight_page_mode=lightweight,
            )
        return ResolvedDetailPacing.from_payload(
            {
                "interval_min_seconds": row.interval_min_seconds,
                "interval_max_seconds": row.interval_max_seconds,
                "burst_size": row.burst_size,
                "burst_pause_seconds": row.burst_pause_seconds,
            },
            phase="detail",
            concurrency=clamp_worker_concurrency(
                getattr(row, "detail_concurrency", DEFAULT_WORKER_CONCURRENCY)
            ),
            lightweight_page_mode=lightweight,
        )


def serialize_scraper_pacing_row(row: ScraperPacingSettings) -> dict[str, Any]:
    lightweight = (
        bool(getattr(row, "lightweight_page_mode", False))
        if is_browser_backed_source(getattr(row, "source_site", None))
        else False
    )
    return {
        "source_site": row.source_site,
        "interval_min_seconds": float(cast(Any, row.interval_min_seconds)),
        "interval_max_seconds": float(cast(Any, row.interval_max_seconds)),
        "burst_size": int(cast(Any, row.burst_size)),
        "burst_pause_seconds": float(cast(Any, row.burst_pause_seconds)),
        "listing_interval_min_seconds": float(cast(Any, row.listing_interval_min_seconds)),
        "listing_interval_max_seconds": float(cast(Any, row.listing_interval_max_seconds)),
        "listing_burst_size": int(cast(Any, row.listing_burst_size)),
        "listing_burst_pause_seconds": float(cast(Any, row.listing_burst_pause_seconds)),
        "listing_concurrency": clamp_worker_concurrency(
            getattr(row, "listing_concurrency", DEFAULT_WORKER_CONCURRENCY)
        ),
        "detail_concurrency": clamp_worker_concurrency(
            getattr(row, "detail_concurrency", DEFAULT_WORKER_CONCURRENCY)
        ),
        "lightweight_page_mode": lightweight,
    }
