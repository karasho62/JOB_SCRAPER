from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from typing import Any, cast
from uuid import UUID

from sqlalchemy.orm import Session

from app.crawl_control.detail_runtime import (
    DetailRuntimePlan,
    build_detail_runtime_plan,
)
from app.crawl_control.dispatch_plan_contracts import (
    ExecutionAuthorityV1,
    ExecutionResumeContextV1,
)
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.crawl_control.errors import DispatchPlanStaleError
from app.crawl_control.listing_runtime import (
    ListingRuntimePlan,
    build_listing_runtime_plan,
)
from app.repositories.crawl_job_repository import CrawlJobRepository

_SHARED_WORKER_SOURCE_GROUPS: tuple[frozenset[str], ...] = (
    frozenset({"jobsdb", "jobstreet_sg"}),
)


def _resolve_expected_source_site(
    *,
    crawl_job_source_site: str | None,
    default_source_site: str,
    allowed_source_sites: Collection[str] | None = None,
) -> str:
    normalized_default = str(default_source_site or "").strip().lower()
    normalized_job = str(crawl_job_source_site or "").strip().lower()
    if not normalized_job:
        return normalized_default
    if not normalized_default or normalized_job == normalized_default:
        return normalized_job
    if allowed_source_sites is not None:
        normalized_allowed = {
            str(source or "").strip().lower()
            for source in allowed_source_sites
            if str(source or "").strip()
        }
        if normalized_job in normalized_allowed:
            return normalized_job
        return normalized_default
    for group in _SHARED_WORKER_SOURCE_GROUPS:
        if normalized_default in group and normalized_job in group:
            return normalized_job
    return normalized_default


@dataclass(frozen=True)
class WorkerStartupInput:
    request_payload: dict[str, Any]
    source_site: str
    execution_authority: ExecutionAuthorityV1 | None = None
    listing_runtime_plan: ListingRuntimePlan | None = None
    detail_runtime_plan: DetailRuntimePlan | None = None

    @property
    def has_execution_authority(self) -> bool:
        return self.execution_authority is not None


def load_worker_startup_input(
    db: Session,
    *,
    crawl_job_id,
    default_source_site: str,
    allow_missing: bool = False,
    allowed_source_sites: Collection[str] | None = None,
) -> WorkerStartupInput:
    """Load current Crawl Job input and validate any immutable execution authority."""

    crawl_job = CrawlJobRepository().get_crawl_job_by_id(db, crawl_job_id)
    if crawl_job is None:
        if allow_missing:
            return WorkerStartupInput(
                request_payload={},
                source_site=default_source_site,
            )
        raise DispatchPlanStaleError(
            "Crawl Job no longer exists at worker startup",
            reason="crawl_job_missing",
        )
    if (
        crawl_job.dispatch_plan_id is None
        and crawl_job.dispatch_plan_fingerprint is None
    ):
        raise DispatchPlanStaleError(
            "Crawl Job has no execution authority",
            reason="execution_authority_missing",
        )

    plan_service = DispatchPlanService(db)
    authority = plan_service.load_execution_authority(cast(UUID, crawl_job.id))
    assert authority is not None
    plan_service.require_worker_runtime_supported(
        authority,
        supported_phases=("listing", "detail"),
    )
    try:
        resume_context = (
            ExecutionResumeContextV1.model_validate(crawl_job.resume_context)
            if crawl_job.resume_context is not None
            else None
        )
    except (TypeError, ValueError) as exc:
        raise DispatchPlanStaleError(
            "Crawl Job resume context is invalid",
            plan_id=authority.dispatch_plan.plan_id,
            reason="resume_context_invalid",
        ) from exc
    effective_source = _resolve_expected_source_site(
        crawl_job_source_site=crawl_job.source_site,
        default_source_site=default_source_site,
        allowed_source_sites=allowed_source_sites,
    )
    if authority.dispatch_plan.content.crawl_phase == "listing":
        listing_runtime_plan = build_listing_runtime_plan(
            authority,
            expected_source_site=effective_source,
            resume_context=resume_context,
        )
        detail_runtime_plan = None
        source_site = listing_runtime_plan.source_site
    else:
        listing_runtime_plan = None
        try:
            detail_runtime_plan = build_detail_runtime_plan(
                authority,
                expected_source_site=effective_source,
                resume_context=resume_context,
            )
        except DispatchPlanStaleError:
            raise
        except (TypeError, ValueError) as exc:
            raise DispatchPlanStaleError(
                "Detail runtime authority is invalid",
                plan_id=authority.dispatch_plan.plan_id,
                reason="detail_runtime_contract_invalid",
            ) from exc
        source_site = detail_runtime_plan.source_site
    return WorkerStartupInput(
        request_payload={},
        source_site=source_site,
        execution_authority=authority,
        listing_runtime_plan=listing_runtime_plan,
        detail_runtime_plan=detail_runtime_plan,
    )


def load_listing_runtime_plan_for_worker(
    crawl_job_id,
    *,
    expected_source_site: str,
) -> ListingRuntimePlan | None:
    """Reload listing authority by Crawl Job ID inside a retained worker."""

    if not str(crawl_job_id or "").strip():
        return None
    from app.database import SessionLocal

    db = SessionLocal()
    try:
        startup = load_worker_startup_input(
            db,
            crawl_job_id=crawl_job_id,
            default_source_site=expected_source_site,
        )
        if startup.has_execution_authority and startup.listing_runtime_plan is None:
            assert startup.execution_authority is not None
            raise DispatchPlanStaleError(
                "Dispatch Plan is not a listing execution authority",
                plan_id=startup.execution_authority.dispatch_plan.plan_id,
                reason="runtime_authority_adapter_required",
            )
        return startup.listing_runtime_plan
    finally:
        db.close()
