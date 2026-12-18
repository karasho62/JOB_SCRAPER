from __future__ import annotations

from typing import cast
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from fastapi.exceptions import RequestValidationError
from app.api.query_limits import POSTGRESQL_MAX_LIMIT
from sqlalchemy.orm import Session

from app.crawl_control.automation_contracts import (
    AutomationDeleteImpactV1,
    AutomationDeleteReviewGrantV1,
    AutomationLifecycleState,
    AutomationProjectionV1,
)
from app.crawl_control.automation_service import AutomationService
from app.crawl_control.automation_review_contracts import (
    AutomationReviewRequestV1,
    AutomationReviewV1,
)
from app.crawl_control.automation_review_service import AutomationReviewService
from app.crawl_control.contracts import (
    CrawlScopePreviewV1,
    MultiSourceBacklogSummaryResponseV1,
    MultiSourceLaunchDispatchRequestV1,
    MultiSourceLaunchDispatchResponseV1,
    MultiSourceLaunchPreviewRequestV1,
    MultiSourceLaunchPreviewResponseV1,
    SourceSite,
)
from app.crawl_control.dispatch_plan_contracts import (
    DispatchPlanPreparationV1,
    DispatchPlanSnapshotV1,
    OneOffRunV1,
    SavedAutomationRunV1,
)
from app.crawl_control.dispatch_plan_service import (
    DispatchPlanService,
    has_verified_offertoday_taxonomy_snapshot,
)
from app.crawl_control.errors import CrawlControlError
from app.crawl_control.errors import AutomationReviewStaleError
from app.crawl_control.scope_service import CrawlScopeService
from app.crawl_control.task_control_board_service import (
    TaskControlBoardProjectionService,
    build_crawl_control_run_projection,
)
from app.crawl_control.task_control_board_contracts import (
    TaskControlBoardProjectionV2,
)
from app.database import get_db
from app.schemas.crawl_control import (
    AutomationCreateRequestV1,
    AutomationListResponseV1,
    AutomationPermanentDeleteRequestV1,
    AutomationRestoreRequestV1,
    AutomationUpdateRequestV1,
    CrawlScopePreviewRequestV1,
    DispatchPlanDispatchRequestV1,
    DispatchPlanDispatchResponseV1,
)
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.source_sites import SUPPORTED_SOURCE_SITES


router = APIRouter(tags=["crawl-control"])
AUTOMATION_API_ACTOR = "local-operator"
crawl_job_dispatch_service = CrawlJobDispatchService()
SUPPORTED_CONTROL_SOURCE_SITES = frozenset(SUPPORTED_SOURCE_SITES)


_CRAWL_CONTROL_ERROR_STATUS = {
    "AUTOMATION_NOT_FOUND": status.HTTP_404_NOT_FOUND,
    "DISPATCH_PLAN_NOT_FOUND": status.HTTP_404_NOT_FOUND,
    "SOURCE_CLASSIFICATION_UNKNOWN": status.HTTP_404_NOT_FOUND,
    "SCOPE_RULE_INVALID": status.HTTP_422_UNPROCESSABLE_CONTENT,
    "WORKLOAD_CAP_EXCEEDED": status.HTTP_422_UNPROCESSABLE_CONTENT,
    "BACKLOG_SAFETY_CAP_EXCEEDED": status.HTTP_422_UNPROCESSABLE_CONTENT,
    "AUTOMATION_REVIEW_STALE": status.HTTP_409_CONFLICT,
    "AUTOMATION_TRANSITION_INVALID": status.HTTP_409_CONFLICT,
    "AUTOMATION_DELETE_REVIEW_STALE": status.HTTP_409_CONFLICT,
    "SCOPE_REVIEW_REQUIRED": status.HTTP_409_CONFLICT,
    "DETAIL_RUN_CONFLICT": status.HTTP_409_CONFLICT,
    "DISPATCH_PLAN_REVIEW_REQUIRED": status.HTTP_409_CONFLICT,
    "DISPATCH_PLAN_EXPIRED": status.HTTP_409_CONFLICT,
    "DISPATCH_PLAN_STALE": status.HTTP_409_CONFLICT,
    "DISPATCH_PLAN_ALREADY_CONSUMED": status.HTTP_409_CONFLICT,
    "DISPATCH_PLAN_FINGERPRINT_MISMATCH": status.HTTP_409_CONFLICT,
}


def crawl_control_http_error(
    exc: CrawlControlError,
) -> HTTPException:
    return HTTPException(
        status_code=_CRAWL_CONTROL_ERROR_STATUS.get(
            exc.code,
            status.HTTP_422_UNPROCESSABLE_CONTENT,
        ),
        detail=exc.to_detail(),
    )


def _normalize_control_source_site(
    source_site: str | None,
) -> SourceSite | None:
    if source_site is None:
        return None
    normalized = source_site.strip().lower()
    if normalized not in SUPPORTED_CONTROL_SOURCE_SITES:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail={
                "code": "SOURCE_SITE_UNSUPPORTED",
                "message": "Unsupported Crawl Control source_site",
                "context": {"source_site": normalized},
            },
        )
    return cast(SourceSite, normalized)


@router.post(
    "/crawl-scopes/preview",
    response_model=CrawlScopePreviewV1,
)
def preview_crawl_scope(
    request: CrawlScopePreviewRequestV1,
    db: Session = Depends(get_db),
) -> CrawlScopePreviewV1:
    try:
        should_refresh_offertoday = (
            request.scope.source_site == "offertoday"
            and request.listing_settings is not None
            and not has_verified_offertoday_taxonomy_snapshot(db)
        )
        preview = CrawlScopeService(db).preview(
            request.scope,
            listing_settings=request.listing_settings,
            refresh_offertoday_taxonomy=should_refresh_offertoday,
        )
        if should_refresh_offertoday:
            db.commit()
        return preview
    except CrawlControlError as exc:
        db.rollback()
        raise crawl_control_http_error(exc) from exc


@router.get(
    "/automations",
    response_model=AutomationListResponseV1,
)
def list_automations(
    source_site: str | None = None,
    lifecycle_state: AutomationLifecycleState | None = None,
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=100),
    db: Session = Depends(get_db),
) -> AutomationListResponseV1:
    if offset > POSTGRESQL_MAX_LIMIT:
        raise RequestValidationError(
            [
                {
                    "type": "less_than_equal",
                    "loc": ("query", "offset"),
                    "msg": f"Input should be less than or equal to {POSTGRESQL_MAX_LIMIT}",
                    "input": offset,
                    "ctx": {"le": POSTGRESQL_MAX_LIMIT},
                }
            ]
        )
    normalized_source_site = _normalize_control_source_site(source_site)
    items, total = AutomationService(db).list(
        source_site=normalized_source_site,
        lifecycle_state=lifecycle_state,
        offset=offset,
        limit=limit,
    )
    return AutomationListResponseV1(
        items=items,
        total=total,
        offset=offset,
        limit=limit,
        source_site=normalized_source_site,
        lifecycle_state=lifecycle_state,
    )


@router.post(
    "/automations/reviews",
    response_model=AutomationReviewV1,
)
def review_automation(
    request: AutomationReviewRequestV1,
    db: Session = Depends(get_db),
) -> AutomationReviewV1:
    try:
        return AutomationReviewService(db).review(request)
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc


def _require_current_automation_review(
    db: Session,
    *,
    request: AutomationReviewRequestV1,
    supplied_fingerprint: str,
) -> AutomationReviewV1:
    current = AutomationReviewService(db).review(request)
    if current.input_fingerprint != supplied_fingerprint:
        raise AutomationReviewStaleError(
            current_fingerprint=current.input_fingerprint,
            automation_id=request.automation_id,
        )
    return current


@router.get(
    "/automations/{automation_id}",
    response_model=AutomationProjectionV1,
)
def get_automation(
    automation_id: UUID,
    db: Session = Depends(get_db),
) -> AutomationProjectionV1:
    try:
        projection = AutomationService(db).get(automation_id)
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc
    return projection


@router.post(
    "/automations",
    response_model=AutomationProjectionV1,
    status_code=status.HTTP_201_CREATED,
)
def create_automation(
    request: AutomationCreateRequestV1,
    db: Session = Depends(get_db),
) -> AutomationProjectionV1:
    try:
        _require_current_automation_review(
            db,
            request=AutomationReviewRequestV1(
                configuration=request.configuration,
            ),
            supplied_fingerprint=request.review_fingerprint,
        )
        projection = AutomationService(db).create(
            request.configuration,
            actor=AUTOMATION_API_ACTOR,
            initial_state=request.initial_state,
        )
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc
    return projection


@router.put(
    "/automations/{automation_id}",
    response_model=AutomationProjectionV1,
)
def update_automation(
    automation_id: UUID,
    request: AutomationUpdateRequestV1,
    db: Session = Depends(get_db),
) -> AutomationProjectionV1:
    try:
        _require_current_automation_review(
            db,
            request=AutomationReviewRequestV1(
                configuration=request.configuration,
                automation_id=automation_id,
            ),
            supplied_fingerprint=request.review_fingerprint,
        )
        projection = AutomationService(db).update_configuration(
            automation_id,
            configuration=request.configuration,
            actor=AUTOMATION_API_ACTOR,
        )
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc
    return projection


def _transition_automation(
    *,
    automation_id: UUID,
    operation: str,
    db: Session,
    activate: bool = False,
) -> AutomationProjectionV1:
    service = AutomationService(db)
    try:
        if operation == "pause":
            projection = service.pause(
                automation_id,
                actor=AUTOMATION_API_ACTOR,
            )
        elif operation == "resume":
            projection = service.resume(
                automation_id,
                actor=AUTOMATION_API_ACTOR,
            )
        elif operation == "archive":
            projection = service.archive(
                automation_id,
                actor=AUTOMATION_API_ACTOR,
            )
        elif operation == "restore":
            projection = service.restore(
                automation_id,
                actor=AUTOMATION_API_ACTOR,
                activate=activate,
            )
        else:
            raise ValueError(f"Unsupported Automation operation: {operation}")
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc
    return projection


@router.post(
    "/automations/{automation_id}/pause",
    response_model=AutomationProjectionV1,
)
def pause_automation(
    automation_id: UUID,
    db: Session = Depends(get_db),
) -> AutomationProjectionV1:
    return _transition_automation(
        automation_id=automation_id,
        operation="pause",
        db=db,
    )


@router.post(
    "/automations/{automation_id}/resume",
    response_model=AutomationProjectionV1,
)
def resume_automation(
    automation_id: UUID,
    db: Session = Depends(get_db),
) -> AutomationProjectionV1:
    return _transition_automation(
        automation_id=automation_id,
        operation="resume",
        db=db,
    )


@router.post(
    "/automations/{automation_id}/archive",
    response_model=AutomationProjectionV1,
)
def archive_automation(
    automation_id: UUID,
    db: Session = Depends(get_db),
) -> AutomationProjectionV1:
    return _transition_automation(
        automation_id=automation_id,
        operation="archive",
        db=db,
    )


@router.post(
    "/automations/{automation_id}/restore",
    response_model=AutomationProjectionV1,
)
def restore_automation(
    automation_id: UUID,
    request: AutomationRestoreRequestV1,
    db: Session = Depends(get_db),
) -> AutomationProjectionV1:
    return _transition_automation(
        automation_id=automation_id,
        operation="restore",
        db=db,
        activate=request.activate,
    )


@router.post(
    "/automations/{automation_id}/delete-reviews",
    response_model=AutomationDeleteReviewGrantV1,
)
def review_automation_permanent_delete(
    automation_id: UUID,
    db: Session = Depends(get_db),
) -> AutomationDeleteReviewGrantV1:
    try:
        return AutomationService(db).review_permanent_delete(
            automation_id,
            actor=AUTOMATION_API_ACTOR,
        )
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc


@router.delete(
    "/automations/{automation_id}",
    response_model=AutomationDeleteImpactV1,
)
def permanently_delete_automation(
    automation_id: UUID,
    request: AutomationPermanentDeleteRequestV1,
    db: Session = Depends(get_db),
) -> AutomationDeleteImpactV1:
    try:
        return AutomationService(db).permanently_delete(
            automation_id,
            actor=AUTOMATION_API_ACTOR,
            review_token=request.review_token,
        )
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc


@router.post(
    "/dispatch-plans",
    response_model=DispatchPlanPreparationV1,
    status_code=status.HTTP_201_CREATED,
)
def prepare_dispatch_plan(
    request: OneOffRunV1 | SavedAutomationRunV1,
    db: Session = Depends(get_db),
) -> DispatchPlanPreparationV1:
    try:
        return DispatchPlanService(db).prepare_run(
            request,
            prepared_by=AUTOMATION_API_ACTOR,
        )
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc


@router.get(
    "/dispatch-plans/multi-source/backlog-summary",
    response_model=MultiSourceBacklogSummaryResponseV1,
)
def get_multi_source_backlog_summary(
    db: Session = Depends(get_db),
) -> MultiSourceBacklogSummaryResponseV1:
    return crawl_job_dispatch_service.get_multi_source_backlog_summary(db)


@router.post(
    "/dispatch-plans/multi-source/preview",
    response_model=MultiSourceLaunchPreviewResponseV1,
)
def preview_multi_source_launch(
    request: MultiSourceLaunchPreviewRequestV1,
    db: Session = Depends(get_db),
) -> MultiSourceLaunchPreviewResponseV1:
    try:
        return crawl_job_dispatch_service.preview_multi_source_launch(
            db,
            request,
            prepared_by=AUTOMATION_API_ACTOR,
        )
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc


@router.post(
    "/dispatch-plans/multi-source/dispatch",
    response_model=MultiSourceLaunchDispatchResponseV1,
    status_code=status.HTTP_202_ACCEPTED,
)
def dispatch_multi_source_launch(
    request: MultiSourceLaunchDispatchRequestV1,
    db: Session = Depends(get_db),
) -> MultiSourceLaunchDispatchResponseV1:
    try:
        return crawl_job_dispatch_service.dispatch_multi_source_launch(
            db,
            request,
            requested_by=AUTOMATION_API_ACTOR,
        )
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc


@router.get(
    "/dispatch-plans/{plan_id}",
    response_model=DispatchPlanSnapshotV1,
)
def get_dispatch_plan(
    plan_id: UUID,
    db: Session = Depends(get_db),
) -> DispatchPlanSnapshotV1:
    try:
        return DispatchPlanService(db).get(plan_id)
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc


@router.post(
    "/dispatch-plans/{plan_id}/dispatch",
    response_model=DispatchPlanDispatchResponseV1,
    status_code=status.HTTP_202_ACCEPTED,
)
def dispatch_plan(
    plan_id: UUID,
    request: DispatchPlanDispatchRequestV1,
    response: Response,
    db: Session = Depends(get_db),
) -> DispatchPlanDispatchResponseV1:
    try:
        result = crawl_job_dispatch_service.dispatch_prepared_plan(
            db,
            plan_id=plan_id,
            confirmation_token=request.confirmation_token,
            expected_plan_fingerprint=request.expected_plan_fingerprint,
            requested_by=AUTOMATION_API_ACTOR,
        )
    except CrawlControlError as exc:
        raise crawl_control_http_error(exc) from exc
    assert result.dispatch_plan is not None
    response.headers["X-Crawl-Job-Id"] = str(result.crawl_job.id)
    if getattr(result.crawl_job, "prefect_flow_run_id", None):
        response.headers["X-Prefect-Flow-Run-Id"] = str(
            result.crawl_job.prefect_flow_run_id
        )
    return DispatchPlanDispatchResponseV1(
        plan=result.dispatch_plan,
        run=build_crawl_control_run_projection(
            result.crawl_job,
            dispatch_plan_snapshot=result.dispatch_plan,
        ),
    )


@router.get(
    "/task-control-board",
    response_model=TaskControlBoardProjectionV2,
)
def get_task_control_board(
    source_site: str | None = None,
    run_limit: int = Query(default=100, ge=1, le=100),
    db: Session = Depends(get_db),
) -> TaskControlBoardProjectionV2:
    normalized_source_site = _normalize_control_source_site(source_site)
    return TaskControlBoardProjectionService(db).get_current(
        selected_source=normalized_source_site or "jobsdb",
        run_limit=run_limit,
    )
