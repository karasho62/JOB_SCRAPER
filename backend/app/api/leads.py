"""REST API endpoints for the LinkedIn Hiring Posts Lead Inbox (Stage 5 Surface B)."""

from __future__ import annotations

import hashlib
from typing import Any, Literal, cast
from uuid import UUID

from fastapi import APIRouter, Body, Depends, HTTPException, Query
from app.api.query_limits import query_page_offset
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import func, tuple_
from sqlalchemy.orm import Session, sessionmaker

from app.config import settings
from app.database import get_db
from app.leads.capture_service import (
    DEFAULT_WATCHLIST_PRESETS,
    SocialCaptureError,
    SocialCaptureService,
)
from app.leads.cdp_session import (
    find_linkedin_social_live_session,
    probe_linkedin_social_browser_status,
    resolve_linkedin_social_browser_profile_path,
)
from app.leads.discovery import (
    DiscoveredSocialPost,
    SerperBraveSerpProvider,
    extract_activity_urn,
    is_allowed_linkedin_post_url,
    validate_linkedin_post_url,
    validate_public_https_url,
)
from app.leads.promotion_service import LeadPromotionError, LeadPromotionService
from app.leads.triage_service import (
    SocialHiringTriageService,
    linkedin_hiring_posts_triage_flow,
)
from app.manual_actions.live_browser_registry import get_live_browser_registry, is_live_browser_session
from app.models.canonical_employer import CanonicalEmployer
from app.models.company import Company
from app.models.job import Job
from app.models.social_hiring import (
    SocialCaptureConfig,
    SocialCaptureRun,
    SocialHiringLead,
    SocialHiringPost,
)
from app.schemas.job import HiringContactEvidenceSchema
from app.schemas.leads import (
    LeadDismissRequestSchema,
    LeadDismissResponseSchema,
    LeadListResponseSchema,
    LeadPromoteRequestSchema,
    LeadPromoteResponseSchema,
    LeadTriageTriggerResponseSchema,
    LeadsDiscoveryStatusResponseSchema,
    LinkedInSocialBrowserStatusSchema,
    ManualSocialPostIngestResponseSchema,
    OutboundJobMatchSchema,
    SocialCaptureConfigSchema,
    SocialCaptureConfigUpdateSchema,
    SocialCaptureRunListResponseSchema,
    SocialCaptureRunSchema,
    SocialCaptureTriggerRequestSchema,
    SocialCaptureTriggerResponseSchema,
    SocialHiringLeadItemSchema,
)
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from app.services.job_detail_read_service import compose_current_job_detail
from app.utils.async_work import run_sync_step
from app.utils.time import utc_now
from app.workflows.prefect_runtime import (
    PrefectOrchestrator,
    build_prefect_flow_run_url,
)

router = APIRouter(prefix="/leads", tags=["leads"])
DB_SESSION = Depends(get_db)
OPTIONAL_PROMOTE_BODY = Body(default=None)
OPTIONAL_DISMISS_BODY = Body(default=None)
OPTIONAL_TRIAGE_BODY = Body(default=None)
OPTIONAL_CAPTURE_BODY = Body(default=None)


class LeadTriageTriggerRequest(BaseModel):
    """Trigger LinkedIn Hiring Posts discovery and/or pending post triage."""

    model_config = ConfigDict(extra="forbid")

    queries: list[str] = Field(default_factory=list)
    provider: Literal["linkedin_cdp", "serper", "brave", "apify"] | None = None
    limit_per_query: int = Field(default=20, ge=1, le=100)
    date_posted: Literal["past-24h", "past-week", "past-month", "any"] | None = None
    include_pending: bool = True
    retry_failed: bool = False


_MANUAL_PASTED_POST_URL = "manual://pasted-hiring-post"


def _filter_public_https_url(raw_url: Any) -> str | None:
    if not isinstance(raw_url, str) or not raw_url.strip():
        return None
    try:
        return validate_public_https_url(raw_url)
    except ValueError:
        return None


class ManualSocialPostIngestItem(BaseModel):
    """One operator-submitted LinkedIn hiring post URL or copied post payload."""

    model_config = ConfigDict(extra="forbid")

    post_url: str = Field(min_length=1, max_length=2048)
    raw_text: str | None = None
    author_name: str | None = None
    author_headline: str | None = None
    author_profile_url: str | None = None
    image_urls: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_post_url_allowlist(self) -> ManualSocialPostIngestItem:
        cleaned_url = self.post_url.strip()
        if not cleaned_url:
            raise ValueError("post_url must not be empty")
        if cleaned_url == _MANUAL_PASTED_POST_URL and str(self.raw_text or "").strip():
            self.post_url = cleaned_url
        else:
            self.post_url = validate_linkedin_post_url(cleaned_url)

        if self.author_profile_url is not None:
            cleaned_profile = self.author_profile_url.strip()
            self.author_profile_url = (
                validate_public_https_url(cleaned_profile, label="author_profile_url")
                if cleaned_profile
                else None
            )

        validated_images: list[str] = []
        for raw_img in self.image_urls or ():
            cleaned_img = str(raw_img or "").strip()
            if cleaned_img:
                validated_images.append(
                    validate_public_https_url(cleaned_img, label="image_urls item")
                )
        self.image_urls = validated_images
        return self


class ManualSocialPostIngestRequest(BaseModel):
    """Batch direct import of LinkedIn hiring post URLs or pasted content."""

    model_config = ConfigDict(extra="forbid")

    posts: list[ManualSocialPostIngestItem] = Field(min_length=1, max_length=50)
    run_triage: bool = True


def _discovery_provider_status() -> dict[str, Any]:
    social_browser = probe_linkedin_social_browser_status()
    providers = {
        "linkedin_cdp": {
            "configured": bool(social_browser.ready_for_capture),
            "env_var": "LINKEDIN_SOCIAL_BROWSER_USER_DATA_DIR",
            "status": social_browser.status,
        },
        "serper": {
            "configured": bool(str(settings.serper_api_key or "").strip()),
            "env_var": "SERPER_API_KEY",
        },
        "brave": {
            "configured": bool(str(settings.brave_search_api_key or "").strip()),
            "env_var": "BRAVE_SEARCH_API_KEY",
        },
        "apify": {
            "configured": bool(str(settings.apify_api_token or "").strip()),
            "env_var": "APIFY_API_TOKEN",
        },
    }
    configured_providers = [
        name for name, info in providers.items() if info["configured"]
    ]
    default_provider = (
        str(settings.linkedin_posts_discovery_provider or "serper").strip().lower()
        or "serper"
    )
    profile_path = resolve_linkedin_social_browser_profile_path()
    live_session = (
        find_linkedin_social_live_session(get_live_browser_registry(), profile_path)
        if profile_path else None
    )
    live_browser_available = is_live_browser_session(live_session)
    return {
        "configured_providers": configured_providers,
        "default_provider": default_provider,
        "providers": providers,
        "linkedin_live_browser": {
            "available": live_browser_available,
            "status": (
                str(live_session.status) if live_session is not None else "unavailable"
            ),
            "browser_profile_path": profile_path,
        },
        "linkedin_social_browser": social_browser.to_dict(),
        "manual_ingest_available": True,
    }


def _build_outbound_job_lookup(
    db: Session,
    posts: list[SocialHiringPost],
) -> dict[tuple[str, str], tuple[UUID, str | None, str | None]]:
    """Batch-lookup existing Published Job Corpus rows for outbound job URLs (zero N+1)."""
    pairs: set[tuple[str, str]] = set()
    for post in posts:
        for entry in post.outbound_job_urls or ():
            if not isinstance(entry, dict):
                continue
            src = str(entry.get("source_site") or "").strip().lower()
            src_id = str(entry.get("source_job_id") or "").strip()
            if src and src_id:
                pairs.add((src, src_id))
    if not pairs:
        return {}

    rows = (
        db.query(
            Job.source_site,
            Job.source_job_id,
            Job.id,
            Job.title,
            Company.name,
        )
        .outerjoin(Company, Company.id == Job.company_id)
        .filter(
            Job.is_deleted.is_(False),
            tuple_(Job.source_site, Job.source_job_id).in_(list(pairs)),
        )
        .all()
    )
    lookup: dict[tuple[str, str], tuple[UUID, str | None, str | None]] = {}
    for source_site, source_job_id, job_id, job_title, company_name in rows:
        key = (str(source_site or "").lower(), str(source_job_id or ""))
        if key not in lookup:
            lookup[key] = (job_id, job_title, company_name)
    return lookup


def _resolve_outbound_matches_for_post(
    post: SocialHiringPost,
    lookup: dict[tuple[str, str], tuple[UUID, str | None, str | None]],
) -> list[OutboundJobMatchSchema]:
    matches: list[OutboundJobMatchSchema] = []
    seen: set[tuple[str, str]] = set()
    for entry in post.outbound_job_urls or ():
        if not isinstance(entry, dict):
            continue
        src = str(entry.get("source_site") or "").strip().lower()
        src_id = str(entry.get("source_job_id") or "").strip()
        url = str(entry.get("url") or "").strip()
        if not src or not src_id or not url:
            continue
        key = (src, src_id)
        if key in seen:
            continue
        seen.add(key)
        hit = lookup.get(key)
        matches.append(
            OutboundJobMatchSchema(
                source_site=src,
                source_job_id=src_id,
                url=url,
                existing_job_id=hit[0] if hit else None,
                existing_job_title=hit[1] if hit else None,
                existing_company_name=hit[2] if hit else None,
            )
        )
    return matches


def _serialize_capture_config(
    config: SocialCaptureConfig,
    *,
    runs_today: int,
    sync_summary: dict[str, Any] | None = None,
) -> SocialCaptureConfigSchema:
    remaining = max(0, int(config.max_runs_per_day or 0) - int(runs_today))
    return SocialCaptureConfigSchema(
        provider=config.provider,
        queries=list(config.queries or []),
        date_posted=config.date_posted,
        sort_by=config.sort_by,
        include_home_feed=bool(config.include_home_feed),
        home_feed_prefilter_mode=config.home_feed_prefilter_mode,
        max_queries_per_run=int(config.max_queries_per_run or 0),
        max_posts_per_query=int(config.max_posts_per_query or 0),
        max_home_feed_posts=int(config.max_home_feed_posts or 0),
        max_new_posts_per_run=int(config.max_new_posts_per_run or 0),
        max_runs_per_day=int(config.max_runs_per_day or 0),
        scroll_delay_min_s=float(config.scroll_delay_min_s or 0.0),
        scroll_delay_max_s=float(config.scroll_delay_max_s or 0.0),
        query_delay_min_s=float(config.query_delay_min_s or 0.0),
        query_delay_max_s=float(config.query_delay_max_s or 0.0),
        schedule_enabled=bool(config.schedule_enabled),
        cron_expression=config.cron_expression,
        timezone=config.timezone,
        runs_today=int(runs_today),
        remaining_runs_today=remaining,
        watchlist_presets=list(DEFAULT_WATCHLIST_PRESETS),
        prefect_schedule_sync=sync_summary,
        updated_at=config.updated_at,
    )


def _serialize_capture_run(run: SocialCaptureRun) -> SocialCaptureRunSchema:
    return SocialCaptureRunSchema(
        id=run.id,
        trigger_source=run.trigger_source,
        provider=run.provider,
        status=run.status,
        config_snapshot=dict(run.config_snapshot or {}),
        prefect_flow_run_id=run.prefect_flow_run_id,
        prefect_ui_url=build_prefect_flow_run_url(run.prefect_flow_run_id),
        queries_executed=int(run.queries_executed or 0),
        cards_scanned=int(run.cards_scanned or 0),
        skipped_promoted=int(run.skipped_promoted or 0),
        skipped_duplicate=int(run.skipped_duplicate or 0),
        skipped_prefilter=int(run.skipped_prefilter or 0),
        posts_ingested=int(run.posts_ingested or 0),
        leads_created=int(run.leads_created or 0),
        auto_promoted_count=int(run.auto_promoted_count or 0),
        stop_reason=run.stop_reason,
        error_message=run.error_message,
        started_at=run.started_at,
        completed_at=run.completed_at,
        created_at=run.created_at,
        updated_at=run.updated_at,
    )


def _session_factory_from_db(db: Session):
    bind = db.get_bind()
    return sessionmaker(bind=bind, expire_on_commit=False)


def _serialize_lead(
    lead: SocialHiringLead,
    post: SocialHiringPost,
    employer: CanonicalEmployer | None,
    *,
    outbound_job_matches: list[OutboundJobMatchSchema] | None = None,
) -> SocialHiringLeadItemSchema:
    return SocialHiringLeadItemSchema(
        id=lead.id,
        post_id=lead.post_id,
        activity_urn=post.activity_urn,
        provider=post.provider,
        role_index=lead.role_index,
        status=lead.status,
        confidence=float(lead.confidence or 0.0),
        title=lead.title,
        company_name=lead.company_name,
        matched_company_id=lead.matched_company_id,
        matched_canonical_employer_id=lead.matched_canonical_employer_id,
        matched_employer_kind=(
            employer.employer_kind if employer is not None else None
        ),
        matched_employer_name=(
            employer.canonical_name if employer is not None else None
        ),
        location=lead.location,
        country_code=lead.country_code,
        description=lead.description,
        salary_range=lead.salary_range,
        salary_min=lead.salary_min,
        salary_max=lead.salary_max,
        salary_currency=lead.salary_currency,
        employment_type_codes=list(lead.employment_type_codes or []),
        experience_min_years=lead.experience_min_years,
        experience_max_years=lead.experience_max_years,
        hiring_contact_evidence=HiringContactEvidenceSchema(
            author_name=post.author_name,
            author_headline=post.author_headline,
            author_profile_url=post.author_profile_url,
            post_url=post.post_url,
            application_cta=lead.application_cta,
        ),
        outbound_job_matches=list(outbound_job_matches or []),
        operator_edited_fields=list(lead.operator_edited_fields or []),
        promoted_job_id=lead.promoted_job_id,
        auto_promoted=bool(lead.auto_promoted),
        published_at=post.published_at,
        created_at=lead.created_at,
        updated_at=lead.updated_at,
        reviewed_at=lead.reviewed_at,
    )


def _load_serialized_lead(
    db: Session,
    lead_id: UUID,
) -> SocialHiringLeadItemSchema:
    row = (
        db.query(SocialHiringLead, SocialHiringPost, CanonicalEmployer)
        .join(SocialHiringPost, SocialHiringPost.id == SocialHiringLead.post_id)
        .outerjoin(
            CanonicalEmployer,
            CanonicalEmployer.id == SocialHiringLead.matched_canonical_employer_id,
        )
        .filter(SocialHiringLead.id == lead_id)
        .one_or_none()
    )
    if row is None:
        raise HTTPException(
            status_code=404,
            detail={
                "code": "LEAD_NOT_FOUND",
                "message": f"Social Hiring Lead {lead_id} was not found",
            },
        )
    lead, post, employer = row
    lookup = _build_outbound_job_lookup(db, [post])
    return _serialize_lead(
        lead,
        post,
        employer,
        outbound_job_matches=_resolve_outbound_matches_for_post(post, lookup),
    )


@router.get("/providers", response_model=LeadsDiscoveryStatusResponseSchema)
@router.get("/discovery-status", response_model=LeadsDiscoveryStatusResponseSchema)
def get_leads_discovery_providers() -> dict[str, Any]:
    """Report configured LinkedIn hiring post discovery providers and browser readiness."""
    return _discovery_provider_status()


@router.get("/browser-session", response_model=LinkedInSocialBrowserStatusSchema)
def get_linkedin_social_browser_session() -> LinkedInSocialBrowserStatusSchema:
    """Inspect real-time isolated LinkedIn Social browser session readiness over CDP HTTP."""
    snapshot = probe_linkedin_social_browser_status()
    return LinkedInSocialBrowserStatusSchema(**snapshot.to_dict())


@router.get("/capture-config", response_model=SocialCaptureConfigSchema)
def get_social_capture_config(db: Session = DB_SESSION) -> SocialCaptureConfigSchema:
    """Fetch persisted watchlist, pacing guardrails, and optional schedule settings."""
    service = SocialCaptureService(db)
    config = service.get_or_create_config()
    runs_today = service.count_runs_today(timezone_name=config.timezone or "Asia/Hong_Kong")
    return _serialize_capture_config(config, runs_today=runs_today)


@router.put("/capture-config", response_model=SocialCaptureConfigSchema)
def update_social_capture_config(
    request: SocialCaptureConfigUpdateSchema,
    db: Session = DB_SESSION,
) -> SocialCaptureConfigSchema:
    """Update persisted watchlist, pacing guardrails, and optional schedule settings."""
    service = SocialCaptureService(db)
    patch = request.model_dump(exclude_unset=True)
    try:
        config, sync_summary = service.update_config(patch, sync_prefect=True)
    except SocialCaptureError as exc:
        db.rollback()
        raise HTTPException(status_code=exc.status_code, detail=exc.to_detail()) from exc
    runs_today = service.count_runs_today(timezone_name=config.timezone or "Asia/Hong_Kong")
    return _serialize_capture_config(
        config,
        runs_today=runs_today,
        sync_summary=sync_summary,
    )


@router.get("/capture-runs", response_model=SocialCaptureRunListResponseSchema)
def list_social_capture_runs(
    limit: int = Query(default=10, ge=1, le=50),
    db: Session = DB_SESSION,
) -> SocialCaptureRunListResponseSchema:
    """List recent social post capture runs with telemetry and daily budget counters."""
    service = SocialCaptureService(db)
    config = service.get_or_create_config()
    runs = service.list_recent_runs(limit=limit)
    runs_today = service.count_runs_today(timezone_name=config.timezone or "Asia/Hong_Kong")
    post_status_counts = {
        str(status): int(count)
        for status, count in (
            db.query(SocialHiringPost.triage_status, func.count(SocialHiringPost.id))
            .filter(SocialHiringPost.triage_status.in_(("pending", "failed")))
            .group_by(SocialHiringPost.triage_status)
            .all()
        )
    }
    return SocialCaptureRunListResponseSchema(
        items=[_serialize_capture_run(run) for run in runs],
        runs_today=runs_today,
        max_runs_per_day=int(config.max_runs_per_day or 0),
        remaining_runs_today=max(0, int(config.max_runs_per_day or 0) - runs_today),
        pending_posts_count=post_status_counts.get("pending", 0),
        failed_posts_count=post_status_counts.get("failed", 0),
    )


@router.post("/capture-runs", response_model=SocialCaptureTriggerResponseSchema)
async def trigger_social_capture_run(
    request: SocialCaptureTriggerRequestSchema | None = OPTIONAL_CAPTURE_BODY,
    db: Session = DB_SESSION,
) -> SocialCaptureTriggerResponseSchema:
    """Create and execute/dispatch a controlled Social Hiring Posts capture run."""
    overrides = (
        request.model_dump(exclude_unset=True) if request is not None else {}
    )

    def _prepare_and_dispatch() -> tuple[
        SocialCaptureTriggerResponseSchema | None, SocialCaptureService, Any
    ]:
        service = SocialCaptureService(db)
        config = service.get_or_create_config()
        selected_provider = (
            str(overrides.get("provider") or config.provider or "linkedin_cdp")
            .strip()
            .lower()
        )

        if selected_provider == "linkedin_cdp":
            browser_status = probe_linkedin_social_browser_status()
            if not browser_status.ready_for_capture:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "LINKEDIN_SOCIAL_BROWSER_NOT_READY",
                        "browser_status": browser_status.status,
                        "message": browser_status.message,
                    },
                )
        else:
            provider_status = _discovery_provider_status()
            provider_info = provider_status["providers"].get(selected_provider)
            if not provider_info or not provider_info["configured"]:
                env_var = provider_info["env_var"] if provider_info else "SERPER_API_KEY"
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "DISCOVERY_PROVIDER_NOT_CONFIGURED",
                        "provider": selected_provider,
                        "message": (
                            f"LinkedIn post discovery provider '{selected_provider}' is not configured "
                            f"({env_var} is missing)."
                        ),
                    },
                )

        try:
            run = service.create_capture_run(trigger_source="manual", overrides=overrides)
        except SocialCaptureError as exc:
            db.rollback()
            raise HTTPException(status_code=exc.status_code, detail=exc.to_detail()) from exc

        orchestrator = PrefectOrchestrator()
        trigger_fn = getattr(orchestrator, "trigger_linkedin_social_capture_flow", None)
        if callable(trigger_fn) and orchestrator.enabled:
            trigger_result = trigger_fn(
                run.id,
                provider=selected_provider,
                trigger_source="manual",
            )
            if trigger_result.triggered:
                run.prefect_flow_run_id = trigger_result.flow_run_id
                run.updated_at = utc_now()
                db.commit()
                db.refresh(run)
                return (
                    SocialCaptureTriggerResponseSchema(
                        run=_serialize_capture_run(run),
                        execution="prefect",
                        triggered=True,
                        prefect_ui_url=trigger_result.prefect_ui_url,
                    ),
                    service,
                    run,
                )
            # Never leave a non-dispatched run stuck in 'queued' blocking future runs.
            run.status = "failed"
            run.stop_reason = trigger_result.reason or "prefect_dispatch_failed"
            run.error_message = (
                "Could not dispatch linkedin-social-capture flow to Prefect crawler work pool "
                f"({run.stop_reason}). Ensure prefect-deploy and prefect-worker-crawler are running."
            )
            run.completed_at = utc_now()
            run.updated_at = utc_now()
            db.commit()
            db.refresh(run)
            return (
                SocialCaptureTriggerResponseSchema(
                    run=_serialize_capture_run(run),
                    execution="prefect",
                    triggered=False,
                    reason=trigger_result.reason,
                ),
                service,
                run,
            )
        return None, service, run

    dispatched_response, service, run = await run_sync_step(_prepare_and_dispatch)
    if dispatched_response is not None:
        return cast(SocialCaptureTriggerResponseSchema, dispatched_response)

    # Prefect disabled: execute inline cleanly.
    await service.execute_capture_run(run.id)

    def _serialize_inline() -> SocialCaptureTriggerResponseSchema:
        db.refresh(run)
        return SocialCaptureTriggerResponseSchema(
            run=_serialize_capture_run(run),
            execution="inline",
            triggered=False,
        )

    return cast(
        SocialCaptureTriggerResponseSchema,
        await run_sync_step(_serialize_inline),
    )


@router.post(
    "/triage",
    response_model=LeadTriageTriggerResponseSchema,
    response_model_exclude_unset=True,
)
async def trigger_leads_triage(
    request: LeadTriageTriggerRequest | None = OPTIONAL_TRIAGE_BODY,
    db: Session = DB_SESSION,
) -> dict[str, Any]:
    """Trigger LinkedIn Hiring Posts cookieless discovery and 3-stage Lead Inbox triage."""
    req = request or LeadTriageTriggerRequest()
    cleaned_queries = [
        " ".join(str(q).split()) for q in (req.queries or []) if str(q or "").strip()
    ]

    def _prepare_or_dispatch_triage() -> tuple[
        dict[str, Any] | None, str, SocialCaptureService | None, Any | None
    ]:
        provider_status = _discovery_provider_status()
        selected_provider = (req.provider or provider_status["default_provider"]).lower()

        if cleaned_queries:
            provider_info = provider_status["providers"].get(selected_provider)
            if not provider_info or not provider_info["configured"]:
                if selected_provider == "linkedin_cdp":
                    social_browser = provider_status.get("linkedin_social_browser") or {}
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "code": "LINKEDIN_SOCIAL_BROWSER_NOT_READY",
                            "provider": selected_provider,
                            "browser_status": social_browser.get("status", "browser_closed"),
                            "message": social_browser.get(
                                "message",
                                "Isolated LinkedIn Social browser is not open or signed in. "
                                "Launch it from AI & Leads and sign in first.",
                            ),
                            "configured_providers": provider_status["configured_providers"],
                        },
                    )
                env_var = provider_info["env_var"] if provider_info else "SERPER_API_KEY"
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "DISCOVERY_PROVIDER_NOT_CONFIGURED",
                        "provider": selected_provider,
                        "message": (
                            f"LinkedIn post discovery provider '{selected_provider}' is not configured "
                            f"({env_var} is missing). Configure {env_var}, pick another configured "
                            "provider, or submit LinkedIn post URLs directly via POST /api/leads/ingest-posts."
                        ),
                        "configured_providers": provider_status["configured_providers"],
                    },
                )

        orchestrator = PrefectOrchestrator()
        if selected_provider == "linkedin_cdp" and cleaned_queries:
            service = SocialCaptureService(db)
            try:
                run = service.create_capture_run(
                    trigger_source="manual",
                    overrides={
                        "provider": "linkedin_cdp",
                        "queries": cleaned_queries,
                        "date_posted": req.date_posted,
                        "max_posts_per_query": min(req.limit_per_query, 50),
                        "include_home_feed": False,
                        "include_pending": req.include_pending,
                    },
                )
            except SocialCaptureError as exc:
                db.rollback()
                raise HTTPException(
                    status_code=exc.status_code, detail=exc.to_detail()
                ) from exc
            trigger_capture_fn = getattr(
                orchestrator, "trigger_linkedin_social_capture_flow", None
            )
            if callable(trigger_capture_fn) and orchestrator.enabled:
                trigger_result = trigger_capture_fn(
                    run.id,
                    provider="linkedin_cdp",
                    trigger_source="manual",
                )
                if trigger_result.triggered:
                    run.prefect_flow_run_id = trigger_result.flow_run_id
                    run.updated_at = utc_now()
                    db.commit()
                    return (
                        {
                            "status": "queued",
                            "triggered": True,
                            "execution": "prefect",
                            "provider": selected_provider,
                            "queries": cleaned_queries,
                            "include_pending": req.include_pending,
                            "capture_run_id": str(run.id),
                            "flow_run_id": trigger_result.flow_run_id,
                            "prefect_ui_url": trigger_result.prefect_ui_url,
                        },
                        selected_provider,
                        service,
                        run,
                    )
                run.status = "failed"
                run.stop_reason = trigger_result.reason or "prefect_dispatch_failed"
                run.error_message = (
                    "Could not dispatch linkedin-social-capture flow to Prefect crawler work pool "
                    f"({run.stop_reason}). Ensure prefect-deploy and prefect-worker-crawler are running."
                )
                run.completed_at = utc_now()
                run.updated_at = utc_now()
                db.commit()
                return (
                    {
                        "status": "not_dispatched",
                        "triggered": False,
                        "execution": "prefect",
                        "provider": selected_provider,
                        "queries": cleaned_queries,
                        "include_pending": req.include_pending,
                        "reason": trigger_result.reason,
                    },
                    selected_provider,
                    service,
                    run,
                )
            return None, selected_provider, service, run

        trigger_fn = getattr(orchestrator, "trigger_linkedin_posts_triage_flow", None)
        if callable(trigger_fn) and orchestrator.enabled:
            trigger_kwargs: dict[str, Any] = {
                "queries": cleaned_queries,
                "provider": selected_provider,
                "limit_per_query": req.limit_per_query,
                "include_pending": req.include_pending,
            }
            if req.date_posted:
                trigger_kwargs["date_posted"] = req.date_posted
            if req.retry_failed:
                trigger_kwargs["retry_failed"] = True
            trigger_result = trigger_fn(**trigger_kwargs)
            if trigger_result.triggered:
                return (
                    {
                        "status": "queued",
                        "triggered": True,
                        "execution": "prefect",
                        "provider": selected_provider,
                        "queries": cleaned_queries,
                        "include_pending": req.include_pending,
                        "retry_failed": req.retry_failed,
                        "flow_run_id": trigger_result.flow_run_id,
                        "prefect_ui_url": trigger_result.prefect_ui_url,
                    },
                    selected_provider,
                    None,
                    None,
                )
            return (
                {
                    "status": "not_dispatched",
                    "triggered": False,
                    "execution": "prefect",
                    "provider": selected_provider,
                    "queries": cleaned_queries,
                    "include_pending": req.include_pending,
                    "retry_failed": req.retry_failed,
                    "reason": trigger_result.reason,
                },
                selected_provider,
                None,
                None,
            )
        return None, selected_provider, None, None

    dispatched, selected_provider, capture_service, capture_run = await run_sync_step(
        _prepare_or_dispatch_triage
    )
    if dispatched is not None:
        return cast(dict[str, Any], dispatched)

    if capture_service is not None and capture_run is not None:
        summary = await capture_service.execute_capture_run(capture_run.id)
        return {
            "status": summary.get("status", "completed"),
            "triggered": False,
            "execution": "inline",
            "provider": selected_provider,
            "queries": cleaned_queries,
            "include_pending": req.include_pending,
            **summary,
        }

    # Prefect disabled: execute the triage flow inline cleanly.
    flow_fn = getattr(
        linkedin_hiring_posts_triage_flow,
        "fn",
        linkedin_hiring_posts_triage_flow,
    )
    summary = await flow_fn(
        queries=cleaned_queries,
        provider_name=selected_provider,
        limit_per_query=req.limit_per_query,
        date_posted=req.date_posted,
        include_pending=req.include_pending,
        retry_failed=req.retry_failed,
        session_factory=_session_factory_from_db(db),
    )
    return {
        "status": "completed",
        "triggered": False,
        "execution": "inline",
        "provider": selected_provider,
        "queries": cleaned_queries,
        "include_pending": req.include_pending,
        "retry_failed": req.retry_failed,
        **summary,
    }


@router.post(
    "/ingest-posts",
    response_model=ManualSocialPostIngestResponseSchema,
    response_model_exclude_unset=True,
)
async def ingest_manual_social_posts(
    request: ManualSocialPostIngestRequest,
    db: Session = DB_SESSION,
) -> dict[str, Any]:
    """Directly ingest public LinkedIn post URL(s) or pasted hiring post text into Lead Inbox."""
    discovered: list[DiscoveredSocialPost] = []
    skipped: list[dict[str, str]] = []
    hydrator = SerperBraveSerpProvider(
        provider="serper",
        serper_api_key="unused-for-direct-hydration",
        hydrate_public_posts=True,
    )

    for item in request.posts:
        post_url = item.post_url.strip()
        raw_text = str(item.raw_text or "").strip()
        author_name = str(item.author_name or "").strip() or None
        author_headline = str(item.author_headline or "").strip() or None
        author_profile_url = str(item.author_profile_url or "").strip() or None
        image_urls = list(item.image_urls or [])
        hydration_mode = "operator_submitted"
        blocked_reason: str | None = None

        if not raw_text:
            try:
                post_url = validate_linkedin_post_url(post_url)
            except ValueError as exc:
                raise HTTPException(
                    status_code=422,
                    detail={
                        "code": "INVALID_LINKEDIN_POST_URL",
                        "message": str(exc),
                    },
                ) from exc
            hydrated, blocked_reason = await hydrator.fetch_public_post_json_ld(post_url)
            if isinstance(hydrated, dict):
                hydration_mode = hydrated.pop("_hydration_mode", "public_json_ld")
                raw_text = str(hydrated.get("raw_text") or "").strip()
                author_name = author_name or hydrated.get("author_name")
                author_headline = author_headline or hydrated.get("author_headline")
                author_profile_url = author_profile_url or _filter_public_https_url(
                    hydrated.get("author_profile_url")
                )
                for img in hydrated.get("image_urls") or []:
                    cleaned_img = _filter_public_https_url(img)
                    if cleaned_img and cleaned_img not in image_urls:
                        image_urls.append(cleaned_img)
                hydrated_url = str(hydrated.get("post_url") or "").strip()
                if hydrated_url and is_allowed_linkedin_post_url(hydrated_url):
                    post_url = hydrated_url

        if not raw_text and not image_urls:
            skip_message = (
                "Blocked redirect to a disallowed non-LinkedIn URL."
                if blocked_reason in {"disallowed_url", "disallowed_redirect_url"}
                else (
                    "Could not fetch public post content automatically. "
                    "Open LinkedIn in your verification browser or paste the post text directly."
                )
            )
            skipped.append(
                {
                    "post_url": post_url,
                    "reason": blocked_reason or "empty_post_content",
                    "message": skip_message,
                }
            )
            continue

        activity_urn = extract_activity_urn(post_url)
        if not activity_urn:
            digest = hashlib.sha256(
                f"{post_url}\n{raw_text[:256]}".encode("utf-8")
            ).hexdigest()[:16]
            activity_urn = f"urn:li:manual:{digest}"

        raw_payload: dict[str, Any] = {
            "hydration_mode": hydration_mode,
            "submitted_url": item.post_url.strip(),
        }
        if blocked_reason:
            raw_payload["hydration_blocked_reason"] = blocked_reason

        discovered.append(
            DiscoveredSocialPost(
                activity_urn=activity_urn,
                provider=(
                    "live_browser"
                    if hydration_mode == "live_browser_cdp"
                    else "manual_import"
                ),
                post_url=post_url,
                author_name=author_name,
                author_headline=author_headline,
                author_profile_url=author_profile_url,
                raw_text=raw_text,
                image_urls=image_urls,
                raw_payload=raw_payload,
            )
        )

    def _persist_discovered() -> list[str]:
        service = SocialHiringTriageService(db)
        persisted = service.ingest_discovered_posts(discovered)
        return [str(post.id) for post in persisted]

    persisted_ids = await run_sync_step(_persist_discovered)
    duplicate_count = max(0, len(discovered) - len(persisted_ids))

    triage_results: list[dict[str, Any]] = []
    if request.run_triage and persisted_ids:
        flow_fn = getattr(
            linkedin_hiring_posts_triage_flow,
            "fn",
            linkedin_hiring_posts_triage_flow,
        )
        triage_summary = await flow_fn(
            post_ids=persisted_ids,
            include_pending=False,
            session_factory=_session_factory_from_db(db),
        )
        triage_results = list(triage_summary.get("results") or [])

    return {
        "ingested_count": len(persisted_ids),
        "duplicate_count": duplicate_count,
        "skipped": skipped,
        "post_ids": persisted_ids,
        "triage_results": triage_results,
        "leads_created": sum(
            int(item.get("leads_created") or 0) for item in triage_results
        ),
        "auto_promoted_count": sum(
            int(item.get("auto_promoted_count") or 0) for item in triage_results
        ),
    }


@router.get("", response_model=LeadListResponseSchema)
def list_leads(
    status: Literal["pending_review", "promoted", "dismissed"] | None = Query(
        default=None,
        description="Filter leads by triage status",
    ),
    country_code: str | None = Query(
        default=None,
        description="Filter leads by two-letter country code (e.g. HK, SG)",
    ),
    min_confidence: float | None = Query(
        default=None,
        ge=0.0,
        le=1.0,
        description="Minimum extraction confidence",
    ),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    db: Session = DB_SESSION,
) -> LeadListResponseSchema:
    offset = query_page_offset(page, page_size)
    base_query = (
        db.query(SocialHiringLead, SocialHiringPost, CanonicalEmployer)
        .join(SocialHiringPost, SocialHiringPost.id == SocialHiringLead.post_id)
        .outerjoin(
            CanonicalEmployer,
            CanonicalEmployer.id == SocialHiringLead.matched_canonical_employer_id,
        )
    )
    if status is not None:
        base_query = base_query.filter(SocialHiringLead.status == status)
    if country_code is not None and country_code.strip():
        base_query = base_query.filter(
            SocialHiringLead.country_code == country_code.strip().upper()
        )
    if min_confidence is not None:
        base_query = base_query.filter(SocialHiringLead.confidence >= min_confidence)

    total = base_query.count()
    rows = (
        base_query.order_by(
            SocialHiringLead.created_at.desc(),
            SocialHiringLead.role_index.asc(),
            SocialHiringLead.id.asc(),
        )
        .offset(offset)
        .limit(page_size)
        .all()
    )

    counts_raw = (
        db.query(SocialHiringLead.status, func.count(SocialHiringLead.id))
        .group_by(SocialHiringLead.status)
        .all()
    )
    counts_by_status = {
        "pending_review": 0,
        "promoted": 0,
        "dismissed": 0,
    }
    for status_key, count_val in counts_raw:
        counts_by_status[str(status_key)] = int(count_val or 0)

    auto_promote = AIRuntimeSettingsService(
        db
    ).is_auto_promote_high_confidence_leads_enabled()

    outbound_lookup = _build_outbound_job_lookup(
        db,
        [post for _lead, post, _employer in rows],
    )

    return LeadListResponseSchema(
        items=[
            _serialize_lead(
                lead,
                post,
                employer,
                outbound_job_matches=_resolve_outbound_matches_for_post(
                    post, outbound_lookup
                ),
            )
            for lead, post, employer in rows
        ],
        total=total,
        page=page,
        page_size=page_size,
        counts_by_status=counts_by_status,
        auto_promote_high_confidence_leads=auto_promote,
    )


@router.post("/{lead_id}/promote", response_model=LeadPromoteResponseSchema)
def promote_lead(
    lead_id: UUID,
    request: LeadPromoteRequestSchema | None = OPTIONAL_PROMOTE_BODY,
    db: Session = DB_SESSION,
) -> LeadPromoteResponseSchema:
    overrides = (
        request.model_dump(exclude_unset=True) if request is not None else None
    )
    service = LeadPromotionService(db)
    try:
        result = service.promote(lead_id, overrides=overrides, auto_promoted=False)
    except LeadPromotionError as exc:
        db.rollback()
        raise HTTPException(
            status_code=exc.status_code,
            detail=exc.to_detail(),
        ) from exc

    job_detail = compose_current_job_detail(db, result.job)
    if result.lead.id is None:
        raise HTTPException(status_code=500, detail="Promoted lead ID is missing")
    serialized_lead = _load_serialized_lead(db, cast(UUID, result.lead.id))
    return LeadPromoteResponseSchema(
        lead=serialized_lead,
        job=job_detail,
        operator_authored_fields=list(result.evidence.operator_authored_fields or []),
        already_promoted=result.already_promoted,
    )


@router.post("/{lead_id}/dismiss", response_model=LeadDismissResponseSchema)
def dismiss_lead(
    lead_id: UUID,
    request: LeadDismissRequestSchema | None = OPTIONAL_DISMISS_BODY,
    db: Session = DB_SESSION,
) -> LeadDismissResponseSchema:
    service = LeadPromotionService(db)
    try:
        lead = service.dismiss(
            lead_id,
            reason=request.reason if request is not None else None,
        )
    except LeadPromotionError as exc:
        db.rollback()
        raise HTTPException(
            status_code=exc.status_code,
            detail=exc.to_detail(),
        ) from exc

    if lead.id is None:
        raise HTTPException(status_code=500, detail="Dismissed lead ID is missing")
    return LeadDismissResponseSchema(lead=_load_serialized_lead(db, cast(UUID, lead.id)))


__all__ = ["router"]
