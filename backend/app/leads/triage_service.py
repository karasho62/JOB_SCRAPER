"""3-stage Prefect + PydanticAI triage pipeline for LinkedIn Hiring Posts (Stage 5 Surface B)."""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable, Sequence
from itertools import batched
from typing import Any, cast
from uuid import UUID

from prefect import flow, task
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.ai.gateway import (
    LLMCapabilityError,
    LLMUpstreamError,
    run_structured_output,
    safe_llm_error_message,
)
from app.database import SessionLocal
from app.leads.discovery import (
    DiscoveredSocialPost,
    build_post_discovery_provider,
)
from app.leads.promotion_service import LeadPromotionError, LeadPromotionService
from app.models.canonical_employer import CanonicalEmployer
from app.models.company import Company
from app.models.social_hiring import SocialHiringLead, SocialHiringPost
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from app.services.canonical_employer_service import normalize_employer_name
from app.utils.async_work import run_sync_step
from app.utils.time import utc_now

logger = logging.getLogger(__name__)

AUTO_PROMOTE_CONFIDENCE_THRESHOLD = 0.90

_OPEN_TO_WORK_RE = re.compile(
    r"(?:"
    r"#\s*open[_\s-]*to[_\s-]*work\b"
    r"|\bopen\s+to\s+work\b"
    r"|\blooking\s+for\s+(?:my\s+next\s+|new\s+)?(?:role|job|opportunity|opportunities|positions?)\b"
    r"|\bseeking\s+(?:my\s+next\s+|new\s+)?(?:role|job|opportunity|opportunities)\b"
    r"|\bi(?:'m|\s+am)\s+(?:actively\s+)?looking\s+for\s+(?:a\s+)?(?:backend|frontend|fullstack|software|data|devops|engineer|developer|role|job)"
    r")",
    re.IGNORECASE,
)
_EXPLICIT_EMPLOYER_HIRING_RE = re.compile(
    r"\b(?:we(?:'re|\s+are)\s+hiring|my\s+team\s+is\s+hiring|join\s+our\s+team|hiring\s+for\s+our)\b",
    re.IGNORECASE,
)

_OUTBOUND_URL_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "jobsdb",
        re.compile(
            r"https?://(?:[\w-]+\.)?jobsdb\.com/(?:[a-z]{2}(?:/[a-z]{2}|-[a-z]{2})?/)?job/(\d+)[^\s)\"'>]*",
            re.IGNORECASE,
        ),
    ),
    (
        "jobstreet_sg",
        re.compile(
            r"https?://(?:[\w-]+\.)?jobstreet\.com(?:\.sg)?/(?:[a-z]{2}(?:/[a-z]{2}|-[a-z]{2})?/)?job/(\d+)[^\s)\"'>]*",
            re.IGNORECASE,
        ),
    ),
    (
        "linkedin",
        re.compile(
            r"https?://(?:www\.)?linkedin\.com/jobs/view/(?:[^/?#\s]*-)?(\d+)[^\s)\"'>]*",
            re.IGNORECASE,
        ),
    ),
)


class HiringPostIntentOutput(BaseModel):
    """Stage (a): Fast PydanticAI intent classifier result."""

    is_hiring_post: bool = Field(
        description="True only when the post announces at least one open hiring vacancy."
    )
    is_job_seeker: bool = Field(
        default=False,
        description="True when the author is a candidate looking for a job (#OpenToWork).",
    )
    confidence: float = Field(ge=0.0, le=1.0, default=0.5)
    reason: str = Field(default="")


class ExtractedVacancyOutput(BaseModel):
    """One extracted vacancy from a Social Hiring Post."""

    title: str = Field(min_length=1, max_length=255)
    company_name: str | None = None
    location: str | None = None
    country_code: str | None = None
    description: str | None = None
    salary_range: str | None = None
    salary_min: int | None = None
    salary_max: int | None = None
    salary_currency: str | None = None
    employment_type_codes: list[str] = Field(default_factory=list)
    experience_min_years: int | None = None
    experience_max_years: int | None = None
    application_cta: str | None = None
    confidence: float = Field(ge=0.0, le=1.0, default=0.5)


class HiringPostVacanciesOutput(BaseModel):
    """Stage (c): Multi-vacancy text + poster-image OCR extraction result."""

    vacancies: list[ExtractedVacancyOutput] = Field(default_factory=list)
    application_cta: str | None = None
    poster_notes: str | None = None


def is_deterministic_job_seeker_post(raw_text: str | None) -> tuple[bool, str | None]:
    """Fast-drop obvious #OpenToWork / candidate posts before invoking an LLM."""
    text = str(raw_text or "").strip()
    if not text:
        return False, None
    if _OPEN_TO_WORK_RE.search(text) and not _EXPLICIT_EMPLOYER_HIRING_RE.search(text):
        return True, "deterministic_open_to_work"
    return False, None


def extract_outbound_job_urls(text: str | None) -> list[dict[str, str]]:
    """Detect structured job board URLs (JobsDB, JobStreet SG, LinkedIn Jobs)."""
    raw = str(text or "")
    if not raw:
        return []
    found: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for source_site, pattern in _OUTBOUND_URL_PATTERNS:
        for match in pattern.finditer(raw):
            source_job_id = match.group(1)
            key = (source_site, source_job_id)
            if key in seen:
                continue
            seen.add(key)
            cleaned_url = match.group(0).rstrip(".,;:!?)]")
            found.append(
                {
                    "source_site": source_site,
                    "source_job_id": source_job_id,
                    "url": cleaned_url,
                }
            )
    return found


def _build_intent_prompt(post: SocialHiringPost) -> str:
    schema_json = json.dumps(
        HiringPostIntentOutput.model_json_schema(),
        ensure_ascii=False,
    )
    return (
        "Classify whether the following LinkedIn social post announces one or more "
        "actual open job vacancies from a hiring manager, company, or recruiter.\n"
        "Reject #OpenToWork job seekers, career advice, celebration posts, and general chatter.\n\n"
        f"Author: {post.author_name or 'Unknown'}\n"
        f"Author Headline: {post.author_headline or ''}\n"
        f"Post URL: {post.post_url}\n"
        f"Attached Image URLs: {post.image_urls or []}\n"
        f"Post Text:\n{post.raw_text}\n\n"
        "Respond with ONLY a valid JSON object matching this schema "
        "(no markdown code fences or extra commentary):\n"
        f"{schema_json}"
    )


def _build_extraction_prompt(
    post: SocialHiringPost,
    *,
    ocr_text: str | None = None,
) -> str:
    schema_json = json.dumps(
        HiringPostVacanciesOutput.model_json_schema(),
        ensure_ascii=False,
    )
    parts = [
        "Extract every distinct open job vacancy announced in this LinkedIn hiring post.",
        "Return 0..N vacancies. Preserve the exact application call-to-action (DM, email, WhatsApp, referral).",
        "Infer country_code ('HK' or 'SG') when Hong Kong or Singapore is mentioned.",
        "Do NOT invent salary numbers or experience years not evidenced in the post or poster image.",
        "",
        f"Author Name: {post.author_name or ''}",
        f"Author Headline: {post.author_headline or ''}",
        f"Author Profile URL: {post.author_profile_url or ''}",
        f"Post URL: {post.post_url}",
        f"Post Text:\n{post.raw_text}",
    ]
    if post.image_urls:
        parts.append("\nAttached Poster / JD Image URLs (inspect for roles/details):")
        for idx, url in enumerate(post.image_urls, start=1):
            parts.append(f"  {idx}. {url}")
    if ocr_text and ocr_text.strip():
        parts.append(f"\nPoster Image OCR Text:\n{ocr_text.strip()}")
    parts.append(
        "\nRespond with ONLY a valid JSON object matching this schema "
        "(no markdown code fences or extra commentary):\n"
        f"{schema_json}"
    )
    return "\n".join(parts)


class SocialHiringTriageService:
    """Ingest discovered social posts and execute the 3-stage triage pipeline."""

    def __init__(
        self,
        db: Session,
        *,
        intent_client: Any = None,
        extraction_client: Any = None,
        outbound_router: Callable[[list[dict[str, str]], Session], Any] | None = None,
        image_ocr_fn: Callable[[list[str]], Any] | None = None,
    ) -> None:
        self.db = db
        self.intent_client = intent_client
        self.extraction_client = extraction_client
        self.outbound_router = outbound_router
        self.image_ocr_fn = image_ocr_fn

    def ingest_discovered_posts(
        self,
        posts: Sequence[DiscoveredSocialPost],
    ) -> list[SocialHiringPost]:
        """Persist newly discovered posts deduplicated by unique ``activity_urn``."""
        unique: dict[str, DiscoveredSocialPost] = {}
        for post in posts:
            if post.activity_urn:
                unique.setdefault(post.activity_urn, post)
        if not unique:
            return []

        # Discovery, manual import and watchlist capture can overlap. The unique
        # constraint decides which transaction owns triage for each new post.
        insert = pg_insert if self.db.get_bind().dialect.name == "postgresql" else sqlite_insert
        now = utc_now()
        created: dict[str, SocialHiringPost] = {}
        try:
            for batch in batched(sorted(unique), 100):
                rows = [
                    {
                        "activity_urn": item.activity_urn, "provider": item.provider,
                        "post_url": item.post_url, "author_name": item.author_name,
                        "author_headline": item.author_headline,
                        "author_profile_url": item.author_profile_url,
                        "raw_text": item.raw_text or "", "image_urls": list(item.image_urls or []),
                        "outbound_job_urls": extract_outbound_job_urls(item.raw_text),
                        "raw_payload": dict(item.raw_payload or {}), "triage_status": "pending",
                        "published_at": item.published_at, "discovered_at": now, "updated_at": now,
                    }
                    for item in (unique[urn] for urn in batch)
                ]
                stmt = (
                    insert(SocialHiringPost).values(rows)
                    .on_conflict_do_nothing(index_elements=[SocialHiringPost.activity_urn])
                    .returning(SocialHiringPost)
                )
                for row in self.db.scalars(stmt):
                    if row.activity_urn is None:
                        continue
                    created[row.activity_urn] = row
                    # Callers need the IDs after commit. Avoid an expired-object
                    # SELECT per post and a transaction held during remote I/O.
                    self.db.expunge(row)
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise
        return [created[urn] for urn in unique if urn in created]

    def _match_employer(
        self,
        company_name: str | None,
    ) -> tuple[Company | None, CanonicalEmployer | None]:
        cleaned = (company_name or "").strip()
        if not cleaned:
            return None, None
        normalized_key = normalize_employer_name(cleaned)
        canonical: CanonicalEmployer | None = None
        if normalized_key:
            canonical = (
                self.db.query(CanonicalEmployer)
                .filter(CanonicalEmployer.normalized_key == normalized_key)
                .one_or_none()
            )
        company: Company | None = None
        if canonical is not None:
            company = (
                self.db.query(Company)
                .filter(
                    Company.canonical_employer_id == canonical.id,
                    Company.is_deleted.is_(False),
                )
                .first()
            )
        if company is None:
            company = (
                self.db.query(Company)
                .filter(
                    func.lower(Company.name) == cleaned.lower(),
                    Company.is_deleted.is_(False),
                )
                .first()
            )
            if company is not None and canonical is None and company.canonical_employer_id:
                canonical = self.db.get(CanonicalEmployer, company.canonical_employer_id)
        return company, canonical

    def _should_auto_promote(self, lead: SocialHiringLead) -> bool:
        if not AIRuntimeSettingsService(
            self.db
        ).is_auto_promote_high_confidence_leads_enabled():
            return False
        if float(lead.confidence or 0.0) < AUTO_PROMOTE_CONFIDENCE_THRESHOLD:
            return False
        if lead.matched_canonical_employer_id is None:
            return False
        employer = self.db.get(CanonicalEmployer, lead.matched_canonical_employer_id)
        if employer is None:
            return False
        # Strictly direct employers ONLY — NEVER recruitment agencies or unknown employers!
        return str(employer.employer_kind or "").strip().lower() == "direct"

    def _post_snapshot(self, post_id: UUID) -> SocialHiringPost | None:
        # Model requests may take minutes. Return a detached read snapshot so
        # their latency does not pin a database connection or row lock.
        with Session(bind=self.db.get_bind()) as reader:
            return reader.get(SocialHiringPost, post_id)

    def _save_outcome(self, snapshot: SocialHiringPost) -> None:
        post = self.db.get(SocialHiringPost, snapshot.id, populate_existing=True, with_for_update=True)
        if post is None or post.triage_status == "extracted":
            self.db.rollback()
            return
        post.triage_status = snapshot.triage_status
        post.intent_reason = snapshot.intent_reason
        post.outbound_job_urls = snapshot.outbound_job_urls
        post.raw_payload = snapshot.raw_payload
        post.updated_at = utc_now()
        self.db.commit()

    async def triage_post(
        self,
        post_id: UUID,
        *,
        override_vision_image_urls: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Run stages (a) intent gate, (b) outbound URL router, (c) multi-role extraction,
        and (d) opt-in high-confidence direct-employer auto-promotion on one post.
        """
        post = await run_sync_step(self._post_snapshot, post_id)
        if post is None:
            return {"post_id": str(post_id), "status": "not_found", "leads_created": 0}

        # Stage (a1): deterministic #OpenToWork / candidate fast drop
        is_seeker, seeker_reason = is_deterministic_job_seeker_post(post.raw_text)
        if is_seeker:
            post.triage_status = "dismissed_non_hiring"
            post.intent_reason = seeker_reason
            await run_sync_step(self._save_outcome, post)
            return {
                "post_id": str(post.id),
                "triage_status": post.triage_status,
                "reason": post.intent_reason,
                "leads_created": 0,
                "auto_promoted_count": 0,
            }

        # Stage (a2): PydanticAI fast intent gate
        try:
            intent = await run_structured_output(
                HiringPostIntentOutput,
                _build_intent_prompt(post),
                client=self.intent_client,
                system_prompt=(
                    "You are a strict binary classifier for LinkedIn hiring posts. "
                    "Return valid JSON matching HiringPostIntentOutput."
                ),
                max_retries=1,
            )
        except Exception as exc:
            post.triage_status = "failed"
            post.intent_reason = f"intent_gate_error:{type(exc).__name__}"
            await run_sync_step(self._save_outcome, post)
            raise

        if not intent.is_hiring_post or intent.is_job_seeker:
            post.triage_status = "dismissed_non_hiring"
            post.intent_reason = (
                intent.reason.strip()
                if intent.reason and intent.reason.strip()
                else ("job_seeker_post" if intent.is_job_seeker else "non_hiring_post")
            )
            await run_sync_step(self._save_outcome, post)
            return {
                "post_id": str(post.id),
                "triage_status": post.triage_status,
                "reason": post.intent_reason,
                "leads_created": 0,
                "auto_promoted_count": 0,
            }

        # Stage (b): Outbound job URL detector & router
        outbound_urls = extract_outbound_job_urls(post.raw_text)
        post.outbound_job_urls = outbound_urls
        if outbound_urls and self.outbound_router is not None:
            routed_meta = await run_sync_step(self.outbound_router, outbound_urls, self.db)
            if hasattr(routed_meta, "__await__"):
                routed_meta = await routed_meta
            payload = dict(post.raw_payload or {})
            payload["routed_outbound_urls"] = outbound_urls
            if routed_meta is not None:
                payload["outbound_router_result"] = routed_meta
            post.raw_payload = payload
            post.triage_status = "routed_outbound"
            post.intent_reason = intent.reason or "outbound_job_urls_routed"
            await run_sync_step(self._save_outcome, post)
            return {
                "post_id": str(post.id),
                "triage_status": post.triage_status,
                "outbound_job_urls": outbound_urls,
                "leads_created": 0,
                "auto_promoted_count": 0,
            }

        # Stage (c): Multi-vacancy text + vision / poster-image OCR extractor
        ocr_text: str | None = None
        vision_image_urls: list[str] | None = None
        effective_override_images = [
            str(u).strip()
            for u in (override_vision_image_urls or ())
            if isinstance(u, str) and str(u).strip()
        ]
        if effective_override_images:
            vision_image_urls = effective_override_images
        elif post.image_urls:
            if self.image_ocr_fn is not None:
                maybe_ocr = await run_sync_step(self.image_ocr_fn, list(post.image_urls))
                if hasattr(maybe_ocr, "__await__"):
                    maybe_ocr = await maybe_ocr
                if isinstance(maybe_ocr, str) and maybe_ocr.strip():
                    ocr_text = maybe_ocr.strip()
            else:
                vision_image_urls = list(post.image_urls)

        extraction_prompt = _build_extraction_prompt(post, ocr_text=ocr_text)
        extraction_system_prompt = (
            "You extract structured job vacancies and hiring contact evidence "
            "from LinkedIn hiring posts and attached JD poster images."
        )
        extraction_client = self.extraction_client or self.intent_client
        try:
            if vision_image_urls:
                try:
                    extraction = await run_structured_output(
                        HiringPostVacanciesOutput,
                        extraction_prompt,
                        client=extraction_client,
                        system_prompt=extraction_system_prompt,
                        max_retries=2,
                        image_urls=vision_image_urls,
                    )
                except (LLMCapabilityError, LLMUpstreamError, ValueError, TypeError) as vision_exc:
                    logger.warning(
                        "Vision extraction degraded to text-only for post %s (%s)",
                        post.id,
                        type(vision_exc).__name__,
                    )
                    extraction = await run_structured_output(
                        HiringPostVacanciesOutput,
                        extraction_prompt,
                        client=extraction_client,
                        system_prompt=extraction_system_prompt,
                        max_retries=2,
                    )
            else:
                extraction = await run_structured_output(
                    HiringPostVacanciesOutput,
                    extraction_prompt,
                    client=extraction_client,
                    system_prompt=extraction_system_prompt,
                    max_retries=2,
                )
        except Exception as exc:
            post.triage_status = "failed"
            post.intent_reason = f"extraction_error:{type(exc).__name__}"
            await run_sync_step(self._save_outcome, post)
            raise

        return cast(
            dict[str, Any],
            await run_sync_step(
                self._persist_vacancies, post_id, extraction, intent, outbound_urls,
            ),
        )

    def _persist_vacancies(
        self, post_id: UUID, extraction: HiringPostVacanciesOutput, intent: HiringPostIntentOutput,
        outbound_urls: list[dict[str, str]],
    ) -> dict[str, Any]:
        post = self.db.get(SocialHiringPost, post_id, populate_existing=True, with_for_update=True)
        if post is None:
            self.db.rollback()
            return {"post_id": str(post_id), "status": "not_found", "leads_created": 0}
        if post.triage_status == "extracted":
            self.db.rollback()
            return {
                "post_id": str(post_id),
                "triage_status": "extracted",
                "status": "already_extracted",
                "leads_created": 0,
                "auto_promoted_count": 0,
            }
        post.outbound_job_urls = outbound_urls
        created_leads: list[SocialHiringLead] = []
        existing_indices = set(
            self.db.scalars(
                select(SocialHiringLead.role_index).where(
                    SocialHiringLead.post_id == post.id
                )
            ).all()
        )
        now = utc_now()
        employer_matches: dict[str, tuple[Company | None, CanonicalEmployer | None]] = {}
        for role_index, vacancy in enumerate(extraction.vacancies):
            if role_index in existing_indices:
                continue
            key = (vacancy.company_name or "").strip().casefold()
            if key not in employer_matches:
                employer_matches[key] = self._match_employer(vacancy.company_name)
            matched_company, matched_canonical = employer_matches[key]
            application_cta = (
                (vacancy.application_cta or "").strip()
                or (extraction.application_cta or "").strip()
                or None
            )
            country_code = (
                vacancy.country_code.strip().upper()
                if isinstance(vacancy.country_code, str)
                and len(vacancy.country_code.strip()) == 2
                else None
            )
            lead = SocialHiringLead(
                post_id=post.id,
                role_index=role_index,
                status="pending_review",
                # Column(Float) leaves SQLAlchemy's _N TypeVar unbound until mapped.
                confidence=cast(Any, float(vacancy.confidence)),
                title=vacancy.title.strip(),
                company_name=(
                    vacancy.company_name.strip() if vacancy.company_name else None
                ),
                matched_company_id=matched_company.id if matched_company else None,
                matched_canonical_employer_id=(
                    matched_canonical.id if matched_canonical else None
                ),
                location=vacancy.location.strip() if vacancy.location else None,
                country_code=country_code,
                description=(
                    (vacancy.description or "").strip() or (post.raw_text or "").strip()
                ),
                salary_range=(
                    vacancy.salary_range.strip() if vacancy.salary_range else None
                ),
                salary_min=vacancy.salary_min,
                salary_max=vacancy.salary_max,
                salary_currency=(
                    vacancy.salary_currency.strip().upper()
                    if vacancy.salary_currency
                    else None
                ),
                employment_type_codes=[
                    str(c).strip().lower()
                    for c in (vacancy.employment_type_codes or [])
                    if str(c).strip()
                ],
                experience_min_years=vacancy.experience_min_years,
                experience_max_years=vacancy.experience_max_years,
                application_cta=application_cta,
                extracted_payload={
                    "vacancy": vacancy.model_dump(mode="json"),
                    "hiring_contact_evidence": {
                        "author_name": post.author_name,
                        "author_headline": post.author_headline,
                        "author_profile_url": post.author_profile_url,
                        "post_url": post.post_url,
                        "application_cta": application_cta,
                    },
                    "image_urls": list(post.image_urls or []),
                    "poster_notes": extraction.poster_notes,
                },
                operator_edited_fields=[],
                auto_promoted=False,
                created_at=now,
                updated_at=now,
            )
            self.db.add(lead)
            created_leads.append(lead)

        post.triage_status = "extracted"
        post.intent_reason = intent.reason or "extracted"
        post.updated_at = utc_now()
        self.db.flush()
        created_ids = [str(lead.id) for lead in created_leads]
        eligible_ids = [
            lead.id
            for lead in created_leads
            if isinstance(lead.id, UUID) and self._should_auto_promote(lead)
        ]
        self.db.commit()

        # Stage (d): Opt-in auto-promotion gate (>= 0.90 AND matched direct employer ONLY)
        auto_promoted_job_ids: list[str] = []
        promotion_service = LeadPromotionService(self.db)
        for lead_id in eligible_ids:
            try:
                result = promotion_service.promote(
                    lead_id,
                    overrides=None,
                    auto_promoted=True,
                )
            except (LeadPromotionError, SQLAlchemyError) as exc:
                self.db.rollback()
                logger.warning(
                    "Auto-promotion failed for lead %s (%s); leaving in pending_review",
                    lead_id,
                    getattr(exc, "code", type(exc).__name__),
                )
                continue
            auto_promoted_job_ids.append(str(result.job.id))

        return {
            "post_id": str(post_id),
            "triage_status": "extracted",
            "leads_created": len(created_ids),
            "lead_ids": created_ids,
            "auto_promoted_count": len(auto_promoted_job_ids),
            "auto_promoted_job_ids": auto_promoted_job_ids,
        }


@task(name="discover-linkedin-hiring-posts-task", retries=1, retry_delay_seconds=30)
async def discover_linkedin_hiring_posts_task(
    queries: Sequence[str],
    *,
    provider: Any = None,
    provider_name: str | None = None,
    limit_per_query: int = 20,
    date_posted: str | None = None,
    session_factory: Any = None,
) -> list[str]:
    """Discover LinkedIn hiring posts and persist deduplicated rows."""
    if provider is not None:
        resolved_provider = provider
    else:
        provider_kwargs: dict[str, Any] = {}
        if date_posted and str(provider_name or "").strip().lower() in {
            "",
            "serper",
            "brave",
            "linkedin_cdp",
        }:
            provider_kwargs["date_posted"] = date_posted
        resolved_provider = build_post_discovery_provider(
            provider_name,
            **provider_kwargs,
        )
    discovered = await resolved_provider.discover(
        queries,
        limit_per_query=limit_per_query,
    )
    def persist() -> list[str]:
        with (session_factory or SessionLocal)() as db:
            posts = SocialHiringTriageService(db).ingest_discovered_posts(discovered)
            return [str(post.id) for post in posts]

    return cast(list[str], await run_sync_step(persist))


@task(name="triage-social-hiring-post-task", retries=1, retry_delay_seconds=15)
async def triage_social_hiring_post_task(
    post_id: str,
    *,
    session_factory: Any = None,
    intent_client: Any = None,
    extraction_client: Any = None,
    outbound_router: Callable[[list[dict[str, str]], Session], Any] | None = None,
    image_ocr_fn: Callable[[list[str]], Any] | None = None,
) -> dict[str, Any]:
    """Run the 3-stage PydanticAI triage pipeline on one persisted SocialHiringPost."""
    db = (session_factory or SessionLocal)()
    try:
        service = SocialHiringTriageService(
            db,
            intent_client=intent_client,
            extraction_client=extraction_client,
            outbound_router=outbound_router,
            image_ocr_fn=image_ocr_fn,
        )
        return await service.triage_post(UUID(str(post_id)))
    finally:
        await run_sync_step(db.close)


@flow(name="linkedin-hiring-posts-triage-flow", log_prints=True)
async def linkedin_hiring_posts_triage_flow(
    queries: Sequence[str] = (),
    *,
    provider: Any = None,
    provider_name: str | None = None,
    limit_per_query: int = 20,
    date_posted: str | None = None,
    post_ids: Sequence[str] | None = None,
    include_pending: bool = True,
    retry_failed: bool = False,
    session_factory: Any = None,
    intent_client: Any = None,
    extraction_client: Any = None,
    outbound_router: Callable[[list[dict[str, str]], Session], Any] | None = None,
    image_ocr_fn: Callable[[list[str]], Any] | None = None,
) -> dict[str, Any]:
    """End-to-end Prefect 3 flow: discovery -> deduplication -> 3-stage triage."""
    target_post_ids: list[str] = list(post_ids or [])
    if queries:
        discover_fn = getattr(
            discover_linkedin_hiring_posts_task,
            "fn",
            discover_linkedin_hiring_posts_task,
        )
        discovered_ids = await discover_fn(
            queries,
            provider=provider,
            provider_name=provider_name,
            limit_per_query=limit_per_query,
            date_posted=date_posted,
            session_factory=session_factory,
        )
        target_post_ids.extend(discovered_ids)

    queued_statuses: list[str] = []
    if include_pending:
        queued_statuses.append("pending")
    if retry_failed:
        queued_statuses.append("failed")
    if queued_statuses:
        def pending_ids():
            with (session_factory or SessionLocal)() as db:
                return [str(pid) for pid in db.scalars(
                    select(SocialHiringPost.id)
                    .where(SocialHiringPost.triage_status.in_(queued_statuses))
                    .order_by(SocialHiringPost.discovered_at.asc(), SocialHiringPost.id.asc())
                )]

        target_post_ids.extend(await run_sync_step(pending_ids))

    triage_fn = getattr(
        triage_social_hiring_post_task,
        "fn",
        triage_social_hiring_post_task,
    )
    results: list[dict[str, Any]] = []
    for pid in dict.fromkeys(target_post_ids):
        try:
            outcome = await triage_fn(
                pid,
                session_factory=session_factory,
                intent_client=intent_client,
                extraction_client=extraction_client,
                outbound_router=outbound_router,
                image_ocr_fn=image_ocr_fn,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Triage failed for SocialHiringPost %s: %s",
                pid,
                type(exc).__name__,
            )
            outcome = {
                "post_id": str(pid),
                "triage_status": "failed",
                "error": safe_llm_error_message(exc),
                "leads_created": 0,
                "auto_promoted_count": 0,
            }
        results.append(outcome)

    return {
        "posts_processed": len(results),
        "leads_created": sum(int(r.get("leads_created") or 0) for r in results),
        "auto_promoted_count": sum(
            int(r.get("auto_promoted_count") or 0) for r in results
        ),
        "results": results,
    }


@flow(name="linkedin-social-capture-flow", log_prints=True)
async def linkedin_social_capture_flow(
    run_id: str | None = None,
    *,
    trigger_source: str = "manual",
    session_factory: Any = None,
    provider_instance: Any = None,
    intent_client: Any = None,
    extraction_client: Any = None,
    outbound_router: Callable[[list[dict[str, str]], Session], Any] | None = None,
    image_ocr_fn: Callable[[list[str]], Any] | None = None,
) -> dict[str, Any]:
    """Prefect 3 crawler-pool flow for isolated CDP LinkedIn Social capture & triage."""
    from app.leads.capture_service import SocialCaptureError, SocialCaptureService

    db = (session_factory or SessionLocal)()
    try:
        service = SocialCaptureService(db)
        if run_id:
            target_run_id = UUID(str(run_id))
        else:
            config = await run_sync_step(service.get_or_create_config)
            if trigger_source == "scheduled" and not config.schedule_enabled:
                return {"status": "skipped_schedule_disabled"}
            try:
                run = await run_sync_step(service.create_capture_run, trigger_source=trigger_source)
            except SocialCaptureError as exc:
                logger.info(
                    "Scheduled/automatic social capture skipped (%s): %s",
                    exc.code,
                    exc.message,
                )
                return {
                    "status": "skipped",
                    "stop_reason": exc.code.lower(),
                    "error": exc.message,
                }
            target_run_id = run.id

        return await service.execute_capture_run(
            target_run_id,
            provider_instance=provider_instance,
            intent_client=intent_client,
            extraction_client=extraction_client,
            outbound_router=outbound_router,
            image_ocr_fn=image_ocr_fn,
        )
    finally:
        await run_sync_step(db.close)


__all__ = [
    "AUTO_PROMOTE_CONFIDENCE_THRESHOLD",
    "ExtractedVacancyOutput",
    "HiringPostIntentOutput",
    "HiringPostVacanciesOutput",
    "SocialHiringTriageService",
    "discover_linkedin_hiring_posts_task",
    "extract_outbound_job_urls",
    "is_deterministic_job_seeker_post",
    "linkedin_hiring_posts_triage_flow",
    "linkedin_social_capture_flow",
    "triage_social_hiring_post_task",
]
