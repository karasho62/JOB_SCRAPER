"""Pure canonical job ingestion service for Prefect tasks and scripts."""

from __future__ import annotations

import hashlib
import logging
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, overload

from sqlalchemy.orm import Session, object_session

from app.utils.run_metrics import timed
from app.job_intelligence.source_attributes.recapture import ConfirmedOrder
from app.database import SessionLocal
from app.job_intelligence.source_attributes import (
    SourceJobAttributeEvidence,
    SourceJobAttributes,
)
from app.models.company import Company
from app.models.job import Job
from app.repositories.company_repository import CompanyRepository
from app.repositories.crawl_job_listing_repository import (
    CrawlJobListingRepository,
    ListingIdentityMismatch,
)
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.repositories.job_repository import JobRepository
from app.scraper.log_events import build_scrape_log_event
from app.search.meilisearch_service import (
    schedule_post_commit_job_sync,
    suppress_post_commit_meilisearch_sync,
)
from app.services.source_classification_registry import (
    ObservedSourceClassification,
    SourceClassificationRegistry,
)
from app.sources.registry import get_source_spec
from app.utils.data_mapper import parse_english_listing_day, parse_listing_date, parse_salary_range
from app.utils.salary_currency import (
    resolve_default_country_code,
    resolve_effective_salary_and_monthly,
)
from app.utils.source_identity import (
    build_compat_company_id,
    build_compat_job_id,
    derive_source_company_id_from_raw_data,
    normalize_source_site,
    strip_source_prefix,
)

logger = logging.getLogger(__name__)


@overload
def _strip_nul_bytes(value: str) -> str: ...


@overload
def _strip_nul_bytes(value: Any) -> Any: ...


def _strip_nul_bytes(value: Any) -> Any:
    """Recursively remove NUL bytes that PostgreSQL rejects in Text/JSON columns."""
    if isinstance(value, str):
        return value.replace("\x00", "") if "\x00" in value else value
    if isinstance(value, dict):
        return {
            _strip_nul_bytes(key): _strip_nul_bytes(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_strip_nul_bytes(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_strip_nul_bytes(item) for item in value)
    return value


def _truncate_column_text(value: Any, max_length: int) -> str | None:
    if value is None:
        return None
    cleaned = _strip_nul_bytes(str(value)).strip()
    if not cleaned:
        return None
    if len(cleaned) > max_length:
        return cleaned[:max_length].rstrip()
    return cleaned


@dataclass(frozen=True)
class IngestActionResult:
    action: str
    job_id: str
    company_id: str
    crawl_job_id: str | None
    listing_id: str | None
    source_site: str
    source_job_id: str


class InvalidIngestPayloadError(ValueError):
    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason


def _build_ingest_result_log_message(result: IngestActionResult) -> str:
    return build_scrape_log_event(
        "SCRAPE_INGEST_RESULT",
        source=result.source_site,
        crawl_job_id=result.crawl_job_id,
        listing_id=result.listing_id,
        source_job_id=result.source_job_id,
        action=result.action,
        job_id=result.job_id,
        company_id=result.company_id,
    )


class JobIngestService:
    """Upsert canonical crawled jobs, companies, source attributes, and search sync."""

    def __init__(
        self,
        *,
        crawl_job_listing_repository: CrawlJobListingRepository | None = None,
        company_repository: CompanyRepository | None = None,
        crawl_job_repository: CrawlJobRepository | None = None,
        job_repository: JobRepository | None = None,
        session_factory: Any | None = None,
    ) -> None:
        self.crawl_job_listing_repository = (
            crawl_job_listing_repository or CrawlJobListingRepository()
        )
        self.company_repository = company_repository or CompanyRepository()
        self.crawl_job_repository = crawl_job_repository or CrawlJobRepository()
        self.job_repository = job_repository or JobRepository()
        self.session_factory = session_factory or SessionLocal

    @timed("publish")
    def ingest_canonical_job(
        self,
        db: Session,
        canonical_job: dict[str, Any],
        *,
        crawl_job_id: str | uuid.UUID | None = None,
        listing_id: str | uuid.UUID | None = None,
        complete_listing_ids: Sequence[str | uuid.UUID] = (),
        attempt_started_at: datetime | None = None,
        detail_payload: dict[str, Any] | None = None,
        skip_existing: bool | None = None,
        sync_meilisearch: bool = True,
        auto_commit: bool = False,
        emitted_by: str = "prefect-ingest-task",
        prepared_company: Company | None = None,
    ) -> IngestActionResult:
        """Persist one canonical crawled job, company, and source-attribute projection."""
        normalized_crawl_job_id = str(crawl_job_id) if crawl_job_id else None
        normalized_listing_id = str(listing_id) if listing_id else None
        self._validate_canonical_job(canonical_job)
        source_site = normalize_source_site(canonical_job["source_site"])
        source_job_id = str(canonical_job["source_job_id"]).strip()
        effective_skip_existing = (
            bool(skip_existing)
            if skip_existing is not None
            else self._resolve_skip_existing(db, crawl_job_id=normalized_crawl_job_id, source_site=source_site)
        )

        company_data = self._build_company_data(canonical_job)
        if prepared_company is None:
            company, _company_action = self.company_repository.upsert_company(
                db, company_data, auto_commit=False,
            )
        else:
            # A caller may already have locked and classified this company in
            # the same transaction. Never reuse a detached or unrelated row.
            company = prepared_company
            if (
                object_session(company) is not db
                or company.id is None
                or company.is_deleted
                or company.source_site != source_site
                or company.source_company_id != company_data["source_company_id"]
            ):
                raise InvalidIngestPayloadError(
                    "company_identity_mismatch",
                    "Prepared company does not match the source job",
                )

        job_data = self._build_job_data(canonical_job, company.id)
        owned_detail = bool(
            prepared_company is not None and normalized_crawl_job_id
            and normalized_listing_id and complete_listing_ids
        )
        board_detail = owned_detail and source_site in {"glassdoor_hk", "recruit_hk", "jump_mingpao"}
        if board_detail:
            from app.sources.connectors.base import html_to_text

            body = html_to_text(job_data.get("description"))
            if not body or body.casefold() in {"null", "none", "nan", "n/a", "undefined"}:
                raise InvalidIngestPayloadError("incomplete_job_detail", "A confirmed job description is required")
        # Ingestion owns the Job notification after projecting every attribute.
        # Do not also enqueue the intermediate description (or break bulk opt-out).
        with suppress_post_commit_meilisearch_sync(db):
            job, job_action = self.job_repository.upsert_source_job(
                db,
                job_data,
                skip_existing=effective_skip_existing,
                auto_commit=False,
            )
        # The reviewed generic detail plan skips existing Jobs. A historical
        # record without a body was never complete. Permit filling this one
        # gap only in the owned listing transaction, never a general upsert.
        if (
            board_detail and effective_skip_existing and job_action == "skipped"
            and prepared_company is not None and not str(job.description or "").strip()
        ):
            self._complete_board_description(job, prepared_company, job_data)
            db.flush()
            job_action = "updated"

        if (
            job_action == "skipped" and effective_skip_existing
            and source_site in {"ambition_hk", "robert_walters", "jump_mingpao"}
            and owned_detail and prepared_company is not None
            and self._fill_missing_calendar_day(job, prepared_company, job_data)
        ):
            db.flush()
            job_action = "updated"

        if job_action == "created":
            projected_fields = (
                "country_code",
                "salary_period",
                "effective_salary_currency",
                "currency_inferred",
                "normalized_monthly_salary_min",
                "normalized_monthly_salary_max",
            )
            applied_projection = False
            for field_name in projected_fields:
                if hasattr(job, field_name) and field_name in job_data:
                    current_val = getattr(job, field_name)
                    target_val = job_data[field_name]
                    if current_val != target_val:
                        setattr(job, field_name, target_val)
                        applied_projection = True
            if applied_projection:
                db.flush()

        # The staged listing retains its own exact link. For a proven repeat,
        # compare the current attributes with the preceding observation's link.
        if (
            owned_detail and source_site == "jobs_gov_hk" and job_action == "skipped"
            and effective_skip_existing and not job.is_deleted and isinstance(job.raw_data, dict)
            and job.source_job_id == job_data["source_job_id"] and job.company_id == company.id
            and job.source_job_id == job.raw_data.get("source_job_id")
            and company.source_company_id == job.raw_data.get("source_company_id")
            and company.name == job.raw_data.get("company_name")
            and job.title == job_data["title"] == job.raw_data.get("title")
            and job.description == job_data["description"] == job.raw_data.get("description")
        ):
            self.project_source_attributes(
                db, job, canonical_job,
                confirmed_order=ConfirmedOrder.compare(job.raw_data, job_data["raw_data"]),
            )
        else:
            self.project_source_attributes(db, job, canonical_job)
        owner = None
        if normalized_crawl_job_id is not None:
            metrics_delta = {
                "ingest_items_seen": 1,
                "ingest_items_settled": 1,
            }
            metrics_key = {
                "created": "ingest_jobs_created",
                "updated": "ingest_jobs_updated",
                "skipped": "ingest_jobs_skipped",
            }[job_action]
            metrics_delta[metrics_key] = 1
            owner = self.crawl_job_repository.increment_metrics(
                db,
                crawl_job_id=uuid.UUID(normalized_crawl_job_id),
                metrics_delta=metrics_delta,
                settled_item={
                    "source_site": source_site,
                    "source_job_id": source_job_id,
                    "job_id": str(job.id),
                    "action": job_action,
                },
                emitted_by=emitted_by,
                auto_commit=False,
            )
            if owner.source_site != source_site:
                raise InvalidIngestPayloadError(
                    "crawl_source_mismatch", "Ingest source differs from the current crawl job",
                )

        # increment_metrics already holds the job lock. Cancellation and the
        # worker now acquire the same locks in the same order. Publish the
        # primary and its frozen siblings in a single guarded update.
        if normalized_listing_id is not None or complete_listing_ids:
            primary = uuid.UUID(normalized_listing_id) if normalized_listing_id else None
            rows = {uuid.UUID(str(key)) for key in complete_listing_ids}
            if not primary or (rows and primary not in rows):
                raise InvalidIngestPayloadError(
                    "listing_identity_mismatch", "The primary listing is missing from the detail group",
                )
            owner_id = uuid.UUID(normalized_crawl_job_id) if normalized_crawl_job_id else None
            updates: dict[str, Any] = {"published_job_id": job.id}
            if rows:
                updates.update(self.crawl_job_listing_repository.detail_completion_fields(
                    owner_id, attempt_started_at,
                ))
                if owner_id is not None:
                    updates["last_detail_crawl_job_id"] = owner_id
                if detail_payload is not None:
                    updates["detail_payload"] = detail_payload
            try:
                self.crawl_job_listing_repository.update_owned_detail_rows(
                    db, listing_ids=rows or {primary}, detail_crawl_job_id=owner_id,
                    updates=updates, identity=(source_site, source_job_id),
                    attempt_started_at=attempt_started_at, locked_job=owner,
                )
            except ListingIdentityMismatch as exc:
                raise InvalidIngestPayloadError("listing_identity_mismatch", str(exc)) from exc

        result = IngestActionResult(
            action=job_action,
            job_id=str(job.id),
            company_id=str(company.id),
            crawl_job_id=normalized_crawl_job_id,
            listing_id=normalized_listing_id,
            source_site=source_site,
            source_job_id=source_job_id,
        )
        if sync_meilisearch and isinstance(job.id, uuid.UUID):
            schedule_post_commit_job_sync(db, job.id)
        if auto_commit:
            db.commit()
            logger.info(_build_ingest_result_log_message(result))
        return result

    def ingest_payload(
        self,
        payload: dict[str, Any],
        *,
        db: Session | None = None,
        sync_meilisearch: bool = True,
        raise_on_invalid: bool = False,
    ) -> IngestActionResult | None:
        """Ingest a crawl item payload (`{job, crawl_job_id, listing_id}` or flat job)."""
        canonical_job, crawl_job_id, listing_id = self._extract_canonical_job_payload(
            payload
        )
        owns_session = db is None
        session = db or self.session_factory()
        try:
            try:
                with session.begin_nested():
                    result = self.ingest_canonical_job(
                        session,
                        canonical_job,
                        crawl_job_id=crawl_job_id,
                        listing_id=listing_id,
                        sync_meilisearch=sync_meilisearch,
                        auto_commit=False,
                    )
            except InvalidIngestPayloadError as exc:
                self._record_ingest_failure(session, payload, exc)
                if owns_session:
                    session.commit()
                if raise_on_invalid:
                    raise
                logger.warning(
                    "ingest rejected invalid payload reason=%s source_site=%s",
                    exc.reason,
                    payload.get("source_site"),
                )
                return None

            if owns_session:
                session.commit()
            logger.info(_build_ingest_result_log_message(result))
            return result
        except Exception:
            if owns_session:
                session.rollback()
            raise
        finally:
            if owns_session:
                session.close()

    @staticmethod
    def _same_source_posting(job: Job, company: Company, incoming: dict[str, Any]) -> bool:
        previous = job.raw_data if isinstance(job.raw_data, dict) else {}
        raw = incoming.get("raw_data")
        raw = raw if isinstance(raw, dict) else {}
        keys = (
            "source_site", "source_job_id", "source_url", "canonical_job_url",
            "title", "source_company_id", "company_name", "posted_date",
        )
        unknown_employers = {
            "unknown", "confidential employer", "confidential", "undisclosed", "n/a", str(job.source_site),
        }
        return (
            all(
                isinstance(raw.get(k), str) and raw[k].strip() and raw[k] == previous.get(k)
                for k in keys
            )
            and raw["source_url"] == raw["canonical_job_url"]
            and raw["company_name"].strip().casefold() not in unknown_employers
            and raw["source_site"] == job.source_site and raw["source_job_id"] == job.source_job_id
            and raw["source_company_id"] == company.source_company_id and job.company_id == company.id
            and job.title == incoming.get("title")
        )

    @staticmethod
    def _fill_missing_calendar_day(job: Job, company: Company, incoming: dict[str, Any]) -> bool:
        """Only recover an original, explicit date from an identical second observation."""
        previous = job.raw_data
        if (
            job.posted_date is not None or job.is_deleted
            or not isinstance(previous, dict)
            or not JobIngestService._same_source_posting(job, company, incoming)
        ):
            return False
        raw = incoming["raw_data"]
        day = parse_english_listing_day(raw["posted_date"])
        if (
            day is None or day != incoming.get("posted_date")
            or raw["title"] != job.title or raw["company_name"] != company.name
            or not str(job.description or "").strip()
            or not (
                job.description == incoming.get("description")
                == raw.get("description") == previous.get("description")
            )
        ):
            return False
        job.posted_date = day
        return True

    @staticmethod
    def _complete_board_description(job: Job, company: Company, incoming: dict[str, Any]) -> None:
        """Fill a confirmed missing body under the Job lock without refreshing other Job facts."""
        previous = job.raw_data if isinstance(job.raw_data, dict) else {}
        raw = incoming.get("raw_data")
        raw = raw if isinstance(raw, dict) else {}
        body = incoming["description"]
        if (
            str(job.description or "").strip()
            or any(
                value is not None and (not isinstance(value, str) or value.strip())
                for value in (previous.get(k) for k in ("description", "description_html", "description_text"))
            )
            or not JobIngestService._same_source_posting(job, company, incoming)
            or not isinstance(raw.get("description"), str) or body.strip() != raw["description"].strip()
        ):
            raise InvalidIngestPayloadError(
                "listing_identity_mismatch", "Cannot verify the identity of the incomplete job",
            )
        job.description = body
        job.raw_data = {**previous, "description": body}

    def project_source_attributes(
        self,
        db: Session,
        job,
        canonical_job: dict[str, Any],
        *,
        confirmed_order: ConfirmedOrder | None = None,
    ):
        source_attribute_payload = _strip_nul_bytes(canonical_job.get("source_attribute_evidence"))
        if source_attribute_payload is None:
            raise InvalidIngestPayloadError(
                "missing_source_attribute_evidence",
                "Canonical collected Job has no Source Job Attribute evidence",
            )
        try:
            source_attribute_evidence = SourceJobAttributeEvidence.from_payload(
                source_attribute_payload
            )
            self._observe_source_classifications(db, job.id, source_attribute_evidence)
            SourceJobAttributes(db).project(
                job.id, source_attribute_evidence, load_view=False, retain_unchanged=True,
                confirmed_order=confirmed_order,
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise InvalidIngestPayloadError(
                "invalid_source_attribute_evidence",
                f"Invalid Source Job Attribute evidence: {exc}",
            ) from exc

    @staticmethod
    def _observe_source_classifications(db: Session, job_id, evidence) -> None:
        registry = SourceClassificationRegistry(db)
        paths = []
        for path in evidence.classification_paths:
            observations: list[ObservedSourceClassification] = []
            parent_by_depth: dict[int, str] = {}
            for node in sorted(path.nodes, key=lambda item: item.source_position):
                parent_id = (
                    parent_by_depth.get(node.native_depth - 1)
                    if node.native_depth > 0
                    else None
                )
                observations.append(
                    ObservedSourceClassification(
                        classification_id=node.source_classification_id,
                        native_id=node.native_id,
                        label=node.label,
                        depth=node.native_depth,
                        parent_classification_id=parent_id,
                    )
                )
                parent_by_depth[node.native_depth] = node.source_classification_id
                parent_by_depth = {
                    depth: identity
                    for depth, identity in parent_by_depth.items()
                    if depth <= node.native_depth
                }
            paths.append(observations)
        registry.observe_paths(job_id, evidence.source_site, paths)

    def _resolve_skip_existing(
        self,
        db: Session,
        *,
        crawl_job_id: str | None,
        source_site: str,
    ) -> bool:
        if not crawl_job_id:
            return False
        try:
            owner_id = uuid.UUID(crawl_job_id)
        except ValueError as exc:
            raise InvalidIngestPayloadError("unknown_crawl_job", "Invalid crawl job ID") from exc
        policy = self.crawl_job_repository.get_ingest_policy(db, owner_id)
        if policy is None:
            raise InvalidIngestPayloadError("unknown_crawl_job", "Crawl job not found")
        owner_site, skip_existing = policy
        if owner_site != source_site:
            raise InvalidIngestPayloadError(
                "crawl_source_mismatch", "Ingest source differs from the current crawl job",
            )
        return skip_existing

    @staticmethod
    def _extract_canonical_job_payload(
        payload: dict[str, Any],
    ) -> tuple[dict[str, Any], str | None, str | None]:
        data = dict(payload or {})
        if isinstance(data.get("job"), dict):
            canonical_job = dict(data["job"])
            crawl_job_id = data.get("crawl_job_id")
        else:
            canonical_job = data
            crawl_job_id = data.get("crawl_job_id")
        listing_id = data.get("listing_id")

        if not canonical_job.get("source_site") and data.get("source_site"):
            canonical_job["source_site"] = data["source_site"]

        return (
            canonical_job,
            str(crawl_job_id) if crawl_job_id else None,
            str(listing_id) if listing_id else None,
        )

    def _validate_canonical_job(self, canonical_job: dict[str, Any]) -> None:
        source_site = str(canonical_job.get("source_site") or "").strip()
        source_job_id = str(canonical_job.get("source_job_id") or "").strip()
        if not source_site:
            raise InvalidIngestPayloadError(
                "missing_source_site", "Missing source_site"
            )
        if not source_job_id:
            raise InvalidIngestPayloadError(
                "missing_source_job_id", "Missing source_job_id"
            )

        raw_data = canonical_job.get("raw_data")
        raw_errors = raw_data.get("errors") if isinstance(raw_data, dict) else []
        normalized_errors = {
            str(error).strip() for error in (raw_errors or []) if str(error).strip()
        }
        title = str(canonical_job.get("title") or "").strip()
        description = str(canonical_job.get("description") or "").strip()
        if "missing_job_content" in normalized_errors or (
            not title and not description
        ):
            raise InvalidIngestPayloadError(
                "missing_job_content",
                f"Missing job content for source_site={source_site} source_job_id={source_job_id}",
            )

    def _build_company_data(self, canonical_job: dict[str, Any]) -> dict[str, Any]:
        source_site = normalize_source_site(canonical_job.get("source_site"))
        source_company_id = derive_source_company_id_from_raw_data(
            source_site,
            canonical_job.get("raw_data"),
        )
        company_name = _strip_nul_bytes(str(canonical_job.get("company_name") or "")).strip()
        spec = get_source_spec(source_site)
        if spec is not None and spec.is_agency and spec.canonical_agency_name:
            # Client identifiers embedded in an agency advert are not employer IDs.
            source_company_id = "agency"
            company_name = spec.canonical_agency_name
        if not source_company_id:
            if not company_name:
                raise InvalidIngestPayloadError(
                    "missing_company_identity",
                    f"Missing source company id and company name for source_site={source_site}",
                )
            source_company_id = self._derive_fallback_source_company_id(
                source_site=source_site,
                company_name=company_name,
            )
        elif not company_name:
            company_name = "Confidential Employer"

        compat_company_id = build_compat_company_id(source_site, source_company_id)
        if source_site != "jobsdb" and not compat_company_id.startswith(
            f"{source_site}:"
        ):
            compat_company_id = (
                f"{source_site}:{strip_source_prefix(source_company_id, source_site)}"
            )

        return {
            "source_site": source_site,
            "source_company_id": _truncate_column_text(source_company_id, 255),
            "company_id": _truncate_column_text(compat_company_id, 255),
            "name": _truncate_column_text(company_name, 255),
            "location": _truncate_column_text(canonical_job.get("location"), 255),
        }

    def _derive_fallback_source_company_id(
        self, *, source_site: str, company_name: str
    ) -> str:
        normalized_company_name = " ".join(
            str(company_name or "").strip().lower().split()
        )
        digest = hashlib.sha1(
            f"{source_site}:{normalized_company_name}".encode()
        ).hexdigest()[:16]
        return f"fallback:name:{digest}"

    def _record_ingest_failure(
        self,
        db: Session,
        payload: dict[str, Any],
        exc: InvalidIngestPayloadError,
    ) -> None:
        crawl_job_id = payload.get("crawl_job_id")
        if not crawl_job_id or exc.reason in {"crawl_source_mismatch", "unknown_crawl_job"}:
            return
        job = payload["job"] if isinstance(payload.get("job"), dict) else payload
        source_site = normalize_source_site(job.get("source_site") or payload.get("source_site"))

        safe_reason = (
            "".join(ch if ch.isalnum() else "_" for ch in exc.reason).strip("_")
            or "unknown"
        )
        try:
            self.crawl_job_repository.increment_metrics(
                db,
                crawl_job_id=uuid.UUID(str(crawl_job_id)),
                expected_source_site=source_site,
                metrics_delta={
                    "ingest_items_failed": 1,
                    "ingest_items_settled": 1,
                    "ingest_dead_lettered": 1,
                    f"ingest_failure_{safe_reason}": 1,
                },
                settled_item={
                    "source_site": source_site,
                    "source_job_id": job.get("source_job_id"),
                    "action": "rejected",
                    "reason": exc.reason,
                },
                emitted_by="prefect-ingest-task",
                auto_commit=False,
            )
        except ValueError:
            logger.warning(
                "could not attach ingest failure to crawl_job_id=%s",
                crawl_job_id,
            )

    def _build_job_data(
        self, canonical_job: dict[str, Any], company_id
    ) -> dict[str, Any]:
        source_site = normalize_source_site(canonical_job.get("source_site"))
        source_job_id = _truncate_column_text(
            str(canonical_job.get("source_job_id") or "").strip(), 255
        ) or ""
        salary_range = _truncate_column_text(
            self._normalize_salary_range(canonical_job.get("salary_range")), 255
        )
        salary_min, salary_max, salary_currency = parse_salary_range(
            salary_range if isinstance(salary_range, str) else None
        )
        raw_data = _strip_nul_bytes(canonical_job.get("raw_data"))
        raw_country = (
            canonical_job.get("country_code")
            or (raw_data.get("country_code") if isinstance(raw_data, dict) else None)
            or (raw_data.get("country") if isinstance(raw_data, dict) else None)
        )
        country_code = (
            resolve_default_country_code(
                country_code=raw_country,
                source_site=source_site,
            )
            or "HK"
        )
        projection = resolve_effective_salary_and_monthly(
            salary_label=salary_range if isinstance(salary_range, str) else None,
            salary_min=salary_min,
            salary_max=salary_max,
            salary_currency=salary_currency,
            salary_period=canonical_job.get("salary_period"),
            country_code=country_code,
            source_site=source_site,
        )
        compat_job_id = build_compat_job_id(source_site, source_job_id)
        if source_site != "jobsdb" and not compat_job_id.startswith(f"{source_site}:"):
            compat_job_id = (
                f"{source_site}:{strip_source_prefix(source_job_id, source_site)}"
            )

        title = _truncate_column_text(canonical_job.get("title"), 255)
        description = _strip_nul_bytes(canonical_job.get("description"))
        location = _strip_nul_bytes(canonical_job.get("location"))

        return {
            "job_id": _truncate_column_text(compat_job_id, 255),
            "source_site": source_site,
            "source_job_id": source_job_id,
            "company_id": company_id,
            "title": title,
            "description": description,
            "salary_range": salary_range,
            "salary_min": salary_min,
            "salary_max": salary_max,
            "salary_currency": salary_currency,
            "salary_period": projection.salary_period,
            "effective_salary_currency": projection.effective_salary_currency,
            "currency_inferred": projection.currency_inferred,
            "normalized_monthly_salary_min": projection.normalized_monthly_salary_min,
            "normalized_monthly_salary_max": projection.normalized_monthly_salary_max,
            "country_code": country_code,
            "location": location,
            "posted_date": self._parse_optional_datetime(
                canonical_job.get("posted_date")
            ),
            "raw_data": raw_data,
        }

    def _normalize_salary_range(self, value: Any) -> str | None:
        if isinstance(value, str):
            normalized = value.strip()
            return normalized or None
        if isinstance(value, dict):
            for key in ("label", "display", "text"):
                label = value.get(key)
                if isinstance(label, str) and label.strip():
                    return label.strip()
        return None

    def _parse_optional_datetime(self, value: Any) -> datetime | None:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            parsed = parse_listing_date(value)
            if parsed is not None:
                return parsed
            try:
                return datetime.fromisoformat(value)
            except ValueError:
                return None
        return None
