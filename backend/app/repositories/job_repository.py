"""
Job Repository - Data access layer for Job entities.

Handles job lookup, creation, updates, and upsert logic.
"""

import logging
from datetime import UTC, datetime
import json
from typing import Optional, Dict, Any, List, cast
from sqlalchemy import func, null, or_, select
from sqlalchemy.orm import Session, load_only, undefer
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from uuid import UUID

from app.models.job import Job
from app.services.embedding_document_builder import EmbeddingDocumentBuilder
from app.services.job_description_projection import JobDescriptionProjection
from app.utils.salary_currency import (
    resolve_default_country_code,
    resolve_effective_salary_and_monthly,
)
from app.utils.source_identity import normalize_source_site
from app.sources.offertoday.completeness import (
    PublishedListingEvidence, has_required_detail_fields, identity_fields,
)
from app.utils.sql_patterns import PYTHON_WHITESPACE

logger = logging.getLogger(__name__)

_LEGACY_SOURCE_ATTRIBUTE_FIELDS = frozenset(
    {
        "employment_type",
        "source_classification_id",
        "source_classification_name",
        "source_subclassification_id",
        "source_subclassification_name",
    }
)


_SALARY_INPUTS = frozenset({
    "salary_range", "salary_min", "salary_max", "salary_currency", "salary_period", "country_code",
})
_SALARY_OUTPUTS = frozenset({
    "effective_salary_currency", "currency_inferred", "normalized_monthly_salary_min",
    "normalized_monthly_salary_max",
})


def _project_salary(data: dict[str, Any], existing: Job | None = None) -> None:
    """Fill derived fields for both inserts and partial source updates."""
    if _SALARY_INPUTS.isdisjoint(data) or _SALARY_OUTPUTS.issubset(data):
        return

    def value(key: str):
        return data[key] if key in data else getattr(existing, key, None)

    # A new label may change the pay period. A bounds-only correction retains
    # the saved period, while an explicit null allows detection from the label.
    period = value("salary_period")
    if "salary_period" not in data and "salary_range" in data and (
        existing is None or data["salary_range"] != existing.salary_range
    ):
        period = None
    projection = resolve_effective_salary_and_monthly(
        salary_label=value("salary_range"),
        salary_min=value("salary_min"),
        salary_max=value("salary_max"),
        salary_currency=value("salary_currency"),
        salary_period=period,
        country_code=value("country_code"),
        source_site=data["source_site"],
    )
    data["salary_period"] = projection.salary_period
    for key in _SALARY_OUTPUTS:
        data.setdefault(key, getattr(projection, key))


class JobRepository:
    """Repository for Job database operations."""

    def upsert_source_job(
        self,
        db: Session,
        job_data: Dict[str, Any],
        skip_existing: bool = False,
        auto_commit: bool = True,
    ) -> tuple[Job, str]:
        forbidden_fields = sorted(
            _LEGACY_SOURCE_ATTRIBUTE_FIELDS.intersection(job_data)
        )
        if forbidden_fields:
            raise ValueError(
                "source-aware upsert cannot write legacy Source Job Attribute "
                f"fields: {', '.join(forbidden_fields)}"
            )
        source_site = normalize_source_site(job_data.get("source_site"))
        source_job_id = str(job_data.get("source_job_id") or "").strip()
        if not source_job_id:
            raise ValueError("source_job_id is required for source-aware upsert")

        normalized_data = dict(job_data)
        normalized_data["source_site"] = source_site
        normalized_data["source_job_id"] = source_job_id
        try:
            # Locked reads need owned failure cleanup too. Reload before comparing:
            # another writer may have committed while this Session retained old facts.
            existing = self._get_job_by_source_key_for_update(
                db,
                source_site=source_site,
                source_job_id=source_job_id,
            )
            if existing is None:
                try:
                    if not auto_commit:
                        with db.begin_nested():
                            return (
                                self._create_source_job(
                                    db, normalized_data, auto_commit=False
                                ),
                                "created",
                            )
                    created = self._create_source_job(
                        db, normalized_data, auto_commit=False
                    )
                    db.commit()
                    db.refresh(created)
                    return created, "created"
                except IntegrityError:
                    if auto_commit and db.in_transaction():
                        db.rollback()
                    existing = self._get_job_by_source_key_for_update(
                        db,
                        source_site=source_site,
                        source_job_id=source_job_id,
                    )
                    if existing is None:
                        raise

            changed = False
            if not skip_existing:
                _project_salary(normalized_data, existing)
                previous_document = EmbeddingDocumentBuilder().build_for_job(existing)
                for key, value in normalized_data.items():
                    if not hasattr(existing, key) or key in {"id", "created_at"}:
                        continue
                    if not self._values_equal(getattr(existing, key), value):
                        setattr(existing, key, value)
                        changed = True
                if changed:
                    JobDescriptionProjection(db).sync(
                        existing, previous_hash=previous_document.document_hash,
                    )

            if auto_commit:
                # Both skip paths acquired the Job lock. Release owned locks even
                # when no facts/projections changed; caller-owned skips keep theirs.
                db.commit()
                db.refresh(existing)
            elif changed:
                db.flush()
            return existing, "updated" if changed else "skipped"
        except Exception:
            if auto_commit and db.in_transaction():
                db.rollback()
            raise

    def upsert_job(
        self,
        db: Session,
        job_data: Dict[str, Any],
        skip_existing: bool = False,
        auto_commit: bool = True,
    ) -> tuple[Job, str]:
        """Reject the retired generic writer; collected Jobs use source identity."""
        raise ValueError("generic Job writes are retired; use upsert_source_job")

    def get_existing_job_ids(self, db: Session, job_ids: List[str]) -> set[str]:
        """
        Batch query which job_ids already exist in database.

        Args:
            db: SQLAlchemy session
            job_ids: List of job_ids to check

        Returns:
            Set of existing job_ids
        """
        unique_ids = list(dict.fromkeys(job_ids))
        if not unique_ids:
            return set()
        existing_ids: set[str] = set()
        for offset in range(0, len(unique_ids), 500):
            chunk = unique_ids[offset : offset + 500]
            results = (
                db.query(Job.job_id)
                .filter(Job.job_id.in_(chunk), Job.is_deleted.is_(False))
                .all()
            )
            existing_ids.update(row.job_id for row in results)
        return existing_ids

    def get_job_by_job_id(self, db: Session, job_id: str) -> Optional[Job]:
        """
        Get job by external job_id (JobsDB ID).

        Args:
            db: SQLAlchemy session
            job_id: External job identifier from JobsDB

        Returns:
            Job instance or None if not found
        """
        return (
            db.query(Job)
            .filter(Job.job_id == job_id, Job.is_deleted.is_(False))
            .first()
        )

    def _get_job_by_source_key_for_update(
        self,
        db: Session,
        *,
        source_site: str,
        source_job_id: str,
    ) -> Optional[Job]:
        return (
            db.query(Job)
            .options(undefer(Job.source_site), undefer(Job.source_job_id))
            .filter(
                Job.source_site == source_site,
                Job.source_job_id == source_job_id,
                Job.is_deleted.is_(False),
            )
            .populate_existing()
            .with_for_update(of=Job)
            .first()
        )

    def get_job_by_source_key(
        self,
        db: Session,
        *,
        source_site: str,
        source_job_id: str,
    ) -> Optional[Job]:
        return (
            db.query(Job)
            .options(undefer(Job.source_site), undefer(Job.source_job_id))
            .filter(
                Job.source_site == normalize_source_site(source_site),
                Job.source_job_id == str(source_job_id).strip(),
                Job.is_deleted.is_(False),
            )
            .first()
        )

    def published_source_ids(
        self, db: Session, *, source_site: str, source_job_ids: List[str]
    ) -> set[str]:
        """Membership-only lookup for crawlers, without hydrating raw job payloads."""
        site = normalize_source_site(source_site)
        ids = list(dict.fromkeys(str(key).strip() for key in source_job_ids if str(key).strip()))
        published: set[str] = set()
        for offset in range(0, len(ids), 500):
            published.update(db.scalars(
                select(Job.source_job_id).where(
                    Job.source_site == site,
                    Job.source_job_id.in_(ids[offset:offset + 500]),
                    Job.is_deleted.is_(False),
                )
            ))
        return published

    def offertoday_listing_evidence(
        self, db: Session, source_job_ids: list[str],
    ) -> dict[str, PublishedListingEvidence]:
        """Return published identity and completeness without loading full Job objects."""
        if not source_job_ids:
            return {}
        has_text = func.trim(Job.description, PYTHON_WHITESPACE) != ""
        if db.get_bind().dialect.name == "postgresql":
            # Most descriptions are long and have text in the first line.
            # Only scan the whole field if its prefix really is blank.
            has_text = or_(func.btrim(func.left(Job.description, 64), PYTHON_WHITESPACE) != "", has_text)
        results = {}
        ids = list(dict.fromkeys(source_job_ids))
        for offset in range(0, len(ids), 500):
            query = (
                select(Job.source_job_id, Job.title, Job.company_id, Job.raw_data, has_text)
                .where(
                    Job.source_site == "offertoday",
                    Job.source_job_id.in_(ids[offset:offset + 500]),
                    Job.is_deleted.is_(False),
                )
                .execution_options(yield_per=16)
            )
            with db.execute(query) as rows:
                for key, title, company, raw, description_present in rows:
                    results[key.strip()] = PublishedListingEvidence(
                        identity=identity_fields(raw),
                        complete=has_required_detail_fields(
                            key, title, company, description_present=description_present,
                        ),
                    )
        return results

    def list_existing_jobs_by_source_ids(
        self,
        db: Session,
        *,
        source_site: str,
        source_job_ids: List[str],
        for_reconciliation: bool = False,
        raise_on_error: bool = True,
    ) -> dict[str, Job]:
        site = normalize_source_site(source_site)
        ids = list(dict.fromkeys(str(key).strip() for key in source_job_ids if str(key).strip()))
        if not ids:
            return {}

        def load() -> dict[str, Job]:
            results: dict[str, Job] = {}
            projection: tuple[Any, ...]
            if for_reconciliation:
                columns = [Job.id, Job.source_job_id, Job.source_site]
                if db.get_bind().dialect.name != "postgresql":
                    columns.append(Job.raw_data)
                projection = (load_only(*columns),)
            else:
                projection = (undefer(Job.source_job_id), undefer(Job.source_site))
            for offset in range(0, len(ids), 500):
                rows = (
                    db.query(Job)
                    .options(*projection)
                    .filter(
                        Job.source_site == site,
                        Job.source_job_id.in_(ids[offset:offset + 500]),
                        Job.is_deleted.is_(False),
                    )
                    .all()
                )
                results.update(
                    (str(row.source_job_id or "").strip(), row) for row in rows
                )
            return results

        if raise_on_error:
            return load()
        # Explicit best-effort reads must not poison the surrounding transaction.
        with_savepoint = db.begin_nested()
        try:
            with with_savepoint:
                return load()
        except SQLAlchemyError:
            logger.exception("Source ID lookup failed for %s", site)
            return {}

    def create_job(
        self, db: Session, job_data: Dict[str, Any], auto_commit: bool = True
    ) -> Job:
        """Reject the retired generic writer; collected Jobs use source identity."""
        raise ValueError("generic Job writes are retired; use upsert_source_job")

    def _create_source_job(
        self, db: Session, job_data: Dict[str, Any], auto_commit: bool = True
    ) -> Job:
        """
        Create a Job after ``upsert_source_job`` validates source-owned fields.

        Args:
            db: SQLAlchemy session
            job_data: Job data dict

        Returns:
            Created Job instance

        Raises:
            IntegrityError: If job with same job_id already exists
        """
        source_site = normalize_source_site(job_data.get("source_site"))
        source_job_id = str(job_data.get("source_job_id") or "").strip()
        resolved_country = (
            resolve_default_country_code(
                country_code=job_data.get("country_code"),
                source_site=source_site,
            )
            or "HK"
        )
        job_data = {**job_data, "country_code": resolved_country, "source_site": source_site}
        _project_salary(job_data)
        raw_salary_currency = job_data.get("salary_currency")
        try:
            job = Job(
                job_id=job_data.get("job_id"),
                source_site=source_site,
                source_job_id=source_job_id,
                company_id=job_data.get("company_id"),
                title=job_data.get("title"),
                description=job_data.get("description"),
                experience_min_years=job_data.get("experience_min_years"),
                experience_max_years=job_data.get("experience_max_years"),
                salary_range=job_data.get("salary_range"),
                salary_min=job_data.get("salary_min"),
                salary_max=job_data.get("salary_max"),
                # Explicit SQL NULL defeats the legacy Column default for
                # Source records whose currency evidence is unknown.
                salary_currency=cast(
                    Any,
                    raw_salary_currency if raw_salary_currency is not None else null(),
                ),
                country_code=resolved_country,
                salary_period=job_data.get("salary_period"),
                effective_salary_currency=job_data.get("effective_salary_currency"),
                currency_inferred=bool(job_data.get("currency_inferred")),
                normalized_monthly_salary_min=job_data.get("normalized_monthly_salary_min"),
                normalized_monthly_salary_max=job_data.get("normalized_monthly_salary_max"),
                location=job_data.get("location"),
                ai_summary=job_data.get("ai_summary"),
                posted_date=job_data.get("posted_date"),
                raw_data=job_data.get("raw_data"),
            )
            db.add(job)
            db.flush()
            JobDescriptionProjection(db).sync(job)
            if auto_commit:
                db.commit()
                db.refresh(job)
            else:
                db.flush()
            logger.debug(f"Created job: {job.title} (id: {job.job_id})")
            return job
        except IntegrityError as e:
            if auto_commit:
                db.rollback()
            else:
                raise
            logger.warning(f"Integrity error creating job {job_data.get('job_id')}: {e}")
            # Source-aware writes must recover by the source identity. The
            # compatibility ID is legacy data and can never establish which
            # source row won an integrity race.
            existing = self.get_job_by_source_key(
                db,
                source_site=source_site,
                source_job_id=source_job_id,
            )
            if existing:
                return existing
            raise
        except Exception as e:
            if auto_commit:
                db.rollback()
            logger.error(f"Error creating job: {e}")
            raise

    def update_job(
        self,
        db: Session,
        job_id: UUID,
        job_data: Dict[str, Any],
        auto_commit: bool = True,
    ) -> Job:
        """Reject generic updates; use the Source or Manual write boundary."""
        forbidden_fields = sorted(
            _LEGACY_SOURCE_ATTRIBUTE_FIELDS.intersection(job_data)
        )
        if forbidden_fields:
            raise ValueError(
                "generic Job update cannot write legacy Source Job Attribute "
                f"fields: {', '.join(forbidden_fields)}"
            )
        raise ValueError(
            "generic Job updates are retired; use upsert_source_job or ManualJobIntake"
        )

    def _values_equal(self, left: Any, right: Any) -> bool:
        return bool(
            self._normalize_comparable_value(left)
            == self._normalize_comparable_value(right)
        )

    def _normalize_comparable_value(self, value):
        if isinstance(value, datetime):
            return self._normalize_datetime(value)
        if isinstance(value, (dict, list)):
            return json.dumps(value, sort_keys=True)
        if isinstance(value, str):
            normalized = value.strip()
            try:
                parsed = datetime.fromisoformat(normalized.replace("Z", "+00:00"))
                return self._normalize_datetime(parsed)
            except ValueError:
                return normalized
        return value

    def _normalize_datetime(self, value: datetime) -> str:
        normalized = value
        if normalized.tzinfo is not None:
            normalized = normalized.astimezone(UTC).replace(tzinfo=None)
        return normalized.isoformat()
