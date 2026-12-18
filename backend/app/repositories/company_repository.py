"""
Company Repository - Data access layer for Company entities.

Handles company lookup, creation, and deduplication logic.
"""

import logging
from typing import Optional, Dict, Any, cast
from sqlalchemy.orm import Session, undefer
from sqlalchemy.exc import IntegrityError

from app.models.company import Company
from app.services.canonical_employer_service import resolve_or_create_canonical_employer
from app.utils.source_identity import normalize_source_site

logger = logging.getLogger(__name__)


class CompanyRepository:
    """Repository for Company database operations."""

    def upsert_company(
        self,
        db: Session,
        company_data: Dict[str, Any],
        auto_commit: bool = True,
    ) -> tuple[Company, str]:
        source_site = normalize_source_site(company_data.get("source_site"))
        source_company_id = str(company_data.get("source_company_id") or "").strip()
        if not source_company_id:
            raise ValueError("source_company_id is required for source-aware upsert")

        normalized_data = dict(company_data)
        normalized_data["source_site"] = source_site
        normalized_data["source_company_id"] = source_company_id

        try:
            # Compare current facts, with the Company lock held through the write
            # and any caller-owned Job/projection/settlement transaction.
            existing = self._get_company_by_source_key_for_update(
                db,
                source_site=source_site,
                source_company_id=source_company_id,
            )
            if existing is None:
                if not auto_commit:
                    try:
                        with db.begin_nested():
                            return (
                                self.create_company(
                                    db, normalized_data, auto_commit=False
                                ),
                                "created",
                            )
                    except IntegrityError:
                        existing = self._get_company_by_source_key_for_update(
                            db,
                            source_site=source_site,
                            source_company_id=source_company_id,
                        )
                        if existing is None:
                            raise
                else:
                    return (
                        self.create_company(
                            db, normalized_data, auto_commit=True
                        ),
                        "created",
                    )

            previous_name = existing.name
            changed = False
            protected_keys = {
                "id",
                "created_at",
                "updated_at",
                "is_deleted",
                "canonical_employer_id",
                "canonical_employer",
                "jobs",
            }
            for key, value in normalized_data.items():
                if not hasattr(existing, key) or key in protected_keys:
                    continue
                if getattr(existing, key) != value:
                    setattr(existing, key, value)
                    changed = True
            was_unlinked = existing.canonical_employer_id is None
            if was_unlinked or changed:
                employer = resolve_or_create_canonical_employer(
                    db, existing, auto_commit=False
                )
                if employer is not None and was_unlinked:
                    changed = True
            name_changed = existing.name != previous_name

            if auto_commit:
                # A skip still acquired the row lock; release owned locks before
                # returning instead of leaving later work waiting on this Session.
                company_id = cast(Any, existing.id)
                db.commit()
                if name_changed:
                    from app.search.meilisearch_service import (
                        sync_company_jobs_best_effort,
                    )

                    sync_company_jobs_best_effort(db, company_id)
                db.refresh(existing)
            elif changed:
                db.flush()
                if name_changed:
                    from app.search.meilisearch_service import (
                        schedule_post_commit_company_sync,
                    )

                    schedule_post_commit_company_sync(db, cast(Any, existing.id))
            return existing, "updated" if changed else "skipped"
        except Exception:
            if auto_commit and db.in_transaction():
                db.rollback()
            raise

    def _get_company_by_source_key_for_update(
        self,
        db: Session,
        *,
        source_site: str,
        source_company_id: str,
    ) -> Optional[Company]:
        return (
            db.query(Company)
            .options(undefer(Company.source_site), undefer(Company.source_company_id))
            .filter(
                Company.source_site == source_site,
                Company.source_company_id == source_company_id,
                Company.is_deleted.is_(False),
            )
            .populate_existing()
            .with_for_update(of=Company)
            .first()
        )

    def get_company_by_source_key(
        self,
        db: Session,
        *,
        source_site: str,
        source_company_id: str,
    ) -> Optional[Company]:
        return (
            db.query(Company)
            .options(undefer(Company.source_site), undefer(Company.source_company_id))
            .filter(
                Company.source_site == normalize_source_site(source_site),
                Company.source_company_id == str(source_company_id).strip(),
                Company.is_deleted.is_(False),
            )
            .first()
        )

    def get_or_create_company(
        self, db: Session, company_data: Dict[str, Any], auto_commit: bool = True
    ) -> tuple[Company, bool]:
        """
        Get existing company or create new one.

        A supplied source_company_id uses only its Source key (default JobsDB).
        Legacy callers without that identity look up company_id, then exact name.
        Create a new company when the applicable lookup does not find one.

        Args:
            db: SQLAlchemy session
            company_data: Company data dict with keys: company_id, name, industry, location

        Returns:
            (Company, created: bool) - Company instance and whether it was created
        """
        source_company_id = str(company_data.get("source_company_id") or "").strip()
        if source_company_id:
            company = self.get_company_by_source_key(
                db,
                source_site=normalize_source_site(company_data.get("source_site")),
                source_company_id=source_company_id,
            )
            if company:
                logger.debug(
                    "Found company by source key: %s/%s",
                    normalize_source_site(company_data.get("source_site")),
                    source_company_id,
                )
                return company, False

        else:
            # Legacy lookup applies only when no native Source identity is supplied.
            if company_data.get("company_id"):
                company = self.get_company_by_company_id(db, company_data["company_id"])
                if company:
                    logger.debug(f"Found company by company_id: {company_data['company_id']}")
                    return company, False

            if company_data.get("name"):
                company = self.get_company_by_name(db, company_data["name"])
                if company:
                    logger.debug(f"Found company by name: {company_data['name']}")
                    return company, False

        # Create new company
        company = self.create_company(db, company_data, auto_commit=auto_commit)
        logger.info(f"Created new company: {company.name} (id: {company.id})")
        return company, True

    def get_company_by_company_id(
        self, db: Session, company_id: str
    ) -> Optional[Company]:
        """
        Get company by JobsDB company_id.

        Args:
            db: SQLAlchemy session
            company_id: JobsDB company identifier

        Returns:
            Company instance or None if not found
        """
        return (
            db.query(Company)
            .filter(Company.company_id == company_id, Company.is_deleted.is_(False))
            .first()
        )

    def get_company_by_name(self, db: Session, name: str) -> Optional[Company]:
        """
        Get company by name (exact match).

        Args:
            db: SQLAlchemy session
            name: Company name

        Returns:
            Company instance or None if not found
        """
        return (
            db.query(Company)
            .filter(Company.name == name, Company.is_deleted.is_(False))
            .first()
        )

    def create_company(
        self, db: Session, company_data: Dict[str, Any], auto_commit: bool = True
    ) -> Company:
        """
        Create a new company.

        Args:
            db: SQLAlchemy session
            company_data: Company data dict

        Returns:
            Created Company instance

        Raises:
            IntegrityError: If creation conflicts without a matching active identity
        """
        source_site = normalize_source_site(company_data.get("source_site"))
        source_company_id = str(company_data.get("source_company_id") or "").strip()
        try:
            company = Company(
                company_id=company_data.get("company_id"),
                source_site=source_site,
                source_company_id=source_company_id or company_data.get("source_company_id"),
                name=company_data.get("name"),
                industry=company_data.get("industry"),
                location=company_data.get("location"),
                ai_description=company_data.get("ai_description"),
                website=company_data.get("website"),
            )
            db.add(company)
            db.flush()
            resolve_or_create_canonical_employer(db, company, auto_commit=False)
            if auto_commit:
                db.commit()
                db.refresh(company)
            else:
                db.flush()
            return company
        except IntegrityError as e:
            if auto_commit:
                db.rollback()
            else:
                raise
            logger.warning(f"Integrity error creating company: {e}")
            if source_company_id:
                existing = self._get_company_by_source_key_for_update(
                    db, source_site=source_site, source_company_id=source_company_id,
                )
                if existing:
                    db.commit()
                    db.refresh(existing)
                    return existing
            else:
                if company_data.get("company_id"):
                    existing = self.get_company_by_company_id(
                        db, company_data["company_id"]
                    )
                    if existing:
                        return existing
                if company_data.get("name"):
                    existing = self.get_company_by_name(db, company_data["name"])
                    if existing:
                        return existing
            raise
        except Exception as e:
            if auto_commit:
                db.rollback()
            logger.error(f"Error creating company: {e}")
            raise
