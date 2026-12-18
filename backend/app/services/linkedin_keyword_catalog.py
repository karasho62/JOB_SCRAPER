"""LinkedIn Source Classification Keyword Pack catalog with CSV + inline mutations (ADR-0011)."""

from __future__ import annotations

import csv
import hashlib
import io
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.linkedin_coverage import (
    LinkedInKeywordCsvReview,
    LinkedInKeywordEntry,
    LinkedInKeywordMutationLog,
)
from app.models.source_classification import SourceClassification
from app.services.keyword_catalog_snapshot import KeywordCatalogSnapshot, read_keyword_catalog
from app.services.keyword_evidence import KeywordEvidence, record_keyword_evidence
from app.source_classifications.domain import payload_fingerprint
from app.utils.time import utc_now

LINKEDIN_KEYWORD_CSV_COLUMNS = (
    "classification_id",
    "classification_label",
    "keyword",
    "enabled",
    "notes",
    "last_new_job_ids",
    "last_duplicate_rate",
    "last_run_at",
)
LINKEDIN_KEYWORD_ENABLED_LIMIT = 150


def normalize_linkedin_keyword(value: str) -> str:
    """Return the case-insensitive identity while preserving no display state."""
    return " ".join(str(value or "").split()).casefold()


def _display_keyword(value: str) -> str:
    return " ".join(str(value or "").split())


@dataclass(frozen=True)
class LinkedInKeywordCsvRowIssue:
    row: int
    field: str
    code: str
    message: str

    def to_payload(self) -> dict[str, Any]:
        return {
            "row": self.row,
            "field": self.field,
            "code": self.code,
            "message": self.message,
        }


@dataclass(frozen=True)
class LinkedInKeywordCsvPreview:
    valid: bool
    csv_hash: str
    errors: tuple[LinkedInKeywordCsvRowIssue, ...]
    warnings: tuple[dict[str, Any], ...]
    diff: tuple[dict[str, Any], ...]
    resulting_enabled_counts: dict[str, int]
    workload_impact: dict[str, Any]
    confirmation_token: str | None = None
    expires_at: datetime | None = None

    def to_payload(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "csv_hash": self.csv_hash,
            "errors": [item.to_payload() for item in self.errors],
            "warnings": list(self.warnings),
            "diff": list(self.diff),
            "resulting_enabled_counts": dict(self.resulting_enabled_counts),
            "workload_impact": dict(self.workload_impact),
            "confirmation_token": self.confirmation_token,
            "expires_at": self.expires_at,
        }


class LinkedInKeywordCatalogError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message

    def to_detail(self) -> dict[str, str]:
        return {"code": self.code, "message": self.message}


class LinkedInKeywordCatalog:
    """Own CSV and inline governance for ordinary-current LinkedIn f_F keyword packs."""

    def __init__(self, db: Session) -> None:
        self.db = db

    def snapshot(self, *, include_evidence: bool = False) -> KeywordCatalogSnapshot:
        return read_keyword_catalog(self.db, source_site="linkedin", include_evidence=include_evidence)

    def list_entries(self) -> tuple[dict[str, Any], ...]:
        return self.snapshot(include_evidence=True).items

    def enabled_entries_for_classification(
        self,
        classification_id: str,
    ) -> tuple[LinkedInKeywordEntry, ...]:
        classification = self._classification_by_identity().get(classification_id)
        if classification is None:
            raise LinkedInKeywordCatalogError(
                "CLASSIFICATION_INVALID",
                "Keyword pack owner must be an active top-level LinkedIn classification",
            )
        return tuple(
            self.db.scalars(
                select(LinkedInKeywordEntry)
                .where(
                    LinkedInKeywordEntry.source_classification_id == classification.id,
                    LinkedInKeywordEntry.enabled.is_(True),
                )
                .order_by(LinkedInKeywordEntry.normalized_keyword)
            )
        )

    def catalog_updated_at(self) -> datetime | None:
        latest = self.db.scalar(select(func.max(LinkedInKeywordEntry.updated_at)))
        return self._aware_utc(latest) if latest is not None else None

    def record_completed_targets(self, updates: list[KeywordEvidence]) -> int:
        return record_keyword_evidence(self.db, source_site="linkedin", updates=updates)

    def record_completed_execution_evidence(
        self,
        *,
        classification_id: str,
        normalized_keyword: str,
        newly_contributed_job_ids: int,
        duplicate_rate: float,
        run_at: datetime | None = None,
    ) -> bool:
        """Update runtime-owned evidence after one completed LinkedIn keyword target."""
        return bool(self.record_completed_targets([KeywordEvidence(
            classification_id=classification_id,
            normalized_keyword=normalized_keyword,
            newly_contributed_job_ids=newly_contributed_job_ids,
            duplicate_rate=duplicate_rate,
            run_at=run_at,
        )]))

    def export_csv(self) -> str:
        from app.search.csv_export import sanitize_csv_row

        output = io.StringIO(newline="")
        writer = csv.DictWriter(output, fieldnames=LINKEDIN_KEYWORD_CSV_COLUMNS)
        writer.writeheader()
        for entry in self.list_entries():
            writer.writerow(
                sanitize_csv_row(
                    {
                        "classification_id": entry["classification_id"],
                        "classification_label": entry["classification_label"],
                        "keyword": entry["keyword"],
                        "enabled": "true" if entry["enabled"] else "false",
                        "notes": entry["notes"],
                        "last_new_job_ids": self._csv_value(entry["last_new_job_ids"]),
                        "last_duplicate_rate": self._csv_value(
                            entry["last_duplicate_rate"]
                        ),
                        "last_run_at": self._csv_value(entry["last_run_at"]),
                    }
                )
            )
        return output.getvalue()

    def preview_csv(
        self,
        csv_bytes: bytes,
        *,
        actor: str,
        ttl: timedelta = timedelta(minutes=10),
    ) -> LinkedInKeywordCsvPreview:
        self._validate_actor(actor)
        csv_hash = hashlib.sha256(csv_bytes).hexdigest()
        parsed_rows, issues = self._parse_csv(csv_bytes)
        classifications = self._classification_by_identity()
        existing = self._entry_state()
        warnings: list[dict[str, Any]] = []
        change_set: list[dict[str, Any]] = []
        file_identities: set[tuple[str, str]] = set()

        for row_number, row in parsed_rows:
            classification_id = row["classification_id"]
            classification = classifications.get(classification_id)
            if classification is None:
                issues.append(
                    LinkedInKeywordCsvRowIssue(
                        row_number,
                        "classification_id",
                        "CLASSIFICATION_INVALID",
                        "Classification must be an active top-level LinkedIn identity",
                    )
                )
                continue
            keyword = _display_keyword(row["keyword"])
            normalized = normalize_linkedin_keyword(keyword)
            if not normalized:
                issues.append(
                    LinkedInKeywordCsvRowIssue(
                        row_number,
                        "keyword",
                        "KEYWORD_EMPTY",
                        "Keyword cannot be empty",
                    )
                )
                continue
            if len(keyword) > 255 or len(row["notes"]) > 4000:
                issues.append(
                    LinkedInKeywordCsvRowIssue(
                        row_number,
                        "keyword" if len(keyword) > 255 else "notes",
                        "VALUE_TOO_LONG",
                        "Keyword or notes exceeds the supported length",
                    )
                )
                continue
            identity = (classification_id, normalized)
            if identity in file_identities:
                issues.append(
                    LinkedInKeywordCsvRowIssue(
                        row_number,
                        "keyword",
                        "KEYWORD_DUPLICATE",
                        "Keyword duplicates another row after case/whitespace normalization",
                    )
                )
                continue
            file_identities.add(identity)
            enabled = self._parse_enabled(row["enabled"])
            if enabled is None:
                issues.append(
                    LinkedInKeywordCsvRowIssue(
                        row_number,
                        "enabled",
                        "ENABLED_INVALID",
                        "Enabled must be true or false",
                    )
                )
                continue
            supplied_label = row["classification_label"].strip()
            if supplied_label and supplied_label != classification.label:
                warnings.append(
                    {
                        "row": row_number,
                        "code": "CLASSIFICATION_LABEL_STALE",
                        "classification_id": classification_id,
                        "supplied_label": supplied_label,
                        "current_label": classification.label,
                    }
                )
            current = existing.get(identity)
            action = "add"
            if current is not None:
                if (
                    current["keyword"] == keyword
                    and current["enabled"] is enabled
                    and current["notes"] == row["notes"]
                ):
                    action = "unchanged"
                elif current["enabled"] and not enabled:
                    action = "disable"
                else:
                    action = "update"
            change_set.append(
                {
                    "row": row_number,
                    "classification_id": classification_id,
                    "source_classification_id": str(classification.id),
                    "keyword": keyword,
                    "normalized_keyword": normalized,
                    "enabled": enabled,
                    "notes": row["notes"],
                    "action": action,
                }
            )

        resulting_counts = self._resulting_enabled_counts(
            existing=existing,
            change_set=change_set,
            classification_ids=tuple(classifications),
        )
        for classification_id, count in sorted(resulting_counts.items()):
            if count > LINKEDIN_KEYWORD_ENABLED_LIMIT:
                issues.append(
                    LinkedInKeywordCsvRowIssue(
                        0,
                        "enabled",
                        "ENABLED_LIMIT_EXCEEDED",
                        f"{classification_id} would have {count} enabled keywords; "
                        f"maximum is {LINKEDIN_KEYWORD_ENABLED_LIMIT}",
                    )
                )

        current_counts = self._current_enabled_counts(existing, tuple(classifications))
        workload_impact = {
            "current_enabled_keyword_count": sum(current_counts.values()),
            "resulting_enabled_keyword_count": sum(resulting_counts.values()),
            "enabled_keyword_delta": sum(resulting_counts.values())
            - sum(current_counts.values()),
            "by_classification": {
                classification_id: {
                    "current_enabled": current_counts[classification_id],
                    "resulting_enabled": resulting_counts[classification_id],
                    "query_target_delta": resulting_counts[classification_id]
                    - current_counts[classification_id],
                }
                for classification_id in sorted(classifications)
            },
        }
        diff = tuple(self._diff_payload(item) for item in change_set)
        if issues:
            return LinkedInKeywordCsvPreview(
                valid=False,
                csv_hash=csv_hash,
                errors=tuple(issues),
                warnings=tuple(warnings),
                diff=diff,
                resulting_enabled_counts=resulting_counts,
                workload_impact=workload_impact,
            )

        token = secrets.token_urlsafe(32)
        expires_at = utc_now() + ttl
        review = LinkedInKeywordCsvReview(
            confirmation_token_hash=self._token_hash(token),
            csv_hash=csv_hash,
            catalog_fingerprint=self.catalog_fingerprint(),
            change_set=change_set,
            diff=list(diff),
            resulting_enabled_counts=resulting_counts,
            workload_impact=workload_impact,
            requested_by=actor,
            expires_at=expires_at,
        )
        self.db.add(review)
        self.db.commit()
        return LinkedInKeywordCsvPreview(
            valid=True,
            csv_hash=csv_hash,
            errors=(),
            warnings=tuple(warnings),
            diff=diff,
            resulting_enabled_counts=resulting_counts,
            workload_impact=workload_impact,
            confirmation_token=token,
            expires_at=expires_at,
        )

    def confirm_csv(
        self,
        *,
        confirmation_token: str,
        csv_hash: str,
        actor: str,
    ) -> dict[str, Any]:
        self._validate_actor(actor)
        review = self.db.scalar(
            select(LinkedInKeywordCsvReview)
            .where(
                LinkedInKeywordCsvReview.confirmation_token_hash
                == self._token_hash(confirmation_token)
            )
            .with_for_update()
        )
        now = utc_now()
        if review is None:
            raise LinkedInKeywordCatalogError(
                "KEYWORD_CSV_REVIEW_STALE",
                "Keyword CSV review token is unknown",
            )
        if (
            review.requested_by != actor
            or review.csv_hash != csv_hash
            or review.consumed_at is not None
            or review.expires_at is None
            or self._aware_utc(review.expires_at) <= now
            or review.catalog_fingerprint != self.catalog_fingerprint(for_update=True)
        ):
            raise LinkedInKeywordCatalogError(
                "KEYWORD_CSV_REVIEW_STALE",
                "Keyword CSV review is expired, consumed, or stale",
            )

        classifications = self._classification_by_identity()
        entries = {
            (classification.classification_id, entry.normalized_keyword): entry
            for entry, classification in self.db.execute(
                select(LinkedInKeywordEntry, SourceClassification)
                .join(SourceClassification)
                .with_for_update()
            )
        }
        counts = {"added": 0, "updated": 0, "disabled": 0}
        change_set = list(review.change_set or ())
        resulting_enabled_counts = dict(review.resulting_enabled_counts or {})
        for change in change_set:
            classification = classifications.get(change["classification_id"])
            if classification is None or str(classification.id) != change[
                "source_classification_id"
            ]:
                raise LinkedInKeywordCatalogError(
                    "KEYWORD_CSV_REVIEW_STALE",
                    "A reviewed Source Classification is no longer current",
                )
            identity = (
                change["classification_id"],
                change["normalized_keyword"],
            )
            entry = entries.get(identity)
            action = change["action"]
            if entry is None:
                entry = LinkedInKeywordEntry(
                    source_classification_id=classification.id,
                    keyword=change["keyword"],
                    normalized_keyword=change["normalized_keyword"],
                    enabled=change["enabled"],
                    notes=change["notes"],
                    created_by=actor,
                    updated_by=actor,
                )
                self.db.add(entry)
                entries[identity] = entry
                counts["added"] += 1
                continue
            if action == "unchanged":
                continue
            entry.keyword = change["keyword"]
            entry.enabled = change["enabled"]
            entry.notes = change["notes"]
            entry.updated_by = actor
            entry.updated_at = now
            counts["disabled" if action == "disable" else "updated"] += 1

        review.consumed_at = now
        self.db.add(
            LinkedInKeywordMutationLog(
                actor=actor,
                csv_hash=review.csv_hash,
                added_count=counts["added"],
                updated_count=counts["updated"],
                disabled_count=counts["disabled"],
                mutation_source="csv",
                mutation_detail={
                    "action": "csv_confirm",
                    "row_count": len(change_set),
                    "resulting_enabled_counts": resulting_enabled_counts,
                },
            )
        )
        try:
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise
        return {
            **counts,
            "csv_hash": review.csv_hash,
            "resulting_enabled_counts": resulting_enabled_counts,
        }

    def create_entry(
        self,
        *,
        classification_id: str,
        keyword: str,
        enabled: bool = True,
        notes: str = "",
        actor: str,
    ) -> dict[str, Any]:
        """Inline-add one LinkedIn keyword entry with audit logging (ADR-0011)."""
        self._validate_actor(actor)
        classification = self._classification_by_identity().get(classification_id)
        if classification is None:
            raise LinkedInKeywordCatalogError(
                "CLASSIFICATION_INVALID",
                "Classification must be an active top-level LinkedIn identity",
            )
        display_kw = _display_keyword(keyword)
        normalized = normalize_linkedin_keyword(display_kw)
        if not normalized:
            raise LinkedInKeywordCatalogError(
                "KEYWORD_EMPTY",
                "Keyword cannot be empty",
            )
        notes_str = str(notes or "")
        if len(display_kw) > 255 or len(notes_str) > 4000:
            raise LinkedInKeywordCatalogError(
                "VALUE_TOO_LONG",
                "Keyword or notes exceeds the supported length",
            )

        duplicate = self.db.scalar(
            select(LinkedInKeywordEntry)
            .where(
                LinkedInKeywordEntry.source_classification_id == classification.id,
                LinkedInKeywordEntry.normalized_keyword == normalized,
            )
            .with_for_update()
        )
        if duplicate is not None:
            raise LinkedInKeywordCatalogError(
                "KEYWORD_DUPLICATE",
                f"Keyword {display_kw!r} already exists in {classification_id}",
            )

        enabled_flag = bool(enabled)
        if enabled_flag:
            enabled_count = int(
                self.db.scalar(
                    select(func.count(LinkedInKeywordEntry.id)).where(
                        LinkedInKeywordEntry.source_classification_id
                        == classification.id,
                        LinkedInKeywordEntry.enabled.is_(True),
                    )
                )
                or 0
            )
            if enabled_count + 1 > LINKEDIN_KEYWORD_ENABLED_LIMIT:
                raise LinkedInKeywordCatalogError(
                    "ENABLED_LIMIT_EXCEEDED",
                    f"{classification_id} would have {enabled_count + 1} enabled keywords; "
                    f"maximum is {LINKEDIN_KEYWORD_ENABLED_LIMIT}",
                )

        now = utc_now()
        entry = LinkedInKeywordEntry(
            source_classification_id=classification.id,
            keyword=display_kw,
            normalized_keyword=normalized,
            enabled=enabled_flag,
            notes=notes_str,
            created_by=actor,
            updated_by=actor,
            created_at=now,
            updated_at=now,
        )
        self.db.add(entry)
        self.db.flush()

        mutation_detail = {
            "action": "add",
            "entry_id": str(entry.id),
            "classification_id": classification.classification_id,
            "after": {
                "keyword": entry.keyword,
                "normalized_keyword": entry.normalized_keyword,
                "enabled": bool(entry.enabled),
                "notes": entry.notes,
            },
        }
        mutation_hash = payload_fingerprint(
            {"source": "linkedin", "mutation": mutation_detail}
        )
        self.db.add(
            LinkedInKeywordMutationLog(
                actor=actor,
                csv_hash=mutation_hash,
                added_count=1,
                updated_count=0,
                disabled_count=0,
                mutation_source="inline",
                mutation_detail=mutation_detail,
            )
        )
        self.db.commit()
        self.db.refresh(entry)
        return {
            "action": "add",
            "entry": self._entry_payload(entry, classification),
            "deleted_entry_id": None,
            "mutation_hash": mutation_hash,
            "enabled_counts": self._enabled_counts_by_classification(),
            "catalog_fingerprint": self.catalog_fingerprint(),
        }

    def update_entry(
        self,
        entry_id: UUID,
        *,
        keyword: str | None = None,
        enabled: bool | None = None,
        notes: str | None = None,
        actor: str,
    ) -> dict[str, Any]:
        """Inline-update one LinkedIn keyword entry with audit logging (ADR-0011)."""
        self._validate_actor(actor)
        row = self.db.execute(
            select(LinkedInKeywordEntry, SourceClassification)
            .join(
                SourceClassification,
                SourceClassification.id
                == LinkedInKeywordEntry.source_classification_id,
            )
            .where(LinkedInKeywordEntry.id == entry_id)
            .with_for_update()
        ).one_or_none()
        if row is None:
            raise LinkedInKeywordCatalogError(
                "KEYWORD_ENTRY_NOT_FOUND",
                f"Keyword entry {entry_id} was not found",
            )
        entry, classification = row
        before = {
            "keyword": entry.keyword,
            "normalized_keyword": entry.normalized_keyword,
            "enabled": bool(entry.enabled),
            "notes": entry.notes,
        }

        new_keyword = entry.keyword
        new_normalized = entry.normalized_keyword
        if keyword is not None:
            new_keyword = _display_keyword(keyword)
            new_normalized = normalize_linkedin_keyword(new_keyword)
            if not new_normalized:
                raise LinkedInKeywordCatalogError(
                    "KEYWORD_EMPTY",
                    "Keyword cannot be empty",
                )
            if len(new_keyword) > 255:
                raise LinkedInKeywordCatalogError(
                    "VALUE_TOO_LONG",
                    "Keyword exceeds the supported length",
                )
            if new_normalized != entry.normalized_keyword:
                duplicate = self.db.scalar(
                    select(LinkedInKeywordEntry).where(
                        LinkedInKeywordEntry.source_classification_id
                        == entry.source_classification_id,
                        LinkedInKeywordEntry.normalized_keyword == new_normalized,
                        LinkedInKeywordEntry.id != entry.id,
                    )
                )
                if duplicate is not None:
                    raise LinkedInKeywordCatalogError(
                        "KEYWORD_DUPLICATE",
                        f"Keyword {new_keyword!r} already exists in {classification.classification_id}",
                    )

        new_notes = entry.notes if notes is None else str(notes)
        if len(new_notes) > 4000:
            raise LinkedInKeywordCatalogError(
                "VALUE_TOO_LONG",
                "Notes exceeds the supported length",
            )

        new_enabled = bool(entry.enabled) if enabled is None else bool(enabled)
        if not entry.enabled and new_enabled:
            enabled_count = int(
                self.db.scalar(
                    select(func.count(LinkedInKeywordEntry.id)).where(
                        LinkedInKeywordEntry.source_classification_id
                        == entry.source_classification_id,
                        LinkedInKeywordEntry.enabled.is_(True),
                    )
                )
                or 0
            )
            if enabled_count + 1 > LINKEDIN_KEYWORD_ENABLED_LIMIT:
                raise LinkedInKeywordCatalogError(
                    "ENABLED_LIMIT_EXCEEDED",
                    f"{classification.classification_id} would have {enabled_count + 1} enabled keywords; "
                    f"maximum is {LINKEDIN_KEYWORD_ENABLED_LIMIT}",
                )

        was_enabled = bool(entry.enabled)
        now = utc_now()
        entry.keyword = new_keyword
        entry.normalized_keyword = new_normalized
        entry.enabled = new_enabled
        entry.notes = new_notes
        entry.updated_by = actor
        entry.updated_at = now
        self.db.flush()

        is_disable = was_enabled and not new_enabled
        action = "disable" if is_disable else "update"
        after = {
            "keyword": entry.keyword,
            "normalized_keyword": entry.normalized_keyword,
            "enabled": bool(entry.enabled),
            "notes": entry.notes,
        }
        mutation_detail = {
            "action": action,
            "entry_id": str(entry.id),
            "classification_id": classification.classification_id,
            "before": before,
            "after": after,
        }
        mutation_hash = payload_fingerprint(
            {"source": "linkedin", "mutation": mutation_detail}
        )
        self.db.add(
            LinkedInKeywordMutationLog(
                actor=actor,
                csv_hash=mutation_hash,
                added_count=0,
                updated_count=0 if is_disable else 1,
                disabled_count=1 if is_disable else 0,
                mutation_source="inline",
                mutation_detail=mutation_detail,
            )
        )
        self.db.commit()
        self.db.refresh(entry)
        return {
            "action": action,
            "entry": self._entry_payload(entry, classification),
            "deleted_entry_id": None,
            "mutation_hash": mutation_hash,
            "enabled_counts": self._enabled_counts_by_classification(),
            "catalog_fingerprint": self.catalog_fingerprint(),
        }

    def delete_entry(
        self,
        entry_id: UUID,
        *,
        actor: str,
    ) -> dict[str, Any]:
        """Inline-delete one LinkedIn keyword entry with audit logging (ADR-0011)."""
        self._validate_actor(actor)
        row = self.db.execute(
            select(LinkedInKeywordEntry, SourceClassification)
            .join(
                SourceClassification,
                SourceClassification.id
                == LinkedInKeywordEntry.source_classification_id,
            )
            .where(LinkedInKeywordEntry.id == entry_id)
            .with_for_update()
        ).one_or_none()
        if row is None:
            raise LinkedInKeywordCatalogError(
                "KEYWORD_ENTRY_NOT_FOUND",
                f"Keyword entry {entry_id} was not found",
            )
        entry, classification = row
        before = {
            "keyword": entry.keyword,
            "normalized_keyword": entry.normalized_keyword,
            "enabled": bool(entry.enabled),
            "notes": entry.notes,
        }
        entry_snapshot = self._entry_payload(entry, classification)
        was_enabled = bool(entry.enabled)

        self.db.delete(entry)
        self.db.flush()

        mutation_detail = {
            "action": "delete",
            "entry_id": str(entry_id),
            "classification_id": classification.classification_id,
            "before": before,
        }
        mutation_hash = payload_fingerprint(
            {"source": "linkedin", "mutation": mutation_detail}
        )
        self.db.add(
            LinkedInKeywordMutationLog(
                actor=actor,
                csv_hash=mutation_hash,
                added_count=0,
                updated_count=0,
                disabled_count=1 if was_enabled else 0,
                mutation_source="inline",
                mutation_detail=mutation_detail,
            )
        )
        self.db.commit()
        return {
            "action": "delete",
            "entry": entry_snapshot,
            "deleted_entry_id": str(entry_id),
            "mutation_hash": mutation_hash,
            "enabled_counts": self._enabled_counts_by_classification(),
            "catalog_fingerprint": self.catalog_fingerprint(),
        }

    def catalog_fingerprint(self, *, for_update: bool = False) -> str:
        return read_keyword_catalog(
            self.db, source_site="linkedin", for_update=for_update,
        ).fingerprint

    def _enabled_counts_by_classification(self) -> dict[str, int]:
        rows = self.db.execute(
            select(
                SourceClassification.classification_id,
                func.count(LinkedInKeywordEntry.id),
            )
            .join(
                SourceClassification,
                SourceClassification.id
                == LinkedInKeywordEntry.source_classification_id,
            )
            .where(LinkedInKeywordEntry.enabled.is_(True))
            .group_by(SourceClassification.classification_id)
        ).all()
        return {
            str(classification_id): int(count or 0)
            for classification_id, count in sorted(rows)
        }

    def _parse_csv(
        self, csv_bytes: bytes
    ) -> tuple[list[tuple[int, dict[str, str]]], list[LinkedInKeywordCsvRowIssue]]:
        try:
            text = csv_bytes.decode("utf-8-sig")
        except UnicodeDecodeError:
            return [], [
                LinkedInKeywordCsvRowIssue(
                    0,
                    "file",
                    "CSV_ENCODING_INVALID",
                    "CSV must use UTF-8 encoding",
                )
            ]
        try:
            reader = csv.DictReader(io.StringIO(text, newline=""))
            header = tuple(reader.fieldnames or ())
            if len(set(header)) != len(header) or set(header) != set(
                LINKEDIN_KEYWORD_CSV_COLUMNS
            ):
                return [], [
                    LinkedInKeywordCsvRowIssue(
                        1,
                        "header",
                        "CSV_HEADER_INVALID",
                        "CSV header must contain the documented eight columns exactly once",
                    )
                ]
            rows: list[tuple[int, dict[str, str]]] = []
            for row in reader:
                if None in row:
                    return [], [
                        LinkedInKeywordCsvRowIssue(
                            reader.line_num,
                            "row",
                            "CSV_ROW_INVALID",
                            "CSV row has more values than the header",
                        )
                    ]
                normalized_row = {
                    column: str(row.get(column) or "")
                    for column in LINKEDIN_KEYWORD_CSV_COLUMNS
                }
                if not any(value.strip() for value in normalized_row.values()):
                    continue
                rows.append((reader.line_num, normalized_row))
            return rows, []
        except csv.Error:
            return [], [
                LinkedInKeywordCsvRowIssue(
                    0,
                    "file",
                    "CSV_PARSE_INVALID",
                    "CSV could not be parsed",
                )
            ]

    def _classification_by_identity(self) -> dict[str, SourceClassification]:
        return {
            str(row.classification_id): row
            for row in self.db.scalars(
                select(SourceClassification).where(
                    SourceClassification.source_site == "linkedin",
                    SourceClassification.is_top_level.is_(True),
                    SourceClassification.is_active.is_(True),
                )
            )
        }

    def _entry_state(self) -> dict[tuple[str, str], dict[str, Any]]:
        return {
            (classification.classification_id, entry.normalized_keyword): {
                "keyword": entry.keyword,
                "enabled": bool(entry.enabled),
                "notes": entry.notes,
            }
            for entry, classification in self.db.execute(
                select(LinkedInKeywordEntry, SourceClassification).join(
                    SourceClassification
                )
            )
        }

    @staticmethod
    def _current_enabled_counts(
        existing: dict[tuple[str, str], dict[str, Any]],
        classification_ids: tuple[str, ...],
    ) -> dict[str, int]:
        return {
            classification_id: sum(
                1
                for (owner, _), entry in existing.items()
                if owner == classification_id and entry["enabled"]
            )
            for classification_id in classification_ids
        }

    @classmethod
    def _resulting_enabled_counts(
        cls,
        *,
        existing: dict[tuple[str, str], dict[str, Any]],
        change_set: list[dict[str, Any]],
        classification_ids: tuple[str, ...],
    ) -> dict[str, int]:
        state = {
            identity: bool(entry["enabled"]) for identity, entry in existing.items()
        }
        for change in change_set:
            state[(change["classification_id"], change["normalized_keyword"])] = bool(
                change["enabled"]
            )
        return {
            classification_id: sum(
                1
                for (owner, _), enabled in state.items()
                if owner == classification_id and enabled
            )
            for classification_id in classification_ids
        }

    @staticmethod
    def _parse_enabled(value: str) -> bool | None:
        normalized = value.strip().casefold()
        if normalized == "true":
            return True
        if normalized == "false":
            return False
        return None

    @staticmethod
    def _diff_payload(change: dict[str, Any]) -> dict[str, Any]:
        return {
            key: value
            for key, value in change.items()
            if key != "source_classification_id"
        }

    @staticmethod
    def _entry_payload(
        entry: LinkedInKeywordEntry,
        classification: SourceClassification,
    ) -> dict[str, Any]:
        assert entry.updated_at is not None
        return {
            "id": str(entry.id),
            "classification_id": classification.classification_id,
            "classification_label": classification.label,
            "keyword": entry.keyword,
            "normalized_keyword": entry.normalized_keyword,
            "enabled": bool(entry.enabled),
            "notes": entry.notes,
            "updated_at": LinkedInKeywordCatalog._aware_utc(entry.updated_at),
            "last_new_job_ids": entry.last_new_job_ids,
            "last_duplicate_rate": entry.last_duplicate_rate,
            "last_run_at": (
                LinkedInKeywordCatalog._aware_utc(entry.last_run_at)
                if entry.last_run_at is not None
                else None
            ),
        }

    @staticmethod
    def _csv_value(value: Any) -> str:
        if value is None:
            return ""
        if isinstance(value, datetime):
            return LinkedInKeywordCatalog._aware_utc(value).isoformat()
        return str(value)

    @staticmethod
    def _token_hash(token: str) -> str:
        return hashlib.sha256(token.encode("utf-8")).hexdigest()

    @staticmethod
    def _validate_actor(actor: str) -> None:
        if not str(actor or "").strip():
            raise LinkedInKeywordCatalogError(
                "KEYWORD_ACTOR_INVALID", "Keyword catalog actor is required"
            )

    @staticmethod
    def _aware_utc(value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)


__all__ = [
    "LINKEDIN_KEYWORD_CSV_COLUMNS",
    "LINKEDIN_KEYWORD_ENABLED_LIMIT",
    "LinkedInKeywordCatalog",
    "LinkedInKeywordCatalogError",
    "LinkedInKeywordCsvPreview",
    "LinkedInKeywordCsvRowIssue",
    "normalize_linkedin_keyword",
]
