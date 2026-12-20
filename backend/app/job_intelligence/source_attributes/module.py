from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Literal, cast, overload
from uuid import UUID, uuid4

from sqlalchemy import Connection, literal, select
from sqlalchemy.orm import Session, joinedload

from app.job_intelligence.foundation import normalized_content_hash
from app.job_intelligence.source_attributes.recapture import ConfirmedOrder
from app.job_intelligence.source_attributes.contracts import (
    EmploymentTypeView,
    ProjectionResult,
    SourceClassificationNodeView,
    SourceClassificationPathView,
    SourceEmploymentLabelEvidence,
    SourceEmploymentLabelView,
    SourceJobAttributeEvidence,
    SourceJobAttributesView,
)
from app.models.job import Job
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
    JobSourceEmploymentLabel,
)
from app.utils.run_metrics import increment


EMPLOYMENT_TYPE_SEEDS = (
    ("full_time", "Full-time", 1),
    ("part_time", "Part-time", 2),
    ("permanent", "Permanent", 3),
    ("contract", "Contract", 4),
    ("temporary", "Temporary", 5),
    ("internship", "Internship", 6),
    ("freelance", "Freelance", 7),
)


class EmploymentTypeRegistryError(RuntimeError):
    """Raised when the governed Employment Type registry cannot converge."""


@dataclass(frozen=True, slots=True)
class EmploymentTypeRegistrySyncResult:
    inserted_codes: tuple[str, ...]
    updated_codes: tuple[str, ...]
    unchanged_codes: tuple[str, ...]
    unknown_codes: tuple[str, ...]


def reconcile_employment_type_registry(
    connection: Connection,
    *,
    allow_unknown_codes: bool = True,
) -> EmploymentTypeRegistrySyncResult:
    """Converge governed rows without committing the caller's transaction."""

    table = EmploymentType.__table__
    canonical = {
        code: {"code": code, "label": label, "sort_order": sort_order}
        for code, label, sort_order in EMPLOYMENT_TYPE_SEEDS
    }
    rows = {
        row["code"]: dict(row)
        for row in connection.execute(
            select(table.c.code, table.c.label, table.c.sort_order).with_for_update()
        ).mappings()
    }
    unknown_codes = tuple(sorted(set(rows) - set(canonical)))
    if unknown_codes and not allow_unknown_codes:
        raise EmploymentTypeRegistryError(
            "Employment Type registry contains unknown codes: "
            + ", ".join(unknown_codes)
        )

    canonical_labels = {item["label"] for item in canonical.values()}
    canonical_orders = {item["sort_order"] for item in canonical.values()}
    blocking_unknown_codes = tuple(
        code
        for code in unknown_codes
        if rows[code]["label"] in canonical_labels
        or rows[code]["sort_order"] in canonical_orders
    )
    if blocking_unknown_codes:
        raise EmploymentTypeRegistryError(
            "Unknown Employment Type rows occupy canonical labels or ordering: "
            + ", ".join(blocking_unknown_codes)
        )

    inserted_codes = tuple(code for code in canonical if code not in rows)
    updated_codes = tuple(
        code
        for code, expected in canonical.items()
        if code in rows
        and (
            rows[code]["label"] != expected["label"]
            or rows[code]["sort_order"] != expected["sort_order"]
        )
    )
    unchanged_codes = tuple(
        code
        for code, expected in canonical.items()
        if code in rows
        and rows[code]["label"] == expected["label"]
        and rows[code]["sort_order"] == expected["sort_order"]
    )

    if updated_codes:
        occupied_labels = {row["label"] for row in rows.values()}
        occupied_orders = {row["sort_order"] for row in rows.values()}
        next_temporary_order = max((*occupied_orders, *canonical_orders), default=0) + 1
        token = uuid4().hex[:12]
        for index, code in enumerate(updated_codes):
            temporary_label = f"__registry_sync_{token}_{index}"
            while temporary_label in occupied_labels:
                token = uuid4().hex[:12]
                temporary_label = f"__registry_sync_{token}_{index}"
            while next_temporary_order in occupied_orders:
                next_temporary_order += 1
            connection.execute(
                table.update()
                .where(table.c.code == code)
                .values(
                    label=temporary_label,
                    sort_order=next_temporary_order,
                )
            )
            occupied_labels.add(temporary_label)
            occupied_orders.add(next_temporary_order)
            next_temporary_order += 1

    if inserted_codes:
        connection.execute(
            table.insert(),
            [canonical[code] for code in inserted_codes],
        )
    for code in updated_codes:
        connection.execute(
            table.update().where(table.c.code == code).values(**canonical[code])
        )

    verified_rows = {
        row["code"]: dict(row)
        for row in connection.execute(
            select(table.c.code, table.c.label, table.c.sort_order)
        ).mappings()
    }
    mismatched_codes = tuple(
        code for code, expected in canonical.items() if verified_rows.get(code) != expected
    )
    if mismatched_codes:
        raise EmploymentTypeRegistryError(
            "Employment Type registry did not converge: "
            + ", ".join(mismatched_codes)
        )

    return EmploymentTypeRegistrySyncResult(
        inserted_codes=inserted_codes,
        updated_codes=updated_codes,
        unchanged_codes=unchanged_codes,
        unknown_codes=unknown_codes,
    )


_LABEL_OVERFLOW = "_employment_fields_v1"


def _employment_storage(evidence: SourceEmploymentLabelEvidence) -> dict[str, Any]:
    """Keep long source terms intact without widening the indexed lookup column.

    Only the four 255-character projection fields need this representation.
    Mapping and the evidence hash always use the full original text. The JSON
    extension lives on the same evidence row and is not public provenance.
    """
    fields = {
        "raw_code": evidence.raw_code,
        "raw_label": evidence.raw_label,
        "normalized_lookup_key": evidence.normalized_lookup_key,
        "mapping_id": evidence.mapping_id,
    }
    provenance = evidence.provenance.to_payload()
    overflow = {k: v for k, v in fields.items() if v is not None and len(v) > 255}
    if overflow:
        provenance[_LABEL_OVERFLOW] = overflow
        for key, value in overflow.items():
            fields[key] = f"<long:{normalized_content_hash(value)}>"
    return {**fields, "provenance": provenance}


def _employment_view(label: JobSourceEmploymentLabel) -> SourceEmploymentLabelView:
    provenance = dict(label.provenance or {})
    overflow = provenance.pop(_LABEL_OVERFLOW, {})
    return SourceEmploymentLabelView(
        id=cast(UUID, label.id),
        source_order=int(label.source_order or 0),
        raw_code=overflow.get("raw_code", label.raw_code),
        raw_label=overflow.get("raw_label", label.raw_label),
        normalized_lookup_key=overflow.get("normalized_lookup_key", label.normalized_lookup_key),
        mapped_type_code=label.mapped_type_code,
        mapping_id=overflow.get("mapping_id", label.mapping_id),
        provenance=provenance,
    )


class SourceJobAttributes:
    def __init__(self, db: Session) -> None:
        self.db = db

    @overload
    def project(
        self, job_id: UUID, evidence: SourceJobAttributeEvidence, *, load_view: Literal[True] = True,
        retain_unchanged: bool = False, confirmed_order: ConfirmedOrder | None = None,
    ) -> ProjectionResult: ...

    @overload
    def project(
        self, job_id: UUID, evidence: SourceJobAttributeEvidence, *, load_view: Literal[False],
        retain_unchanged: bool = False, confirmed_order: ConfirmedOrder | None = None,
    ) -> None: ...

    def project(
        self, job_id: UUID, evidence: SourceJobAttributeEvidence, *, load_view: bool = True,
        retain_unchanged: bool = False, confirmed_order: ConfirmedOrder | None = None,
    ) -> ProjectionResult | None:
        """Serialize writers on the Job. Ingest callers need no read-back of the view."""
        owner = self.db.execute(
            select(Job.source_site).where(Job.id == job_id).with_for_update()
        ).one_or_none()
        if owner is None:
            raise ValueError(f"Job {job_id} does not exist")
        if owner.source_site != evidence.source_site:
            raise ValueError(
                "Source Job Attribute evidence Source does not match its Job"
            )
        self._validate_evidence(evidence)

        payload = evidence.to_payload()
        evidence_hash = normalized_content_hash(payload)
        # A prior read in this Session may predate a concurrent writer's
        # commit. Compare the current hash only after obtaining the Job lock.
        projection = self.db.get(JobSourceAttributeProjection, job_id, populate_existing=True)
        if projection is not None:
            unchanged = projection.evidence_hash == evidence_hash
            if (
                not unchanged and retain_unchanged
                and projection.source_site == evidence.source_site
                and self._matches_previous_observation(
                    job_id, payload, str(projection.evidence_hash), confirmed_order,
                )
            ):
                increment("recaptured_evidence_matches")
                unchanged = True
            if unchanged:
                return ProjectionResult(changed=False, view=self.get(job_id)) if load_view else None

        if projection is None:
            projection = JobSourceAttributeProjection(
                job_id=cast(Any, job_id),
                source_site=evidence.source_site,
                evidence_hash=evidence_hash,
            )
            self.db.add(projection)
        else:
            projection.evidence_hash = evidence_hash
            self._delete_current_projection(job_id)

        for path_evidence in evidence.classification_paths:
            path = JobSourceClassificationPath(
                id=cast(Any, uuid4()),
                job_id=cast(Any, job_id),
                source_site=evidence.source_site,
                source_order=path_evidence.source_order,
                path_fingerprint=normalized_content_hash(
                    [node.source_classification_id for node in path_evidence.nodes]
                ),
                is_primary=path_evidence.source_declared_primary,
                primary_basis=path_evidence.primary_basis,
                provenance=path_evidence.provenance.to_payload(),
                captured_at=path_evidence.provenance.captured_at,
            )
            path.nodes = cast(
                Any,
                [
                    JobSourceClassificationPathNode(
                        id=cast(Any, uuid4()),
                        source_site=evidence.source_site,
                        source_position=node.source_position,
                        native_depth=node.native_depth,
                        source_classification_id=node.source_classification_id,
                        native_id=node.native_id,
                        label=node.label,
                    )
                    for node in path_evidence.nodes
                ],
            )
            self.db.add(path)

        evidence_by_type: dict[str, list[UUID]] = defaultdict(list)
        provenance_by_type: dict[str, dict] = {}
        for label_evidence in evidence.employment_labels:
            label_id = uuid4()
            label = JobSourceEmploymentLabel(
                id=cast(Any, label_id),
                job_id=cast(Any, job_id),
                source_site=evidence.source_site,
                source_order=label_evidence.source_order,
                mapped_type_code=label_evidence.mapped_type_code,
                captured_at=label_evidence.provenance.captured_at,
                **_employment_storage(label_evidence),
            )
            self.db.add(label)
            if label_evidence.mapped_type_code is not None:
                evidence_by_type[label_evidence.mapped_type_code].append(label_id)
                provenance_by_type[
                    label_evidence.mapped_type_code
                ] = label_evidence.provenance.to_payload()

        for type_code, evidence_ids in evidence_by_type.items():
            self.db.add(
                JobEmploymentType(
                    job_id=cast(Any, job_id),
                    employment_type_code=type_code,
                    evidence_label_ids=[str(item) for item in evidence_ids],
                    provenance=provenance_by_type[type_code],
                )
            )

        self.db.flush()
        return ProjectionResult(changed=True, view=self.get(job_id)) if load_view else None

    def _matches_previous_observation(
        self, job_id: UUID, payload: dict[str, Any], previous_hash: str,
        confirmed_order: ConfirmedOrder | None = None,
    ) -> bool:
        """Compare the complete incoming evidence at the original observation times.

        The Job is locked. Only the detached comparison payload may be edited.
        One confirmed Labour Department order may also have a new opaque URL
        parameter. If any other fact or provenance differs, persist the untouched
        evidence object and the hash computed before this call.
        """
        paths = JobSourceClassificationPath
        labels = JobSourceEmploymentLabel
        if not payload["classification_paths"] and not payload["employment_labels"]:
            return False
        # Only confirmed job cards need the previously captured reference. All
        # other observations retain the cheaper timestamp-only comparison.
        clocks = self.db.execute(
            select(
                literal("classification_paths"), paths.source_order,
                paths.provenance if confirmed_order else paths.provenance["captured_at"].as_string(),
            ).where(paths.job_id == job_id).union_all(
                select(
                    literal("employment_labels"), labels.source_order,
                    labels.provenance if confirmed_order else labels.provenance["captured_at"].as_string(),
                ).where(labels.job_id == job_id)
            )
        )
        previous = {(group, order): stamp for group, order, stamp in clocks}
        for group in ("classification_paths", "employment_labels"):
            for item in payload[group]:
                stamp = previous.pop((group, item["source_order"]), None)
                if confirmed_order:
                    provenance = item["provenance"]
                    if not isinstance(stamp, dict) or not confirmed_order.match_reference(provenance, stamp):
                        return False
                    provenance["evidence_refs"] = stamp["evidence_refs"]
                    stamp = stamp.get("captured_at")
                if not isinstance(stamp, str) or not stamp:
                    return False
                item["provenance"]["captured_at"] = stamp
        return not previous and normalized_content_hash(payload) == previous_hash

    def get(self, job_id: UUID) -> SourceJobAttributesView:
        projection = self.db.get(
            JobSourceAttributeProjection, job_id, populate_existing=True,
        )
        if projection is None:
            raise ValueError(f"Job {job_id} has no Source Job Attributes")

        paths = (
            self.db.query(JobSourceClassificationPath)
            .options(joinedload(JobSourceClassificationPath.nodes))
            .filter(JobSourceClassificationPath.job_id == job_id)
            .order_by(JobSourceClassificationPath.source_order)
            .all()
        )
        labels = (
            self.db.query(JobSourceEmploymentLabel)
            .filter(JobSourceEmploymentLabel.job_id == job_id)
            .order_by(JobSourceEmploymentLabel.source_order)
            .all()
        )
        employment_types = (
            self.db.query(EmploymentType)
            .join(
                JobEmploymentType,
                JobEmploymentType.employment_type_code == EmploymentType.code,
            )
            .filter(JobEmploymentType.job_id == job_id)
            .order_by(EmploymentType.sort_order)
            .all()
        )
        return SourceJobAttributesView(
            job_id=job_id,
            source_site=str(projection.source_site or ""),
            evidence_hash=str(projection.evidence_hash or ""),
            source_classification_paths=tuple(self._path_view(path) for path in paths),
            employment_types=tuple(
                EmploymentTypeView(
                    code=str(item.code or ""),
                    label=str(item.label or ""),
                    sort_order=int(item.sort_order or 0),
                )
                for item in employment_types
            ),
            source_employment_labels=tuple(_employment_view(label) for label in labels),
        )

    def build_filters(
        self,
        query,
        *,
        source_classification_ids: list[str] | tuple[str, ...] = (),
        employment_type_codes: list[str] | tuple[str, ...] = (),
    ):
        classification_ids = tuple(
            dict.fromkeys(
                str(value).strip()
                for value in source_classification_ids
                if str(value).strip()
            )
        )
        type_codes = tuple(
            dict.fromkeys(
                str(value).strip()
                for value in employment_type_codes
                if str(value).strip()
            )
        )
        if classification_ids:
            query = query.filter(
                Job.source_classification_paths.any(
                    JobSourceClassificationPath.nodes.any(
                        JobSourceClassificationPathNode.source_classification_id.in_(
                            classification_ids
                        )
                    )
                )
            )
        if type_codes:
            query = query.filter(
                Job.employment_type_assignments.any(
                    JobEmploymentType.employment_type_code.in_(type_codes)
                )
            )
        return query

    def _delete_current_projection(self, job_id: UUID) -> None:
        self.db.query(JobSourceClassificationPath).filter(
            JobSourceClassificationPath.job_id == job_id
        ).delete(synchronize_session=False)
        self.db.query(JobSourceEmploymentLabel).filter(
            JobSourceEmploymentLabel.job_id == job_id
        ).delete(synchronize_session=False)
        self.db.query(JobEmploymentType).filter(
            JobEmploymentType.job_id == job_id
        ).delete(synchronize_session=False)

    @staticmethod
    def _validate_evidence(evidence: SourceJobAttributeEvidence) -> None:
        primary_paths = 0
        source_prefix = f"{evidence.source_site}:"
        for path in evidence.classification_paths:
            if path.source_declared_primary:
                primary_paths += 1
                if not str(path.primary_basis or "").strip():
                    raise ValueError("Primary path requires a non-empty basis")
            elif path.primary_basis is not None:
                raise ValueError("Non-primary path must not provide a primary basis")
            for node in path.nodes:
                if not node.source_classification_id.startswith(source_prefix) or len(
                    node.source_classification_id
                ) == len(source_prefix):
                    raise ValueError(
                        "Classification node identity does not belong to "
                        f"{evidence.source_site}"
                    )
        if primary_paths > 1:
            raise ValueError("Source Job Attribute evidence has multiple Primary paths")

    def _path_view(
        self,
        path: JobSourceClassificationPath,
    ) -> SourceClassificationPathView:
        path_nodes = cast(list[JobSourceClassificationPathNode], path.nodes or ())
        return SourceClassificationPathView(
            id=cast(UUID, path.id),
            source_order=int(path.source_order or 0),
            nodes=tuple(
                SourceClassificationNodeView(
                    source_position=int(node.source_position or 0),
                    native_depth=int(node.native_depth or 0),
                    source_classification_id=str(node.source_classification_id or ""),
                    native_id=str(node.native_id or ""),
                    label=str(node.label or ""),
                )
                for node in path_nodes
            ),
            is_primary=bool(path.is_primary),
            primary_basis=path.primary_basis,
            provenance=dict(path.provenance or {}),
        )
