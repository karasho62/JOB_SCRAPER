from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.orm import Session

from app.models.source_classification import SourceClassification
from app.search.source_classification_labels import (
    is_raw_source_classification_label,
    resolve_source_classification_label,
)
from app.sources.registry import GENERIC_SOURCE_KEYS
from app.source_classifications.domain import (
    DiscoveredCatalog,
    SUPPORTED_SOURCE_SITES,
    is_source_qualified_classification_id,
    validate_executable_catalog,
)
from app.sources.seek.config import JOBSTREET_SG_CONFIG, SEEK_SITES
from app.utils.time import utc_now

if TYPE_CHECKING:
    from app.source_classifications.adapters import SourceClassificationAdapter

_REGISTRY_SUPPORTED_SOURCE_SITES = (
    frozenset(SUPPORTED_SOURCE_SITES) | frozenset(SEEK_SITES) | {"linkedin"}
)


@dataclass(frozen=True)
class ObservedSourceClassification:
    classification_id: str
    native_id: str
    label: str
    depth: int
    parent_classification_id: str | None = None
    query_metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SourceClassificationSyncResult:
    source_site: str
    observed_count: int
    created_count: int
    updated_count: int
    reactivated_count: int
    inactivated_count: int
    complete: bool


class SourceClassificationRegistry:
    """Owns ordinary current Source classifications and crawl-choice reads."""

    def __init__(self, db: Session) -> None:
        self.db = db

    def synchronize_catalog(
        self,
        catalog: DiscoveredCatalog,
        *,
        complete: bool,
        compiler: SourceClassificationAdapter,
    ) -> SourceClassificationSyncResult:
        validate_executable_catalog(catalog, compiler)
        node_identity = {
            node.node_key: node.classification_id
            for node in catalog.nodes
            if node.classification_id is not None
        }
        observations = tuple(
            ObservedSourceClassification(
                classification_id=node.classification_id,
                native_id=str(node.native_id),
                label=node.native_label,
                depth=node.depth,
                parent_classification_id=(
                    node_identity.get(node.parent_node_key)
                    if node.parent_node_key is not None
                    else None
                ),
                query_metadata={
                    "queryable": node.queryable,
                    "supports_exact": node.supports_exact,
                    "supports_subtree": node.supports_subtree,
                    **dict(node.source_metadata),
                },
            )
            for node in catalog.nodes
            if node.classification_id is not None
        )
        return self.synchronize(catalog.source_site, observations, complete=complete)

    def _locked_rows(
        self, source_site: str, identities: set[str] | None,
    ) -> dict[str, SourceClassification]:
        if identities is not None and not identities:
            return {}
        statement = select(SourceClassification).where(SourceClassification.source_site == source_site)
        if identities is not None:
            statement = statement.where(SourceClassification.classification_id.in_(sorted(identities)))
        rows = self.db.scalars(
            statement.order_by(SourceClassification.classification_id)
            .with_for_update(key_share=True)
            .execution_options(populate_existing=True)
        )
        return {str(row.classification_id): row for row in rows}

    def _create_missing(
        self,
        source_site: str,
        observations: Sequence[ObservedSourceClassification],
        existing: dict[str, SourceClassification],
        now: datetime,
        *,
        complete: bool = True,
    ) -> set[str]:
        missing = {item.classification_id: item for item in observations if item.classification_id not in existing}
        if not missing:
            return set()
        values: list[dict[str, Any]] = [
            {
                "source_site": source_site, "classification_id": item.classification_id,
                "native_id": item.native_id,
                "label": (
                    item.label
                    if complete
                    else resolve_source_classification_label(
                        item.classification_id, item.label
                    )
                ),
                "depth": item.depth,
                "is_top_level": item.depth == 0, "is_active": True,
                "query_metadata": dict(item.query_metadata),
                "first_observed_at": now, "last_observed_at": now,
            }
            for item in (missing[key] for key in sorted(missing))
        ]
        if self.db.get_bind().dialect.name == "postgresql":
            # Two workers can discover the same path before either INSERT.
            # Acquire new identities in a consistent order and read the winner
            # after the conflict, without rolling back the containing Job.
            statement = postgres_insert(SourceClassification).on_conflict_do_nothing(
                index_elements=["source_site", "classification_id"]
            ).returning(SourceClassification)
            rows = self.db.scalars(statement, values).all()
        else:
            rows = [SourceClassification(**value) for value in values]
            self.db.add_all(rows)
            self.db.flush()
        created = {str(row.classification_id): row for row in rows}
        existing.update(created)
        conflicts = missing.keys() - created.keys()
        if conflicts:
            existing.update(self._locked_rows(source_site, conflicts))
        return set(created)

    def synchronize(
        self,
        source_site: str,
        observed_classifications: Iterable[ObservedSourceClassification],
        *,
        complete: bool,
    ) -> SourceClassificationSyncResult:
        observations = tuple(observed_classifications)
        self._validate(source_site, observations)
        # Only a complete catalog may retire unobserved entries. A crawl
        # observes one or more paths and never needs the rest of the catalog.
        self.db.flush()
        observed_ids = {item.classification_id for item in observations}
        existing = self._locked_rows(source_site, None if complete else observed_ids)
        created_identities = self._create_missing(
            source_site,
            observations,
            existing,
            utc_now(),
            complete=complete,
        )
        now = utc_now()
        updated = reactivated = 0

        for item in observations:
            if item.classification_id in created_identities:
                continue
            row = existing[item.classification_id]
            query_metadata = dict(item.query_metadata)
            next_label = item.label
            if not complete:
                query_metadata = {
                    **dict(row.query_metadata or {}),
                    **query_metadata,
                }
                # Partial ingest observations must never clobber an authoritative
                # label with a raw numeric/ID fallback.
                if is_raw_source_classification_label(item.classification_id, item.label):
                    next_label = resolve_source_classification_label(
                        item.classification_id,
                        item.label,
                        row.label,
                    )
            changed = (
                row.native_id != item.native_id
                or row.label != next_label
                or row.depth != item.depth
                or row.query_metadata != query_metadata
            )
            if not row.is_active:
                row.is_active = True
                reactivated += 1
            row.native_id = item.native_id
            row.label = next_label
            row.depth = item.depth
            row.is_top_level = item.depth == 0
            row.query_metadata = query_metadata
            row.last_observed_at = now
            if changed:
                updated += 1

        self.db.flush()
        for item in observations:
            row = existing[item.classification_id]
            parent = (
                existing[item.parent_classification_id]
                if item.parent_classification_id is not None
                else None
            )
            if row.parent_id != (parent.id if parent is not None else None):
                row.parent = cast(Any, parent)
                if item.classification_id not in created_identities:
                    updated += 1

        inactivated = 0
        if complete:
            for row in existing.values():
                if (
                    (row.is_top_level or source_site == "offertoday")
                    and row.is_active
                    and row.classification_id not in observed_ids
                ):
                    row.is_active = False
                    inactivated += 1
        self.db.flush()
        return SourceClassificationSyncResult(
            source_site=source_site,
            observed_count=len(observations),
            created_count=len(created_identities),
            updated_count=updated,
            reactivated_count=reactivated,
            inactivated_count=inactivated,
            complete=complete,
        )

    def observe_path(
        self,
        job_id: object,
        source_site: str,
        captured_path: Sequence[ObservedSourceClassification],
    ) -> SourceClassificationSyncResult:
        del job_id
        return self.synchronize(source_site, captured_path, complete=False)

    def observe_paths(
        self, job_id: object, source_site: str, paths: Iterable[Sequence[ObservedSourceClassification]],
    ) -> None:
        """Validate each path before sharing its common ancestors across this Job."""
        merged = {}
        for path in paths:
            self._validate(source_site, path)
            for node in path:
                merged[node.classification_id] = node
        if merged:
            self.observe_path(job_id, source_site, tuple(merged.values()))

    def list_top_level(
        self,
        source_site: str,
        *,
        active_only: bool = True,
    ) -> tuple[SourceClassification, ...]:
        statement = select(SourceClassification).where(
            SourceClassification.source_site == source_site,
            SourceClassification.is_top_level.is_(True),
        )
        if active_only:
            statement = statement.where(SourceClassification.is_active.is_(True))
        return tuple(
            self.db.scalars(
                statement.order_by(
                    SourceClassification.label,
                    SourceClassification.classification_id,
                )
            )
        )

    def list_all(
        self,
        *,
        source_site: str | None = None,
        active_only: bool = False,
    ) -> tuple[SourceClassification, ...]:
        statement = select(SourceClassification)
        if source_site is not None:
            statement = statement.where(SourceClassification.source_site == source_site)
        if active_only:
            statement = statement.where(SourceClassification.is_active.is_(True))
        return tuple(
            self.db.scalars(
                statement.order_by(
                    SourceClassification.source_site,
                    SourceClassification.depth,
                    SourceClassification.classification_id,
                )
            )
        )

    @staticmethod
    def _validate(
        source_site: str,
        observations: Sequence[ObservedSourceClassification],
    ) -> None:
        if source_site not in _REGISTRY_SUPPORTED_SOURCE_SITES:
            raise ValueError(f"Unsupported Source {source_site}")
        identities = {item.classification_id for item in observations}
        if len(identities) != len(observations):
            raise ValueError("Source classification observations contain duplicates")
        for item in observations:
            if not is_source_qualified_classification_id(
                item.classification_id,
                source_site,
            ):
                raise ValueError(
                    "Source classification identity is not source-qualified"
                )
            if not item.native_id.strip() or not item.label.strip() or item.depth < 0:
                raise ValueError("Source classification observation is malformed")
            if item.depth == 0 and item.parent_classification_id is not None:
                raise ValueError("Top-level Source classification cannot have a parent")
            if item.depth > 0 and item.parent_classification_id not in identities:
                raise ValueError("Child Source classification parent is missing")


def build_source_classification_adapters() -> dict[str, SourceClassificationAdapter]:
    """Build the discovery/query adapters used by the ordinary registry."""
    from app.source_classifications.adapters import (
        CTgoodjobsSourceClassificationAdapter,
        GenericSourceClassificationAdapter,
        JobsDBSourceClassificationAdapter,
        LinkedInSourceClassificationAdapter,
        OfferTodaySourceClassificationAdapter,
        SeekSourceClassificationAdapter,
    )

    adapters: tuple[SourceClassificationAdapter, ...] = (
        JobsDBSourceClassificationAdapter(),
        SeekSourceClassificationAdapter(JOBSTREET_SG_CONFIG),
        CTgoodjobsSourceClassificationAdapter(),
        OfferTodaySourceClassificationAdapter(live_discovery=True),
        LinkedInSourceClassificationAdapter(),
        *(
            GenericSourceClassificationAdapter(source_key)
            for source_key in GENERIC_SOURCE_KEYS
        ),
    )
    return {adapter.source_site: adapter for adapter in adapters}


def synchronize_source_classification_adapters(
    db: Session,
    adapters: Iterable[SourceClassificationAdapter],
) -> dict[str, SourceClassificationSyncResult | str]:
    """Refresh every Source independently; one failed Source cannot stale the rest."""

    results: dict[str, SourceClassificationSyncResult | str] = {}
    registry = SourceClassificationRegistry(db)
    for adapter in adapters:
        source_site = str(getattr(adapter, "source_site", ""))
        try:
            with db.begin_nested():
                catalog = adapter.discover()
                results[source_site] = registry.synchronize_catalog(
                    catalog,
                    complete=True,
                    compiler=adapter,
                )
        except Exception as exc:
            results[source_site] = type(exc).__name__
    return results
