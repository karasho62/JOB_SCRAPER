from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from functools import cached_property, lru_cache
import math
import re
from threading import RLock
import time
from typing import Any, Mapping, Sequence, cast
from uuid import UUID
import weakref

from sqlalchemy import event, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
import uuid

from app.job_intelligence.current_taxonomies.contracts import (
    CurrentJobSkillInput,
    ReplaceCurrentJobSkillsCommand,
)
from app.job_intelligence.current_taxonomies.normalization import (
    normalize_exact_skill_key,
    normalize_skill_text,
)
from app.job_intelligence.current_taxonomies.store import CurrentTaxonomyStore
from app.job_intelligence.current_taxonomies.skill_curation import (
    get_prompt_curation_terms,
    get_technical_hint_keywords,
    resolve_skill_curation,
)
from app.job_intelligence.foundation import normalized_content_hash
from app.models.current_taxonomy import (
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.services.job_role_mode import (
    ROLE_MODE_PRODUCT_BA_SUPPORT,
    build_role_mode_guidance,
)
from app.utils.time import utc_now


_SKILL_TAXONOMY_CACHE_TTL_SECONDS = 60.0
_SKILL_TAXONOMY_CACHE_LOCK = RLock()
_SKILL_TAXONOMY_CACHE: weakref.WeakKeyDictionary[
    object, "_CachedSkillTaxonomySnapshot"
] = weakref.WeakKeyDictionary()
_PRODUCT_BA_SUPPORT_SKILL_HINTS = frozenset(
    {
        "jira",
        "confluence",
        "excel",
        "sql",
        "tableau",
        "power bi",
        "salesforce",
        "sap",
        "servicenow",
        "zendesk",
        "figma",
        "notion",
        "miro",
        "asana",
        "trello",
        "hubspot",
        "dynamics",
        "sharepoint",
        "looker",
        "google analytics",
        "scrum",
        "kanban",
        "crm",
        "erp",
        "bi",
        "product",
        "support",
    }
)


@dataclass(frozen=True)
class _SkillNodeEntry:
    code: str
    parent_code: str | None
    label: str
    formatted: str
    is_assignable: bool
    sort_order: int


@dataclass(frozen=True)
class _CachedSkillTaxonomySnapshot:
    categories: tuple[str, ...]
    technologies: tuple[str, ...]
    skill_nodes: tuple[_SkillNodeEntry, ...]
    skill_by_code: Mapping[str, _SkillNodeEntry]
    skills_by_parent: Mapping[str, tuple[str, ...]]
    assignable_skill_codes: tuple[str, ...]
    exact_skill_map: Mapping[str, str]
    short_matchers: tuple[tuple[str, re.Pattern[str], str], ...]
    long_by_prefix: Mapping[str, tuple[tuple[str, str], ...]]
    created_monotonic: float

    def _role_codes(self, hints: frozenset[str]) -> tuple[str, ...]:
        names = tuple(hint for hint in hints if len(hint) >= 3)
        codes = tuple(hint for hint in hints if len(hint) >= 4)
        matched = []
        for entry in self.skill_nodes:
            label = normalize_exact_skill_key(entry.label)
            code = entry.code.casefold()
            if (
                label in hints
                or any(hint in label for hint in names)
                or any(hint in code for hint in codes)
            ):
                matched.append(entry.code)
        return tuple(matched)

    @cached_property
    def product_codes(self) -> tuple[str, ...]:
        return self._role_codes(_PRODUCT_BA_SUPPORT_SKILL_HINTS)

    @cached_property
    def technical_codes(self) -> tuple[str, ...]:
        return self._role_codes(get_technical_hint_keywords())


def _resolve_cache_engine(db: Session) -> object | None:
    bind = db.get_bind()
    if bind is None:
        return None
    return getattr(bind, "engine", bind)


def invalidate_skill_taxonomy_cache(bind: object | None = None) -> None:
    """Clear cached skill taxonomy snapshots globally or for one SQLAlchemy bind."""
    with _SKILL_TAXONOMY_CACHE_LOCK:
        if bind is None:
            _SKILL_TAXONOMY_CACHE.clear()
            return
        engine = getattr(bind, "engine", bind)
        _SKILL_TAXONOMY_CACHE.pop(engine, None)


_SKILL_TAXONOMY_MUTATION_MODELS = (
    CurrentTaxonomyNodeRecord,
    CurrentTaxonomyAliasRecord,
)


def _session_has_taxonomy_changes(session: Session) -> bool:
    return any(
        isinstance(obj, _SKILL_TAXONOMY_MUTATION_MODELS)
        for group in (session.new, session.dirty, session.deleted)
        for obj in group
    )


@event.listens_for(Session, "before_flush")
def _mark_skill_taxonomy_dirty(session: Session, _flush_context, _instances) -> None:
    if _session_has_taxonomy_changes(session):
        session.info["_skill_taxonomy_dirty"] = True
        invalidate_skill_taxonomy_cache(session.get_bind())


@event.listens_for(Session, "after_commit")
def _invalidate_skill_taxonomy_on_commit(session: Session) -> None:
    if session.info.pop("_skill_taxonomy_dirty", False):
        invalidate_skill_taxonomy_cache(session.get_bind())


@event.listens_for(Session, "after_rollback")
def _clear_skill_taxonomy_dirty_on_rollback(session: Session) -> None:
    if session.info.pop("_skill_taxonomy_dirty", False):
        invalidate_skill_taxonomy_cache(session.get_bind())


def _normalize_job_scan_text(job_text: str) -> str:
    text = normalize_skill_text(job_text).casefold()
    text = re.sub(r"[^a-z0-9+#./\-\s\u4e00-\u9fff\u3400-\u4dbf]+", " ", text)
    text = re.sub(r"\s*([+#./-])\s*", r"\1", text)
    return re.sub(r"\s+", " ", text).strip()


def _compile_short_key_pattern(key: str) -> re.Pattern[str]:
    left = r"(?<![a-z0-9.])" if key[0].isalnum() else r"(?<![a-z0-9])"
    return re.compile(rf"{left}{re.escape(key)}(?![a-z0-9+#])")


@lru_cache(maxsize=1)
def _curation_keys(terms: tuple[str, ...]) -> tuple[tuple[str, str], ...]:
    """Only the configured terms are shared. Never retain a job or its text."""
    return tuple((term, normalize_exact_skill_key(term)) for term in terms)


def _sanitize_confidence(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if not isinstance(value, (int, float, str)):
        return None
    try:
        parsed = float(value)
    except ValueError:
        return None
    if not math.isfinite(parsed):
        return None
    return max(0.0, min(1.0, parsed))


def _display_label(labels: Mapping[str, object]) -> str:
    for key in ("en", "en_HK", "zh_HK", "zh"):
        value = str(labels.get(key) or "").strip()
        if value:
            return value
    return next(
        (str(value).strip() for value in labels.values() if str(value).strip()),
        "",
    )


class CurrentSkillEnrichment:
    """Build Skill prompt context and persist governed Skill evidence."""

    def __init__(self, db: Session) -> None:
        self.db = db
        self.store = CurrentTaxonomyStore(db)

    def _get_taxonomy_snapshot(self) -> _CachedSkillTaxonomySnapshot:
        engine = _resolve_cache_engine(self.db)
        now_monotonic = time.monotonic()
        if engine is not None:
            with _SKILL_TAXONOMY_CACHE_LOCK:
                cached = _SKILL_TAXONOMY_CACHE.get(engine)
                if (
                    cached is not None
                    and (now_monotonic - cached.created_monotonic)
                    < _SKILL_TAXONOMY_CACHE_TTL_SECONDS
                ):
                    return cached

        nodes = tuple(
            self.db.scalars(
                select(CurrentTaxonomyNodeRecord)
                .where(
                    CurrentTaxonomyNodeRecord.taxonomy == "skill",
                    CurrentTaxonomyNodeRecord.is_active.is_(True),
                )
                .order_by(
                    CurrentTaxonomyNodeRecord.sort_order,
                    CurrentTaxonomyNodeRecord.code,
                )
            )
        )
        aliases = tuple(
            self.db.scalars(
                select(CurrentTaxonomyAliasRecord)
                .where(CurrentTaxonomyAliasRecord.taxonomy == "skill")
                .order_by(
                    CurrentTaxonomyAliasRecord.node_code,
                    CurrentTaxonomyAliasRecord.alias,
                )
            )
        )

        categories: list[str] = []
        technologies: list[str] = []
        skill_nodes: list[_SkillNodeEntry] = []
        assignable_nodes: list[CurrentTaxonomyNodeRecord] = []
        assignable_skill_codes: list[str] = []
        skills_by_parent_lists: dict[str, list[str]] = {}

        for node in nodes:
            node_code = str(node.code or "")
            label = _display_label(node.labels or {})
            if node.level == "category":
                categories.append(label)
            elif node.level == "technology":
                technologies.append(label)
            elif node.level == "skill":
                entry = _SkillNodeEntry(
                    code=node_code,
                    parent_code=node.parent_code,
                    label=label,
                    formatted=f"{node_code}: {label}",
                    is_assignable=bool(node.is_assignable),
                    sort_order=int(node.sort_order or 0),
                )
                skill_nodes.append(entry)
                if node.parent_code:
                    skills_by_parent_lists.setdefault(node.parent_code, []).append(
                        node_code
                    )
                if node.is_assignable:
                    assignable_skill_codes.append(node_code)
                    assignable_nodes.append(node)

        exact: dict[str, str] = {}
        assignable_code_set = set(assignable_skill_codes)
        for node in sorted(assignable_nodes, key=lambda item: str(item.code or "")):
            node_code = str(node.code or "")
            for value in (node_code, *(node.labels or {}).values()):
                key = normalize_exact_skill_key(value)
                if key:
                    exact.setdefault(key, node_code)
        for alias in aliases:
            if alias.node_code not in assignable_code_set:
                continue
            key = normalize_exact_skill_key(alias.normalized_alias or alias.alias)
            if key:
                exact.setdefault(key, alias.node_code)

        short_matchers: list[tuple[str, re.Pattern[str], str]] = []
        long_by_prefix: dict[str, list[tuple[str, str]]] = {}
        for key, code in exact.items():
            if not key:
                continue
            if len(key) <= 3:
                short_matchers.append((key, _compile_short_key_pattern(key), code))
            else:
                long_by_prefix.setdefault(key[:4], []).append((key, code))

        snapshot = _CachedSkillTaxonomySnapshot(
            categories=tuple(categories),
            technologies=tuple(technologies),
            skill_nodes=tuple(skill_nodes),
            skill_by_code={entry.code: entry for entry in skill_nodes},
            skills_by_parent={
                parent: tuple(codes) for parent, codes in skills_by_parent_lists.items()
            },
            assignable_skill_codes=tuple(assignable_skill_codes),
            exact_skill_map=exact,
            short_matchers=tuple(short_matchers),
            long_by_prefix={key: tuple(values) for key, values in long_by_prefix.items()},
            created_monotonic=now_monotonic,
        )
        if engine is not None and nodes:
            with _SKILL_TAXONOMY_CACHE_LOCK:
                _SKILL_TAXONOMY_CACHE[engine] = snapshot
        return snapshot

    @staticmethod
    def _match_direct_skill_codes(
        job_text: str,
        snapshot: _CachedSkillTaxonomySnapshot,
    ) -> list[str]:
        return CurrentSkillEnrichment._direct_matches(
            _normalize_job_scan_text(job_text), snapshot,
        )

    @staticmethod
    def _direct_matches(scan_text: str, snapshot: _CachedSkillTaxonomySnapshot) -> list[str]:
        if not scan_text:
            return []
        matched_codes: set[str] = set()
        # Check every offset, including overlapping aliases and terms within
        # words. Only the original short-key rules require word boundaries.
        if snapshot.long_by_prefix:
            for offset in range(len(scan_text) - 3):
                for key, code in snapshot.long_by_prefix.get(scan_text[offset:offset + 4], ()):
                    if scan_text.startswith(key, offset):
                        matched_codes.add(code)
        for key, pattern, code in snapshot.short_matchers:
            if key in scan_text and pattern.search(scan_text):
                matched_codes.add(code)
        return [
            entry.code
            for entry in snapshot.skill_nodes
            if entry.code in matched_codes
        ]

    @staticmethod
    def _select_candidate_skills(
        snapshot: _CachedSkillTaxonomySnapshot,
        *,
        role_mode: str,
        scan_text: str | None,
        max_candidate_skills: int | None,
    ) -> list[str]:
        if (
            scan_text is None
            or max_candidate_skills is None
            or len(snapshot.skill_nodes) <= max_candidate_skills
        ):
            return [entry.formatted for entry in snapshot.skill_nodes]

        budget = max(1, int(max_candidate_skills))
        selected_codes: list[str] = []
        selected_set: set[str] = set()

        def _add(code: str) -> bool:
            if code in selected_set or code not in snapshot.skill_by_code:
                return False
            if len(selected_codes) >= budget:
                return False
            selected_set.add(code)
            selected_codes.append(code)
            return True

        # Tier 1: all direct hits from local text scan against codes, labels, and aliases.
        direct_hits = CurrentSkillEnrichment._direct_matches(scan_text, snapshot)
        for code in direct_hits:
            _add(code)

        # Tier 2: 2-level technology siblings of every direct hit.
        if len(selected_codes) < budget and direct_hits:
            seen_parents: set[str] = set()
            for code in direct_hits:
                entry = snapshot.skill_by_code.get(code)
                parent_code = entry.parent_code if entry is not None else None
                if not parent_code or parent_code in seen_parents:
                    continue
                seen_parents.add(parent_code)
                for sibling_code in snapshot.skills_by_parent.get(parent_code, ()):
                    if len(selected_codes) >= budget:
                        break
                    _add(sibling_code)

        # Tier 3: high-signal role-mode skills, then deterministic taxonomy order.
        if len(selected_codes) < budget:
            role_codes = (
                snapshot.product_codes
                if role_mode == ROLE_MODE_PRODUCT_BA_SUPPORT
                else snapshot.technical_codes
            )
            for code in role_codes:
                if len(selected_codes) >= budget:
                    break
                _add(code)

        if len(selected_codes) < budget:
            for entry in snapshot.skill_nodes:
                if len(selected_codes) >= budget:
                    break
                _add(entry.code)

        return [snapshot.skill_by_code[code].formatted for code in selected_codes]

    def assignable_skill_codes(self) -> tuple[str, ...]:
        """Validation only needs the active codes, without constructing a prompt."""
        return tuple(self._get_taxonomy_snapshot().assignable_skill_codes)

    def build_skill_prompt(
        self,
        *,
        role_mode: str,
        job_text: str | None = None,
        max_candidate_skills: int | None = 120,
    ) -> dict[str, object]:
        snapshot = self._get_taxonomy_snapshot()
        scan_text = (
            _normalize_job_scan_text(job_text)
            if job_text and str(job_text).strip() else None
        )
        selected_skills = self._select_candidate_skills(
            snapshot,
            role_mode=role_mode,
            scan_text=scan_text,
            max_candidate_skills=max_candidate_skills,
        )
        review_only_terms, all_suppressed_terms = get_prompt_curation_terms()
        if scan_text is not None and len(all_suppressed_terms) > 25:
            matched_suppressed = [
                term
                for term, key in _curation_keys(tuple(all_suppressed_terms))
                if key and key in scan_text
            ]
            matched_set = set(matched_suppressed)
            suppressed_terms = list(matched_suppressed)
            for term in all_suppressed_terms:
                if len(suppressed_terms) >= 25:
                    break
                if term not in matched_set:
                    suppressed_terms.append(term)
        else:
            suppressed_terms = all_suppressed_terms

        return {
            "existing_categories": list(snapshot.categories),
            "existing_technologies": list(snapshot.technologies),
            "existing_skills": selected_skills,
            "assignable_skill_codes": list(snapshot.assignable_skill_codes),
            "exact_skill_map": dict(snapshot.exact_skill_map),
            "review_only_terms": review_only_terms,
            "suppressed_review_terms": suppressed_terms,
            "role_mode": role_mode,
            "role_mode_guidance": build_role_mode_guidance(role_mode),
        }

    def replace_job_skills(
        self,
        *,
        job_id: UUID,
        extracted_skills: Sequence[object],
        confidence: float | None,
        provenance: dict[str, object],
        source: str = "ai-extraction",
        require_empty: bool = False,
    ) -> dict[str, object]:
        source = str(source).strip()
        if not source:
            raise ValueError("Job Skill projection source is required")
        safe_confidence = _sanitize_confidence(confidence)
        exact_skills = self._exact_skill_codes()
        now = utc_now()
        existing_mentions = tuple(
            self.db.scalars(
                select(CurrentJobSkillMention).where(
                    CurrentJobSkillMention.job_id == job_id,
                    CurrentJobSkillMention.status == "active",
                )
            )
        )
        if require_empty and existing_mentions:
            raise ValueError("Job already has skill mentions")
        protected_mentions = tuple(
            mention
            for mention in existing_mentions
            if mention.source == "operator-decision"
        )
        protected_ids = {mention.id for mention in protected_mentions}
        touched_candidate_ids: set[UUID] = {
            cast(UUID, mention.candidate_id)
            for mention in existing_mentions
            if mention.candidate_id is not None and mention.id not in protected_ids
        }
        for mention in existing_mentions:
            if mention.id in protected_ids:
                continue
            mention.status = "superseded"
            mention.superseded_at = now
            mention.updated_at = now
        self.db.flush()

        seen_keys: set[str] = {
            str(mention.normalized_key)
            for mention in protected_mentions
            if mention.normalized_key
        }
        matched_codes: list[str] = [
            str(mention.skill_code)
            for mention in protected_mentions
            if mention.resolution == "match_existing" and mention.skill_code
        ]
        protected_codes = set(matched_codes)
        protected_sources = {
            str(mention.skill_code): str(mention.source or source)
            for mention in protected_mentions
            if mention.resolution == "match_existing" and mention.skill_code
        }
        protected_provenance = {
            str(mention.skill_code): dict(mention.provenance or {})
            for mention in protected_mentions
            if mention.resolution == "match_existing" and mention.skill_code
        }
        pending_mentions: list[dict[str, object]] = []
        pending_candidates: dict[str, str] = {}
        for value in extracted_skills:
            payload = value if isinstance(value, dict) else {"name": value}
            raw_name = normalize_skill_text(payload.get("name"))
            normalized_key = normalize_exact_skill_key(raw_name)
            if not raw_name or not normalized_key or normalized_key in seen_keys:
                continue
            seen_keys.add(normalized_key)
            existing_key = normalize_exact_skill_key(payload.get("existing_skill"))
            skill_code = exact_skills.get(existing_key) or exact_skills.get(
                normalized_key
            )
            local_disposition = resolve_skill_curation(raw_name)
            disposition = str(payload.get("disposition") or "").strip().lower()
            kind = str(payload.get("kind") or "technical").strip().lower()
            resolution = str(payload.get("resolution") or "").strip().lower()
            generic_tag = None
            rejection_reason = None
            needs_candidate = False
            if disposition and disposition not in {
                "match_existing",
                "unresolved",
                "generic",
                "rejected",
            }:
                raise ValueError(f"Unsupported Skill disposition: {disposition}")
            if disposition == "match_existing" and skill_code is None:
                raise ValueError(
                    "Matched inactive or unknown Skill: "
                    f"{payload.get('existing_skill')}"
                )
            if disposition == "unresolved":
                exact_match_code = exact_skills.get(normalized_key)
                if exact_match_code is not None:
                    mention_resolution = "match_existing"
                    skill_code = exact_match_code
                    matched_codes.append(exact_match_code)
                elif local_disposition is not None and local_disposition.kind == "generic":
                    mention_resolution = "generic_tag"
                    generic_tag = local_disposition.generic_tag
                    skill_code = None
                elif local_disposition is not None and local_disposition.kind == "reject":
                    mention_resolution = "rejected"
                    rejection_reason = local_disposition.rejection_reason
                    skill_code = None
                else:
                    mention_resolution = "candidate"
                    skill_code = None
                    needs_candidate = True
                    pending_candidates[normalized_key] = raw_name
            elif disposition == "generic":
                mention_resolution = "generic_tag"
                generic_tag = raw_name
                skill_code = None
            elif disposition == "rejected":
                mention_resolution = "rejected"
                rejection_reason = str(
                    payload.get("decision_reason") or "model_rejected"
                )
                skill_code = None
            elif skill_code is not None and kind not in {"generic", "reject"}:
                mention_resolution = "match_existing"
                matched_codes.append(skill_code)
            elif local_disposition is not None and local_disposition.kind == "generic":
                mention_resolution = "generic_tag"
                generic_tag = local_disposition.generic_tag
                skill_code = None
            elif local_disposition is not None and local_disposition.kind == "reject":
                mention_resolution = "rejected"
                rejection_reason = local_disposition.rejection_reason
                skill_code = None
            elif kind == "generic" or resolution == "drop":
                mention_resolution = "generic_tag"
                generic_tag = raw_name
                skill_code = None
            elif kind == "reject":
                mention_resolution = "rejected"
                rejection_reason = "model_rejected"
                skill_code = None
            else:
                mention_resolution = "candidate"
                skill_code = None
                needs_candidate = True
                pending_candidates[normalized_key] = raw_name

            pending_mentions.append(
                {
                    "payload": payload,
                    "raw_name": raw_name,
                    "normalized_key": normalized_key,
                    "mention_resolution": mention_resolution,
                    "skill_code": skill_code,
                    "needs_candidate": needs_candidate,
                    "generic_tag": generic_tag,
                    "rejection_reason": rejection_reason,
                }
            )

        candidates_by_key = self._upsert_candidates_batch(pending_candidates, now=now)
        mention_payloads: list[dict[str, object]] = []
        for entry in pending_mentions:
            normalized_key = str(entry["normalized_key"])
            candidate_id = None
            if entry["needs_candidate"]:
                candidate = candidates_by_key[normalized_key]
                candidate_uuid = cast(UUID, candidate.id)
                candidate_id = candidate_uuid
                touched_candidate_ids.add(candidate_uuid)

            evidence_hash = normalized_content_hash(
                {
                    "job_id": str(job_id),
                    "skill": entry["payload"],
                    "provenance": provenance,
                }
            )
            mention = CurrentJobSkillMention(
                job_id=cast(Any, job_id),
                taxonomy="skill",
                raw_name=str(entry["raw_name"]),
                normalized_key=normalized_key,
                resolution=str(entry["mention_resolution"]),
                status="active",
                skill_code=cast(str | None, entry["skill_code"]),
                candidate_id=cast(Any, candidate_id),
                origin_candidate_id=None,
                generic_tag=cast(str | None, entry["generic_tag"]),
                rejection_reason=cast(str | None, entry["rejection_reason"]),
                source=source,
                confidence=cast(Any, safe_confidence),
                provenance=dict(provenance),
                evidence_hash=evidence_hash,
                created_at=now,
                updated_at=now,
                superseded_at=None,
            )
            self.db.add(mention)
            mention_payloads.append(
                {
                    "normalized_key": normalized_key,
                    "resolution": entry["mention_resolution"],
                    "skill_code": entry["skill_code"],
                    "candidate_id": str(candidate_id) if candidate_id else None,
                }
            )
        self.db.flush()

        counts = Counter(matched_codes)
        self.store.replace_job_skills(
            ReplaceCurrentJobSkillsCommand(
                job_id=job_id,
                require_empty=require_empty,
                skills=tuple(
                    CurrentJobSkillInput(
                        skill_code=code,
                        source=(
                            protected_sources[code]
                            if code in protected_codes
                            else source
                        ),
                        confidence=safe_confidence,
                        provenance=(
                            protected_provenance.get(code, {})
                            if code in protected_codes
                            else dict(provenance)
                        ),
                        mention_count=count,
                        updated_at=now,
                    )
                    for code, count in sorted(counts.items())
                ),
            )
        )
        self._refresh_candidate_metrics(touched_candidate_ids, now=now)
        return {
            "skills": [
                {"skill_code": code, "mention_count": count}
                for code, count in sorted(counts.items())
            ],
            "mentions": mention_payloads,
        }

    def _exact_skill_codes(self) -> dict[str, str]:
        return dict(self._get_taxonomy_snapshot().exact_skill_map)

    def _upsert_candidates_batch(
        self,
        candidates_by_key: Mapping[str, str],
        *,
        now,
    ) -> dict[str, CurrentSkillCandidate]:
        sorted_keys = sorted(key for key in candidates_by_key if key)
        if not sorted_keys:
            return {}

        insert_rows = [
            {
                "id": uuid.uuid4(),
                "taxonomy": "skill",
                "normalized_key": key,
                "canonical_raw_name": candidates_by_key[key],
                "raw_variants": [candidates_by_key[key]],
                "occurrence_count": 0,
                "distinct_job_count": 0,
                "evidence_summary": {},
                "first_seen_at": now,
                "last_seen_at": now,
                "created_at": now,
                "updated_at": now,
            }
            for key in sorted_keys
        ]
        bind = self.db.get_bind()
        if bind is not None and bind.dialect.name == "postgresql":
            self.db.execute(
                pg_insert(CurrentSkillCandidate)
                .values(insert_rows)
                .on_conflict_do_nothing(
                    index_elements=[CurrentSkillCandidate.normalized_key]
                )
            )
        else:
            existing_keys = set(
                self.db.scalars(
                    select(CurrentSkillCandidate.normalized_key).where(
                        CurrentSkillCandidate.normalized_key.in_(sorted_keys)
                    )
                )
            )
            for row_values in insert_rows:
                if row_values["normalized_key"] in existing_keys:
                    continue
                try:
                    with self.db.begin_nested():
                        self.db.add(CurrentSkillCandidate(**row_values))
                        self.db.flush()
                except IntegrityError:
                    pass

        # Lock candidate rows in deterministic normalized_key order to prevent
        # concurrent workers from deadlocking on overlapping unresolved skills.
        locked = tuple(
            self.db.scalars(
                select(CurrentSkillCandidate)
                .where(CurrentSkillCandidate.normalized_key.in_(sorted_keys))
                .order_by(CurrentSkillCandidate.normalized_key.asc())
                .execution_options(populate_existing=True)
                .with_for_update()
            )
        )
        for candidate in locked:
            raw_name = candidates_by_key[str(candidate.normalized_key or "")]
            variants = {
                normalize_skill_text(value)
                for value in (candidate.raw_variants or [])
                if normalize_skill_text(value)
            }
            variants.add(raw_name)
            candidate.raw_variants = sorted(variants, key=str.casefold)
            candidate.last_seen_at = now
            candidate.updated_at = now
        self.db.flush()
        return {str(candidate.normalized_key or ""): candidate for candidate in locked}

    def _upsert_candidate(
        self,
        *,
        normalized_key: str,
        raw_name: str,
        now,
    ) -> CurrentSkillCandidate:
        return self._upsert_candidates_batch({normalized_key: raw_name}, now=now)[
            normalized_key
        ]

    def _refresh_candidate_metrics(
        self,
        candidate_ids: set[UUID],
        *,
        now,
    ) -> None:
        if not candidate_ids:
            return
        sorted_ids = sorted(candidate_ids)
        candidates = tuple(
            self.db.scalars(
                select(CurrentSkillCandidate)
                .where(CurrentSkillCandidate.id.in_(sorted_ids))
                .order_by(CurrentSkillCandidate.normalized_key.asc())
                .execution_options(populate_existing=True)
                .with_for_update()
            )
        )
        if not candidates:
            return
        counts_by_candidate = {
            candidate_id: (int(occ or 0), int(jobs or 0))
            for candidate_id, occ, jobs in self.db.execute(
                select(
                    CurrentJobSkillMention.candidate_id,
                    func.count(CurrentJobSkillMention.id),
                    func.count(func.distinct(CurrentJobSkillMention.job_id)),
                )
                .where(
                    CurrentJobSkillMention.candidate_id.in_(sorted_ids),
                    CurrentJobSkillMention.resolution == "candidate",
                    CurrentJobSkillMention.status == "active",
                )
                .group_by(CurrentJobSkillMention.candidate_id)
            )
        }
        for candidate in candidates:
            occurrence_count, distinct_job_count = counts_by_candidate.get(
                candidate.id, (0, 0)
            )
            candidate.occurrence_count = occurrence_count
            candidate.distinct_job_count = distinct_job_count
            candidate.evidence_summary = {
                "active_mentions": occurrence_count,
                "distinct_jobs": distinct_job_count,
            }
            candidate.updated_at = now
        self.db.flush()


__all__ = [
    "CurrentSkillEnrichment",
    "invalidate_skill_taxonomy_cache",
    "normalize_exact_skill_key",
    "normalize_skill_text",
]
