from __future__ import annotations

import logging
import math
import re
from collections.abc import Sequence
from datetime import UTC, date, datetime
from typing import Any, cast
from uuid import UUID

from meilisearch.errors import MeilisearchError
from sqlalchemy import Row, Select, inspect as sa_inspect, or_, select
from sqlalchemy.orm import Bundle, Load, load_only

from app.job_intelligence.product_read_model import JobIntelligenceProductReadModel
from app.models.company import Company
from app.models.job import Job
from app.search.meilisearch_service import (
    MeilisearchSimilarHit,
    MeilisearchSyncService,
    _is_sqlite_session,
    get_meilisearch_service,
    sanitize_finite_vector,
)
from app.utils.sql_patterns import escape_like_literal
from app.utils.time import posted_date_sort_key

logger = logging.getLogger(__name__)

_JobResult = Job | Row[Any]
_CompanyResult = Company | Row[Any] | None
_Candidate = tuple[_JobResult, _CompanyResult, float]
_RankedCandidate = tuple[float, float, float, _JobResult, _CompanyResult]

_TITLE_STOPWORDS = frozenset(
    {
        "a",
        "an",
        "and",
        "at",
        "by",
        "for",
        "from",
        "hk",
        "hong",
        "in",
        "kong",
        "of",
        "on",
        "or",
        "sg",
        "singapore",
        "the",
        "to",
        "with",
    }
)
_CJK_CHAR_RE = re.compile(r"[\u4e00-\u9fff\u3400-\u4dbf]")


def _tokenize(value: str | None) -> set[str]:
    text = str(value or "").lower()
    tokens = {
        token for token in re.split(r"[^a-z0-9\u4e00-\u9fff\u3400-\u4dbf]+", text) if token
    }
    cjk_chars = _CJK_CHAR_RE.findall(text)
    for idx in range(len(cjk_chars) - 1):
        tokens.add(cjk_chars[idx] + cjk_chars[idx + 1])
    return tokens


def _meaningful_title_tokens(title: str | None) -> list[str]:
    """Extract ordered, non-stopword title tokens for lexical similarity fallback."""
    tokens: list[str] = []
    seen: set[str] = set()
    for raw in re.split(
        r"[^a-z0-9+#.\u4e00-\u9fff\u3400-\u4dbf]+",
        str(title or "").lower(),
    ):
        cleaned = raw.strip(".")
        if not cleaned or cleaned in _TITLE_STOPWORDS:
            continue
        if len(cleaned) == 1 and not _CJK_CHAR_RE.match(cleaned) and cleaned not in {"c"}:
            continue
        if cleaned not in seen:
            seen.add(cleaned)
            tokens.append(cleaned)
    return tokens


def _loaded_description(job_obj: object) -> str | None:
    """Return Job.description only if already loaded in memory (never trigger TOAST lazy load)."""
    if hasattr(job_obj, "_sa_instance_state"):
        state = sa_inspect(job_obj, raiseerr=False)
        if state is not None and "description" in state.unloaded:
            return None
    return getattr(job_obj, "description", None)


def _lexical_similarity_score(source_job: Job, candidate_job: _JobResult) -> float:
    """Compute bounded [0, 1] lexical similarity between source and candidate jobs."""
    source_title_tokens = _tokenize(getattr(source_job, "title", None)) - _TITLE_STOPWORDS
    candidate_title_tokens = (
        _tokenize(getattr(candidate_job, "title", None)) - _TITLE_STOPWORDS
    )
    if not source_title_tokens or not candidate_title_tokens:
        return 0.0
    title_overlap = len(source_title_tokens & candidate_title_tokens)
    if title_overlap == 0:
        return 0.0
    title_union = len(source_title_tokens | candidate_title_tokens)
    title_jaccard = title_overlap / title_union if title_union else 0.0

    source_desc_tokens = _tokenize(_loaded_description(source_job))
    candidate_desc_tokens = _tokenize(_loaded_description(candidate_job))
    if source_desc_tokens and candidate_desc_tokens:
        desc_union = len(source_desc_tokens | candidate_desc_tokens)
        desc_jaccard = (
            len(source_desc_tokens & candidate_desc_tokens) / desc_union
            if desc_union
            else 0.0
        )
        combined = (title_jaccard * 0.80) + (desc_jaccard * 0.20)
    else:
        combined = title_jaccard
    return max(0.05, min(0.99, round(combined, 4)))


def _cosine_similarity(lhs: list[float] | None, rhs: list[float] | None) -> float:
    clean_lhs = sanitize_finite_vector(lhs)
    clean_rhs = sanitize_finite_vector(rhs)
    if clean_lhs is None or clean_rhs is None or len(clean_lhs) != len(clean_rhs):
        return 0.0
    numerator = sum(
        left * right for left, right in zip(clean_lhs, clean_rhs, strict=True)
    )
    lhs_magnitude = sum(value * value for value in clean_lhs) ** 0.5
    rhs_magnitude = sum(value * value for value in clean_rhs) ** 0.5
    if (
        lhs_magnitude == 0
        or rhs_magnitude == 0
        or not math.isfinite(numerator)
        or not math.isfinite(lhs_magnitude)
        or not math.isfinite(rhs_magnitude)
    ):
        return 0.0
    score = float(numerator / (lhs_magnitude * rhs_magnitude))
    if not math.isfinite(score):
        return 0.0
    return max(-1.0, min(1.0, score))


def _freshness_score(posted_date) -> float:
    if posted_date is None:
        return 0.0
    if isinstance(posted_date, date) and not isinstance(posted_date, datetime):
        posted_date = datetime.combine(posted_date, datetime.min.time(), tzinfo=UTC)
    elif posted_date.tzinfo is None:
        posted_date = posted_date.replace(tzinfo=UTC)
    age_days = max(0, (datetime.now(UTC) - posted_date).days)
    if age_days <= 7:
        return 1.0
    if age_days <= 30:
        return 0.7
    if age_days <= 90:
        return 0.4
    return 0.0


def _skill_overlap_score(source_skills: set[str], candidate_skills: set[str]) -> float:
    if not source_skills or not candidate_skills:
        return 0.0
    return len(source_skills & candidate_skills) / len(source_skills)


def _safe_finite_score(value: Any) -> float:
    if value is None or isinstance(value, bool):
        return 0.0
    try:
        score = float(value)
    except (TypeError, ValueError):
        return 0.0
    return score if math.isfinite(score) else 0.0


def _combined_score(
    semantic_score: float,
    skill_overlap_score: float,
    freshness_score: float,
) -> float:
    return (
        (_safe_finite_score(semantic_score) * 0.80)
        + (_safe_finite_score(skill_overlap_score) * 0.15)
        + (_safe_finite_score(freshness_score) * 0.05)
    )


def _normalized_governed_skill_names(state: object) -> set[str]:
    if not isinstance(state, dict):
        return set()
    names = state.get("governed_skill_names")
    if not isinstance(names, (list, tuple)):
        return set()
    return {normalized for name in names if (normalized := str(name).strip().lower())}


def _recommendation_sort_key(
    entry: _RankedCandidate,
) -> tuple[object, ...]:
    job = entry[3]
    return (
        entry[0],
        entry[1],
        entry[2],
        posted_date_sort_key(getattr(job, "posted_date", None)),
        getattr(job, "title", "") or "",
        str(getattr(job, "id", "")),
    )


def _candidate_title_slot_count(
    rows: Sequence[_Candidate],
) -> int:
    """Count the slots that title de-duplication can publish from candidate rows."""
    seen_titles: set[str] = set()
    blank_title_count = 0
    for job, _company, _semantic_score in rows:
        title_normalized = (getattr(job, "title", "") or "").strip().lower()
        if title_normalized:
            seen_titles.add(title_normalized)
        else:
            blank_title_count += 1
    return len(seen_titles) + blank_title_count


def _narrow_candidates_for_ranking(
    candidate_rows: Sequence[_Candidate],
    *,
    limit: int,
) -> list[_Candidate]:
    """Narrow candidate pool before querying governed skills/employment attributes.

    Guarantees distinct-title coverage first so duplicate-title saturation cannot
    starve the final ``limit`` results, then caps total candidates at
    ``max(limit, min(limit * 3, 15))``.
    """
    narrow_cap = max(limit, min(limit * 3, 15))
    if len(candidate_rows) <= narrow_cap:
        return list(candidate_rows)

    prelim_ranked: list[_RankedCandidate] = []
    for job, company, semantic_score in candidate_rows:
        safe_semantic = _safe_finite_score(semantic_score)
        freshness_score = _freshness_score(getattr(job, "posted_date", None))
        prelim_score = _combined_score(safe_semantic, 0.0, freshness_score)
        prelim_ranked.append(
            (prelim_score, safe_semantic, freshness_score, job, company)
        )
    prelim_ranked.sort(key=_recommendation_sort_key, reverse=True)

    selected: list[_Candidate] = []
    overflow: list[_Candidate] = []
    seen_titles: set[str] = set()
    for _prelim, semantic_score, _fresh, job, company in prelim_ranked:
        title_norm = (getattr(job, "title", "") or "").strip().lower()
        if title_norm and title_norm in seen_titles:
            overflow.append((job, company, semantic_score))
            continue
        if title_norm:
            seen_titles.add(title_norm)
        selected.append((job, company, semantic_score))
        if len(selected) >= narrow_cap:
            return selected

    for entry in overflow:
        if len(selected) >= narrow_cap:
            break
        selected.append(entry)
    return selected


_CANDIDATE_JOB_COLUMNS = (
    Job.id,
    Job.job_id,
    Job.source_site,
    Job.title,
    Job.location,
    Job.posted_date,
    Job.company_id,
)
_CANDIDATE_COMPANY_COLUMNS = (Company.id, Company.name)


class JobRecommendationService:
    """Compute vector-similarity Related Jobs via Meilisearch `similar` + PG hydration (ADR-0006)."""

    INITIAL_CANDIDATE_WINDOW = 50
    MAX_CANDIDATE_SCAN = 500

    def __init__(
        self,
        db,
        *,
        meilisearch_service: MeilisearchSyncService | None = None,
    ):
        self.db = db
        self._explicit_meilisearch_service = meilisearch_service

    def _resolve_meilisearch_service(self) -> MeilisearchSyncService | None:
        if self._explicit_meilisearch_service is not None:
            return self._explicit_meilisearch_service
        if _is_sqlite_session(self.db):
            return None
        service = get_meilisearch_service()
        if service.is_available():
            return service
        return None

    def recommend_for_job(self, job_id: UUID, *, limit: int = 5) -> list[dict]:
        if isinstance(limit, bool):
            raise ValueError("limit must be an integer")
        if limit <= 0:
            return []

        source_job = self._load_job(job_id)
        if source_job is None:
            raise ValueError(f"Job not found: {job_id}")

        meili = self._resolve_meilisearch_service()
        candidate_rows: list[_Candidate] = []
        used_vector_similar = False

        if meili is not None and getattr(meili, "has_vector_support", True):
            used_vector_similar = True
            candidate_window = max(limit * 10, self.INITIAL_CANDIDATE_WINDOW)
            max_candidate_scan = max(
                candidate_window,
                min(candidate_window * 4, self.MAX_CANDIDATE_SCAN),
            )
            seen_candidate_ids: set[UUID] = set()
            candidate_offset = 0

            while candidate_offset < max_candidate_scan:
                batch_limit = min(candidate_window, max_candidate_scan - candidate_offset)
                try:
                    raw_hits = self._fetch_similar_hits(
                        meili,
                        source_job,
                        limit=batch_limit,
                        offset=candidate_offset,
                    )
                except MeilisearchError as exc:
                    logger.warning(
                        "Meilisearch similar query failed for job_id=%s; falling back to lexical similarity: %s",
                        source_job.job_id,
                        exc,
                    )
                    candidate_rows = []
                    used_vector_similar = False
                    break

                if not raw_hits:
                    break

                assert isinstance(source_job.id, UUID)
                hydrated = self._hydrate_similar_hits(
                    source_job.id,
                    raw_hits,
                    seen_ids=seen_candidate_ids,
                )
                candidate_rows.extend(hydrated)
                candidate_offset += len(raw_hits)
                if (
                    len(raw_hits) < batch_limit
                    or _candidate_title_slot_count(candidate_rows) >= limit
                ):
                    break

        if not used_vector_similar or (
            not candidate_rows and self._explicit_meilisearch_service is None
        ):
            candidate_rows = self._fetch_lexical_fallback_candidates(
                source_job,
                limit=limit,
                meili=meili,
            )

        if not candidate_rows:
            return []

        narrowed_candidates = _narrow_candidates_for_ranking(
            candidate_rows,
            limit=limit,
        )
        assert isinstance(source_job.id, UUID)
        skill_job_ids: list[UUID] = [
            source_job.id,
            *(
                job.id
                for job, _company, _score in narrowed_candidates
                if isinstance(job.id, UUID)
            ),
        ]
        product_reads = JobIntelligenceProductReadModel(self.db)
        skill_states = product_reads.get_governed_skill_name_states(skill_job_ids)
        source_skills = _normalized_governed_skill_names(skill_states[source_job.id])

        ranked: list[_RankedCandidate] = []
        for job, company, semantic_score in narrowed_candidates:
            assert isinstance(job.id, UUID)
            safe_semantic = _safe_finite_score(semantic_score)
            candidate_skills = _normalized_governed_skill_names(skill_states[job.id])
            skill_overlap_score = _skill_overlap_score(source_skills, candidate_skills)
            freshness_score = _freshness_score(getattr(job, "posted_date", None))
            combined_score = _combined_score(
                safe_semantic,
                skill_overlap_score,
                freshness_score,
            )
            ranked.append(
                (
                    combined_score,
                    safe_semantic,
                    freshness_score,
                    job,
                    company,
                )
            )

        ranked.sort(key=_recommendation_sort_key, reverse=True)

        # Deduplicate by title (case-insensitive), keeping the highest-scored entry
        seen_titles: set[str] = set()
        deduped: list[_RankedCandidate] = []
        for entry in ranked:
            title_normalized = (getattr(entry[3], "title", "") or "").strip().lower()
            if title_normalized and title_normalized in seen_titles:
                continue
            if title_normalized:
                seen_titles.add(title_normalized)
            deduped.append(entry)

        top_entries = deduped[:limit]
        employment_states = product_reads.get_employment_type_states(
            [job.id for _c, _s, _f, job, _co in top_entries if isinstance(job.id, UUID)]
        )

        recommendations = []
        for combined_score, semantic_score, freshness_score, job, company in top_entries:
            assert isinstance(job.id, UUID)
            candidate_skills = _normalized_governed_skill_names(skill_states[job.id])
            employment_state = employment_states[job.id]
            skill_state = skill_states[job.id]
            recommendations.append(
                {
                    "id": job.id,
                    "job_id": job.job_id,
                    "origin": "manual_entry"
                    if job.source_site == "manual"
                    else job.source_site,
                    "title": job.title,
                    "company_name": company.name
                    if company
                    else getattr(job, "company_name", None),
                    "location": job.location,
                    "employment_types": employment_state["employment_types"],
                    "posted_date": job.posted_date.isoformat()
                    if job.posted_date
                    else None,
                    "job_intelligence_availability": {
                        "source_attributes": employment_state[
                            "source_attributes_availability"
                        ],
                        "skills": skill_state["skills_availability"],
                    },
                    "semantic_score": round(semantic_score, 4),
                    "skill_overlap_score": round(
                        _skill_overlap_score(source_skills, candidate_skills), 4
                    ),
                    "freshness_score": round(freshness_score, 4),
                    "combined_score": round(combined_score, 4),
                }
            )

        return recommendations

    def _load_job(self, job_id: UUID) -> Job | None:
        return cast(
            Job | None,
            self.db.query(Job)
            .options(
                load_only(
                    Job.id,
                    Job.job_id,
                    Job.source_site,
                    Job.source_job_id,
                    Job.title,
                    Job.location,
                    Job.posted_date,
                    Job.company_id,
                )
            )
            .filter(Job.id == job_id, Job.is_deleted.is_(False))
            .one_or_none(),
        )

    def _fetch_similar_hits(
        self,
        meilisearch_service: MeilisearchSyncService,
        source_job: Job,
        *,
        limit: int,
        offset: int = 0,
    ) -> list[MeilisearchSimilarHit]:
        return meilisearch_service.get_similar_jobs(
            str(source_job.job_id or ""),
            limit=limit,
            offset=offset,
        )

    def _hydrate_similar_hits(
        self,
        excluded_job_id: UUID,
        hits: list[MeilisearchSimilarHit],
        *,
        seen_ids: set[UUID],
        lexical: bool = False,
    ) -> list[_Candidate]:
        db_ids: list[UUID] = []
        raw_job_ids: list[str] = []
        normalized_hit_db_ids: dict[int, str] = {}
        for idx, hit in enumerate(hits):
            if hit.db_id:
                try:
                    parsed_db_id = UUID(str(hit.db_id).strip())
                    db_ids.append(parsed_db_id)
                    normalized_hit_db_ids[idx] = str(parsed_db_id)
                    continue
                except ValueError:
                    pass
            if hit.job_id:
                raw_job_ids.append(hit.job_id)

        rows: list[tuple[_JobResult, _CompanyResult]] = []
        projection: Select[Any]
        if lexical:
            # The lexical fallback also scores descriptions already present
            # in the identity map. Keep that path on ORM instances.
            projection = select(Job, Company).options(
                Load(Job).load_only(*_CANDIDATE_JOB_COLUMNS),
                Load(Company).load_only(*_CANDIDATE_COMPANY_COLUMNS),
            )
        else:
            # Hundreds of vector hits can narrow to just a few related jobs.
            # Keep all ranking inputs without constructing ORM entities.
            projection = select(
                Bundle("job", *_CANDIDATE_JOB_COLUMNS),
                Bundle("company", *_CANDIDATE_COMPANY_COLUMNS),
            )
        base_stmt = (
            projection.select_from(Job)
            .join(Company, Company.id == Job.company_id)
            .where(Job.id != excluded_job_id, Job.is_deleted.is_(False))
        )
        if db_ids:
            rows.extend(
                self.db.execute(
                    base_stmt.where(Job.id.in_(list(dict.fromkeys(db_ids))))
                )
                .unique()
                .all()
            )
        if raw_job_ids:
            rows.extend(
                self.db.execute(
                    base_stmt.where(Job.job_id.in_(list(dict.fromkeys(raw_job_ids))))
                )
                .unique()
                .all()
            )

        by_db_id = {str(job.id): (job, company) for job, company in rows}
        by_job_id = {job.job_id: (job, company) for job, company in rows}

        hydrated: list[_Candidate] = []
        for idx, hit in enumerate(hits):
            pair = None
            normalized_db_id = normalized_hit_db_ids.get(idx)
            if normalized_db_id and normalized_db_id in by_db_id:
                pair = by_db_id[normalized_db_id]
            elif hit.job_id and hit.job_id in by_job_id:
                pair = by_job_id[hit.job_id]
            if pair is None:
                continue
            job, company = pair
            if not isinstance(job.id, UUID) or job.id in seen_ids:
                continue
            seen_ids.add(job.id)
            hydrated.append((job, company, hit.cosine_score))
        return hydrated

    def _fetch_lexical_fallback_candidates(
        self,
        source_job: Job,
        *,
        limit: int,
        meili: MeilisearchSyncService | None,
    ) -> list[_Candidate]:
        """Graceful Meilisearch-lexical then SQL-lexical fallback when vector `similar` is unavailable."""
        title_tokens = _meaningful_title_tokens(getattr(source_job, "title", None))
        if not title_tokens:
            return []

        candidate_window = max(limit * 10, self.INITIAL_CANDIDATE_WINDOW)
        if meili is not None and hasattr(meili, "search_documents"):
            try:
                query_text = " ".join(title_tokens[:6])
                response = meili.search_documents(
                    query_text,
                    limit=candidate_window,
                    retrieval_mode="lexical",
                    matching_strategy="last",
                    attributes_to_retrieve=["id", "db_id", "job_id", "title"],
                )
                raw_hits = [
                    MeilisearchSimilarHit(
                        doc_id=str(item.get("id", "")),
                        db_id=str(item["db_id"]) if item.get("db_id") else None,
                        job_id=str(item.get("job_id") or item.get("id") or ""),
                        title=str(item.get("title") or ""),
                        cosine_score=0.5,
                        ranking_score=0.75,
                    )
                    for item in (response.get("hits") or [])
                ]
                if raw_hits:
                    assert isinstance(source_job.id, UUID)
                    hydrated = self._hydrate_similar_hits(
                        source_job.id,
                        raw_hits,
                        seen_ids=set(),
                        lexical=True,
                    )
                    scored_meili = [
                        (job, company, score)
                        for job, company, _raw in hydrated
                        if (score := _lexical_similarity_score(source_job, job)) > 0.0
                    ]
                    if scored_meili:
                        return scored_meili
            except MeilisearchError as exc:
                logger.warning(
                    "Meilisearch lexical recommendation fallback failed for job_id=%s: %s",
                    source_job.job_id,
                    exc,
                )

        title_clauses = [
            Job.title.ilike(f"%{escape_like_literal(token)}%", escape="\\")
            for token in title_tokens[:6]
        ]
        sql_rows = (
            self.db.execute(
                select(Job, Company)
                .join(Company, Company.id == Job.company_id)
                .options(
                    Load(Job).load_only(*_CANDIDATE_JOB_COLUMNS),
                    Load(Company).load_only(*_CANDIDATE_COMPANY_COLUMNS),
                )
                .where(
                    Job.id != source_job.id,
                    Job.is_deleted.is_(False),
                    or_(*title_clauses),
                )
                .order_by(
                    Job.posted_date.desc().nullslast(),
                    Job.created_at.desc(),
                    Job.id.desc(),
                )
                .limit(max(limit * 6, 50))
            )
            .unique()
            .all()
        )
        scored_sql: list[_Candidate] = []
        for job, company in sql_rows:
            score = _lexical_similarity_score(source_job, job)
            if score > 0.0:
                scored_sql.append((job, company, score))
        return scored_sql
