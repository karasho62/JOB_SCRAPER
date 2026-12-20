"""Isolated job fixture replay. Reuses the empty loopback database guard.

No provider or search endpoint is contacted. The extractor latency and response,
candidate list and indexing sink are synthetic. Execution and publication use
the actual PostgreSQL service. Use the same script on both trees.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from datetime import UTC, datetime
import json
import logging
import resource
import sys
import time
from typing import Any, cast
from unittest.mock import patch
from uuid import UUID

from sqlalchemy import event, select

if __package__:
    from scripts.benchmark_feed_imports import setup_replay
else:
    from benchmark_feed_imports import setup_replay  # type: ignore[import-not-found,no-redef]


DESCRIPTION = (
    "Build reliable Python services on Linux for a Hong Kong engineering team. "
    "Five years of backend engineering experience required. Salary HKD 40000 per month."
)
SALARY = "HKD 40000 per month"
SUMMARY = "Build Python services on Linux with five years of engineering experience."


class FixedExtractor:
    def __init__(self) -> None:
        self.calls = 0
        self.elapsed = 0.0

    async def extract_with_runtime(self, **kwargs: Any) -> Any:
        from app.ai.job_insight_extractor import CapturedJobInsight

        assert kwargs["description"] == DESCRIPTION
        self.calls += 1
        started = time.perf_counter()
        await asyncio.sleep(0.06)
        self.elapsed += time.perf_counter() - started
        return CapturedJobInsight(
            insight={
                "summary": SUMMARY, "skills": [
                    {"name": "Python", "disposition": "match_existing",
                     "existing_skill": "backend.python", "evidence": "Python services"},
                ],
                "experience": {
                    "experience_level": "senior_level", "experience_min_years": 5,
                    "experience_max_years": None, "summary": "Five years.", "evidence": ["Five years"],
                },
                "related_jobs": [], "confidence": 0.95,
            },
            runtime_status={"active_provider": "synthetic", "active_model": "fixture-v1"},
        )


def seed(trial: int, size: int) -> list[UUID]:
    from app.database import SessionLocal
    from app.models.app_runtime_settings import AppRuntimeSettings
    from app.models.current_taxonomy import CurrentJobSkillAssignment, CurrentTaxonomyNodeRecord
    from app.models.job import Job
    from app.workflows.ingest_service import JobIngestService

    keys: list[UUID] = []
    with SessionLocal() as db:
        if trial == 0:
            db.add(AppRuntimeSettings(ai_enrichment_run_concurrency=4))
            db.add(CurrentTaxonomyNodeRecord(
                taxonomy="skill", code="backend.python", level="skill", labels={"en": "Python"},
                sort_order=1, is_assignable=True, is_active=True,
            ))
        ingest = JobIngestService()
        for i in range(size):
            title = f"Senior Python Engineer {trial}-{i}"
            for donor in ([True, False] if i % 4 == 0 else [False]):
                key = f"fixture-{trial}-{i}-{int(donor)}"
                result = ingest.ingest_canonical_job(
                    db, {"source_site": "jobsdb", "source_job_id": key, "title": title,
                         "description": DESCRIPTION, "salary_range": SALARY,
                         "company_name": f"Fixture Engineering {trial}",
                         "source_attribute_evidence": {
                             "source_site": "jobsdb", "work_arrangements": [],
                             "working_day_labels": [], "classification_paths": [], "employment_labels": [],
                         }},
                    sync_meilisearch=False, skip_existing=False,
                )
                job = db.get(Job, UUID(result.job_id))
                assert job is not None and result.action == "created"
                if donor:
                    job.ai_enriched_at = datetime.now(UTC)
                    job.ai_summary = SUMMARY
                    job.experience_level = "senior_level"
                    job.experience_min_years = 5
                    job.experience_summary = "Five years."
                    job.experience_evidence = ["Five years"]
                    db.add(CurrentJobSkillAssignment(
                        job_id=cast(Any, job.id), skill_code="backend.python", taxonomy="skill",
                        source="ai-extraction", confidence=cast(Any, 0.95), provenance={}, mention_count=1,
                    ))
                else:
                    assert isinstance(job.id, UUID)
                    keys.append(job.id)
        db.commit()
    return keys


async def exercise(trial: int, size: int = 24) -> None:
    from app.database import SessionLocal, engine
    from app.models.current_taxonomy import CurrentJobSkillAssignment
    from app.models.job import Job
    from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
    from app.services.ai_enrichment_service import AIEnrichmentService, JobRecommendationService
    from app.services.enrichment_run_service import EnrichmentRunService, PendingJobFilters

    keys = seed(trial, size)
    statements: Counter[str] = Counter()
    indexed: list[UUID] = []
    model = FixedExtractor()
    service: Any = AIEnrichmentService()
    service.insight_extractor = model

    @event.listens_for(engine, "before_cursor_execute")
    def record(_connection, _cursor, sql, *_args):
        statements[sql.split()[0].upper()] += 1

    buffer = BatchedMeilisearchSyncBuffer(
        batch_size=50, sync_fn=lambda _, batch: indexed.extend(batch), manages_own_session=True,
    )
    with SessionLocal() as db, patch.object(JobRecommendationService, "recommend_for_job", return_value=[]):
        runs = EnrichmentRunService(db)
        start = time.perf_counter()
        cpu = time.process_time()
        run = runs.create_manual_pending_run(filters=PendingJobFilters(job_ids=tuple(map(str, keys))))
        assert run and run.total_items == size
        run_id = str(run.id)
        db.commit()
        selected = time.perf_counter()
        done = await runs.execute_run(run_id, service, meilisearch_sync_buffer=buffer)
        elapsed = time.perf_counter() - start
        cpu_ms = (time.process_time() - cpu) * 1000
        event.remove(engine, "before_cursor_execute", record)
        assert done.status == "completed" and done.completed_items == size, (done.status, done.completed_items)
        assert model.calls == size * 3 // 4
        assert len(indexed) == size and set(indexed) == set(keys)
        db.expire_all()
        saved = db.scalars(select(Job).where(Job.id.in_(keys))).all()
        assert len(saved) == size and all(
            row.ai_summary == SUMMARY and row.salary_range == SALARY and row.description == DESCRIPTION
            and row.experience_min_years == 5 for row in saved
        )
        skills = db.scalars(select(CurrentJobSkillAssignment.job_id).where(
            CurrentJobSkillAssignment.job_id.in_(keys), CurrentJobSkillAssignment.skill_code == "backend.python",
        ))
        assert set(skills) == set(keys)
        print(json.dumps({
            "trial": trial, "valid": size, "generated": model.calls, "reused": size-model.calls,
            "indexed": len(indexed), "selection_ms": round(1000*(selected-start), 1),
            "provider_total_ms": round(model.elapsed*1000, 1), "wall_ms": round(elapsed*1000, 1),
            "cpu_ms": round(cpu_ms, 1), "statements": statements.total(), "sql": dict(statements),
            "peak_mib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024 ** 2 if sys.platform == "darwin" else 1024), 2),
        }), flush=True)


async def main() -> None:
    setup_replay()
    logging.disable(logging.WARNING)
    for trial in range(4):
        await exercise(trial)


if __name__ == "__main__":
    asyncio.run(main())
