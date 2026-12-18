"""Tests for scripts/backfill_experience_years.py (Issue #61)."""

from __future__ import annotations

from typing import Any, cast
from uuid import uuid4

from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.models import Company, Job
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.social_hiring import (
    SocialHiringLead,
    SocialHiringPost,
    SocialPostJobEvidence,
)
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from app.schemas.job_search import (
    JobSearchFiltersSchema,
    JobSearchLayerSchema,
    JobSearchRequestSchema,
    JobSearchScopeSchema,
)
from app.search.meilisearch_service import _experience_filter_expression
from app.services import retrieval_service as retrieval_service_module
from app.utils.time import utc_now
from scripts import backfill_experience_years


@compiles(PG_UUID, "sqlite")
def _compile_uuid(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _backfill_session():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            Company.__table__,
            Job.__table__,
            ManualJobEvidence.__table__,
            SocialHiringPost.__table__,
            SocialHiringLead.__table__,
            SocialPostJobEvidence.__table__,
            JobRelatedJobsSnapshot.__table__,
            JobSourceAttributeProjection.__table__,
            EmploymentType.__table__,
            JobSourceClassificationPath.__table__,
            JobSourceClassificationPathNode.__table__,
            JobEmploymentType.__table__,
            CurrentTaxonomyNodeRecord.__table__,
            CurrentTaxonomyAliasRecord.__table__,
            CurrentJobSkillAssignment.__table__,
        ],
    )
    return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)(), engine


def test_backfill_dry_run_default_apply_idempotency_and_operator_facts() -> None:
    db, engine = _backfill_session()
    try:
        co = Company(
            company_id="co-backfill",
            source_site="jobsdb",
            source_company_id="co-backfill",
            name="Accenture",
        )
        db.add(co)
        db.flush()

        # 1. Explicit years in description -> should resolve to (9, None)
        explicit_desc_job = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:explicit-desc",
            source_site="jobsdb",
            source_job_id="explicit-desc",
            company_id=co.id,
            title="SAP Project Management Lead - Accenture",
            description="Requirements:\n- Minimum 9 years of SAP project management experience.",
            ai_enriched_at=utc_now(),
            ai_summary="Lead SAP programs.",
            experience_level="lead_level",
            experience_min_years=None,
            experience_max_years=None,
        )
        # 2. Level-only without explicit years -> seniority default (7, None)
        level_only_job = Job(
            id=cast(Any, uuid4()),
            job_id="offertoday:level-only",
            source_site="offertoday",
            source_job_id="level-only",
            company_id=co.id,
            title="SAP Delivery Lead",
            description="Lead complex SAP S/4HANA transformation programs across APAC.",
            ai_enriched_at=utc_now(),
            ai_summary="Lead SAP transformation.",
            experience_level="lead_level",
            experience_min_years=None,
            experience_max_years=None,
        )
        # 3. Historical short alias -> canonicalized senior_level + (5, None)
        short_alias_job = Job(
            id=cast(Any, uuid4()),
            job_id="ctgoodjobs:short-alias",
            source_site="ctgoodjobs",
            source_job_id="short-alias",
            company_id=co.id,
            title="Senior Backend Engineer",
            description="Build distributed APIs in Python.",
            ai_enriched_at=utc_now(),
            ai_summary="Senior backend role.",
            experience_level="senior",
            experience_min_years=None,
            experience_max_years=None,
        )
        # 4. Genuinely unspecified -> must stay untouched
        unspecified_job = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:unspecified",
            source_site="jobsdb",
            source_job_id="unspecified",
            company_id=co.id,
            title="General Associate",
            description="Join our operations team.",
            ai_enriched_at=utc_now(),
            ai_summary="Operations associate.",
            experience_level="not_specified",
            experience_min_years=None,
            experience_max_years=None,
        )
        # 5. Soft-deleted Job -> must stay untouched
        deleted_job = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:deleted",
            source_site="jobsdb",
            source_job_id="deleted",
            company_id=co.id,
            title="Deleted Lead",
            description="Minimum 8 years experience.",
            ai_enriched_at=utc_now(),
            ai_summary="Deleted.",
            experience_level="lead_level",
            experience_min_years=None,
            experience_max_years=None,
            is_deleted=True,
        )
        # 6. Manual Job with operator-authored experience bounds -> must stay untouched
        manual_operator_job = Job(
            id=cast(Any, uuid4()),
            job_id="manual:op-1",
            source_site="manual",
            source_job_id="manual:op-1",
            company_id=co.id,
            title="Manual Lead",
            description="Minimum 10 years experience.",
            ai_enriched_at=utc_now(),
            ai_summary="Manual lead.",
            experience_level="lead_level",
            experience_min_years=None,
            experience_max_years=None,
        )
        db.add_all(
            [
                explicit_desc_job,
                level_only_job,
                short_alias_job,
                unspecified_job,
                deleted_job,
                manual_operator_job,
            ]
        )
        db.flush()
        db.add(
            ManualJobEvidence(
                job_id=manual_operator_job.id,
                evidence_hash="b" * 64,
                operator_authored_fields=[
                    "title",
                    "experience_min_years",
                    "experience_max_years",
                ],
            )
        )
        db.commit()

        # Default CLI mode is --dry-run (no DB mutation, no Meilisearch calls)
        parser = backfill_experience_years.build_parser()
        default_args = parser.parse_args([])
        assert default_args.apply is False

        dry_summary = backfill_experience_years.run_backfill(
            db=db,
            apply=False,
            batch_size=2,
            reindex_meilisearch=True,
        )
        assert dry_summary["dry_run"] is True
        assert dry_summary["updated"] == 3
        assert dry_summary["updated_from_text"] == 1
        assert dry_summary["updated_from_seniority_default"] == 2
        assert dry_summary["skipped_operator_authored"] == 1

        db.expire_all()
        assert db.get(Job, explicit_desc_job.id).experience_min_years is None
        assert db.get(Job, level_only_job.id).experience_min_years is None
        assert db.get(Job, short_alias_job.id).experience_level == "senior"

        # Apply with batch_size=2 and fake Meilisearch service
        synced_batches: list[list] = []

        class _FakeMeili:
            def sync_job_ids(self, _db, job_ids, *, batch_size=500, wait=False):
                synced_batches.append((list(job_ids), batch_size, wait))
                return {"indexed": len(job_ids), "deleted": 0}

        apply_summary = backfill_experience_years.run_backfill(
            db=db,
            apply=True,
            batch_size=2,
            reindex_meilisearch=True,
            service=cast(Any, _FakeMeili()),
        )
        assert apply_summary["dry_run"] is False
        assert apply_summary["updated"] == 3
        assert apply_summary["updated_from_text"] == 1
        assert apply_summary["updated_from_seniority_default"] == 2
        assert apply_summary["meilisearch_indexed"] == 3
        assert len(synced_batches) == 1
        assert set(synced_batches[0][0]) == {
            explicit_desc_job.id,
            level_only_job.id,
            short_alias_job.id,
        }
        assert synced_batches[0][1] == 2
        assert synced_batches[0][2] is True

        db.expire_all()
        reloaded_explicit = db.get(Job, explicit_desc_job.id)
        reloaded_level = db.get(Job, level_only_job.id)
        reloaded_alias = db.get(Job, short_alias_job.id)
        reloaded_unspec = db.get(Job, unspecified_job.id)
        reloaded_deleted = db.get(Job, deleted_job.id)
        reloaded_manual = db.get(Job, manual_operator_job.id)

        assert (reloaded_explicit.experience_min_years, reloaded_explicit.experience_max_years) == (9, None)
        assert (reloaded_level.experience_min_years, reloaded_level.experience_max_years) == (7, None)
        assert reloaded_alias.experience_level == "senior_level"
        assert (reloaded_alias.experience_min_years, reloaded_alias.experience_max_years) == (5, None)
        assert (reloaded_unspec.experience_min_years, reloaded_unspec.experience_max_years) == (None, None)
        assert (reloaded_deleted.experience_min_years, reloaded_deleted.experience_max_years) == (None, None)
        assert (reloaded_manual.experience_min_years, reloaded_manual.experience_max_years) == (None, None)

        # Verify SQL search consistency after backfill (lead_level 7+ and explicit 9+ both match 7-10)
        scope = JobSearchScopeSchema(
            layers=[
                JobSearchLayerSchema(
                    client_id="root",
                    structured_filters=JobSearchFiltersSchema(
                        experience_years_from=7,
                        experience_years_to=10,
                    ),
                )
            ]
        )
        req = JobSearchRequestSchema(scope=scope, retrieval_mode="lexical", include_facets=False)
        found_ids = {j.job_id for j in retrieval_service_module.RetrievalService(db).search(req).jobs}
        assert "jobsdb:explicit-desc" in found_ids
        assert "offertoday:level-only" in found_ids
        assert "ctgoodjobs:short-alias" in found_ids
        assert "jobsdb:unspecified" not in found_ids
        assert "lead_level" in _experience_filter_expression(7, 10)

        # Second --apply run must be a strict no-op (idempotent)
        second_summary = backfill_experience_years.run_backfill(
            db=db,
            apply=True,
            batch_size=2,
            reindex_meilisearch=True,
            service=cast(Any, _FakeMeili()),
        )
        assert second_summary["updated"] == 0
        assert second_summary["meilisearch_indexed"] == 0
    finally:
        db.close()
        engine.dispose()


def test_backfill_cli_flags_minimal_schema_and_social_operator_facts(monkeypatch) -> None:
    import pytest

    parser = backfill_experience_years.build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["--dry-run", "--apply"])

    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            Company.__table__,
            Job.__table__,
            SocialHiringPost.__table__,
            SocialHiringLead.__table__,
            SocialPostJobEvidence.__table__,
        ],
    )
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    try:
        with factory() as db:
            co = Company(
                company_id="co-min",
                source_site="jobsdb",
                source_company_id="co-min",
                name="Minimal Co",
            )
            db.add(co)
            db.flush()
            post = SocialHiringPost(
                id=cast(Any, uuid4()),
                provider="linkedin",
                activity_urn="urn:li:activity:61",
                post_url="https://www.linkedin.com/posts/61",
                author_name="Recruiter",
                raw_text="Hiring 5 engineers",
            )
            db.add(post)
            db.flush()
            lead = SocialHiringLead(
                id=cast(Any, uuid4()),
                post_id=post.id,
                title="Social Lead",
            )
            db.add(lead)
            db.flush()

            job_ids = []
            for idx, lvl in enumerate(("entry_level", "junior_level", "mid_level", "senior_level", "lead_level")):
                job = Job(
                    id=cast(Any, uuid4()),
                    job_id=f"jobsdb:min-{idx}",
                    source_site="jobsdb",
                    source_job_id=f"min-{idx}",
                    company_id=co.id,
                    title=f"Role {idx}",
                    description="No explicit year mention.",
                    ai_enriched_at=utc_now(),
                    ai_summary="Role summary",
                    experience_level=lvl,
                    experience_min_years=None,
                    experience_max_years=None,
                )
                db.add(job)
                job_ids.append(job.id)

            social_op_job = Job(
                id=cast(Any, uuid4()),
                job_id="social_post:op-1",
                source_site="social_post",
                source_job_id="op-1",
                company_id=co.id,
                title="Social Lead",
                description="Minimum 8 years experience.",
                ai_enriched_at=utc_now(),
                ai_summary="Social lead",
                experience_level="lead_level",
                experience_min_years=None,
                experience_max_years=None,
            )
            db.add(social_op_job)
            db.flush()
            db.add(
                SocialPostJobEvidence(
                    job_id=social_op_job.id,
                    post_id=post.id,
                    lead_id=lead.id,
                    post_url=post.post_url,
                    evidence_hash="c" * 64,
                    operator_authored_fields=[
                        "experience_min_years",
                        "experience_max_years",
                    ],
                )
            )
            db.commit()

        monkeypatch.setattr(backfill_experience_years, "SessionLocal", factory)
        assert backfill_experience_years.main(["--dry-run", "--batch-size", "2"]) == 0
        with factory() as db:
            saved_jobs = [db.get(Job, jid) for jid in job_ids]
            assert all(saved is not None and saved.experience_min_years is None for saved in saved_jobs)

        assert backfill_experience_years.main(["--apply", "--batch-size", "2"]) == 0
        with factory() as db:
            bounds = []
            for jid in job_ids:
                saved = db.get(Job, jid)
                assert saved is not None
                bounds.append((saved.experience_min_years, saved.experience_max_years))
            assert bounds == [(0, 2), (1, 3), (3, 5), (5, None), (7, None)]
            social_saved = db.get(Job, social_op_job.id)
            assert social_saved is not None
            assert (social_saved.experience_min_years, social_saved.experience_max_years) == (None, None)
    finally:
        engine.dispose()
