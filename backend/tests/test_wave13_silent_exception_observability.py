"""Regression tests ensuring hardened fallback except blocks emit warnings (Wave 13B, Issue #572)."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from app.api import progress as progress_api
from app.api import settings as settings_api
from app.api.jobs_routes import search as jobs_search_api
from app.models.company import Company
from app.models.job import Job
from app.services import detail_pacing as detail_pacing_mod
from app.services import runtime_capabilities_service as capabilities_mod
from app.services.crawl_snapshots import snapshot_presenter as presenter_mod
from app.workflows import enrichment_flows, generic_source_flows, linkedin_flows


def test_search_folder_and_category_lookup_failures_emit_warnings(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from app.services import canonical_employer_service

    def _boom_folder(_candidates: Any) -> list[dict[str, Any]]:
        raise RuntimeError("fold failure")

    monkeypatch.setattr(
        canonical_employer_service,
        "fold_suspected_cross_source_duplicates",
        _boom_folder,
    )
    rows: list[tuple[Job, Company]] = [
        (
            cast(
                Job,
                SimpleNamespace(
                    id=uuid4(),
                    job_id="jobsdb:1",
                    source_site="jobsdb",
                    title="Engineer A",
                    country_code="HK",
                    posted_date=None,
                ),
            ),
            cast(Company, SimpleNamespace(id=uuid4(), name="Co A", canonical_employer_id=None)),
        ),
        (
            cast(
                Job,
                SimpleNamespace(
                    id=uuid4(),
                    job_id="jobsdb:2",
                    source_site="jobsdb",
                    title="Engineer B",
                    country_code="HK",
                    posted_date=None,
                ),
            ),
            cast(Company, SimpleNamespace(id=uuid4(), name="Co B", canonical_employer_id=None)),
        ),
    ]
    with caplog.at_level(logging.WARNING, logger=jobs_search_api.logger.name):
        folded, alts = jobs_search_api._apply_duplicate_folding(rows)
    assert folded == rows
    assert alts == {}
    assert "Search result folder" in caplog.text
    assert "RuntimeError" in caplog.text

    broken_registry = SimpleNamespace(
        list_categories=lambda **_kwargs: (_ for _ in ()).throw(RuntimeError("cat down"))
    )
    monkeypatch.setattr(progress_api, "get_source_category_registry", lambda: broken_registry)
    monkeypatch.setattr(presenter_mod, "get_source_category_registry", lambda: broken_registry)

    caplog.clear()
    with caplog.at_level(logging.WARNING):
        assert progress_api._resolve_category_lookup(source_site="jobsdb") is None
        assert presenter_mod._resolve_category_lookup(source_site="jobsdb") is None
    assert "Failed to load category lookup for jobsdb (RuntimeError)" in caplog.text
    assert "Failed to resolve category lookup for jobsdb (RuntimeError)" in caplog.text


def test_settings_and_runtime_capabilities_fallbacks_emit_warnings(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from app.scraper import proxy_rotation
    from app.workflows import prefect_runtime

    monkeypatch.setattr(
        prefect_runtime,
        "get_prefect_orchestrator",
        lambda: SimpleNamespace(
            sync_browser_worker_concurrency_limit=lambda _budget: (_ for _ in ()).throw(
                RuntimeError("prefect down")
            )
        ),
    )
    monkeypatch.setattr(
        proxy_rotation,
        "get_proxy_policy_summary",
        lambda _settings: (_ for _ in ()).throw(ValueError("bad proxy config")),
    )

    with caplog.at_level(logging.WARNING):
        settings_api._mirror_browser_budget_to_prefect_best_effort(3)
        settings_summary = settings_api._build_proxy_policy_summary()
        caps_summary = capabilities_mod._proxy_policy_capability()

    assert "sources" in settings_summary
    assert "sources" in caps_summary
    assert "Failed to mirror browser worker budget (3) to Prefect (RuntimeError)" in caplog.text
    assert (
        "Failed to build dynamic proxy policy summary (ValueError); using static defaults"
        in caplog.text
    )

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger=capabilities_mod.logger.name):
        from app.search import meilisearch_service

        orig_service = meilisearch_service.MeilisearchSyncService

        class _PatchedMeili:
            is_available = orig_service.is_available

            def __init__(self, *, timeout: int = 1) -> None:
                del timeout
                self.url = "http://127.0.0.1:7700"
                self.index_name = "jobs"
                self.embedding_backend = "none"
                self.has_vector_support = False
                self.client = SimpleNamespace(
                    health=lambda: (_ for _ in ()).throw(OSError("meili unreachable"))
                )

        monkeypatch.setattr(capabilities_mod.settings, "meilisearch_url", "http://127.0.0.1:7700")
        monkeypatch.setattr(meilisearch_service, "MeilisearchSyncService", _PatchedMeili)
        res = capabilities_mod._probe_meilisearch_health()
    assert res["available"] is False
    assert "Meilisearch health probe failed (OSError)" in caplog.text


def test_pacing_and_workflow_fallbacks_emit_warnings(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    class _BrokenSession:
        def close(self) -> None:
            return None

    monkeypatch.setattr(
        detail_pacing_mod,
        "ScraperPacingSettingsService",
        lambda _db: SimpleNamespace(
            resolve=lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("pacing db down"))
        ),
    )
    monkeypatch.setattr(
        enrichment_flows,
        "runtime_table_names",
        lambda _db: {"app_runtime_settings"},
    )
    monkeypatch.setattr(
        enrichment_flows,
        "AIRuntimeSettingsService",
        lambda _db: SimpleNamespace(
            get_effective_settings=lambda **_kw: (_ for _ in ()).throw(
                RuntimeError("settings table down")
            )
        ),
    )
    monkeypatch.setattr(
        generic_source_flows,
        "runtime_table_names",
        lambda _db: {"scraper_pacing_settings"},
    )
    monkeypatch.setattr(
        generic_source_flows,
        "ScraperPacingSettingsService",
        lambda _db: SimpleNamespace(
            resolve=lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("generic pacing down"))
        ),
    )
    monkeypatch.setattr(
        linkedin_flows,
        "runtime_table_names",
        lambda _db: {"scraper_pacing_settings"},
    )
    monkeypatch.setattr(
        linkedin_flows,
        "ScraperPacingSettingsService",
        lambda _db: SimpleNamespace(
            resolve=lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("linkedin pacing down"))
        ),
    )

    with caplog.at_level(logging.WARNING):
        controller = detail_pacing_mod.build_listing_pacing_controller(
            source_site="jobsdb",
            cancellation_owner=None,
            session_factory=lambda: _BrokenSession(),
        )
        batch_status = enrichment_flows._resolve_batch_llm_status(
            _BrokenSession(), SimpleNamespace()
        )
        assert generic_source_flows._is_cancelled(
            lambda: (_ for _ in ()).throw(RuntimeError("cancel fail"))
        ) is False
        generic_cfg = generic_source_flows._resolve_pacing(
            "ctgoodjobs",
            lambda: _BrokenSession(),
            None,
            phase="listing",
        )
        assert linkedin_flows._is_cancelled(
            lambda: (_ for _ in ()).throw(RuntimeError("li cancel fail"))
        ) is False
        li_cfg = linkedin_flows._resolve_linkedin_pacing(
            lambda: _BrokenSession(),
            None,
            phase="listing",
        )

    assert controller is None
    assert batch_status == {"active_provider": "batch", "active_model": None}
    assert generic_cfg is not None
    assert li_cfg is not None
    assert "Failed to resolve listing pacing config for jobsdb (RuntimeError)" in caplog.text
    assert "Failed to resolve batch LLM runtime status for scope=jobs (RuntimeError)" in caplog.text
    assert "Cancellation check callback raised RuntimeError" in caplog.text
    assert "Failed to resolve listing pacing settings for ctgoodjobs (RuntimeError)" in caplog.text
    assert "LinkedIn cancellation check callback raised RuntimeError" in caplog.text
    assert "Failed to resolve LinkedIn listing pacing settings (RuntimeError)" in caplog.text
