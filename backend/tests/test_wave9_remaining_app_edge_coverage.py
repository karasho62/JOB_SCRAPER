"""Failure-path and boundary unit tests for Wave 9F audited app packages."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine, text

from app.data.company_industries import (
    COMPANY_INDUSTRY_SEEDS,
    RECRUITMENT_STAFFING_L1_CODE,
    get_industry_code_with_descendants,
    get_industry_tree,
    is_recruitment_staffing_code,
)
from app.manual_actions.browser_tabs import (
    has_other_open_tab,
    linkedin_tab,
    page_is_closed,
    sync_source_tab,
)
from app.security.runtime_key_migration import encrypt_existing_runtime_api_keys
from app.security.secret_cipher import ENC_PREFIX, SecretCipher
from app.source_classifications.runtime import load_source_scope_query_plan
from app.workers.run_manual_action_helper import resolve_host_database_url


def _fake_page(url: str, *, closed: bool = False, raise_on_closed: bool = False) -> Any:
    def _is_closed() -> bool:
        if raise_on_closed:
            raise RuntimeError("page crashed")
        return closed

    return SimpleNamespace(url=url, is_closed=_is_closed)


def test_browser_tabs_reject_crashed_credentialed_and_cross_boundary_tabs() -> None:
    crashed = _fake_page("https://hk.jobsdb.com/jobs", raise_on_closed=True)
    assert page_is_closed(crashed) is True
    assert page_is_closed(SimpleNamespace(url="https://example.com")) is False

    new_tab = _fake_page("about:blank")
    context = SimpleNamespace(
        pages=[
            crashed,
            _fake_page("https://user:secret@hk.jobsdb.com/jobs"),
            _fake_page("http://[::1"),
            _fake_page("file:///etc/passwd"),
        ],
        new_page=lambda: new_tab,
    )
    selected, created = sync_source_tab(context, "https://hk.jobsdb.com")
    assert selected is new_tab
    assert created is True
    assert has_other_open_tab(context, new_tab) is True

    social_feed = _fake_page("https://www.linkedin.com/feed/")
    social_search_content = _fake_page("https://www.linkedin.com/search/results/content/?keywords=ai")
    people_search = _fake_page("https://www.linkedin.com/search/results/people/?keywords=ai")
    spoofed_host = _fake_page("https://evil-linkedin.com/jobs/view/1")
    jobs_tab = _fake_page("https://hk.linkedin.com/jobs/view/123")

    li_ctx = SimpleNamespace(
        pages=[spoofed_host, people_search, social_feed, jobs_tab],
    )
    assert linkedin_tab(li_ctx, "jobs") is jobs_tab
    assert linkedin_tab(li_ctx, "social") is social_feed

    search_only_ctx = SimpleNamespace(pages=[spoofed_host, people_search, social_search_content])
    assert linkedin_tab(search_only_ctx, "social") is social_search_content
    assert linkedin_tab(search_only_ctx, "jobs") is None


def test_secret_cipher_and_runtime_key_migration_failure_paths(
    caplog: pytest.LogCaptureFixture,
) -> None:
    unconfigured = SecretCipher(secret_key="")
    assert unconfigured.is_configured is False
    assert unconfigured.decrypt("plain-secret") == ("plain-secret", False)

    with caplog.at_level(logging.WARNING, logger="app.security.secret_cipher"):
        assert unconfigured.decrypt(f"{ENC_PREFIX}abc", field_name="gemini_api_key") == (None, True)
    assert "APP_SECRET_KEY is not configured" in caplog.text

    configured = SecretCipher(secret_key="test-key-material")
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="app.security.secret_cipher"):
        assert configured.decrypt(ENC_PREFIX, field_name="custom_api_key") == (None, True)
        assert configured.decrypt(f"{ENC_PREFIX}not-valid-token", field_name="custom_api_key") == (
            None,
            True,
        )
    assert "empty ciphertext payload" in caplog.text
    assert "InvalidToken" in caplog.text

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        assert encrypt_existing_runtime_api_keys(conn, secret_key="") == 0
        assert encrypt_existing_runtime_api_keys(conn, secret_key="test-key-material") == 0

        md = MetaData()
        Table(
            "app_runtime_settings",
            md,
            Column("id", Integer, primary_key=True),
            Column("gemini_api_key", String(512)),
        )
        md.create_all(conn)
        already_encrypted = configured.encrypt("sk-already")
        conn.execute(
            text("INSERT INTO app_runtime_settings (id, gemini_api_key) VALUES (1, :val)"),
            {"val": already_encrypted},
        )
        assert encrypt_existing_runtime_api_keys(conn, secret_key="test-key-material") == 0


def test_resolve_host_database_url_translation_and_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("MANUAL_ACTION_HELPER_DATABASE_URL", raising=False)
    assert (
        resolve_host_database_url("postgresql://admin:pw@postgres-db:5432/jobsdb?sslmode=disable")
        == "postgresql://admin:pw@127.0.0.1:5433/jobsdb?sslmode=disable"
    )
    remote = "postgresql://admin:pw@nas.internal:5432/jobsdb"
    assert resolve_host_database_url(remote) == remote

    monkeypatch.setenv("MANUAL_ACTION_HELPER_DATABASE_URL", "postgresql://override@localhost/test")
    assert resolve_host_database_url(remote) == "postgresql://override@localhost/test"


def test_company_industry_taxonomy_descendants_staffing_and_tree() -> None:
    assert get_industry_code_with_descendants(None) == ()
    assert get_industry_code_with_descendants("   ") == ()
    l1_with_children = get_industry_code_with_descendants("technology_software")
    assert l1_with_children[0] == "technology_software"
    assert "tech_enterprise_saas" in l1_with_children
    assert get_industry_code_with_descendants("tech_enterprise_saas") == ("tech_enterprise_saas",)

    assert is_recruitment_staffing_code(RECRUITMENT_STAFFING_L1_CODE) is True
    staffing_children = get_industry_code_with_descendants(RECRUITMENT_STAFFING_L1_CODE)
    assert len(staffing_children) > 1
    assert is_recruitment_staffing_code(staffing_children[1]) is True
    assert is_recruitment_staffing_code("tech_enterprise_saas") is False
    assert is_recruitment_staffing_code("nonexistent_code") is False

    tree = get_industry_tree(db=None)
    assert len(tree) == 18
    assert sum(1 + len(node["children"]) for node in tree) == len(COMPANY_INDUSTRY_SEEDS) == 88


def test_load_source_scope_query_plan_rejects_invalid_mode_and_closes_db(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed = {"flag": False}

    class _FakeDb:
        def close(self) -> None:
            closed["flag"] = True

    monkeypatch.setattr(
        "app.source_classifications.runtime.build_source_classification_adapters",
        lambda: {},
    )
    monkeypatch.setattr(
        "app.source_classifications.runtime.SourceClassificationRegistry",
        lambda _db: SimpleNamespace(list_top_level=lambda _source: []),
    )

    with pytest.raises(ValueError, match="mode must be all or selected"):
        load_source_scope_query_plan(
            "jobsdb",
            mode="unexpected",
            session_factory=lambda: _FakeDb(),
        )
    assert closed["flag"] is True

    closed["flag"] = False
    with pytest.raises(ValueError, match="unknown, inactive, or not top-level"):
        load_source_scope_query_plan(
            "jobsdb",
            mode="selected",
            classification_ids=("missing-id",),
            session_factory=lambda: _FakeDb(),
        )
    assert closed["flag"] is True
