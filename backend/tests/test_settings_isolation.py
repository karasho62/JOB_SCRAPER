"""Regression tests for unit-test proxy, .env, and integration-tier isolation (#378, #388)."""

from __future__ import annotations

import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
import urllib.request

import httpx
import pytest

from app import config as app_config
from app.config import Settings, resolve_default_env_file
from tests import conftest as tests_conftest


def test_resolve_default_env_file_respects_override_env_var(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    custom_env = tmp_path / "custom.env"

    monkeypatch.delenv(app_config.ENV_FILE_OVERRIDE_ENV_VAR, raising=False)
    assert resolve_default_env_file() == str(app_config.DEFAULT_ENV_FILE)

    monkeypatch.setenv(app_config.ENV_FILE_OVERRIDE_ENV_VAR, "")
    assert resolve_default_env_file() is None

    monkeypatch.setenv(app_config.ENV_FILE_OVERRIDE_ENV_VAR, str(custom_env))
    assert resolve_default_env_file() == str(custom_env)


def test_settings_ignores_default_env_file_during_unit_tests(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    developer_env = tmp_path / ".env"
    developer_env.write_text("DB_POOL_SIZE=99\nDB_MAX_OVERFLOW=88\n", encoding="utf-8")

    monkeypatch.setattr(app_config, "DEFAULT_ENV_FILE", developer_env)
    monkeypatch.delenv("DB_POOL_SIZE", raising=False)
    monkeypatch.delenv("DB_MAX_OVERFLOW", raising=False)

    isolated = Settings()
    assert isolated.db_pool_size == 10
    assert isolated.db_max_overflow == 20

    explicit = Settings(_env_file=developer_env)
    assert explicit.db_pool_size == 99
    assert explicit.db_max_overflow == 88


@pytest.mark.asyncio
async def test_unit_tests_scrub_proxy_env_and_os_proxy_by_default() -> None:
    for key in tests_conftest.PROXY_ENV_VARS:
        assert key not in os.environ

    assert urllib.request.getproxies() == {}
    async with httpx.AsyncClient() as client:
        assert client is not None


@pytest.mark.asyncio
async def test_unit_test_can_opt_in_to_proxy_env_via_monkeypatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:8899")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:8899")

    assert urllib.request.getproxies() == {
        "http": "http://127.0.0.1:8899",
        "https": "http://127.0.0.1:8899",
    }
    async with httpx.AsyncClient() as client:
        assert client is not None


def test_host_proxy_env_fixture_restores_captured_proxy_vars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(tests_conftest._HOST_PROXY_ENV, "HTTP_PROXY", "http://127.0.0.1:7891")
    monkeypatch.delenv("HTTP_PROXY", raising=False)

    restored = cast(Any, tests_conftest.host_proxy_env).__wrapped__(monkeypatch)
    assert restored["HTTP_PROXY"] == "http://127.0.0.1:7891"
    assert os.environ["HTTP_PROXY"] == "http://127.0.0.1:7891"


def test_collection_classifier_marks_postgres_and_meilisearch_items_only() -> None:
    def pg_fixture() -> None:
        if not os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL"):
            pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")

    def sqlite_fixture() -> None:
        return None

    def unit_test() -> None:
        assert True

    def live_meili_test() -> None:
        pytest.skip("Live Meilisearch is not reachable at http://127.0.0.1:7700")

    class FakeItem:
        def __init__(
            self,
            rel_path: str,
            obj,
            fixturenames: tuple[str, ...] = (),
            name2fixturedefs: dict | None = None,
            callspec=None,
        ) -> None:
            self.path = tests_conftest.TESTS_ROOT / rel_path
            self.obj = obj
            self.fixturenames = fixturenames
            self._fixtureinfo = SimpleNamespace(name2fixturedefs=name2fixturedefs or {})
            self.callspec = callspec
            self.keywords: dict[str, object] = {}
            self.markers: list[str] = []
            self.session: Any = None

        def add_marker(self, marker) -> None:
            self.markers.append(marker.name)
            self.keywords[marker.name] = marker

        def get_closest_marker(self, name: str):
            return self.keywords.get(name)

    pg_item = FakeItem(
        "test_example.py",
        unit_test,
        fixturenames=("database",),
        name2fixturedefs={"database": [SimpleNamespace(func=pg_fixture)]},
    )
    unit_item = FakeItem(
        "test_example.py",
        unit_test,
        fixturenames=("database",),
        name2fixturedefs={"database": [SimpleNamespace(func=sqlite_fixture)]},
    )
    meili_item = FakeItem("test_example.py", live_meili_test)
    batch_pg_item = FakeItem(
        "test_meilisearch_index_batches.py",
        unit_test,
        fixturenames=("index_factory",),
        callspec=SimpleNamespace(params={"index_factory": "postgresql"}),
    )
    batch_sqlite_item = FakeItem(
        "test_meilisearch_index_batches.py",
        unit_test,
        fixturenames=("index_factory",),
        callspec=SimpleNamespace(params={"index_factory": "sqlite"}),
    )
    dynamic_pg_item = FakeItem(
        "test_dispatch_plan_service.py",
        unit_test,
        fixturenames=("request",),
        callspec=SimpleNamespace(params={"database": "postgres_dispatch_db"}),
    )
    dynamic_pg_item.session = SimpleNamespace(
        _fixturemanager=SimpleNamespace(
            getfixturedefs=lambda name, _item: (
                [SimpleNamespace(func=pg_fixture)] if name == "postgres_dispatch_db" else None
            )
        )
    )

    self_item = FakeItem(
        "test_settings_isolation.py",
        test_collection_classifier_marks_postgres_and_meilisearch_items_only,
    )

    tests_conftest.pytest_collection_modifyitems(
        cast(Any, SimpleNamespace()),
        cast(
            list[pytest.Item],
            [
                pg_item,
                unit_item,
                meili_item,
                batch_pg_item,
                batch_sqlite_item,
                dynamic_pg_item,
                self_item,
            ],
        ),
    )

    assert "integration" in pg_item.markers
    assert "integration" not in unit_item.markers
    assert "integration" in meili_item.markers
    assert "integration" in batch_pg_item.markers
    assert "integration" not in batch_sqlite_item.markers
    assert "integration" in dynamic_pg_item.markers
    assert "integration" not in self_item.markers
