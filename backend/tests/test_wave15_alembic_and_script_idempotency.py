"""Wave 15D unit tests for Alembic and CLI script idempotency and error paths (Refs #596)."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
from sqlalchemy import Column, Integer, MetaData, create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.models.source_job_attributes import EmploymentType
from scripts import (
    migrate_db,
    reindex_meilisearch,
    repair_employment_type_registry as repair_script,
    sandbox_cutover,
    serve_prefect_flows,
)


def _isolated_employment_metadata() -> MetaData:
    metadata = MetaData()
    EmploymentType.__table__.to_metadata(metadata)
    return metadata


def test_migrate_db_cli_flags_error_handling_and_idempotent_runs(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls: list[dict[str, Any]] = []

    def _fake_migrate(**kwargs: Any) -> str:
        calls.append(kwargs)
        return "upgraded"

    monkeypatch.setattr(migrate_db, "migrate_database", _fake_migrate)
    rc = migrate_db.main(
        [
            "--database-url",
            "postgresql://admin:pass@localhost:5432/jobsdb",
            "--revision",
            "head",
            "--no-stamp-legacy",
        ]
    )
    assert rc == 0
    assert calls == [
        {
            "database_url": "postgresql://admin:pass@localhost:5432/jobsdb",
            "stamp_legacy_if_matching": False,
            "force_stamp": False,
            "target_revision": "head",
        }
    ]
    out = capsys.readouterr().out
    assert "Database migration completed (upgraded -> head)." in out

    def _failing_migrate(**_kwargs: Any) -> str:
        raise migrate_db.DatabaseMigrationError("baseline mismatch")

    monkeypatch.setattr(migrate_db, "migrate_database", _failing_migrate)
    err_rc = migrate_db.main(["--force-stamp"])
    assert err_rc == 1
    assert "ERROR: Database migration failed: baseline mismatch" in capsys.readouterr().err

    # Unmocked repeated SQLite migration idempotency check
    monkeypatch.undo()
    engine = create_engine("sqlite:///:memory:")
    metadata = _isolated_employment_metadata()
    try:
        assert migrate_db.migrate_database(db_engine=engine, metadata=metadata) == "upgraded"
        assert migrate_db.migrate_database(db_engine=engine, metadata=metadata) == "upgraded"
        with engine.connect() as conn:
            versions = list(
                conn.execute(
                    text(f"SELECT version_num FROM {migrate_db.ALEMBIC_VERSION_TABLE}")
                ).scalars()
            )
            count = int(conn.execute(text("SELECT count(*) FROM employment_types")).scalar() or 0)
        assert len(versions) == 1
        assert count == len(EMPLOYMENT_TYPE_SEEDS)
    finally:
        engine.dispose()


def test_ensure_prefect_database_idempotency_and_failure_tolerance() -> None:
    sqlite_engine = create_engine("sqlite:///:memory:")
    try:
        assert migrate_db.ensure_prefect_database(sqlite_engine) is False
    finally:
        sqlite_engine.dispose()

    def _mock_pg_engine(*, exists_scalar: int | None, error: Exception | None = None) -> tuple[Any, MagicMock]:
        conn = MagicMock()
        if error is not None:
            conn.execute.side_effect = error
        else:
            scalar_result = MagicMock()
            scalar_result.scalar.return_value = exists_scalar
            conn.execute.side_effect = [scalar_result, MagicMock()]
        cm = MagicMock()
        cm.__enter__.return_value = conn
        cm.__exit__.return_value = None
        bound = MagicMock()
        bound.execution_options.return_value = cm
        eng = MagicMock()
        eng.dialect = SimpleNamespace(name="postgresql")
        eng.connect.return_value = bound
        return eng, conn

    existing_engine, existing_conn = _mock_pg_engine(exists_scalar=1)
    assert migrate_db.ensure_prefect_database(existing_engine) is False
    assert existing_conn.execute.call_count == 1

    missing_engine, missing_conn = _mock_pg_engine(exists_scalar=None)
    assert migrate_db.ensure_prefect_database(missing_engine) is True
    assert missing_conn.execute.call_count == 2
    assert 'CREATE DATABASE "prefect"' in str(missing_conn.execute.call_args_list[1].args[0])

    err_engine, _ = _mock_pg_engine(exists_scalar=None, error=SQLAlchemyError("permission denied"))
    assert migrate_db.ensure_prefect_database(err_engine) is False


def test_serve_prefect_flows_url_translation_pool_idempotency_and_dry_run(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert (
        serve_prefect_flows._translate_docker_service_url(
            "postgresql://admin:secret@postgres-db:5432/jobsdb?sslmode=disable"
        )
        == "postgresql://admin:secret@127.0.0.1:5433/jobsdb?sslmode=disable"
    )
    assert (
        serve_prefect_flows._translate_docker_service_url("http://meilisearch:7700")
        == "http://127.0.0.1:7700"
    )
    assert (
        serve_prefect_flows._translate_docker_service_url("http://PREFECT-SERVER:4200/api")
        == "http://127.0.0.1:4200/api"
    )
    assert (
        serve_prefect_flows._translate_docker_service_url("http://127.0.0.1:4200/api")
        == "http://127.0.0.1:4200/api"
    )

    client_type = httpx.Client
    recorded_clients: list[dict[str, Any]] = []
    status_iter = iter((409, 201))
    read_status = iter((404, 200, 404))

    @contextmanager
    def _fake_httpx_client(**kwargs: Any) -> Generator[Any, None, None]:
        recorded_clients.append(kwargs)

        class _Client:
            def get(self, url: str) -> httpx.Response:
                return httpx.Response(next(read_status), request=httpx.Request("GET", url), json={"type": "process"})

            def post(self, url: str, json: dict[str, Any]) -> httpx.Response:
                code = next(status_iter)
                return httpx.Response(code, request=httpx.Request("POST", url), json=json)

        yield _Client()

    monkeypatch.setattr(httpx, "Client", _fake_httpx_client)
    serve_prefect_flows.ensure_work_pools("http://127.0.0.1:4200/api/")
    assert recorded_clients == [{"timeout": 10.0, "trust_env": False}]

    status_fail = iter((500,))
    monkeypatch.setattr(
        httpx,
        "Client",
        lambda **kwargs: _fake_client_from_iter(status_fail, kwargs),
    )
    with pytest.raises(httpx.HTTPStatusError):
        serve_prefect_flows.ensure_work_pools("http://127.0.0.1:4200/api", pool_names=("default",))

    # Prefect subclasses the actual client at import time.
    monkeypatch.setattr(httpx, "Client", client_type)
    from app.config import settings

    monkeypatch.setattr(settings, "prefect_api_url", settings.prefect_api_url)
    monkeypatch.setattr(settings, "database_url", settings.database_url)
    monkeypatch.setattr(settings, "meilisearch_url", settings.meilisearch_url)
    monkeypatch.delenv("PREFECT_API_URL", raising=False)
    monkeypatch.setenv("PYTHONPATH", "")

    rc = serve_prefect_flows.main(
        ["--dry-run", "--deploy", "--prefect-api-url", "http://prefect-server:4200/api"]
    )
    assert rc == 0
    stdout = capsys.readouterr().out
    assert "PREFECT_API_URL=http://prefect-server:4200/api" in stdout
    assert "[pool=crawler]" in stdout
    assert "[pool=default]" in stdout
    assert stdout.count("DEPLOYMENT=") == 9


@contextmanager
def _fake_client_from_iter(
    codes: Any,
    _kwargs: dict[str, Any],
) -> Generator[Any, None, None]:
    class _Client:
        def get(self, url: str) -> httpx.Response:
            return httpx.Response(next(codes), request=httpx.Request("GET", url))

        def post(self, url: str, json: dict[str, Any]) -> httpx.Response:
            return httpx.Response(next(codes), request=httpx.Request("POST", url), json=json)

    yield _Client()


def test_reindex_meilisearch_cli_and_session_lifecycle(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    owned_session = MagicMock()
    owned_session.close = MagicMock()
    monkeypatch.setattr(reindex_meilisearch, "SessionLocal", lambda: owned_session)

    failing_service = MagicMock()
    failing_service.reindex_all.side_effect = RuntimeError("meili unavailable")
    with pytest.raises(RuntimeError, match="meili unavailable"):
        reindex_meilisearch.run_reindex(service=failing_service, batch_size=50, reset_index=True)
    owned_session.close.assert_called_once()

    external_session = MagicMock()
    external_session.close = MagicMock()
    ok_service = MagicMock()
    ok_service.reindex_all.return_value = {
        "indexed": 12,
        "deleted": 1,
        "batches": 2,
        "total_in_index": 12,
    }
    res = reindex_meilisearch.run_reindex(db=external_session, service=ok_service, batch_size=25)
    assert res["indexed"] == 12
    external_session.close.assert_not_called()

    created_services: list[dict[str, Any]] = []

    class _DummySyncService:
        def __init__(self, **kwargs: Any) -> None:
            created_services.append(kwargs)
            self.index_name = kwargs.get("index_name") or "jobs"

    monkeypatch.setattr(reindex_meilisearch, "MeilisearchSyncService", _DummySyncService)
    monkeypatch.setattr(
        reindex_meilisearch,
        "run_reindex",
        lambda **_kwargs: {
            "indexed": 5,
            "deleted": 0,
            "batches": 1,
            "total_in_index": 5,
        },
    )
    rc = reindex_meilisearch.main(
        [
            "--batch-size",
            "120",
            "--index",
            "jobs_ci",
            "--embedding-backend",
            "none",
            "--reset",
        ]
    )
    assert rc == 0
    assert created_services == [
        {
            "url": None,
            "api_key": None,
            "index_name": "jobs_ci",
            "embedding_backend": "none",
        }
    ]
    assert "Reindexed 5 jobs into 'jobs_ci'" in capsys.readouterr().out


def test_sandbox_cutover_cli_guards_and_verification_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    artifact = tmp_path / "retention.json"
    artifact.write_text('{"ok": true}', encoding="utf-8")

    # Missing required --confirm-destroy-sandbox triggers SystemExit(2)
    with pytest.raises(SystemExit) as sys_exc:
        sandbox_cutover.main(["clear-database", "--artifact", str(artifact)])
    assert sys_exc.value.code == 2

    dummy_cutover = MagicMock()
    monkeypatch.setattr(sandbox_cutover, "_cutover", lambda: dummy_cutover)

    # Missing --confirm-services-stopped refuses destructive cleanup
    with pytest.raises(RuntimeError, match="until all services are stopped"):
        sandbox_cutover.main(
            [
                "clear-database",
                "--artifact",
                str(artifact),
                "--confirm-destroy-sandbox",
            ]
        )
    dummy_cutover.validate_artifact.assert_not_called()

    # bootstrap succeeds cleanly
    monkeypatch.setattr(sandbox_cutover, "migrate_database", lambda **_kw: "upgraded")
    assert sandbox_cutover.main(["bootstrap"]) == 0
    assert json.loads(capsys.readouterr().out) == {"bootstrapped": True}

    # finalize failure must keep artifact intact and never delete it
    dummy_cutover.verify_retained.return_value = SimpleNamespace(
        matched=False,
        mismatches=["jobs count mismatch"],
    )
    monkeypatch.setattr(
        sandbox_cutover,
        "verify_post_cutover_state",
        lambda **_kw: SimpleNamespace(clean=True, issues=[]),
    )
    with pytest.raises(RuntimeError, match="Sandbox verification failed: jobs count mismatch"):
        sandbox_cutover.main(["finalize", "--artifact", str(artifact)])
    dummy_cutover.delete_artifact_after_verification.assert_not_called()
    assert artifact.exists()


def test_repair_employment_type_registry_idempotency_and_missing_table() -> None:
    empty_engine = create_engine("sqlite:///:memory:")
    try:
        meta = MetaData()
        from sqlalchemy import Table

        Table("other_table", meta, Column("id", Integer, primary_key=True))
        meta.create_all(empty_engine)
        with pytest.raises(
            repair_script.EmploymentTypeRegistryRepairError,
            match="requires the existing employment_types table",
        ):
            repair_script.repair_employment_type_registry(db_engine=empty_engine)
    finally:
        empty_engine.dispose()

    engine = create_engine("sqlite:///:memory:")
    try:
        EmploymentType.__table__.create(engine)
        with engine.begin() as conn:
            conn.execute(
                EmploymentType.__table__.insert().values(
                    code="custom_contract",
                    label="Custom Contract",
                    sort_order=999,
                )
            )

        first = repair_script.repair_employment_type_registry(db_engine=engine, dry_run=False)
        assert len(first.inserted_codes) == len(EMPLOYMENT_TYPE_SEEDS)
        assert first.unknown_codes == ("custom_contract",)

        second = repair_script.repair_employment_type_registry(db_engine=engine, dry_run=False)
        assert second.inserted_codes == ()
        assert second.updated_codes == ()
        assert set(second.unchanged_codes) == {seed[0] for seed in EMPLOYMENT_TYPE_SEEDS}
        assert second.unknown_codes == ("custom_contract",)
    finally:
        engine.dispose()


@pytest.mark.parametrize("kind", ["process", "docker"])
def test_prefect_redeploy_does_not_recreate_existing_pools(monkeypatch, kind):
    calls = []
    client = httpx.Client

    def lookup(request):
        calls.append((request.method, request.url.path))
        return httpx.Response(200, json={"type": kind})

    monkeypatch.setattr(httpx, "Client", lambda **kw: client(transport=httpx.MockTransport(lookup), **kw))
    if kind == "docker":
        with pytest.raises(RuntimeError, match="process work pool"):
            serve_prefect_flows.ensure_work_pools("http://test/api", pool_names=["crawler"])
    else:
        serve_prefect_flows.ensure_work_pools("http://test/api", pool_names=["crawler"])
    assert calls == [("GET", "/api/work_pools/crawler")]
