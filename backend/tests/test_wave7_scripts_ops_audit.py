from __future__ import annotations

import ast
import asyncio
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import create_engine, text

from app.models.source_job_attributes import EmploymentType
from scripts import (
    offertoday_multi_depth_test,
    prepare_headed_crawl_worker_host as host_prep,
    repair_employment_type_registry as repair_script,
)

SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"


def _async_client_calls(script_name: str) -> list[ast.Call]:
    source = (SCRIPTS_DIR / script_name).read_text(encoding="utf-8")
    tree = ast.parse(source, filename=script_name)
    calls: list[ast.Call] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "AsyncClient"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "httpx"
        ):
            calls.append(node)
    return calls


@pytest.mark.parametrize(
    "script_name",
    [
        "smoke_new_sources.py",
        "load_test_offertoday.py",
        "offertoday_multi_depth_test.py",
    ],
)
def test_operational_http_scripts_disable_env_proxy_trust(script_name: str) -> None:
    calls = _async_client_calls(script_name)
    assert calls, f"Expected httpx.AsyncClient calls in {script_name}"
    for call in calls:
        trust_env_kw = next((kw for kw in call.keywords if kw.arg == "trust_env"), None)
        assert trust_env_kw is not None, f"{script_name}:{call.lineno} missing trust_env=False"
        assert isinstance(trust_env_kw.value, ast.Constant)
        assert trust_env_kw.value.value is False


def test_offertoday_multi_depth_main_closes_session_on_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    created_runners: list[offertoday_multi_depth_test.MultiDepthTestRunner] = []
    aclose_mock = AsyncMock()

    original_init = offertoday_multi_depth_test.MultiDepthTestRunner.__init__

    def tracked_init(
        self: offertoday_multi_depth_test.MultiDepthTestRunner,
        api_base: str = offertoday_multi_depth_test.API_BASE,
        quick: bool = False,
    ) -> None:
        original_init(self, api_base=api_base, quick=quick)
        assert self.session._trust_env is False
        monkeypatch.setattr(self.session, "aclose", aclose_mock)
        created_runners.append(self)

    async def failing_run_all(
        self: offertoday_multi_depth_test.MultiDepthTestRunner,
    ) -> None:
        raise RuntimeError("probe failure")

    monkeypatch.setattr(offertoday_multi_depth_test.MultiDepthTestRunner, "__init__", tracked_init)
    monkeypatch.setattr(offertoday_multi_depth_test.MultiDepthTestRunner, "run_all", failing_run_all)
    monkeypatch.setattr("sys.argv", ["offertoday_multi_depth_test.py", "--quick"])

    with pytest.raises(RuntimeError, match="probe failure"):
        asyncio.run(offertoday_multi_depth_test.main())

    assert len(created_runners) == 1
    aclose_mock.assert_awaited_once()


def test_prepare_headed_host_includes_linkedin_social_manual_profile(tmp_path: Path) -> None:
    assert "linkedin-social-browser-profile" in host_prep.MANUAL_ACTION_PROFILE_DIRS

    paths = host_prep.resolve_runtime_paths(repo_root=tmp_path, browser_channel="chromium")
    created = host_prep._ensure_manual_action_profile_dirs(paths)

    social_dir = paths.backend_dir / "runtime" / "manual_actions" / "linkedin-social-browser-profile"
    assert social_dir in created
    assert social_dir.is_dir()


def test_repair_employment_type_registry_supports_dry_run_without_mutating_db(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db_path = tmp_path / "registry.db"
    test_engine = create_engine(f"sqlite:///{db_path}")
    try:
        EmploymentType.__table__.create(test_engine)

        dry_result = repair_script.repair_employment_type_registry(
            db_engine=test_engine,
            dry_run=True,
        )
        assert dry_result.inserted_codes
        with test_engine.connect() as conn:
            assert conn.execute(text("SELECT COUNT(*) FROM employment_types")).scalar_one() == 0

        monkeypatch.setattr(repair_script, "engine", test_engine)
        exit_code = repair_script.main(["--dry-run"])
        assert exit_code == 0
        captured = capsys.readouterr().out
        assert "[dry-run]" in captured
        with test_engine.connect() as conn:
            assert conn.execute(text("SELECT COUNT(*) FROM employment_types")).scalar_one() == 0

        applied_result = repair_script.repair_employment_type_registry(db_engine=test_engine)
        assert applied_result.inserted_codes == dry_result.inserted_codes
        with test_engine.connect() as conn:
            count = conn.execute(text("SELECT COUNT(*) FROM employment_types")).scalar_one()
            assert count == len(applied_result.inserted_codes)
    finally:
        test_engine.dispose()
