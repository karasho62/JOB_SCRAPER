"""Regression tests for Issue #677: ensurepip-less host venv fallback and repair."""
from __future__ import annotations

import os
import subprocess
import urllib.error
from pathlib import Path
from typing import Any

import pytest

from scripts import prepare_headed_crawl_worker_host as host_prep


def _write_fake_venv(paths: host_prep.HostRuntimePaths) -> None:
    paths.venv_python.parent.mkdir(parents=True, exist_ok=True)
    paths.venv_python.write_text("", encoding="utf-8")
    (paths.venv_dir / "pyvenv.cfg").write_text(
        f"include-system-site-packages = true\nexecutable = {os.path.abspath(__file__)}\n",
        encoding="utf-8",
    )


@pytest.mark.parametrize("with_requirements_file", [False, True])
def test_ensurepip_failure_falls_back_to_without_pip_and_get_pip_bootstrap(
    tmp_path: Path,
    with_requirements_file: bool,
) -> None:
    paths = host_prep.resolve_runtime_paths(repo_root=tmp_path, browser_channel="chromium")
    if with_requirements_file:
        paths.requirements_file.parent.mkdir(parents=True, exist_ok=True)
        paths.requirements_file.write_text("httpx>=0.28.1\n", encoding="utf-8")

    commands: list[list[str]] = []
    captured_tmp_paths: list[Path] = []
    partial_marker = paths.venv_dir / "stale-partial-file"
    downloaded_urls: list[str] = []

    def fake_runner(cmd: list[str], **_kwargs: Any) -> None:
        commands.append(cmd)
        if cmd[:4] == ["python3", "-m", "venv", "--system-site-packages"]:
            _write_fake_venv(paths)
            partial_marker.write_text("partial", encoding="utf-8")
            raise subprocess.CalledProcessError(1, cmd)
        if cmd[:5] == ["python3", "-m", "venv", "--without-pip", "--system-site-packages"]:
            assert not partial_marker.exists()
            _write_fake_venv(paths)
            return
        if len(cmd) == 3 and cmd[0] == str(paths.venv_python) and cmd[1].endswith("-get-pip.py"):
            tmp_script = Path(cmd[1])
            assert tmp_script.read_bytes() == b"# fake get-pip\n"
            captured_tmp_paths.append(tmp_script)

    def fake_downloader(url: str) -> bytes:
        downloaded_urls.append(url)
        return b"# fake get-pip\n"

    result = host_prep.ensure_headed_host_runtime(
        paths,
        bootstrap_python=["python3"],
        command_runner=fake_runner,
        project_venv_probe=lambda _py: False,
        get_pip_downloader=fake_downloader,
    )

    assert result.venv_dir == paths.venv_dir
    assert downloaded_urls == [host_prep.GET_PIP_URL]
    assert len(commands) == 4
    assert commands[0][:4] == ["python3", "-m", "venv", "--system-site-packages"]
    assert commands[1][:5] == ["python3", "-m", "venv", "--without-pip", "--system-site-packages"]
    assert commands[2][0] == str(paths.venv_python)
    assert commands[2][1].endswith("-get-pip.py")
    assert commands[2][2] == "--disable-pip-version-check"
    assert commands[3][:4] == [str(paths.venv_python), "-m", "pip", "install"]
    assert len(captured_tmp_paths) == 1
    assert not captured_tmp_paths[0].exists()
    assert paths.requirements_marker_file.exists()


def test_existing_broken_pipless_venv_auto_repairs_via_get_pip(tmp_path: Path) -> None:
    paths = host_prep.resolve_runtime_paths(repo_root=tmp_path, browser_channel="chromium")
    _write_fake_venv(paths)

    commands: list[list[str]] = []
    probed: list[Path] = []
    captured_tmp_paths: list[Path] = []

    def fake_runner(cmd: list[str], **_kwargs: Any) -> None:
        commands.append(cmd)
        if len(cmd) == 3 and cmd[1].endswith("-get-pip.py"):
            captured_tmp_paths.append(Path(cmd[1]))

    def fake_pip_probe(py: Path) -> bool:
        probed.append(py)
        return False

    host_prep.ensure_headed_host_runtime(
        paths,
        bootstrap_python=["python3"],
        command_runner=fake_runner,
        project_venv_probe=lambda _py: False,
        pip_probe=fake_pip_probe,
        get_pip_downloader=lambda _url: b"# repair get-pip\n",
    )

    assert probed == [paths.venv_python]
    assert len(commands) == 2
    assert commands[0][0] == str(paths.venv_python)
    assert commands[0][1].endswith("-get-pip.py")
    assert commands[0][2] == "--disable-pip-version-check"
    assert commands[1][:4] == [str(paths.venv_python), "-m", "pip", "install"]
    assert len(captured_tmp_paths) == 1
    assert not captured_tmp_paths[0].exists()


@pytest.mark.parametrize("failure_mode", ["download_error", "empty_payload", "install_error"])
def test_bootstrap_failure_cleans_up_new_venv_and_raises_actionable_error(
    tmp_path: Path,
    failure_mode: str,
) -> None:
    paths = host_prep.resolve_runtime_paths(repo_root=tmp_path, browser_channel="chromium")
    captured_tmp_paths: list[Path] = []

    def fake_runner(cmd: list[str], **_kwargs: Any) -> None:
        if cmd[:4] == ["python3", "-m", "venv", "--system-site-packages"]:
            _write_fake_venv(paths)
            raise subprocess.CalledProcessError(1, cmd)
        if cmd[:5] == ["python3", "-m", "venv", "--without-pip", "--system-site-packages"]:
            _write_fake_venv(paths)
            return
        if len(cmd) == 3 and cmd[1].endswith("-get-pip.py"):
            captured_tmp_paths.append(Path(cmd[1]))
            if failure_mode == "install_error":
                raise subprocess.CalledProcessError(1, cmd)

    def fake_downloader(_url: str) -> bytes:
        if failure_mode == "download_error":
            raise urllib.error.URLError("offline")
        if failure_mode == "empty_payload":
            return b""
        return b"# fake get-pip\n"

    expected_apt_pkg = host_prep._venv_apt_package_name()
    with pytest.raises(RuntimeError) as exc_info:
        host_prep.ensure_headed_host_runtime(
            paths,
            bootstrap_python=["python3"],
            command_runner=fake_runner,
            project_venv_probe=lambda _py: False,
            get_pip_downloader=fake_downloader,
        )

    assert f"sudo apt-get update && sudo apt-get install -y {expected_apt_pkg}" in str(
        exc_info.value
    )
    assert not paths.venv_dir.exists()
    for tmp_script in captured_tmp_paths:
        assert not tmp_script.exists()


def test_main_formats_runtime_error_without_traceback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = host_prep.resolve_runtime_paths(repo_root=tmp_path, browser_channel="chromium")
    monkeypatch.setattr(host_prep, "resolve_runtime_paths", lambda **_kwargs: paths)

    def fail_runtime(_paths: host_prep.HostRuntimePaths) -> host_prep.HostRuntimePaths:
        raise RuntimeError("install python3.12-venv")

    monkeypatch.setattr(host_prep, "ensure_headed_host_runtime", fail_runtime)
    rc = host_prep.main([])
    captured = capsys.readouterr()

    assert rc == 1
    assert captured.out == ""
    assert "ERROR: install python3.12-venv" in captured.err


def test_headed_host_packages_include_runtime_dependencies() -> None:
    for required_prefix in ("filelock", "meilisearch", "requests"):
        assert any(
            pkg.startswith(required_prefix) for pkg in host_prep.HEADED_HOST_PACKAGES
        ), f"Missing {required_prefix} in HEADED_HOST_PACKAGES"
