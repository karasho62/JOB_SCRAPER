"""Wave 14D unit tests for NAS ops disk-space warnings and failure diagnostics (Refs #584)."""

from __future__ import annotations

import os
from pathlib import Path
import stat
import subprocess

from tests.test_nas_ops_scripts import (
    NAS_DIR,
    _env_with_bin,
    _init_git_pair,
    _make_fake_bin,
    _new_remote_version,
    _run_nas,
)

_COMMON_SH = NAS_DIR / "_common.sh"


def _write_exe(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _install_fake_df(bin_dir: Path, *, avail_kb: int = 5_000_000, rc: int = 0) -> None:
    _write_exe(
        bin_dir / "df",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"if [[ {rc} -ne 0 ]]; then\n"
        "  echo 'df: mocked failure' >&2\n"
        f"  exit {rc}\n"
        "fi\n"
        "cat <<EOF\n"
        "Filesystem 1024-blocks Used Available Capacity Mounted on\n"
        f"/dev/sda1 10000000 5000000 {avail_kb} 50% /\n"
        "EOF\n",
    )


def _run_common_snippet(
    snippet: str,
    *,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    return subprocess.run(
        ["bash", "-c", f"set -Eeuo pipefail; source '{_COMMON_SH}'; {snippet}"],
        env=merged_env,
        capture_output=True,
        text=True,
        timeout=15,
    )


def test_nas_report_disk_space_thresholds_validation_and_resilience(
    tmp_path: Path,
) -> None:
    target = tmp_path / "backups"
    target.mkdir()

    ok_bin = tmp_path / "ok_df"
    _install_fake_df(ok_bin, avail_kb=2_048_000)  # 2000 MiB
    ok_res = _run_common_snippet(
        f'nas_report_disk_space "{target}"',
        env={"PATH": f"{ok_bin}:{os.environ.get('PATH', '')}"},
    )
    assert ok_res.returncode == 0
    assert "[nas-ops] Free disk space at" in ok_res.stdout
    assert "2000 MiB" in ok_res.stdout
    assert "WARNING:" not in ok_res.stderr

    low_bin = tmp_path / "low_df"
    _install_fake_df(low_bin, avail_kb=512 * 1024)  # 512 MiB
    low_res = _run_common_snippet(
        f'nas_report_disk_space "{target}"',
        env={
            "PATH": f"{low_bin}:{os.environ.get('PATH', '')}",
            "NAS_DISK_WARN_MIN_MB": "1024",
        },
    )
    assert low_res.returncode == 0
    assert "512 MiB" in low_res.stdout
    assert "WARNING: Low free disk space" in low_res.stderr
    assert "1024 MiB threshold" in low_res.stderr

    bad_env_res = _run_common_snippet(
        f'nas_report_disk_space "{target}"',
        env={"NAS_DISK_WARN_MIN_MB": "not-a-number"},
    )
    assert bad_env_res.returncode == 2
    assert "NAS_DISK_WARN_MIN_MB" in bad_env_res.stderr

    fail_bin = tmp_path / "fail_df"
    _install_fake_df(fail_bin, rc=1)
    fail_res = _run_common_snippet(
        f'nas_report_disk_space "{target}"',
        env={"PATH": f"{fail_bin}:{os.environ.get('PATH', '')}"},
    )
    assert fail_res.returncode == 0
    assert "Unable to inspect disk space" in fail_res.stderr


def test_nas_check_active_tasks_distinguishes_prefect_http_vs_json_errors(
    tmp_path: Path,
) -> None:
    http_fail_bin = _make_fake_bin(tmp_path / "http_fail")
    _write_exe(
        http_fail_bin / "curl",
        "#!/usr/bin/env bash\n"
        "echo 'curl: (7) Failed to connect to 127.0.0.1 port 4200' >&2\n"
        "exit 7\n",
    )
    http_res = _run_common_snippet(
        "nas_check_active_tasks",
        env=_env_with_bin(http_fail_bin),
    )
    assert http_res.returncode == 2
    assert "Prefect API request failed" in http_res.stderr
    assert "ERROR: Unable to verify Prefect task state." in http_res.stderr

    for bad_payload in ("{not-json", "{}"):
        json_fail_bin = _make_fake_bin(
            tmp_path / f"json_fail_{len(bad_payload)}"
        )
        env = {**_env_with_bin(json_fail_bin), "PREFECT_PAYLOAD": bad_payload}
        json_res = _run_common_snippet("nas_check_active_tasks", env=env)
        assert json_res.returncode == 2
        assert "Invalid Prefect /api/flow_runs/filter payload" in json_res.stderr
        assert "ERROR: Unable to verify Prefect task state." in json_res.stderr


def test_backup_and_deploy_dry_run_report_low_disk_warning_non_fatally(
    tmp_path: Path,
) -> None:
    origin, repo = _init_git_pair(tmp_path)
    _new_remote_version(origin, tmp_path)
    fake = _make_fake_bin(tmp_path)
    _install_fake_df(fake, avail_kb=256 * 1024)  # 256 MiB

    dry_run = _run_nas(
        repo,
        fake,
        "--dry-run",
        NAS_DISK_WARN_MIN_MB="1024",
    )
    assert dry_run.returncode == 0, dry_run.stderr
    assert "[nas-ops] Free disk space at" in dry_run.stdout
    assert "WARNING: Low free disk space" in dry_run.stderr

    backup_res = _run_nas(
        repo,
        fake,
        script="backup",
        NAS_DISK_WARN_MIN_MB="1024",
    )
    assert backup_res.returncode == 0, backup_res.stderr
    assert "[nas-ops] Free disk space at" in backup_res.stdout
    assert "BACKUP_FILE=" in backup_res.stdout
    assert "WARNING: Low free disk space" in backup_res.stderr


def test_smoke_emits_container_diagnostics_when_core_container_unhealthy(
    tmp_path: Path,
) -> None:
    _, repo = _init_git_pair(tmp_path)
    fake = _make_fake_bin(tmp_path)

    _write_exe(
        fake / "docker",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        "cmd=\"${1:-}\"\n"
        "shift || true\n"
        "if [[ \"$cmd\" == \"inspect\" ]]; then\n"
        "  fmt=\"${2:-}\"\n"
        "  target=\"${3:-}\"\n"
        "  if [[ \"$fmt\" == *'OOMKilled'* ]]; then\n"
        "    echo 'running exit=0 oom=false last_hc=1:curl timeout'\n"
        "    exit 0\n"
        "  fi\n"
        "  if [[ \"$target\" == \"backend-api\" ]]; then\n"
        "    echo 'unhealthy'\n"
        "    exit 0\n"
        "  fi\n"
        "  if [[ \"$fmt\" == *'ExitCode'* ]]; then\n"
        "    echo 'exited:0'\n"
        "    exit 0\n"
        "  fi\n"
        "  echo 'healthy'\n"
        "  exit 0\n"
        "fi\n"
        "if [[ \"$cmd\" == \"compose\" ]]; then\n"
        "  while [[ $# -gt 0 ]]; do\n"
        "    if [[ \"$1\" == \"ps\" ]]; then\n"
        "      echo 'cid-123'\n"
        "      exit 0\n"
        "    fi\n"
        "    shift\n"
        "  done\n"
        "fi\n"
        "exit 0\n",
    )

    smoke_res = subprocess.run(
        [
            "bash",
            str(repo / "deploy/nas/smoke.sh"),
            "--repo-dir",
            str(repo),
            "--skip-port-check",
        ],
        env=_env_with_bin(fake),
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert smoke_res.returncode != 0
    assert "container backend-api health is 'unhealthy' (expected healthy)" in smoke_res.stderr
    assert "[diag] container backend-api:" in smoke_res.stderr
    assert "curl timeout" in smoke_res.stderr
