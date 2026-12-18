"""Wave 17E unit tests for NAS rollback/backup env guards, diagnostics, and dry-run."""

from __future__ import annotations

import os
from pathlib import Path
import stat
import subprocess

import pytest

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


def test_backup_and_rollback_reject_empty_paths_without_touching_pwd(
    tmp_path: Path,
) -> None:
    _, repo = _init_git_pair(tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    caller_dir = tmp_path / "caller_cwd"
    caller_dir.mkdir()
    env = _env_with_bin(fake)

    backup_empty = subprocess.run(
        ["bash", str(repo / "deploy/nas/backup.sh"), "--backup-root", ""],
        cwd=caller_dir,
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert backup_empty.returncode == 2
    assert "non-empty" in backup_empty.stderr
    assert not (caller_dir / "daily").exists()
    assert not (caller_dir / ".backup.lock").exists()

    rollback_empty_root = subprocess.run(
        ["bash", str(repo / "deploy/nas/rollback.sh"), "--backup-root", ""],
        cwd=caller_dir,
        env={**env, "NAS_BACKUP_ROOT": ""},
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert rollback_empty_root.returncode == 2
    assert "non-empty" in rollback_empty_root.stderr
    assert not (caller_dir / ".deploy.lock").exists()

    head_sha = subprocess.check_output(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
    ).strip()
    for flag in ("--commit", "--restore-db"):
        args = ["bash", str(repo / "deploy/nas/rollback.sh"), "--backup-root", str(tmp_path / "b")]
        if flag == "--restore-db":
            args.extend(["--commit", head_sha, "--restore-db", ""])
        else:
            args.extend(["--commit", ""])
        bad_arg = subprocess.run(args, env=env, capture_output=True, text=True, timeout=15)
        assert bad_arg.returncode == 2
        assert "non-empty" in bad_arg.stderr
    assert not log.exists()


@pytest.mark.parametrize(
    ("env_var", "bad_value", "flag"),
    [
        ("NAS_PG_DB", "../evil", "--db-name"),
        ("NAS_PG_DB", "jobsdb;DROP", "--db-name"),
        ("NAS_PG_DB", "1bad", "--db-name"),
        ("NAS_PG_USER", "admin;bad", "--db-user"),
        ("NAS_PG_CONTAINER", "bad container", "--container"),
        ("NAS_PG_CONTAINER", "", "--container"),
    ],
)
def test_backup_and_rollback_reject_unsafe_pg_identifiers_before_side_effects(
    tmp_path: Path,
    env_var: str,
    bad_value: str,
    flag: str,
) -> None:
    _, repo = _init_git_pair(tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    backup_root = tmp_path / "untouched_backups"
    env = _env_with_bin(fake)

    backup_res = subprocess.run(
        [
            "bash",
            str(repo / "deploy/nas/backup.sh"),
            "--backup-root",
            str(backup_root),
            flag,
            bad_value,
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert backup_res.returncode == 2
    assert not backup_root.exists()

    head_sha = subprocess.check_output(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
    ).strip()
    rollback_res = subprocess.run(
        [
            "bash",
            str(repo / "deploy/nas/rollback.sh"),
            "--backup-root",
            str(backup_root),
            "--commit",
            head_sha,
        ],
        env={**env, env_var: bad_value},
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert rollback_res.returncode == 2
    assert not backup_root.exists()
    assert not log.exists()


def test_backup_dry_run_checks_readiness_without_creating_dirs_or_dumps(
    tmp_path: Path,
) -> None:
    _, repo = _init_git_pair(tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    backup_root = tmp_path / "dry_backups"

    bad_disk_env = _run_nas(
        repo,
        fake,
        "--dry-run",
        script="backup",
        NAS_DISK_WARN_MIN_MB="bad",
    )
    assert bad_disk_env.returncode == 2
    assert "NAS_DISK_WARN_MIN_MB" in bad_disk_env.stderr

    dry_res = subprocess.run(
        [
            "bash",
            str(repo / "deploy/nas/backup.sh"),
            "--dry-run",
            "--backup-root",
            str(backup_root),
        ],
        env=_env_with_bin(fake),
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert dry_res.returncode == 0, dry_res.stderr
    assert "--dry-run enabled" in dry_res.stdout
    assert not backup_root.exists()
    assert "pg_dump" not in log.read_text(encoding="utf-8")


def test_rollback_dry_run_previews_diff_and_guards_without_mutating_stack(
    tmp_path: Path,
) -> None:
    origin, repo = _init_git_pair(tmp_path)
    v1_sha = subprocess.check_output(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
    ).strip()
    _new_remote_version(origin, tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)

    deploy = _run_nas(repo, fake, "--no-build")
    assert deploy.returncode == 0, deploy.stderr
    v2_sha = subprocess.check_output(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
    ).strip()
    log.unlink(missing_ok=True)

    dump = tmp_path / "snap.dump"
    dump.write_bytes(b"PGDMP")

    busy_fake = _make_fake_bin(tmp_path / "busy", active_prefect=True)
    blocked = _run_nas(
        repo,
        busy_fake,
        "--dry-run",
        "--restore-db",
        str(dump),
        script="rollback",
    )
    assert blocked.returncode == 2
    assert "idle" in blocked.stderr.lower()

    dry = _run_nas(
        repo,
        fake,
        "--dry-run",
        "--restore-db",
        str(dump),
        script="rollback",
    )
    assert dry.returncode == 0, dry.stderr
    assert f"Target commit: {v1_sha[:8]}" in dry.stdout
    assert "--dry-run enabled" in dry.stdout
    assert subprocess.check_output(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
    ).strip() == v2_sha
    recorded = log.read_text(encoding="utf-8")
    assert "pg_restore" in recorded
    assert "createdb" not in recorded
    assert "pg_dump" not in recorded
    assert " up " not in recorded


def test_rollback_check_revision_trims_crlf_and_distinguishes_db_errors(
    tmp_path: Path,
) -> None:
    origin, repo = _init_git_pair(tmp_path)
    _new_remote_version(origin, tmp_path)
    fake = _make_fake_bin(tmp_path)
    deploy = _run_nas(repo, fake, "--no-build")
    assert deploy.returncode == 0, deploy.stderr

    crlf_res = _run_nas(
        repo,
        fake,
        "--dry-run",
        script="rollback",
        REVISION="0012_crawl_perf_indexes\r",
    )
    assert crlf_res.returncode == 0, crlf_res.stderr

    empty_rev_res = _run_nas(
        repo,
        fake,
        "--dry-run",
        script="rollback",
        REVISION="   ",
    )
    assert empty_rev_res.returncode == 1
    assert "Unable to read valid alembic_version" in empty_rev_res.stderr

    future_rev_res = _run_nas(
        repo,
        fake,
        "--dry-run",
        script="rollback",
        REVISION="0099_future",
    )
    assert future_rev_res.returncode == 1
    assert "0099_future" in future_rev_res.stderr
    assert "ahead of the rollback target" in future_rev_res.stderr


def test_nas_validate_secrets_reports_compose_config_failures(tmp_path: Path) -> None:
    _, repo = _init_git_pair(tmp_path)
    bad_bin = _make_fake_bin(tmp_path / "bad_compose")
    _write_exe(
        bad_bin / "docker",
        "#!/usr/bin/env bash\n"
        "echo 'yaml error: line 1' >&2\n"
        "exit 1\n",
    )
    res = _run_common_snippet(
        f'nas_validate_secrets "{repo}"',
        env=_env_with_bin(bad_bin),
    )
    assert res.returncode == 1
    assert "Failed to resolve NAS Compose config" in res.stderr
