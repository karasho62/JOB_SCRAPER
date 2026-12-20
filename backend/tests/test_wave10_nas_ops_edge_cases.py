"""Edge-case unit and bash dry-run tests for deploy/nas operations scripts."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
NAS_DIR = REPO_ROOT / "deploy" / "nas"
SHELL_FILES = ("_common.sh", "backup.sh", "deploy.sh", "rollback.sh", "smoke.sh")


def _write_executable(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(0o755)


def _copy_nas_scripts(repo_dir: Path) -> Path:
    scripts_dir = repo_dir / "deploy" / "nas"
    scripts_dir.mkdir(parents=True, exist_ok=True)
    for name in SHELL_FILES:
        dst = scripts_dir / name
        dst.write_text((NAS_DIR / name).read_text(encoding="utf-8"), encoding="utf-8")
        dst.chmod(0o644 if name == "_common.sh" else 0o755)
    return scripts_dir


def _init_nas_git_pair(tmp_path: Path, branch: str = "feat/platform-upgrade-2026") -> tuple[Path, Path]:
    origin = tmp_path / "origin.git"
    nas_repo = tmp_path / "nas_repo"
    subprocess.run(["git", "init", "--bare", "-b", branch, str(origin)], check=True, capture_output=True)
    subprocess.run(["git", "clone", str(origin), str(nas_repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(nas_repo), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(nas_repo), "config", "user.name", "Test User"], check=True)

    _copy_nas_scripts(nas_repo)
    (nas_repo / "docker-compose.yml").write_text("services: {}\n", encoding="utf-8")
    (nas_repo / "docker-compose.nas.yml").write_text("services: {}\n", encoding="utf-8")
    (nas_repo / "README.md").write_text("v1\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(nas_repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(nas_repo), "commit", "-m", "initial"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(nas_repo), "push", "-u", "origin", branch], check=True, capture_output=True)
    return origin, nas_repo


def _clean_env(extra_path: Path | None = None) -> dict[str, str]:
    env = {
        "PATH": f"{extra_path}:{os.environ['PATH']}" if extra_path else os.environ["PATH"],
        "HOME": os.environ.get("HOME", "/tmp"),
    }
    return env


def test_common_lockdir_flock_state_and_release_reporting(tmp_path: Path) -> None:
    scripts_dir = _copy_nas_scripts(tmp_path / "repo")
    common = scripts_dir / "_common.sh"
    lock_base = tmp_path / "state" / ".op"
    lock_base.parent.mkdir(parents=True, exist_ok=True)

    # Lockdir fallback (no flock in PATH) blocks a second concurrent holder (subshell) and cleans up.
    bash_res = subprocess.run(
        [
            "bash",
            "-c",
            (
                f'source "{common}"\n'
                f'PATH="/usr/bin:/bin"\n'
                f'nas_acquire_lock "{lock_base}"\n'
                f'if ( nas_acquire_lock "{lock_base}" ) 2>/dev/null; then exit 99; fi\n'
                f'nas_release_lock\n'
                f'[[ ! -d "{lock_base}.lockdir" ]] || exit 98\n'
                f'nas_acquire_lock "{lock_base}"\n'
                f'nas_release_lock\n'
            ),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert bash_res.returncode == 0

    # Explicit flock failure exits non-zero with clear lock error message.
    flock_bin = tmp_path / "flock_bin"
    flock_bin.mkdir()
    _write_executable(flock_bin / "flock", "#!/usr/bin/env bash\nexit 1\n")
    flock_fail = subprocess.run(
        ["bash", "-c", f'source "{common}"; nas_acquire_lock "{lock_base}"'],
        env=_clean_env(flock_bin),
        capture_output=True,
        text=True,
    )
    assert flock_fail.returncode == 1
    assert "Another operation holds lock" in flock_fail.stderr

    state_file = tmp_path / ".deploy-state"
    state_file.write_text(
        "LAST_GOOD_COMMIT=shortsha\nLAST_GOOD_COMMIT=" + ("a" * 40) + "\n",
        encoding="utf-8",
    )
    (tmp_path / ".deploy-pending").write_text("pending=1\n", encoding="utf-8")
    (tmp_path / ".deploy-image-build").write_text("build=1\n", encoding="utf-8")
    report = subprocess.run(
        [
            "bash",
            "-c",
            (
                f'source "{common}"; '
                f'echo "VAL=$(nas_read_state_var "{state_file}" LAST_GOOD_COMMIT)"; '
                f'nas_report_release "{tmp_path}" "deadbeef" ""'
            ),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert f"VAL={'a' * 40}" in report.stdout
    assert "NAS checkout: deadbeef (DETACHED)" in report.stdout
    assert f"Last smoke-verified commit: {'a' * 40}" in report.stdout
    assert "Unverified deployment: yes, unverified image build: yes" in report.stdout


def test_common_active_task_guard_handles_malformed_data_and_poller_with_active_db(
    tmp_path: Path,
) -> None:
    scripts_dir = _copy_nas_scripts(tmp_path / "repo")
    common = scripts_dir / "_common.sh"
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()

    _write_executable(
        fake_bin / "curl",
        (
            "#!/usr/bin/env bash\n"
            'if [[ "$*" == *"flow_runs/filter"* ]]; then\n'
            '  printf "%s" "${FAKE_PREFECT_FLOWS:-[]}"\n'
            'elif [[ "$*" == *"deployments/filter"* ]]; then\n'
            '  printf "%s" "${FAKE_PREFECT_DEPS:-[]}"\n'
            "fi\n"
        ),
    )
    _write_executable(
        fake_bin / "docker",
        (
            "#!/usr/bin/env bash\n"
            'printf "%s\\n" "${FAKE_PG_COUNTS:-0|0|0|0|0|0}"\n'
        ),
    )

    # 1. Invalid JSON from Prefect -> return code 2 (incomplete observation).
    env_bad_json = _clean_env(fake_bin)
    env_bad_json["FAKE_PREFECT_FLOWS"] = "{not-json"
    res_bad_json = subprocess.run(
        ["bash", "-c", f'source "{common}"; nas_check_active_tasks'],
        env=env_bad_json,
        capture_output=True,
        text=True,
    )
    assert res_bad_json.returncode == 2
    assert "Unable to verify Prefect task state" in res_bad_json.stderr

    # 2. Malformed Postgres count columns -> return code 2.
    env_bad_pg = _clean_env(fake_bin)
    env_bad_pg["FAKE_PG_COUNTS"] = "0|0|bad"
    res_bad_pg = subprocess.run(
        ["bash", "-c", f'source "{common}"; nas_check_active_tasks'],
        env=env_bad_pg,
        capture_output=True,
        text=True,
    )
    assert res_bad_pg.returncode == 2
    assert "Unable to verify PostgreSQL task state" in res_bad_pg.stderr

    # 3. Poller tick is NOT ignored when Postgres enrichment_runs > 0 (busy -> rc 1).
    env_busy_poller = _clean_env(fake_bin)
    env_busy_poller["FAKE_PREFECT_FLOWS"] = (
        '[{"id":"r1","name":"poll-tick","state_type":"RUNNING","deployment_id":"dep-poll"}]'
    )
    env_busy_poller["FAKE_PREFECT_DEPS"] = '[{"id":"dep-poll","name":"poll-batch-enrichment-runs"}]'
    env_busy_poller["FAKE_PG_COUNTS"] = "0|0|1|0|0|0"
    res_busy_poller = subprocess.run(
        ["bash", "-c", f'source "{common}"; nas_check_active_tasks'],
        env=env_busy_poller,
        capture_output=True,
        text=True,
    )
    assert res_busy_poller.returncode == 1
    assert "Prefect active flow runs: 1" in res_busy_poller.stderr
    assert "Postgres active tasks: crawl_jobs=0, enrichment_runs=1" in res_busy_poller.stderr

    # 4. manual_action_required alone is non-blocking (returns 0 with note).
    env_manual_only = _clean_env(fake_bin)
    env_manual_only["FAKE_PG_COUNTS"] = "0|3|0|0|0|0"
    res_manual_only = subprocess.run(
        ["bash", "-c", f'source "{common}"; nas_check_active_tasks'],
        env=env_manual_only,
        capture_output=True,
        text=True,
    )
    assert res_manual_only.returncode == 0
    assert "3 crawl_jobs waiting in manual_action_required (non-blocking)" in res_manual_only.stderr


def test_backup_sh_rejects_invalid_args_unready_db_and_empty_dump(tmp_path: Path) -> None:
    scripts_dir = _copy_nas_scripts(tmp_path / "repo")
    backup_sh = scripts_dir / "backup.sh"
    backup_root = tmp_path / "backups"

    for bad_args, expected_err in (
        (["--bucket", "../escape"], "Invalid bucket name"),
        (["--keep", "0"], "--keep must be a positive integer"),
        (["--keep", "03"], "--keep must be a positive integer"),
        (["--unknown-flag"], "Unknown option"),
    ):
        res = subprocess.run(
            ["bash", str(backup_sh), "--backup-root", str(backup_root), *bad_args],
            capture_output=True,
            text=True,
        )
        assert res.returncode == 2
        assert expected_err in res.stderr

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    _write_executable(
        fake_bin / "docker",
        (
            "#!/usr/bin/env bash\n"
            'if [[ "$*" == *"pg_isready"* ]]; then exit "${FAKE_READY_RC:-0}"; fi\n'
            'if [[ "$*" == *"pg_dump"* ]]; then exit 0; fi\n'
            "exit 0\n"
        ),
    )

    env_unready = _clean_env(fake_bin)
    env_unready["FAKE_READY_RC"] = "1"
    unready_res = subprocess.run(
        ["bash", str(backup_sh), "--backup-root", str(backup_root)],
        env=env_unready,
        capture_output=True,
        text=True,
    )
    assert unready_res.returncode == 1
    assert "is not ready" in unready_res.stderr

    # Empty pg_dump output must fail without leaving a .dump or .tmp file behind.
    env_empty = _clean_env(fake_bin)
    env_empty["FAKE_READY_RC"] = "0"
    empty_res = subprocess.run(
        ["bash", str(backup_sh), "--backup-root", str(backup_root), "--bucket", "manual"],
        env=env_empty,
        capture_output=True,
        text=True,
    )
    assert empty_res.returncode == 1
    assert "Dump file is empty" in empty_res.stderr
    assert list((backup_root / "manual").iterdir()) == []


def test_deploy_and_rollback_cli_guards_and_dry_run_force_mode(tmp_path: Path) -> None:
    origin, nas_repo = _init_nas_git_pair(tmp_path)
    deploy_sh = nas_repo / "deploy" / "nas" / "deploy.sh"
    rollback_sh = nas_repo / "deploy" / "nas" / "rollback.sh"
    backup_root = tmp_path / "backups"

    # Push a new commit to origin so --dry-run sees incoming changes.
    work = tmp_path / "work"
    subprocess.run(["git", "clone", str(origin), str(work)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(work), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(work), "config", "user.name", "Test User"], check=True)
    (work / "README.md").write_text("v2\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(work), "commit", "-am", "v2"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(work), "push", "origin", "feat/platform-upgrade-2026"], check=True, capture_output=True)

    initial_head = subprocess.check_output(["git", "-C", str(nas_repo), "rev-parse", "HEAD"], text=True).strip()

    for bad_branch in ("-evil", "feat..main", "bad branch"):
        bad_res = subprocess.run(
            ["bash", str(deploy_sh), "--branch", bad_branch, "--backup-root", str(backup_root)],
            capture_output=True,
            text=True,
        )
        assert bad_res.returncode == 2
        assert "Invalid git branch name" in bad_res.stderr

    # With active Prefect flow, --dry-run without --force must exit 2; with --force it exits 0.
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    _write_executable(
        fake_bin / "curl",
        '#!/usr/bin/env bash\nprintf \'[{"id":"run-1","name":"active-crawl","state_type":"RUNNING"}]\'\n',
    )
    _write_executable(fake_bin / "docker", '#!/usr/bin/env bash\nprintf "0|0|0|0|0|0\\n"\n')

    blocked = subprocess.run(
        ["bash", str(deploy_sh), "--dry-run", "--backup-root", str(backup_root)],
        env=_clean_env(fake_bin),
        capture_output=True,
        text=True,
    )
    assert blocked.returncode == 2
    assert "Could not confirm that all tasks are idle" in blocked.stderr

    forced_dry_run = subprocess.run(
        ["bash", str(deploy_sh), "--dry-run", "--force", "--backup-root", str(backup_root)],
        env=_clean_env(fake_bin),
        capture_output=True,
        text=True,
    )
    assert forced_dry_run.returncode == 0
    assert "--dry-run enabled: stopping before backup" in forced_dry_run.stdout
    assert "Continuing despite active tasks because --force was specified" in forced_dry_run.stderr
    after_head = subprocess.check_output(["git", "-C", str(nas_repo), "rev-parse", "HEAD"], text=True).strip()
    assert after_head == initial_head
    assert not (backup_root / ".deploy-pending").exists()

    # rollback.sh rejects missing commit/state and non-interactive --restore-db without --yes.
    no_commit = subprocess.run(
        ["bash", str(rollback_sh), "--backup-root", str(backup_root)],
        env=_clean_env(fake_bin),
        capture_output=True,
        text=True,
    )
    assert no_commit.returncode == 2
    assert "No --commit specified" in no_commit.stderr

    dump_file = tmp_path / "valid.dump"
    dump_file.write_bytes(b"PGDMP_DUMMY")
    needs_yes = subprocess.run(
        [
            "bash",
            str(rollback_sh),
            "--commit",
            initial_head,
            "--restore-db",
            str(dump_file),
            "--backup-root",
            str(backup_root),
        ],
        env=_clean_env(fake_bin),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
    )
    assert needs_yes.returncode == 2
    assert "requires explicit --yes confirmation" in needs_yes.stderr

    # Unknown CLI flag on smoke.sh exits cleanly with code 2.
    smoke_sh = nas_repo / "deploy" / "nas" / "smoke.sh"
    smoke_bad_arg = subprocess.run(
        ["bash", str(smoke_sh), "--unknown-flag"],
        capture_output=True,
        text=True,
    )
    assert smoke_bad_arg.returncode == 2
    assert "Unknown option" in smoke_bad_arg.stderr


def test_release_waits_for_gated_control_and_requires_fresh_idle_state(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    common = _copy_nas_scripts(repo) / "_common.sh"
    (repo / "backend" / "runtime").mkdir(parents=True)
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    _write_executable(
        fake_bin / "curl",
        """#!/usr/bin/env bash
if [[ "$*" == *flow_runs/filter* ]]; then
  echo flow >> checks
  if [[ -e waited ]]; then
    [[ "$NEXT" == down ]] && exit 7
    if [[ "$NEXT" == lost ]]; then echo "[]"; else echo "$NEXT"; fi
  else
    echo "$FIRST"
  fi
else
  echo "$DEPS"
fi
""",
    )
    _write_executable(
        fake_bin / "docker",
        """#!/usr/bin/env bash
echo db >> checks
if [[ -e waited ]]; then echo "$AFTER"; else echo "$BEFORE"; fi
""",
    )
    _write_executable(
        fake_bin / "sleep",
        """#!/usr/bin/env bash
[[ "$1" == 2 ]] || exit 1
echo sleep >> checks
touch waited
if [[ "$NEXT" == lost ]]; then echo operator > backend/runtime/.release-maintenance; fi
""",
    )
    idle = "0|10|0|0|0|0"
    ctl = '[{"deployment_id":"ctl","state_type":"PENDING"}]'
    dep = '[{"id":"ctl","name":"nas-control"}]'
    busy = '[{"deployment_id":"business","state_type":"RUNNING"}]'

    def verify(
        *,
        first: str = ctl,
        after: str = idle,
        before: str = idle,
        nxt: str = "[]",
        deps: str = dep,
        gated: bool = True,
        waits: int = 0,
        ok: bool = False,
    ) -> None:
        for scratch in ("waited", "checks", "backend/runtime/.release-maintenance"):
            (repo / scratch).unlink(missing_ok=True)
        gate = 'nas_begin_maintenance "$PWD";' if gated else ""
        res = subprocess.run(
            ["bash", "-euc", f'source "{common}"; {gate} nas_require_idle 0'],
            cwd=repo,
            env={**_clean_env(fake_bin), "FIRST": first, "BEFORE": before, "AFTER": after, "NEXT": nxt, "DEPS": deps},
            capture_output=True,
            text=True,
        )
        assert res.returncode == (0 if ok else 2), res.stderr
        tail = ["flow"] if nxt == "down" else ["flow", "db"]
        assert (repo / "checks").read_text().splitlines() == ["flow", "db", "sleep"] * waits + tail

    verify(waits=1, ok=True)
    verify(first=ctl.replace("PENDING", "RUNNING"), waits=1, ok=True)
    verify(nxt=ctl, waits=6)
    verify(gated=False)
    verify(first=ctl.replace("PENDING", "CANCELLING"))
    verify(first=ctl[:-1] + "," + busy[1:])
    verify(before="1|10|0|0|0|0")
    verify(nxt=busy, waits=1)
    verify(after="0|10|0|0|0|1", waits=1)
    verify(after="0|10|0|1|0|0", waits=1)
    verify(after="invalid", waits=1)
    verify(nxt="down", waits=1)
    verify(nxt="lost", waits=1)
    verify(deps=dep[:-1] + ',{"id":"ctl","name":"poll-batch-enrichment-runs"}]')
    verify(deps='[{"id":[],"name":"nas-control"}]')
    verify(first=ctl.replace('PENDING"', 'PENDING","state":{"type":"CANCELLING"}'))
