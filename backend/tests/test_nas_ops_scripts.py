"""Automated unit & contract tests for NAS ops scripts and GitHub Actions workflow (#363)."""

from __future__ import annotations

import atexit
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest
import yaml  # type: ignore[import-untyped]

REPO_ROOT = Path(__file__).resolve().parents[2]
NAS_DIR = REPO_ROOT / "deploy" / "nas"
WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "deploy-nas.yml"
EXECUTABLE_SCRIPTS = ("backup.sh", "smoke.sh", "deploy.sh", "rollback.sh")
ALL_SHELL_FILES = ("_common.sh", *EXECUTABLE_SCRIPTS)

_SHARED_ROOT: Path | None = None
_SHARED_FAKE_BIN: Path | None = None
_SHARED_GIT_TEMPLATE: tuple[Path, Path] | None = None


def _get_shared_root() -> Path:
    global _SHARED_ROOT
    if _SHARED_ROOT is None:
        _SHARED_ROOT = Path(tempfile.mkdtemp(prefix="nas_ops_test_shared_"))
        atexit.register(shutil.rmtree, _SHARED_ROOT, True)
    return _SHARED_ROOT


def _write_executable(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(0o755)


def _build_git_pair(tmp_path: Path, branch: str = "feat/platform-upgrade-2026") -> tuple[Path, Path]:
    """Create a bare origin repo and a NAS clone containing deploy/nas scripts."""
    origin = tmp_path / "origin.git"
    nas_repo = tmp_path / "nas_repo"
    subprocess.run(["git", "init", "--bare", "-b", branch, str(origin)], check=True, capture_output=True)
    subprocess.run(["git", "clone", str(origin), str(nas_repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(nas_repo), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(nas_repo), "config", "user.name", "Test User"], check=True)

    nas_scripts_dir = nas_repo / "deploy" / "nas"
    nas_scripts_dir.mkdir(parents=True, exist_ok=True)
    for name in ALL_SHELL_FILES:
        dst = nas_scripts_dir / name
        dst.write_text((NAS_DIR / name).read_text(encoding="utf-8"), encoding="utf-8")
        dst.chmod(0o755 if name in EXECUTABLE_SCRIPTS else 0o644)
    (nas_repo / "docker-compose.yml").write_text("services: {}\n", encoding="utf-8")
    (nas_repo / "docker-compose.nas.yml").write_text("services: {}\n", encoding="utf-8")
    (nas_repo / "app.txt").write_text("v1\n", encoding="utf-8")
    versions = nas_repo / "backend" / "alembic" / "versions"
    versions.mkdir(parents=True)
    (versions / "0012_crawl_perf_indexes.py").write_text('revision = "0012_crawl_perf_indexes"\n')

    subprocess.run(["git", "-C", str(nas_repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(nas_repo), "commit", "-m", "initial"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(nas_repo), "push", "-u", "origin", branch], check=True, capture_output=True)

    # Untracked NAS-only runtime files (must not trigger dirty-tracked guard)
    (nas_repo / ".env").write_text(
        "POSTGRES_PASSWORD=synthetic-db-test\nMEILISEARCH_MASTER_KEY=synthetic-search-test-key\n"
        "APP_SECRET_KEY=synthetic-app-test-key\n",
        encoding="utf-8",
    )
    (nas_scripts_dir / "auth.caddy").write_text(
        "basic_auth {\n\tfamily $2a$14$" + "a" * 53 + "\n}\n", encoding="utf-8"
    )
    return origin, nas_repo


def _init_git_pair(tmp_path: Path, branch: str = "feat/platform-upgrade-2026") -> tuple[Path, Path]:
    """Return an isolated bare origin + NAS clone, cloned once per test process."""
    global _SHARED_GIT_TEMPLATE
    if branch != "feat/platform-upgrade-2026":
        return _build_git_pair(tmp_path, branch=branch)
    if _SHARED_GIT_TEMPLATE is None:
        tmpl_dir = _get_shared_root() / "git_template"
        tmpl_dir.mkdir(parents=True, exist_ok=True)
        _SHARED_GIT_TEMPLATE = _build_git_pair(tmpl_dir, branch=branch)
    tmpl_origin, tmpl_nas = _SHARED_GIT_TEMPLATE
    origin = tmp_path / "origin.git"
    nas_repo = tmp_path / "nas_repo"
    shutil.copytree(tmpl_origin, origin)
    shutil.copytree(tmpl_nas, nas_repo)
    git_cfg = nas_repo / ".git" / "config"
    git_cfg.write_text(
        git_cfg.read_text(encoding="utf-8").replace(str(tmpl_origin), str(origin)),
        encoding="utf-8",
    )
    return origin, nas_repo


def _ensure_shared_fake_bin() -> Path:
    """Create shared stub executables once per process to avoid repeated macOS first-exec scans."""
    global _SHARED_FAKE_BIN
    if _SHARED_FAKE_BIN is not None:
        return _SHARED_FAKE_BIN

    shared_dir = _get_shared_root() / "shared_fake_bin"
    shared_dir.mkdir(parents=True, exist_ok=True)

    docker_stub = """#!/usr/bin/env bash
set -e
FAKE_RESTORE_RC="0"
FAKE_ACTIVE_CRAWL="0"
FAKE_MANUAL_ACTION="0"
FAKE_ACTIVE_SOCIAL="0"
FAKE_CALL_LOG=""
if [[ -n "${NAS_FAKE_BIN_ENV:-}" && -f "$NAS_FAKE_BIN_ENV" ]]; then
  # shellcheck disable=SC1090
  source "$NAS_FAKE_BIN_ENV"
fi
if [[ -n "$FAKE_CALL_LOG" ]]; then
  printf "%s\\n" "$*" >> "$FAKE_CALL_LOG"
fi
cmd="$1"
shift || true
case "$cmd" in
  exec)
    while [[ "$1" == -* ]]; do if [[ "$1" == "-e" ]]; then shift; fi; shift; done
    container="$1"; shift
    sub="$1"; shift || true
    case "$sub" in
      pg_isready) exit 0 ;;
      pg_dump) printf 'PGDMP_FAKE_ARCHIVE_%s\\n' "$$" ;;
      pg_restore)
        if [[ "${1:-}" == "-l" ]]; then
          cat >/dev/null
          exit "$FAKE_RESTORE_RC"
        fi
        cat >/dev/null
        exit "${RESTORE_RC:-0}"
        ;;
      psql)
        query="${!#}"
        if [[ "$query" == *"alembic_version"* ]]; then
          echo "${REVISION:-0012_crawl_perf_indexes}"
        elif [[ "$query" == *"social_capture_runs"* ]]; then
          if [[ -n "${GUARD_QUERY:-}" ]]; then printf '%s' "$query" > "$GUARD_QUERY"; fi
          count_file="${GUARD_COUNT_FILE:-.guard_calls}"
          calls=0
          if [[ -f "$count_file" ]]; then calls="$(cat "$count_file")"; fi
          calls=$((calls + 1))
          printf '%s' "$calls" > "$count_file"
          if [[ -e .became_busy ]] || [[ -n "${BUSY_ON_CALL:-}" && "$calls" -ge "${BUSY_ON_CALL}" ]]; then
            echo "0|0|1|0|0|0"
          else
            echo "${DB_COUNTS-${FAKE_ACTIVE_CRAWL}|${FAKE_MANUAL_ACTION}|0|0|${FAKE_ACTIVE_SOCIAL}|0}"
          fi
          exit "${CHECK_RC:-0}"
        elif [[ "$query" == *"ALTER DATABASE"* ]]; then
          exit "${SWAP_RC:-0}"
        else
          echo "OK"
        fi
        exit 0
        ;;
      wget)
        echo "ok"
        exit 0
        ;;
      caddy) exit 0 ;;
      sh)
        if [[ -n "${RUNTIME_WRITE_RC:-}" ]]; then exit "$RUNTIME_WRITE_RC"; fi
        exit 0
        ;;
      python)
        exit "${CRAWLER_PROFILE_WRITE_RC:-0}"
        ;;
    esac
    ;;
  inspect)
    fmt=""
    if [[ "$1" == "-f" ]]; then fmt="$2"; shift 2; fi
    if [[ "$fmt" == *"State.Running"* ]]; then
      echo "true"
    elif [[ "$fmt" == *"ExitCode"* ]]; then
      echo "exited:0"
    elif [[ "$fmt" == *"State.Health"* ]]; then
      echo "healthy"
    else
      echo "running"
    fi
    exit 0
    ;;
  compose)
    prev=""
    project_dir=""
    for arg in "$@"; do
      if [[ "$prev" == "--project-directory" ]]; then project_dir="$arg"; fi
      prev="$arg"
      if [[ "$arg" == "build" ]]; then
        [[ -n "$project_dir" && "$project_dir" != "$PWD" && -f "$project_dir/app.txt" ]]
        [[ ! -e "$project_dir/.env" && ! -e "$project_dir/deploy/nas/auth.caddy" ]]
        if [[ "${LATE_JOB:-}" == yes ]]; then touch .became_busy; fi
        if [[ "${DIRTY_BUILD:-}" == yes ]]; then echo local-change > app.txt; fi
        if [[ -n "${BUILD_RC:-}" ]]; then exit "$BUILD_RC"; fi
        if [[ -n "${BUILD_EVIDENCE:-}" ]]; then
          printf '%s|%s|%s' "$(cat app.txt)" "$(cat "$project_dir/app.txt")" "$project_dir" > "$BUILD_EVIDENCE"
        fi
      fi
      if [[ "$arg" == "config" ]]; then
        python3 - <<'STUB'
import json
from pathlib import Path
env = dict(line.split("=", 1) for line in Path(".env").read_text().splitlines() if "=" in line)
print(json.dumps(dict(services={
    "postgres-db": dict(environment=env),
    "meilisearch": dict(environment=dict(MEILI_MASTER_KEY=env.get("MEILISEARCH_MASTER_KEY"))),
    "backend-api": dict(environment=env),
})))
STUB
        exit 0
      fi
      if [[ "$arg" == "ps" ]]; then
        echo "fake-container-id"
        exit 0
      fi
    done
    exit 0
    ;;
esac
exit 0
"""
    _write_executable(shared_dir / "docker", docker_stub)

    curl_stub = """#!/usr/bin/env bash
set -e
FAKE_PREFECT_RUNS='[]'
if [[ -n "${NAS_FAKE_BIN_ENV:-}" && -f "$NAS_FAKE_BIN_ENV" ]]; then
  # shellcheck disable=SC1090
  source "$NAS_FAKE_BIN_ENV"
fi
args="$*"
url=""
for a in "$@"; do
  case "$a" in http://*|https://*) url="$a" ;; esac
done
if [[ "$args" == *"-D -"* && "$url" == *":8080/"* ]]; then
  printf 'HTTP/1.1 401 Unauthorized\\r\\n'
  printf 'Www-Authenticate: Basic realm="restricted"\\r\\n'
  printf 'X-Content-Type-Options: nosniff\\r\\n'
  if [[ -n "${GATEWAY_LEAK_SERVER:-}" ]]; then
    printf 'Server: Caddy\\r\\n'
  fi
  printf '\\r\\n'
  exit 0
fi
if [[ "$args" == *"%{http_code}"* ]]; then
  if [[ "$url" == *":8080/"* || "$url" == *":8080/api/"* || "$url" == *":8080/_gateway/"* ]]; then
    if [[ "$args" == *"-K -"* ]]; then
      cat >/dev/null
      if [[ "$url" == *"/docs"* || "$url" == *"/openapi.json"* ]]; then
        printf '404'
      else
        printf '200'
      fi
    else
      printf '401'
    fi
    exit 0
  fi
  printf '200'
  exit 0
fi
if [[ "$url" == *":7700/health"* ]]; then
  printf '{"status":"available"}'
elif [[ "$url" == *":4200/api/health"* ]]; then
  printf 'true'
elif [[ "$url" == *":4200/api/work_pools/filter"* ]]; then
  printf '[{"name":"default","status":"READY"},{"name":"crawler","status":"READY"}]'
elif [[ "$url" == *":4200/api/deployments/filter"* ]]; then
  if [[ -n "${PREFECT_DEPLOYMENTS_PAYLOAD:-}" ]]; then
    printf '%s' "$PREFECT_DEPLOYMENTS_PAYLOAD"
  else
    printf '[{"name":"crawl-dispatch"},{"name":"scheduled-automation-dispatch"},{"name":"nas-control","schedules":[{"active":true}]},{"name":"job-enrichment"},{"name":"canonical-employer-enrichment"},{"name":"poll-batch-enrichment-runs","schedules":[{"active":true}]},{"name":"linkedin-jobs-crawl"},{"name":"linkedin-posts-triage"},{"name":"linkedin-social-capture"}]'
  fi
elif [[ "$url" == *":4200/api/flow_runs/filter"* ]]; then
  if [[ -n "${PREFECT_RC:-}" ]]; then exit "$PREFECT_RC"; fi
  if [[ -n "${PREFECT_PAYLOAD:-}" ]]; then printf '%s' "$PREFECT_PAYLOAD"; else printf '%s' "$FAKE_PREFECT_RUNS"; fi
elif [[ "$url" == *":8000/api/ai/overview"* ]]; then
  if [[ -n "${AI_OVERVIEW_PAYLOAD:-}" ]]; then
    printf '%s' "$AI_OVERVIEW_PAYLOAD"
  else
    printf '{"total_jobs":10,"enriched_jobs":8,"eligible_enriched_jobs":8,"ai_eligible_jobs":10,"ineligible_jobs":0,"pending_jobs":2,"manual_pending_jobs":0,"needs_job_description":0,"running_runs":0,"active_runs":0,"failed_jobs":1,"failed_items":1,"last_completed_run":null}'
  fi
elif [[ "$url" == *":8000/health"* ]]; then
  if [[ -n "${HEALTH_PAYLOAD:-}" ]]; then
    printf '%s' "$HEALTH_PAYLOAD"
  else
    printf '{"status":"healthy","service":"backend-api"}'
  fi
else
  printf '{}'
fi
"""
    _write_executable(shared_dir / "curl", curl_stub)

    ss_stub = """#!/usr/bin/env bash
FAKE_BIND_HOST="127.0.0.1"
if [[ -n "${NAS_FAKE_BIN_ENV:-}" && -f "$NAS_FAKE_BIN_ENV" ]]; then
  # shellcheck disable=SC1090
  source "$NAS_FAKE_BIN_ENV"
fi
cat <<EOF
State  Recv-Q Send-Q Local Address:Port Peer Address:Port
LISTEN 0      4096   127.0.0.1:5433     0.0.0.0:*
LISTEN 0      4096   127.0.0.1:7700     0.0.0.0:*
LISTEN 0      4096   127.0.0.1:4200     0.0.0.0:*
LISTEN 0      4096   127.0.0.1:8000     0.0.0.0:*
LISTEN 0      4096   ${FAKE_BIND_HOST}:8080     0.0.0.0:*
EOF
"""
    _write_executable(shared_dir / "ss", ss_stub)
    os.symlink(sys.executable, shared_dir / "python3")

    _SHARED_FAKE_BIN = shared_dir
    return shared_dir


def _make_fake_bin(
    tmp_path: Path,
    *,
    restore_ok: bool = True,
    active_crawl: int = 0,
    manual_action: int = 0,
    active_prefect: bool = False,
    active_social: int = 0,
    bad_port: bool = False,
    call_log: Path | None = None,
) -> Path:
    """Create per-test stub config directory backed by shared docker/curl/ss executables."""
    _ensure_shared_fake_bin()
    bin_dir = tmp_path / "fake_bin"
    bin_dir.mkdir(parents=True, exist_ok=True)

    prefect_runs = '[{"id":"run-1","name":"crawl-test","state_type":"RUNNING"}]' if active_prefect else "[]"
    cfg_lines = [
        f"FAKE_RESTORE_RC={'0' if restore_ok else '1'}",
        f"FAKE_ACTIVE_CRAWL={active_crawl}",
        f"FAKE_MANUAL_ACTION={manual_action}",
        f"FAKE_ACTIVE_SOCIAL={active_social}",
        f"FAKE_PREFECT_RUNS={shlex.quote(prefect_runs)}",
        f"FAKE_BIND_HOST={'0.0.0.0' if bad_port else '127.0.0.1'}",
        f"FAKE_CALL_LOG={shlex.quote(str(call_log)) if call_log is not None else ''}",
    ]
    (bin_dir / ".fake_env").write_text("\n".join(cfg_lines) + "\n", encoding="utf-8")
    return bin_dir


def _env_with_bin(bin_dir: Path) -> dict[str, str]:
    shared_dir = _ensure_shared_fake_bin()
    env = os.environ.copy()
    env["PATH"] = f"{bin_dir}:{shared_dir}:{env.get('PATH', '')}"
    env["NAS_FAKE_BIN_ENV"] = str(bin_dir / ".fake_env")
    return env


def test_scripts_exist_executable_and_valid_bash_syntax() -> None:
    for name in ALL_SHELL_FILES:
        script = NAS_DIR / name
        assert script.is_file(), f"Missing {script}"
        if name in EXECUTABLE_SCRIPTS:
            assert script.stat().st_mode & stat.S_IXUSR, f"{script} must be executable"
        res = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True)
        assert res.returncode == 0, f"bash -n failed for {name}: {res.stderr}"


def test_public_repo_contains_no_tailscale_ips_domains_or_secrets() -> None:
    """Structural PII/secret scan across all NAS deploy files, workflow, and this test file."""
    detectors = [
        ("tailscale_cgnat_ip", re.compile(r"\b100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b")),
        ("tailscale_ts_net_host", re.compile(r"\b[a-z0-9-]+\.tail[a-z0-9]+\.ts\.net\b", re.IGNORECASE)),
        ("bcrypt_hash", re.compile(r"\$2[aby]\$\d{2}\$[A-Za-z0-9./]{20,}")),
        ("tailscale_key", re.compile(r"\btskey-[A-Za-z0-9-]+\b")),
        ("private_key_block", re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----")),
    ]
    files_to_scan = [
        *(NAS_DIR / name for name in ALL_SHELL_FILES),
        NAS_DIR / "README.md",
        NAS_DIR / "Caddyfile",
        NAS_DIR / "auth.caddy.example",
        NAS_DIR / ".env.nas.example",
        REPO_ROOT / "docker-compose.nas.yml",
        WORKFLOW_PATH,
        Path(__file__).resolve(),
    ]
    for path in files_to_scan:
        text = path.read_text(encoding="utf-8")
        for label, pattern in detectors:
            assert not pattern.search(text), f"Detector '{label}' matched in {path}"


def test_github_actions_manual_deploy_workflow_structure() -> None:
    data = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    triggers = data.get("on", data.get(True))
    assert list(triggers.keys()) == ["workflow_dispatch"], "Must be manual workflow_dispatch only"
    inputs = triggers["workflow_dispatch"]["inputs"]
    for key in ("branch", "force", "skip_backup", "no_build", "redeploy", "dry_run"):
        assert key in inputs
    assert data["permissions"] == {"contents": "read"}
    assert data["concurrency"]["group"] == "deploy-nas"
    assert data["concurrency"]["cancel-in-progress"] is False
    steps = data["jobs"]["deploy"]["steps"]
    ts_steps = [s for s in steps if str(s.get("uses", "")).startswith("tailscale/github-action@")]
    assert len(ts_steps) == 1
    assert ts_steps[0]["uses"] == "tailscale/github-action@v4"
    assert ts_steps[0]["with"]["tags"] == "tag:ci"


def test_ci_workflow_validates_infra_and_caddyfile_strips_server_before_auth() -> None:
    ci = yaml.safe_load((REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"))
    infra_steps = ci["jobs"]["infra"]["steps"]
    infra_runs = "\n".join(str(step.get("run", "")) for step in infra_steps)
    assert "bash -n" in infra_runs
    assert "docker-compose.nas.yml" in infra_runs
    assert "docker-compose.dev.yml" in infra_runs
    assert "caddy validate --config /etc/caddy/Caddyfile" in infra_runs

    caddyfile = (NAS_DIR / "Caddyfile").read_text(encoding="utf-8")
    assert "route {" in caddyfile
    assert caddyfile.index("-Server") < caddyfile.index("import /etc/caddy/auth.caddy")
    assert "handle_errors {" in caddyfile
    err_block = caddyfile.split("handle_errors {", 1)[1]
    assert "-Server" in err_block
    assert "defer" in err_block
    assert "WWW-Authenticate" in err_block


def test_backup_rolling_retention_same_second_safety_and_corrupt_archive(tmp_path: Path) -> None:
    bin_dir = _make_fake_bin(tmp_path, restore_ok=True)
    backup_root = tmp_path / "backups"
    env = _env_with_bin(bin_dir)

    # Rapid back-to-back backups within the same second must never prune the just-created file
    for idx in range(5):
        res = subprocess.run(
            [
                "bash",
                str(NAS_DIR / "backup.sh"),
                "--bucket",
                "daily",
                "--keep",
                "3",
                "--backup-root",
                str(backup_root),
            ],
            env=env,
            capture_output=True,
            text=True,
        )
        assert res.returncode == 0, f"backup #{idx} failed: {res.stderr}\n{res.stdout}"
        backup_line = [ln for ln in res.stdout.splitlines() if ln.startswith("BACKUP_FILE=")]
        assert backup_line, f"Missing BACKUP_FILE line in {res.stdout}"
        created = Path(backup_line[-1].split("=", 1)[1])
        assert created.is_file(), f"Newly created backup {created} was unexpectedly pruned!"
        assert stat.S_IMODE(created.stat().st_mode) == 0o600

    daily_dir = backup_root / "daily"
    dumps = sorted(daily_dir.glob("jobsdb-daily-*.dump"))
    assert len(dumps) == 3, f"Expected 3 dumps, got {dumps}"

    # Leading-zero keep value (octal trap) must be rejected cleanly
    res_octal = subprocess.run(
        ["bash", str(NAS_DIR / "backup.sh"), "--keep", "08", "--backup-root", str(backup_root)],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res_octal.returncode == 2

    # Corrupt archive check must fail WITHOUT deleting existing 3 dumps or leaving .tmp files
    bad_bin = _make_fake_bin(tmp_path / "bad", restore_ok=False)
    res_bad = subprocess.run(
        [
            "bash",
            str(NAS_DIR / "backup.sh"),
            "--bucket",
            "daily",
            "--keep",
            "3",
            "--backup-root",
            str(backup_root),
        ],
        env=_env_with_bin(bad_bin),
        capture_output=True,
        text=True,
    )
    assert res_bad.returncode != 0
    assert sorted(daily_dir.glob("jobsdb-daily-*.dump")) == dumps
    assert list(daily_dir.glob(".*.tmp*")) == []


def test_backup_preserves_referenced_dumps_until_they_are_replaced(tmp_path):
    root = tmp_path / "safety backups"
    bucket = root / "pre-deploy"
    bucket.mkdir(parents=True)
    verified, pending, restoring, stale = (
        bucket / f"jobsdb-pre-deploy-{label}.dump"
        for label in ("verified", "pending", "restore input", "expired")
    )
    for path in (verified, pending, restoring, stale):
        path.write_bytes(b"recoverable")
    state, in_progress = root / ".deploy-state", root / ".deploy-pending"
    state.write_text(f"PRE_DEPLOY_DUMP={verified}\n")
    in_progress.write_text(f"PRE_DEPLOY_DUMP={pending}\n")
    command = ["bash", str(NAS_DIR / "backup.sh"), "--bucket", "pre-deploy",
               "--keep", "1", "--backup-root", str(root)]
    env = _env_with_bin(_make_fake_bin(tmp_path))
    for _ in range(2):
        result = subprocess.run(
            command, env={**env, "NAS_PRESERVE_DUMP": str(restoring)},
            capture_output=True, text=True, check=True,
        )
        new = Path(result.stdout.split("BACKUP_FILE=")[1].strip())
        assert set(bucket.glob("*.dump")) == {verified, pending, restoring, new}
        assert all(path.read_bytes() == b"recoverable" for path in (verified, pending, restoring))
    state.write_text(f"PRE_DEPLOY_DUMP={pending}\n")
    in_progress.unlink()
    result = subprocess.run(command, env=env, capture_output=True, text=True, check=True)
    latest = Path(result.stdout.split("BACKUP_FILE=")[1].strip())
    assert set(bucket.glob("*.dump")) == {pending, latest}


def test_backup_lock_wait_timeout_and_deploy_rollback_health_wait_validation(tmp_path: Path) -> None:
    _, repo = _init_git_pair(tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    backup_root = tmp_path / "backups"
    env = _env_with_bin(fake)

    res_backup = subprocess.run(
        ["bash", str(NAS_DIR / "backup.sh"), "--bucket", "daily", "--backup-root", str(backup_root)],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_backup.returncode == 0, res_backup.stderr
    assert "pg_dump --lock-wait-timeout=30000 " in log.read_text()

    res_bad_lock_wait = subprocess.run(
        ["bash", str(NAS_DIR / "backup.sh"), "--bucket", "daily", "--backup-root", str(backup_root)],
        env={**env, "NAS_PG_DUMP_LOCK_WAIT_MS": "0"},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_bad_lock_wait.returncode == 2
    assert "NAS_PG_DUMP_LOCK_WAIT_MS" in res_bad_lock_wait.stderr

    for script in ("deploy", "rollback"):
        bad = _run_nas(repo, fake, script=script, NAS_DEPLOY_HEALTH_WAIT_SECONDS="abc")
        assert bad.returncode == 2
        assert "NAS_DEPLOY_HEALTH_WAIT_SECONDS" in bad.stderr


def test_smoke_passes_on_healthy_stack_and_fails_on_non_loopback_port(tmp_path: Path) -> None:
    _, nas_repo = _init_git_pair(tmp_path)
    ok_bin = _make_fake_bin(tmp_path / "ok", bad_port=False)
    env_ok = _env_with_bin(ok_bin)
    env_ok["SMOKE_BASIC_AUTH"] = "family:dummy-pass"
    res_ok = subprocess.run(
        ["bash", str(nas_repo / "deploy" / "nas" / "smoke.sh"), "--repo-dir", str(nas_repo)],
        env=env_ok,
        capture_output=True,
        text=True,
    )
    assert res_ok.returncode == 0, f"smoke failed:\n{res_ok.stdout}\n{res_ok.stderr}"
    assert "0 failed" in res_ok.stdout
    assert "blocked GET /docs -> HTTP 404" in res_ok.stdout

    bad_bin = _make_fake_bin(tmp_path / "bad_port", bad_port=True)
    res_bad = subprocess.run(
        ["bash", str(nas_repo / "deploy" / "nas" / "smoke.sh"), "--repo-dir", str(nas_repo)],
        env=_env_with_bin(bad_bin),
        capture_output=True,
        text=True,
    )
    assert res_bad.returncode != 0
    assert "non-loopback" in res_bad.stderr


def test_deploy_guards_relative_paths_dry_run_and_full_success(tmp_path: Path) -> None:
    origin, nas_repo = _init_git_pair(tmp_path)
    caller_cwd = tmp_path / "caller_home"
    caller_cwd.mkdir()

    dev_clone = tmp_path / "dev_clone"
    subprocess.run(["git", "clone", str(origin), str(dev_clone)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(dev_clone), "config", "user.email", "dev@example.com"], check=True)
    subprocess.run(["git", "-C", str(dev_clone), "config", "user.name", "Dev"], check=True)
    (dev_clone / "app.txt").write_text("v2\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(dev_clone), "add", "app.txt"], check=True)
    subprocess.run(["git", "-C", str(dev_clone), "commit", "-m", "bump to v2"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(dev_clone), "push", "origin", "feat/platform-upgrade-2026"], check=True, capture_output=True)

    # 1. Dirty tracked file must abort
    (nas_repo / "app.txt").write_text("dirty\n", encoding="utf-8")
    idle_bin = _make_fake_bin(tmp_path / "idle")
    res_dirty = subprocess.run(
        ["bash", str(nas_repo / "deploy" / "nas" / "deploy.sh"), "--backup-root", "rel_backups"],
        cwd=caller_cwd,
        env=_env_with_bin(idle_bin),
        capture_output=True,
        text=True,
    )
    assert res_dirty.returncode == 1
    assert "uncommitted tracked changes" in res_dirty.stderr
    subprocess.run(["git", "-C", str(nas_repo), "checkout", "--", "app.txt"], check=True)

    # 2. Active crawl task must abort with exit 2 unless --force
    busy_bin = _make_fake_bin(tmp_path / "busy", active_crawl=2)
    res_busy = subprocess.run(
        ["bash", str(nas_repo / "deploy" / "nas" / "deploy.sh"), "--backup-root", "rel_backups"],
        cwd=caller_cwd,
        env=_env_with_bin(busy_bin),
        capture_output=True,
        text=True,
    )
    assert res_busy.returncode == 2
    assert "crawl_jobs=2" in res_busy.stderr
    head = subprocess.check_output(["git", "-C", str(nas_repo), "rev-parse", "HEAD"], text=True).strip()
    assert f"NAS checkout: {head} (feat/platform-upgrade-2026)" in res_busy.stdout
    assert "Last smoke-verified commit: unrecorded" in res_busy.stdout
    assert "Requested branch: origin/feat/platform-upgrade-2026" in res_busy.stdout
    assert "Fetching origin" not in res_busy.stdout

    # 3. Active Prefect flow must also abort with exit 2
    prefect_busy_bin = _make_fake_bin(tmp_path / "pbusy", active_prefect=True)
    res_pbusy = subprocess.run(
        ["bash", str(nas_repo / "deploy" / "nas" / "deploy.sh"), "--backup-root", "rel_backups"],
        cwd=caller_cwd,
        env=_env_with_bin(prefect_busy_bin),
        capture_output=True,
        text=True,
    )
    assert res_pbusy.returncode == 2
    assert "Prefect active flow runs: 1" in res_pbusy.stderr

    # 4. manual_action_required alone is non-blocking; --dry-run does not pull or backup
    manual_bin = _make_fake_bin(tmp_path / "manual", manual_action=3)
    res_dry = subprocess.run(
        [
            "bash",
            str(nas_repo / "deploy" / "nas" / "deploy.sh"),
            "--dry-run",
            "--backup-root",
            "rel_backups",
        ],
        cwd=caller_cwd,
        env=_env_with_bin(manual_bin),
        capture_output=True,
        text=True,
    )
    assert res_dry.returncode == 0, res_dry.stderr
    assert "manual_action_required (non-blocking)" in res_dry.stderr
    assert (nas_repo / "app.txt").read_text(encoding="utf-8") == "v1\n"
    assert not (caller_cwd / "rel_backups" / "pre-deploy").exists()

    # 5. Full deploy with relative --backup-root resolves cleanly to caller_cwd/rel_backups
    res_deploy = subprocess.run(
        ["bash", str(nas_repo / "deploy" / "nas" / "deploy.sh"), "--backup-root", "rel_backups"],
        cwd=caller_cwd,
        env=_env_with_bin(idle_bin),
        capture_output=True,
        text=True,
    )
    assert res_deploy.returncode == 0, f"deploy failed:\n{res_deploy.stdout}\n{res_deploy.stderr}"
    assert "[deploy] SUCCESS" in res_deploy.stdout
    assert (nas_repo / "app.txt").read_text(encoding="utf-8") == "v2\n"
    assert (caller_cwd / "rel_backups" / ".deploy-state").is_file()
    assert not (nas_repo / "rel_backups").exists(), "Relative --backup-root leaked into REPO_DIR!"
    assert len(list((caller_cwd / "rel_backups" / "pre-deploy").glob("jobsdb-pre-deploy-*.dump"))) == 1


def test_rollback_oldest_of_three_pre_deploy_dumps_and_relative_paths(tmp_path: Path) -> None:
    origin, nas_repo = _init_git_pair(tmp_path)
    caller_cwd = tmp_path / "caller_home"
    caller_cwd.mkdir()
    backup_root = caller_cwd / "rel_backups"
    call_log = tmp_path / "docker_calls.log"
    idle_bin = _make_fake_bin(tmp_path / "idle", call_log=call_log)

    dev_clone = tmp_path / "dev_clone"
    subprocess.run(["git", "clone", str(origin), str(dev_clone)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(dev_clone), "config", "user.email", "dev@example.com"], check=True)
    subprocess.run(["git", "-C", str(dev_clone), "config", "user.name", "Dev"], check=True)
    (dev_clone / "app.txt").write_text("v2\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(dev_clone), "add", "app.txt"], check=True)
    subprocess.run(["git", "-C", str(dev_clone), "commit", "-m", "v2"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(dev_clone), "push", "origin", "feat/platform-upgrade-2026"], check=True, capture_output=True)

    # Seed 2 older pre-deploy dumps so after deploy there are 3 (steady state)
    pre_dir = backup_root / "pre-deploy"
    pre_dir.mkdir(parents=True)
    oldest_dump = pre_dir / "jobsdb-pre-deploy-20260101-000001Z.dump"
    middle_dump = pre_dir / "jobsdb-pre-deploy-20260101-000002Z.dump"
    oldest_dump.write_text("OLDEST_VALID_DUMP\n", encoding="utf-8")
    middle_dump.write_text("MIDDLE_VALID_DUMP\n", encoding="utf-8")
    os.utime(oldest_dump, (1700000001, 1700000001))
    os.utime(middle_dump, (1700000002, 1700000002))

    res_deploy = subprocess.run(
        ["bash", str(nas_repo / "deploy" / "nas" / "deploy.sh"), "--backup-root", "rel_backups"],
        cwd=caller_cwd,
        env=_env_with_bin(idle_bin),
        capture_output=True,
        text=True,
    )
    assert res_deploy.returncode == 0, res_deploy.stderr
    assert len(list(pre_dir.glob("jobsdb-pre-deploy-*.dump"))) == 3
    assert oldest_dump.is_file()

    rel_oldest = "rel_backups/pre-deploy/jobsdb-pre-deploy-20260101-000001Z.dump"

    # Non-interactive --restore-db without --yes must refuse with exit 2
    res_refuse = subprocess.run(
        [
            "bash",
            str(nas_repo / "deploy" / "nas" / "rollback.sh"),
            "--restore-db",
            rel_oldest,
            "--backup-root",
            "rel_backups",
        ],
        cwd=caller_cwd,
        env=_env_with_bin(idle_bin),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
    )
    assert res_refuse.returncode == 2
    assert "requires explicit --yes" in res_refuse.stderr

    # Rollback with active Prefect task must refuse with exit 2 unless --force
    pbusy_bin = _make_fake_bin(tmp_path / "pbusy", active_prefect=True)
    res_pbusy = subprocess.run(
        [
            "bash",
            str(nas_repo / "deploy" / "nas" / "rollback.sh"),
            "--restore-db",
            rel_oldest,
            "--yes",
            "--backup-root",
            "rel_backups",
        ],
        cwd=caller_cwd,
        env=_env_with_bin(pbusy_bin),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
    )
    assert res_pbusy.returncode == 2
    assert "Prefect active flow runs: 1" in res_pbusy.stderr

    # Rollback restoring the OLDEST of 3 pre-deploy dumps using relative paths must succeed,
    # store safety snapshot in dedicated 'pre-rollback' bucket, and NOT prune oldest_dump!
    call_log.unlink(missing_ok=True)
    res_rb = subprocess.run(
        [
            "bash",
            str(nas_repo / "deploy" / "nas" / "rollback.sh"),
            "--restore-db",
            rel_oldest,
            "--yes",
            "--backup-root",
            "rel_backups",
        ],
        cwd=caller_cwd,
        env=_env_with_bin(idle_bin),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
    )
    assert res_rb.returncode == 0, f"rollback failed:\n{res_rb.stdout}\n{res_rb.stderr}"
    assert "[rollback] SUCCESS" in res_rb.stdout
    assert (nas_repo / "app.txt").read_text(encoding="utf-8") == "v1\n"
    assert oldest_dump.is_file(), "Safety backup must never prune the target pre-deploy dump!"
    assert len(list((backup_root / "pre-rollback").glob("jobsdb-pre-rollback-*.dump"))) == 1
    docker_calls = call_log.read_text(encoding="utf-8")
    assert "DROP DATABASE" not in docker_calls
    assert "stop backend-api prefect-worker-default prefect-worker-crawler" in docker_calls
    steps = [
        "createdb -U admin -T template0 jobsdb_restore_",
        "pg_restore --exit-on-error",
        "stop backend-api",
        "ALTER DATABASE jobsdb RENAME TO jobsdb_before_rollback_",
        "RENAME TO jobsdb;",
        "--exit-code-from db-migrate",
        "python -m scripts.reindex_meilisearch --reset",
        "--force-recreate backend-api",
    ]
    offsets = [docker_calls.index(step) for step in steps]
    assert offsets == sorted(offsets)


def _run_nas(
    repo: Path,
    bin_dir: Path,
    *args: str,
    script: str = "deploy",
    **env: str,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(repo / "deploy/nas" / f"{script}.sh"), "--backup-root", str(repo.parent / "backups"), *args],
        cwd=repo,
        env={**_env_with_bin(bin_dir), **env},
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=30,
    )


def _new_remote_version(origin: Path, tmp_path: Path, path: str = "app.txt") -> None:
    dev = tmp_path / "dev"
    subprocess.run(["git", "clone", str(origin), str(dev)], check=True, capture_output=True)
    (dev / path).parent.mkdir(parents=True, exist_ok=True)
    (dev / path).write_text("v2\n")
    for args in (
        ["add", path],
        ["-c", "user.email=dev@example.com", "-c", "user.name=dev", "commit", "-m", "bump"],
        ["push", "origin", "HEAD"],
    ):
        subprocess.run(["git", "-C", str(dev), *args], check=True, capture_output=True)


def test_guard_blocks_unknown_state_and_active_social_captures(tmp_path: Path) -> None:
    _, repo = _init_git_pair(tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    for overrides in (
        {"PREFECT_RC": "22"},
        {"PREFECT_PAYLOAD": "not JSON"},
        {"PREFECT_PAYLOAD": '{"detail":"invalid filter"}'},
        {"DB_COUNTS": "0|0|0|0"},
        {"DB_COUNTS": "0|0|0|0|0"},
        {"DB_COUNTS": "0|0|0|0|0|?"},
        {"DB_COUNTS": ""},
        {"CHECK_RC": "1"},
    ):
        result = _run_nas(repo, fake, "--force", **overrides)
        assert result.returncode == 2 and "Unable to verify" in result.stderr, result
    busy = _make_fake_bin(tmp_path, call_log=log, active_social=1)
    result = _run_nas(repo, busy)
    assert result.returncode == 2 and "social_capture_runs=1" in result.stderr
    assert "pg_dump" not in log.read_text()
    assert " up " not in log.read_text()


def test_deploy_preserves_verified_state_after_failure_retry_and_noop(tmp_path: Path) -> None:
    origin, repo = _init_git_pair(tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    backups = tmp_path / "backups"
    state = backups / ".deploy-state"
    pending = backups / ".deploy-pending"
    first = _run_nas(repo, fake)
    assert first.returncode == 0, first.stderr
    old = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    initial = state.read_text()
    assert f"LAST_GOOD_COMMIT={old}" in initial
    assert stat.S_IMODE(state.stat().st_mode) == 0o600
    _new_remote_version(origin, tmp_path)
    log.unlink()
    evidence = tmp_path / "build_inputs"
    late = _run_nas(repo, fake, LATE_JOB="yes", BUILD_EVIDENCE=str(evidence))
    assert late.returncode == 2 and "enrichment_runs=1" in late.stderr
    assert state.read_text() == initial and not pending.exists()
    assert " up " not in log.read_text() and "pg_dump " not in log.read_text()
    assert (repo / "app.txt").read_text() == "v1\n"
    live, staged, source_dir = evidence.read_text().split("|")
    assert (live, staged) == ("v1", "v2")
    assert Path(source_dir).name == repo.name and not Path(source_dir).parent.exists()
    (repo / ".became_busy").unlink()
    marker = backups / ".deploy-image-build"
    assert marker.is_file() and stat.S_IMODE(marker.stat().st_mode) == 0o600
    no_build = _run_nas(repo, fake, "--no-build")
    assert no_build.returncode == 1 and "previous build is unverified" in no_build.stderr
    assert " up " not in log.read_text() and "pg_dump " not in log.read_text()
    bad = _make_fake_bin(tmp_path / "unhealthy", bad_port=True, call_log=log)
    failed = _run_nas(repo, bad)
    assert failed.returncode == 1 and "smoke verification FAILED" in failed.stderr
    recovery = pending.read_text()
    assert f"PREV_COMMIT={old}" in recovery
    assert stat.S_IMODE(pending.stat().st_mode) == 0o600
    assert state.read_text() == initial
    busy = _make_fake_bin(tmp_path / "blocked", active_prefect=True)
    check = _run_nas(repo, busy, "--dry-run")
    checked_out = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    assert check.returncode == 2 and checked_out != old
    assert f"NAS checkout: {checked_out}" in check.stdout
    assert f"Last smoke-verified commit: {old}" in check.stdout
    assert "Unverified deployment: yes, unverified image build: yes" in check.stdout
    assert state.read_text() == initial and pending.exists()
    retry = _run_nas(repo, fake)
    assert retry.returncode == 0 and not pending.exists() and not marker.exists(), retry.stderr
    new = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    assert new != old
    verified = state.read_text()
    assert f"LAST_GOOD_COMMIT={new}" in verified and f"PREV_COMMIT={old}" in verified
    assert log.read_text().count("pg_dump ") == 1
    log.unlink()
    noop = _run_nas(repo, fake)
    assert noop.returncode == 0 and "Skipping backup and restart" in noop.stdout
    assert "pg_dump" not in log.read_text() and " up " not in log.read_text()
    assert state.read_text() == verified


def test_nas_preflight_rejects_placeholders_without_echoing_values(tmp_path: Path) -> None:
    _, repo = _init_git_pair(tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    env = repo / ".env"
    good_env = env.read_text()
    for key, default in (
        ("POSTGRES_PASSWORD", "dev_password"),
        ("MEILISEARCH_MASTER_KEY", "dev_meili_master_key_change_me"),
        ("APP_SECRET_KEY", "  "),
        ("APP_SECRET_KEY", "<replace-with-private-value>"),
    ):
        env.write_text(good_env + f"{key}={default}\n")
        result = _run_nas(repo, fake)
        assert result.returncode == 1 and key in result.stderr
        assert "synthetic-" not in result.stderr + result.stdout
        if default.strip():
            assert default not in result.stderr + result.stdout
    env.write_text(good_env)
    (repo / "deploy/nas/auth.caddy").write_text((NAS_DIR / "auth.caddy.example").read_text())
    result = _run_nas(repo, fake)
    assert result.returncode == 1 and "bcrypt" in result.stderr
    assert "pg_dump" not in log.read_text() and " up " not in log.read_text()


def test_no_build_never_recreates_stateful_services_and_checks_schema(tmp_path: Path) -> None:
    origin, repo = _init_git_pair(tmp_path)
    _new_remote_version(origin, tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    deploy = _run_nas(repo, fake, "--no-build")
    assert deploy.returncode == 0, deploy.stderr
    ahead = _run_nas(repo, fake, "--no-build", script="rollback", REVISION="0099_future")
    assert ahead.returncode == 1 and "ahead" in ahead.stderr
    assert (repo / "app.txt").read_text() == "v2\n"
    rollback = _run_nas(repo, fake, "--no-build", script="rollback")
    assert rollback.returncode == 0, rollback.stderr
    assert (repo / "app.txt").read_text() == "v1\n"
    commands = [line.split(" up ", 1)[1] for line in log.read_text().splitlines() if " up " in line]
    assert len(commands) == 6
    for cmd in commands:
        assert "--no-deps" in cmd and "--force-recreate" in cmd and "--no-build" in cmd
        assert not {"postgres-db", "prefect-server", "meilisearch", "web-gateway"}.intersection(cmd.split())


def test_no_build_refuses_stale_frontend_image(tmp_path: Path) -> None:
    origin, repo = _init_git_pair(tmp_path)
    _new_remote_version(origin, tmp_path, "frontend/src/main.ts")
    fake = _make_fake_bin(tmp_path)
    result = _run_nas(repo, fake, "--no-build")
    assert result.returncode == 1 and "without --no-build" in result.stderr
    assert not (repo / "frontend/src/main.ts").exists()


@pytest.mark.parametrize("failure", ["RESTORE_RC", "REVISION", "SWAP_RC"])
def test_failed_restore_preserves_live_db_and_original_stack(tmp_path: Path, failure: str) -> None:
    origin, repo = _init_git_pair(tmp_path)
    _new_remote_version(origin, tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    assert _run_nas(repo, fake).returncode == 0
    state = tmp_path / "backups/.deploy-state"
    before = state.read_text()
    dump = next((state.parent / "pre-deploy").glob("*.dump"))
    log.unlink()
    result = _run_nas(
        repo, fake, "--restore-db", str(dump), "--yes", script="rollback", **{failure: "88"}
    )
    assert result.returncode != 0
    assert state.read_text() == before
    assert (repo / "app.txt").read_text() == "v2\n"
    calls = log.read_text()
    assert "DROP DATABASE" not in calls and "reindex_meilisearch" not in calls
    assert "dropdb -U admin --if-exists jobsdb_restore_" in calls
    if failure == "SWAP_RC":
        assert calls.index("stop backend-api") < calls.index("start backend-api")
    else:
        assert "stop backend-api" not in calls and "ALTER DATABASE" not in calls


def test_non_root_images_exclude_host_state_and_bound_default_pools() -> None:
    for image in ("backend/Dockerfile.dev", "backend/Dockerfile.worker", "backend/Dockerfile.crawler",
                  "frontend/Dockerfile.dev", "frontend/Dockerfile.prod"):
        stage = (REPO_ROOT / image).read_text().rsplit("\nFROM ", 1)[-1]
        assert re.search(r"(?m)^USER (node|\$\{APP_UID\}:\$\{APP_GID\})$", stage)
    for directory in ("frontend", "backend"):
        ignores = (REPO_ROOT / directory / ".dockerignore").read_text().splitlines()
        for pattern in (".env*", "*auth_state*.json", "*.dump", "*.db", "*.sqlite*"):
            assert pattern in ignores
            assert "**/" + pattern in ignores
    config = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text())
    services = config["services"]
    ceiling = 0
    for name in ("backend-api", "prefect-worker-crawler", "prefect-worker-default"):
        service = services[name]
        env = service["environment"]
        if name == "backend-api":
            limit = env["UVICORN_WORKERS"]
        else:
            assert "--with-healthcheck" in service["command"][-1]
            assert "/health" in service["healthcheck"]["test"][-1]
            limit = service["command"][-1].split("--limit ")[-1]
        processes = int(limit.split(":-")[1].rstrip("}"))
        ceiling += processes * (int(env["DB_POOL_SIZE"]) + int(env["DB_MAX_OVERFLOW"]))
    assert 0 < ceiling <= 70
    assert services["prefect-worker-crawler"]["mem_limit"]


@pytest.mark.integration
def test_compose_overlay_resolves_real_mounts_and_rejects_missing_secrets(tmp_path: Path) -> None:
    # Only the local Compose parser runs here. Keep all host secrets and Docker
    # contexts out of both the working directory and test inputs.
    docker = shutil.which("docker")
    if not docker or subprocess.run([docker, "compose", "version"], capture_output=True).returncode:
        pytest.skip("Docker Compose CLI is unavailable")
    files = ("docker-compose.yml", "docker-compose.nas.yml")
    for filename in files:
        shutil.copy(REPO_ROOT / filename, tmp_path / filename)
    env = {
        "PATH": os.environ["PATH"], "HOME": os.environ.get("HOME", str(tmp_path)),
        "POSTGRES_PASSWORD": "synthetic-local-password",
        "MEILISEARCH_MASTER_KEY": "synthetic-local-search",
        "APP_SECRET_KEY": "synthetic-local-key",
        "LINKEDIN_SOCIAL_BROWSER_CHANNEL": "synthetic",
        "LINKEDIN_SOCIAL_BROWSER_USER_DATA_DIR": "/app/runtime/manual_actions/social",
        "HF_HUB_OFFLINE": "1",
        "NAS_UID": "1432", "NAS_GID": "1499",
        "LOG_LEVEL": "WARNING", "CORS_ORIGINS": "https://app.example.org",
        **{f"FILTER_{kind}_L{level}_MIN_JOBS": str(20 + level)
           for kind in ("SKILL", "JOB") for level in (1, 2, 3)},
    }

    def parse(values):
        return subprocess.run(
            [docker, "compose", "-f", files[0], "-f", files[1], "config", "--format", "json"],
            cwd=tmp_path, env=values, capture_output=True, text=True, timeout=15,
        )

    for key in ("POSTGRES_PASSWORD", "MEILISEARCH_MASTER_KEY", "APP_SECRET_KEY"):
        assert parse({**env, key: ""}).returncode
    result = parse(env)
    assert result.returncode == 0, result.stderr
    # A clean archive uses another absolute directory but must build the
    # exact image names that the live Compose project will start.
    snapshot = tmp_path / "staged source" / tmp_path.name
    snapshot.mkdir(parents=True)
    for filename in files:
        shutil.copy(tmp_path / filename, snapshot / filename)
    # Keep all interpolation inputs outside of the archived build context.
    inputs = tmp_path / "synthetic.env"
    inputs.write_text("\n".join(
        f"{key}={value}" for key, value in env.items() if key not in {"PATH", "HOME"}
    ))
    image_sets = []
    for directory in (tmp_path, snapshot):
        command = [docker, "compose", "--env-file", str(inputs),
                   "--project-directory", str(directory),
                   "-f", str(directory / files[0]), "-f", str(directory / files[1]), "config"]
        environment = {key: env[key] for key in ("PATH", "HOME")}
        names = subprocess.check_output(
            [*command, "--images"], cwd=tmp_path, env=environment, text=True, timeout=15,
        )
        image_sets.append(set(names.split()))
        config = json.loads(subprocess.check_output(
            [*command, "--format", "json"], cwd=tmp_path, env=environment, text=True, timeout=15,
        ))
        assert config["name"] == json.loads(result.stdout)["name"]
        for service in config["services"].values():
            if "build" in service:
                assert Path(service["build"]["context"]).is_relative_to(directory)
    assert image_sets[0] and image_sets[0] == image_sets[1]
    services = json.loads(result.stdout)["services"]
    for name in ("db-migrate", "prefect-deploy", "backend-api", "prefect-worker-default", "prefect-worker-crawler"):
        service = services[name]
        assert service["build"]["args"] == {"APP_UID": "1432", "APP_GID": "1499"}
        mounts = {v["target"]: v for v in service["volumes"]}
        assert "/app" not in mounts
        assert {"/app/app", "/app/scripts", "/app/alembic", "/app/alembic.ini"} <= mounts.keys()
        assert {key for key, value in mounts.items() if not value.get("read_only")} == {
            "/app/runtime", "/cache/huggingface"
        }
        if name != "db-migrate":
            for key in env:
                if key.startswith(("LINKEDIN_SOCIAL_", "FILTER_")):
                    assert service["environment"][key] == env[key]
    assert services["backend-api"]["environment"]["CORS_ORIGINS"] == env["CORS_ORIGINS"]
    assert (
        services["backend-api"]["environment"]["JOBSDB_HEADED_BROWSER_USER_DATA_DIR"]
        == "/app/runtime/manual_actions/jobsdb-browser-profile"
    )
    assert (
        services["prefect-worker-crawler"]["environment"]["JOBSDB_HEADED_BROWSER_USER_DATA_DIR"]
        == "/app/runtime/manual_actions/jobsdb-browser-profile"
    )
    assert services["backend-api"]["environment"]["LOG_LEVEL"] == "WARNING"
    assert services["prefect-worker-default"]["environment"]["LOG_LEVEL"] == "WARNING"
    assert services["prefect-worker-crawler"]["environment"]["LOG_LEVEL"] == "WARNING"
    assert services["prefect-server"]["environment"]["PREFECT_SERVER_ANALYTICS_ENABLED"] == "false"
    assert services["backend-api"]["environment"]["HF_HUB_DISABLE_TELEMETRY"] == "1"
    assert services["backend-api"]["environment"]["HF_HUB_OFFLINE"] == "1"
    assert services["prefect-worker-default"]["environment"]["HF_HUB_DISABLE_TELEMETRY"] == "1"
    assert services["prefect-worker-crawler"]["environment"]["HF_HUB_OFFLINE"] == "1"
    for svc in ("postgres-db", "prefect-server", "backend-api", "prefect-worker-default"):
        assert services[svc]["stop_grace_period"] == "30s"
    assert services["prefect-worker-crawler"]["stop_grace_period"] == "45s"
    assert services["web-gateway"]["build"]["args"]["APP_UID"] == "1432"


@pytest.mark.parametrize("scenario", ["failed_build", "dirty_checkout"])
def test_build_failure_or_concurrent_edit_keeps_live_checkout_and_backup(tmp_path, scenario):
    origin, repo = _init_git_pair(tmp_path)
    _new_remote_version(origin, tmp_path)
    log = tmp_path / "commands"
    fake = _make_fake_bin(tmp_path, call_log=log)
    work = tmp_path / "temp space"
    work.mkdir()
    env = {"BUILD_RC": "17"} if scenario == "failed_build" else {"DIRTY_BUILD": "yes"}
    result = _run_nas(repo, fake, TMPDIR=str(work), **env)
    assert result.returncode != 0
    if scenario == "dirty_checkout":
        assert "checkout changed" in result.stderr
        assert (repo / "app.txt").read_text() == "local-change\n"
    else:
        assert (repo / "app.txt").read_text() == "v1\n"
    assert not (tmp_path / "backups/.deploy-pending").exists()
    assert not list(work.glob("job-scraper-build.*"))
    assert " up " not in log.read_text() and " stop " not in log.read_text()


def test_rollback_aborts_before_checkout_when_new_job_starts_during_build(tmp_path):
    origin, repo = _init_git_pair(tmp_path)
    _new_remote_version(origin, tmp_path)
    log = tmp_path / "commands"
    fake = _make_fake_bin(tmp_path, call_log=log)
    assert _run_nas(repo, fake).returncode == 0
    state = tmp_path / "backups/.deploy-state"
    previous = state.read_text()
    evidence = tmp_path / "build-inputs"
    log.unlink()
    result = _run_nas(repo, fake, script="rollback", LATE_JOB="yes", BUILD_EVIDENCE=str(evidence))
    assert result.returncode == 2
    assert (repo / "app.txt").read_text() == "v2\n" and state.read_text() == previous
    assert evidence.read_text().startswith("v2|v1|")
    assert " up " not in log.read_text() and " stop " not in log.read_text()


@pytest.mark.integration
def test_postgres_task_guard_counts_queues_and_only_live_browser_leases(tmp_path):
    from sqlalchemy import create_engine
    from sqlalchemy.engine import make_url

    url = os.environ.get("JOB_INTELLIGENCE_TEST_DATABASE_URL", "")
    if not url:
        pytest.skip("Requires PostgreSQL")
    if not (make_url(url).database or "").endswith("_test"):
        pytest.fail("Task guard requires an isolated *_test database")
    _, repo = _init_git_pair(tmp_path)
    query = tmp_path / "guard.sql"
    result = _run_nas(
        repo, _make_fake_bin(tmp_path), GUARD_QUERY=str(query), DB_COUNTS="0|0|0|0|0|1",
    )
    assert result.returncode == 2 and "browser_workers=1" in result.stderr
    engine = create_engine(url)
    try:
        with engine.begin() as db:
            for table in ("crawl_jobs", "enrichment_runs", "company_enrichment_runs", "social_capture_runs"):
                db.exec_driver_sql(f"CREATE TEMP TABLE {table} (status text) ON COMMIT DROP")
            db.exec_driver_sql(
                "CREATE TEMP TABLE browser_worker_slot_leases (status text, expires_at timestamp) ON COMMIT DROP"
            )
            guard = query.read_text()
            assert tuple(db.exec_driver_sql(guard).one()) == (0, 0, 0, 0, 0, 0)
            db.exec_driver_sql(
                "INSERT INTO crawl_jobs VALUES ('manual_action_required'), ('queued'), "
                "('dispatching'), ('failed'), ('running'), ('cancelling')"
            )
            db.exec_driver_sql(
                "INSERT INTO enrichment_runs VALUES ('stopping'), ('running'), ('failed'), ('pending'), ('waiting')"
            )
            db.exec_driver_sql(
                "INSERT INTO company_enrichment_runs VALUES ('pending'), ('running'), ('completed')"
            )
            db.exec_driver_sql(
                "INSERT INTO social_capture_runs VALUES ('queued'), ('running'), ('failed')"
            )
            db.exec_driver_sql(
                "INSERT INTO browser_worker_slot_leases VALUES "
                "('queued', 'infinity'), ('active', 'infinity'), ('active', '-infinity')"
            )
            assert tuple(db.exec_driver_sql(guard).one()) == (4, 1, 4, 2, 2, 2)
            db.exec_driver_sql("INSERT INTO crawl_jobs VALUES ('unknown')")
            db.exec_driver_sql("INSERT INTO enrichment_runs VALUES ('stopped'), ('unknown')")
            db.exec_driver_sql("INSERT INTO browser_worker_slot_leases VALUES ('active', NULL)")
            assert tuple(db.exec_driver_sql(guard).one()) == (5, 1, 5, 2, 2, 3)
    finally:
        engine.dispose()


def test_deploy_and_rollback_force_recreate_web_gateway_on_caddyfile_or_redeploy(
    tmp_path: Path,
) -> None:
    origin, repo = _init_git_pair(tmp_path)
    (repo / "deploy/nas/Caddyfile").write_text(":8080 {\n\trespond 200\n}\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "deploy/nas/Caddyfile"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "add caddyfile"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "push", "origin", "feat/platform-upgrade-2026"], check=True, capture_output=True)

    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    assert _run_nas(repo, fake).returncode == 0
    v1_sha = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()

    # --redeploy without commit change must still force-recreate web-gateway (e.g., auth.caddy rotation)
    log.unlink()
    redeploy = _run_nas(repo, fake, "--redeploy")
    assert redeploy.returncode == 0, redeploy.stderr
    assert "--force-recreate web-gateway" in log.read_text()

    # Updating deploy/nas/Caddyfile without frontend/ changes must force-recreate web-gateway on deploy & rollback
    dev = tmp_path / "dev_caddy"
    subprocess.run(["git", "clone", str(origin), str(dev)], check=True, capture_output=True)
    (dev / "deploy/nas/Caddyfile").write_text(":8080 {\n\theader -Server\n}\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(dev), "add", "deploy/nas/Caddyfile"], check=True)
    subprocess.run(
        ["git", "-C", str(dev), "-c", "user.email=dev@example.com", "-c", "user.name=dev", "commit", "-m", "caddy"],
        check=True,
        capture_output=True,
    )
    subprocess.run(["git", "-C", str(dev), "push", "origin", "HEAD"], check=True, capture_output=True)

    log.unlink()
    deploy_caddy = _run_nas(repo, fake)
    assert deploy_caddy.returncode == 0, deploy_caddy.stderr
    assert "--force-recreate web-gateway" in log.read_text()

    log.unlink()
    rb_caddy = _run_nas(repo, fake, "--commit", v1_sha, script="rollback")
    assert rb_caddy.returncode == 0, rb_caddy.stderr
    assert "--force-recreate web-gateway" in log.read_text()


def test_rollback_creates_runtime_dir_and_aborts_before_checkout_on_late_task(
    tmp_path: Path,
) -> None:
    origin, repo = _init_git_pair(tmp_path)
    _new_remote_version(origin, tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    assert _run_nas(repo, fake).returncode == 0
    v2_sha = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()

    runtime_dir = repo / "backend" / "runtime"
    if runtime_dir.exists():
        shutil.rmtree(runtime_dir)

    # Late active task on the final guard right before checkout must abort WITHOUT mutating HEAD
    (repo / ".guard_calls").unlink(missing_ok=True)
    late = _run_nas(repo, fake, "--no-build", script="rollback", BUSY_ON_CALL="2")
    assert late.returncode == 2
    assert subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip() == v2_sha
    assert (repo / "app.txt").read_text() == "v2\n"
    assert runtime_dir.is_dir()

    # Deploy --no-build also must never mutate HEAD if active task appears on final pre-merge guard
    shutil.rmtree(tmp_path / "dev")
    _new_remote_version(origin, tmp_path, path="backend/app_only.py")
    (repo / ".guard_calls").unlink(missing_ok=True)
    late_deploy = _run_nas(repo, fake, "--no-build", BUSY_ON_CALL="2")
    assert late_deploy.returncode == 2
    assert subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip() == v2_sha
    assert not (repo / "backend/app_only.py").exists()


def test_smoke_verifies_runtime_write_access_and_health_json_payload(tmp_path: Path) -> None:
    _, repo = _init_git_pair(tmp_path)
    fake = _make_fake_bin(tmp_path)
    smoke_cmd = ["bash", str(repo / "deploy/nas/smoke.sh"), "--repo-dir", str(repo)]
    base_env = _env_with_bin(fake)

    res_ok = subprocess.run(
        smoke_cmd,
        env={**base_env, "SMOKE_BASIC_AUTH": "family:dummy-pass"},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_ok.returncode == 0, f"smoke failed:\n{res_ok.stdout}\n{res_ok.stderr}"
    assert "gateway authenticated GET /api/jobs/search?limit=1 -> HTTP 200" in res_ok.stdout
    assert "gateway authenticated GET /api/ai/overview -> HTTP 200" in res_ok.stdout
    assert "backend GET /api/ai/overview -> HTTP 200" in res_ok.stdout
    assert "backend GET /api/stats/overview -> HTTP 200" in res_ok.stdout
    assert "backend /api/ai/overview JSON payload valid" in res_ok.stdout
    assert "prefect deployments registered (9/9)" in res_ok.stdout
    assert "gateway 401 headers omit Server and enforce Basic challenge + nosniff" in res_ok.stdout
    assert "backend-api has write access to /app/runtime and /cache/huggingface" in res_ok.stdout
    assert "prefect-worker-crawler has write access to JOBSDB_HEADED_BROWSER_USER_DATA_DIR" in res_ok.stdout
    assert "backend /health JSON payload valid" in res_ok.stdout

    res_leaked_server = subprocess.run(
        smoke_cmd,
        env={**base_env, "GATEWAY_LEAK_SERVER": "1"},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_leaked_server.returncode != 0
    assert "gateway 401 headers invalid" in res_leaked_server.stderr

    res_unwritable = subprocess.run(
        smoke_cmd,
        env={**base_env, "RUNTIME_WRITE_RC": "1"},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_unwritable.returncode != 0
    assert "lacks write access to /app/runtime or /cache/huggingface" in res_unwritable.stderr

    res_unwritable_profile = subprocess.run(
        smoke_cmd,
        env={**base_env, "CRAWLER_PROFILE_WRITE_RC": "1"},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_unwritable_profile.returncode != 0
    assert (
        "prefect-worker-crawler lacks write access to JOBSDB_HEADED_BROWSER_USER_DATA_DIR"
        in res_unwritable_profile.stderr
    )

    res_bad_health = subprocess.run(
        smoke_cmd,
        env={**base_env, "HEALTH_PAYLOAD": "<html>502</html>"},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_bad_health.returncode != 0
    assert "backend /health JSON payload invalid" in res_bad_health.stderr

    res_bad_ai = subprocess.run(
        smoke_cmd,
        env={**base_env, "AI_OVERVIEW_PAYLOAD": '{"total_jobs": 1}'},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_bad_ai.returncode != 0
    assert "backend /api/ai/overview JSON payload invalid" in res_bad_ai.stderr

    res_missing_dep = subprocess.run(
        smoke_cmd,
        env={**base_env, "PREFECT_DEPLOYMENTS_PAYLOAD": '[{"name": "crawl-dispatch"}]'},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_missing_dep.returncode != 0
    assert "prefect deployments missing" in res_missing_dep.stderr

    res_bad_rev = subprocess.run(
        smoke_cmd,
        env={**base_env, "REVISION": "0099_missing_head"},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_bad_rev.returncode != 0
    assert "not found in checkout" in res_bad_rev.stderr


def test_deploy_redeploy_reloads_apps_and_dumps_diagnostic_logs_on_failure(
    tmp_path: Path,
) -> None:
    origin, repo = _init_git_pair(tmp_path)
    log = tmp_path / "calls"
    fake = _make_fake_bin(tmp_path, call_log=log)
    assert _run_nas(repo, fake).returncode == 0

    log.unlink()
    redeploy = _run_nas(repo, fake, "--redeploy")
    assert redeploy.returncode == 0, redeploy.stderr
    calls = log.read_text()
    assert "--exit-code-from prefect-deploy prefect-deploy" in calls
    assert "--force-recreate backend-api prefect-worker-default prefect-worker-crawler" in calls
    assert "--force-recreate web-gateway" in calls

    _new_remote_version(origin, tmp_path)
    log.unlink()
    failed = _run_nas(repo, fake, HEALTH_PAYLOAD="<html>502</html>")
    assert failed.returncode != 0
    assert "logs --no-color --tail=25 db-migrate prefect-deploy backend-api" in log.read_text()


def test_python_healthchecks_use_loopback_ip_with_explicit_timeout_and_docs_stay_current() -> None:
    dockerfile_dev = (REPO_ROOT / "backend" / "Dockerfile.dev").read_text(encoding="utf-8")
    assert "http://127.0.0.1:8000/health" in dockerfile_dev
    assert "timeout=" in dockerfile_dev
    assert "http://localhost:" not in dockerfile_dev

    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    for svc_name in ("prefect-server", "backend-api", "prefect-worker-default", "prefect-worker-crawler"):
        test_cmd = " ".join(compose["services"][svc_name]["healthcheck"]["test"])
        assert "127.0.0.1:" in test_cmd, f"{svc_name} healthcheck must bind 127.0.0.1"
        assert "timeout=" in test_cmd, f"{svc_name} healthcheck must set urlopen timeout"
        assert "localhost:" not in test_cmd, f"{svc_name} healthcheck must avoid localhost IPv6 ambiguity"

    readme = (NAS_DIR / "README.md").read_text(encoding="utf-8")
    for token in (
        "33-check",
        "JOBSDB_HEADED_BROWSER_USER_DATA_DIR",
        "/api/ai/overview",
        "/api/deployments/filter",
        "/app/runtime",
        "/cache/huggingface",
        "SMOKE_BASIC_AUTH",
        "HF_HUB_OFFLINE",
        "NAS_DEPLOY_HEALTH_WAIT_SECONDS",
        "`--redeploy`",
        "`redeploy`",
        "deploy/nas/Caddyfile",
    ):
        assert token in readme, f"deploy/nas/README.md missing documented token: {token}"


def test_nas_overlay_routes_browser_profiles_into_writable_runtime(tmp_path: Path) -> None:
    class _ComposeLoader(yaml.SafeLoader):
        pass

    def _passthrough_tag(loader: yaml.SafeLoader, node: yaml.Node) -> object:
        if isinstance(node, yaml.SequenceNode):
            return loader.construct_sequence(node, deep=True)
        if isinstance(node, yaml.MappingNode):
            return loader.construct_mapping(node, deep=True)
        if isinstance(node, yaml.ScalarNode):
            return loader.construct_scalar(node)
        return None

    _ComposeLoader.add_constructor("!override", _passthrough_tag)
    _ComposeLoader.add_constructor("!reset", _passthrough_tag)

    nas_compose = yaml.load(
        (REPO_ROOT / "docker-compose.nas.yml").read_text(encoding="utf-8"),
        Loader=_ComposeLoader,
    )
    expected_expr = "${JOBSDB_HEADED_BROWSER_USER_DATA_DIR:-/app/runtime/manual_actions/jobsdb-browser-profile}"
    for svc_name in ("backend-api", "prefect-worker-crawler"):
        svc_env = nas_compose["services"][svc_name].get("environment", {})
        actual = svc_env.get("JOBSDB_HEADED_BROWSER_USER_DATA_DIR", "")
        assert actual == expected_expr, f"{svc_name} must default browser profile under /app/runtime/"
        assert "/app/runtime/" in actual
        assert ".host_browser_profiles" not in actual

    smoke_text = (NAS_DIR / "smoke.sh").read_text(encoding="utf-8")
    match = re.search(
        r'docker exec "\$crawler_cid" python -c \'\n(.*?)\n\'',
        smoke_text,
        flags=re.DOTALL,
    )
    assert match is not None, "Expected crawler profile writeability probe in deploy/nas/smoke.sh"
    probe_script = match.group(1)

    writable_parent = tmp_path / "writable_runtime"
    writable_parent.mkdir(mode=0o755)
    writable_target = writable_parent / "manual_actions" / "jobsdb-browser-profile"
    res_writable = subprocess.run(
        [sys.executable, "-c", probe_script],
        env={**os.environ, "JOBSDB_HEADED_BROWSER_USER_DATA_DIR": str(writable_target)},
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert res_writable.returncode == 0, res_writable.stderr

    res_blank = subprocess.run(
        [sys.executable, "-c", probe_script],
        env={**os.environ, "JOBSDB_HEADED_BROWSER_USER_DATA_DIR": "   "},
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert res_blank.returncode != 0

    if hasattr(os, "geteuid") and os.geteuid() != 0:
        ro_parent = tmp_path / "readonly_app"
        ro_parent.mkdir(mode=0o755)
        ro_target = ro_parent / ".host_browser_profiles" / "chromium"
        ro_parent.chmod(0o555)
        try:
            res_ro = subprocess.run(
                [sys.executable, "-c", probe_script],
                env={**os.environ, "JOBSDB_HEADED_BROWSER_USER_DATA_DIR": str(ro_target)},
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert res_ro.returncode != 0, "Expected probe to reject missing child under read-only ancestor"
        finally:
            ro_parent.chmod(0o755)


def test_nas_guard_ignores_idle_batch_poller_tick_and_logs_blocking_prefect_runs(
    tmp_path: Path,
) -> None:
    origin, repo = _init_git_pair(tmp_path)
    _new_remote_version(origin, tmp_path)
    fake = _make_fake_bin(tmp_path)

    deployments = json.dumps(
        [
            {"id": "dep-crawl", "name": "crawl-dispatch"},
            {"id": "dep-poll", "name": "poll-batch-enrichment-runs"},
        ]
    )
    poller_running = json.dumps(
        [
            {
                "id": "tick-1",
                "name": "poll-tick",
                "state_type": "RUNNING",
                "deployment_id": "dep-poll",
            }
        ]
    )

    # 1. Idle 300s poller tick with zero active Postgres enrichment runs is non-blocking.
    idle_tick = _run_nas(
        repo,
        fake,
        "--dry-run",
        PREFECT_PAYLOAD=poller_running,
        PREFECT_DEPLOYMENTS_PAYLOAD=deployments,
        DB_COUNTS="0|0|0|0|0|0",
    )
    assert idle_tick.returncode == 0, idle_tick.stderr
    assert "idle poll-batch-enrichment-runs Prefect tick(s) ignored" in idle_tick.stderr

    # 2. Poller tick while Postgres enrichment_runs=1 remains blocking with per-run details.
    busy_tick = _run_nas(
        repo,
        fake,
        "--dry-run",
        PREFECT_PAYLOAD=poller_running,
        PREFECT_DEPLOYMENTS_PAYLOAD=deployments,
        DB_COUNTS="0|0|1|0|0|0",
    )
    assert busy_tick.returncode == 2
    assert "Prefect active flow runs: 1" in busy_tick.stderr
    assert "- Prefect RUNNING: poll-tick (tick-1)" in busy_tick.stderr
    assert "enrichment_runs=1" in busy_tick.stderr

    # 3. CANCELLING poller or non-poller flow always blocks with diagnostic line.
    cancelling_tick = json.dumps(
        [
            {
                "id": "tick-2",
                "name": "poll-cancel",
                "state_type": "CANCELLING",
                "deployment_id": "dep-poll",
            }
        ]
    )
    res_cancel = _run_nas(
        repo,
        fake,
        "--dry-run",
        PREFECT_PAYLOAD=cancelling_tick,
        PREFECT_DEPLOYMENTS_PAYLOAD=deployments,
        DB_COUNTS="0|0|0|0|0|0",
    )
    assert res_cancel.returncode == 2
    assert "Prefect active flow runs: 1" in res_cancel.stderr
    assert "- Prefect CANCELLING: poll-cancel (tick-2)" in res_cancel.stderr

    # 4. Deployment lookup errors fail closed rather than bypassing Prefect runs.
    res_bad_dep = _run_nas(
        repo,
        fake,
        "--dry-run",
        PREFECT_PAYLOAD=poller_running,
        PREFECT_DEPLOYMENTS_PAYLOAD="not-json",
        DB_COUNTS="0|0|0|0|0|0",
    )
    assert res_bad_dep.returncode == 2
    assert "Prefect active flow runs: 1" in res_bad_dep.stderr
    assert "- Prefect RUNNING: poll-tick (tick-1)" in res_bad_dep.stderr


@pytest.mark.integration
def test_nas_measure_waits_survive_script_exit_and_window_boundaries():
    from sqlalchemy import create_engine
    from sqlalchemy.engine import make_url

    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("requires isolated PostgreSQL")
    assert (make_url(database_url).database or "").endswith("_test")
    sql = (NAS_DIR / "measure.sql").read_text()
    stages = sql.split("), transitions AS (", 1)[1].split("), events AS (", 1)[0]
    engine = create_engine(database_url)
    try:
        with engine.begin() as db:
            result = db.exec_driver_sql("""
                WITH bounds AS (
                    SELECT '2026-01-01T00:00:00Z'::timestamptz AS lo,
                           '2026-01-01T01:00:00Z'::timestamptz AS hi
                ), crawl_jobs(id, source_site, status, completed_at) AS (
                    VALUES (1,'jobsdb','manual_action_required','2025-12-31T23:58:00Z'::timestamptz),
                           (2,'ctgoodjobs','completed','2026-01-01T00:50:00Z'::timestamptz),
                           (3,'hkstp','cancelled','2026-01-01T00:10:00Z'::timestamptz)
                ), crawl_job_events(crawl_job_id, sequence_no, event_type, created_at) AS (
                    VALUES (1,1,'crawl.manual_action_required','2025-12-31T23:58:00Z'::timestamptz),
                           (1,2,'crawl.resume_requested','2026-01-01T02:00:00Z'::timestamptz),
                           (2,1,'crawl.manual_action_required','2025-12-31T23:58:00Z'::timestamptz),
                           (2,2,'crawl.resume_requested','2026-01-01T00:04:00Z'::timestamptz),
                           (2,3,'crawl.manual_action_required','2026-01-01T00:30:00Z'::timestamptz),
                           (2,4,'crawl.resume_requested','2026-01-01T00:31:00Z'::timestamptz),
                           (3,1,'crawl.manual_action_required','2026-01-01T00:08:00Z'::timestamptz)
                ), transitions AS (""" + stages + ") SELECT * FROM waits")
            assert {row.source_site: row.waiting_s for row in result} == {
                "jobsdb": 3600, "ctgoodjobs": 300, "hkstp": 120,
            }
    finally:
        engine.dispose()


@pytest.mark.integration
def test_measured_usage_distinguishes_zero_partial_receipts_and_interrupted_workers():
    from decimal import Decimal

    from sqlalchemy import create_engine
    from sqlalchemy.engine import make_url

    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires isolated PostgreSQL")
    assert (make_url(url).database or "").endswith("_test")
    sql = (NAS_DIR / "measure.sql").read_text().split("-- Match finished worker segments", 1)[1]
    jobs = sql[sql.index("WITH counts AS"):sql.index("-- Search requests count")].strip()
    companies = sql[sql.index("WITH usage AS"):sql.index("-- A reservation belongs")].strip()
    engine = create_engine(url)
    try:
        with engine.begin() as db:
            db.exec_driver_sql("""
                CREATE TEMP TABLE enrichment_runs AS SELECT n AS id, 'manual' AS source_type, 'completed' AS status,
                    2 AS total_items,
                    0 AS failed_items, 0 AS excluded_items, ('2026-01-01'::timestamp + n*interval '1 minute') AS created_at
                    FROM generate_series(1,5) n;
                ALTER TABLE enrichment_runs ADD PRIMARY KEY(id);
                CREATE TEMP TABLE enrichment_run_items AS
                    SELECT id AS run_id, 'completed' AS status, n AS job_id FROM enrichment_runs, generate_series(1,2) n;
                CREATE TEMP TABLE company_enrichment_runs AS SELECT *, false AS web_search_enabled,
                    2 AS completed_items FROM enrichment_runs;
                CREATE TEMP TABLE run_measurements AS
                    SELECT workload, id::text AS run_id, jsonb_strip_nulls(jsonb_build_object(
                        'active_us', CASE WHEN id=2 THEN 0 ELSE 1250000 END,
                        'active_calls', CASE WHEN id=1 THEN 2 WHEN id<>3 THEN 1 END,
                        'index_us', CASE WHEN id=1 THEN 512900 END,
                        'provider_calls', 2, 'generated', 1, 'reused', (id <> 4)::int,
                        'initial_requests', CASE WHEN id=1 THEN 1 WHEN id IN (2,5) THEN 2 END,
                        'retries', CASE WHEN id IN (1,5) THEN 1 END,
                        'validation_retries', CASE WHEN id=1 THEN 1 END,
                        'published', CASE WHEN id=4 THEN 1 ELSE 2 END,
                        'input_tokens', 30, 'input_reports', CASE WHEN id=3 THEN 1 ELSE 2 END,
                        'output_reports', 2, 'gateway_cost_reports', CASE WHEN id=3 THEN 1 WHEN id<>5 THEN 2 END,
                        'gateway_cost_nanos', CASE WHEN id IN (1,3,4) THEN 1234000 END
                    )) AS counters FROM enrichment_runs,
                        (VALUES ('company_ai'), ('job_ai')) AS sources(workload);
            """)
            for statement in (jobs, companies):
                statement = statement.replace(":'window_start'", "'2026-01-01Z'").replace(":'window_end'", "'2026-01-02Z'")
                complete, free, partial, lost, absent = db.exec_driver_sql(statement).mappings().all()
                assert complete["worker_segments"] == 2
                assert complete["worker_active_s"] == Decimal("1.250")
                assert complete["index_sum_s"] == Decimal("0.513")
                assert complete["done_per_worker_h"] == 5760
                assert partial["index_sum_s"] is None
                for incomplete in (free, partial, lost):
                    assert incomplete["done_per_worker_h"] is None
                assert complete["gateway_usd"] == Decimal("0.001234")
                assert complete["gateway_usd_per_100"] == Decimal("0.0617")
                assert free["gateway_usd_per_100"] == 0
                assert complete["model_retries"] == complete["validation_retries"] == 1
                assert complete["empty_response_retries"] == complete["parameter_retries"] == 0
                assert complete["retry_pct"] == 50
                assert free["retry_pct"] == free["model_retries"] == free["validation_retries"] == 0
                # Old segments and mixed counts cannot establish that no repair was requested.
                for missing in (partial, lost, absent):
                    assert missing["retry_pct"] is None and missing["model_retries"] is None
                    assert missing["validation_retries"] is None
                assert not lost["items_match"] and partial["items_match"]
                assert partial["gateway_cost_reports"] == 1 and absent["gateway_cost_reports"] is None
                for row in (lost, partial, absent):
                    assert row["gateway_usd"] is None and row["gateway_usd_per_100"] is None
                suffix = "_per_100" if statement.startswith("WITH counts") else ""
                assert complete["input_tokens" + suffix] == (1500 if suffix else 30)
                assert partial["input_tokens" + suffix] is None
                assert complete["output_tokens" + suffix] == 0
            db.exec_driver_sql("""
                UPDATE enrichment_runs SET source_type='manual_exact_reuse' WHERE id<>2;
                UPDATE enrichment_runs SET status='running' WHERE id=4;
                UPDATE enrichment_runs SET total_items=3 WHERE id=5;
                UPDATE run_measurements SET counters=jsonb_strip_nulls(jsonb_build_object(
                    'active_us',2500000,'active_calls',1,'reused',2,
                    'input_tokens',CASE WHEN run_id='3' THEN 22 END))
                  WHERE workload='job_ai';
            """)
            query = jobs.replace(":'window_start'", "'2026-01-01Z'").replace(":'window_end'", "'2026-01-02Z'")
            exact, ordinary, conflict, running, incomplete_plan = db.exec_driver_sql(query).mappings().all()
            assert exact["model_requests"] == exact["calls_per_100"] == 0
            assert exact["done_per_worker_h"] == 2880
            assert exact["gateway_usd"] is None and exact["input_tokens_per_100"] is None
            assert running["done_per_worker_h"] is None
            assert incomplete_plan["done_per_worker_h"] is None
            for unknown in (ordinary, conflict, running, incomplete_plan):
                assert unknown["model_requests"] is None and unknown["calls_per_100"] is None
    finally:
        engine.dispose()


@pytest.mark.integration
def test_retained_job_results_require_one_matching_publication_interval():
    from sqlalchemy import create_engine
    from sqlalchemy.engine import make_url

    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires isolated PostgreSQL")
    assert (make_url(url).database or "").endswith("_test")
    report = (NAS_DIR / "measure.sql").read_text()
    assert "WITH retained_jobs AS (" in report
    stmt = "WITH retained_jobs AS (" + report.split("WITH retained_jobs AS (", 1)[1].split(";", 1)[0]
    stmt = stmt.replace(":'window_start'", "'2026-01-01T00:00:00Z'").replace(
        ":'window_end'", "'2026-01-02T00:00:00Z'"
    )
    engine = create_engine(url)
    try:
        with engine.begin() as db:
            db.exec_driver_sql("""
                SET LOCAL TIME ZONE 'UTC';
                CREATE TEMP TABLE enrichment_runs AS
                SELECT n AS id, 'manual_pending'::text AS source_type, 'interactive'::text AS execution_mode,
                       ('2026-01-01'::timestamp - (n-1)*interval '1 day') AS created_at
                FROM generate_series(1,2) n;
                CREATE TEMP TABLE enrichment_run_items AS
                SELECT n AS id, 1 AS run_id, n AS job_id,
                       CASE WHEN n=11 THEN 'failed' ELSE 'completed' END AS status,
                       '2026-01-01 03:00'::timestamp AS started_at,
                       '2026-01-01 03:00:10'::timestamp AS completed_at
                FROM generate_series(1,12) n;
                INSERT INTO enrichment_run_items
                    SELECT 13, 2, 9, status, started_at, completed_at FROM enrichment_run_items WHERE id=9
                    UNION ALL
                    SELECT 14, 1, 10, status, started_at, completed_at FROM enrichment_run_items WHERE id=10;
                CREATE TEMP TABLE jobs AS
                SELECT n AS id, '2025-12-01'::timestamp AS created_at,
                    CASE WHEN n=3 THEN '2026-01-03' ELSE '2026-01-01 03:00:03' END::timestamp AS ai_enriched_at
                FROM generate_series(1,12) n;
                CREATE TEMP TABLE job_related_jobs_snapshots AS
                SELECT n AS source_job_id,
                    CASE WHEN n=4 THEN '2026-01-01 02:59:59Z' ELSE '2026-01-01 03:00:04Z' END::timestamptz AS completed_at,
                    CASE WHEN n=5 THEN '2026-01-02 10:00Z' ELSE '2026-01-01 03:00:04Z' END::timestamptz AS updated_at,
                    CASE WHEN n=2 THEN '{"provider":"reuse","name":"exact-content-reuse"}'
                         WHEN n=6 THEN '{"provider":"custom"}'
                         WHEN n=7 THEN '{"provider":"custom","name":"exact-content-reuse"}'
                         WHEN n=8 THEN '{"provider":"mock","name":"fixture"}'
                         ELSE '{"provider":"custom","name":"private-model"}' END::json AS model_provenance
                FROM generate_series(1,11) n;
            """)
            data = db.exec_driver_sql(stmt).mappings().all()
            assert len(data) == 3
            results = {row["publication"]: row for row in data}
            assert {key: row["unique_done"] for key, row in results.items()} == {
                "provider_marked": 1, "exact_reuse": 1, "unknown": 9,
            }
            assert results["provider_marked"]["item_p50_s"] == 10
            assert results["exact_reuse"]["older_done"] == 1
            assert results["unknown"]["item_p50_s"] is None
            assert "private-model" not in str(data)
    finally:
        engine.dispose()
