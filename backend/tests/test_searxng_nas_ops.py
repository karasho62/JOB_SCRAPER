from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess

import yaml  # type: ignore[import-untyped]

REPO_ROOT = Path(__file__).resolve().parents[2]
NAS_DIR = REPO_ROOT / "deploy" / "nas"
SETTINGS_YML = NAS_DIR / "searxng" / "settings.yml"
BASE_COMPOSE = REPO_ROOT / "docker-compose.yml"
NAS_COMPOSE = REPO_ROOT / "docker-compose.nas.yml"


def _run_bash(script: str, *, env: dict[str, str] | None = None, cwd: Path | None = None):
    merged_env = os.environ.copy()
    merged_env.pop("SEARXNG_BASE_URL", None)
    merged_env.pop("SEARXNG_SECRET", None)
    if env:
        merged_env.update(env)
    return subprocess.run(
        ["bash", "-Eeuo", "pipefail", "-c", script],
        cwd=str(cwd or REPO_ROOT),
        env=merged_env,
        text=True,
        capture_output=True,
    )


def test_searxng_settings_yml_contract():
    data = yaml.safe_load(SETTINGS_YML.read_text(encoding="utf-8"))
    assert data["use_default_settings"] is True
    assert "json" in data["search"]["formats"]
    assert "html" in data["search"]["formats"]
    assert data["server"]["limiter"] is False
    assert data["server"]["image_proxy"] is False
    assert "secret_key" not in data["server"]
    assert data["outgoing"]["request_timeout"] == 5.0
    assert data["outgoing"]["max_request_timeout"] == 10.0


class _ComposeLoader(yaml.SafeLoader):
    pass


_ComposeLoader.add_constructor(
    "!override", lambda loader, node: loader.construct_sequence(node)
)
_ComposeLoader.add_constructor(
    "!reset", lambda loader, node: loader.construct_sequence(node)
)


def test_compose_files_wire_internal_only_searxng_service():
    base_data = yaml.safe_load(BASE_COMPOSE.read_text(encoding="utf-8"))
    shared_env = base_data["x-shared-runtime-env"]
    assert "SEARXNG_BASE_URL" in shared_env
    assert "SEARXNG_TIMEOUT_SECONDS" in shared_env
    assert "SEARXNG_MAX_RESULTS" in shared_env
    assert "SEARXNG_RATE_LIMIT_PER_SECOND" in shared_env
    assert "SEARXNG_CACHE_TTL_DAYS" in shared_env
    assert "COMPANY_WEB_SEARCH_SECOND_PASS_CONFIDENCE_THRESHOLD" in shared_env

    nas_data = yaml.load(NAS_COMPOSE.read_text(encoding="utf-8"), Loader=_ComposeLoader)
    sx = nas_data["services"]["searxng"]
    assert "ports" not in sx
    assert sx["container_name"] == "searxng"
    assert sx["networks"] == ["jobsdb-network"]
    assert "healthcheck" in sx
    mount = sx["volumes"][0]
    assert mount["type"] == "bind"
    assert mount["source"] == "./deploy/nas/searxng/settings.yml"
    assert mount["target"] == "/etc/searxng/settings.yml"
    assert mount["read_only"] is True
    assert mount["bind"]["create_host_path"] is False
    assert sx["environment"]["GRANIAN_WORKERS"] == "2"
    assert sx["environment"]["GRANIAN_BLOCKING_THREADS"] == "4"
    assert "UWSGI_WORKERS" not in sx["environment"]
    assert "UWSGI_THREADS" not in sx["environment"]


def test_nas_searxng_base_url_resolution(tmp_path):
    (tmp_path / ".env").write_text('SEARXNG_BASE_URL=" http://searxng:8080/ "\n', encoding="utf-8")
    res = _run_bash(
        f'source "{NAS_DIR}/_common.sh"; nas_searxng_base_url "{tmp_path}"'
    )
    assert res.returncode == 0
    assert res.stdout == "http://searxng:8080"

    res_override = _run_bash(
        f'source "{NAS_DIR}/_common.sh"; nas_searxng_base_url "{tmp_path}"',
        env={"SEARXNG_BASE_URL": ""},
    )
    assert res_override.returncode == 0
    assert res_override.stdout == ""

    # Quoted value with trailing spaces and CRLF line ending
    (tmp_path / ".env").write_bytes(b'SEARXNG_BASE_URL=  "http://searxng:8080/"  \r\n')
    res_crlf = _run_bash(
        f'source "{NAS_DIR}/_common.sh"; nas_searxng_base_url "{tmp_path}"'
    )
    assert res_crlf.returncode == 0
    assert res_crlf.stdout == "http://searxng:8080"

    # Single-quoted value with spaces and CRLF
    (tmp_path / ".env").write_bytes(b"SEARXNG_BASE_URL=  'http://searxng:8080///' \r\n")
    res_sq = _run_bash(
        f'source "{NAS_DIR}/_common.sh"; nas_searxng_base_url "{tmp_path}"'
    )
    assert res_sq.returncode == 0
    assert res_sq.stdout == "http://searxng:8080"


def test_nas_validate_secrets_conditionally_enforces_searxng_secret(tmp_path):
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    payload_file = tmp_path / "compose.json"
    docker_stub = fake_bin / "docker"
    docker_stub.write_text(
        f'#!/usr/bin/env bash\ncat "{payload_file}"\n',
        encoding="utf-8",
    )
    docker_stub.chmod(0o755)

    (tmp_path / ".env").write_text("POSTGRES_PASSWORD=x\n", encoding="utf-8")
    auth_dir = tmp_path / "deploy" / "nas"
    auth_dir.mkdir(parents=True)
    (auth_dir / "auth.caddy").write_text(
        "basic_auth {\n\tadmin $2a$14$" + "a" * 53 + "\n}\n",
        encoding="utf-8",
    )

    def _check(api_sx_url: str, sx_secret: str):
        payload = {
            "services": {
                "postgres-db": {"environment": {"POSTGRES_PASSWORD": "real-pg-password-123"}},
                "meilisearch": {"environment": {"MEILI_MASTER_KEY": "real-meili-key-123456"}},
                "backend-api": {
                    "environment": {
                        "APP_SECRET_KEY": "real-app-secret-key",
                        "SEARXNG_BASE_URL": api_sx_url,
                    }
                },
                "searxng": {"environment": {"SEARXNG_SECRET": sx_secret}},
            }
        }
        payload_file.write_text(json.dumps(payload), encoding="utf-8")
        return _run_bash(
            f'source "{NAS_DIR}/_common.sh"; nas_validate_secrets "{tmp_path}"',
            env={"PATH": f"{fake_bin}:{os.environ['PATH']}"},
        )

    assert _check("", "dev-searxng-secret-change-me").returncode == 0
    bad = _check("http://searxng:8080", "dev-searxng-secret-change-me")
    assert bad.returncode != 0
    assert "SEARXNG_SECRET" in bad.stderr
    assert _check("http://searxng:8080", "f" * 64).returncode == 0


def test_nas_check_no_build_blocks_searxng_settings_changes(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@e.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
    cfg = repo / "deploy" / "nas" / "searxng" / "settings.yml"
    cfg.parent.mkdir(parents=True)
    cfg.write_text("use_default_settings: true\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "v1"], check=True, capture_output=True)
    c1 = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()

    cfg.write_text("use_default_settings: true\nsearch:\n  formats: [json]\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "v2"], check=True, capture_output=True)
    c2 = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()

    res = _run_bash(
        f'source "{NAS_DIR}/_common.sh"; nas_check_no_build "{c1}" "{c2}" "{tmp_path}/missing-marker"',
        cwd=repo,
    )
    assert res.returncode != 0
    assert "Image or stack inputs changed" in res.stderr


def test_smoke_script_checks_searxng_only_when_configured(tmp_path):
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    log_file = tmp_path / "docker.log"
    docker_stub = fake_bin / "docker"
    docker_stub.write_text(
        f"""#!/usr/bin/env bash
echo "$*" >> "{log_file}"
if [[ "$1" == "inspect" ]]; then
  echo "healthy"
  exit 0
fi
if [[ "$1" == "compose" ]]; then
  if [[ "$*" == *"ps -a -q"* || "$*" == *"ps -q"* ]]; then
    echo "cid123"
    exit 0
  fi
  if [[ "$*" == *"exec -T"* ]]; then
    exit "${{FAKE_SEARXNG_EXEC_RC:-0}}"
  fi
fi
exit 0
""",
        encoding="utf-8",
    )
    docker_stub.chmod(0o755)

    # Without SEARXNG_BASE_URL, searxng should not be inspected or queried.
    env_off = {"PATH": f"{fake_bin}:{os.environ['PATH']}"}
    res_off = _run_bash(
        f'"{NAS_DIR}/smoke.sh" --repo-dir "{tmp_path}" --skip-port-check',
        env=env_off,
    )
    log_off = log_file.read_text(encoding="utf-8")
    assert "searxng" not in log_off
    assert "container searxng is healthy" not in res_off.stdout

    # With SEARXNG_BASE_URL set, both searxng health and format=json exec checks must run.
    log_file.write_text("", encoding="utf-8")
    (tmp_path / ".env").write_text("SEARXNG_BASE_URL=http://searxng:8080\n", encoding="utf-8")
    res_on = _run_bash(
        f'"{NAS_DIR}/smoke.sh" --repo-dir "{tmp_path}" --skip-port-check',
        env=env_off,
    )
    assert "[PASS] container searxng is healthy" in res_on.stdout
    assert "[PASS] searxng format=json search reachable from backend-api" in res_on.stdout
    assert "[PASS] searxng format=json search reachable from prefect-worker-default" in res_on.stdout

    # When exec fails, smoke.sh must report failure clearly.
    res_fail = _run_bash(
        f'"{NAS_DIR}/smoke.sh" --repo-dir "{tmp_path}" --skip-port-check',
        env={**env_off, "FAKE_SEARXNG_EXEC_RC": "1"},
    )
    assert res_fail.returncode != 0
    assert "[FAIL] searxng format=json search check failed from backend-api" in res_fail.stderr
