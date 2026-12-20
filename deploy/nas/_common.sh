#!/usr/bin/env bash
# Shared shell helpers for NAS production operations scripts.
# Sourced by backup.sh, deploy.sh, rollback.sh, and smoke.sh.

nas_canonical_path() {
  local raw="$1"
  python3 -c 'import os, sys; print(os.path.abspath(os.path.expanduser(sys.argv[1])))' "$raw"
}

nas_read_state_var() {
  local file="$1"
  local key="$2"
  [[ -f "$file" ]] || return 0
  awk -v k="${key}=" 'index($0, k) == 1 { print substr($0, length(k) + 1) }' "$file" | tail -n 1
}

nas_searxng_base_url() {
  local repo="${1:-${REPO_DIR:-}}" raw=""
  if [[ -n "${SEARXNG_BASE_URL+x}" ]]; then
    raw="${SEARXNG_BASE_URL}"
  elif [[ -n "$repo" && -f "$repo/.env" ]]; then
    raw="$(nas_read_state_var "$repo/.env" SEARXNG_BASE_URL)"
  fi
  raw="${raw//$'\r'/}"
  raw="${raw#"${raw%%[![:space:]]*}"}"
  raw="${raw%"${raw##*[![:space:]]}"}"
  if [[ "$raw" == \"*\" && ${#raw} -ge 2 ]]; then
    raw="${raw#\"}"
    raw="${raw%\"}"
  elif [[ "$raw" == \'*\' && ${#raw} -ge 2 ]]; then
    raw="${raw#\'}"
    raw="${raw%\'}"
  fi
  raw="${raw#"${raw%%[![:space:]]*}"}"
  raw="${raw%"${raw##*[![:space:]]}"}"
  while [[ "$raw" == */ ]]; do
    raw="${raw%/}"
  done
  printf '%s' "$raw"
}

nas_setup_signal_traps() {
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
}

nas_acquire_lock() {
  local lock_base="$1"
  local lock_file="${lock_base}.lock"
  local lock_dir="${lock_base}.lockdir"
  NAS_LOCK_DIR=""
  if command -v flock >/dev/null 2>&1; then
    exec 9>"$lock_file"
    if ! flock -n 9; then
      echo "ERROR: Another operation holds lock ${lock_file}" >&2
      return 1
    fi
  else
    if ! mkdir "$lock_dir" 2>/dev/null; then
      echo "ERROR: Another operation holds lock ${lock_dir}" >&2
      return 1
    fi
    NAS_LOCK_DIR="$lock_dir"
  fi
}

nas_release_lock() {
  if [[ -n "${NAS_LOCK_DIR:-}" && -d "$NAS_LOCK_DIR" ]]; then
    rmdir "$NAS_LOCK_DIR" 2>/dev/null || true
  fi
}

# 0 = confirmed idle, 1 = busy, 2 = incomplete observation. Never turn
# transport errors, HTTP error documents or partial SQL output into an idle state.
# A workflow_dispatch SHA identifies the workflow checkout. Print the NAS's
# own evidence before a busy or unavailable guard can end the preflight.
nas_report_release() {
  local root="$1" head="$2" branch="$3" verified pending=no build=no
  verified="$(nas_read_state_var "$root/.deploy-state" LAST_GOOD_COMMIT)"
  if [[ ! "$verified" =~ ^[[:xdigit:]]{40}$ ]]; then
    verified=unrecorded
  fi
  if [[ -f "$root/.deploy-pending" ]]; then pending=yes; fi
  if [[ -f "$root/.deploy-image-build" ]]; then build=yes; fi
  echo "[nas-ops] NAS checkout: $head (${branch:-DETACHED})"
  echo "[nas-ops] Last smoke-verified commit: $verified"
  echo "[nas-ops] Unverified deployment: $pending, unverified image build: $build"
}

nas_validate_disk_warn_min_mb() {
  local warn_min_mb="${1:-${NAS_DISK_WARN_MIN_MB:-1024}}"
  if [[ ! "$warn_min_mb" =~ ^[0-9]+$ ]]; then
    echo "ERROR: NAS_DISK_WARN_MIN_MB must be a non-negative integer (got '$warn_min_mb')" >&2
    return 2
  fi
}

nas_validate_pg_env() {
  local pg_container="$1" pg_user="$2" pg_db="$3"
  if [[ ! "$pg_container" =~ ^[a-zA-Z0-9][a-zA-Z0-9_.-]*$ ]]; then
    echo "ERROR: NAS_PG_CONTAINER must be a valid container name (got '$pg_container')" >&2
    return 2
  fi
  if [[ ! "$pg_user" =~ ^[a-zA-Z_][a-zA-Z0-9_.-]*$ ]]; then
    echo "ERROR: NAS_PG_USER must be a valid PostgreSQL role name (got '$pg_user')" >&2
    return 2
  fi
  if [[ ! "$pg_db" =~ ^[a-zA-Z_][a-zA-Z0-9_]*$ ]]; then
    echo "ERROR: NAS_PG_DB must be a valid unquoted PostgreSQL database identifier (got '$pg_db')" >&2
    return 2
  fi
}

nas_report_disk_space() {
  local target_path="$1"
  local warn_min_mb="${2:-${NAS_DISK_WARN_MIN_MB:-1024}}"
  nas_validate_disk_warn_min_mb "$warn_min_mb" || return $?
  local df_out parsed avail_mb used_pct
  if ! df_out="$(df -Pk "$target_path" 2>/dev/null)" ||
     ! parsed="$(python3 - "$df_out" <<'PY' 2>/dev/null
import sys
lines = [line.strip() for line in sys.argv[1].splitlines() if line.strip()]
if len(lines) < 2:
    sys.exit(1)
parts = lines[-1].split()
if len(parts) < 5:
    sys.exit(1)
avail_kb = int(parts[3])
used_pct = parts[4]
print(f"{avail_kb // 1024}|{used_pct}")
PY
)"; then
    echo "[nas-ops] Note: Unable to inspect disk space at ${target_path}." >&2
    return 0
  fi
  IFS='|' read -r avail_mb used_pct <<< "$parsed"
  echo "[nas-ops] Free disk space at ${target_path}: ${avail_mb} MiB (${used_pct} used)"
  if (( warn_min_mb > 0 && avail_mb < warn_min_mb )); then
    echo "WARNING: Low free disk space at ${target_path}: ${avail_mb} MiB available (< ${warn_min_mb} MiB threshold)." >&2
  fi
}

nas_check_active_tasks() {
  local pg_container="${NAS_PG_CONTAINER:-postgres-db}"
  local pg_user="${NAS_PG_USER:-admin}"
  local pg_db="${NAS_PG_DB:-jobsdb}"
  local has_active=0 prefect_curl_rc=0 prefect_json prefect_count counts
  prefect_json="$(curl -fsS --max-time 5 -X POST http://127.0.0.1:4200/api/flow_runs/filter \
    -H 'Content-Type: application/json' \
    -d '{"flow_runs":{"state":{"type":{"any_":["RUNNING","PENDING","CANCELLING"]}}},"limit":20}')" || prefect_curl_rc=$?
  if [[ "$prefect_curl_rc" -ne 0 ]]; then
    echo "[nas-ops] Prefect API request failed (http://127.0.0.1:4200/api/flow_runs/filter, rc=${prefect_curl_rc})." >&2
    echo "ERROR: Unable to verify Prefect task state." >&2
    return 2
  fi
  if ! prefect_count="$(python3 - "$prefect_json" <<'PY'
import json, sys
try:
    runs = json.load(open(0)) if sys.argv[1] == "-" else json.loads(sys.argv[1])
except ValueError as exc:
    print(f"[nas-ops] Invalid Prefect /api/flow_runs/filter payload: {type(exc).__name__}", file=sys.stderr)
    sys.exit(1)
if not isinstance(runs, list):
    print(f"[nas-ops] Invalid Prefect /api/flow_runs/filter payload: expected list, got {type(runs).__name__}", file=sys.stderr)
    sys.exit(1)
if len(runs) >= 20:
    sys.exit("Prefect active flow result may be truncated. Cannot confirm idle.")
print(len(runs))
PY
)"; then
    echo "ERROR: Unable to verify Prefect task state." >&2
    return 2
  fi

  # A single statement gives a consistent snapshot of all application queues.
  if ! counts="$(docker exec -e PGOPTIONS=-cstatement_timeout=8000 "$pg_container" \
    psql -X -v ON_ERROR_STOP=1 -U "$pg_user" -d "$pg_db" -tAc "
      SELECT count(*) FILTER (WHERE status IS NULL OR status NOT IN ('completed','failed','cancelled','manual_action_required')),
             count(*) FILTER (WHERE status = 'manual_action_required'),
             (SELECT count(*) FROM enrichment_runs WHERE status IS NULL OR status NOT IN ('completed','completed_with_failures','completed_with_exclusions','failed','cancelled','stopped')),
             (SELECT count(*) FROM company_enrichment_runs WHERE status IS NULL OR status NOT IN ('completed','completed_with_failures','failed','cancelled','stopped')),
             (SELECT count(*) FROM social_capture_runs WHERE status IS NULL OR status NOT IN ('completed','skipped_browser_unavailable','paused_auth_required','rate_limited','failed')),
             (SELECT count(*) FROM browser_worker_slot_leases
                WHERE status IS NULL OR status NOT IN ('active','queued') OR expires_at IS NULL OR expires_at > (CURRENT_TIMESTAMP AT TIME ZONE 'UTC'))
      FROM crawl_jobs;")" || [[ ! "$counts" =~ ^[0-9]+(\|[0-9]+){5}$ ]]; then
    echo "ERROR: Unable to verify PostgreSQL task state." >&2
    return 2
  fi
  local crawl manual enrich company social browsers
  IFS='|' read -r crawl manual enrich company social browsers <<< "$counts"

  if [[ "$prefect_count" != 0 ]]; then
    local deployments_json="[]" prefect_rc=0
    if [[ "$enrich" == 0 && "$company" == 0 ]]; then
      deployments_json="$(curl -fsS --max-time 5 -X POST http://127.0.0.1:4200/api/deployments/filter \
        -H 'Content-Type: application/json' \
        -d '{"deployments":{"name":{"any_":["poll-batch-enrichment-runs","nas-control"]}}}' 2>/dev/null || echo 'null')"
    fi
    python3 - "$prefect_json" "$deployments_json" "$enrich" "$company" <<'PY' || prefect_rc=$?
import json, sys

try:
    runs = json.loads(sys.argv[1])
except ValueError:
    sys.exit(2)
if not isinstance(runs, list):
    sys.exit(2)

try:
    deps = json.loads(sys.argv[2])
except ValueError:
    deps = None
valid_deployments = isinstance(deps, list)
deployment_names = {}
if valid_deployments:
    for d in deps:
        if (not isinstance(d, dict) or not isinstance(d.get("id"), str)
                or not d["id"].strip() or d["id"] in deployment_names):
            valid_deployments = False
            deployment_names.clear()
            break
        deployment_names[d["id"]] = d.get("name")
enrichment_idle = int(sys.argv[3]) == 0 and int(sys.argv[4]) == 0

blocking = []
idle_poller = 0
control_ticks = 0
for r in runs:
    if not isinstance(r, dict):
        blocking.append(r)
        continue
    state_obj = r.get("state")
    state_type = str(
        r.get("state_type")
        or (state_obj.get("type") if isinstance(state_obj, dict) else "")
        or "UNKNOWN"
    ).upper()
    dep_id = r.get("deployment_id")
    if dep_id is not None and not isinstance(dep_id, str):
        sys.exit(2)
    if isinstance(state_obj, dict) and state_obj.get("type") and str(state_obj["type"]).upper() != state_type:
        sys.exit(2)
    deployment = deployment_names.get(dep_id)
    if (
        enrichment_idle
        and state_type in {"RUNNING", "PENDING"}
        and deployment == "poll-batch-enrichment-runs"
    ):
        idle_poller += 1
    else:
        blocking.append(r)
        if deployment == "nas-control" and state_type in {"RUNNING", "PENDING"}:
            control_ticks += 1

if idle_poller:
    print(
        f"[nas-ops] Note: {idle_poller} idle poll-batch-enrichment-runs Prefect tick(s) ignored (no active Postgres enrichment runs).",
        file=sys.stderr,
    )

if blocking:
    print(f"Prefect active flow runs: {len(blocking)}", file=sys.stderr)
    for r in blocking[:10]:
        if not isinstance(r, dict):
            print(f"  - Prefect UNKNOWN: {r!r}", file=sys.stderr)
            continue
        state_obj = r.get("state")
        st = (
            r.get("state_type")
            or (state_obj.get("type") if isinstance(state_obj, dict) else None)
            or "UNKNOWN"
        )
        name = r.get("name") or "<unnamed>"
        rid = r.get("id") or "<unknown>"
        dep = f" deployment={r['deployment_id']}" if r.get("deployment_id") else ""
        print(f"  - Prefect {st}: {name} ({rid}){dep}", file=sys.stderr)
    if not valid_deployments:
        sys.exit(2)
    # A gated control tick is still active. Signal the caller to wait for a
    # complete new observation, never to exempt this flow from the guard.
    sys.exit(3 if control_ticks == len(blocking) else 1)
PY
    if [[ "$prefect_rc" == 2 ]]; then
      echo "ERROR: Unable to verify Prefect task state." >&2
      return 2
    elif [[ "$prefect_rc" == 1 ]]; then
      has_active=1
    elif [[ "$prefect_rc" == 3 ]]; then
      has_active=1
      if [[ "${1:-}" == gated ]]; then has_active=3; fi
    elif [[ "$prefect_rc" != 0 ]]; then
      echo "ERROR: Cannot validate active Prefect deployments." >&2
      return 2
    fi
  fi

  if [[ "$manual" != 0 ]]; then
    echo "[nas-ops] Note: $manual crawl_jobs waiting in manual_action_required (non-blocking)." >&2
  fi
  if [[ "$crawl|$enrich|${company}|$social|$browsers" != "0|0|0|0|0" ]]; then
    echo "Postgres active tasks: crawl_jobs=$crawl, enrichment_runs=$enrich, company_enrichment_runs=$company, social_capture_runs=$social, browser_workers=$browsers" >&2
    has_active=1
  fi
  return "$has_active"
}

nas_require_idle() {
  local result=0 retries=0 mode= marker=
  if [[ -n "${NAS_GATE_DIR:-}" && "$1" == 0 ]]; then
    marker="$NAS_GATE_DIR/.release-maintenance"
    mode=gated
  fi
  while true; do
    result=0
    nas_check_active_tasks "$mode" || result=$?
    if [[ -n "$marker" && ( ! -f "$marker" || -L "$marker" || "$(cat "$marker")" != nas-release-v1 ) ]]; then
      echo "ERROR: Maintenance marker changed during the idle check." >&2
      return 2
    fi
    if [[ "$result" != 3 || "$retries" -ge 6 ]]; then break; fi
    retries=$((retries + 1))
    echo "[nas-ops] Waiting for nas-control to finish before rechecking all queues ($retries/6)." >&2
    sleep 2 || return 2
  done
  if [[ "$result" == 1 && "$1" == 1 ]]; then
    echo "WARNING: Continuing despite active tasks because --force was specified." >&2
  elif [[ "$result" != 0 ]]; then
    echo "ERROR: Operation aborted. Could not confirm that all tasks are idle." >&2
    return 2
  fi
}

# Parse exactly the values Compose resolves (including environment overrides).
# Keep the configuration on a pipe, never in logs, command arguments or state.
nas_validate_secrets() {
  local repo="$1" config_dir="${2:-$1}" compose_json
  if [[ ! -s "$repo/.env" || ! -s "$repo/deploy/nas/auth.caddy" ]]; then
    echo "ERROR: Missing NAS .env or deploy/nas/auth.caddy." >&2
    return 1
  fi
  if ! compose_json="$(docker compose --env-file "$repo/.env" --project-directory "$config_dir" \
      -f "$config_dir/docker-compose.yml" -f "$config_dir/docker-compose.nas.yml" \
      config --format json 2>/dev/null)" || [[ -z "$compose_json" ]]; then
    echo "ERROR: Failed to resolve NAS Compose config (check docker-compose.yml, docker-compose.nas.yml, and .env)." >&2
    return 1
  fi
  python3 -c 'import json, re, sys
from pathlib import Path
try:
    services = json.load(sys.stdin)["services"]
    secrets = {
        "POSTGRES_PASSWORD": services["postgres-db"]["environment"]["POSTGRES_PASSWORD"],
        "MEILISEARCH_MASTER_KEY": services["meilisearch"]["environment"]["MEILI_MASTER_KEY"],
        "APP_SECRET_KEY": services["backend-api"]["environment"]["APP_SECRET_KEY"],
    }
    api_env = services["backend-api"].get("environment") or {}
    searxng_url = str(api_env.get("SEARXNG_BASE_URL") or "").strip()
    if searxng_url:
        searxng_env = (services.get("searxng") or {}).get("environment") or {}
        secrets["SEARXNG_SECRET"] = searxng_env.get("SEARXNG_SECRET")
except (ValueError, KeyError, TypeError):
    sys.exit("ERROR: Check NAS Compose settings and required POSTGRES_PASSWORD, MEILISEARCH_MASTER_KEY and APP_SECRET_KEY.")
for key, raw in secrets.items():
    value = str(raw or "").strip()
    if (not value or value.lower() in {"dev_password", "dev_meili_master_key_change_me", "dev-searxng-secret-change-me", "password", "changeme"}
        or re.search(r"(?i)^(?:<|replace[-_ ]|your[-_ ]|change[-_ ]?me|placeholder)", value)
        or key == "MEILISEARCH_MASTER_KEY" and len(value.encode()) < 16):
        sys.exit(f"ERROR: Supply a non-default production value for {key}.")
auth = Path(sys.argv[1]).read_text()
if not re.search(r"(?m)^[ \t]*[^#\s]\S*[ \t]+\$2[aby]\$(?:0[4-9]|[12]\d|3[01])\$[./A-Za-z0-9]{53}[ \t]*$", auth):
    sys.exit("ERROR: auth.caddy requires a generated bcrypt hash.")' "$repo/deploy/nas/auth.caddy" <<< "$compose_json"
}

# The live containers read the current checkout through bind mounts. Keep
# that tree intact during slow builds, including rollback builds. The archive
# has the same directory basename for Compose's default image/project names.
nas_build_target() (
  set -Eeuo pipefail
  local repo="$1" commit="$2" build_marker="$3" scratch source_dir
  scratch="$(mktemp -d "${TMPDIR:-/tmp}/job-scraper-build.XXXXXXXX")"
  trap 'rm -rf -- "$scratch"' EXIT
  nas_setup_signal_traps
  source_dir="$scratch/$(basename "$repo")"
  mkdir "$source_dir"
  git -C "$repo" archive --format=tar "$commit" | tar -xf - -C "$source_dir"
  if [[ -e "$source_dir/.env" || -e "$source_dir/deploy/nas/auth.caddy" ]]; then
    echo "ERROR: Refusing to deploy tracked NAS credentials." >&2
    exit 1
  fi
  nas_validate_secrets "$repo" "$source_dir"
  # Compose can retag some images even when the build or final idle check
  # fails. A later --no-build must never start that unverified mixture.
  nas_write_state "$build_marker" <<< "TARGET_COMMIT=$commit"
  echo "[nas-ops] Building ${commit:0:8} from a clean archive before checkout..."
  docker compose --env-file "$repo/.env" --project-directory "$source_dir" \
    -f "$source_dir/docker-compose.yml" -f "$source_dir/docker-compose.nas.yml" build
)

nas_confirm_checkout() {
  if [[ "$(git rev-parse HEAD)" != "$1" ||
        "$(git symbolic-ref --quiet --short HEAD || true)" != "$2" ||
        -n "$(git status --porcelain --untracked-files=no)" ]]; then
    echo "ERROR: NAS checkout changed during preparation. Keeping the live tree intact." >&2
    return 1
  fi
}

nas_write_state() {
  local file="$1" tmp
  tmp="$(mktemp "$file.XXXXXX")"
  if ! cat > "$tmp" || ! mv -f "$tmp" "$file"; then
    rm -f "$tmp"
    return 1
  fi
}

# No-build is for Python changes only. Keep the stateful containers running.
nas_check_no_build() {
  if [[ -f "$3" ]]; then
    echo "ERROR: A previous build is unverified. Run without --no-build." >&2
    return 1
  fi
  if ! git diff --quiet "$1" "$2" -- frontend/ backend/uv.lock backend/pyproject.toml \
      'backend/Dockerfile.*' docker-compose.yml docker-compose.nas.yml deploy/nas/Caddyfile \
      deploy/nas/searxng/settings.yml; then
    echo "ERROR: Image or stack inputs changed. Run without --no-build." >&2
    return 1
  fi
}

nas_reload_apps() {
  local -a compose=("$@")
  "${compose[@]}" up --no-deps --no-build --force-recreate --exit-code-from db-migrate db-migrate
  "${compose[@]}" up --no-deps --no-build --force-recreate --exit-code-from prefect-deploy prefect-deploy
  "${compose[@]}" up -d --no-deps --no-build --force-recreate backend-api prefect-worker-default prefect-worker-crawler
}

# Readiness includes the Prefect polling loop. A rollback to an older image
# without a health check still has to pass the pool check below.
nas_worker_ready() {
  local service="$1" repo="${2:-${REPO_DIR:-}}" cid status
  local -a compose_args=(-f "$repo/docker-compose.yml" -f "$repo/docker-compose.nas.yml")
  if [[ -f "$repo/.env" ]]; then
    compose_args=(--env-file "$repo/.env" "${compose_args[@]}")
  fi
  cid="$(docker compose "${compose_args[@]}" ps -q "$service")" || return 1
  [[ -n "$cid" ]] || return 1
  status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid")" || return 1
  [[ "$status" == healthy || "$status" == running ]]
}

nas_wait_for_stack_ready() {
  local timeout_secs="${1:-180}" repo="${2:-${REPO_DIR:-}}"
  local deadline=$(( $(date +%s) + timeout_secs ))

  local -a core_containers=(postgres-db meilisearch prefect-server backend-api web-gateway)
  if [[ -n "$(nas_searxng_base_url "$repo")" ]]; then
    core_containers+=(searxng)
  fi

  while true; do
    local all_ok=1
    for cname in "${core_containers[@]}"; do
      local st
      st="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cname" 2>/dev/null || echo "missing")"
      if [[ "$st" != "healthy" ]]; then
        all_ok=0
        break
      fi
    done

    if [[ "$all_ok" -eq 1 ]] && nas_worker_ready prefect-worker-default "$repo" && nas_worker_ready prefect-worker-crawler "$repo"; then
      local pools_json
      pools_json="$(curl -sS --max-time 5 -X POST http://127.0.0.1:4200/api/work_pools/filter \
        -H 'Content-Type: application/json' -d '{}' 2>/dev/null || true)"
      if [[ -n "$pools_json" ]] && python3 - "$pools_json" <<'PY' 2>/dev/null
import json, sys
try:
    data = json.loads(sys.argv[1])
except Exception:
    sys.exit(1)
if not isinstance(data, list):
    sys.exit(1)
pools = {p.get("name"): p.get("status") for p in data if isinstance(p, dict)}
sys.exit(0 if pools.get("default") == "READY" and pools.get("crawler") == "READY" else 1)
PY
      then
        return 0
      fi
    fi

    if [[ "$(date +%s)" -ge "$deadline" ]]; then
      return 1
    fi
    sleep 2
  done
}

# Serialize admission against API writes and scheduled dispatch in Linux
# containers. Lock the shared bind directory, not a replaceable marker inode.
# A failed switch stays gated until a verified retry or compatible rollback.
nas_begin_maintenance() {
  NAS_GATE_DIR="$1/backend/runtime"
  NAS_GATE_SWITCHED=0
  NAS_GATE_NEW=0
  local marker_state
  marker_state="$(python3 - "$NAS_GATE_DIR" <<'PY'
import fcntl, os, pathlib, sys
root = pathlib.Path(sys.argv[1])
fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
try:
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    sys.exit("ERROR: An API write or dispatch is in progress. Retry when idle.")
marker = root / ".release-maintenance"
try:
    with marker.open("x") as handle:
        handle.write("nas-release-v1\n")
    print("new")
except FileExistsError:
    if marker.is_symlink() or marker.read_text() != "nas-release-v1\n":
        sys.exit("ERROR: Unrecognized maintenance marker. Preserving operator hold.")
    print("retry")
PY
)" || return 1
  if [[ "$marker_state" == "new" ]]; then NAS_GATE_NEW=1; fi
  echo "[nas-ops] Dispatch gated ($marker_state). Stored operator flags and quotas remain unchanged."
}

nas_finish_maintenance() {
  if [[ -n "${NAS_GATE_DIR:-}" ]]; then
    local marker="$NAS_GATE_DIR/.release-maintenance"
    if [[ ! -f "$marker" || -L "$marker" || "$(cat "$marker")" != nas-release-v1 ]]; then
      echo "ERROR: Maintenance marker changed. Check dispatch state." >&2
      return 1
    fi
    rm -- "$marker" || return 1
    NAS_GATE_DIR=""
    echo "[nas-ops] Dispatch barrier released."
  fi
}

nas_cleanup_maintenance() {
  if [[ -n "${NAS_GATE_DIR:-}" && "${NAS_GATE_NEW:-0}" == 1 && "${NAS_GATE_SWITCHED:-0}" == 0 ]]; then
    nas_finish_maintenance || echo "ERROR: Could not clear pre-switch maintenance gate." >&2
  elif [[ -n "${NAS_GATE_DIR:-}" && "${NAS_GATE_SWITCHED:-0}" == 1 ]]; then
    echo "ERROR: Dispatch remains gated. Retry the release or roll back to a compatible revision." >&2
  fi
}
