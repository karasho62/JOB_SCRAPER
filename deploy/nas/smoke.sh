#!/usr/bin/env bash
# Read-only post-deploy smoke verification for the NAS production stack.
# Requires NO plaintext passwords on the NAS; verifies gateway 401 Basic Auth lock,
# internal health, loopback backend/Meilisearch/Prefect/Postgres health, and port isolation.
#
# Usage:
#   deploy/nas/smoke.sh [--repo-dir <dir>] [--skip-port-check]

set -Eeuo pipefail
export PATH="${PATH:+${PATH}:}/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/nas/_common.sh
source "${SCRIPT_DIR}/_common.sh"

REPO_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
SKIP_PORT_CHECK=0
PG_CONTAINER="${NAS_PG_CONTAINER:-postgres-db}"
PG_USER="${NAS_PG_USER:-admin}"
PG_DB="${NAS_PG_DB:-jobsdb}"

usage() {
  cat <<'EOF'
Usage: deploy/nas/smoke.sh [options]

Options:
  --repo-dir <dir>    Repository root directory (default: auto-detected from script path)
  --skip-port-check   Skip host loopback-only port listening check (ss -tln)
  -h, --help          Show this help message

Optional environment variables:
  SMOKE_BASIC_AUTH    Optional "user:pass" to additionally test authenticated 200 / and 404 /docs
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo-dir)
      [[ $# -ge 2 ]] || { echo "ERROR: --repo-dir requires a value" >&2; exit 2; }
      REPO_DIR="$2"
      shift 2
      ;;
    --skip-port-check)
      SKIP_PORT_CHECK=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: Unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

REPO_DIR="$(nas_canonical_path "$REPO_DIR")"
COMPOSE_ARGS=(-f "${REPO_DIR}/docker-compose.yml" -f "${REPO_DIR}/docker-compose.nas.yml")
if [[ -f "${REPO_DIR}/.env" ]]; then
  COMPOSE_ARGS=(--env-file "${REPO_DIR}/.env" "${COMPOSE_ARGS[@]}")
fi
PASS_COUNT=0
FAIL_COUNT=0

pass() {
  PASS_COUNT=$((PASS_COUNT + 1))
  echo "  [PASS] $1"
}

fail() {
  FAIL_COUNT=$((FAIL_COUNT + 1))
  echo "  [FAIL] $1" >&2
}

http_code() {
  local url="$1"
  shift
  curl -sS --max-time 10 -o /dev/null -w '%{http_code}' "$@" "$url" 2>/dev/null || echo "000"
}

http_code_with_basic_auth() {
  local url="$1"
  local creds="$2"
  printf 'user = "%s"\n' "${creds//\"/\\\"}" | curl -sS --max-time 10 -K - -o /dev/null -w '%{http_code}' "$url" 2>/dev/null || echo "000"
}

echo "=== NAS Production Smoke Check ==="

# 1. Core containers healthy
CORE_CONTAINERS=(postgres-db meilisearch prefect-server backend-api web-gateway)
SEARXNG_URL="$(nas_searxng_base_url "$REPO_DIR")"
if [[ -n "$SEARXNG_URL" ]]; then
  CORE_CONTAINERS+=(searxng)
fi
for cname in "${CORE_CONTAINERS[@]}"; do
  status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cname" 2>/dev/null || echo "missing")"
  if [[ "$status" == "healthy" ]]; then
    pass "container ${cname} is healthy"
  else
    fail "container ${cname} health is '${status}' (expected healthy)"
    if [[ "$status" != "missing" ]]; then
      diag="$(docker inspect -f '{{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}}{{if .State.Health}}{{range .State.Health.Log}} last_hc={{.ExitCode}}:{{.Output}}{{end}}{{end}}' "$cname" 2>/dev/null | tr '\n' ' ' | cut -c1-240 || true)"
      if [[ -n "$diag" ]]; then
        echo "  [diag] container ${cname}: ${diag}" >&2
      fi
    fi
  fi
done

# 2. Worker containers healthy and polling
for svc in prefect-worker-default prefect-worker-crawler; do
  if nas_worker_ready "$svc" "$REPO_DIR"; then
    pass "worker service $svc is ready"
  else
    fail "worker service $svc is missing, stopped or unhealthy"
  fi
done

# 2b. Non-root runtime write access on bind-mounted runtime & HF cache
if docker exec backend-api sh -c 'test -w /app/runtime && test -w /cache/huggingface' >/dev/null 2>&1; then
  pass "backend-api has write access to /app/runtime and /cache/huggingface"
else
  fail "backend-api lacks write access to /app/runtime or /cache/huggingface"
fi

# 2b-crawler. Non-root crawler worker write access to configured browser profile directory
crawler_cid="$(docker compose "${COMPOSE_ARGS[@]}" ps -q prefect-worker-crawler 2>/dev/null | head -n 1 || true)"
if [[ -n "$crawler_cid" ]] && docker exec "$crawler_cid" python -c '
import os
from pathlib import Path
raw = os.environ.get("JOBSDB_HEADED_BROWSER_USER_DATA_DIR", "/app/runtime/manual_actions/jobsdb-browser-profile").strip()
if not raw:
    raise SystemExit(1)
cur = Path(raw).expanduser()
while not cur.exists() and cur != cur.parent:
    cur = cur.parent
raise SystemExit(0 if cur.is_dir() and os.access(cur, os.W_OK) else 1)
' >/dev/null 2>&1; then
  pass "prefect-worker-crawler has write access to JOBSDB_HEADED_BROWSER_USER_DATA_DIR"
else
  fail "prefect-worker-crawler lacks write access to JOBSDB_HEADED_BROWSER_USER_DATA_DIR"
fi

# 2c. Conditional SearXNG JSON search verification (only when SEARXNG_BASE_URL is configured)
if [[ -n "$SEARXNG_URL" ]]; then
  for svc in backend-api prefect-worker-default; do
    if docker compose "${COMPOSE_ARGS[@]}" exec -T "$svc" python3 -c '
import json, sys, urllib.parse, urllib.request
base = sys.argv[1].rstrip("/")
url = f"{base}/search?" + urllib.parse.urlencode({"q": "OpenAI", "format": "json"})
with urllib.request.urlopen(url, timeout=10) as resp:
    if resp.status != 200:
        sys.exit(1)
    data = json.loads(resp.read().decode("utf-8"))
if not isinstance(data, dict) or not isinstance(data.get("results"), list):
    sys.exit(1)
' "$SEARXNG_URL" >/dev/null 2>&1; then
      pass "searxng format=json search reachable from ${svc}"
    else
      fail "searxng format=json search check failed from ${svc} (${SEARXNG_URL})"
    fi
  done
fi

# 3. One-shot init containers exited 0
for svc in db-migrate prefect-deploy; do
  cid="$(docker compose "${COMPOSE_ARGS[@]}" ps -a -q "$svc" 2>/dev/null | head -n 1 || true)"
  if [[ -z "$cid" ]]; then
    fail "init service ${svc} container not found"
  else
    istate="$(docker inspect -f '{{.State.Status}}:{{.State.ExitCode}}' "$cid" 2>/dev/null || echo "unknown")"
    if [[ "$istate" == "exited:0" ]]; then
      pass "init service ${svc} completed cleanly (${istate})"
    else
      fail "init service ${svc} status is '${istate}' (expected exited:0)"
    fi
  fi
done

# 4. Web gateway Basic Auth enforcement & internal health (no plaintext secrets required)
for path in "/" "/api/jobs?limit=1" "/_gateway/health"; do
  code="$(http_code "http://127.0.0.1:8080${path}")"
  if [[ "$code" == "401" ]]; then
    pass "gateway unauthenticated GET ${path} -> HTTP 401"
  else
    fail "gateway unauthenticated GET ${path} -> HTTP ${code} (expected 401)"
  fi
done

auth_headers="$(curl -sS --max-time 10 -D - -o /dev/null "http://127.0.0.1:8080/" 2>/dev/null || true)"
if [[ -n "$auth_headers" ]] && python3 - "$auth_headers" <<'PY' 2>/dev/null
import sys
headers = {}
for line in sys.argv[1].splitlines():
    if ":" in line:
        k, v = line.split(":", 1)
        headers[k.strip().lower()] = v.strip()
if "server" in headers:
    sys.exit(1)
if "www-authenticate" not in headers or headers.get("x-content-type-options", "").lower() != "nosniff":
    sys.exit(1)
PY
then
  pass "gateway 401 headers omit Server and enforce Basic challenge + nosniff"
else
  fail "gateway 401 headers invalid (leaked Server or missing WWW-Authenticate/nosniff)"
fi

internal_health="$(docker exec web-gateway wget -qO- http://127.0.0.1:8081/_gateway/health 2>/dev/null || true)"
if [[ "$internal_health" == "ok" ]]; then
  pass "gateway internal :8081/_gateway/health -> ok"
else
  fail "gateway internal :8081/_gateway/health returned '${internal_health}' (expected ok)"
fi

if docker exec web-gateway caddy validate --config /etc/caddy/Caddyfile >/dev/null 2>&1; then
  pass "gateway Caddyfile syntax validated"
else
  fail "gateway Caddyfile syntax validation failed"
fi

if docker exec web-gateway sh -c 'test -f /srv/www/index.html && ls /srv/www/assets/*.js >/dev/null 2>&1' >/dev/null 2>&1; then
  pass "gateway built SPA bundle present in /srv/www"
else
  fail "gateway built SPA assets missing in /srv/www"
fi

if [[ -n "${SMOKE_BASIC_AUTH:-}" ]]; then
  code_root="$(http_code_with_basic_auth "http://127.0.0.1:8080/" "$SMOKE_BASIC_AUTH")"
  code_api="$(http_code_with_basic_auth "http://127.0.0.1:8080/api/jobs/search?limit=1" "$SMOKE_BASIC_AUTH")"
  code_ai="$(http_code_with_basic_auth "http://127.0.0.1:8080/api/ai/overview" "$SMOKE_BASIC_AUTH")"
  code_docs="$(http_code_with_basic_auth "http://127.0.0.1:8080/docs" "$SMOKE_BASIC_AUTH")"
  code_openapi="$(http_code_with_basic_auth "http://127.0.0.1:8080/openapi.json" "$SMOKE_BASIC_AUTH")"
  [[ "$code_root" == "200" ]] && pass "gateway authenticated GET / -> HTTP 200" || fail "gateway authenticated GET / -> HTTP ${code_root} (expected 200)"
  [[ "$code_api" == "200" ]] && pass "gateway authenticated GET /api/jobs/search?limit=1 -> HTTP 200" || fail "gateway authenticated GET /api/jobs/search?limit=1 -> HTTP ${code_api} (expected 200)"
  [[ "$code_ai" == "200" ]] && pass "gateway authenticated GET /api/ai/overview -> HTTP 200" || fail "gateway authenticated GET /api/ai/overview -> HTTP ${code_ai} (expected 200)"
  [[ "$code_docs" == "404" ]] && pass "gateway blocked GET /docs -> HTTP 404" || fail "gateway GET /docs -> HTTP ${code_docs} (expected 404)"
  [[ "$code_openapi" == "404" ]] && pass "gateway blocked GET /openapi.json -> HTTP 404" || fail "gateway GET /openapi.json -> HTTP ${code_openapi} (expected 404)"
fi

# 5. Backend loopback API health & overview payload checks
for ep in "/health" "/api/jobs/search?limit=1" "/api/ai/overview" "/api/ai/runs?limit=1" "/api/stats/overview" "/api/settings/ai" "/api/capabilities"; do
  code="$(http_code "http://127.0.0.1:8000${ep}")"
  if [[ "$code" == "200" ]]; then
    pass "backend GET ${ep} -> HTTP 200"
  else
    fail "backend GET ${ep} -> HTTP ${code} (expected 200)"
  fi
done

health_body="$(curl -sS --max-time 10 "http://127.0.0.1:8000/health" 2>/dev/null || true)"
if [[ -n "$health_body" ]] && python3 - "$health_body" <<'PY' 2>/dev/null
import json, sys
data = json.loads(sys.argv[1])
if not isinstance(data, dict) or data.get("status") not in ("healthy", "degraded") or data.get("service") != "backend-api":
    sys.exit(1)
PY
then
  pass "backend /health JSON payload valid"
else
  fail "backend /health JSON payload invalid: '${health_body}'"
fi

ai_overview_body="$(curl -sS --max-time 10 "http://127.0.0.1:8000/api/ai/overview" 2>/dev/null || true)"
if [[ -n "$ai_overview_body" ]] && python3 - "$ai_overview_body" <<'PY' 2>/dev/null
import json, sys
data = json.loads(sys.argv[1])
if not isinstance(data, dict):
    sys.exit(1)
required_ints = (
    "total_jobs",
    "enriched_jobs",
    "pending_jobs",
    "running_runs",
    "active_runs",
    "failed_jobs",
    "failed_items",
)
for key in required_ints:
    val = data.get(key)
    if type(val) is not int or val < 0:
        sys.exit(1)
last_run = data.get("last_completed_run")
if last_run is not None and not isinstance(last_run, dict):
    sys.exit(1)
PY
then
  pass "backend /api/ai/overview JSON payload valid"
else
  fail "backend /api/ai/overview JSON payload invalid: '${ai_overview_body}'"
fi

# 6. Meilisearch health
meili_body="$(curl -sS --max-time 10 http://127.0.0.1:7700/health 2>/dev/null || true)"
if [[ "$meili_body" == *'"available"'* ]]; then
  pass "meilisearch /health -> available"
else
  fail "meilisearch /health unexpected response: '${meili_body}'"
fi

# 7. Prefect API health & work pools READY
prefect_health="$(curl -sS --max-time 10 http://127.0.0.1:4200/api/health 2>/dev/null || true)"
if [[ "$prefect_health" == "true" ]]; then
  pass "prefect /api/health -> true"
else
  fail "prefect /api/health returned '${prefect_health}' (expected true)"
fi

pools_json="$(curl -sS --max-time 10 -X POST http://127.0.0.1:4200/api/work_pools/filter -H 'Content-Type: application/json' -d '{}' 2>/dev/null || true)"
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
  pass "prefect work pools 'default' and 'crawler' are READY"
else
  fail "prefect work pools not READY (got: ${pools_json})"
fi

deployments_json="$(curl -sS --max-time 10 -X POST http://127.0.0.1:4200/api/deployments/filter -H 'Content-Type: application/json' -d '{}' 2>/dev/null || true)"
missing_deployments=""
if [[ -n "$deployments_json" ]]; then
  missing_deployments="$(python3 - "$deployments_json" <<'PY' 2>/dev/null || echo "__parse_error__"
import json, sys
expected = {
    "crawl-dispatch",
    "scheduled-automation-dispatch",
    "nas-control",
    "job-enrichment",
    "canonical-employer-enrichment",
    "poll-batch-enrichment-runs",
    "linkedin-jobs-crawl",
    "linkedin-posts-triage",
    "linkedin-social-capture",
}
data = json.loads(sys.argv[1])
if not isinstance(data, list):
    sys.exit(1)
names = [d.get("name") for d in data if isinstance(d, dict)]
missing = sorted(name for name in expected if names.count(name) != 1)
for item in data:
    if item.get("name") in {"nas-control", "poll-batch-enrichment-runs"}:
        if len(item.get("schedules") or []) != 1:
            missing.append(item["name"] + "-schedule-count")
if missing:
    print(",".join(missing))
PY
)"
else
  missing_deployments="__empty_response__"
fi
if [[ -z "$missing_deployments" ]]; then
  pass "prefect deployments registered (9/9)"
else
  fail "prefect deployments missing (${missing_deployments})"
fi

# 8. Postgres readiness & Alembic version
if docker exec "$PG_CONTAINER" pg_isready -U "$PG_USER" -d "$PG_DB" >/dev/null 2>&1; then
  alembic_ver="$(docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc "SELECT version_num FROM alembic_version;" 2>/dev/null | tr -d '[:space:]' || true)"
  if [[ -n "$alembic_ver" && -f "${REPO_DIR}/backend/alembic/versions/${alembic_ver}.py" ]]; then
    pass "postgres ready (alembic_version=${alembic_ver})"
  elif [[ -n "$alembic_ver" ]]; then
    fail "postgres alembic_version '${alembic_ver}' not found in checkout (${REPO_DIR}/backend/alembic/versions)"
  else
    fail "postgres ready but alembic_version could not be read"
  fi
else
  fail "postgres pg_isready failed"
fi

# 9. Host port binding safety (all NAS internal ports strictly loopback 127.0.0.1)
if [[ "$SKIP_PORT_CHECK" -eq 0 ]]; then
  if command -v ss >/dev/null 2>&1; then
    ss_out="$(ss -tln 2>/dev/null || true)"
    port_violation="$(python3 - "$ss_out" <<'PY'
import re, sys
required = {"5433", "7700", "4200", "8000", "8080"}
forbidden = {"3000", "5678"}
bound_loopback = set()
bad = []
for line in sys.argv[1].splitlines():
    parts = line.split()
    if len(parts) < 4 or parts[0] != "LISTEN":
        continue
    local = parts[3]
    m = re.match(r"^(.*):(\d+)$", local)
    if not m:
        continue
    host, port = m.group(1), m.group(2)
    if port in forbidden:
        bad.append(f"forbidden dev port {local} is listening")
    if port in required:
        if host in ("127.0.0.1", "[::1]"):
            bound_loopback.add(port)
        else:
            bad.append(f"port {port} bound to non-loopback address {local}")
missing = sorted(required - bound_loopback)
if missing:
    bad.append(f"expected loopback ports not listening: {', '.join(missing)}")
if bad:
    print("; ".join(bad))
PY
)"
    if [[ -z "$port_violation" ]]; then
      pass "all internal ports (5433,7700,4200,8000,8080) bound strictly to 127.0.0.1 (3000,5678 closed)"
    else
      fail "port binding audit failed: ${port_violation}"
    fi
  else
    echo "  [SKIP] ss command not available; skipping host port binding audit"
  fi
fi

echo "=== Smoke Summary: ${PASS_COUNT} passed, ${FAIL_COUNT} failed ==="
[[ "$FAIL_COUNT" -eq 0 ]]
