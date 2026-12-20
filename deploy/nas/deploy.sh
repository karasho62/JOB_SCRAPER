#!/usr/bin/env bash
# Safe one-command production deployment script for the Ubuntu NAS.
#
# Features:
#   - Tracks the NAS's currently checked-out branch by default (or --branch <name>)
#   - Refuses dirty tracked working trees
#   - Guards against interrupting active Prefect flows, crawl jobs, or AI enrichment runs (--force overrides)
#   - Takes a verified rolling-3 pre-deploy Postgres snapshot before updating (--skip-backup overrides)
#   - Fast-forwards directly to the previewed fetched commit (no mid-deploy commit drift)
#   - Publishes the rollback point only after a successful smoke check
#   - Waits for containers + Prefect work pools READY, runs smoke.sh, and prints rollback command on failure
#
# Usage:
#   deploy/nas/deploy.sh [--branch <name>] [--force] [--skip-backup] [--no-build] [--dry-run]

set -Eeuo pipefail
export PATH="${PATH:+${PATH}:}/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/nas/_common.sh
source "${SCRIPT_DIR}/_common.sh"

REPO_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
BACKUP_ROOT="${NAS_BACKUP_ROOT:-$HOME/backups}"
TARGET_BRANCH=""
FORCE=0
SKIP_BACKUP=0
NO_BUILD=0
DRY_RUN=0
REDEPLOY=0
PRE_DEPLOY_KEEP=3
HEALTH_WAIT_SECONDS="${NAS_DEPLOY_HEALTH_WAIT_SECONDS:-180}"

usage() {
  cat <<'EOF'
Usage: deploy/nas/deploy.sh [options]

Options:
  --branch <name>       Target git branch to track/deploy (default: current NAS branch)
  --force               Proceed even if active crawl/AI/Prefect tasks are detected
  --skip-backup         Skip pre-deploy PostgreSQL snapshot
  --no-build            Skip Docker image rebuild and recreate containers (--force-recreate;
                        reloads bind-mounted backend Python only; frontend SPA requires a build)
  --redeploy            Reapply the same commit after a configuration-only change
  --dry-run             Fetch and preview incoming changes + active task check without modifying anything
  --backup-root <dir>   Root directory for backups and deploy state (default: ~/backups)
  -h, --help            Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --branch)
      [[ $# -ge 2 ]] || { echo "ERROR: --branch requires a value" >&2; exit 2; }
      TARGET_BRANCH="$2"
      shift 2
      ;;
    --force)
      FORCE=1
      shift
      ;;
    --skip-backup)
      SKIP_BACKUP=1
      shift
      ;;
    --no-build)
      NO_BUILD=1
      shift
      ;;
    --redeploy)
      REDEPLOY=1
      shift
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --backup-root)
      [[ $# -ge 2 ]] || { echo "ERROR: --backup-root requires a value" >&2; exit 2; }
      BACKUP_ROOT="$2"
      shift 2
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

validate_branch_name() {
  local b="$1"
  if [[ -z "$b" || "$b" == -* || "$b" == *".."* || ! "$b" =~ ^[A-Za-z0-9._/-]+$ ]]; then
    echo "ERROR: Invalid git branch name: '$b'" >&2
    exit 2
  fi
}

if [[ -n "$TARGET_BRANCH" ]]; then
  validate_branch_name "$TARGET_BRANCH"
fi

if [[ ! "$HEALTH_WAIT_SECONDS" =~ ^[1-9][0-9]*$ ]]; then
  echo "ERROR: NAS_DEPLOY_HEALTH_WAIT_SECONDS must be a positive integer (got '$HEALTH_WAIT_SECONDS')" >&2
  exit 2
fi

# Canonicalize BEFORE changing working directory to REPO_DIR
BACKUP_ROOT="$(nas_canonical_path "$BACKUP_ROOT")"
mkdir -p "$BACKUP_ROOT"
chmod 700 "$BACKUP_ROOT"

trap 'nas_cleanup_maintenance; nas_release_lock' EXIT
nas_setup_signal_traps
nas_acquire_lock "${BACKUP_ROOT}/.deploy"

START_TS="$(date +%s)"
cd "$REPO_DIR"

# 1. Clean tracked working tree check
dirty_tracked="$(git status --porcelain --untracked-files=no)"
if [[ -n "$dirty_tracked" ]]; then
  echo "ERROR: Refusing to deploy with uncommitted tracked changes on NAS:" >&2
  echo "$dirty_tracked" >&2
  echo "Fix code on your dev machine and push via Git instead of editing on the NAS." >&2
  exit 1
fi

# 2. Resolve current/target branch
CURRENT_BRANCH="$(git symbolic-ref --quiet --short HEAD 2>/dev/null || echo "")"
if [[ -z "$TARGET_BRANCH" ]]; then
  if [[ -z "$CURRENT_BRANCH" ]]; then
    echo "ERROR: NAS repository is in detached HEAD state. Pass --branch <branch> explicitly." >&2
    exit 2
  fi
  TARGET_BRANCH="$CURRENT_BRANCH"
fi
INITIAL_COMMIT="$(git rev-parse HEAD)"
PREV_COMMIT="$INITIAL_COMMIT"
PREV_BRANCH="${CURRENT_BRANCH:-DETACHED}"

# 3. Active task guard (Prefect API + PostgreSQL crawl/enrichment tables)
nas_report_release "$BACKUP_ROOT" "$INITIAL_COMMIT" "$CURRENT_BRANCH"
nas_report_disk_space "$BACKUP_ROOT"
echo "[deploy] Requested branch: origin/$TARGET_BRANCH"
echo "[deploy] Checking for active crawl / AI enrichment / Prefect tasks..."
nas_require_idle "$FORCE"

# 4. Fetch remote once & validate fast-forward feasibility before mutating anything
echo "[deploy] Fetching origin (target branch: ${TARGET_BRANCH})..."
git fetch origin --prune
if ! git rev-parse --verify --quiet "refs/remotes/origin/${TARGET_BRANCH}" >/dev/null; then
  echo "ERROR: Remote branch 'origin/${TARGET_BRANCH}' does not exist." >&2
  exit 1
fi

TARGET_COMMIT="$(git rev-parse "origin/${TARGET_BRANCH}")"
if [[ -f backend/app/workflows/nas_control.py ]] &&
   ! git cat-file -e "$TARGET_COMMIT:backend/app/workflows/nas_control.py" 2>/dev/null; then
  echo "ERROR: Use guarded rollback to retire an incompatible NAS control schedule." >&2
  exit 1
fi
if git show-ref --verify --quiet "refs/heads/${TARGET_BRANCH}"; then
  LOCAL_BRANCH_COMMIT="$(git rev-parse "refs/heads/${TARGET_BRANCH}")"
  if ! git merge-base --is-ancestor "$LOCAL_BRANCH_COMMIT" "$TARGET_COMMIT"; then
    echo "ERROR: Local branch '${TARGET_BRANCH}' (${LOCAL_BRANCH_COMMIT:0:8}) cannot fast-forward to origin/${TARGET_BRANCH} (${TARGET_COMMIT:0:8})." >&2
    exit 1
  fi
fi

echo "[deploy] Target  commit: ${TARGET_COMMIT:0:8} (origin/${TARGET_BRANCH})"

if [[ "$PREV_COMMIT" != "$TARGET_COMMIT" ]]; then
  echo "[deploy] Incoming commits:"
  git log --oneline "${PREV_COMMIT}..${TARGET_COMMIT}" | sed 's/^/  /'
else
  echo "[deploy] Already at latest commit on origin/${TARGET_BRANCH}."
fi

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[deploy] --dry-run enabled: stopping before backup, git update, and container restart."
  exit 0
fi

STATE_FILE="${BACKUP_ROOT}/.deploy-state"
PENDING_FILE="${BACKUP_ROOT}/.deploy-pending"
BUILD_MARKER="${BACKUP_ROOT}/.deploy-image-build"
LAST_GOOD="$(nas_read_state_var "$STATE_FILE" LAST_GOOD_COMMIT)"
if [[ "$PREV_COMMIT" == "$TARGET_COMMIT" && "$CURRENT_BRANCH" == "$TARGET_BRANCH" &&
      ! -f "$REPO_DIR/backend/runtime/.release-maintenance" && ! -f "$PENDING_FILE" && ! -f "$BUILD_MARKER" && "$REDEPLOY" == 0 && "$LAST_GOOD" == "$TARGET_COMMIT" ]]; then
  echo "[deploy] Already verified at target commit. Skipping backup and restart."
  exit 0
fi
nas_validate_secrets "$REPO_DIR"
# Create the writable bind as the NAS account, before Docker can create it as root.
mkdir -p "$REPO_DIR/backend/runtime"
COMPOSE_CMD=(docker compose -f "$REPO_DIR/docker-compose.yml" -f "$REPO_DIR/docker-compose.nas.yml")

# An interrupted deploy may already have advanced HEAD and migrated the DB.
# Preserve the original recovery pair through retries, including a newer hotfix.
PRE_DEPLOY_DUMP=""
if [[ -f "$PENDING_FILE" ]]; then
  PREV_COMMIT="$(nas_read_state_var "$PENDING_FILE" PREV_COMMIT)"
  PREV_BRANCH="$(nas_read_state_var "$PENDING_FILE" PREV_BRANCH)"
  PRE_DEPLOY_DUMP="$(nas_read_state_var "$PENDING_FILE" PRE_DEPLOY_DUMP)"
  if [[ ! "$PREV_COMMIT" =~ ^[[:xdigit:]]{40}$ ]] || ! git cat-file -e "$PREV_COMMIT^{commit}" ||
      [[ -n "$PRE_DEPLOY_DUMP" && ! -s "$PRE_DEPLOY_DUMP" ]]; then
    echo "ERROR: Pending rollback point is missing or invalid. Check $PENDING_FILE." >&2
    exit 1
  fi
  echo "[deploy] Retaining the recovery point from the previous attempt."
elif [[ -n "$LAST_GOOD" ]]; then
  PREV_COMMIT="$LAST_GOOD"
  PREV_BRANCH="$(nas_read_state_var "$STATE_FILE" TARGET_BRANCH)"
fi
nas_begin_maintenance "$REPO_DIR"
if [[ "$NO_BUILD" == 1 ]]; then
  nas_check_no_build "$PREV_COMMIT" "$TARGET_COMMIT" "$BUILD_MARKER"
else
  nas_build_target "$REPO_DIR" "$TARGET_COMMIT" "$BUILD_MARKER"
  # Do not rotate backups or touch the live source tree if work arrived.
  nas_require_idle "$FORCE"
fi
if [[ -z "$PRE_DEPLOY_DUMP" && "$SKIP_BACKUP" == 0 ]]; then
  backup_out="$("${SCRIPT_DIR}/backup.sh" --bucket pre-deploy --keep "$PRE_DEPLOY_KEEP" --backup-root "$BACKUP_ROOT")"
  echo "$backup_out"
  PRE_DEPLOY_DUMP="$(echo "$backup_out" | awk 'index($0, "BACKUP_FILE=") == 1 { print substr($0, 13) }' | tail -n 1)"
  if [[ ! -s "$PRE_DEPLOY_DUMP" ]]; then
    echo "ERROR: No verified pre-deploy dump was produced." >&2
    exit 1
  fi
fi
nas_confirm_checkout "$INITIAL_COMMIT" "$CURRENT_BRANCH"
nas_require_idle "$FORCE"
nas_write_state "$PENDING_FILE" <<EOF
PREV_COMMIT=$PREV_COMMIT
PREV_BRANCH=$PREV_BRANCH
TARGET_COMMIT=$TARGET_COMMIT
TARGET_BRANCH=$TARGET_BRANCH
PRE_DEPLOY_DUMP=$PRE_DEPLOY_DUMP
EOF

NAS_GATE_SWITCHED=1
# 7. Fast-forward directly to the previewed TARGET_COMMIT (no second fetch)
if [[ "$CURRENT_BRANCH" != "$TARGET_BRANCH" ]]; then
  if git show-ref --verify --quiet "refs/heads/${TARGET_BRANCH}"; then
    git checkout "$TARGET_BRANCH"
    git merge --ff-only "$TARGET_COMMIT"
  else
    git checkout -b "$TARGET_BRANCH" "$TARGET_COMMIT"
  fi
else
  git merge --ff-only "$TARGET_COMMIT"
fi
NEW_COMMIT="$(git rev-parse HEAD)"

if [[ "$NO_BUILD" == 0 ]]; then
  "${COMPOSE_CMD[@]}" up -d --no-build
  if [[ "$REDEPLOY" -eq 1 ]]; then
    nas_reload_apps "${COMPOSE_CMD[@]}"
  fi
  if [[ "$REDEPLOY" -eq 1 ]] || { git cat-file -e "${PREV_COMMIT}^{commit}" 2>/dev/null && ! git diff --quiet "$PREV_COMMIT" "$NEW_COMMIT" -- deploy/nas/Caddyfile; }; then
    "${COMPOSE_CMD[@]}" up -d --no-deps --no-build --force-recreate web-gateway
  fi
  if [[ "$REDEPLOY" -eq 1 ]] || { git cat-file -e "${PREV_COMMIT}^{commit}" 2>/dev/null && ! git diff --quiet "$PREV_COMMIT" "$NEW_COMMIT" -- deploy/nas/searxng/settings.yml; }; then
    "${COMPOSE_CMD[@]}" up -d --no-deps --no-build --force-recreate searxng
  fi
else
  nas_reload_apps "${COMPOSE_CMD[@]}"
fi

FAILURE_LOG_SERVICES=(db-migrate prefect-deploy backend-api)
if [[ -n "$(nas_searxng_base_url "$REPO_DIR")" ]]; then
  FAILURE_LOG_SERVICES+=(searxng)
fi

echo "[deploy] Waiting for core containers healthy and Prefect work pools READY (timeout ${HEALTH_WAIT_SECONDS}s)..."
if ! nas_wait_for_stack_ready "$HEALTH_WAIT_SECONDS" "$REPO_DIR"; then
  echo "WARNING: Timed out waiting for stack/work pools readiness; proceeding to smoke diagnostics." >&2
  "${COMPOSE_CMD[@]}" ps -a >&2 || true
  "${COMPOSE_CMD[@]}" logs --no-color --tail=25 "${FAILURE_LOG_SERVICES[@]}" >&2 || true
fi

# 10. Post-deploy read-only smoke verification
echo "[deploy] Running post-deploy smoke verification..."
if ! "${SCRIPT_DIR}/smoke.sh" --repo-dir "$REPO_DIR"; then
  "${COMPOSE_CMD[@]}" logs --no-color --tail=25 "${FAILURE_LOG_SERVICES[@]}" >&2 || true
  echo "" >&2
  echo "============================================================" >&2
  echo "ERROR: Post-deploy smoke verification FAILED!" >&2
  echo "Rollback code only:" >&2
  echo "  ${SCRIPT_DIR}/rollback.sh --commit ${PREV_COMMIT}" >&2
  if [[ -n "$PRE_DEPLOY_DUMP" ]]; then
    echo "Rollback code + restore pre-deploy DB snapshot:" >&2
    echo "  ${SCRIPT_DIR}/rollback.sh --commit ${PREV_COMMIT} --restore-db '${PRE_DEPLOY_DUMP}' --yes" >&2
  fi
  echo "============================================================" >&2
  exit 1
fi

# Only a verified deployment may replace the last known good state.
if [[ "$LAST_GOOD" != "$NEW_COMMIT" ]]; then
  nas_write_state "$STATE_FILE" <<EOF
LAST_GOOD_COMMIT=$NEW_COMMIT
PREV_COMMIT=$PREV_COMMIT
PREV_BRANCH=$PREV_BRANCH
TARGET_BRANCH=$TARGET_BRANCH
PRE_DEPLOY_DUMP=$PRE_DEPLOY_DUMP
DEPLOYED_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)
EOF
fi
nas_finish_maintenance
rm -f "$PENDING_FILE" "$BUILD_MARKER"
ELAPSED=$(( $(date +%s) - START_TS ))
echo ""
echo "[deploy] SUCCESS (${ELAPSED}s): ${PREV_COMMIT:0:8} -> ${NEW_COMMIT:0:8} on '${TARGET_BRANCH}'"
[[ -n "$PRE_DEPLOY_DUMP" ]] && echo "[deploy] Pre-deploy backup: ${PRE_DEPLOY_DUMP}"
exit 0
