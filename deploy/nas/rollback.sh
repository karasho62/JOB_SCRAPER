#!/usr/bin/env bash
# Fast, guarded rollback script for the Ubuntu NAS production stack.
#
# Usage:
#   deploy/nas/rollback.sh [--commit <sha>] [--restore-db <dump>] [--yes] [--force] [--no-build] [--dry-run]

set -Eeuo pipefail
export PATH="${PATH:+${PATH}:}/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/nas/_common.sh
source "${SCRIPT_DIR}/_common.sh"

REPO_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
BACKUP_ROOT="${NAS_BACKUP_ROOT-$HOME/backups}"
PG_CONTAINER="${NAS_PG_CONTAINER-postgres-db}"
PG_USER="${NAS_PG_USER-admin}"
PG_DB="${NAS_PG_DB-jobsdb}"
TARGET_COMMIT=""
RESTORE_DB=""
ASSUME_YES=0
FORCE=0
NO_BUILD=0
SKIP_SAFETY_BACKUP=0
DRY_RUN=0
HEALTH_WAIT_SECONDS="${NAS_DEPLOY_HEALTH_WAIT_SECONDS:-180}"

usage() {
  cat <<'EOF'
Usage: deploy/nas/rollback.sh [options]

Options:
  --commit <sha>        Git commit to roll back to (default: pending recovery point or previous verified deployment)
  --restore-db <dump>   Optional PostgreSQL .dump file to restore into jobsdb (destructive; requires --yes or prompt)
  --yes                 Confirm destructive --restore-db non-interactively
  --force               Proceed even if active crawl/AI/Prefect tasks are detected
  --no-build            Skip Docker image rebuild and recreate containers (--force-recreate)
  --skip-safety-backup  Skip taking a pre-rollback safety backup before --restore-db
  --backup-root <dir>   Root directory for backups and deploy state (default: ~/backups)
  --dry-run             Preview rollback target, disk space, active tasks, and revision checks without mutating anything
  -h, --help            Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --commit)
      [[ $# -ge 2 && -n "$2" ]] || { echo "ERROR: --commit requires a non-empty value" >&2; exit 2; }
      TARGET_COMMIT="$2"
      shift 2
      ;;
    --restore-db)
      [[ $# -ge 2 && -n "$2" ]] || { echo "ERROR: --restore-db requires a non-empty value" >&2; exit 2; }
      RESTORE_DB="$2"
      shift 2
      ;;
    --yes)
      ASSUME_YES=1
      shift
      ;;
    --force)
      FORCE=1
      shift
      ;;
    --no-build)
      NO_BUILD=1
      shift
      ;;
    --skip-safety-backup)
      SKIP_SAFETY_BACKUP=1
      shift
      ;;
    --backup-root)
      [[ $# -ge 2 && -n "$2" ]] || { echo "ERROR: --backup-root requires a non-empty value" >&2; exit 2; }
      BACKUP_ROOT="$2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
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

if [[ -z "$BACKUP_ROOT" ]]; then
  echo "ERROR: --backup-root / NAS_BACKUP_ROOT must be non-empty" >&2
  exit 2
fi

nas_validate_pg_env "$PG_CONTAINER" "$PG_USER" "$PG_DB"
nas_validate_disk_warn_min_mb

# Canonicalize caller paths BEFORE changing directory to REPO_DIR
if [[ ! "$HEALTH_WAIT_SECONDS" =~ ^[1-9][0-9]*$ ]]; then
  echo "ERROR: NAS_DEPLOY_HEALTH_WAIT_SECONDS must be a positive integer (got '$HEALTH_WAIT_SECONDS')" >&2
  exit 2
fi

BACKUP_ROOT="$(nas_canonical_path "$BACKUP_ROOT")"
if [[ -n "$RESTORE_DB" ]]; then
  RESTORE_DB="$(nas_canonical_path "$RESTORE_DB")"
fi

mkdir -p "$BACKUP_ROOT"
chmod 700 "$BACKUP_ROOT"

trap nas_release_lock EXIT
nas_setup_signal_traps
nas_acquire_lock "${BACKUP_ROOT}/.deploy"

STATE_FILE="${BACKUP_ROOT}/.deploy-state"
PENDING_FILE="${BACKUP_ROOT}/.deploy-pending"
BUILD_MARKER="${BACKUP_ROOT}/.deploy-image-build"
SAVED_BRANCH=""
RECOVERY_FILE="$STATE_FILE"
if [[ -f "$PENDING_FILE" ]]; then
  RECOVERY_FILE="$PENDING_FILE"
fi
if [[ -f "$RECOVERY_FILE" ]]; then
  if [[ -z "$TARGET_COMMIT" ]]; then
    TARGET_COMMIT="$(nas_read_state_var "$RECOVERY_FILE" "PREV_COMMIT")"
  fi
  SAVED_BRANCH="$(nas_read_state_var "$RECOVERY_FILE" "TARGET_BRANCH")"
fi

if [[ -z "$TARGET_COMMIT" ]]; then
  echo "ERROR: No --commit specified and no PREV_COMMIT found in ${STATE_FILE}." >&2
  exit 2
fi

cd "$REPO_DIR"

dirty_tracked="$(git status --porcelain --untracked-files=no)"
if [[ -n "$dirty_tracked" ]]; then
  echo "ERROR: Refusing to roll back with uncommitted tracked changes on NAS:" >&2
  echo "$dirty_tracked" >&2
  exit 1
fi

if [[ ! "$TARGET_COMMIT" =~ ^[[:xdigit:]]{7,40}$ ]] ||
    ! git rev-parse --verify --quiet "${TARGET_COMMIT}^{commit}" >/dev/null; then
  echo "ERROR: Commit '${TARGET_COMMIT}' not found in local repository." >&2
  exit 1
fi
RESOLVED_COMMIT="$(git rev-parse "${TARGET_COMMIT}^{commit}")"
OLD_COMMIT="$(git rev-parse HEAD)"
OLD_BRANCH="$(git symbolic-ref --quiet --short HEAD || true)"
nas_report_release "$BACKUP_ROOT" "$OLD_COMMIT" "$OLD_BRANCH"
nas_report_disk_space "$BACKUP_ROOT"
echo "[rollback] Target commit: ${RESOLVED_COMMIT:0:8}"

if [[ -n "$RESTORE_DB" ]]; then
  if [[ ! -f "$RESTORE_DB" || ! -s "$RESTORE_DB" ]]; then
    echo "ERROR: Dump file '${RESTORE_DB}' does not exist or is empty." >&2
    exit 1
  fi
  echo "[rollback] Validating dump archive integrity before touching live database..."
  if ! docker exec -i "$PG_CONTAINER" pg_restore -l < "$RESTORE_DB" >/dev/null 2>&1; then
    echo "ERROR: Dump archive '${RESTORE_DB}' failed pg_restore -l integrity check." >&2
    exit 1
  fi
  if [[ "$DRY_RUN" -ne 1 && "$ASSUME_YES" -ne 1 ]]; then
    if [[ -t 0 ]]; then
      read -r -p "WARNING: This will overwrite live '${PG_DB}' with '${RESTORE_DB}'. Continue? [y/N] " reply
      if [[ ! "$reply" =~ ^[Yy]$ ]]; then
        echo "[rollback] Aborted by user."
        exit 1
      fi
    else
      echo "ERROR: --restore-db in non-interactive mode requires explicit --yes confirmation." >&2
      exit 2
    fi
  fi
fi

nas_require_idle "$FORCE"

# Alembic cannot upgrade a database whose current revision is missing from
# the target checkout. Check the staged restore too, before stopping writers.
check_revision() {
  local revision
  if ! revision="$(docker exec "$PG_CONTAINER" psql -X -v ON_ERROR_STOP=1 -U "$PG_USER" -d "$1" \
      -tAc 'SELECT version_num FROM alembic_version;')"; then
    echo "ERROR: Unable to read valid alembic_version from database '$1'." >&2
    return 1
  fi
  revision="${revision//$'\r'/}"
  revision="${revision#"${revision%%[![:space:]]*}"}"
  revision="${revision%"${revision##*[![:space:]]}"}"
  if [[ ! "$revision" =~ ^[a-zA-Z0-9_]+$ ]]; then
    echo "ERROR: Unable to read valid alembic_version from database '$1' (got '${revision:-<empty>}')." >&2
    return 1
  fi
  if ! git cat-file -e "$RESOLVED_COMMIT:backend/alembic/versions/$revision.py" 2>/dev/null; then
    echo "ERROR: Database revision '${revision}' is unknown or ahead of the rollback target '${RESOLVED_COMMIT:0:8}'. Use a compatible snapshot." >&2
    return 1
  fi
}

guard_control_rollback() {
  # Keep the append-only reservation ledger. Require an explicit disable before
  # switching to code that cannot enforce or display an enabled Jobs policy.
  local enabled
  if [[ -f backend/app/services/job_automation.py ]] &&
     ! git cat-file -e "$RESOLVED_COMMIT:backend/app/services/job_automation.py" 2>/dev/null; then
    if ! enabled="$(docker exec -e PGOPTIONS=-cstatement_timeout=8000 "$PG_CONTAINER" \
        psql -X -v ON_ERROR_STOP=1 -U "$PG_USER" -d "$PG_DB" -tAc \
        'SELECT count(*) FROM job_automation WHERE enabled;')" || [[ "$enabled" != 0 ]]; then
      echo "ERROR: Disable Jobs automation in the AI console before rolling back to a release without quota support." >&2
      return 1
    fi
  fi
  # A pre-control checkout cannot protect indefinite waits or pending debt.
  if [[ ! -f backend/app/workflows/nas_control.py ]] ||
     git cat-file -e "$RESOLVED_COMMIT:backend/app/workflows/nas_control.py" 2>/dev/null; then
    return
  fi
  local pending
  if ! pending="$(docker exec -e PGOPTIONS=-cstatement_timeout=8000 "$PG_CONTAINER" \
      psql -X -v ON_ERROR_STOP=1 -U "$PG_USER" -d "$PG_DB" -tAc "
        SELECT (SELECT count(*) FROM source_verifications)
             + (SELECT count(*) FROM verification_members)
             + (SELECT count(*) FROM deferred_schedules WHERE consumed_at IS NULL);")" ||
     [[ "$pending" != 0 ]]; then
    echo "ERROR: Cannot roll back to a release without recovery support while verification or catch-up state is pending or unknown." >&2
    return 1
  fi
  python3 "$SCRIPT_DIR/retire_control.py" "$1"
}

if [[ "$DRY_RUN" -eq 1 ]]; then
  if [[ "$OLD_COMMIT" != "$RESOLVED_COMMIT" ]]; then
    echo "[rollback] Target diff summary (${OLD_COMMIT:0:8} -> ${RESOLVED_COMMIT:0:8}):"
    git diff --stat "$OLD_COMMIT" "$RESOLVED_COMMIT" | sed 's/^/  /'
  else
    echo "[rollback] Target commit matches current HEAD (${OLD_COMMIT:0:8})."
  fi
  if [[ "$NO_BUILD" == 1 ]]; then
    nas_check_no_build "$OLD_COMMIT" "$RESOLVED_COMMIT" "$BUILD_MARKER"
  fi
  if [[ -z "$RESTORE_DB" ]]; then
    check_revision "$PG_DB"
  fi
  guard_control_rollback --preview
  echo "[rollback] --dry-run enabled: stopping before safety backup, checkout, database restore, and container restart."
  exit 0
fi

nas_validate_secrets "$REPO_DIR"
mkdir -p "$REPO_DIR/backend/runtime"
COMPOSE_CMD=(docker compose)
if [[ -f "$REPO_DIR/.env" ]]; then
  COMPOSE_CMD+=(--env-file "$REPO_DIR/.env")
fi
COMPOSE_CMD+=(-f "$REPO_DIR/docker-compose.yml" -f "$REPO_DIR/docker-compose.nas.yml")
OLD_REF="${OLD_BRANCH:-$OLD_COMMIT}"
if [[ "$NO_BUILD" == 1 ]]; then
  nas_check_no_build "$OLD_COMMIT" "$RESOLVED_COMMIT" "$BUILD_MARKER"
fi

stage=""
fallback="${PG_DB}_before_rollback_$(date -u +%Y%m%d%H%M%S)_$$"
stopped=0
swapped=0
rollback_cleanup() {
  local rc=$?
  if [[ "$rc" != 0 && "$swapped" == 1 ]]; then
    echo "ERROR: Original database retained as $fallback. Verify migration and search index before resuming writes." >&2
  elif [[ "$rc" != 0 && "$stopped" == 1 ]]; then
    # The rename transaction failed. Restore the original code and existing
    # containers without running migrations against the untouched database.
    git checkout "$OLD_REF" && "${COMPOSE_CMD[@]}" start backend-api prefect-worker-default prefect-worker-crawler ||
      echo "ERROR: Could not restart previous application containers." >&2
  fi
  if [[ -n "$stage" && "$swapped" == 0 ]]; then
    docker exec "$PG_CONTAINER" dropdb -U "$PG_USER" --if-exists "$stage" ||
      echo "WARNING: Unable to remove staging database $stage." >&2
  fi
  nas_cleanup_maintenance
  nas_release_lock
}
trap rollback_cleanup EXIT
nas_begin_maintenance "$REPO_DIR"
if [[ -n "$RESTORE_DB" ]]; then
  # Use a dedicated 'pre-rollback' bucket so safety backup can NEVER prune a dump inside 'pre-deploy' or 'daily'
  if [[ "$SKIP_SAFETY_BACKUP" -eq 0 ]]; then
    echo "[rollback] Taking safety backup into dedicated 'pre-rollback' bucket before restore..."
    NAS_PRESERVE_DUMP="$RESTORE_DB" "${SCRIPT_DIR}/backup.sh" --bucket pre-rollback --keep 3 --backup-root "$BACKUP_ROOT" --container "$PG_CONTAINER" --db-user "$PG_USER" --db-name "$PG_DB"
  fi
  if [[ ! -s "$RESTORE_DB" ]]; then
    echo "ERROR: Target dump '${RESTORE_DB}' disappeared before restore; aborting without stopping stack." >&2
    exit 1
  fi

  new_db="${PG_DB}_restore_$(date -u +%Y%m%d%H%M%S)_$$"
  echo "[rollback] Restoring into temporary database $new_db while the application stays online..."
  docker exec "$PG_CONTAINER" createdb -U "$PG_USER" -T template0 "$new_db"
  stage="$new_db"
  docker exec -i "$PG_CONTAINER" pg_restore --exit-on-error --no-owner --no-privileges -U "$PG_USER" -d "$stage" < "$RESTORE_DB"
  docker exec "$PG_CONTAINER" psql -X -U "$PG_USER" -d "$stage" -v ON_ERROR_STOP=1 -c "ANALYZE;" >/dev/null
  check_revision "$stage"
else
  check_revision "$PG_DB"
fi

if [[ "$NO_BUILD" == 0 ]]; then
  nas_build_target "$REPO_DIR" "$RESOLVED_COMMIT" "$BUILD_MARKER"
fi
nas_confirm_checkout "$OLD_COMMIT" "$OLD_BRANCH"
nas_require_idle "$FORCE"
guard_control_rollback --apply
echo "[rollback] Checking out commit ${RESOLVED_COMMIT:0:8} (detached HEAD)..."
NAS_GATE_SWITCHED=1
git checkout --detach "$RESOLVED_COMMIT"
if [[ -n "$RESTORE_DB" ]]; then
  stopped=1
  "${COMPOSE_CMD[@]}" stop backend-api prefect-worker-default prefect-worker-crawler
  # PostgreSQL 15 rolls both renames back together if either fails (including
  # any unexpected open client connections). Never drop the live database.
  docker exec "$PG_CONTAINER" psql -X -U "$PG_USER" -d postgres -v ON_ERROR_STOP=1 -c "
    BEGIN;
    ALTER DATABASE ${PG_DB} RENAME TO $fallback;
    ALTER DATABASE $stage RENAME TO ${PG_DB};
    COMMIT;"
  swapped=1
  echo "[rollback] Original database retained as $fallback."
  "${COMPOSE_CMD[@]}" up --no-deps --no-build --force-recreate --exit-code-from db-migrate db-migrate
  echo "[rollback] Rebuilding the jobs search index before resuming writes..."
  "${COMPOSE_CMD[@]}" run --rm --no-deps backend-api python -m scripts.reindex_meilisearch --reset
  "${COMPOSE_CMD[@]}" up --no-deps --no-build --force-recreate --exit-code-from prefect-deploy prefect-deploy
  "${COMPOSE_CMD[@]}" up -d --no-deps --no-build --force-recreate backend-api prefect-worker-default prefect-worker-crawler
  if [[ "$NO_BUILD" == 0 ]]; then
    if ! git diff --quiet "$OLD_COMMIT" "$RESOLVED_COMMIT" -- deploy/nas/Caddyfile; then
      "${COMPOSE_CMD[@]}" up -d --no-deps --no-build --force-recreate web-gateway
    else
      "${COMPOSE_CMD[@]}" up -d --no-deps --no-build web-gateway
    fi
    if git cat-file -e "${RESOLVED_COMMIT}:deploy/nas/searxng/settings.yml" 2>/dev/null && \
        ! git diff --quiet "$OLD_COMMIT" "$RESOLVED_COMMIT" -- deploy/nas/searxng/settings.yml; then
      "${COMPOSE_CMD[@]}" up -d --no-deps --no-build --force-recreate searxng
    fi
  fi
elif [[ "$NO_BUILD" == 1 ]]; then
  nas_reload_apps "${COMPOSE_CMD[@]}"
else
  "${COMPOSE_CMD[@]}" up -d --no-build
  if ! git diff --quiet "$OLD_COMMIT" "$RESOLVED_COMMIT" -- deploy/nas/Caddyfile; then
    "${COMPOSE_CMD[@]}" up -d --no-deps --no-build --force-recreate web-gateway
  fi
  if git cat-file -e "${RESOLVED_COMMIT}:deploy/nas/searxng/settings.yml" 2>/dev/null && \
      ! git diff --quiet "$OLD_COMMIT" "$RESOLVED_COMMIT" -- deploy/nas/searxng/settings.yml; then
    "${COMPOSE_CMD[@]}" up -d --no-deps --no-build --force-recreate searxng
  fi
fi

echo "[rollback] Waiting for core containers healthy and Prefect work pools READY (timeout ${HEALTH_WAIT_SECONDS}s)..."
if ! nas_wait_for_stack_ready "$HEALTH_WAIT_SECONDS" "$REPO_DIR"; then
  echo "WARNING: Timed out waiting for stack/work pools readiness; proceeding to smoke diagnostics." >&2
  "${COMPOSE_CMD[@]}" ps -a >&2 || true
  "${COMPOSE_CMD[@]}" logs --no-color --tail=25 db-migrate prefect-deploy backend-api >&2 || true
fi

echo "[rollback] Running post-rollback smoke verification..."
"${SCRIPT_DIR}/smoke.sh" --repo-dir "$REPO_DIR"

nas_finish_maintenance
# A failed attempt is never a valid rollback destination.
prior_good="$(nas_read_state_var "$STATE_FILE" LAST_GOOD_COMMIT)"
previous="$(nas_read_state_var "$STATE_FILE" PREV_COMMIT)"
if [[ -n "$prior_good" && "$prior_good" != "$RESOLVED_COMMIT" ]]; then
  previous="$prior_good"
fi
nas_write_state "$STATE_FILE" <<EOF
LAST_GOOD_COMMIT=$RESOLVED_COMMIT
PREV_COMMIT=$previous
TARGET_BRANCH=$SAVED_BRANCH
DEPLOYED_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)
EOF
rm -f "$PENDING_FILE" "$BUILD_MARKER"
echo ""
echo "[rollback] SUCCESS: Running commit ${RESOLVED_COMMIT:0:8} (detached HEAD)."
echo "[rollback] After pushing a hotfix from your dev machine, return to branch tracking with:"
echo "  ${SCRIPT_DIR}/deploy.sh --branch ${SAVED_BRANCH:-feat/platform-upgrade-2026}"
