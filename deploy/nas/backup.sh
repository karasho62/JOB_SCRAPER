#!/usr/bin/env bash
# Atomic, integrity-verified PostgreSQL backup with rolling retention for NAS.
#
# Usage:
#   deploy/nas/backup.sh [--bucket daily|pre-deploy|pre-rollback|manual] [--keep 3] [--backup-root ~/backups]

set -Eeuo pipefail
export PATH="${PATH:+${PATH}:}/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
umask 077

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/nas/_common.sh
source "${SCRIPT_DIR}/_common.sh"

BUCKET="daily"
KEEP=3
BACKUP_ROOT="${NAS_BACKUP_ROOT-$HOME/backups}"
PG_CONTAINER="${NAS_PG_CONTAINER-postgres-db}"
PG_USER="${NAS_PG_USER-admin}"
PG_DB="${NAS_PG_DB-jobsdb}"
DUMP_LOCK_WAIT_MS="${NAS_PG_DUMP_LOCK_WAIT_MS:-30000}"
DRY_RUN=0

usage() {
  cat <<'EOF'
Usage: deploy/nas/backup.sh [options]

Options:
  --bucket <name>       Backup subdirectory bucket (default: daily; e.g. daily, pre-deploy, pre-rollback, manual)
  --keep <N>            Newest dumps to retain, plus referenced recovery points (default: 3)
  --backup-root <dir>   Root directory for backups (default: $NAS_BACKUP_ROOT or ~/backups)
  --container <name>    PostgreSQL container name (default: postgres-db)
  --db-user <user>      PostgreSQL user (default: admin)
  --db-name <db>        PostgreSQL database name (default: jobsdb)
  --dry-run             Validate settings, disk space, and PostgreSQL readiness without creating directories or dumps
  -h, --help            Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --bucket)
      [[ $# -ge 2 ]] || { echo "ERROR: --bucket requires a value" >&2; exit 2; }
      BUCKET="$2"
      shift 2
      ;;
    --keep)
      [[ $# -ge 2 ]] || { echo "ERROR: --keep requires a value" >&2; exit 2; }
      KEEP="$2"
      shift 2
      ;;
    --backup-root)
      [[ $# -ge 2 && -n "$2" ]] || { echo "ERROR: --backup-root requires a non-empty value" >&2; exit 2; }
      BACKUP_ROOT="$2"
      shift 2
      ;;
    --container)
      [[ $# -ge 2 && -n "$2" ]] || { echo "ERROR: --container requires a non-empty value" >&2; exit 2; }
      PG_CONTAINER="$2"
      shift 2
      ;;
    --db-user)
      [[ $# -ge 2 && -n "$2" ]] || { echo "ERROR: --db-user requires a non-empty value" >&2; exit 2; }
      PG_USER="$2"
      shift 2
      ;;
    --db-name)
      [[ $# -ge 2 && -n "$2" ]] || { echo "ERROR: --db-name requires a non-empty value" >&2; exit 2; }
      PG_DB="$2"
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

if [[ ! "$BUCKET" =~ ^[a-zA-Z0-9_-]+$ ]]; then
  echo "ERROR: Invalid bucket name '$BUCKET' (allowed: letters, digits, _, -)" >&2
  exit 2
fi

if [[ ! "$KEEP" =~ ^[1-9][0-9]*$ ]]; then
  echo "ERROR: --keep must be a positive integer without leading zeros (got '$KEEP')" >&2
  exit 2
fi

if [[ ! "$DUMP_LOCK_WAIT_MS" =~ ^[1-9][0-9]*$ ]]; then
  echo "ERROR: NAS_PG_DUMP_LOCK_WAIT_MS must be a positive integer (got '$DUMP_LOCK_WAIT_MS')" >&2
  exit 2
fi

if [[ -z "$BACKUP_ROOT" ]]; then
  echo "ERROR: --backup-root / NAS_BACKUP_ROOT must be non-empty" >&2
  exit 2
fi

nas_validate_pg_env "$PG_CONTAINER" "$PG_USER" "$PG_DB"
nas_validate_disk_warn_min_mb

BACKUP_ROOT="$(nas_canonical_path "$BACKUP_ROOT")"
BUCKET_DIR="${BACKUP_ROOT}/${BUCKET}"

if [[ "$DRY_RUN" -eq 1 ]]; then
  disk_probe="$BACKUP_ROOT"
  while [[ ! -d "$disk_probe" && "$disk_probe" != "/" ]]; do
    disk_probe="$(dirname "$disk_probe")"
  done
  nas_report_disk_space "$disk_probe"
  if ! docker exec "$PG_CONTAINER" pg_isready -U "$PG_USER" -d "$PG_DB" >/dev/null 2>&1; then
    echo "ERROR: PostgreSQL container '$PG_CONTAINER' is not ready" >&2
    exit 1
  fi
  echo "[backup] Target bucket=${BUCKET}, keep=${KEEP}, backup_root=${BACKUP_ROOT}"
  echo "[backup] --dry-run enabled: stopping before directory creation, lock, and pg_dump."
  exit 0
fi

mkdir -p "$BUCKET_DIR"
chmod 700 "$BACKUP_ROOT" "$BUCKET_DIR"

TMP_FILE=""
cleanup() {
  if [[ -n "$TMP_FILE" && -f "$TMP_FILE" ]]; then
    rm -f "$TMP_FILE"
  fi
  nas_release_lock
}
trap cleanup EXIT
nas_setup_signal_traps

nas_acquire_lock "${BACKUP_ROOT}/.backup"
nas_report_disk_space "$BACKUP_ROOT"

if ! docker exec "$PG_CONTAINER" pg_isready -U "$PG_USER" -d "$PG_DB" >/dev/null 2>&1; then
  echo "ERROR: PostgreSQL container '$PG_CONTAINER' is not ready" >&2
  exit 1
fi

STAMP="$(date -u +%Y%m%d-%H%M%SZ)"
FINAL_NAME="${PG_DB}-${BUCKET}-${STAMP}.dump"
FINAL_FILE="${BUCKET_DIR}/${FINAL_NAME}"
if [[ -e "$FINAL_FILE" ]]; then
  seq_num=1
  while [[ -e "${BUCKET_DIR}/${PG_DB}-${BUCKET}-${STAMP}-${seq_num}-$$.dump" ]]; do
    seq_num=$((seq_num + 1))
  done
  FINAL_NAME="${PG_DB}-${BUCKET}-${STAMP}-${seq_num}-$$.dump"
  FINAL_FILE="${BUCKET_DIR}/${FINAL_NAME}"
fi
TMP_FILE="${BUCKET_DIR}/.${FINAL_NAME}.tmp.$$"

echo "[backup] Starting compressed dump of '${PG_DB}' (bucket=${BUCKET}, keep=${KEEP})..."
docker exec "$PG_CONTAINER" pg_dump --lock-wait-timeout="$DUMP_LOCK_WAIT_MS" -U "$PG_USER" -d "$PG_DB" -Fc -Z 6 > "$TMP_FILE"

if [[ ! -s "$TMP_FILE" ]]; then
  echo "ERROR: Dump file is empty; keeping previous backups untouched" >&2
  exit 1
fi

echo "[backup] Verifying archive integrity via pg_restore -l..."
if ! docker exec -i "$PG_CONTAINER" pg_restore -l < "$TMP_FILE" >/dev/null 2>&1; then
  echo "ERROR: Dump integrity check failed; keeping previous backups untouched" >&2
  exit 1
fi

chmod 600 "$TMP_FILE"
mv -f "$TMP_FILE" "$FINAL_FILE"
TMP_FILE=""

SIZE_HUMAN="$(du -h "$FINAL_FILE" | awk '{print $1}')"
echo "[backup] Verified backup saved: ${FINAL_FILE} (${SIZE_HUMAN})"

# Never rotate out a verified rollback point, an in-progress recovery point,
# or the input to an explicit restore from the pre-rollback bucket. Keep these
# in addition to the requested rolling window until their references change.
verified="$(nas_read_state_var "$BACKUP_ROOT/.deploy-state" PRE_DEPLOY_DUMP)"
pending="$(nas_read_state_var "$BACKUP_ROOT/.deploy-pending" PRE_DEPLOY_DUMP)"
restore_input="${NAS_PRESERVE_DUMP:-}"
python3 - "$FINAL_FILE" "${PG_DB}-${BUCKET}-" "$KEEP" "$verified" "$pending" "$restore_input" <<'PYTHON'
from pathlib import Path
import sys

final = Path(sys.argv[1])
prefix, keep = sys.argv[2], int(sys.argv[3])
protected = {Path(path).resolve() for path in sys.argv[4:] if path}
others = [
    path for path in final.parent.iterdir()
    if path != final and path.name.startswith(prefix) and path.suffix == ".dump"
    and not path.is_symlink() and path.is_file()
]
others.sort(key=lambda path: (path.stat().st_mtime_ns, path.name), reverse=True)
pinned = pruned = 0
for candidate in others[keep - 1:]:
    if candidate.resolve() in protected:
        pinned += 1
    else:
        candidate.unlink()
        pruned += 1
print(f"[backup] Retention check ({final.parent.name}): kept {len(others) + 1 - pruned}, "
      f"including {pinned} pinned outside the latest {keep}, pruned {pruned}")
PYTHON
echo "BACKUP_FILE=${FINAL_FILE}"
