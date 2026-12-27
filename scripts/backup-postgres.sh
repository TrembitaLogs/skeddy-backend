#!/bin/sh
# PostgreSQL backup script for Skeddy
# Runs via cron every 30 minutes in the backup Docker container.
# The script checks whether enough time has passed since the last backup
# (configurable interval) or whether a manual trigger file exists.
#
# Required env vars: PGPASSWORD
# Optional env vars: BACKUP_DIR, BACKUP_RETENTION_DAYS, POSTGRES_HOST,
#   POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, BACKUP_S3_BUCKET,
#   BACKUP_S3_PREFIX, BACKUP_S3_ENDPOINT, BACKUP_INTERVAL_HOURS,
#   BACKUP_FORCE (1 = back up now, ignoring the interval; deploy.sh uses it)

set -eu

# Backups contain credentials and PII. Keep dumps root-only; the status file
# is explicitly made readable for the admin panel after each write.
umask 077

# Configuration from environment variables (with defaults)
BACKUP_DIR="${BACKUP_DIR:-/backups}"
CONTROL_DIR="${BACKUP_DIR}/control"
BACKUP_RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-30}"
POSTGRES_HOST="${POSTGRES_HOST:-db}"
POSTGRES_PORT="${POSTGRES_PORT:-5432}"
POSTGRES_DB="${POSTGRES_DB:-skeddy}"
POSTGRES_USER="${POSTGRES_USER:-skeddy}"
BACKUP_S3_BUCKET="${BACKUP_S3_BUCKET:-}"
BACKUP_S3_PREFIX="${BACKUP_S3_PREFIX:-backups}"
BACKUP_S3_ENDPOINT="${BACKUP_S3_ENDPOINT:-}"

# Interval configuration: read from config file, fallback to env var, default 24h
CONFIG_FILE="${CONTROL_DIR}/.backup_config.json"
STATUS_FILE="${BACKUP_DIR}/.last_backup_status"
TRIGGER_FILE="${CONTROL_DIR}/.trigger_backup"
DEFAULT_INTERVAL_HOURS="${BACKUP_INTERVAL_HOURS:-24}"

log() {
    echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] BACKUP: $1"
}

s3() {
    if [ -n "${BACKUP_S3_ENDPOINT}" ]; then
        aws --endpoint-url "${BACKUP_S3_ENDPOINT}" "$@"
    else
        aws "$@"
    fi
}

# Prints "name size" for each dump in S3. Fails if S3 does not answer.
list_remote() {
    LISTING=$(s3 s3api list-objects-v2 --bucket "${BACKUP_S3_BUCKET}" \
        --prefix "${BACKUP_S3_PREFIX}/skeddy_backup_" \
        --query 'Contents[].[Key,Size]' --output text) || return 1
    printf '%s\n' "${LISTING}" | sed 's#^.*/##' | tr '\t' ' '
}

dump_date() {
    echo "$1" | sed -n 's/^skeddy_backup_\([0-9]\{8\}\)_.*/\1/p'
}

# Prints the local dumps within the retention period that S3 lacks or holds
# with another size.
missing_in_s3() {
    REMOTE=$(list_remote) || return 1
    for f in "${BACKUP_DIR}"/skeddy_backup_*.dump; do
        [ -f "$f" ] || continue
        NAME=$(basename "$f")
        FILE_DATE=$(dump_date "${NAME}")
        [ -n "${FILE_DATE}" ] && [ "${FILE_DATE}" -ge "${CUTOFF_DATE}" ] || continue
        printf '%s\n' "${REMOTE}" | grep -qxF "${NAME} $(stat -c %s "$f")" || echo "${NAME}"
    done
}

# Uploads what S3 lacks, also from earlier runs, and checks that it is there.
# Fails if S3 does not hold the dump given as "name size", even if the local copy
# is gone. Old remote dumps are deleted only after all checks.
sync_to_s3() {
    if ! command -v aws >/dev/null 2>&1; then
        log "WARNING: S3 upload failed: aws CLI is not available"
        return 1
    fi
    CUTOFF_DATE=$(date -u -d "@$(($(date +%s) - BACKUP_RETENTION_DAYS * 86400))" +"%Y%m%d")

    if ! MISSING=$(missing_in_s3); then
        log "WARNING: S3 upload failed: cannot list the bucket"
        return 1
    fi
    # One bad file must not keep the others out of S3
    for NAME in ${MISSING}; do
        log "Uploading to S3: ${NAME}"
        s3 s3 cp --only-show-errors "${BACKUP_DIR}/${NAME}" \
            "s3://${BACKUP_S3_BUCKET}/${BACKUP_S3_PREFIX}/${NAME}" ||
            log "WARNING: S3 upload failed: ${NAME}"
    done
    if ! MISSING=$(missing_in_s3) || [ -n "${MISSING}" ]; then
        log "WARNING: S3 upload failed: not in the bucket after the upload: $(echo "${MISSING}" | tr '\n' ' ')"
        return 1
    fi
    if ! list_remote | grep -qxF "$1"; then
        log "WARNING: S3 upload failed: the last backup is not in the bucket: $1"
        return 1
    fi
    log "S3 has all local backups"

    list_remote | while read -r NAME _; do
        FILE_DATE=$(dump_date "${NAME}")
        if [ -n "${FILE_DATE}" ] && [ "${FILE_DATE}" -lt "${CUTOFF_DATE}" ]; then
            log "Deleting old remote backup: ${NAME}"
            s3 s3 rm --only-show-errors \
                "s3://${BACKUP_S3_BUCKET}/${BACKUP_S3_PREFIX}/${NAME}" || true
        fi
    done
}

mkdir -p "${BACKUP_DIR}" "${CONTROL_DIR}"
# The app (uid 999) writes the trigger/config files; keep backup dumps root-owned.
chown 999:999 "${CONTROL_DIR}" 2>/dev/null || true
chmod 750 "${CONTROL_DIR}" 2>/dev/null || true

# Read interval from config file (JSON: {"interval_hours": N, "retention_days": N})
INTERVAL_HOURS="${DEFAULT_INTERVAL_HOURS}"
if [ -f "${CONFIG_FILE}" ]; then
    # Parse interval_hours from JSON config
    PARSED_INTERVAL=$(sed -n 's/.*"interval_hours"[[:space:]]*:[[:space:]]*\([0-9]*\).*/\1/p' "${CONFIG_FILE}")
    if [ -n "${PARSED_INTERVAL}" ] && [ "${PARSED_INTERVAL}" -gt 0 ] 2>/dev/null; then
        INTERVAL_HOURS="${PARSED_INTERVAL}"
    fi
    # Parse retention_days from JSON config
    PARSED_RETENTION=$(sed -n 's/.*"retention_days"[[:space:]]*:[[:space:]]*\([0-9]*\).*/\1/p' "${CONFIG_FILE}")
    if [ -n "${PARSED_RETENTION}" ] && [ "${PARSED_RETENTION}" -gt 0 ] 2>/dev/null; then
        BACKUP_RETENTION_DAYS="${PARSED_RETENTION}"
    fi
fi

INTERVAL_SECONDS=$((INTERVAL_HOURS * 3600))

# Check if manual trigger exists
TRIGGERED=false
if [ -f "${TRIGGER_FILE}" ]; then
    log "Manual trigger detected — starting backup"
    rm -f "${TRIGGER_FILE}"
    TRIGGERED=true
elif [ "${BACKUP_FORCE:-0}" = "1" ]; then
    log "Forced backup requested — starting backup"
    TRIGGERED=true
fi

# Check interval since last backup (skip check if manually triggered)
if [ "${TRIGGERED}" = "false" ]; then
    if [ -f "${STATUS_FILE}" ]; then
        LAST_TIMESTAMP=$(sed -n 's/.*"timestamp"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "${STATUS_FILE}")
        if [ -n "${LAST_TIMESTAMP}" ]; then
            # Convert timestamp (YYYYMMDD_HHMMSS) to epoch
            LAST_YEAR=$(echo "${LAST_TIMESTAMP}" | cut -c1-4)
            LAST_MONTH=$(echo "${LAST_TIMESTAMP}" | cut -c5-6)
            LAST_DAY=$(echo "${LAST_TIMESTAMP}" | cut -c7-8)
            LAST_HOUR=$(echo "${LAST_TIMESTAMP}" | cut -c10-11)
            LAST_MIN=$(echo "${LAST_TIMESTAMP}" | cut -c12-13)
            LAST_SEC=$(echo "${LAST_TIMESTAMP}" | cut -c14-15)
            LAST_EPOCH=$(date -u -d "${LAST_YEAR}-${LAST_MONTH}-${LAST_DAY} ${LAST_HOUR}:${LAST_MIN}:${LAST_SEC}" +%s 2>/dev/null || echo "0")
            NOW_EPOCH=$(date +%s)
            ELAPSED=$((NOW_EPOCH - LAST_EPOCH))
            if [ "${ELAPSED}" -lt "${INTERVAL_SECONDS}" ]; then
                # The last dump is good but did not reach S3: try again on each run
                LAST_DUMP=$(sed -n 's/.*"file":"\([^"]*\)","size":\([0-9]*\),.*"error":"S3 .*/\1 \2/p' "${STATUS_FILE}")
                if [ -n "${LAST_DUMP}" ] && sync_to_s3 "${LAST_DUMP}"; then
                    STATUS=$(sed 's/"status":"error"/"status":"ok"/; s/,"error":"[^"]*"//' "${STATUS_FILE}")
                    printf '%s\n' "${STATUS}" > "${STATUS_FILE}"
                fi
                REMAINING=$(( (INTERVAL_SECONDS - ELAPSED) / 60 ))
                log "Skipping: last backup ${ELAPSED}s ago, next in ~${REMAINING}m (interval=${INTERVAL_HOURS}h)"
                exit 0
            fi
        fi
    fi
fi

# Proceed with backup
TIMESTAMP=$(date -u +"%Y%m%d_%H%M%S")
BACKUP_FILE="${BACKUP_DIR}/skeddy_backup_${TIMESTAMP}.dump"

log "Starting PostgreSQL backup..."
START_TIME=$(date +%s)

# Run pg_dump with custom format (compressed, supports selective restore).
# The dump gets its name only when it is complete: another run, or a run after an
# interrupted one, must not upload a part of it.
if pg_dump \
    --host="${POSTGRES_HOST}" \
    --port="${POSTGRES_PORT}" \
    --username="${POSTGRES_USER}" \
    --dbname="${POSTGRES_DB}" \
    --format=custom \
    --file="${BACKUP_FILE}.tmp" && mv "${BACKUP_FILE}.tmp" "${BACKUP_FILE}"; then

    END_TIME=$(date +%s)
    DURATION=$((END_TIME - START_TIME))
    BACKUP_SIZE=$(stat -c %s "${BACKUP_FILE}" 2>/dev/null || echo "0")

    log "Backup completed: file=$(basename "${BACKUP_FILE}") size=${BACKUP_SIZE} bytes duration=${DURATION}s"

    # The local dump is good without S3, so the script does not exit with an error.
    # A later run finds the error text that starts with "S3 " and tries again.
    STATUS=ok
    S3_ERROR=""
    if [ -n "${BACKUP_S3_BUCKET}" ] && ! sync_to_s3 "$(basename "${BACKUP_FILE}") ${BACKUP_SIZE}"; then
        STATUS=error
        S3_ERROR=',"error":"S3 upload failed, some backups are only on the server"'
    fi
    printf '{"status":"%s","timestamp":"%s","file":"%s","size":%s,"duration":%s%s}\n' \
        "${STATUS}" "${TIMESTAMP}" "$(basename "${BACKUP_FILE}")" "${BACKUP_SIZE}" "${DURATION}" \
        "${S3_ERROR}" > "${STATUS_FILE}"
    chmod 644 "${STATUS_FILE}" 2>/dev/null || true
else
    EXIT_CODE=$?
    # Clean up partial backup file
    rm -f "${BACKUP_FILE}.tmp"
    log "ERROR: pg_dump failed with exit code ${EXIT_CODE}"
    printf '{"status":"error","timestamp":"%s","error":"pg_dump failed with exit code %s"}\n' \
        "${TIMESTAMP}" "${EXIT_CODE}" > "${STATUS_FILE}"
    chmod 644 "${STATUS_FILE}" 2>/dev/null || true
    exit 1
fi

# Apply local retention policy — delete backups older than BACKUP_RETENTION_DAYS
log "Applying local retention policy: removing backups older than ${BACKUP_RETENTION_DAYS} days"
DELETED_COUNT=0
for f in $(find "${BACKUP_DIR}" -name "skeddy_backup_*.dump" -type f -mtime +"${BACKUP_RETENTION_DAYS}"); do
    rm -f "$f"
    DELETED_COUNT=$((DELETED_COUNT + 1))
    log "Deleted old backup: $(basename "$f")"
done
# Parts of dumps that were interrupted
find "${BACKUP_DIR}" -name "skeddy_backup_*.dump.tmp" -type f -mmin +1440 -exec rm -f {} +
REMAINING=$(find "${BACKUP_DIR}" -name "skeddy_backup_*.dump" -type f | wc -l)
log "Retention: deleted=${DELETED_COUNT} remaining=${REMAINING}"

log "Backup process completed"
