#!/usr/bin/env bash
set -euo pipefail

# --- Configuration ---
COMPOSE_FILES="-f docker-compose.yml -f docker-compose.prod.yml"
FULL_IMAGE="${REGISTRY}/${IMAGE_NAME}:${IMAGE_TAG}"
HEALTH_URL="http://localhost:8000/health"
HEALTH_RETRIES=30
HEALTH_INTERVAL=2
# Rollback sets SKIP_MIGRATIONS=1: an older image must not run `alembic upgrade`.
SKIP_MIGRATIONS="${SKIP_MIGRATIONS:-0}"

if [ "${SKIP_MIGRATIONS}" = "1" ]; then
  echo "==> Rolling back to ${FULL_IMAGE} (migrations skipped)"
else
  echo "==> Deploying ${FULL_IMAGE}"
fi

# --- 0. Secure .env file permissions ---
if [ -f .env ]; then
  chmod 600 .env
fi

# --- 1. Login to GHCR ---
echo "==> Logging in to GHCR..."
echo "${CR_PAT}" | docker login ghcr.io -u "${CR_USER}" --password-stdin

# --- 2. Pull new image ---
echo "==> Pulling image..."
docker pull "${FULL_IMAGE}"

# --- 3. Export image ref and version for docker-compose.prod.yml ---
export APP_IMAGE="${FULL_IMAGE}"
export APP_VERSION="${IMAGE_TAG}"

# --- 4. Run migrations (with db dependency) ---
if [ "${SKIP_MIGRATIONS}" = "1" ]; then
  # Rolling the image back does not undo migrations. Report how the DB schema
  # compares with this image, but do not block the rollback on it.
  echo "==> Skipping migrations. DB revision as seen by this image:"
  if ! docker compose ${COMPOSE_FILES} run --rm app sh -c "alembic current"; then
    echo "WARNING: this image does not know the DB revision. The DB has migrations"
    echo "         newer than ${IMAGE_TAG}; the app may fail on the changed tables."
  fi
else
  # --- 4a. Back up the DB before migrating ---
  # Same script, volume and retention as the scheduled backups, so the dump
  # shows in the admin panel and goes to S3 when that is set up. `run` mounts
  # the freshly synced script; the running backup container still has the old
  # one. If the dump fails, set -e stops the deploy before any migration and
  # the current app keeps running.
  echo "==> Backing up the database before migrations..."
  docker compose ${COMPOSE_FILES} run --rm -e BACKUP_FORCE=1 backup \
    sh -c '[ -z "${BACKUP_S3_BUCKET}" ] || apk add --no-cache aws-cli >/dev/null 2>&1 || true; sh /scripts/backup-postgres.sh'

  echo "==> Running database migrations..."
  docker compose ${COMPOSE_FILES} run --rm app \
    sh -c "alembic upgrade head"
fi

# --- 5. Restart app service ---
echo "==> Restarting app service..."
docker compose ${COMPOSE_FILES} up -d --force-recreate app

# --- 6. Health check ---
echo "==> Waiting for health check..."
for i in $(seq 1 ${HEALTH_RETRIES}); do
  if docker compose ${COMPOSE_FILES} exec app \
    python -c "import urllib.request; urllib.request.urlopen('${HEALTH_URL}')" 2>/dev/null; then
    echo "==> Health check passed (attempt ${i}/${HEALTH_RETRIES})"
    break
  fi
  if [ "${i}" -eq "${HEALTH_RETRIES}" ]; then
    echo "ERROR: Health check failed after ${HEALTH_RETRIES} attempts"
    echo "==> Recent logs:"
    docker compose ${COMPOSE_FILES} logs --tail=50 app
    exit 1
  fi
  echo "    Attempt ${i}/${HEALTH_RETRIES} - waiting ${HEALTH_INTERVAL}s..."
  sleep "${HEALTH_INTERVAL}"
done

# --- 6b. Recreate the backup container ---
# The backup script is a single-file bind mount: rsync replaces the inode, so
# the running container keeps the old script. Recreate it to pick up the new
# script and create /backups/control for the admin actions.
# Compose does not see a changed file, so without --force-recreate it does nothing.
echo "==> Recreating backup service..."
docker compose ${COMPOSE_FILES} up -d --no-deps --force-recreate backup

# --- 7. Cleanup old images ---
echo "==> Cleaning up old images..."
docker image prune -f 2>/dev/null || true

if [ "${SKIP_MIGRATIONS}" = "1" ]; then
  echo "==> Rollback complete: ${FULL_IMAGE}"
else
  echo "==> Deploy complete: ${FULL_IMAGE}"
fi
