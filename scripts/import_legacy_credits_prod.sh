#!/usr/bin/env bash
# Re-import legacy credits from old MySQL into production PostgreSQL.
# Run on the production server: bash scripts/import_legacy_credits_prod.sh
#
# Safe to re-run: uses ON CONFLICT and skips already claimed records.
set -euo pipefail

MYSQL_HOST="${LEGACY_MYSQL_HOST:-10.136.12.30}"
MYSQL_PORT="${LEGACY_MYSQL_PORT:-3306}"
MYSQL_USER="${LEGACY_MYSQL_USER:?Set LEGACY_MYSQL_USER}"
MYSQL_PASS="${LEGACY_MYSQL_PASS:?Set LEGACY_MYSQL_PASS}"
MYSQL_DB="${LEGACY_MYSQL_DB:-beta_skeddy}"

TSV_FILE="/tmp/legacy_credits_export.tsv"

echo "==> Exporting from MySQL ${MYSQL_HOST}:${MYSQL_PORT}/${MYSQL_DB}..."
mysql -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" -p"$MYSQL_PASS" "$MYSQL_DB" \
  --batch --skip-column-names -e "
    SELECT u.id, u.phone_number, u.license_number,
           IFNULL(NULLIF(TRIM(p.name),''), '\\\\N'),
           IFNULL(NULLIF(TRIM(p.public_email),''), '\\\\N'),
           IFNULL(ub.balance, 0)
    FROM user u
    LEFT JOIN profile p ON u.id = p.user_id
    LEFT JOIN user_balance ub ON u.id = ub.user_id
    WHERE u.phone_number IS NOT NULL AND u.phone_number != ''
      AND u.license_number IS NOT NULL AND u.license_number != ''
  " 2>/dev/null > "$TSV_FILE"

ROWS=$(wc -l < "$TSV_FILE")
echo "==> Exported ${ROWS} rows"

echo "==> Copying into PostgreSQL container..."
docker cp "$TSV_FILE" skeddy-db:/tmp/legacy.tsv

echo "==> Importing into legacy_credits..."
# One transaction (psql -c), so a failure leaves the table as it was.
docker exec skeddy-db psql -v ON_ERROR_STOP=1 -U skeddy -d skeddy -c "
CREATE TEMP TABLE _staging (
  old_user_id INTEGER,
  phone_number VARCHAR(20),
  license_number VARCHAR(50),
  name VARCHAR(255),
  email VARCHAR(255),
  balance INTEGER
);
COPY _staging FROM '/tmp/legacy.tsv' WITH (FORMAT text, NULL '\N');
-- Two imports at once could each insert a row for the same old user. The same lock
-- is in import_legacy_credits.py.
SELECT pg_advisory_xact_lock(hashtext('legacy_credits_import'));
-- One row per old user. Earlier imports could leave an unclaimed row next to a
-- claimed one: drop it, or the credits could be claimed twice.
DELETE FROM legacy_credits lc USING legacy_credits claimed
WHERE claimed.old_user_id = lc.old_user_id
  AND claimed.claimed_at IS NOT NULL AND lc.claimed_at IS NULL;
-- The phone or license changed since the last import: drop the unclaimed old row.
DELETE FROM legacy_credits lc USING _staging s
WHERE lc.old_user_id = s.old_user_id AND lc.claimed_at IS NULL
  AND (lc.phone_number, lc.license_number) IS DISTINCT FROM (s.phone_number, s.license_number);
INSERT INTO legacy_credits (id, old_user_id, phone_number, license_number, name, email, balance)
SELECT gen_random_uuid(), old_user_id, phone_number, license_number,
       NULLIF(name, '\N'), NULLIF(email, '\N'), balance
FROM _staging s
WHERE NOT EXISTS (
  SELECT 1 FROM legacy_credits lc
  WHERE lc.old_user_id = s.old_user_id AND lc.claimed_at IS NOT NULL
)
ON CONFLICT (phone_number, license_number)
DO UPDATE SET
  old_user_id = EXCLUDED.old_user_id,
  balance = EXCLUDED.balance,
  name = EXCLUDED.name,
  email = EXCLUDED.email
WHERE legacy_credits.claimed_at IS NULL;
SELECT count(*) AS total,
       count(*) FILTER (WHERE claimed_at IS NOT NULL) AS claimed,
       count(*) FILTER (WHERE claimed_at IS NULL AND balance > 0) AS available
FROM legacy_credits;
"

rm -f "$TSV_FILE"
echo "==> Done"
