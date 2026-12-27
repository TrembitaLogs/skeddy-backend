#!/usr/bin/env bash
# Import credit balances from the old MySQL database into legacy_credits.
#
# Usage:
#   LEGACY_MYSQL_CMD="ssh <old-db-host> mysql <database>" \
#   PSQL_CMD="ssh <app-host> docker exec -i skeddy-db psql -U skeddy -d skeddy" \
#   bash scripts/import_legacy_credits_prod.sh
#
# LEGACY_MYSQL_CMD runs over SSH, so the data is encrypted on the way and no
# password is passed here. PSQL_CMD defaults to the container on this host.
#
# Old users who only ever had gifted credits get balance 0: they receive the new
# registration bonus instead. The row stays, so their restore still finds a match.
#
# Safe to re-run: skips already claimed records.
set -euo pipefail
umask 077

: "${LEGACY_MYSQL_CMD:?Set LEGACY_MYSQL_CMD}"
PSQL_CMD="${PSQL_CMD:-docker exec -i skeddy-db psql -U skeddy -d skeddy}"

DATA_FILE="$(mktemp)"
trap 'rm -f "$DATA_FILE"' EXIT

echo "==> Exporting from MySQL..."
# A payment or a positive manual correction keeps the balance. Accounts opened
# before 2021 got their gift as such a correction and earlier purchases are not on
# record, so they keep it too.
$LEGACY_MYSQL_CMD --default-character-set=utf8mb4 --batch --skip-column-names > "$DATA_FILE" <<'SQL'
SET SESSION TRANSACTION READ ONLY;
SELECT u.id, TRIM(u.phone_number), TRIM(u.license_number),
       IFNULL(TRIM(p.name), ''), IFNULL(TRIM(p.public_email), ''),
       IF(IFNULL(ub.balance, 0) > 0 AND NOT EXISTS (
            SELECT 1 FROM billing b
            WHERE b.user_id = u.id
              AND (b.event_name = 'Payment'
                   OR (b.event_name = 'BillingCorrection' AND b.balance > 0))
          ), 0, IFNULL(ub.balance, 0))
FROM user u
LEFT JOIN profile p ON u.id = p.user_id
LEFT JOIN user_balance ub ON u.id = ub.user_id
WHERE TRIM(u.phone_number) != '' AND TRIM(u.license_number) != '';
SQL

ROWS=$(wc -l < "$DATA_FILE" | tr -d ' ')
echo "==> Exported ${ROWS} rows"
if [ "$ROWS" -eq 0 ]; then
  echo "ERROR: nothing exported, legacy_credits is not changed" >&2
  exit 1
fi

echo "==> Importing into legacy_credits..."
# One transaction (-1), so a failure leaves the table as it was.
{
  cat <<'SQL'
CREATE TEMP TABLE _staging (
  old_user_id INTEGER,
  phone_number VARCHAR(20),
  license_number VARCHAR(50),
  name VARCHAR(255),
  email VARCHAR(255),
  balance INTEGER
);
COPY _staging FROM STDIN;
SQL
  cat "$DATA_FILE"
  cat <<'SQL'
\.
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
       NULLIF(name, ''), NULLIF(email, ''), balance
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
-- An account moved from another stack may have restored its credits there.
UPDATE legacy_credits lc SET balance = 0, claimed_at = now()
FROM users u
JOIN credit_transactions t ON t.user_id = u.id AND t.type = 'LEGACY_IMPORT'
WHERE lc.old_user_id = u.legacy_user_id AND lc.claimed_at IS NULL;
SELECT count(*) AS total,
       count(*) FILTER (WHERE claimed_at IS NOT NULL) AS claimed,
       count(*) FILTER (WHERE claimed_at IS NULL AND balance > 0) AS available,
       sum(balance) FILTER (WHERE claimed_at IS NULL AND balance > 0) AS available_credits
FROM legacy_credits;
SQL
} | $PSQL_CMD -X -1 -v ON_ERROR_STOP=1

echo "==> Done"
