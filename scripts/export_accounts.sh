#!/usr/bin/env bash
# Export chosen accounts as one SQL file, to load them into another stack.
#
# Usage:
#   (umask 077; bash scripts/export_accounts.sh emails.txt > accounts.sql)
#   docker exec -i skeddy-db psql -X -1 -v ON_ERROR_STOP=1 -U skeddy -d skeddy < accounts.sql
#
# emails.txt holds one address per line. Only reads the source database; override
# PSQL_CMD when it is not the container on this host. Both databases must be on
# the same migration.
#
# Moves the account with its password hash, balance, credit history, purchases,
# search settings and the claim of the registration bonus. Does not move sessions,
# the push token or paired devices (they belong to the source stack), nor rides.
# The search is exported as stopped: it cannot run without a paired device.
#
# accounts.sql holds personal data and password hashes: delete it after the import.
set -euo pipefail

EMAILS_FILE="${1:?Usage: export_accounts.sh emails.txt > accounts.sql}"
PSQL_CMD="${PSQL_CMD:-docker exec -i skeddy-db psql -U skeddy -d skeddy}"

EMAILS=""
MAILBOXES=""  # as mailbox_address in email_service: the key of the bonus claim
EXPECTED=0
while IFS= read -r email || [ -n "$email" ]; do
  email="$(printf '%s' "$email" | sed 's/^[[:space:]]*//; s/[[:space:]]*$//' |
    tr '[:upper:]' '[:lower:]')"
  [ -z "$email" ] && continue
  # Also keeps quotes out of the SQL below
  if ! [[ "$email" =~ ^[a-z0-9._%+-]+@[a-z0-9.-]+$ ]]; then
    echo "ERROR: line $((EXPECTED + 1)) is not an email address" >&2
    exit 1
  fi
  EMAILS="${EMAILS:+$EMAILS,}'$email'"
  local_part="${email%@*}"
  local_part="${local_part%%+*}"
  domain="${email##*@}"
  case "$domain" in
    gmail.com | googlemail.com) local_part="${local_part//./}" domain="gmail.com" ;;
  esac
  MAILBOXES="${MAILBOXES:+$MAILBOXES,}'$local_part@$domain'"
  EXPECTED=$((EXPECTED + 1))
done < "$EMAILS_FILE"
[ "$EXPECTED" -gt 0 ] || { echo "ERROR: no addresses in the file" >&2; exit 1; }

query() { $PSQL_CMD -X -q -At -v ON_ERROR_STOP=1; }

IDS="SELECT id FROM users WHERE email IN ($EMAILS)"
# The count is checked in the same snapshot that is exported.
SQL="BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
DO \$\$
DECLARE found integer := (SELECT count(*) FROM users WHERE email IN ($EMAILS));
BEGIN
  IF found <> $EXPECTED THEN
    RAISE EXCEPTION '$EXPECTED addresses listed, % accounts found', found;
  END IF;
END
\$\$;"
add_table() {
  local table=$1 where=$2 cols values
  cols=$(query <<< "SELECT string_agg(quote_ident(column_name), ', ' ORDER BY ordinal_position)
    FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = '$table' AND column_name <> 'fcm_token';")
  values=$cols
  [ "$table" = search_status ] && values="${cols/is_active/false}"
  SQL+="
SELECT 'COPY $table ($cols) FROM stdin;';
COPY (SELECT $values FROM $table WHERE $where) TO STDOUT;
SELECT '\\.';"
}
add_table users "id IN ($IDS)"
for table in credit_balances credit_transactions purchase_orders search_filters search_status; do
  add_table "$table" "user_id IN ($IDS)"
done
# The mailbox key and the plain-address key used before it
add_table registration_bonus_claims "email_hash IN (
  SELECT encode(sha256(convert_to(k, 'UTF8')), 'hex') FROM unnest(ARRAY[$EMAILS,$MAILBOXES]) AS k)"
SQL+="
COMMIT;"

query <<< "$SQL"
echo "==> Exported $EXPECTED accounts" >&2
