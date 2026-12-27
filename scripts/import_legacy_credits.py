#!/usr/bin/env python3
"""Import legacy credit balances from the old MySQL database into legacy_credits table.

Re-runnable: uses ON CONFLICT to update existing records (matched by phone+license).
Skips rows with empty phone_number or license_number.

Usage:
    uv run python scripts/import_legacy_credits.py [--dry-run]

Requires: pymysql (install with: uv add --dev pymysql)

Environment variables (only DATABASE_URL is also read from .env):
    DATABASE_URL          — new Skeddy PostgreSQL (already in .env)
    LEGACY_MYSQL_HOST     — local end of an SSH tunnel to the old MySQL server
                            (default: 127.0.0.1; other hosts are refused)
    LEGACY_MYSQL_PORT     — old MySQL port     (default: 3306)
    LEGACY_MYSQL_USER     — old MySQL user     (default: skeddy)
    LEGACY_MYSQL_PASSWORD — old MySQL password
    LEGACY_MYSQL_DB       — old MySQL database (default: beta_skeddy)
"""

from __future__ import annotations

import argparse
import os
import sys
import uuid
from pathlib import Path

# Ensure project root is on sys.path so `app` package is importable
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pymysql
from sqlalchemy import Connection, create_engine, text

from app.config import settings

# ---------------------------------------------------------------------------
# Old MySQL connection settings
# ---------------------------------------------------------------------------
MYSQL_HOST = os.getenv("LEGACY_MYSQL_HOST", "127.0.0.1")
MYSQL_PORT = int(os.getenv("LEGACY_MYSQL_PORT", "3306"))
MYSQL_USER = os.getenv("LEGACY_MYSQL_USER", "skeddy")
MYSQL_PASSWORD = os.getenv("LEGACY_MYSQL_PASSWORD", "")
MYSQL_DB = os.getenv("LEGACY_MYSQL_DB", "beta_skeddy")

# Gifted credits only (no payment, no positive manual correction): balance 0, as in
# import_legacy_credits_prod.sh, which explains the rule.
MYSQL_QUERY = """
    SELECT u.id, u.phone_number, u.license_number, p.name, p.public_email,
           IF(ub.balance > 0 AND NOT EXISTS (
                SELECT 1 FROM billing b
                WHERE b.user_id = u.id
                  AND (b.event_name = 'Payment'
                       OR (b.event_name = 'BillingCorrection' AND b.balance > 0))
              ), 0, ub.balance) AS balance
    FROM user u
    LEFT JOIN profile p ON u.id = p.user_id
    LEFT JOIN user_balance ub ON u.id = ub.user_id
"""

# ---------------------------------------------------------------------------
# PostgreSQL upsert
# ---------------------------------------------------------------------------
# Two imports at once could each insert a row for the same old user. The same lock
# is in import_legacy_credits_prod.sh.
PG_LOCK = text("SELECT pg_advisory_xact_lock(hashtext('legacy_credits_import'))")

# One row per old user. Earlier imports could leave an unclaimed row next to a
# claimed one: drop it, or the credits could be claimed twice.
PG_DELETE_CLAIMED = text("""
    DELETE FROM legacy_credits lc USING legacy_credits claimed
    WHERE claimed.old_user_id = lc.old_user_id
      AND claimed.claimed_at IS NOT NULL AND lc.claimed_at IS NULL
""")

# The phone or license changed since the last import: drop the unclaimed old row.
PG_DELETE_MOVED = text("""
    DELETE FROM legacy_credits
    WHERE old_user_id = :old_user_id AND claimed_at IS NULL
      AND (phone_number, license_number) IS DISTINCT FROM
          (CAST(:phone_number AS varchar), CAST(:license_number AS varchar))
""")

PG_UPSERT = text("""
    INSERT INTO legacy_credits (id, old_user_id, phone_number, license_number, name, email, balance)
    SELECT CAST(:id AS uuid), CAST(:old_user_id AS integer), CAST(:phone_number AS varchar),
           CAST(:license_number AS varchar), CAST(:name AS varchar), CAST(:email AS varchar),
           CAST(:balance AS integer)
    WHERE NOT EXISTS (
        SELECT 1 FROM legacy_credits
        WHERE old_user_id = CAST(:old_user_id AS integer) AND claimed_at IS NOT NULL
    )
    ON CONFLICT (phone_number, license_number)
    DO UPDATE SET
        old_user_id = EXCLUDED.old_user_id,
        balance = EXCLUDED.balance,
        name    = EXCLUDED.name,
        email   = EXCLUDED.email
    WHERE legacy_credits.claimed_at IS NULL
""")

BATCH_SIZE = 1000


def fetch_from_mysql() -> list[dict]:
    """Fetch all user credit data from the old MySQL database."""
    conn = pymysql.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DB,
        cursorclass=pymysql.cursors.DictCursor,
        charset="utf8mb4",
    )
    try:
        with conn.cursor() as cur:
            cur.execute(MYSQL_QUERY)
            rows = cur.fetchall()
    finally:
        conn.close()

    print(f"Fetched {len(rows)} rows from MySQL")
    return rows


def sync_pg_url() -> str:
    """Convert async DATABASE_URL to synchronous for this one-off script."""
    url = settings.DATABASE_URL
    return url.replace("postgresql+asyncpg://", "postgresql+psycopg2://", 1)


def write_rows(conn: Connection, prepared: list[dict]) -> None:
    """Replace the unclaimed rows of the given old users, in the caller's transaction."""
    batches = [prepared[i : i + BATCH_SIZE] for i in range(0, len(prepared), BATCH_SIZE)]
    conn.execute(PG_LOCK)
    conn.execute(PG_DELETE_CLAIMED)
    # Every delete before the first insert: a later batch must not delete a row
    # whose phone and license an earlier batch gave to another user.
    for batch in batches:
        conn.execute(PG_DELETE_MOVED, batch)
    inserted = 0
    for batch in batches:
        conn.execute(PG_UPSERT, batch)
        inserted += len(batch)
        print(f"  upserted {inserted}/{len(prepared)}...")


def import_to_postgres(rows: list[dict], *, dry_run: bool = False) -> None:
    """Upsert legacy credit rows into PostgreSQL."""
    engine = create_engine(sync_pg_url())

    skipped = 0
    prepared = []

    for row in rows:
        phone = (row.get("phone_number") or "").strip()
        license_num = (row.get("license_number") or "").strip()

        if not phone or not license_num:
            skipped += 1
            continue

        prepared.append(
            {
                "id": str(uuid.uuid4()),
                "old_user_id": row["id"],
                "phone_number": phone,
                "license_number": license_num,
                "name": (row.get("name") or "").strip() or None,
                "email": (row.get("public_email") or "").strip() or None,
                "balance": row.get("balance") or 0,
            }
        )

    print(f"Prepared {len(prepared)} rows, skipped {skipped} (missing phone/license)")

    if dry_run:
        print("[DRY RUN] No changes written to PostgreSQL")
        for r in prepared[:5]:
            print(
                f"  sample: {r['phone_number']} / {r['license_number']} — balance={r['balance']}"
            )
        return

    with engine.begin() as conn:
        write_rows(conn, prepared)

    print(f"Done. {len(prepared)} rows upserted into legacy_credits")


def main() -> None:
    parser = argparse.ArgumentParser(description="Import legacy credits from old MySQL DB")
    parser.add_argument(
        "--dry-run", action="store_true", help="Fetch and validate without writing"
    )
    args = parser.parse_args()

    if not MYSQL_PASSWORD:
        print("ERROR: LEGACY_MYSQL_PASSWORD is not set", file=sys.stderr)
        sys.exit(1)

    # PyMySQL silently continues without TLS when the server does not offer it, so
    # only an SSH tunnel protects the personal data on the way.
    if MYSQL_HOST not in ("localhost", "127.0.0.1"):
        print("ERROR: open an SSH tunnel and use LEGACY_MYSQL_HOST=127.0.0.1", file=sys.stderr)
        sys.exit(1)

    rows = fetch_from_mysql()
    import_to_postgres(rows, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
