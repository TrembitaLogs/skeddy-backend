"""Tests for the registration_bonus_claims migration.

1. Upgrade backfills a claim for every live account that already got the bonus,
   with the same key the app computes (claims are not added for other accounts).
2. Downgrade drops the table.
3. The next migration lowercases stored emails and enforces it with a CHECK.
"""

import asyncio
import os
import subprocess
import sys
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.services.credit_service import bonus_claim_key
from tests.conftest import TEST_DATABASE_URL

BACKEND_DIR = str(Path(__file__).resolve().parents[2])
PRIOR_REVISION = "1f5a013c9ea1"


def _run_alembic(*args: str) -> None:
    env = os.environ.copy()
    env["DATABASE_URL"] = TEST_DATABASE_URL
    result = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=BACKEND_DIR,
        capture_output=True,
        text=True,
        env=env,
    )
    if result.returncode != 0:
        raise RuntimeError(f"alembic {' '.join(args)} failed:\n{result.stdout}\n{result.stderr}")


def _sql(query: str) -> list:
    async def run():
        engine = create_async_engine(TEST_DATABASE_URL)
        try:
            async with engine.begin() as conn:
                result = await conn.execute(text(query))
                return result.fetchall() if result.returns_rows else []
        finally:
            await engine.dispose()

    return asyncio.run(run())


@pytest.fixture(scope="module", autouse=True)
def clean_db():
    _sql("DROP SCHEMA public CASCADE")
    _sql("CREATE SCHEMA public")
    yield
    _sql("DROP SCHEMA public CASCADE")
    _sql("CREATE SCHEMA public")
    from app.database import Base
    from tests.conftest import _test_engine

    async def _restore():
        async with _test_engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    asyncio.run(_restore())


def test_upgrade_backfills_claims_for_bonus_holders():
    _run_alembic("upgrade", PRIOR_REVISION)
    _sql(
        """
        INSERT INTO users (id, email, password_hash, email_verified)
        VALUES ('00000000-0000-0000-0000-000000000001', 'Bonus.Holder@Example.com', 'x', true),
               ('00000000-0000-0000-0000-000000000002', 'no.bonus@example.com', 'x', true)
        """
    )
    _sql(
        """
        INSERT INTO credit_transactions (id, user_id, type, amount, balance_after)
        VALUES (gen_random_uuid(), '00000000-0000-0000-0000-000000000001',
                'REGISTRATION_BONUS', 10, 10),
               (gen_random_uuid(), '00000000-0000-0000-0000-000000000002',
                'PURCHASE', 10, 10)
        """
    )

    _run_alembic("upgrade", "head")

    claims = {row[0] for row in _sql("SELECT email_hash FROM registration_bonus_claims")}
    assert claims == {bonus_claim_key("Bonus.Holder@Example.com")}


def test_downgrade_drops_table():
    _run_alembic("downgrade", PRIOR_REVISION)

    rows = _sql("SELECT to_regclass('public.registration_bonus_claims')")
    assert rows[0][0] is None


def test_lowercase_email_migration():
    _run_alembic("upgrade", "2b7c4d9e1f30")
    _sql(
        "INSERT INTO users (id, email, password_hash, email_verified) VALUES "
        "('00000000-0000-0000-0000-000000000003', 'Mixed.Case@Example.com', 'x', true)"
    )

    _run_alembic("upgrade", "head")

    rows = _sql("SELECT email FROM users WHERE id = '00000000-0000-0000-0000-000000000003'")
    assert rows[0][0] == "mixed.case@example.com"
    with pytest.raises(Exception, match="ck_users_email_lowercase"):
        _sql(
            "INSERT INTO users (id, email, password_hash, email_verified) VALUES "
            "(gen_random_uuid(), 'Upper@example.com', 'x', true)"
        )
    _run_alembic("downgrade", "2b7c4d9e1f30")


def test_lowercase_migration_names_case_duplicates():
    _run_alembic("upgrade", "2b7c4d9e1f30")
    _sql("DELETE FROM users")
    _sql(
        "INSERT INTO users (id, email, password_hash, email_verified) VALUES "
        "('00000000-0000-0000-0000-00000000000a', 'Twin@example.com', 'x', true), "
        "('00000000-0000-0000-0000-00000000000b', 'twin@example.com', 'x', true)"
    )

    with pytest.raises(RuntimeError) as failure:
        _run_alembic("upgrade", "head")

    message = str(failure.value)
    assert "twin@example.com" in message
    assert "00000000-0000-0000-0000-00000000000a" in message
    _sql("DELETE FROM users")


def test_claims_are_backfilled_under_the_mailbox_key():
    """Claims made before the mailbox rule also block the other addresses of that mailbox."""
    _run_alembic("upgrade", "3c8d5e0f2a41")
    _sql("DELETE FROM credit_transactions")
    _sql("DELETE FROM users")
    _sql("DELETE FROM registration_bonus_claims")
    # The SQL must give the same key as the app for every shape of address.
    emails = [
        "tagged+1@example.com",
        "first.last@example.com",
        "d.o.ts+x@googlemail.com",
        "do.ts@gmail.com",
        "+only@example.com",
        "no-at-sign",
    ]
    for i, email in enumerate(emails):
        uid = f"00000000-0000-0000-0000-0000000001{i:02d}"
        _sql(
            "INSERT INTO users (id, email, password_hash, email_verified) "
            f"VALUES ('{uid}', '{email}', 'x', true)"
        )
        _sql(
            "INSERT INTO credit_transactions (id, user_id, type, amount, balance_after) "
            f"VALUES (gen_random_uuid(), '{uid}', 'REGISTRATION_BONUS', 10, 10)"
        )

    _run_alembic("upgrade", "head")

    claims = {row[0] for row in _sql("SELECT email_hash FROM registration_bonus_claims")}
    assert {bonus_claim_key(email) for email in emails} <= claims
    assert bonus_claim_key("tagged@example.com") in claims
    assert bonus_claim_key("dots@gmail.com") in claims
    _sql("DELETE FROM credit_transactions")
    _sql("DELETE FROM users")
