"""Tests for legacy credit restore flow via POST /credits/restore."""

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch
from uuid import UUID

import pytest
from asyncpg.exceptions import InternalClientError
from sqlalchemy import delete, select, text
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.credit_balance import CreditBalance
from app.models.credit_transaction import CreditTransaction, TransactionType
from app.models.legacy_credit import LegacyCredit
from app.models.legacy_restore_attempt import LegacyRestoreAttempt
from app.models.user import User
from app.services import legacy_credit_service
from app.services.legacy_credit_service import RestoreStatus, try_restore_legacy_credits

RESTORE_URL = "/api/v1/credits/restore"
REGISTER_URL = "/api/v1/auth/register"
ME_URL = "/api/v1/auth/me"

_TEST_PASSWORD = "securePass1"

LEGACY_PHONE = "+12025550123"
LEGACY_LICENSE = "TEST-LICENSE-0001"
LEGACY_BALANCE = 231


async def _register(app_client, email):
    resp = await app_client.post(REGISTER_URL, json={"email": email, "password": _TEST_PASSWORD})
    assert resp.status_code == 201
    return resp.json()


def _auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def _restore_body(phone=LEGACY_PHONE, license_num=LEGACY_LICENSE):
    return {"phone_number": phone, "license_number": license_num}


async def _seed_legacy(
    db_session, phone=LEGACY_PHONE, license_num=LEGACY_LICENSE, balance=LEGACY_BALANCE
):
    """Insert a legacy_credits row for testing."""
    legacy = LegacyCredit(
        old_user_id=1546,
        phone_number=phone,
        license_number=license_num,
        name="Test Driver",
        email="test@old.com",
        balance=balance,
    )
    db_session.add(legacy)
    await db_session.flush()
    return legacy


# --- 1. Successful restore: phone + license match → credits transferred ---


async def test_restore_credits_success(app_client, db_session):
    """POST /credits/restore with matching phone+license → 200, credits restored."""
    await _seed_legacy(db_session)
    reg = await _register(app_client, "restore1@example.com")

    resp = await app_client.post(
        RESTORE_URL, json=_restore_body(), headers=_auth(reg["access_token"])
    )

    assert resp.status_code == 200
    data = resp.json()
    assert data["ok"] is True
    assert data["restored_credits"] == LEGACY_BALANCE


async def test_restore_creates_transaction(app_client, db_session):
    """Successful restore creates a LEGACY_IMPORT CreditTransaction."""
    await _seed_legacy(db_session)
    reg = await _register(app_client, "restore2@example.com")

    await app_client.post(RESTORE_URL, json=_restore_body(), headers=_auth(reg["access_token"]))

    result = await db_session.execute(
        select(CreditTransaction).where(
            CreditTransaction.user_id == reg["user_id"],
            CreditTransaction.type == TransactionType.LEGACY_IMPORT,
        )
    )
    txn = result.scalar_one()
    assert txn.amount == LEGACY_BALANCE
    assert txn.description is not None
    assert "1546" in txn.description


async def test_restore_zeroes_legacy_balance(app_client, db_session):
    """After restore, legacy_credits.balance is set to 0 and claimed_at is set."""
    legacy = await _seed_legacy(db_session)
    reg = await _register(app_client, "restore3@example.com")

    await app_client.post(RESTORE_URL, json=_restore_body(), headers=_auth(reg["access_token"]))

    await db_session.refresh(legacy)
    assert legacy.balance == 0
    assert legacy.claimed_at is not None


async def test_restore_links_legacy_user_id(app_client, db_session):
    """Successful restore sets user.legacy_user_id to old_user_id."""
    await _seed_legacy(db_session)
    reg = await _register(app_client, "link1@example.com")

    await app_client.post(RESTORE_URL, json=_restore_body(), headers=_auth(reg["access_token"]))

    result = await db_session.execute(select(User).where(User.id == UUID(reg["user_id"])))
    user = result.scalar_one()
    assert user.legacy_user_id == 1546


# --- 2. Already restored → 409 ---


async def test_already_restored_returns_409(app_client, db_session):
    """Second POST /credits/restore after successful restore → 409 ALREADY_RESTORED."""
    await _seed_legacy(db_session)
    reg = await _register(app_client, "restored1@example.com")
    headers = _auth(reg["access_token"])

    resp1 = await app_client.post(RESTORE_URL, json=_restore_body(), headers=headers)
    assert resp1.status_code == 200

    resp2 = await app_client.post(RESTORE_URL, json=_restore_body(), headers=headers)
    assert resp2.status_code == 409


# --- 3. No match → 404 ---


async def test_no_legacy_match_returns_404(app_client, db_session):
    """POST /credits/restore with non-matching phone+license → 404 NO_MATCH."""
    await _seed_legacy(db_session)
    reg = await _register(app_client, "nomatch@example.com")

    resp = await app_client.post(
        RESTORE_URL,
        json=_restore_body(phone="+19999999999", license_num="WRONG123"),
        headers=_auth(reg["access_token"]),
    )

    assert resp.status_code == 404


async def _attempts(db_session, reg):
    result = await db_session.execute(
        select(LegacyRestoreAttempt)
        .where(LegacyRestoreAttempt.user_id == UUID(reg["user_id"]))
        .execution_options(populate_existing=True)
    )
    return result.scalars().all()


async def test_no_match_records_one_open_attempt_with_latest_input(app_client, db_session):
    """Repeated misses keep one row per user; the response body stays NO_MATCH."""
    reg = await _register(app_client, "attempt1@example.com")
    other = await _register(app_client, "attempt2@example.com")
    long_license = "FAKE-" + "9" * 60

    for user, phone, lic in [
        (reg, "+12025550101", "FAKE-LIC-1"),
        (reg, "+12025550102", long_license),
        (other, "+12025550101", "FAKE-LIC-1"),
    ]:
        resp = await app_client.post(
            RESTORE_URL,
            json=_restore_body(phone=phone, license_num=lic),
            headers=_auth(user["access_token"]),
        )
        assert resp.status_code == 404
        assert resp.json()["error"]["code"] == "NO_MATCH"

    (attempt,) = await _attempts(db_session, reg)
    assert attempt.phone_number == "+12025550102"
    assert attempt.license_number == long_license[:50]
    assert attempt.created_at is not None
    assert attempt.updated_at >= attempt.created_at
    assert attempt.resolved_at is None
    assert len(await _attempts(db_session, other)) == 1


async def test_successful_restore_closes_the_open_attempt(app_client, db_session):
    await _seed_legacy(db_session, phone="+12025550103", license_num="FAKE-LIC-3")
    reg = await _register(app_client, "attempt3@example.com")
    headers = _auth(reg["access_token"])

    miss = _restore_body(phone="+12025550103", license_num="FAKE-TYPO")
    assert (await app_client.post(RESTORE_URL, json=miss, headers=headers)).status_code == 404
    hit = _restore_body(phone="+12025550103", license_num="FAKE-LIC-3")
    resp = await app_client.post(RESTORE_URL, json=hit, headers=headers)

    assert resp.status_code == 200
    assert resp.json()["restored_credits"] == LEGACY_BALANCE
    (attempt,) = await _attempts(db_session, reg)
    assert attempt.resolved_at is not None


async def test_restore_without_a_miss_records_no_attempt(app_client, db_session):
    await _seed_legacy(db_session, phone="+12025550104", license_num="FAKE-LIC-4")
    reg = await _register(app_client, "attempt4@example.com")
    body = _restore_body(phone="+12025550104", license_num="FAKE-LIC-4")

    resp = await app_client.post(RESTORE_URL, json=body, headers=_auth(reg["access_token"]))

    assert resp.status_code == 200
    assert await _attempts(db_session, reg) == []


async def test_failed_recording_keeps_the_no_match_response(app_client, db_session, caplog):
    """A storage error is logged without the entered values; the client still gets 404."""
    reg = await _register(app_client, "attempt5@example.com")
    error = OperationalError("INSERT", {"phone": "+12025550105"}, Exception("+12025550105"))
    with patch("app.services.legacy_credit_service.insert", side_effect=error):
        resp = await app_client.post(
            RESTORE_URL,
            json=_restore_body(phone="+12025550105", license_num="FAKE-LIC-5"),
            headers=_auth(reg["access_token"]),
        )

    assert resp.status_code == 404
    assert "Could not record legacy restore miss" in caplog.text
    assert "+12025550105" not in caplog.text


@pytest.mark.parametrize(
    "lost",
    [
        InterfaceError("ROLLBACK", None, Exception("connection is closed")),
        # asyncpg raises this when the connection is lost while a query is being sent.
        # SQLAlchemy does not wrap it.
        InternalClientError("another operation is in progress"),
    ],
    ids=["wrapped", "raw"],
)
async def test_failed_rollback_keeps_the_no_match_response(app_client, db_session, lost):
    reg = await _register(app_client, "attempt6@example.com")
    with (
        patch("app.services.legacy_credit_service.insert", side_effect=lost),
        patch.object(db_session, "rollback", AsyncMock(side_effect=lost)),
    ):
        resp = await app_client.post(
            RESTORE_URL, json=_restore_body(), headers=_auth(reg["access_token"])
        )

    assert resp.status_code == 404
    assert resp.json()["error"]["code"] == "NO_MATCH"


@asynccontextmanager
async def _committed_user():
    """A session maker and a user with a legacy record, visible to other connections."""
    from tests.conftest import _test_engine

    maker = async_sessionmaker(_test_engine, class_=AsyncSession, expire_on_commit=False)
    async with maker() as db:
        user = User(email="restore-race@example.com", password_hash="x")
        db.add(user)
        await db.flush()
        db.add(CreditBalance(user_id=user.id, balance=0))
        await _seed_legacy(db)
        await db.commit()
    try:
        yield maker, user.id
    finally:
        async with maker() as db:
            await db.execute(delete(CreditTransaction).where(CreditTransaction.user_id == user.id))
            await db.execute(delete(User).where(User.id == user.id))
            await db.execute(delete(LegacyCredit))
            await db.commit()


async def _restore(maker, user_id, redis, license_num):
    async with maker() as db:
        result = await try_restore_legacy_credits(user_id, LEGACY_PHONE, license_num, db, redis)
        await db.commit()
        return result.status


async def _open_attempts(maker, user_id):
    async with maker() as db:
        rows = await db.scalars(
            select(LegacyRestoreAttempt).where(
                LegacyRestoreAttempt.user_id == user_id,
                LegacyRestoreAttempt.resolved_at.is_(None),
            )
        )
        return len(rows.all())


async def test_miss_recorded_after_a_restore_leaves_no_open_attempt(fake_redis, monkeypatch):
    """The restore commits after the miss found no record and before it is stored."""
    record = legacy_credit_service._record_no_match
    reached, released = asyncio.Event(), asyncio.Event()

    async def paused(*args):
        reached.set()
        await released.wait()
        return await record(*args)

    monkeypatch.setattr(legacy_credit_service, "_record_no_match", paused)
    async with _committed_user() as (maker, user_id):
        miss = asyncio.create_task(_restore(maker, user_id, fake_redis, "FAKE-TYPO"))
        await asyncio.wait_for(reached.wait(), 5)
        restored = await _restore(maker, user_id, fake_redis, LEGACY_LICENSE)
        released.set()

        assert (restored, await miss) == (RestoreStatus.SUCCESS, RestoreStatus.ALREADY_RESTORED)
        assert await _open_attempts(maker, user_id) == 0


async def test_miss_waits_for_a_restore_that_is_not_committed(fake_redis):
    async with _committed_user() as (maker, user_id):
        async with maker() as db:
            restored = await try_restore_legacy_credits(
                user_id, LEGACY_PHONE, LEGACY_LICENSE, db, fake_redis
            )
            miss = asyncio.create_task(_restore(maker, user_id, fake_redis, "FAKE-TYPO"))
            done, _ = await asyncio.wait([miss], timeout=0.3)
            await db.commit()

        assert not done
        assert restored.status == RestoreStatus.SUCCESS
        assert await miss == RestoreStatus.ALREADY_RESTORED
        assert await _open_attempts(maker, user_id) == 0


async def test_lost_connection_while_recording_is_still_no_match(fake_redis, monkeypatch):
    async with _committed_user() as (maker, user_id), maker() as db, maker() as admin:
        pid = await db.scalar(text("SELECT pg_backend_pid()"))
        execute = db.execute

        async def cut_before_insert(statement, *args, **kwargs):
            if getattr(statement, "is_insert", False):
                await admin.execute(text(f"SELECT pg_terminate_backend({pid})"))
            return await execute(statement, *args, **kwargs)

        monkeypatch.setattr(db, "execute", cut_before_insert)
        result = await try_restore_legacy_credits(
            user_id, LEGACY_PHONE, "FAKE-TYPO", db, fake_redis
        )

        assert result.status == RestoreStatus.NO_MATCH


# --- 4. Zero balance → 200 with restored_credits=0, legacy_user_id linked ---


async def test_zero_balance_returns_200_with_zero(app_client, db_session):
    """Legacy record with balance=0 → 200, restored_credits=0, user linked."""
    await _seed_legacy(db_session, balance=0)
    reg = await _register(app_client, "zero@example.com")

    resp = await app_client.post(
        RESTORE_URL, json=_restore_body(), headers=_auth(reg["access_token"])
    )

    assert resp.status_code == 200
    assert resp.json()["restored_credits"] == 0

    # Verify legacy_user_id is still linked
    result = await db_session.execute(select(User).where(User.id == UUID(reg["user_id"])))
    user = result.scalar_one()
    assert user.legacy_user_id == 1546


# --- 5. Negative balance → 200 with restored_credits=0 ---


async def test_negative_balance_returns_zero(app_client, db_session):
    """Legacy record with negative balance → 200, restored_credits=0."""
    await _seed_legacy(db_session, balance=-50)
    reg = await _register(app_client, "negative@example.com")

    resp = await app_client.post(
        RESTORE_URL, json=_restore_body(), headers=_auth(reg["access_token"])
    )

    assert resp.status_code == 200
    assert resp.json()["restored_credits"] == 0


# --- 6. Rate limiting ---


async def test_rate_limit_blocks_after_3_attempts(app_client, db_session, fake_redis):
    """After 3 failed attempts, further restore attempts return 429."""
    await _seed_legacy(db_session)
    reg = await _register(app_client, "ratelimit@example.com")
    headers = _auth(reg["access_token"])

    # 3 failed attempts with wrong license
    for i in range(3):
        await app_client.post(
            RESTORE_URL,
            json=_restore_body(license_num=f"WRONG{i}"),
            headers=headers,
        )

    # 4th attempt with correct data — should be rate limited by service layer
    resp = await app_client.post(RESTORE_URL, json=_restore_body(), headers=headers)

    assert resp.status_code == 429
    assert resp.json()["error"]["code"] == "RATE_LIMIT_EXCEEDED"
    assert int(resp.headers["Retry-After"]) > 0


# --- 7. GET /auth/me reflects legacy_credits_restored ---


async def test_me_shows_legacy_credits_restored_false(app_client, db_session):
    """GET /auth/me → legacy_credits_restored=false before any restore."""
    reg = await _register(app_client, "me_false@example.com")

    resp = await app_client.get(ME_URL, headers=_auth(reg["access_token"]))

    assert resp.status_code == 200
    assert resp.json()["legacy_credits_restored"] is False


async def test_me_shows_legacy_credits_restored_true_after_restore(app_client, db_session):
    """GET /auth/me → legacy_credits_restored=true after successful restore."""
    await _seed_legacy(db_session)
    reg = await _register(app_client, "me_true@example.com")

    await app_client.post(RESTORE_URL, json=_restore_body(), headers=_auth(reg["access_token"]))

    resp = await app_client.get(ME_URL, headers=_auth(reg["access_token"]))

    assert resp.status_code == 200
    assert resp.json()["legacy_credits_restored"] is True


# --- 8. Validation ---


async def test_invalid_phone_format_returns_422(app_client, db_session):
    """POST /credits/restore with invalid phone → 422."""
    reg = await _register(app_client, "badphone@example.com")

    resp = await app_client.post(
        RESTORE_URL,
        json={"phone_number": "not-a-phone", "license_number": "DL123"},
        headers=_auth(reg["access_token"]),
    )

    assert resp.status_code == 422


async def test_empty_license_returns_422(app_client, db_session):
    """POST /credits/restore with empty license → 422."""
    reg = await _register(app_client, "badlicense@example.com")

    resp = await app_client.post(
        RESTORE_URL,
        json={"phone_number": "+12025551234", "license_number": "  "},
        headers=_auth(reg["access_token"]),
    )

    assert resp.status_code == 422


# --- Concurrent restores: real parallel sessions on PostgreSQL ---


async def _concurrent_restores(fake_redis, claims, hold_lock_on=None):
    """Seed users and legacy rows in committed state, then run one restore per
    (user_index, phone, license) claim concurrently, each in its own session.

    hold_lock_on: optional (phone, license) row kept locked by another open
    transaction while the restores run. Exceptions are returned as results.

    Returns (results, legacy_import_amounts, legacy_rows) where legacy_rows maps
    (phone, license) to (balance, claimed). All seeded rows are removed afterwards.
    """
    import asyncio
    import uuid

    from sqlalchemy import delete
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

    from app.models.credit_balance import CreditBalance
    from app.services.legacy_credit_service import try_restore_legacy_credits
    from tests.conftest import _test_engine

    maker = async_sessionmaker(_test_engine, class_=AsyncSession, expire_on_commit=False)
    user_ids = [uuid.uuid4() for _ in range(2)]
    rows = {(phone, lic) for _, phone, lic in claims}
    async with maker() as s:
        for uid in user_ids:
            s.add(User(id=uid, email=f"race-{uid.hex[:8]}@example.com", password_hash="x"))
        await s.flush()
        for uid in user_ids:
            s.add(CreditBalance(user_id=uid, balance=0))
        for phone, lic in rows:
            s.add(
                LegacyCredit(old_user_id=1546, phone_number=phone, license_number=lic, balance=50)
            )
        await s.commit()

    async def restore(user_index, phone, lic):
        async with maker() as s:
            result = await try_restore_legacy_credits(
                user_ids[user_index], phone, lic, s, fake_redis
            )
            await s.commit()
            return result

    holder = maker()
    try:
        if hold_lock_on:
            await holder.execute(
                select(LegacyCredit)
                .where(
                    LegacyCredit.phone_number == hold_lock_on[0],
                    LegacyCredit.license_number == hold_lock_on[1],
                )
                .with_for_update()
            )
        results = await asyncio.gather(*(restore(*c) for c in claims), return_exceptions=True)
        await holder.rollback()
        async with maker() as s:
            tx = await s.execute(
                select(CreditTransaction.amount).where(
                    CreditTransaction.user_id.in_(user_ids),
                    CreditTransaction.type == TransactionType.LEGACY_IMPORT,
                )
            )
            amounts = sorted(tx.scalars().all())
            legacy = await s.execute(
                select(LegacyCredit).where(
                    LegacyCredit.phone_number.in_([phone for phone, _ in rows])
                )
            )
            legacy_rows = {
                (r.phone_number, r.license_number): (r.balance, r.claimed_at is not None)
                for r in legacy.scalars()
            }
        return results, amounts, legacy_rows
    finally:
        await holder.close()
        async with maker() as s:
            await s.execute(
                delete(CreditTransaction).where(CreditTransaction.user_id.in_(user_ids))
            )
            await s.execute(delete(CreditBalance).where(CreditBalance.user_id.in_(user_ids)))
            for phone, lic in rows:
                await s.execute(
                    delete(LegacyCredit).where(
                        LegacyCredit.phone_number == phone, LegacyCredit.license_number == lic
                    )
                )
            await s.execute(delete(User).where(User.id.in_(user_ids)))
            await s.commit()


async def test_concurrent_restore_by_two_users_credits_legacy_balance_once(fake_redis):
    _, amounts, _ = await _concurrent_restores(
        fake_redis, [(0, "+15550000001", "RACE-LIC-1"), (1, "+15550000001", "RACE-LIC-1")]
    )
    assert amounts == [50]


async def test_concurrent_restore_by_same_user_credits_once(fake_redis):
    _, amounts, _ = await _concurrent_restores(
        fake_redis, [(0, "+15550000002", "RACE-LIC-2"), (0, "+15550000002", "RACE-LIC-2")]
    )
    assert amounts == [50]


async def test_concurrent_restore_of_two_records_by_one_user_restores_once(fake_redis):
    """One account restores at most one legacy record, also under concurrency."""
    from app.services.legacy_credit_service import RestoreStatus

    results, amounts, legacy_rows = await _concurrent_restores(
        fake_redis, [(0, "+15550000003", "RACE-LIC-3"), (0, "+15550000004", "RACE-LIC-4")]
    )
    assert amounts == [50]
    assert sorted(r.status for r in results) == sorted(
        [RestoreStatus.SUCCESS, RestoreStatus.ALREADY_RESTORED]
    )
    # The losing record keeps its balance and stays claimable
    assert sorted(legacy_rows.values()) == [(0, True), (50, False)]


async def test_restore_waiting_on_held_legacy_lock_returns_503(fake_redis):
    """A restore blocked by a long-held legacy row lock fails fast with 503."""
    from unittest.mock import patch

    from fastapi import HTTPException

    with patch("app.services.legacy_credit_service.LEGACY_LOCK_TIMEOUT", "200ms"):
        results, amounts, legacy_rows = await _concurrent_restores(
            fake_redis,
            [(0, "+15550000006", "RACE-LIC-6")],
            hold_lock_on=("+15550000006", "RACE-LIC-6"),
        )

    assert isinstance(results[0], HTTPException)
    assert results[0].status_code == 503
    assert amounts == []
    assert legacy_rows == {("+15550000006", "RACE-LIC-6"): (50, False)}


async def test_restore_other_integrity_error_is_raised(app_client, db_session, fake_redis):
    """Only the one-restore-per-account index means ALREADY_RESTORED."""
    from unittest.mock import AsyncMock, patch

    from sqlalchemy.exc import IntegrityError

    from app.services.legacy_credit_service import try_restore_legacy_credits

    reg = await _register(app_client, "restore-integrity@example.com")
    await _seed_legacy(db_session, phone="+15550000005", license_num="RACE-LIC-5")

    with (
        patch.object(
            db_session, "flush", AsyncMock(side_effect=IntegrityError("x", {}, Exception()))
        ),
        pytest.raises(IntegrityError),
    ):
        await try_restore_legacy_credits(
            UUID(reg["user_id"]), "+15550000005", "RACE-LIC-5", db_session, fake_redis
        )
