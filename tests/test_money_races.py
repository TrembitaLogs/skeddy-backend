"""Balances and old credits stay correct under concurrent changes and re-imports."""

import asyncio
import uuid
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from sqlalchemy import delete, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.credit_balance import CreditBalance
from app.models.credit_transaction import CreditTransaction, TransactionType
from app.models.legacy_credit import LegacyCredit
from app.models.purchase_order import PurchaseOrder
from app.models.user import User
from app.services.credit_service import add_credits, charge_credits, refund_credits_in_txn
from app.services.google_play_service import GooglePlayService
from scripts import import_legacy_credits
from tests.conftest import _test_engine


@pytest.fixture
async def stale_balance(db_session):
    """A balance row loaded as 10 that somebody else has since changed to 3."""
    user = User(email=f"{uuid.uuid4()}@example.com", password_hash="x")
    db_session.add(user)
    await db_session.flush()
    row = CreditBalance(user_id=user.id, balance=10)
    db_session.add(row)
    await db_session.commit()
    await db_session.execute(
        update(CreditBalance)
        .where(CreditBalance.user_id == user.id)
        .values(balance=3)
        .execution_options(synchronize_session=False)
    )
    await db_session.commit()
    assert row.balance == 10
    return row


async def test_add_credits_ignores_a_stale_loaded_balance(db_session, fake_redis, stale_balance):
    new = await add_credits(
        stale_balance.user_id, 5, TransactionType.ADMIN_ADJUSTMENT, None, db_session, fake_redis
    )
    assert new == 8


async def test_charge_ignores_a_stale_loaded_balance(db_session, fake_redis, stale_balance):
    charged, new = await charge_credits(
        stale_balance.user_id, 2, uuid.uuid4(), db_session, fake_redis
    )
    assert (charged, new) == (2, 1)


async def test_refund_ignores_a_stale_loaded_balance(db_session, stale_balance):
    new = await refund_credits_in_txn(
        user_id=stale_balance.user_id, amount=2, reference_id=uuid.uuid4(), db=db_session
    )
    assert new == 5


def _row(old_user_id: int, phone: str, balance: int) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "old_user_id": old_user_id,
        "phone_number": phone,
        "license_number": "L1",
        "name": None,
        "email": None,
        "balance": balance,
    }


async def _import_python(db, *rows: dict) -> None:
    prepared = [{**row, "id": uuid.UUID(row["id"])} for row in rows]
    await (await db.connection()).run_sync(import_legacy_credits.write_rows, prepared)


async def _import_shell(db, *rows: dict) -> None:
    """Run the SQL of the production script, with the COPY replaced by an INSERT."""
    script = Path("scripts/import_legacy_credits_prod.sh").read_text()
    head, tail = script.split("cat <<'SQL'\n")[1:]
    sql = head.split("SQL\n")[0] + tail.split("\\.\n")[1].split("SELECT count(*) AS total")[0]
    await db.execute(text("DROP TABLE IF EXISTS _staging"))
    for statement in sql.split(";\n"):
        if statement.startswith("COPY"):
            await db.execute(
                text(
                    "INSERT INTO _staging VALUES "
                    "(:old_user_id, :phone_number, :license_number, NULL, NULL, :balance)"
                ),
                [{k: v for k, v in r.items() if k not in ("id", "name", "email")} for r in rows],
            )
        elif statement.strip():
            await db.execute(text(statement))


async def _stored(db) -> list[tuple]:
    rows = await db.execute(
        select(LegacyCredit.old_user_id, LegacyCredit.phone_number, LegacyCredit.balance).order_by(
            LegacyCredit.old_user_id
        )
    )
    return [tuple(r) for r in rows]


@pytest.mark.parametrize("run_import", [_import_python, _import_shell])
@pytest.mark.parametrize("claimed", [False, True])
async def test_reimport_keeps_one_row_per_old_user(db_session, run_import, claimed):
    await run_import(db_session, _row(1, "+1", 10))
    if claimed:
        await db_session.execute(update(LegacyCredit).values(claimed_at=datetime.now(UTC)))

    await run_import(db_session, _row(1, "+2", 20))
    await run_import(db_session, _row(2, "+3", 30))

    first = (1, "+1", 10) if claimed else (1, "+2", 20)
    assert await _stored(db_session) == [first, (2, "+3", 30)]


@pytest.mark.parametrize("run_import", [_import_python, _import_shell])
async def test_import_drops_an_unclaimed_row_next_to_a_claimed_one(db_session, run_import):
    """Left by earlier imports; it matches the source, so it is not a moved row."""
    for phone, claimed_at in (("+1", datetime.now(UTC)), ("+2", None)):
        row = {**_row(1, phone, 10), "id": uuid.uuid4()}
        db_session.add(LegacyCredit(**row, claimed_at=claimed_at))
    await db_session.flush()

    await run_import(db_session, _row(1, "+2", 10))

    assert await _stored(db_session) == [(1, "+1", 10)]


@pytest.mark.parametrize("run_import", [_import_python, _import_shell])
async def test_phone_passed_to_another_user_keeps_both_balances(
    db_session, run_import, monkeypatch
):
    monkeypatch.setattr(import_legacy_credits, "BATCH_SIZE", 1)
    await run_import(db_session, _row(1, "+1", 10), _row(2, "+2", 20))

    await run_import(db_session, _row(1, "+2", 11), _row(2, "+3", 21))

    assert await _stored(db_session) == [(1, "+2", 11), (2, "+3", 21)]


@pytest.mark.parametrize("run_import", [_import_python, _import_shell])
async def test_row_taken_over_from_a_deleted_user_gets_the_new_owner(db_session, run_import):
    await run_import(db_session, _row(2, "+1", 20))

    await run_import(db_session, _row(1, "+1", 10))

    assert await _stored(db_session) == [(1, "+1", 10)]


@pytest.mark.parametrize("run_import", [_import_python, _import_shell])
async def test_parallel_imports_keep_one_row_per_old_user(run_import):
    # Real connections: the race is between two transactions.
    maker = async_sessionmaker(_test_engine, class_=AsyncSession)
    async with maker() as first, maker() as second:
        try:
            await run_import(first, _row(1, "+1", 10))
            other = asyncio.create_task(run_import(second, _row(1, "+2", 20)))
            await asyncio.sleep(0.5)
            await first.commit()
            await other
            await second.commit()
            assert await _stored(second) == [(1, "+2", 20)]
        finally:
            await second.execute(delete(LegacyCredit))
            await second.commit()


async def test_final_import_closes_credits_already_restored_by_a_moved_account(db_session):
    """An account moved from another stack must not leave its old record claimable."""
    user = User(email=f"{uuid.uuid4()}@example.com", password_hash="x", legacy_user_id=1)
    db_session.add(user)
    await db_session.flush()
    db_session.add(
        CreditTransaction(
            user_id=user.id, type=TransactionType.LEGACY_IMPORT, amount=10, balance_after=10
        )
    )
    await db_session.flush()

    await _import_shell(db_session, _row(1, "+1", 10))
    await _import_shell(db_session, _row(2, "+3", 30))

    rows = await db_session.execute(
        select(LegacyCredit.balance, LegacyCredit.claimed_at.is_not(None)).order_by(
            LegacyCredit.old_user_id
        )
    )
    assert [tuple(r) for r in rows] == [(0, True), (30, False)]


async def test_purchases_without_a_google_order_id_do_not_collide(db_session):
    """Promo code purchases have no orderId; "" twice would break the unique column."""
    service = object.__new__(GooglePlayService)
    service._package_name = "p"
    service._service = MagicMock()
    get = service._service.purchases.return_value.products.return_value.get
    get.return_value.execute.return_value = {"purchaseState": 0}
    user = User(email=f"{uuid.uuid4()}@example.com", password_hash="x")
    db_session.add(user)
    await db_session.flush()

    for token in ("t1", "t2"):
        result = await service.verify_purchase("sku", token)
        db_session.add(
            PurchaseOrder(
                user_id=user.id,
                product_id="sku",
                purchase_token=token,
                credits_amount=1,
                google_order_id=result.order_id,
            )
        )
    await db_session.commit()


def test_legacy_import_refuses_an_unencrypted_remote_host(monkeypatch):
    monkeypatch.setattr("sys.argv", ["import_legacy_credits.py"])
    monkeypatch.setattr(import_legacy_credits, "MYSQL_PASSWORD", "x")
    monkeypatch.setattr(import_legacy_credits, "MYSQL_HOST", "db.example.com")
    connect = MagicMock()
    monkeypatch.setattr(import_legacy_credits.pymysql, "connect", connect)

    with pytest.raises(SystemExit):
        import_legacy_credits.main()

    connect.assert_not_called()
