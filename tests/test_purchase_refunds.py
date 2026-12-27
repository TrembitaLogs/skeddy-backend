"""Google Play refunds take credits back once, even below zero."""

import asyncio
import uuid
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from google.auth.exceptions import GoogleAuthError
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.credit_balance import CreditBalance
from app.models.credit_transaction import CreditTransaction, TransactionType
from app.models.purchase_order import PurchaseOrder, PurchaseStatus
from app.models.user import User
from app.services.credit_service import charge_credits, get_balance
from app.services.google_play_service import GooglePlayService
from app.tasks import purchase_refunds
from app.tasks.purchase_recovery import recover_order
from app.tasks.purchase_refunds import apply_refund, sync_refunds


async def _purchase(
    db: AsyncSession,
    *,
    balance: int,
    status: str = PurchaseStatus.VERIFIED.value,
    credited: int | None = 25,
) -> PurchaseOrder:
    """An order, and its PURCHASE transaction of `credited` credits unless None."""
    user = User(email=f"refund-{uuid.uuid4().hex[:8]}@example.com", password_hash="x")
    db.add(user)
    await db.flush()
    order = PurchaseOrder(
        user_id=user.id,
        product_id="credits_25",
        purchase_token=f"token-{uuid.uuid4().hex}",
        credits_amount=25,
        status=status,
    )
    db.add_all([CreditBalance(user_id=user.id, balance=balance), order])
    if credited is not None:
        await db.flush()
        db.add(
            CreditTransaction(
                user_id=user.id,
                type=TransactionType.PURCHASE,
                amount=credited,
                balance_after=credited,
                reference_id=order.id,
            )
        )
    await db.commit()
    return order


async def _balance(db: AsyncSession, user_id: uuid.UUID) -> int:
    return await db.scalar(select(CreditBalance.balance).where(CreditBalance.user_id == user_id))


async def _status(db: AsyncSession, order_id: uuid.UUID) -> str:
    return await db.scalar(select(PurchaseOrder.status).where(PurchaseOrder.id == order_id))


async def test_refund_of_spent_credits_leaves_a_debt(db_session, fake_redis):
    order = await _purchase(db_session, balance=5)

    assert await apply_refund(order.id, db_session, fake_redis) is True

    assert await _balance(db_session, order.user_id) == -20
    assert await _status(db_session, order.id) == PurchaseStatus.REFUNDED.value
    tx = (
        await db_session.execute(
            select(CreditTransaction).where(
                CreditTransaction.reference_id == order.id,
                CreditTransaction.type == TransactionType.PURCHASE_REFUND,
            )
        )
    ).scalar_one()
    assert (tx.type, tx.amount, tx.balance_after) == (TransactionType.PURCHASE_REFUND, -25, -20)
    assert await get_balance(order.user_id, db_session, fake_redis) == -20


async def test_refund_is_applied_once(db_session, fake_redis):
    order = await _purchase(db_session, balance=100)

    await apply_refund(order.id, db_session, fake_redis)
    assert await apply_refund(order.id, db_session, fake_redis) is False

    assert await _balance(db_session, order.user_id) == 75


@pytest.mark.parametrize("status", ["PENDING", "CONSUMED", "FAILED"])
async def test_order_without_credits_is_only_closed(db_session, fake_redis, status):
    order = await _purchase(db_session, balance=10, status=status, credited=None)

    assert await apply_refund(order.id, db_session, fake_redis) is False
    # Recovery of the same order gives nothing afterwards.
    assert await recover_order(order.id, db_session, fake_redis) is False

    assert await _status(db_session, order.id) == PurchaseStatus.REFUNDED.value
    assert await _balance(db_session, order.user_id) == 10


async def test_credited_order_that_is_still_consumed_is_deducted(db_session, fake_redis):
    """The transaction decides, not the status, and gives the amount."""
    order = await _purchase(
        db_session, balance=40, status=PurchaseStatus.CONSUMED.value, credited=30
    )

    assert await apply_refund(order.id, db_session, fake_redis) is True
    assert await recover_order(order.id, db_session, fake_redis) is False

    assert await _status(db_session, order.id) == PurchaseStatus.REFUNDED.value
    assert await _balance(db_session, order.user_id) == 10


async def test_order_of_a_deleted_account_is_only_closed(db_session, fake_redis):
    order = await _purchase(db_session, balance=10)
    user_id, order.user_id = order.user_id, None
    await db_session.execute(
        update(CreditTransaction).where(CreditTransaction.user_id == user_id).values(user_id=None)
    )
    await db_session.commit()

    assert await apply_refund(order.id, db_session, fake_redis) is False
    assert await _status(db_session, order.id) == PurchaseStatus.REFUNDED.value


async def test_ride_does_not_change_a_negative_balance(db_session, fake_redis):
    order = await _purchase(db_session, balance=-20)

    charged = await charge_credits(order.user_id, 3, uuid.uuid4(), db_session, fake_redis)

    assert charged == (0, -20)
    assert await _balance(db_session, order.user_id) == -20


async def test_negative_balance_blocks_search_start(authenticated_client, db_session):
    auth = authenticated_client
    row = await db_session.scalar(
        select(CreditBalance).where(CreditBalance.user_id == uuid.UUID(auth.user_id))
    )
    row.balance = -1
    await db_session.commit()

    resp = await auth.client.post("/api/v1/search/start", headers=auth.headers)

    assert resp.status_code == 403
    assert resp.json()["error"]["code"] == "INSUFFICIENT_CREDITS"


async def test_refund_racing_recovery_never_leaves_the_credits(fake_redis):
    """Real transactions: either order of the two gives the balance without the purchase."""
    from tests.conftest import _test_engine

    maker = async_sessionmaker(_test_engine, class_=AsyncSession, expire_on_commit=False)
    results = []
    for i in range(10):
        async with maker() as db:
            order = await _purchase(
                db, balance=0, status=PurchaseStatus.CONSUMED.value, credited=None
            )

        async def recover(order_id=order.id, delay=(i % 5) * 0.002):
            await asyncio.sleep(delay)
            async with maker() as db:
                await recover_order(order_id, db, fake_redis)

        async def refund(order_id=order.id):
            async with maker() as db:
                await apply_refund(order_id, db, fake_redis)

        try:
            await asyncio.gather(recover(), refund())
            async with maker() as db:
                total = await db.scalar(
                    select(func.coalesce(func.sum(CreditTransaction.amount), 0)).where(
                        CreditTransaction.user_id == order.user_id
                    )
                )
                results.append((await _balance(db, order.user_id), total))
        finally:
            async with maker() as db:
                await db.execute(
                    delete(CreditTransaction).where(CreditTransaction.user_id == order.user_id)
                )
                await db.execute(delete(PurchaseOrder).where(PurchaseOrder.id == order.id))
                await db.execute(delete(User).where(User.id == order.user_id))
                await db.commit()

    assert results == [(0, 0)] * 10


async def test_sync_continues_after_one_failed_order(db_session, fake_redis, monkeypatch):
    first = await _purchase(db_session, balance=30)
    second = await _purchase(db_session, balance=30)
    done = await _purchase(db_session, balance=30, status=PurchaseStatus.REFUNDED.value)
    seen = []

    async def flaky(order_id, db, redis):
        seen.append(order_id)
        if len(seen) == 1:
            raise ValueError("no balance row")

    @asynccontextmanager
    async def session():
        yield db_session

    monkeypatch.setattr(purchase_refunds, "AsyncSessionLocal", session)
    monkeypatch.setattr(purchase_refunds, "apply_refund", flaky)
    service = AsyncMock()
    service.list_voided_purchase_tokens.return_value = [
        o.purchase_token for o in (first, second, done)
    ] + ["unknown-token"]

    await sync_refunds(service, fake_redis)

    assert set(seen) == {first.id, second.id}


async def test_voided_purchases_reads_every_page():
    service = object.__new__(GooglePlayService)
    service._service, service._package_name = MagicMock(), "com.example.app"
    listing = service._service.purchases().voidedpurchases().list
    listing.return_value.execute.side_effect = [
        {
            "voidedPurchases": [{"purchaseToken": "a"}],
            "tokenPagination": {"nextPageToken": "page-2"},
        },
        {"voidedPurchases": [{"purchaseToken": "b"}]},
    ]

    assert await service.list_voided_purchase_tokens() == ["a", "b"]
    assert [c.kwargs["token"] for c in listing.call_args_list] == [None, "page-2"]


async def test_task_survives_missing_settings_and_google_errors(fake_redis, monkeypatch):
    monkeypatch.setattr(purchase_refunds.redis_mod, "redis_client", fake_redis)
    broken = AsyncMock()
    broken.list_voided_purchase_tokens.side_effect = GoogleAuthError("no access")
    sleeps = AsyncMock(side_effect=[None, None, asyncio.CancelledError])
    with (
        patch.object(purchase_refunds.asyncio, "sleep", sleeps),
        patch.object(
            purchase_refunds, "GooglePlayService", side_effect=[ValueError("no key"), broken]
        ),
        pytest.raises(asyncio.CancelledError),
    ):
        await purchase_refunds.run_purchase_refunds()
    broken.list_voided_purchase_tokens.assert_awaited_once()
