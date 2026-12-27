"""Background task: take back the credits of purchases that Google Play voided.

Google decides about refunds and chargebacks, so the app cannot refuse them. Every
hour this task reads the voided purchases of the last 30 days and deducts the
credits of each once. The balance may go below zero: searching needs a positive
balance, so the user has to cover the debt first.
"""

import asyncio
import logging
from uuid import UUID

from fastapi import HTTPException
from google.auth.exceptions import GoogleAuthError
from googleapiclient.errors import HttpError
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

import app.redis as redis_mod
from app.database import AsyncSessionLocal
from app.models.credit_transaction import CreditTransaction, TransactionType
from app.models.paired_device import PairedDevice
from app.models.purchase_order import PurchaseOrder, PurchaseStatus
from app.services.cluster_service import remove_device_from_cluster
from app.services.credit_service import add_credits
from app.services.google_play_service import GooglePlayService

logger = logging.getLogger(__name__)

REFUND_INTERVAL_SECONDS = 60 * 60
INITIAL_DELAY_SECONDS = 50  # Stagger startup relative to other tasks
TOKEN_BATCH_SIZE = 500


async def find_unprocessed_orders(tokens: list[str], db: AsyncSession) -> list[UUID]:
    """Orders of these purchase tokens that are not marked as refunded yet."""
    order_ids: list[UUID] = []
    for start in range(0, len(tokens), TOKEN_BATCH_SIZE):
        result = await db.execute(
            select(PurchaseOrder.id).where(
                PurchaseOrder.purchase_token.in_(tokens[start : start + TOKEN_BATCH_SIZE]),
                PurchaseOrder.status != PurchaseStatus.REFUNDED.value,
            )
        )
        order_ids += result.scalars()
    return order_ids


async def apply_refund(order_id: UUID, db: AsyncSession, redis: Redis) -> bool:
    """Mark the order REFUNDED and deduct the credits that its PURCHASE transaction gave.

    The status does not tell whether they were given: a credited order can still be
    CONSUMED until recovery closes it.

    The row lock serializes this with a purchase request or recovery that is
    crediting the same order: it either finishes first, and its credits are
    deducted, or finds the order REFUNDED and credits nothing.
    Returns True when credits were deducted.
    """
    order = (
        await db.execute(
            select(PurchaseOrder)
            .where(PurchaseOrder.id == order_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if order is None or order.status == PurchaseStatus.REFUNDED.value:
        return False

    purchase = (
        await db.execute(
            select(CreditTransaction.user_id, CreditTransaction.amount).where(
                CreditTransaction.reference_id == order_id,
                CreditTransaction.type == TransactionType.PURCHASE,
            )
        )
    ).one_or_none()
    old_status, order.status = order.status, PurchaseStatus.REFUNDED.value
    if purchase is None or purchase.user_id is None:  # never credited, or a deleted account
        await db.commit()
        logger.info(
            "PURCHASE_REFUNDED (nothing to deduct): order_id=%s, old_status=%s",
            order_id,
            old_status,
        )
        return False

    user_id, credits = purchase.user_id, purchase.amount
    new_balance = await add_credits(  # commits together with the status
        user_id=user_id,
        amount=-credits,
        tx_type=TransactionType.PURCHASE_REFUND,
        reference_id=order_id,
        db=db,
        redis=redis,
    )
    logger.warning(
        "PURCHASE_REFUNDED: order_id=%s, user_id=%s, credits=%d, new_balance=%d",
        order_id,
        user_id,
        credits,
        new_balance,
    )
    if new_balance <= 0:
        device_id = await db.scalar(
            select(PairedDevice.device_id).where(PairedDevice.user_id == user_id)
        )
        if device_id:
            await remove_device_from_cluster(device_id, redis)
    return True


async def sync_refunds(gp_service: GooglePlayService, redis: Redis) -> None:
    """One cycle. Each order has its own session, so one failure does not stop the rest."""
    tokens = await gp_service.list_voided_purchase_tokens()
    if not tokens:
        return
    async with AsyncSessionLocal() as db:
        order_ids = await find_unprocessed_orders(tokens, db)
    for order_id in order_ids:
        try:
            async with AsyncSessionLocal() as db:
                await apply_refund(order_id, db, redis)
        except (DBAPIError, HTTPException, OSError, ValueError):
            logger.exception("Purchase refund error for order %s, will retry", order_id)


async def run_purchase_refunds() -> None:
    """Background task: apply Google Play refunds every hour."""
    logger.info("Purchase refunds task started")
    await asyncio.sleep(INITIAL_DELAY_SECONDS)
    while True:
        if redis_mod.redis_client is not None:
            await _run_cycle(redis_mod.redis_client)
        await asyncio.sleep(REFUND_INTERVAL_SECONDS)


async def _run_cycle(redis: Redis) -> None:
    try:
        service = GooglePlayService()
    except ValueError:  # a stack without purchases, not an incident
        logger.warning("Google Play is not configured, refunds are not tracked")
        return
    try:
        await sync_refunds(service, redis)
    except (HttpError, GoogleAuthError, DBAPIError, OSError):
        logger.exception("Purchase refunds cycle error")
