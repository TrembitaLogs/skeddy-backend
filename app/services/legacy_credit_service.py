import contextlib
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.credit_balance import CreditBalance
from app.models.credit_transaction import CreditTransaction, TransactionType
from app.models.legacy_credit import LegacyCredit
from app.models.legacy_restore_attempt import LegacyRestoreAttempt
from app.models.user import User
from app.schemas.errors import raise_api_error
from app.services.credit_service import integrity_constraint_name, is_lock_not_available

logger = logging.getLogger(__name__)

CLAIM_ATTEMPTS_KEY = "legacy_claim_attempts:{user_id}"
CLAIM_ATTEMPTS_LIMIT = 3
CLAIM_ATTEMPTS_WINDOW = 3600  # 1 hour
LEGACY_LOCK_TIMEOUT = "5s"  # max wait for a legacy row locked by another transaction


class RestoreStatus(StrEnum):
    SUCCESS = "SUCCESS"
    ALREADY_RESTORED = "ALREADY_RESTORED"
    RATE_LIMITED = "RATE_LIMITED"
    NO_MATCH = "NO_MATCH"


@dataclass(frozen=True)
class RestoreResult:
    status: RestoreStatus
    restored_credits: int = 0
    retry_after_seconds: int | None = None


async def _check_rate_limit(user_id: UUID, redis: Redis) -> bool:
    """Return True if user is within the rate limit for legacy credit claims."""
    key = CLAIM_ATTEMPTS_KEY.format(user_id=user_id)
    try:
        current = await redis.get(key)
        if current is not None and int(current) >= CLAIM_ATTEMPTS_LIMIT:
            return False
    except RedisError:
        logger.warning("Redis unavailable for legacy claim rate limit, allowing attempt")
    return True


async def _get_retry_after(user_id: UUID, redis: Redis) -> int:
    """Return seconds until the rate limit window resets."""
    key = CLAIM_ATTEMPTS_KEY.format(user_id=user_id)
    try:
        ttl = await redis.ttl(key)
        if ttl > 0:
            return int(ttl)
    except RedisError:
        pass
    return CLAIM_ATTEMPTS_WINDOW


async def _increment_attempts(user_id: UUID, redis: Redis) -> None:
    """Increment the claim attempt counter for the user."""
    key = CLAIM_ATTEMPTS_KEY.format(user_id=user_id)
    try:
        await redis.incr(key)
        await redis.expire(key, CLAIM_ATTEMPTS_WINDOW)
    except RedisError:
        logger.warning("Redis unavailable for legacy claim rate limit increment")


async def _already_restored(user_id: UUID, db: AsyncSession) -> bool:
    """True if the user already has a LEGACY_IMPORT transaction."""
    existing_claim = await db.execute(
        select(CreditTransaction.id)
        .where(
            CreditTransaction.user_id == user_id,
            CreditTransaction.type == TransactionType.LEGACY_IMPORT,
        )
        .limit(1)
    )
    return existing_claim.scalar_one_or_none() is not None


async def _record_no_match(
    user_id: UUID, phone_number: str, license_number: str, db: AsyncSession
) -> RestoreStatus:
    """Store what the user entered, one row per user, and commit.

    Best effort: a failure is logged and must not change the NO_MATCH response.
    Returns ALREADY_RESTORED when a concurrent request has restored the credits.
    """
    entered = {
        "phone_number": phone_number,
        # The request does not limit the length; legacy records hold at most 50
        "license_number": license_number[:50],
    }
    try:
        # A restore writes to this user row before it closes the attempt. So it either
        # has committed, and is seen below, or will find the row stored here.
        await db.execute(select(User.id).where(User.id == user_id).with_for_update())
        if await _already_restored(user_id, db):
            return RestoreStatus.ALREADY_RESTORED
        await db.execute(
            insert(LegacyRestoreAttempt)
            .values(user_id=user_id, **entered)
            .on_conflict_do_update(
                index_elements=["user_id"],
                set_={**entered, "updated_at": func.now()},
                where=LegacyRestoreAttempt.resolved_at.is_(None),
            )
        )
        await db.commit()
    except Exception as e:  # broad: best-effort — asyncpg has errors SQLAlchemy does not wrap
        with contextlib.suppress(Exception):  # the connection may be lost
            await db.rollback()
        # Type only: the exception text holds the phone and license
        logger.error(
            "Could not record legacy restore miss for user %s: %s", user_id, type(e).__name__
        )
    return RestoreStatus.NO_MATCH


async def try_restore_legacy_credits(
    user_id: UUID,
    phone_number: str,
    license_number: str,
    db: AsyncSession,
    redis: Redis,
) -> RestoreResult:
    """Attempt to restore legacy credits by phone_number + license_number.

    Check order:
    1. User already restored legacy credits → ALREADY_RESTORED
    2. Rate limit not exceeded → search legacy_credits
    3. Match found → link legacy_user_id, transfer credits if balance > 0

    Returns RestoreResult with status and restored amount.

    Side effects: when a concurrent restore by the same account wins, this rolls
    back the caller's whole transaction before returning ALREADY_RESTORED; when
    no record matches, it stores the attempt and commits. So callers must not
    have other pending work in `db`.
    """
    # 1. Already restored? Check by existing LEGACY_IMPORT transaction
    if await _already_restored(user_id, db):
        return RestoreResult(status=RestoreStatus.ALREADY_RESTORED)

    # 2. Rate limit
    if not await _check_rate_limit(user_id, redis):
        logger.info("Legacy restore rate limited for user %s", user_id)
        retry_after = await _get_retry_after(user_id, redis)
        return RestoreResult(
            status=RestoreStatus.RATE_LIMITED,
            retry_after_seconds=retry_after,
        )

    await _increment_attempts(user_id, redis)

    # 3. Look up and lock the unclaimed legacy record. A concurrent claim blocks
    # here until the first commits; Postgres then re-checks claimed_at IS NULL.
    await db.execute(text(f"SET LOCAL lock_timeout = '{LEGACY_LOCK_TIMEOUT}'"))
    try:
        result = await db.execute(
            select(LegacyCredit)
            .where(
                LegacyCredit.phone_number == phone_number,
                LegacyCredit.license_number == license_number,
                LegacyCredit.claimed_at.is_(None),
            )
            .with_for_update()
        )
    except DBAPIError as e:
        if is_lock_not_available(e):
            raise_api_error(503, "SERVICE_UNAVAILABLE")
        raise
    legacy = result.scalar_one_or_none()

    if legacy is None:
        status = await _record_no_match(user_id, phone_number, license_number, db)
        return RestoreResult(status=status)

    # 4. Link legacy user ID to current user
    user_result = await db.execute(select(User).where(User.id == user_id))
    user = user_result.scalar_one()
    user.legacy_user_id = legacy.old_user_id

    # 5. Transfer credits only if balance > 0
    amount = max(legacy.balance, 0)

    if amount > 0:
        balance_row = await db.execute(
            select(CreditBalance)
            .where(CreditBalance.user_id == user_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        credit_balance = balance_row.scalar_one_or_none()
        if credit_balance is None:
            logger.error("CreditBalance not found for user %s during legacy restore", user_id)
            return RestoreResult(status=RestoreStatus.NO_MATCH)

        new_balance = credit_balance.balance + amount
        credit_balance.balance = new_balance

        db.add(
            CreditTransaction(
                user_id=user_id,
                type=TransactionType.LEGACY_IMPORT,
                amount=amount,
                balance_after=new_balance,
                description=f"Legacy credit transfer from old user #{legacy.old_user_id}",
            )
        )
    else:
        # Zero or negative balance — still create a transaction to mark as restored
        balance_row = await db.execute(
            select(CreditBalance).where(CreditBalance.user_id == user_id)
        )
        credit_balance = balance_row.scalar_one_or_none()
        current_balance = credit_balance.balance if credit_balance else 0

        db.add(
            CreditTransaction(
                user_id=user_id,
                type=TransactionType.LEGACY_IMPORT,
                amount=0,
                balance_after=current_balance,
                description=f"Legacy account linked from old user #{legacy.old_user_id}",
            )
        )

    legacy.balance = 0
    legacy.claimed_at = datetime.now(UTC)

    try:
        await db.flush()
        await db.execute(
            update(LegacyRestoreAttempt)
            .where(
                LegacyRestoreAttempt.user_id == user_id,
                LegacyRestoreAttempt.resolved_at.is_(None),
            )
            .values(resolved_at=func.now())
        )
    except IntegrityError as exc:
        # uq_credit_transactions_legacy_import_user: a concurrent request of this
        # account restored another legacy record first
        if integrity_constraint_name(exc) != "uq_credit_transactions_legacy_import_user":
            raise
        await db.rollback()
        return RestoreResult(status=RestoreStatus.ALREADY_RESTORED)

    logger.info(
        "Legacy credits restored: user=%s amount=%d old_user_id=%d",
        user_id,
        amount,
        legacy.old_user_id,
    )

    return RestoreResult(status=RestoreStatus.SUCCESS, restored_credits=amount)
