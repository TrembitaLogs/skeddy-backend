import contextlib
import hashlib
import logging
from typing import cast
from uuid import UUID, uuid4

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.credit_balance import CreditBalance
from app.models.credit_transaction import CreditTransaction, TransactionType
from app.models.paired_device import PairedDevice
from app.models.registration_bonus_claim import RegistrationBonusClaim
from app.schemas.errors import raise_api_error
from app.services.cluster_service import remove_device_from_cluster
from app.services.config_service import (
    get_registration_bonus_credits,
    get_ride_credit_tiers,
)
from app.services.email_service import mailbox_address

logger = logging.getLogger(__name__)

BALANCE_CACHE_KEY = "user_balance:{user_id}"
BALANCE_VERSION_KEY = "user_balance_version:{user_id}"  # changes with every balance change
BALANCE_CACHE_TTL = 300  # 5 minutes

# Cache a balance read from the database, unless the balance has changed since the
# version was read: a slow reader must not bring an old balance back.
_CACHE_IF_SAME_VERSION_LUA = """
if (redis.call('GET', KEYS[2]) or '') ~= ARGV[1] then
    return 0
end
redis.call('SETEX', KEYS[1], ARGV[2], ARGV[3])
return 1
"""

LOW_BALANCE_NOTIFIED_KEY = "low_balance_notified:{user_id}"


def _balance_key(user_id: UUID) -> str:
    return BALANCE_CACHE_KEY.format(user_id=user_id)


def _version_key(user_id: UUID) -> str:
    return BALANCE_VERSION_KEY.format(user_id=user_id)


def low_balance_notified_key(user_id: UUID) -> str:
    return LOW_BALANCE_NOTIFIED_KEY.format(user_id=user_id)


async def get_balance(user_id: UUID, db: AsyncSession, redis: Redis) -> int:
    """Return the current credit balance for a user.

    Resolution order: Redis cache -> DB -> 0.
    Redis failures are handled gracefully (falls back to DB).
    """
    cache_key = _balance_key(user_id)
    version_key = _version_key(user_id)
    version: str | None = None

    # 1. Try Redis cache
    try:
        cached = await redis.get(cache_key)
        if cached is not None:
            return int(cached)
        version = await redis.get(version_key) or ""  # before the DB read
    except RedisError:
        logger.warning("Redis unavailable when reading %s, falling back to DB", cache_key)

    # 2. Try DB
    result = await db.execute(
        select(CreditBalance.balance).where(CreditBalance.user_id == user_id)
    )
    balance = result.scalar_one_or_none()

    if balance is not None:
        # Cache the value for next time
        if version is not None:
            try:
                await redis.eval(  # type: ignore[misc]
                    _CACHE_IF_SAME_VERSION_LUA,
                    2,
                    cache_key,
                    version_key,
                    version,
                    str(BALANCE_CACHE_TTL),
                    str(balance),
                )
            except RedisError:
                logger.warning("Redis unavailable when caching %s", cache_key)
        return balance

    # 3. No balance row found — return 0 without creating a record
    return 0


async def create_balance_with_bonus(
    user_id: UUID, db: AsyncSession, redis: Redis
) -> CreditBalance:
    """Create CreditBalance with registration bonus for a new user.

    Reads bonus from AppConfig 'registration_bonus_credits' (fallback: 10).
    Uses flush() only — caller must commit the outer transaction and
    call drop_cached_balance() after successful commit.
    """
    bonus_amount = await get_registration_bonus_credits(db, redis)

    credit_balance = CreditBalance(user_id=user_id, balance=bonus_amount)
    db.add(credit_balance)

    transaction = CreditTransaction(
        user_id=user_id,
        type=TransactionType.REGISTRATION_BONUS,
        amount=bonus_amount,
        balance_after=bonus_amount,
    )
    db.add(transaction)

    await db.flush()

    return credit_balance


async def charge_credits(
    user_id: UUID,
    amount: int,
    reference_id: UUID,
    db: AsyncSession,
    redis: Redis,
) -> tuple[int, int]:
    """Charge credits for a ride acceptance (hot path).

    Uses SELECT FOR UPDATE NOWAIT for minimal latency.
    Supports partial charging: charges min(amount, current_balance).
    If balance is 0 or below, returns (0, balance) without creating a transaction.

    Uses flush() instead of commit() — the caller is responsible for
    committing the transaction and calling drop_cached_balance() afterwards.
    This allows atomic commits with other operations (e.g. ride creation).

    Returns (charged_amount, new_balance).
    Raises HTTPException(503) on row lock conflict.
    """
    stmt = (
        select(CreditBalance)
        .where(CreditBalance.user_id == user_id)
        .with_for_update(nowait=True)
        .execution_options(populate_existing=True)
    )
    try:
        result = await db.execute(stmt)
    except DBAPIError as e:
        if is_lock_not_available(e):
            raise_api_error(503, "SERVICE_UNAVAILABLE")
        raise

    balance_row = result.scalar_one_or_none()
    if balance_row is None:
        return (0, 0)

    current_balance = balance_row.balance
    # max(): a refunded purchase can leave the balance below zero.
    charged_amount = max(0, min(amount, current_balance))
    if charged_amount == 0:
        return (0, current_balance)

    new_balance = current_balance - charged_amount
    balance_row.balance = new_balance

    db.add(
        CreditTransaction(
            user_id=user_id,
            type=TransactionType.RIDE_CHARGE,
            amount=-charged_amount,
            balance_after=new_balance,
            reference_id=reference_id,
        )
    )

    await db.flush()

    if new_balance <= 0:
        try:
            device_result = await db.execute(
                select(PairedDevice.device_id).where(PairedDevice.user_id == user_id)
            )
            device_id = device_result.scalar_one_or_none()
            if device_id:
                await remove_device_from_cluster(device_id, redis)
        except Exception:  # broad: best-effort — cluster removal must not abort a charge
            logger.warning(
                "Failed to remove device from cluster after balance depletion for user %s",
                user_id,
                exc_info=True,
            )

    return (charged_amount, new_balance)


def bonus_claim_key(email: str) -> str:
    """SHA-256 of the mailbox address: the registration-bonus claim key."""
    return hashlib.sha256(mailbox_address(email).encode()).hexdigest()


async def claim_registration_bonus(db: AsyncSession, email: str) -> bool:
    """Record that this address got the registration bonus. Does NOT commit.

    Returns True only for the first claim of the mailbox, ever: the claim has no
    FK to users, so deleting the account and registering again does not reset it.
    Claims made before the mailbox key keep the old key (address lowercased,
    nothing dropped), and a deleted account cannot be re-keyed, so that key
    still blocks its exact address.
    """
    legacy_key = hashlib.sha256(email.strip().lower().encode()).hexdigest()
    legacy_claim = await db.scalar(
        select(RegistrationBonusClaim.email_hash).where(
            RegistrationBonusClaim.email_hash == legacy_key
        )
    )
    if legacy_claim is not None:
        return False
    result = await db.execute(
        pg_insert(RegistrationBonusClaim)
        .values(email_hash=bonus_claim_key(email))
        .on_conflict_do_nothing(index_elements=["email_hash"])
    )
    return cast(CursorResult, result).rowcount == 1


async def drop_cached_balance(user_id: UUID, redis: Redis) -> None:
    """Make the next get_balance() read the database. Call after the commit.

    The new balance is not written here: two commits can reach Redis in the other
    order, and the older balance would stay for BALANCE_CACHE_TTL.
    """
    cache_key = _balance_key(user_id)
    try:
        # The version first: it stops a reader that has the old balance already.
        await redis.setex(_version_key(user_id), BALANCE_CACHE_TTL, uuid4().hex)
    except RedisError:
        logger.warning("Redis SET failed for the version of %s", cache_key)
    with contextlib.suppress(RedisError):
        await redis.delete(cache_key)


async def get_ride_credit_cost(price: float, db: AsyncSession, redis: Redis) -> int:
    """Calculate the credit cost for a ride based on its price.

    Loads tier configuration from AppConfig (via config_service) and applies
    tier matching using ``RideCreditTiersConfig.get_credits_for_price()``.
    """
    tiers = await get_ride_credit_tiers(db, redis)
    return tiers.get_credits_for_price(price)


async def get_max_ride_credits(db: AsyncSession, redis: Redis) -> int:
    """Return the maximum credits value from ride_credit_tiers AppConfig.

    Used as threshold for low_balance_notified cleanup.
    """
    tiers = await get_ride_credit_tiers(db, redis)
    return max(t.credits for t in tiers.root)


ADD_CREDITS_STATEMENT_TIMEOUT = "5s"


class InsufficientCreditsError(ValueError):
    """A deduction would take the balance below zero."""


def is_lock_not_available(exc: BaseException) -> bool:
    """True for a NOWAIT lock conflict or a lock/statement timeout.

    asyncpg reports these as a generic DBAPIError, not OperationalError.
    """
    return isinstance(exc, DBAPIError) and any(
        msg in str(exc) for msg in ("could not obtain lock", "canceling statement due to")
    )


def integrity_constraint_name(exc: IntegrityError) -> str | None:
    """Name of the database constraint that raised `exc` (asyncpg), if known."""
    return getattr(getattr(exc.orig, "__cause__", None), "constraint_name", None)


def is_duplicate_purchase_credit(exc: IntegrityError) -> bool:
    """True when `exc` comes from the one-PURCHASE-credit-per-order index."""
    return integrity_constraint_name(exc) == "uq_credit_transactions_purchase_reference"


async def add_credits(
    user_id: UUID,
    amount: int,
    tx_type: TransactionType,
    reference_id: UUID | None,
    db: AsyncSession,
    redis: Redis,
    description: str | None = None,
    *,
    commit: bool = True,
) -> int:
    """Add credits to user balance (purchases, admin adjustments, refunds).

    Uses SELECT FOR UPDATE with 5s statement timeout (not NOWAIT) —
    acceptable latency for infrequent operations like purchases and
    admin adjustments.

    When commit=True (default), commits and drops the cached balance.
    When commit=False, flushes only — caller is responsible for commit
    and drop_cached_balance() (useful for multi-step atomic transactions).

    Returns new_balance.
    Raises HTTPException(503) on statement timeout and InsufficientCreditsError when
    a deduction other than PURCHASE_REFUND would take the balance below zero.
    """
    await db.execute(text(f"SET LOCAL statement_timeout = '{ADD_CREDITS_STATEMENT_TIMEOUT}'"))

    # populate_existing: a row this session already loaded would keep its old balance.
    stmt = (
        select(CreditBalance)
        .where(CreditBalance.user_id == user_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )

    try:
        result = await db.execute(stmt)
    except DBAPIError as e:
        if is_lock_not_available(e):
            raise_api_error(503, "SERVICE_UNAVAILABLE")
        raise

    balance_row = result.scalar_one_or_none()
    if balance_row is None:
        raise ValueError(f"CreditBalance not found for user {user_id}")

    new_balance = balance_row.balance + amount
    if amount < 0 and new_balance < 0 and tx_type != TransactionType.PURCHASE_REFUND:
        raise InsufficientCreditsError(f"Balance would be {new_balance}, cannot go below 0")
    balance_row.balance = new_balance

    db.add(
        CreditTransaction(
            user_id=user_id,
            type=tx_type,
            amount=amount,
            balance_after=new_balance,
            reference_id=reference_id,
            description=description,
        )
    )

    if commit:
        await db.commit()
        await drop_cached_balance(user_id, redis)
    else:
        await db.flush()

    # Clear low_balance_notified ONLY if new_balance >= threshold (PRD section 8)
    try:
        threshold = await get_max_ride_credits(db, redis)
        if new_balance >= threshold:
            await redis.delete(low_balance_notified_key(user_id))
    except (RedisError, OperationalError):
        logger.warning(
            "Failed to clear low_balance_notified for user %s",
            user_id,
            exc_info=True,
        )

    return new_balance


async def refund_credits(
    user_id: UUID,
    amount: int,
    reference_id: UUID,
    db: AsyncSession,
    redis: Redis,
) -> int:
    """Refund credits for a cancelled ride.

    Wrapper around add_credits with tx_type=RIDE_REFUND.

    Args:
        user_id: User to refund.
        amount: Credits to refund (must be positive).
        reference_id: Original ride ID (must not be None).
        db: Database session.
        redis: Redis client.

    Returns:
        New balance after refund.

    Raises:
        ValueError: If amount <= 0 or reference_id is None.
    """
    if amount <= 0:
        raise ValueError(f"Refund amount must be positive, got {amount}")
    if reference_id is None:
        raise ValueError("reference_id is required for refund")

    return await add_credits(
        user_id=user_id,
        amount=amount,
        tx_type=TransactionType.RIDE_REFUND,
        reference_id=reference_id,
        db=db,
        redis=redis,
    )


async def refund_credits_in_txn(
    user_id: UUID,
    amount: int,
    reference_id: UUID,
    db: AsyncSession,
) -> int:
    """Refund credits within an existing transaction (flush only, no commit).

    Uses SELECT FOR UPDATE NOWAIT — suitable for ping handler hot path.
    Caller must commit the transaction and call drop_cached_balance() afterwards.

    Args:
        user_id: User to refund.
        amount: Credits to refund (must be positive).
        reference_id: Original ride ID.
        db: Database session (caller controls commit).

    Returns:
        New balance after refund.

    Raises:
        ValueError: If amount <= 0 or CreditBalance not found.
        DBAPIError: If row lock cannot be obtained (NOWAIT); see is_lock_not_available().
    """
    if amount <= 0:
        raise ValueError(f"Refund amount must be positive, got {amount}")

    stmt = (
        select(CreditBalance)
        .where(CreditBalance.user_id == user_id)
        .with_for_update(nowait=True)
        .execution_options(populate_existing=True)
    )
    result = await db.execute(stmt)
    balance_row = result.scalar_one_or_none()

    if balance_row is None:
        raise ValueError(f"CreditBalance not found for user {user_id}")

    new_balance = balance_row.balance + amount
    balance_row.balance = new_balance

    db.add(
        CreditTransaction(
            user_id=user_id,
            type=TransactionType.RIDE_REFUND,
            amount=amount,
            balance_after=new_balance,
            reference_id=reference_id,
        )
    )

    await db.flush()

    return new_balance
