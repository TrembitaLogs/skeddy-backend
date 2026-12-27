import logging
import uuid
from datetime import UTC, datetime, timedelta
from typing import cast

from redis.asyncio import Redis
from sqlalchemy import case, func, or_, select
from sqlalchemy import update as sa_update
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.config import settings
from app.models.ride import Ride, VerificationStatus
from app.schemas.ping import RideStatusReport
from app.services.credit_service import is_lock_not_available, refund_credits_in_txn

logger = logging.getLogger(__name__)

DEFAULT_CYCLE_DURATION_MS = settings.DEFAULT_CYCLE_DURATION_MS
SAFETY_MULTIPLIER = settings.SAFETY_MULTIPLIER

# Row limits of one call: a user can store any number of rides, and later calls
# take the rest. 100 is also the most statuses that one ping can report.
MAX_VERIFY_RIDES = 100
MAX_EXPIRED_RIDES = 200


async def process_ride_status_reports(
    db: AsyncSession,
    user_id: uuid.UUID,
    ride_statuses: list[RideStatusReport] | None,
) -> int:
    """Process ride verification status reports from Search App.

    For each report, finds the matching PENDING rides (by ride_hash + user_id)
    and updates:
    - last_reported_present: set to the reported value (true/false)
    - disappeared_at: recorded on first present=false (never overwritten)

    Unknown ride_hashes are silently ignored.

    Args:
        db: Database session (caller is responsible for committing).
        user_id: User UUID who owns the rides.
        ride_statuses: List of RideStatusReport from ping request.

    Returns:
        Number of rides whose reported status changed.
    """
    if not ride_statuses:
        return 0

    # Build hash -> present map (last value wins if duplicates)
    report_map: dict[str, bool] = {r.ride_hash: r.present for r in ride_statuses}

    present = Ride.ride_hash.in_([h for h, seen in report_map.items() if seen])
    # Hashes can repeat across rides, so any number of rows can match: update them
    # in the database. Decided rides and repeated reports are skipped.
    # Locked in id order, like the other writers of rides, to avoid deadlocks.
    locked = aliased(Ride)
    matching = (
        select(locked.id)
        .where(
            locked.user_id == user_id,
            locked.verification_status == VerificationStatus.PENDING,
            locked.ride_hash.in_(list(report_map)),
        )
        .order_by(locked.id)
        .with_for_update()
    )
    result = cast(
        CursorResult[tuple[()]],
        await db.execute(
            sa_update(Ride)
            .where(Ride.id.in_(matching), Ride.last_reported_present.is_distinct_from(present))
            .values(
                last_reported_present=present,
                disappeared_at=case(
                    (present, Ride.disappeared_at),
                    else_=func.coalesce(Ride.disappeared_at, datetime.now(UTC)),
                ),
            )
        ),
    )
    return result.rowcount


async def process_expired_verifications(
    db: AsyncSession,
    user_id: uuid.UUID,
    redis: Redis,
) -> list[dict]:
    """Process PENDING rides with expired verification_deadline (PRD section 6, step 5).

    For each expired ride, decides based on last_reported_present:
    - true or NULL  -> CONFIRMED  (ride is on track, keep credits)
    - false         -> CANCELLED  (ride disappeared, refund credits)

    Uses atomic ``UPDATE ... WHERE verification_status = 'PENDING'`` with
    rowcount check to prevent double-processing with the background
    ride_verification task.

    For CANCELLED rides with credits_charged > 0, the refund (CreditBalance +
    CreditTransaction) happens in the **same savepoint** as the status change --
    one COMMIT covers both (PRD section 6, "double-processing protection").

    Caller must commit the transaction afterwards and may use the returned info
    to send FCM pushes and update Redis balance cache.

    Args:
        db: Database session (caller controls commit).
        user_id: User whose rides to process.
        redis: Redis client (for balance cache update after commit).

    Returns:
        List of dicts for each CANCELLED ride that was refunded::

            [{"ride_id": UUID, "credits_refunded": int, "new_balance": int}]

        Empty list when nothing was cancelled/refunded.
    """
    now = datetime.now(UTC)

    result = await db.execute(
        select(Ride)
        .where(
            Ride.user_id == user_id,
            Ride.verification_status == VerificationStatus.PENDING,
            Ride.verification_deadline < now,
        )
        .order_by(Ride.verification_deadline)
        .limit(MAX_EXPIRED_RIDES)
    )
    # Lock rows in id order, like the ORM flush of a concurrent ping, so that the
    # two transactions cannot deadlock.
    expired_rides = sorted(result.scalars().all(), key=lambda r: r.id)

    if not expired_rides:
        return []

    cancelled_with_refund: list[dict] = []

    for ride in expired_rides:
        # Capture scalar values before the savepoint -- sa_update() inside
        # begin_nested() expires ORM instances, making attribute access
        # unsafe after a savepoint rollback.
        ride_id = ride.id
        credits_charged = ride.credits_charged
        new_status = (
            VerificationStatus.CANCELLED
            if ride.last_reported_present is False
            else VerificationStatus.CONFIRMED
        )

        try:
            async with db.begin_nested():
                # Atomic status change -- double-processing protection.
                # If another process (background task or concurrent ping)
                # already handled this ride, rowcount will be 0.
                stmt = (
                    sa_update(Ride)
                    .where(
                        Ride.id == ride_id,
                        Ride.verification_status == VerificationStatus.PENDING,
                    )
                    .values(
                        verification_status=new_status,
                        verified_at=now,
                    )
                )
                update_result = cast(CursorResult[tuple[()]], await db.execute(stmt))

                if update_result.rowcount == 0:
                    # Another process already handled this ride -- skip.
                    logger.debug(
                        "Ride %s already processed by another handler",
                        ride_id,
                    )
                    continue

                # CANCELLED with credits -> refund in the same savepoint.
                if new_status == VerificationStatus.CANCELLED and credits_charged > 0:
                    new_balance = await refund_credits_in_txn(
                        user_id=user_id,
                        amount=credits_charged,
                        reference_id=ride_id,
                        db=db,
                    )

                    # Record refunded amount on the ride.
                    await db.execute(
                        sa_update(Ride)
                        .where(Ride.id == ride_id)
                        .values(credits_refunded=credits_charged)
                    )

                    cancelled_with_refund.append(
                        {
                            "ride_id": ride_id,
                            "credits_refunded": credits_charged,
                            "new_balance": new_balance,
                        }
                    )

            # Savepoint committed -- log the outcome.
            if new_status == VerificationStatus.CONFIRMED:
                logger.info("RIDE_AUTO_CONFIRMED: ride_id=%s", ride_id)
            else:
                logger.info("RIDE_AUTO_CANCELLED: ride_id=%s", ride_id)

        except DBAPIError as exc:
            if is_lock_not_available(exc):
                # CreditBalance row is locked by another process.
                # Savepoint was rolled back -- ride stays PENDING.
                # Will be retried on next ping or by background task.
                logger.warning(
                    "RIDE_REFUND_LOCK_FAILED: ride_id=%s, will retry",
                    ride_id,
                )
                continue
            raise

    return cancelled_with_refund


def _get_cycle_duration_seconds(
    cycle_duration_ms: int | None,
    last_interval_sent: int | None,
) -> float:
    """Estimate cycle duration in seconds for interval=0 threshold calculation.

    Priority:
    1. cycle_duration_ms from ping request (converted to seconds)
    2. last_interval_sent * 2 from previous ping response (approximation:
       full cycle = interval + search time = interval * 2)
    3. DEFAULT_CYCLE_DURATION_MS / 1000 as final fallback
    """
    if cycle_duration_ms is not None:
        return cycle_duration_ms / 1000
    if last_interval_sent is not None:
        return last_interval_sent * 2
    return DEFAULT_CYCLE_DURATION_MS / 1000


async def build_verify_rides(
    db: AsyncSession,
    user_id: uuid.UUID,
    check_interval_minutes: int,
    cycle_duration_ms: int | None,
    last_interval_sent: int | None,
) -> list[str]:
    """Build throttled list of ride hashes for Search App to verify.

    Selects PENDING rides whose verification_deadline has not yet passed,
    applying per-ride throttle logic based on check_interval_minutes:

    - interval > 0: include ride if never checked before OR enough time
      has elapsed since last_verification_requested_at.
    - interval == 0: include ride only when it is close to its deadline
      (within cycle_duration * SAFETY_MULTIPLIER seconds).

    Updates last_verification_requested_at for all included rides in a
    single bulk UPDATE.  Caller is responsible for committing.

    Args:
        db: Database session (caller controls commit).
        user_id: User whose rides to check.
        check_interval_minutes: Min minutes between checks per ride.
            0 = check only right before the deadline.
        cycle_duration_ms: Last cycle duration from ping request (ms).
        last_interval_sent: Last interval_seconds sent to device (for fallback).

    Returns:
        List of ride_hash strings for rides that should be verified.
    """
    now = datetime.now(UTC)

    if check_interval_minutes == 0:
        # Special case: check only when close to the deadline.
        cycle_duration_s = _get_cycle_duration_seconds(cycle_duration_ms, last_interval_sent)
        threshold = timedelta(seconds=cycle_duration_s * SAFETY_MULTIPLIER)
        due = Ride.verification_deadline - now <= threshold
    else:
        due = or_(
            Ride.last_verification_requested_at.is_(None),
            Ride.last_verification_requested_at <= now - timedelta(minutes=check_interval_minutes),
        )

    # Only due rides count towards the row limit, and those that waited longest
    # since the last check come first: the limit never hides a ride for good.
    result = await db.execute(
        select(Ride)
        .where(
            Ride.user_id == user_id,
            Ride.verification_status == VerificationStatus.PENDING,
            Ride.verification_deadline > now,
            due,
        )
        .order_by(
            Ride.last_verification_requested_at.nulls_first(),
            Ride.verification_deadline,
        )
        .limit(MAX_VERIFY_RIDES)
    )
    included = result.scalars().all()

    if not included:
        return []

    # Bulk update last_verification_requested_at for included rides.
    ride_ids = [r.id for r in included]
    await db.execute(
        sa_update(Ride).where(Ride.id.in_(ride_ids)).values(last_verification_requested_at=now)
    )

    return [ride.ride_hash for ride in included]
