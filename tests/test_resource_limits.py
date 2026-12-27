"""One account must not exhaust the memory, disk or connections that all users share."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, patch

import pytest
from firebase_admin import messaging
from firebase_admin.exceptions import InvalidArgumentError
from sqlalchemy import event, func, select
from sqlalchemy.exc import DBAPIError

from app.admin.views import AcceptFailureAdmin, UserAdmin
from app.models.accept_failure import AcceptFailure
from app.models.paired_device import PairedDevice
from app.models.ride import Ride
from app.models.user import User
from app.schemas.ping import AcceptFailureItem, RideStatusReport
from app.services import email_service
from app.services.fcm_service import send_push
from app.services.ping_service import stats, verification
from app.tasks import balance_reconciliation, ride_verification
from app.tasks.health_check import _set_offline_notified


async def _user(db, **kwargs) -> User:
    user = User(email=f"{uuid.uuid4()}@example.com", password_hash="x", **kwargs)
    db.add(user)
    await db.commit()
    return user


def _ride(user: User, deadline: datetime, **kwargs) -> Ride:
    return Ride(
        user_id=user.id,
        idempotency_key=str(uuid.uuid4()),
        event_type="ACCEPTED",
        ride_data={},
        ride_hash=uuid.uuid4().hex * 2,
        verification_deadline=deadline,
        **kwargs,
    )


@pytest.mark.asyncio
async def test_account_deletion_does_not_load_rides_and_failures(db_session):
    user = await _user(db_session)
    db_session.add(_ride(user, datetime.now(UTC)))
    db_session.add(AcceptFailure(user_id=user.id, reason="x"))
    await db_session.commit()

    statements: list[str] = []
    bind = db_session.get_bind()

    def record(conn, cursor, statement, *args):
        statements.append(statement)

    event.listen(bind, "before_cursor_execute", record)
    try:
        await db_session.delete(user)
        await db_session.commit()
    finally:
        event.remove(bind, "before_cursor_execute", record)

    assert statements
    assert not [s for s in statements if "FROM rides" in s or "FROM accept_failures" in s]
    assert await db_session.scalar(select(func.count()).select_from(Ride)) == 0
    assert await db_session.scalar(select(func.count()).select_from(AcceptFailure)) == 0


@pytest.mark.asyncio
async def test_accept_failures_stop_at_the_user_limit(db_session, monkeypatch):
    monkeypatch.setattr(stats, "MAX_ACCEPT_FAILURES_PER_USER", 5)
    user, other = await _user(db_session), await _user(db_session)
    items = [
        AcceptFailureItem(reason="x", timestamp=datetime.now(UTC).isoformat()) for _ in range(3)
    ]

    saved = [await stats.save_accept_failures(db_session, user.id, items) for _ in range(3)]

    assert saved == [3, 2, 0]
    assert await stats.save_accept_failures(db_session, other.id, items) == 3


@pytest.mark.asyncio
async def test_verify_rides_limit_reaches_every_ride(db_session, monkeypatch):
    monkeypatch.setattr(verification, "MAX_VERIFY_RIDES", 2)
    user = await _user(db_session)
    rides = [_ride(user, datetime.now(UTC) + timedelta(hours=h)) for h in range(1, 6)]
    db_session.add_all(rides)
    await db_session.commit()

    seen: list[str] = []
    for _ in range(3):
        batch = await verification.build_verify_rides(db_session, user.id, 60, None, None)
        assert len(batch) <= 2
        seen += batch
        await db_session.commit()

    assert sorted(seen) == sorted(r.ride_hash for r in rides)


@pytest.mark.asyncio
async def test_verify_rides_limit_reaches_every_ride_near_the_deadline(db_session, monkeypatch):
    """Interval 0: the ride past the limit comes with the next ping, not never."""
    monkeypatch.setattr(verification, "MAX_VERIFY_RIDES", 2)
    user = await _user(db_session)
    rides = [_ride(user, datetime.now(UTC) + timedelta(minutes=m)) for m in (5, 6, 7)]
    db_session.add_all([*rides, _ride(user, datetime.now(UTC) + timedelta(days=9))])
    await db_session.commit()

    batches = []
    for _ in range(2):
        batches.append(
            await verification.build_verify_rides(db_session, user.id, 0, 3_600_000, None)
        )
        await db_session.commit()

    assert batches[0] == [rides[0].ride_hash, rides[1].ride_hash]
    assert batches[1] == [rides[2].ride_hash, rides[0].ride_hash]


@pytest.mark.asyncio
async def test_report_reaches_a_pending_ride_behind_many_decided_ones(db_session):
    user = await _user(db_session)
    now = datetime.now(UTC)
    pending = _ride(user, now + timedelta(hours=1), created_at=now - timedelta(days=1))
    decided = [_ride(user, now, verification_status="CONFIRMED") for _ in range(501)]
    for ride in decided:
        ride.ride_hash = pending.ride_hash
    db_session.add_all([pending, *decided])
    await db_session.commit()
    report = [RideStatusReport(ride_hash=pending.ride_hash, present=False)]

    changed = [
        await verification.process_ride_status_reports(db_session, user.id, report)
        for _ in range(2)
    ]

    assert changed == [1, 0]
    reported = select(Ride.id).where(Ride.last_reported_present.is_(False))
    assert (await db_session.scalars(reported)).all() == [pending.id]


@pytest.mark.asyncio
async def test_expired_rides_are_processed_in_portions(db_session, fake_redis, monkeypatch):
    monkeypatch.setattr(verification, "MAX_EXPIRED_RIDES", 2)
    user = await _user(db_session)
    db_session.add_all([_ride(user, datetime.now(UTC) - timedelta(hours=h)) for h in range(1, 4)])
    await db_session.commit()

    pending = select(func.count()).select_from(Ride).where(Ride.verification_status == "PENDING")
    left = []
    for _ in range(2):
        await verification.process_expired_verifications(db_session, user.id, fake_redis)
        await db_session.commit()
        left.append(await db_session.scalar(pending))

    assert left == [1, 0]


@pytest.mark.asyncio
async def test_reconciliation_checks_rides_of_every_batch(db_session, caplog, monkeypatch):
    monkeypatch.setattr(balance_reconciliation, "RIDE_BATCH_SIZE", 2)
    user = await _user(db_session)
    db_session.add_all([_ride(user, datetime.now(UTC), credits_charged=1) for _ in range(5)])
    await db_session.commit()

    await balance_reconciliation.reconcile_ride_credits(user.id, db_session)

    assert caplog.text.count("RIDE_CREDIT_MISMATCH") == 5


@pytest.mark.asyncio
async def test_foreign_fcm_token_is_cleared_without_retry(db_session):
    user = await _user(db_session, fcm_token="foreign")
    error = messaging.SenderIdMismatchError("mismatch")

    with (
        patch("app.services.fcm_service.messaging.send", side_effect=error) as send,
        patch("app.services.fcm_service.asyncio.sleep", new_callable=AsyncMock) as sleep,
    ):
        assert await send_push(db_session, "foreign", "T", {}, user.id) is False

    send.assert_called_once()
    sleep.assert_not_called()
    assert await db_session.scalar(select(User.fcm_token).where(User.id == user.id)) is None


@pytest.mark.parametrize(
    "error",
    [
        messaging.UnregisteredError("gone"),
        messaging.SenderIdMismatchError("mismatch"),
        InvalidArgumentError("bad"),
    ],
)
@pytest.mark.asyncio
async def test_rejected_push_keeps_a_token_registered_meanwhile(db_session, error):
    user = await _user(db_session, fcm_token="new")

    with patch("app.services.fcm_service.messaging.send", side_effect=error):
        assert await send_push(db_session, "old", "T", {}, user.id) is False

    assert await db_session.scalar(select(User.fcm_token).where(User.id == user.id)) == "new"


@pytest.mark.asyncio
async def test_push_holds_no_transaction_while_sending(db_session):
    user = await _user(db_session)
    await db_session.scalar(select(User.id))
    open_transaction: list[bool] = []

    with patch(
        "app.services.fcm_service.messaging.send",
        side_effect=lambda _: open_transaction.append(db_session.in_transaction()),
    ):
        await send_push(db_session, "token", "T", {}, user.id)

    assert open_transaction == [False]


@pytest.mark.asyncio
async def test_health_check_survives_a_device_deleted_meanwhile(db_session):
    user = await _user(db_session)
    device = PairedDevice(user_id=user.id, device_id="d", device_token_hash="h", timezone="UTC")
    db_session.add(device)
    await db_session.commit()
    await db_session.execute(PairedDevice.__table__.delete())
    await db_session.commit()

    await _set_offline_notified(db_session, device, True)


@pytest.mark.asyncio
async def test_verification_fallback_continues_after_a_deadlock(fake_redis):
    users = [uuid.uuid4(), uuid.uuid4()]
    process = AsyncMock(side_effect=[DBAPIError("s", {}, Exception("deadlock detected")), []])
    sleep = AsyncMock(side_effect=[None, asyncio.CancelledError()])

    with (
        patch.object(ride_verification.redis_mod, "redis_client", fake_redis),
        patch.object(ride_verification, "AsyncSessionLocal"),
        patch.object(
            ride_verification, "get_users_with_expired_rides", AsyncMock(return_value=users)
        ),
        patch.object(ride_verification, "process_user_verifications", process),
        patch.object(ride_verification.asyncio, "sleep", sleep),
        pytest.raises(asyncio.CancelledError),
    ):
        await ride_verification.run_verification_fallback()

    assert [c.args[0] for c in process.await_args_list] == users


@pytest.mark.asyncio
async def test_smtp_exchange_has_a_total_time_limit(monkeypatch):
    monkeypatch.setattr(email_service, "_SMTP_TOTAL_TIMEOUT", 0.01)

    async def hang(*args, **kwargs):
        await asyncio.sleep(5)

    with patch("app.services.email_service.aiosmtplib.send", hang), pytest.raises(TimeoutError):
        await email_service._send_email("a@example.com", "s", "b", "Test")


def test_admin_does_not_load_whole_collections():
    collections = {r.key for r in User.__mapper__.relationships if r.uselist}
    assert collections <= {c.key for c in UserAdmin.column_details_exclude_list}
    assert collections <= {c.key for c in UserAdmin.form_excluded_columns}
    assert AcceptFailureAdmin.export_max_rows > 0
