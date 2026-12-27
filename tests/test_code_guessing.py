"""Run-5: guesses of reset and verification codes stay bounded across codes."""

import asyncio
import hashlib
import json
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest
from fastapi import HTTPException
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.database import get_db
from app.main import app
from app.models.user import User
from app.services.auth_service import (
    client_network,
    set_password,
    store_reset_code,
    store_verify_code,
    verify_reset_code,
    verify_verify_code,
)
from tests.conftest import _test_engine

_PASSWORD = "securePass1"
_CODE = "847291"
_WRONG = "000000"
_IP = "203.0.113.1"


@pytest.fixture
def no_backoff():
    """Each call is an hour after the previous one, so backoff never answers."""
    clock = iter(range(10**9, 10**12, 3600))
    with patch("app.services.auth_service.time.time", side_effect=lambda: next(clock)):
        yield


async def _status(coro) -> int:
    try:
        await coro
    except HTTPException as exc:
        return exc.status_code
    return 200


async def test_new_reset_code_does_not_renew_the_daily_guess_limit(fake_redis, no_backoff):
    email = "daily@example.com"
    for i in range(settings.CODE_MAX_FAILURES_PER_DAY):
        if i % settings.RESET_CODE_MAX_ATTEMPTS == 0:
            await store_reset_code(fake_redis, email, _CODE)
        assert await _status(verify_reset_code(fake_redis, email, _WRONG, ip=_IP)) == 401

    await store_reset_code(fake_redis, email, _CODE)

    assert await _status(verify_reset_code(fake_redis, email, _CODE, ip=_IP)) == 429


async def test_right_reset_code_clears_the_daily_counter(fake_redis):
    email = "owner@example.com"
    await store_reset_code(fake_redis, email, _CODE)
    await verify_reset_code(fake_redis, email, _CODE, ip=_IP)
    assert not [k for k in fake_redis._store if k.startswith("code_failures:")]


async def test_one_stranger_cannot_block_the_owners_reset_code(fake_redis, no_backoff):
    email = "blocked@example.com"
    for i in range(settings.CODE_MAX_FAILURES_PER_DAY + 20):
        if i % settings.RESET_CODE_MAX_ATTEMPTS == 0:
            await store_reset_code(fake_redis, email, _CODE)
        await _status(verify_reset_code(fake_redis, email, _WRONG, ip="198.51.100.9"))

    await store_reset_code(fake_redis, email, _CODE)

    # Requests past the stranger's own limit did not use up the total.
    total = int(fake_redis._store[f"code_failures:reset:{email}"])
    assert total == settings.CODE_MAX_FAILURES_PER_DAY
    assert await _status(verify_reset_code(fake_redis, email, _CODE, ip=_IP)) == 200


async def test_refused_requests_do_not_use_up_the_codes_attempts(fake_redis, no_backoff):
    email = "refused@example.com"
    stranger = "198.51.100.9"
    fake_redis._store[f"code_failures:reset:{email}:{stranger}"] = str(
        settings.CODE_MAX_FAILURES_PER_DAY
    )
    await store_reset_code(fake_redis, email, _CODE)

    for _ in range(settings.RESET_CODE_MAX_ATTEMPTS + 1):
        assert await _status(verify_reset_code(fake_redis, email, _WRONG, ip=stranger)) == 429

    assert await _status(verify_reset_code(fake_redis, email, _CODE, ip=_IP)) == 200


async def test_total_limit_stops_guesses_from_many_networks(fake_redis, no_backoff):
    email = "spread@example.com"
    for i in range(settings.CODE_MAX_FAILURES_PER_DAY_TOTAL):
        if i % settings.RESET_CODE_MAX_ATTEMPTS == 0:
            await store_reset_code(fake_redis, email, _CODE)
        ip = f"198.51.{i // 250}.{i % 250}"
        assert await _status(verify_reset_code(fake_redis, email, _WRONG, ip=ip)) == 401

    await store_reset_code(fake_redis, email, _CODE)

    assert await _status(verify_reset_code(fake_redis, email, _CODE, ip=_IP)) == 429


async def test_tagged_account_elsewhere_cannot_block_verification(fake_redis, no_backoff):
    for _ in range(settings.CODE_MAX_FAILURES_PER_DAY + 5):
        await store_verify_code(fake_redis, "stranger", _CODE)
        await _status(
            verify_verify_code(
                fake_redis,
                "stranger",
                _WRONG,
                current_email="ann+x@example.com",
                ip="198.51.100.9",
            )
        )
    await store_verify_code(fake_redis, "owner", _CODE)
    assert (
        await _status(
            verify_verify_code(fake_redis, "owner", _CODE, current_email="ann@example.com", ip=_IP)
        )
        == 200
    )


@pytest.mark.parametrize(
    ("ip", "network"),
    [
        ("203.0.113.1", "203.0.113.1"),
        ("2001:db8:1:2:aaaa::1", "2001:db8:1:2::"),
        ("2001:db8:1:2:bbbb::9", "2001:db8:1:2::"),
        ("::ffff:203.0.113.1", "203.0.113.1"),
        ("unknown", "unknown"),
    ],
)
def test_client_network(ip, network):
    assert client_network(ip) == network


async def _request_reset(app_client, mock_send, email: str) -> tuple[str, str]:
    resp = await app_client.post("/api/v1/auth/request-reset", json={"email": email})
    assert resp.status_code == 200
    return resp.json()["reset_id"], mock_send.call_args[0][1]


async def _reset(app_client, email: str, code: str, reset_id: str | None):
    body = {"email": email, "code": code, "new_password": "newSecurePass2"}
    if reset_id is not None:
        body["reset_id"] = reset_id
    return await app_client.post("/api/v1/auth/reset-password", json=body)


@patch("app.routers.auth.send_password_reset_code", new_callable=AsyncMock)
async def test_a_strangers_request_does_not_replace_the_owners_code(mock_send, app_client):
    email = "two-codes@example.com"
    await _register(app_client, email)
    owner_id, owner_code = await _request_reset(app_client, mock_send, email)
    other_id, other_code = await _request_reset(app_client, mock_send, email)

    assert (await _reset(app_client, email, owner_code, owner_id)).status_code == 200

    # The other code was issued for the old password: it ends with it.
    for reset_id in (other_id, None):
        resp = await _reset(app_client, email, other_code, reset_id)
        assert resp.status_code == 401
        assert resp.json()["error"]["code"] == "INVALID_RESET_CODE"


@patch("app.routers.auth.send_password_reset_code", new_callable=AsyncMock)
async def test_wrong_guesses_without_the_id_do_not_burn_the_owners_code(mock_send, app_client):
    email = "burn@example.com"
    await _register(app_client, email)
    reset_id, code = await _request_reset(app_client, mock_send, email)
    wrong = "111111" if code != "111111" else "222222"
    for _ in range(3):
        await _reset(app_client, email, wrong, None)

    assert (await _reset(app_client, email, code, reset_id)).status_code == 200


@patch("app.routers.auth.send_password_reset_code", new_callable=AsyncMock)
async def test_client_without_reset_id_uses_the_latest_code(mock_send, app_client):
    email = "old-client@example.com"
    await _register(app_client, email)
    await _request_reset(app_client, mock_send, email)
    _, code = await _request_reset(app_client, mock_send, email)

    assert (await _reset(app_client, email, code, None)).status_code == 200


@patch("app.routers.auth.send_password_reset_code", new_callable=AsyncMock)
async def test_a_stale_code_does_not_delete_a_newer_one(mock_send, app_client):
    email = "stale@example.com"
    await _register(app_client, email)
    first_id, first = await _request_reset(app_client, mock_send, email)
    stale_id, stale = await _request_reset(app_client, mock_send, email)
    assert (await _reset(app_client, email, first, first_id)).status_code == 200
    _, newest = await _request_reset(app_client, mock_send, email)

    assert (await _reset(app_client, email, stale, stale_id)).status_code == 401

    assert (await _reset(app_client, email, newest, None)).status_code == 200


async def test_reset_waiting_for_another_password_change_is_refused(app_client, fake_redis):
    """The code was live when the request came, but not once the other change committed."""
    # Real connections: the race is between two transactions.
    maker = async_sessionmaker(_test_engine, class_=AsyncSession, expire_on_commit=False)

    async def own_session():
        async with maker() as s:
            yield s

    email = f"two-resets-{uuid4()}@example.com"
    async with maker() as s:
        s.add(User(email=email, password_hash="old"))
        await s.commit()
    reset_id = await store_reset_code(fake_redis, email, _CODE)
    app.dependency_overrides[get_db] = own_session
    try:
        async with maker() as s:
            user = (await s.execute(select(User).where(User.email == email))).scalar_one()
            await set_password(s, user, "first-reset")
            await s.flush()
            second = asyncio.create_task(_reset(app_client, email, _CODE, reset_id))
            await asyncio.sleep(0.5)
            assert not second.done()  # waits for the row lock
            await s.commit()
        assert (await second).status_code == 401
        async with maker() as s:
            stored = await s.scalar(select(User.password_hash).where(User.email == email))
        assert stored == "first-reset"
    finally:
        async with maker() as s:
            await s.execute(delete(User).where(User.email == email))
            await s.commit()


async def test_verification_guesses_are_shared_by_tagged_accounts(fake_redis, no_backoff):
    for i in range(settings.CODE_MAX_FAILURES_PER_DAY):
        user = f"user-{i}"
        await store_verify_code(fake_redis, user, _CODE)
        status = await _status(
            verify_verify_code(
                fake_redis, user, _WRONG, current_email=f"ann+{i}@example.com", ip=_IP
            )
        )
        assert status == 401

    await store_verify_code(fake_redis, "last", _CODE)

    status = await _status(
        verify_verify_code(fake_redis, "last", _CODE, current_email="ann+last@example.com", ip=_IP)
    )
    assert status == 429


@patch("app.routers.auth.send_password_reset_code", new_callable=AsyncMock)
async def test_reset_password_answers_the_same_for_unknown_email(mock_send, app_client):
    """Two quick wrong codes must not show whether the email has an account."""
    known, unknown = "known@example.com", "unknown@example.com"
    resp = await app_client.post(
        "/api/v1/auth/register", json={"email": known, "password": _PASSWORD}
    )
    assert resp.status_code == 201

    answers = {}
    for email in (known, unknown):
        await app_client.post("/api/v1/auth/request-reset", json={"email": email})
        body = {"email": email, "code": _WRONG, "new_password": "newSecurePass2"}
        replies = [
            await app_client.post("/api/v1/auth/reset-password", json=body) for _ in range(2)
        ]
        answers[email] = [(r.status_code, r.json()["error"]["code"]) for r in replies]

    assert answers[known] == answers[unknown]
    mock_send.assert_awaited_once()


async def _register(app_client, email: str) -> tuple[str, dict]:
    resp = await app_client.post(
        "/api/v1/auth/register", json={"email": email, "password": _PASSWORD}
    )
    data = resp.json()
    return data["user_id"], {"Authorization": f"Bearer {data['access_token']}"}


async def test_code_confirms_only_the_address_of_its_own_record(
    app_client, fake_redis, db_session
):
    """The stored code changes between the two reads of verify-email (X-0a5678924e)."""
    victim, own = "victim@example.com", "own@example.com"
    user_id, headers = await _register(app_client, victim)
    key = f"verify_code:{user_id}"
    code_hash = hashlib.sha256(_CODE.encode()).hexdigest()
    first = json.dumps({"code_hash": "0" * 64, "attempts": 0, "email": victim})
    second = json.dumps({"code_hash": code_hash, "attempts": 0, "new_email": own})
    records = iter([first, second])
    real_get = fake_redis.get.side_effect

    async def racing_get(k):
        return next(records) if k == key else await real_get(k)

    fake_redis.get.side_effect = racing_get

    resp = await app_client.post(
        "/api/v1/auth/verify-email", json={"code": _CODE}, headers=headers
    )

    assert resp.status_code == 200
    db_session.expire_all()
    emails = (await db_session.execute(select(User.email).where(User.email_verified))).scalars()
    assert list(emails) == [own]


async def test_initial_code_does_not_confirm_another_address(app_client, fake_redis):
    user_id, headers = await _register(app_client, "current@example.com")
    await store_verify_code(fake_redis, user_id, _CODE, email="previous@example.com")

    resp = await app_client.post(
        "/api/v1/auth/verify-email", json={"code": _CODE}, headers=headers
    )

    assert resp.status_code == 401
    assert resp.json()["error"]["code"] == "INVALID_VERIFICATION_CODE"
