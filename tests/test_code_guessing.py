"""Run-5: guesses of reset and verification codes stay bounded across codes."""

import hashlib
import json
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException
from sqlalchemy import select

from app.config import settings
from app.models.user import User
from app.services.auth_service import (
    store_reset_code,
    store_verify_code,
    verify_reset_code,
    verify_verify_code,
)

_PASSWORD = "securePass1"
_CODE = "847291"
_WRONG = "000000"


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
        assert await _status(verify_reset_code(fake_redis, email, _WRONG)) == 401

    await store_reset_code(fake_redis, email, _CODE)

    assert await _status(verify_reset_code(fake_redis, email, _CODE)) == 429


async def test_right_reset_code_clears_the_daily_counter(fake_redis):
    email = "owner@example.com"
    await store_reset_code(fake_redis, email, _CODE)
    await verify_reset_code(fake_redis, email, _CODE)
    assert await fake_redis.get(f"code_failures:reset:{email}") is None


async def test_verification_guesses_are_shared_by_tagged_accounts(fake_redis, no_backoff):
    for i in range(settings.CODE_MAX_FAILURES_PER_DAY):
        user = f"user-{i}"
        await store_verify_code(fake_redis, user, _CODE)
        status = await _status(
            verify_verify_code(fake_redis, user, _WRONG, current_email=f"ann+{i}@example.com")
        )
        assert status == 401

    await store_verify_code(fake_redis, "last", _CODE)

    status = await _status(
        verify_verify_code(fake_redis, "last", _CODE, current_email="ann+last@example.com")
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
