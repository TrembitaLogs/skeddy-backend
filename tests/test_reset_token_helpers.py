"""Tests for password reset Redis helper functions.

Covers:
- store_reset_code: code storage with hash and attempts
- verify_reset_code: code verification with attempt counting
- delete_reset_code: code cleanup after successful reset
"""

import hashlib
import json
import uuid
from unittest.mock import patch

import pytest
from fastapi import HTTPException

from app.config import settings
from app.services.auth_service import (
    _if_same_code,
    delete_reset_code,
    store_reset_code,
    verify_reset_code,
)

_IP = "203.0.113.1"

# ===========================================================================
# store_reset_code tests
# ===========================================================================


async def test_store_reset_code_stores_hash_and_zero_attempts(fake_redis):
    """store_reset_code stores JSON with code_hash and attempts=0."""
    code = "847291"
    email = "test@example.com"

    await store_reset_code(fake_redis, email, code)

    stored = await fake_redis.get(f"reset_code:{email}")
    assert stored is not None
    data = json.loads(stored)
    expected_hash = hashlib.sha256(code.encode()).hexdigest()
    assert data["code_hash"] == expected_hash
    assert data["attempts"] == 0


async def test_store_reset_code_uses_correct_ttl(fake_redis):
    """store_reset_code calls setex with 900-second TTL."""
    await store_reset_code(fake_redis, "ttl@example.com", "123456")

    setex_calls = fake_redis.setex.call_args_list
    code_setex = [c for c in setex_calls if "reset_code:ttl@example.com" in str(c)]
    assert len(code_setex) == 2  # under the reset_id and as the latest code
    assert {c[0][1] for c in code_setex} == {settings.RESET_CODE_TTL}


async def test_store_reset_code_overwrites_previous(fake_redis):
    """Second store_reset_code for the same email overwrites the first."""
    email = "overwrite@example.com"

    await store_reset_code(fake_redis, email, "111111")
    await store_reset_code(fake_redis, email, "222222")

    stored = await fake_redis.get(f"reset_code:{email}")
    data = json.loads(stored)
    expected_hash = hashlib.sha256(b"222222").hexdigest()
    assert data["code_hash"] == expected_hash
    assert data["attempts"] == 0


async def test_store_reset_code_different_emails_independent(fake_redis):
    """Codes for different emails are independent."""
    await store_reset_code(fake_redis, "a@example.com", "111111")
    await store_reset_code(fake_redis, "b@example.com", "222222")

    data_a = json.loads(await fake_redis.get("reset_code:a@example.com"))
    data_b = json.loads(await fake_redis.get("reset_code:b@example.com"))

    assert data_a["code_hash"] == hashlib.sha256(b"111111").hexdigest()
    assert data_b["code_hash"] == hashlib.sha256(b"222222").hexdigest()


# ===========================================================================
# verify_reset_code tests
# ===========================================================================


async def test_verify_reset_code_valid_code_returns_record(fake_redis):
    """verify_reset_code returns the record of a valid code."""
    email = "valid@example.com"
    code = "847291"
    await store_reset_code(fake_redis, email, code)

    result = await verify_reset_code(fake_redis, email, code, ip=_IP)
    assert result["attempts"] == 0


async def test_verify_reset_code_no_code_raises_401(fake_redis):
    """verify_reset_code raises 401 when no code exists for email."""
    with pytest.raises(HTTPException) as exc_info:
        await verify_reset_code(fake_redis, "nocode@example.com", "123456", ip=_IP)

    assert exc_info.value.status_code == 401
    assert exc_info.value.detail == "INVALID_RESET_CODE"


async def test_verify_reset_code_wrong_code_increments_attempts(fake_redis):
    """verify_reset_code increments attempts on wrong code."""
    email = "wrong@example.com"
    await store_reset_code(fake_redis, email, "847291")

    with pytest.raises(HTTPException):
        await verify_reset_code(fake_redis, email, "000000", ip=_IP)

    stored = await fake_redis.get(f"reset_code:{email}")
    data = json.loads(stored)
    assert data["attempts"] == 1


async def test_verify_reset_code_5_wrong_attempts_deletes_code(fake_redis):
    """After 5 wrong attempts, the code is deleted from Redis."""
    email = "maxattempts@example.com"
    await store_reset_code(fake_redis, email, "847291")

    # Manually set attempts to 5 to simulate 5 prior failures
    code_hash = hashlib.sha256(b"847291").hexdigest()
    await fake_redis.setex(
        f"reset_code:{email}",
        900,
        json.dumps({"code_hash": code_hash, "attempts": 5}),
    )

    with pytest.raises(HTTPException) as exc_info:
        await verify_reset_code(fake_redis, email, "847291", ip=_IP)

    assert exc_info.value.status_code == 401
    # Code should be deleted
    assert await fake_redis.get(f"reset_code:{email}") is None


# ===========================================================================
# delete_reset_code tests
# ===========================================================================


async def test_delete_reset_code_removes_key(fake_redis):
    """delete_reset_code removes the reset_code key from Redis."""
    email = "delete@example.com"
    await store_reset_code(fake_redis, email, "123456")
    record = json.loads(await fake_redis.get(f"reset_code:{email}"))

    await delete_reset_code(fake_redis, email, record)

    assert await fake_redis.get(f"reset_code:{email}") is None


# ===========================================================================
# Concurrency: attempt cap must hold under parallel guesses (real Redis)
# ===========================================================================


@pytest.fixture
async def real_redis():
    from redis.asyncio import Redis

    client = Redis.from_url(settings.REDIS_URL, decode_responses=True)
    try:
        await client.ping()
    except Exception:
        await client.aclose()
        pytest.skip("real Redis not available")
    yield client
    await client.aclose()


async def _forget(redis, email: str) -> None:
    async for key in redis.scan_iter(f"*:{email}*"):
        await redis.delete(key)


async def test_handled_code_leaves_a_newer_latest_code(real_redis):
    """Neither the deletion nor the failure record of code A touches code B."""
    email = f"newer-{uuid.uuid4().hex}@example.test"
    key = f"reset_code:{email}"
    try:
        old_id = await store_reset_code(real_redis, email, "111111")
        old = await verify_reset_code(real_redis, email, "111111", ip=_IP, reset_id=old_id)
        new_id = await store_reset_code(real_redis, email, "222222")
        latest = await real_redis.get(key)

        await _if_same_code(real_redis, "update", {**old, "attempts": 1}, key)
        await delete_reset_code(real_redis, email, old, old_id)

        assert await real_redis.get(key) == latest
        assert await real_redis.get(f"{key}:{old_id}") is None

        # The code's own copies do go, with their counters.
        await delete_reset_code(real_redis, email, json.loads(latest), new_id)
        assert [k async for k in real_redis.scan_iter(f"{key}*")] == []
    finally:
        await _forget(real_redis, email)


async def test_failed_guess_keeps_the_code_and_its_ttl(real_redis):
    email = f"ttl-{uuid.uuid4().hex}@example.test"
    key = f"reset_code:{email}"
    try:
        await store_reset_code(real_redis, email, "111111")
        with pytest.raises(HTTPException):
            await verify_reset_code(real_redis, email, "000000", ip=_IP)
        assert json.loads(await real_redis.get(key))["attempts"] == 1
        assert 0 < await real_redis.ttl(key) <= settings.RESET_CODE_TTL
    finally:
        await _forget(real_redis, email)


async def test_parallel_wrong_guesses_cannot_exceed_attempt_cap(real_redis):
    """A burst of parallel guesses gets at most RESET_CODE_MAX_ATTEMPTS comparisons."""
    import asyncio
    import secrets
    from unittest.mock import patch

    email = f"race-{uuid.uuid4().hex}@example.test"
    correct = "847291"
    await store_reset_code(real_redis, email, correct)
    # Pre-open pooled connections so the requests really interleave.
    await asyncio.gather(*(real_redis.ping() for _ in range(50)))

    async def attempt(code: str) -> str:
        try:
            await verify_reset_code(real_redis, email, code, ip=_IP)
            return "accepted"
        except HTTPException as exc:
            return str(exc.status_code)

    comparisons = 0
    real_compare = secrets.compare_digest

    def counting_compare(a: str, b: str) -> bool:
        nonlocal comparisons
        comparisons += 1
        return real_compare(a, b)

    guesses = [f"{900000 + i}" for i in range(49)] + [correct]
    try:
        with patch("app.services.auth_service.secrets.compare_digest", counting_compare):
            await asyncio.gather(*(attempt(g) for g in guesses))
    finally:
        await _forget(real_redis, email)

    assert comparisons <= settings.RESET_CODE_MAX_ATTEMPTS


async def test_new_reset_code_resets_attempt_counter(fake_redis):
    """Issuing a new code clears the counter left by an exhausted previous code."""
    email = "fresh@example.com"
    await store_reset_code(fake_redis, email, "111111")
    for _ in range(settings.RESET_CODE_MAX_ATTEMPTS):
        await fake_redis.incr(f"reset_code:{email}:attempts")

    await store_reset_code(fake_redis, email, "222222")

    assert await verify_reset_code(fake_redis, email, "222222", ip=_IP)


async def test_failed_guess_does_not_resurrect_invalidated_code(real_redis):
    """A slow wrong guess must not write back a code that was invalidated meanwhile.

    Simulates a parallel request hitting the cap (deleting the code) while this
    guess is between reading the code and recording its failure.
    """
    import secrets
    from unittest.mock import patch

    from redis import Redis as SyncRedis

    email = f"resurrect-{uuid.uuid4().hex}@example.test"
    key = f"reset_code:{email}"
    await store_reset_code(real_redis, email, "847291")
    real_compare = secrets.compare_digest
    sync_redis = SyncRedis.from_url(settings.REDIS_URL)

    def compare_while_cap_hit(a: str, b: str) -> bool:
        # The parallel request runs its cap invalidation while this guess compares.
        sync_redis.delete(key)
        return real_compare(a, b)

    try:
        with (
            patch("app.services.auth_service.secrets.compare_digest", compare_while_cap_hit),
            pytest.raises(HTTPException),
        ):
            await verify_reset_code(real_redis, email, "000000", ip=_IP)
        assert await real_redis.get(key) is None
    finally:
        sync_redis.close()
        await _forget(real_redis, email)


async def test_guess_during_reissue_does_not_kill_new_code(fake_redis):
    """A guess landing while a new code is being stored must not delete it.

    The previous code's counter is exhausted; a guess that runs right after the
    new code is written must count against the new code, not the stale counter.
    """
    email = "reissue@example.com"
    key = f"reset_code:{email}"
    await store_reset_code(fake_redis, email, "111111")
    for _ in range(settings.RESET_CODE_MAX_ATTEMPTS):
        await fake_redis.incr(f"{key}:attempts")

    real_setex = fake_redis.setex.side_effect

    async def setex_then_guess(k, ttl, value):
        await real_setex(k, ttl, value)
        if k == key:
            with pytest.raises(HTTPException):
                await verify_reset_code(fake_redis, email, "000000", ip=_IP)

    fake_redis.setex.side_effect = setex_then_guess
    await store_reset_code(fake_redis, email, "222222")

    stored = await fake_redis.get(key)
    assert stored is not None
    assert json.loads(stored)["code_hash"] == hashlib.sha256(b"222222").hexdigest()


async def test_code_stored_before_counter_existed_keeps_its_cap(fake_redis):
    """A code whose JSON already records failures (no counter key) keeps its cap."""
    email = "legacy@example.com"
    key = f"reset_code:{email}"
    code_hash = hashlib.sha256(b"847291").hexdigest()
    prior = settings.RESET_CODE_MAX_ATTEMPTS - 1
    await fake_redis.setex(key, 900, json.dumps({"code_hash": code_hash, "attempts": prior}))

    with (
        patch("app.services.auth_service.time.time", return_value=10**10),
        pytest.raises(HTTPException),
    ):
        await verify_reset_code(fake_redis, email, "000000", ip=_IP)

    assert json.loads(await fake_redis.get(key))["attempts"] == prior + 1
