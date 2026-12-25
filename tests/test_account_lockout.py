"""Tests for account lockout (S-05): progressive lockout per email after failed logins."""

from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from redis.exceptions import RedisError

from app.services.auth_service import (
    _LOCKOUT_TOTAL_THRESHOLD,
    clear_login_attempts,
    record_failed_login,
    reserve_login_attempt,
)


def _make_redis(store: dict[str, str] | None = None):
    """Build a minimal fake Redis for lockout tests."""
    if store is None:
        store = {}

    async def mock_get(key):
        return store.get(key)

    async def mock_incr(key):
        current = int(store.get(key, "0"))
        store[key] = str(current + 1)
        return current + 1

    async def mock_expire(key, ttl, **_kwargs):
        return 1 if key in store else 0

    async def mock_ttl(key):
        return 900 if key in store else -2

    async def mock_delete(*keys):
        for key in keys:
            store.pop(key, None)

    redis = AsyncMock()
    redis.get = AsyncMock(side_effect=mock_get)
    redis.incr = AsyncMock(side_effect=mock_incr)
    redis.expire = AsyncMock(side_effect=mock_expire)
    redis.ttl = AsyncMock(side_effect=mock_ttl)
    redis.delete = AsyncMock(side_effect=mock_delete)
    redis._store = store
    return redis


class TestReserveLoginAttempt:
    """Tests for reserve_login_attempt function."""

    @pytest.mark.asyncio
    async def test_first_attempt_is_counted_and_allowed(self):
        redis = _make_redis()
        assert await reserve_login_attempt(redis, "user@example.com") == 1
        assert redis._store["login_attempts:user@example.com"] == "1"

    @pytest.mark.asyncio
    async def test_fifth_attempt_is_allowed(self):
        redis = _make_redis({"login_attempts:user@example.com": "4"})
        assert await reserve_login_attempt(redis, "user@example.com") == 5

    @pytest.mark.asyncio
    async def test_attempt_after_five_is_locked(self):
        redis = _make_redis({"login_attempts:user@example.com": "5"})
        with pytest.raises(HTTPException) as exc_info:
            await reserve_login_attempt(redis, "user@example.com")
        assert exc_info.value.status_code == 429
        assert exc_info.value.detail == "ACCOUNT_LOCKED"

    @pytest.mark.asyncio
    async def test_sets_counter_ttl_without_extending_a_lockout(self):
        redis = _make_redis()
        await reserve_login_attempt(redis, "user@example.com")
        redis.expire.assert_called_once_with("login_attempts:user@example.com", 3600, nx=True)

    @pytest.mark.asyncio
    async def test_graceful_on_redis_failure(self):
        """Allows the attempt when Redis is unavailable."""
        redis = AsyncMock()
        redis.incr = AsyncMock(side_effect=RedisError("connection lost"))
        assert await reserve_login_attempt(redis, "user@example.com") is None


class TestLockoutPerClient:
    """Run-5: a stranger's wrong passwords must not lock the owner out."""

    @pytest.mark.asyncio
    async def test_one_network_locks_only_itself(self):
        redis = _make_redis()
        for _ in range(5):
            await reserve_login_attempt(redis, "user@example.com", "198.51.100.9")
        for _ in range(200):
            with pytest.raises(HTTPException):
                await reserve_login_attempt(redis, "user@example.com", "198.51.100.9")

        assert redis._store["login_attempts:user@example.com"] == "5"
        assert await reserve_login_attempt(redis, "user@example.com", "203.0.113.1") == 1

    @pytest.mark.asyncio
    async def test_total_ceiling_locks_every_network(self):
        redis = _make_redis({"login_attempts:user@example.com": str(_LOCKOUT_TOTAL_THRESHOLD)})
        with pytest.raises(HTTPException) as exc_info:
            await reserve_login_attempt(redis, "user@example.com", "203.0.113.1")
        assert exc_info.value.detail == "ACCOUNT_LOCKED"

    @pytest.mark.asyncio
    async def test_lockout_time_starts_on_the_client_counter(self):
        redis = _make_redis()
        await record_failed_login(redis, "user@example.com", 5, "203.0.113.1")
        redis.expire.assert_called_once_with("login_attempts:user@example.com:203.0.113.1", 900)


class TestRecordFailedLogin:
    """Tests for record_failed_login function."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("attempts", "ttl"), [(5, 900)])
    async def test_sets_tier_ttl(self, attempts, ttl):
        redis = _make_redis({"login_attempts:user@example.com": str(attempts)})
        await record_failed_login(redis, "user@example.com", attempts)
        redis.expire.assert_called_once_with("login_attempts:user@example.com", ttl)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("attempts", [1, 4])
    async def test_below_threshold_keeps_ttl(self, attempts):
        """A slow earlier failure must not reset a lockout that a later one started."""
        redis = _make_redis({"login_attempts:user@example.com": "5"})
        await record_failed_login(redis, "user@example.com", attempts)
        redis.expire.assert_not_called()

    @pytest.mark.asyncio
    async def test_does_not_increment(self):
        """The attempt was already counted by reserve_login_attempt."""
        redis = _make_redis({"login_attempts:user@example.com": "2"})
        await record_failed_login(redis, "user@example.com", 2)
        assert redis._store["login_attempts:user@example.com"] == "2"

    @pytest.mark.asyncio
    async def test_noop_when_reservation_failed(self):
        redis = _make_redis()
        await record_failed_login(redis, "user@example.com", None)
        redis.expire.assert_not_called()

    @pytest.mark.asyncio
    async def test_graceful_on_redis_failure(self):
        """Does not raise when Redis is unavailable."""
        redis = AsyncMock()
        redis.expire = AsyncMock(side_effect=RedisError("connection lost"))
        await record_failed_login(redis, "user@example.com", 3)


class TestClearLoginAttempts:
    """Tests for clear_login_attempts function."""

    @pytest.mark.asyncio
    async def test_clears_counter(self):
        """Successful login clears the counter."""
        redis = _make_redis({"login_attempts:user@example.com": "3"})
        await clear_login_attempts(redis, "user@example.com")
        assert "login_attempts:user@example.com" not in redis._store

    @pytest.mark.asyncio
    async def test_graceful_on_redis_failure(self):
        """Does not raise when Redis is unavailable."""
        redis = AsyncMock()
        redis.delete = AsyncMock(side_effect=RedisError("connection lost"))
        await clear_login_attempts(redis, "user@example.com")


class TestLockoutIntegration:
    """Integration tests via HTTP endpoints."""

    @pytest.mark.asyncio
    async def test_login_returns_429_when_locked(self, app_client, fake_redis):
        """Login endpoint returns 429 when account is locked."""
        fake_redis._store["login_attempts:locked@example.com:127.0.0.1"] = "5"
        resp = await app_client.post(
            "/api/v1/auth/login",
            json={"email": "locked@example.com", "password": "any"},
        )
        assert resp.status_code == 429

    @pytest.mark.asyncio
    async def test_failed_login_increments_counter(self, app_client, fake_redis, db_session):
        """Failed login attempt increments the lockout counter."""
        resp = await app_client.post(
            "/api/v1/auth/login",
            json={"email": "nouser@example.com", "password": "wrongpass"},
        )
        assert resp.status_code == 401
        assert "login_attempts:nouser@example.com" in fake_redis._store

    @pytest.mark.asyncio
    async def test_successful_login_clears_counter(self, app_client, fake_redis, db_session):
        """Successful login clears the lockout counter."""
        from app.models.user import User
        from app.services.auth_service import hash_password

        user = User(email="good@example.com", password_hash=hash_password("correct123"))
        db_session.add(user)
        await db_session.commit()

        fake_redis._store["login_attempts:good@example.com:127.0.0.1"] = "3"

        resp = await app_client.post(
            "/api/v1/auth/login",
            json={"email": "good@example.com", "password": "correct123"},
        )
        assert resp.status_code == 200
        assert not [k for k in fake_redis._store if k.startswith("login_attempts:")]


_KEY = "login_attempts:{}:127.0.0.1"
_PW = "securePass1"


class TestAttemptReservedBeforePasswordCheck:
    """The attempt is counted before bcrypt runs, so concurrent guesses
    cannot all pass the lockout check while the counter is still low."""

    @pytest.mark.asyncio
    async def test_login(self, app_client, fake_redis, monkeypatch):
        seen = []

        def fake_verify(password, password_hash):
            seen.append(fake_redis._store.get(_KEY.format("race@example.com")))
            return False

        monkeypatch.setattr("app.routers.auth.verify_password", fake_verify)
        resp = await app_client.post(
            "/api/v1/auth/login", json={"email": "race@example.com", "password": "wrong"}
        )
        assert resp.status_code == 401
        assert seen == ["1"]

    @pytest.mark.asyncio
    async def test_search_login(self, app_client, fake_redis, monkeypatch):
        seen = []

        def fake_verify(password, password_hash):
            seen.append(fake_redis._store.get(_KEY.format("race2@example.com")))
            return False

        monkeypatch.setattr("app.services.pairing_service.verify_password", fake_verify)
        resp = await app_client.post(
            "/api/v1/auth/search-login",
            json={
                "email": "race2@example.com",
                "password": "wrong",
                "device_id": "race-dev",
                "timezone": "UTC",
            },
        )
        assert resp.status_code == 401
        assert seen == ["1"]

    @pytest.mark.asyncio
    async def test_sixth_attempt_is_locked_even_with_correct_password(
        self, app_client, fake_redis
    ):
        """Five reserved attempts lock the account; a later correct password gets 429."""
        await app_client.post(
            "/api/v1/auth/register", json={"email": "six@example.com", "password": _PW}
        )
        for _ in range(5):
            resp = await app_client.post(
                "/api/v1/auth/login", json={"email": "six@example.com", "password": "wrong"}
            )
            assert resp.status_code == 401
        resp = await app_client.post(
            "/api/v1/auth/login", json={"email": "six@example.com", "password": _PW}
        )
        assert resp.status_code == 429
        assert resp.json()["error"]["code"] == "ACCOUNT_LOCKED"


async def _reauth(app_client, route, token, password):
    headers = {"Authorization": f"Bearer {token}"}
    if route == "change-password":
        return await app_client.post(
            "/api/v1/auth/change-password",
            json={"current_password": password, "new_password": "newSecure2"},
            headers=headers,
        )
    if route == "change-email":
        return await app_client.post(
            "/api/v1/auth/change-email",
            json={"new_email": "moved@example.com", "password": password},
            headers=headers,
        )
    return await app_client.request(
        "DELETE", "/api/v1/auth/account", json={"password": password}, headers=headers
    )


_REAUTH_ROUTES = ["change-password", "change-email", "delete-account"]


class TestReauthLockout:
    """Password re-verification on authenticated routes shares the login lockout."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("route", _REAUTH_ROUTES)
    async def test_locked_account_gets_429_with_correct_password(
        self, app_client, fake_redis, route
    ):
        email = f"lock-{route}@example.com"
        reg = await app_client.post(
            "/api/v1/auth/register", json={"email": email, "password": _PW}
        )
        fake_redis._store[_KEY.format(email)] = "5"

        resp = await _reauth(app_client, route, reg.json()["access_token"], _PW)

        assert resp.status_code == 429
        assert resp.json()["error"]["code"] == "ACCOUNT_LOCKED"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("route", _REAUTH_ROUTES)
    async def test_wrong_password_counts_toward_lockout(self, app_client, fake_redis, route):
        email = f"count-{route}@example.com"
        reg = await app_client.post(
            "/api/v1/auth/register", json={"email": email, "password": _PW}
        )

        resp = await _reauth(app_client, route, reg.json()["access_token"], "wrongPass9")

        assert resp.status_code == 401
        assert fake_redis._store.get(_KEY.format(email)) == "1"


class TestReleaseOnNonCredentialFailure:
    """A request that fails for any reason other than a wrong password gives
    its reserved attempt back, so retries during an outage do not lock the user."""

    @pytest.mark.asyncio
    async def test_login_db_error_releases_attempt(self, app_client, fake_redis, db_session):
        fake_redis._store[_KEY.format("outage@example.com")] = "2"
        db_session.execute = AsyncMock(side_effect=RuntimeError("db down"))
        with pytest.raises(RuntimeError):
            await app_client.post(
                "/api/v1/auth/login", json={"email": "outage@example.com", "password": "x"}
            )
        assert fake_redis._store[_KEY.format("outage@example.com")] == "2"

    @pytest.mark.asyncio
    async def test_login_db_error_on_first_attempt_leaves_no_counter(
        self, app_client, fake_redis, db_session
    ):
        db_session.execute = AsyncMock(side_effect=RuntimeError("db down"))
        with pytest.raises(RuntimeError):
            await app_client.post(
                "/api/v1/auth/login", json={"email": "outage1@example.com", "password": "x"}
            )
        assert _KEY.format("outage1@example.com") not in fake_redis._store

    @pytest.mark.asyncio
    async def test_search_login_non_credential_error_releases_attempt(
        self, app_client, fake_redis, monkeypatch
    ):
        fake_redis._store[_KEY.format("outage2@example.com")] = "3"
        monkeypatch.setattr(
            "app.routers.auth.search_login", AsyncMock(side_effect=RuntimeError("db down"))
        )
        with pytest.raises(RuntimeError):
            await app_client.post(
                "/api/v1/auth/search-login",
                json={
                    "email": "outage2@example.com",
                    "password": "x",
                    "device_id": "outage-dev",
                    "timezone": "UTC",
                },
            )
        assert fake_redis._store[_KEY.format("outage2@example.com")] == "3"


class TestReauthSuccessClearsCounter:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("route", _REAUTH_ROUTES)
    async def test_correct_password_clears_counter(self, app_client, fake_redis, route):
        email = f"clear-{route}@example.com"
        reg = await app_client.post(
            "/api/v1/auth/register", json={"email": email, "password": _PW}
        )
        fake_redis._store[_KEY.format(email)] = "3"

        resp = await _reauth(app_client, route, reg.json()["access_token"], _PW)

        assert resp.status_code == 200
        assert _KEY.format(email) not in fake_redis._store
