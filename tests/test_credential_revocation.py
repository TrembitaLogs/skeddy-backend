"""A password change, reset or admin reset ends every credential issued from the old password."""

import asyncio
import hashlib
import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import jwt as pyjwt
import pytest
from fastapi import HTTPException
from sqlalchemy import select

from app.admin.views import UserAdmin
from app.config import settings
from app.models.paired_device import PairedDevice
from app.models.refresh_token import RefreshToken
from app.models.user import User
from app.services.auth_service import (
    create_access_token,
    create_refresh_token,
    delete_user_refresh_tokens,
    epoch_us,
    hash_refresh_token,
    lock_user_row,
    refresh_tokens,
    revoke_access_tokens,
    set_password,
)

REGISTER_URL = "/api/v1/auth/register"
ME_URL = "/api/v1/auth/me"

_PASSWORD = "securePass1"


async def _register(app_client, email: str) -> dict:
    resp = await app_client.post(REGISTER_URL, json={"email": email, "password": _PASSWORD})
    assert resp.status_code == 201
    return resp.json()


def _bearer(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


async def _set_password_changed_at(db_session, user_id: UUID, when: datetime) -> None:
    user = (await db_session.execute(select(User).where(User.id == user_id))).scalar_one()
    user.password_changed_at = when
    await db_session.commit()


class TestSubSecondIssuance:
    """C3: an access token minted before a password change, in the same second, is revoked."""

    async def test_token_minted_earlier_in_same_second_is_rejected(self, app_client, db_session):
        reg = await _register(app_client, "c3-before@example.com")
        uid = UUID(reg["user_id"])
        token = create_access_token(uid)
        iat = pyjwt.decode(token, options={"verify_signature": False})["iat"]
        # Change lands later in the same whole second as the mint.
        changed = datetime.fromtimestamp(iat, UTC) + timedelta(microseconds=999_999)
        await _set_password_changed_at(db_session, uid, changed)

        resp = await app_client.get(ME_URL, headers=_bearer(token))

        assert resp.status_code == 401
        assert resp.json()["error"]["code"] == "TOKEN_REVOKED"

    async def test_token_minted_after_change_in_same_second_is_accepted(
        self, app_client, db_session
    ):
        reg = await _register(app_client, "c3-after@example.com")
        uid = UUID(reg["user_id"])
        now = datetime.now(UTC)
        await _set_password_changed_at(db_session, uid, now.replace(microsecond=0))
        token = create_access_token(uid)  # re-login right after the change

        resp = await app_client.get(ME_URL, headers=_bearer(token))

        assert resp.status_code == 200

    async def test_legacy_token_without_iat_us_in_change_second_is_rejected(
        self, app_client, db_session
    ):
        reg = await _register(app_client, "c3-legacy@example.com")
        uid = UUID(reg["user_id"])
        changed = datetime.now(UTC).replace(microsecond=500_000)
        await _set_password_changed_at(db_session, uid, changed)
        legacy = pyjwt.encode(
            {
                "sub": str(uid),
                "jti": "legacy-jti",
                "iat": int(changed.timestamp()),
                "exp": changed + timedelta(hours=1),
            },
            settings.JWT_SECRET,
            algorithm=settings.JWT_ALGORITHM,
        )

        resp = await app_client.get(ME_URL, headers=_bearer(legacy))

        assert resp.status_code == 401


CHANGE_PASSWORD_URL = "/api/v1/auth/change-password"
RESET_PASSWORD_URL = "/api/v1/auth/reset-password"
REFRESH_URL = "/api/v1/auth/refresh"
DEVICE_OVERRIDE_URL = "/api/v1/search/device-override"
_NEW_PASSWORD = "newSecurePass2"


async def _device_rows(db_session, user_id: str) -> int:
    rows = await db_session.execute(
        select(PairedDevice).where(PairedDevice.user_id == UUID(user_id))
    )
    return len(rows.scalars().all())


async def _refresh_rows(db_session, user_id: str) -> int:
    rows = await db_session.execute(
        select(RefreshToken).where(RefreshToken.user_id == UUID(user_id))
    )
    return len(rows.scalars().all())


async def _assert_device_token_revoked(device_headers, db_session) -> None:
    resp = await device_headers.client.post(
        DEVICE_OVERRIDE_URL, json={"active": False}, headers=device_headers.headers
    )
    assert resp.status_code == 401
    assert resp.json()["error"]["code"] == "INVALID_DEVICE_TOKEN"
    assert await _device_rows(db_session, device_headers.user_id) == 0


class TestPasswordChangeRevokesDeviceToken:
    """C10: change and reset end the Search device token issued from the old password."""

    async def test_change_password_revokes_device_token(self, device_headers, db_session):
        resp = await device_headers.client.post(
            CHANGE_PASSWORD_URL,
            json={"current_password": _PASSWORD, "new_password": _NEW_PASSWORD},
            headers=device_headers.auth_headers,
        )
        assert resp.status_code == 200

        await _assert_device_token_revoked(device_headers, db_session)

    async def test_reset_password_revokes_device_token(
        self, device_headers, db_session, fake_redis
    ):
        code = "847291"
        await fake_redis.setex(
            "reset_code:fixture@example.com",
            900,
            json.dumps({"code_hash": hashlib.sha256(code.encode()).hexdigest(), "attempts": 0}),
        )
        resp = await device_headers.client.post(
            RESET_PASSWORD_URL,
            json={"email": "fixture@example.com", "code": code, "new_password": _NEW_PASSWORD},
        )
        assert resp.status_code == 200

        await _assert_device_token_revoked(device_headers, db_session)


async def _fcm_token(db_session, user_id: str) -> str | None:
    db_session.expire_all()
    user = (await db_session.execute(select(User).where(User.id == UUID(user_id)))).scalar_one()
    return user.fcm_token


async def _give_fcm_token(db_session, user_id: str) -> None:
    user = (await db_session.execute(select(User).where(User.id == UUID(user_id)))).scalar_one()
    user.fcm_token = "fcm-token-of-old-session"
    await db_session.commit()


class TestPasswordChangeClearsFcmToken:
    """Run-4 C2: pushes must stop reaching the device that held the old password."""

    async def test_change_password_clears_fcm_token(self, device_headers, db_session):
        await _give_fcm_token(db_session, device_headers.user_id)

        resp = await device_headers.client.post(
            CHANGE_PASSWORD_URL,
            json={"current_password": _PASSWORD, "new_password": _NEW_PASSWORD},
            headers=device_headers.auth_headers,
        )
        assert resp.status_code == 200

        assert await _fcm_token(db_session, device_headers.user_id) is None

    async def test_reset_password_clears_fcm_token(self, device_headers, db_session, fake_redis):
        await _give_fcm_token(db_session, device_headers.user_id)
        code = "847291"
        await fake_redis.setex(
            "reset_code:fixture@example.com",
            900,
            json.dumps({"code_hash": hashlib.sha256(code.encode()).hexdigest(), "attempts": 0}),
        )

        resp = await device_headers.client.post(
            RESET_PASSWORD_URL,
            json={"email": "fixture@example.com", "code": code, "new_password": _NEW_PASSWORD},
        )
        assert resp.status_code == 200

        assert await _fcm_token(db_session, device_headers.user_id) is None


class TestAdminPasswordEditRevokes:
    """C2 + C10: a password set in the admin edit form ends every old credential."""

    async def test_admin_password_edit_revokes_all_credentials(
        self, device_headers, authenticated_client, db_session, monkeypatch
    ):
        @asynccontextmanager
        async def _session_maker(**_kwargs):
            yield db_session

        monkeypatch.setattr(UserAdmin, "session_maker", staticmethod(_session_maker))
        data = {"password": _NEW_PASSWORD}

        await UserAdmin().update_model(MagicMock(), device_headers.user_id, data)

        user = (
            await db_session.execute(select(User).where(User.id == UUID(device_headers.user_id)))
        ).scalar_one()
        assert user.password_changed_at is not None
        assert await _refresh_rows(db_session, device_headers.user_id) == 0
        me = await device_headers.client.get(
            ME_URL, headers=_bearer(authenticated_client.access_token)
        )
        assert me.status_code == 401
        refresh = await device_headers.client.post(
            REFRESH_URL, json={"refresh_token": authenticated_client.refresh_token}
        )
        assert refresh.status_code == 401
        await _assert_device_token_revoked(device_headers, db_session)


class TestRefreshRotationRace:
    """C6: a refresh rotation racing a revocation leaves no usable credential behind."""

    @pytest.mark.parametrize("revocation", ["password_change", "logout"])
    async def test_rotation_racing_revocation_leaves_no_valid_credential(
        self, fake_redis, revocation
    ):
        from sqlalchemy import delete
        from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

        from tests.conftest import _test_engine

        # Real connections: the race is between two transactions.
        maker = async_sessionmaker(_test_engine, class_=AsyncSession, expire_on_commit=False)
        survivors = []
        for i in range(20):
            old = create_refresh_token()
            async with maker() as s:
                user = User(email=f"c6-race-{i}-{uuid4()}@example.com", password_hash="x")
                s.add(user)
                await s.flush()
                s.add(
                    RefreshToken(
                        user_id=user.id,
                        token_hash=hash_refresh_token(old),
                        expires_at=datetime.now(UTC) + timedelta(days=1),
                    )
                )
                await s.commit()
                uid = user.id

            async def rotate(token=old):
                async with maker() as s:
                    try:
                        return await refresh_tokens(s, fake_redis, token)
                    except HTTPException:
                        return None

            async def revoke(user_id=uid, delay=(i % 10) * 0.002):
                await asyncio.sleep(delay)  # sweep the revocation across the rotation
                async with maker() as s:
                    if revocation == "logout":  # the order of the endpoint
                        await lock_user_row(s, user_id)
                        await revoke_access_tokens(fake_redis, user_id)
                        await delete_user_refresh_tokens(s, user_id)
                    else:
                        await set_password(s, await s.get(User, user_id), "new-hash")
                        await s.commit()

            try:
                rotated, _ = await asyncio.gather(rotate(), revoke())
                async with maker() as s:
                    rows = len(
                        (await s.execute(select(RefreshToken).where(RefreshToken.user_id == uid)))
                        .scalars()
                        .all()
                    )
                    changed = (await s.get(User, uid)).password_changed_at
                revoked_us = (
                    int(fake_redis._store[f"sessions_revoked:{uid}"])
                    if revocation == "logout"
                    else epoch_us(changed)
                )
                access_ok = (
                    rotated is not None
                    and pyjwt.decode(rotated["access_token"], options={"verify_signature": False})[
                        "iat_us"
                    ]
                    >= revoked_us
                )
                if rows or access_ok:
                    survivors.append((i, rows, access_ok))
            finally:
                async with maker() as s:
                    await s.execute(delete(RefreshToken).where(RefreshToken.user_id == uid))
                    await s.execute(delete(User).where(User.id == uid))
                    await s.commit()

        assert survivors == []


class TestLoginRacingPasswordChange:
    """A login that verified the old password must not commit a token after the change."""

    @staticmethod
    def _change_password_in_another_transaction(user_id: UUID) -> None:
        """Commit a password change from a separate connection, while the login waits."""
        import threading

        from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
        from sqlalchemy.pool import NullPool

        from tests.conftest import TEST_DATABASE_URL

        async def run():
            engine = create_async_engine(TEST_DATABASE_URL, poolclass=NullPool)
            try:
                async with AsyncSession(engine) as s:
                    await set_password(s, await s.get(User, user_id), "rotated-hash")
                    await s.commit()
            finally:
                await engine.dispose()

        # Own thread and event loop: the login's loop is blocked inside bcrypt.
        thread = threading.Thread(target=lambda: asyncio.run(run()))
        thread.start()
        thread.join()

    @pytest.mark.parametrize(
        ("module", "url", "extra"),
        [
            ("app.routers.auth", "/api/v1/auth/login", {}),
            (
                "app.services.pairing_service",
                "/api/v1/auth/search-login",
                {"device_id": "race-device-001", "timezone": "America/New_York"},
            ),
        ],
    )
    async def test_change_during_bcrypt_leaves_no_token(
        self, app_client, monkeypatch, module, url, extra
    ):
        from importlib import import_module

        from sqlalchemy import delete
        from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

        from app.database import get_db
        from app.main import app
        from app.services.auth_service import hash_password, verify_password
        from tests.conftest import _test_engine

        maker = async_sessionmaker(_test_engine, class_=AsyncSession, expire_on_commit=False)
        email = f"login-race-{uuid4()}@example.com"
        async with maker() as s:
            user = User(email=email, password_hash=hash_password(_PASSWORD))
            s.add(user)
            await s.commit()
            uid = user.id

        async def real_db():
            async with maker() as s:
                yield s

        def racing_verify(password, hashed):
            ok = verify_password(password, hashed)
            self._change_password_in_another_transaction(uid)
            return ok

        monkeypatch.setitem(app.dependency_overrides, get_db, real_db)
        monkeypatch.setattr(import_module(module), "verify_password", racing_verify)
        try:
            resp = await app_client.post(
                url, json={"email": email, "password": _PASSWORD, **extra}
            )

            async with maker() as s:
                refresh = (
                    await s.execute(select(RefreshToken).where(RefreshToken.user_id == uid))
                ).all()
                devices = (
                    await s.execute(select(PairedDevice).where(PairedDevice.user_id == uid))
                ).all()
            assert resp.status_code == 401
            assert resp.json()["error"]["code"] == "INVALID_CREDENTIALS"
            assert refresh == [] and devices == []
        finally:
            async with maker() as s:
                await s.execute(delete(User).where(User.id == uid))
                await s.commit()


class TestReauthRacingPasswordChange:
    """Run-5: a request that verified the old password must not act after a reset."""

    @pytest.mark.parametrize("action", ["change-password", "delete-account"])
    async def test_reset_during_bcrypt_wins(self, app_client, monkeypatch, action):
        from sqlalchemy import delete
        from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

        from app.database import get_db
        from app.main import app
        from app.services import auth_service
        from tests.conftest import _test_engine

        maker = async_sessionmaker(_test_engine, class_=AsyncSession, expire_on_commit=False)
        async with maker() as s:
            user = User(
                email=f"reauth-race-{uuid4()}@example.com",
                password_hash=auth_service.hash_password(_PASSWORD),
            )
            s.add(user)
            await s.commit()
            uid = user.id

        async def real_db():
            async with maker() as s:
                yield s

        real_verify = auth_service.verify_password

        def racing_verify(password, hashed):
            ok = real_verify(password, hashed)
            TestLoginRacingPasswordChange._change_password_in_another_transaction(uid)
            return ok

        monkeypatch.setitem(app.dependency_overrides, get_db, real_db)
        monkeypatch.setattr(auth_service, "verify_password", racing_verify)
        headers = _bearer(create_access_token(uid))
        try:
            if action == "change-password":
                resp = await app_client.post(
                    CHANGE_PASSWORD_URL,
                    json={"current_password": _PASSWORD, "new_password": _NEW_PASSWORD},
                    headers=headers,
                )
            else:
                resp = await app_client.request(
                    "DELETE", "/api/v1/auth/account", json={"password": _PASSWORD}, headers=headers
                )

            assert resp.status_code == 401
            async with maker() as s:
                stored = await s.scalar(select(User.password_hash).where(User.id == uid))
            assert stored == "rotated-hash"
        finally:
            async with maker() as s:
                await s.execute(delete(User).where(User.id == uid))
                await s.commit()


class TestFcmRegisterRacingRevocation:
    """Run-5: a registration already past authentication must not bind a token."""

    @pytest.mark.parametrize("revocation", ["password_change", "logout"])
    async def test_revoked_session_cannot_bind_a_token(
        self, app_client, db_session, fake_redis, monkeypatch, revocation
    ):
        from app.routers import fcm

        reg = await _register(app_client, f"fcm-race-{revocation}@example.com")
        uid = UUID(reg["user_id"])
        token = reg["access_token"]
        real_lock = fcm.lock_live_session

        async def revoke_then_lock(db, redis, user, tok):
            if revocation == "logout":
                await revoke_access_tokens(fake_redis, uid)
            else:
                from sqlalchemy import update

                await db.execute(
                    update(User)
                    .where(User.id == uid)
                    .values(password_changed_at=datetime.now(UTC))
                    .execution_options(synchronize_session=False)
                )
            return await real_lock(db, redis, user, tok)

        monkeypatch.setattr(fcm, "lock_live_session", revoke_then_lock)

        resp = await app_client.post(
            "/api/v1/fcm/register", json={"fcm_token": "attacker"}, headers=_bearer(token)
        )

        assert resp.status_code == 401
        assert resp.json()["error"]["code"] == "TOKEN_REVOKED"
        assert await _fcm_token(db_session, reg["user_id"]) is None
