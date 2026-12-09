"""One mailbox, one account: email addresses are stored and matched in lowercase."""

import uuid

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.admin.views import UserAdmin
from app.models.user import User

_PASSWORD = "securePass1"


async def _register(app_client, email: str):
    return await app_client.post(
        "/api/v1/auth/register", json={"email": email, "password": _PASSWORD}
    )


async def test_case_variant_cannot_register_twice(app_client, db_session):
    assert (await _register(app_client, "Driver.One@Example.com")).status_code == 201

    resp = await _register(app_client, "driver.one@example.com")

    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "EMAIL_ALREADY_EXISTS"
    stored = await db_session.scalar(select(User.email))
    assert stored == "driver.one@example.com"


async def test_login_matches_any_case(app_client):
    await _register(app_client, "case@example.com")

    resp = await app_client.post(
        "/api/v1/auth/login", json={"email": "CASE@Example.com", "password": _PASSWORD}
    )

    assert resp.status_code == 200


async def test_lockout_counts_case_variants_together(app_client):
    await _register(app_client, "lock@example.com")
    for variant in [
        "LOCK@example.com",
        "Lock@example.com",
        "lOck@example.com",
        "loCk@example.com",
        "locK@example.com",
    ]:
        resp = await app_client.post(
            "/api/v1/auth/login", json={"email": variant, "password": "WrongPass1"}
        )
        assert resp.status_code == 401

    resp = await app_client.post(
        "/api/v1/auth/login", json={"email": "lock@example.com", "password": _PASSWORD}
    )

    assert resp.status_code == 429


async def test_admin_edit_stores_lowercase(db_session):
    user = User(id=uuid.uuid4(), email="admin-made@example.com", password_hash="x")
    db_session.add(user)
    await db_session.flush()
    data = {"email": "Admin-Made@Example.COM"}

    await UserAdmin().on_model_change(data, user, is_created=False, request=None)

    assert data["email"] == "admin-made@example.com"


async def test_database_rejects_mixed_case_email(db_session):
    db_session.add(User(email="Mixed@example.com", password_hash="x"))

    with pytest.raises(IntegrityError):
        await db_session.flush()


async def test_pending_email_change_stored_before_deploy_is_lowercased(app_client, fake_redis):
    """Codes stored before lowercasing carry the original case; verify must not 409."""
    from app.services.auth_service import store_verify_code

    reg = (await _register(app_client, "pending@example.com")).json()
    headers = {"Authorization": f"Bearer {reg['access_token']}"}
    await store_verify_code(fake_redis, reg["user_id"], "593817", new_email="New.Addr@Example.com")

    resp = await app_client.post(
        "/api/v1/auth/verify-email", json={"code": "593817"}, headers=headers
    )

    assert resp.status_code == 200
    me = await app_client.get("/api/v1/auth/me", headers=headers)
    assert me.json()["email"] == "new.addr@example.com"
