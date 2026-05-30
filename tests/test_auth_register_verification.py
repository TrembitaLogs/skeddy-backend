"""Tests for email behavior during POST /auth/register.

New behavior (2026-05-30):
1. POST /auth/register → 201 with tokens
2. A welcome email is sent (send_welcome_email), not a verification code
3. No verify_code:{user_id} key is written to Redis at registration
4. GET /auth/me → email_verified: false
5. Verification is requested on demand via /resend-verification, then /verify-email
"""

from unittest.mock import AsyncMock, patch

REGISTER_URL = "/api/v1/auth/register"
RESEND_URL = "/api/v1/auth/resend-verification"
VERIFY_EMAIL_URL = "/api/v1/auth/verify-email"
ME_URL = "/api/v1/auth/me"

_TEST_PASSWORD = "securePass1"


# --- 1. POST /auth/register → 201 with tokens ---


@patch("app.routers.auth.send_welcome_email", new_callable=AsyncMock)
async def test_register_returns_201_with_tokens(mock_welcome, app_client):
    """POST /auth/register → 201 with user_id, access_token, refresh_token."""
    response = await app_client.post(
        REGISTER_URL,
        json={"email": "reg-welcome@example.com", "password": _TEST_PASSWORD},
    )

    assert response.status_code == 201
    data = response.json()
    assert "user_id" in data
    assert "access_token" in data
    assert "refresh_token" in data


# --- 2. Registration sends a welcome email to the registered address ---


@patch("app.routers.auth.send_welcome_email", new_callable=AsyncMock)
async def test_register_sends_welcome_email(mock_welcome, app_client):
    """POST /auth/register sends a welcome email to the new user's address."""
    response = await app_client.post(
        REGISTER_URL,
        json={"email": "welcome-check@example.com", "password": _TEST_PASSWORD},
    )

    assert response.status_code == 201
    mock_welcome.assert_awaited_once()
    # send_welcome_email(to_email, language, db, redis) — to_email is positional arg 0
    assert mock_welcome.call_args[0][0] == "welcome-check@example.com"


# --- 3. Registration does NOT store a verification code in Redis ---


@patch("app.routers.auth.send_welcome_email", new_callable=AsyncMock)
async def test_register_does_not_store_verification_code(mock_welcome, app_client, fake_redis):
    """Registration no longer creates a verify_code:{user_id} key."""
    response = await app_client.post(
        REGISTER_URL,
        json={"email": "no-code@example.com", "password": _TEST_PASSWORD},
    )

    assert response.status_code == 201
    user_id = response.json()["user_id"]
    stored = await fake_redis.get(f"verify_code:{user_id}")
    assert stored is None


# --- 4. GET /auth/me → email_verified: false ---


@patch("app.routers.auth.send_welcome_email", new_callable=AsyncMock)
async def test_register_user_is_not_verified(mock_welcome, app_client):
    """After registration, GET /auth/me returns email_verified: false."""
    response = await app_client.post(
        REGISTER_URL,
        json={"email": "unverified-me@example.com", "password": _TEST_PASSWORD},
    )

    assert response.status_code == 201
    headers = {"Authorization": f"Bearer {response.json()['access_token']}"}

    me_response = await app_client.get(ME_URL, headers=headers)
    assert me_response.status_code == 200
    assert me_response.json()["email_verified"] is False


# --- 5. New flow: register → resend (request code) → verify-email → verified ---


async def test_register_then_resend_then_verify_full_flow(app_client, fake_redis):
    """register → request a code via /resend-verification → /verify-email → verified."""
    # Step 1: Register (welcome send patched away to avoid real SMTP)
    with patch("app.routers.auth.send_welcome_email", new_callable=AsyncMock):
        reg_response = await app_client.post(
            REGISTER_URL,
            json={"email": "full-flow@example.com", "password": _TEST_PASSWORD},
        )
    assert reg_response.status_code == 201
    headers = {"Authorization": f"Bearer {reg_response.json()['access_token']}"}

    # Step 2: Request a verification code via the resend endpoint (client's verify menu)
    with patch("app.routers.auth.send_verification_code", new_callable=AsyncMock) as mock_send:
        resend_response = await app_client.post(RESEND_URL, headers=headers)
        assert resend_response.status_code == 200
        code = mock_send.call_args[0][1]  # send_verification_code(email, code, ...)

    # Step 3: Verify email with the code (welcome must not fire here post-Task-2)
    with patch("app.routers.auth.send_welcome_email", new_callable=AsyncMock):
        verify_response = await app_client.post(
            VERIFY_EMAIL_URL,
            json={"code": code},
            headers=headers,
        )
    assert verify_response.status_code == 200
    assert verify_response.json() == {"ok": True}

    # Step 4: GET /auth/me → email_verified: true
    me_response = await app_client.get(ME_URL, headers=headers)
    assert me_response.status_code == 200
    assert me_response.json()["email_verified"] is True


# --- 6. SMTP failure on the welcome email does not break registration ---


@patch(
    "app.routers.auth.send_welcome_email",
    new_callable=AsyncMock,
    side_effect=OSError("SMTP connection failed"),
)
async def test_register_welcome_smtp_failure_still_returns_201(mock_welcome, app_client):
    """Registration succeeds even when the welcome email fails to send."""
    response = await app_client.post(
        REGISTER_URL,
        json={"email": "smtp-fail@example.com", "password": _TEST_PASSWORD},
    )

    assert response.status_code == 201
    data = response.json()
    assert "user_id" in data
    assert "access_token" in data
    assert "refresh_token" in data
    mock_welcome.assert_awaited_once()
