"""Regression tests: missing auth headers must return our standard 401 envelope.

Before this PR the server returned `{"code": "Not authenticated"}` (FastAPI's
default HTTPBearer detail) on Bearer-protected endpoints when the Authorization
header was absent, and `422 VALIDATION_ERROR` on device endpoints when the
X-Device-* headers were absent. Documentation promised 401 INVALID_OR_EXPIRED_TOKEN
and 401 INVALID_DEVICE_TOKEN respectively — these tests pin that promise.
"""

CHANGE_EMAIL_URL = "/api/v1/auth/change-email"
ME_URL = "/api/v1/auth/me"
PING_URL = "/api/v1/ping"


# ── Bearer endpoints ────────────────────────────────────────────────────


async def test_change_email_without_authorization_returns_invalid_or_expired_token(
    app_client,
):
    """POST /auth/change-email without Authorization → 401 INVALID_OR_EXPIRED_TOKEN."""
    response = await app_client.post(
        CHANGE_EMAIL_URL,
        json={"new_email": "x@y.com", "password": "Aaaaaaaa1"},
    )
    assert response.status_code == 401
    assert response.json() == {
        "error": {
            "code": "INVALID_OR_EXPIRED_TOKEN",
            "message": "Invalid or expired token",
        }
    }


async def test_me_without_authorization_returns_invalid_or_expired_token(app_client):
    """GET /auth/me without Authorization → 401 INVALID_OR_EXPIRED_TOKEN."""
    response = await app_client.get(ME_URL)
    assert response.status_code == 401
    assert response.json() == {
        "error": {
            "code": "INVALID_OR_EXPIRED_TOKEN",
            "message": "Invalid or expired token",
        }
    }


# ── Device-auth endpoints ───────────────────────────────────────────────


async def test_ping_without_device_token_returns_invalid_device_token(app_client):
    """POST /ping without X-Device-Token → 401 INVALID_DEVICE_TOKEN."""
    response = await app_client.post(
        PING_URL,
        json={},
        headers={"X-Device-Id": "device-x"},
    )
    assert response.status_code == 401
    assert response.json() == {
        "error": {
            "code": "INVALID_DEVICE_TOKEN",
            "message": "Invalid device token",
        }
    }


async def test_ping_without_device_id_returns_invalid_device_token(app_client):
    """POST /ping without X-Device-Id → 401 INVALID_DEVICE_TOKEN."""
    response = await app_client.post(
        PING_URL,
        json={},
        headers={"X-Device-Token": "token-x"},
    )
    assert response.status_code == 401
    assert response.json() == {
        "error": {
            "code": "INVALID_DEVICE_TOKEN",
            "message": "Invalid device token",
        }
    }


async def test_ping_without_any_device_headers_returns_invalid_device_token(app_client):
    """POST /ping without any X-Device-* headers → 401 INVALID_DEVICE_TOKEN."""
    response = await app_client.post(PING_URL, json={})
    assert response.status_code == 401
    assert response.json() == {
        "error": {
            "code": "INVALID_DEVICE_TOKEN",
            "message": "Invalid device token",
        }
    }


# ── Rate-limit handler — message must come from ERROR_MESSAGES ─────────


def test_rate_limit_handlers_use_error_messages():
    """Both 429 handlers must pull `message` from ERROR_MESSAGES, not hardcode.

    Was: rate_limit_exceeded_handler / fallback_rate_limit_handler hardcoded
    "Rate limit exceeded. Try again later." Docs/examples (and ERROR_MESSAGES)
    say "Rate limit exceeded". This test pins the unified source of truth.
    """
    import inspect

    from app.middleware.rate_limiter import (
        fallback_rate_limit_handler,
        rate_limit_exceeded_handler,
    )
    from app.schemas.errors import ERROR_MESSAGES

    for handler in (rate_limit_exceeded_handler, fallback_rate_limit_handler):
        src = inspect.getsource(handler)
        # No stray hardcoded copies of the message
        assert "Rate limit exceeded. Try again later" not in src, (
            f"{handler.__name__} still hardcodes the old message"
        )
        # And it references ERROR_MESSAGES
        assert 'ERROR_MESSAGES["RATE_LIMIT_EXCEEDED"]' in src, (
            f"{handler.__name__} should read message from ERROR_MESSAGES"
        )

    # And ERROR_MESSAGES has the canonical short string
    assert ERROR_MESSAGES["RATE_LIMIT_EXCEEDED"] == "Rate limit exceeded"
