import pytest
from pydantic import ValidationError

from app.config import Settings

# Shared production kwargs that satisfy all other validators
_PROD_BASE = dict(
    _env_file=None,
    DATABASE_URL="postgresql+asyncpg://u:p@localhost/test",
    REDIS_URL="redis://localhost:6379/0",
    ENVIRONMENT="production",
    JWT_SECRET="x" * 32,
    ADMIN_SECRET_KEY="y" * 32,
    CORS_ORIGINS="https://example.com",
)


def test_empty_admin_password_fails_in_production():
    with pytest.raises(ValidationError, match="ADMIN_PASSWORD"):
        Settings(
            **_PROD_BASE,
            ADMIN_PASSWORD="",
        )


def test_empty_admin_password_allowed_in_dev():
    s = Settings(
        _env_file=None,
        DATABASE_URL="postgresql+asyncpg://u:p@localhost/test",
        REDIS_URL="redis://localhost:6379/0",
        ENVIRONMENT="dev",
        JWT_SECRET="x" * 32,
        ADMIN_SECRET_KEY="y" * 32,
        ADMIN_PASSWORD="",
    )
    assert s.ADMIN_PASSWORD == ""


def test_cors_localhost_http_allowed_in_staging():
    """Allow http:// for localhost / 127.0.0.1 dev frontends (any port) on the staging stack.

    Real frontends still must use https://; only the loopback exception applies.
    """
    s = Settings(
        **{
            **_PROD_BASE,
            "ENVIRONMENT": "staging",
            "CORS_ORIGINS": (
                "https://app.skeddy.net,"
                "http://localhost:3000,"
                "http://localhost:5173,"
                "http://127.0.0.1:3000,"
                "http://127.0.0.1:5173"
            ),
        },
        ADMIN_PASSWORD="$2b$12$abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmno",
    )
    assert "localhost" in s.CORS_ORIGINS


def test_cors_non_localhost_http_blocked_in_production():
    """A bare http:// to a non-loopback host is still a config error in prod."""
    with pytest.raises(ValidationError, match="CORS_ORIGINS"):
        Settings(
            **{**_PROD_BASE, "CORS_ORIGINS": "https://app.skeddy.net,http://evil.example.com"},
            ADMIN_PASSWORD="$2b$12$abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmno",
        )


def test_cors_localhost_without_port_allowed_in_staging():
    s = Settings(
        **{
            **_PROD_BASE,
            "ENVIRONMENT": "staging",
            "CORS_ORIGINS": "https://app.skeddy.net,http://localhost,http://127.0.0.1",
        },
        ADMIN_PASSWORD="$2b$12$abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmno",
    )
    assert "localhost" in s.CORS_ORIGINS


_PROD_READY = dict(
    **_PROD_BASE,
    ADMIN_PASSWORD="$2b$12$abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmno",
)
_DEV_BASE = {**_PROD_BASE, "ENVIRONMENT": "dev"}


def test_environment_defaults_to_production(monkeypatch):
    """A deploy that forgets ENVIRONMENT must get the production checks, not skip them."""
    monkeypatch.delenv("ENVIRONMENT", raising=False)
    kwargs = {k: v for k, v in _PROD_READY.items() if k != "ENVIRONMENT"}

    assert Settings(**kwargs).ENVIRONMENT == "production"


@pytest.mark.parametrize("environment", ["dev", "production"])
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("JWT_SECRET", "your-super-secret-key-change-in-production"),
        ("ADMIN_SECRET_KEY", "your-random-secret-key-for-sessions"),
        ("ADMIN_SECRET_KEY", ""),
        ("HEALTH_DETAILS_TOKEN", "your-random-health-details-token"),
    ],
)
def test_placeholder_or_empty_secret_fails_in_every_environment(environment, field, value):
    with pytest.raises(ValidationError, match=field):
        Settings(**{**_PROD_READY, "ENVIRONMENT": environment, field: value})


def test_health_details_token_is_optional():
    assert Settings(**_DEV_BASE).HEALTH_DETAILS_TOKEN == ""


@pytest.mark.parametrize(
    "origin",
    [
        "http://localhost:5173",
        "http://127.0.0.1",
        "https://localhost:3000",
        "https://[::1]:3000",
        "https://127.0.0.2",
        "https://app.localhost",
    ],
)
def test_cors_loopback_rejected_in_production(origin):
    """Production must not trust a page on the admin's own machine (CORS + admin CSRF check)."""
    # The hint matters: a dev .env without ENVIRONMENT hits this and looks like a CORS bug.
    with pytest.raises(ValidationError, match="ENVIRONMENT=dev or staging"):
        Settings(**{**_PROD_READY, "CORS_ORIGINS": f"https://app.skeddy.net,{origin}"})


def test_unknown_environment_rejected():
    """A typo such as "stagingg" must not give a mix of strict and relaxed checks."""
    with pytest.raises(ValidationError, match="ENVIRONMENT"):
        Settings(**{**_PROD_READY, "ENVIRONMENT": "stagingg"})
