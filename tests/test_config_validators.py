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
