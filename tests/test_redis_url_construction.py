from app.config import Settings


def _base_settings(**kwargs) -> Settings:
    """Return a Settings instance with required fields pre-filled."""
    defaults = dict(
        DATABASE_URL="postgresql+asyncpg://user:pass@localhost/testdb",
        REDIS_URL="redis://localhost:6379/0",
        JWT_SECRET="test-secret-key-for-unit-tests-only",
        REDIS_PASSWORD="",
    )
    defaults.update(kwargs)
    return Settings(**defaults)


def test_redis_url_includes_password_when_provided():
    s = _base_settings(
        REDIS_URL="redis://localhost:6379/0",
        REDIS_PASSWORD="secret123",
    )
    assert s.redis_dsn == "redis://:secret123@localhost:6379/0"


def test_redis_url_unchanged_when_no_password():
    s = _base_settings(
        REDIS_URL="redis://localhost:6379/0",
        REDIS_PASSWORD="",
    )
    assert s.redis_dsn == "redis://localhost:6379/0"


def test_redis_url_unchanged_when_password_already_in_url():
    s = _base_settings(
        REDIS_URL="redis://:embedded@localhost:6379/0",
        REDIS_PASSWORD="ignored",
    )
    assert s.redis_dsn == "redis://:embedded@localhost:6379/0"


def test_redis_url_unchanged_when_url_has_username():
    """ACL username without password — don't silently drop the username by injecting."""
    s = _base_settings(
        REDIS_URL="redis://myacl:@localhost:6379/0",
        REDIS_PASSWORD="ignored",
    )
    assert s.redis_dsn == "redis://myacl:@localhost:6379/0"
