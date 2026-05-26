"""Unit tests for AdminAuth authentication backend."""

from unittest.mock import AsyncMock, MagicMock

import bcrypt
import pytest

from app.admin.auth import AdminAuth
from app.config import settings
from app.services.auth_service import hash_password


class TestAdminAuthLogin:
    """Tests for AdminAuth.login() method."""

    @pytest.fixture
    def auth_backend(self):
        """Provide AdminAuth instance for testing."""
        return AdminAuth(secret_key="test-secret-key")

    @pytest.fixture
    def mock_request(self):
        """Provide a mocked Request object."""
        request = MagicMock()
        request.session = {}
        return request

    async def test_login_returns_true_with_correct_credentials(
        self, auth_backend, mock_request, monkeypatch
    ):
        """Test AdminAuth.login() returns True with correct credentials."""
        test_username = "test_admin"
        test_password = "test_secure_password"
        monkeypatch.setattr(settings, "ADMIN_USERNAME", test_username)
        monkeypatch.setattr(settings, "ADMIN_PASSWORD", hash_password(test_password))

        mock_form_data = {
            "username": test_username,
            "password": test_password,
        }
        mock_request.form = AsyncMock(return_value=mock_form_data)

        result = await auth_backend.login(mock_request)

        assert result is True
        assert mock_request.session.get("admin_authenticated") is True

    async def test_login_returns_false_with_wrong_username(
        self, auth_backend, mock_request, monkeypatch
    ):
        """Test AdminAuth.login() returns False with wrong username."""
        test_username = "test_admin"
        test_password = "test_secure_password"
        monkeypatch.setattr(settings, "ADMIN_USERNAME", test_username)
        monkeypatch.setattr(settings, "ADMIN_PASSWORD", hash_password(test_password))

        mock_form_data = {
            "username": "wrong_admin",
            "password": test_password,
        }
        mock_request.form = AsyncMock(return_value=mock_form_data)

        result = await auth_backend.login(mock_request)

        assert result is False
        assert mock_request.session.get("admin_authenticated") is None

    async def test_login_returns_false_with_wrong_password(
        self, auth_backend, mock_request, monkeypatch
    ):
        """Test AdminAuth.login() returns False with wrong password."""
        test_username = "test_admin"
        test_password = "test_secure_password"
        monkeypatch.setattr(settings, "ADMIN_USERNAME", test_username)
        monkeypatch.setattr(settings, "ADMIN_PASSWORD", hash_password(test_password))

        mock_form_data = {
            "username": test_username,
            "password": "wrong_password",
        }
        mock_request.form = AsyncMock(return_value=mock_form_data)

        result = await auth_backend.login(mock_request)

        assert result is False
        assert mock_request.session.get("admin_authenticated") is None

    async def test_login_returns_false_with_wrong_both_credentials(
        self, auth_backend, mock_request, monkeypatch
    ):
        """Test AdminAuth.login() returns False with both wrong credentials."""
        test_username = "test_admin"
        test_password = "test_secure_password"
        monkeypatch.setattr(settings, "ADMIN_USERNAME", test_username)
        monkeypatch.setattr(settings, "ADMIN_PASSWORD", hash_password(test_password))

        mock_form_data = {
            "username": "wrong_admin",
            "password": "wrong_password",
        }
        mock_request.form = AsyncMock(return_value=mock_form_data)

        result = await auth_backend.login(mock_request)

        assert result is False
        assert mock_request.session.get("admin_authenticated") is None


class TestAdminAuthLogout:
    """Tests for AdminAuth.logout() method."""

    @pytest.fixture
    def auth_backend(self):
        """Provide AdminAuth instance for testing."""
        return AdminAuth(secret_key="test-secret-key")

    @pytest.fixture
    def mock_request(self):
        """Provide a mocked Request object."""
        request = MagicMock()
        request.session = {"admin_authenticated": True, "other_key": "value"}
        return request

    async def test_logout_clears_session(self, auth_backend, mock_request):
        """Test AdminAuth.logout() clears session."""
        # Verify session has data before logout
        assert mock_request.session == {"admin_authenticated": True, "other_key": "value"}

        result = await auth_backend.logout(mock_request)

        assert result is True
        # Verify session is cleared after logout
        assert mock_request.session == {}


class TestAdminAuthAuthenticate:
    """Tests for AdminAuth.authenticate() method."""

    @pytest.fixture
    def auth_backend(self):
        """Provide AdminAuth instance for testing."""
        return AdminAuth(secret_key="test-secret-key")

    @pytest.fixture
    def mock_request(self):
        """Provide a mocked Request object."""
        request = MagicMock()
        return request

    async def test_authenticate_returns_true_when_session_has_admin_authenticated_true(
        self, auth_backend, mock_request
    ):
        """Test AdminAuth.authenticate() returns True when session has admin_authenticated=True."""
        mock_request.session = {"admin_authenticated": True}

        result = await auth_backend.authenticate(mock_request)

        assert result is True

    async def test_authenticate_returns_false_when_session_is_empty(
        self, auth_backend, mock_request
    ):
        """Test AdminAuth.authenticate() returns False when session is empty."""
        mock_request.session = {}

        result = await auth_backend.authenticate(mock_request)

        assert result is False

    async def test_authenticate_returns_false_when_admin_authenticated_is_false(
        self, auth_backend, mock_request
    ):
        """Test AdminAuth.authenticate() returns False when admin_authenticated is False."""
        mock_request.session = {"admin_authenticated": False}

        result = await auth_backend.authenticate(mock_request)

        assert result is False


def test_admin_password_loaded_correctly_from_env(monkeypatch, tmp_path):
    """Regression: .env stores bcrypt hash with literal `$2b$` prefix.

    Verify pydantic-settings does NOT interpolate `$$` and that admin
    auth actually works with the value as-stored in .env.
    """
    raw_hash = bcrypt.hashpw(b"test-password", bcrypt.gensalt(rounds=4)).decode()
    env_file = tmp_path / ".env"
    env_file.write_text(f"ADMIN_PASSWORD={raw_hash}\n")

    # Provide all required settings fields via monkeypatched env vars so the
    # test is fully isolated from the real .env file on disk.
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@localhost/testdb")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("JWT_SECRET", "test-jwt-secret-that-is-long-enough-for-tests")
    monkeypatch.setenv("ADMIN_PASSWORD", raw_hash)

    # Use _env_file=None so pydantic-settings reads ONLY from os.environ
    # (monkeypatched above), not from any .env file on disk.
    from importlib import reload

    import app.config as config_module

    reload(config_module)

    from app.config import Settings

    s = Settings(_env_file=None)

    assert raw_hash == s.ADMIN_PASSWORD, (
        f"pydantic-settings mangled the hash: got {s.ADMIN_PASSWORD!r}, expected {raw_hash!r}"
    )
    assert s.ADMIN_PASSWORD.startswith("$2b$"), (
        f"Hash does not start with '$2b$' — got {s.ADMIN_PASSWORD[:10]!r}. "
        "Check if '$$' in .env is being preserved literally instead of collapsed to '$'."
    )
    assert bcrypt.checkpw(b"test-password", s.ADMIN_PASSWORD.encode()), (
        "bcrypt.checkpw failed — the loaded ADMIN_PASSWORD value cannot verify the password."
    )
