"""Unit tests for AdminAuth authentication backend."""

from unittest.mock import AsyncMock, MagicMock

import bcrypt
import pytest
from redis.exceptions import RedisError

from app.admin.auth import AdminAuth
from app.config import settings
from app.services.auth_service import hash_password


@pytest.fixture(autouse=True)
def _app_redis(fake_redis, monkeypatch):
    """AdminAuth keeps its sessions and attempt counters in app.redis.redis_client."""
    monkeypatch.setattr("app.redis.redis_client", fake_redis)
    return fake_redis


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

    async def test_authenticate_returns_true_after_login(self, auth_backend, monkeypatch):
        """A session created by login() authenticates."""
        monkeypatch.setattr(settings, "ADMIN_USERNAME", _ADMIN)
        monkeypatch.setattr(settings, "ADMIN_PASSWORD", hash_password(_ADMIN_PW))
        req = _request()
        assert await auth_backend.login(req) is True

        result = await auth_backend.authenticate(_request(session=dict(req.session)))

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


_ADMIN = "test_admin"
_ADMIN_PW = "test_secure_password"


def _request(form=None, session=None, ip="203.0.113.7"):
    """A request as sqladmin hands it to AdminAuth; session is the decoded cookie."""
    request = MagicMock()
    request.session = {} if session is None else session
    request.client.host = ip
    request.form = AsyncMock(
        return_value=form if form is not None else {"username": _ADMIN, "password": _ADMIN_PW}
    )
    return request


_WRONG = {"username": _ADMIN, "password": "wrong_password"}


@pytest.fixture
def admin_creds(monkeypatch):
    monkeypatch.setattr(settings, "ADMIN_USERNAME", _ADMIN)
    monkeypatch.setattr(settings, "ADMIN_PASSWORD", hash_password(_ADMIN_PW))


class TestAdminServerSession:
    """C1: the server, not the signed cookie alone, decides whether an admin session is live."""

    async def test_signed_cookie_without_server_session_is_rejected(self):
        # A cookie from before server sessions, or one forged with a leaked key.
        request = _request(session={"admin_authenticated": True})

        assert await AdminAuth(secret_key="k").authenticate(request) is False

    async def test_logout_ends_a_replayed_cookie(self, admin_creds):
        backend = AdminAuth(secret_key="k")
        req = _request()
        assert await backend.login(req) is True
        captured = dict(req.session)
        assert await backend.authenticate(_request(session=dict(captured))) is True

        await backend.logout(req)

        assert await backend.authenticate(_request(session=dict(captured))) is False

    async def test_admin_password_rotation_ends_sessions(self, admin_creds, monkeypatch):
        backend = AdminAuth(secret_key="k")
        req = _request()
        assert await backend.login(req) is True

        monkeypatch.setattr(settings, "ADMIN_PASSWORD", hash_password("rotated-password-9"))

        assert await backend.authenticate(_request(session=dict(req.session))) is False

    async def test_no_redis_fails_closed(self, admin_creds, monkeypatch):
        backend = AdminAuth(secret_key="k")
        req = _request()
        assert await backend.login(req) is True

        monkeypatch.setattr("app.redis.redis_client", None)

        assert await backend.authenticate(_request(session=dict(req.session))) is False
        assert await backend.login(_request()) is False

    async def test_redis_error_fails_closed(self, admin_creds, fake_redis, monkeypatch):
        backend = AdminAuth(secret_key="k")
        req = _request()
        assert await backend.login(req) is True

        monkeypatch.setattr(fake_redis, "get", AsyncMock(side_effect=RedisError("down")))
        monkeypatch.setattr(fake_redis, "set", AsyncMock(side_effect=RedisError("down")))

        assert await backend.authenticate(_request(session=dict(req.session))) is False
        assert await backend.login(_request()) is False


async def test_admin_session_cookie_lives_8_hours(app_client, admin_creds):
    """The admin sub-app's own session middleware no longer issues 14-day cookies."""
    resp = await app_client.post(
        "/admin/login",
        data={"username": _ADMIN, "password": _ADMIN_PW},
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        follow_redirects=False,
    )

    assert resp.status_code == 302
    cookies = resp.headers.get_list("set-cookie")
    assert cookies
    assert all("Max-Age=28800" in c for c in cookies), cookies


class TestAdminLoginAttemptLimit:
    """Admin login counts attempts per client IP, like the user lockout."""

    async def test_sixth_attempt_is_refused_even_with_the_right_password(self, admin_creds):
        backend = AdminAuth(secret_key="k")
        for _ in range(5):
            assert await backend.login(_request(form=_WRONG)) is False

        assert await backend.login(_request()) is False

    async def test_lockout_is_per_ip(self, admin_creds):
        backend = AdminAuth(secret_key="k")
        for _ in range(5):
            assert await backend.login(_request(form=_WRONG, ip="203.0.113.7")) is False

        assert await backend.login(_request(ip="198.51.100.9")) is True

    async def test_success_resets_the_count(self, admin_creds):
        backend = AdminAuth(secret_key="k")
        for _ in range(4):
            assert await backend.login(_request(form=_WRONG)) is False
        assert await backend.login(_request()) is True
        for _ in range(4):
            assert await backend.login(_request(form=_WRONG)) is False

        assert await backend.login(_request()) is True


def test_admin_password_loaded_correctly_from_env(monkeypatch):
    """Regression: .env stores bcrypt hash with literal `$2b$` prefix.

    Verify pydantic-settings does NOT interpolate `$$` and that admin
    auth actually works with the value as-stored in .env.
    """
    raw_hash = bcrypt.hashpw(b"test-password", bcrypt.gensalt(rounds=4)).decode()

    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@localhost/testdb")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("JWT_SECRET", "test-jwt-secret-that-is-long-enough-for-tests")
    monkeypatch.setenv("ADMIN_PASSWORD", raw_hash)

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
