"""Authentication backend for admin panel."""

import hashlib
import ipaddress
import logging
import secrets

from fastapi import HTTPException
from redis.exceptions import RedisError
from sqladmin.authentication import AuthenticationBackend
from starlette.requests import Request

import app.redis as redis_mod
from app.config import settings
from app.services.auth_service import (
    clear_login_attempts,
    record_failed_login,
    reserve_login_attempt,
    verify_password,
)

logger = logging.getLogger(__name__)


def _parse_allowed_networks() -> list[ipaddress.IPv4Network | ipaddress.IPv6Network] | None:
    """Parse ADMIN_ALLOWED_IPS into a list of networks. Returns None if unrestricted."""
    raw = settings.ADMIN_ALLOWED_IPS.strip()
    if not raw:
        return None
    networks: list[ipaddress.IPv4Network | ipaddress.IPv6Network] = []
    for entry in raw.split(","):
        entry = entry.strip()
        if not entry:
            continue
        networks.append(ipaddress.ip_network(entry, strict=False))
    return networks or None


_allowed_networks = _parse_allowed_networks()


def _is_ip_allowed(client_ip: str) -> bool:
    """Check whether client_ip is within the configured allowlist."""
    if _allowed_networks is None:
        return True
    try:
        addr = ipaddress.ip_address(client_ip)
    except ValueError:
        return False
    return any(addr in net for net in _allowed_networks)


ADMIN_SESSION_SECONDS = 8 * 60 * 60
_SESSION_PREFIX = "admin_session:"


def _credential_fingerprint() -> str:
    """Changes when ADMIN_PASSWORD is rotated, so old sessions stop matching."""
    return hashlib.sha256(settings.ADMIN_PASSWORD.encode()).hexdigest()


class AdminAuth(AuthenticationBackend):
    """Authentication backend for SQLAdmin.

    The signed cookie carries only a random sid; the session lives in Redis for
    8 hours and ends on logout or on an ADMIN_PASSWORD change.
    """

    async def login(self, request: Request) -> bool:
        """Validate login credentials and create session."""
        form = await request.form()
        username = form.get("username")
        password = form.get("password")
        client_ip = request.client.host if request.client else "unknown"

        if not _is_ip_allowed(client_ip):
            logger.warning("Admin login blocked: IP not in allowlist", extra={"ip": client_ip})
            return False

        if not isinstance(username, str) or not isinstance(password, str):
            logger.warning("Admin login failed: invalid form data", extra={"ip": client_ip})
            return False

        redis = redis_mod.redis_client
        if redis is None:  # no server-side session store: authenticate() would fail anyway
            logger.error("Admin login refused: Redis unavailable", extra={"ip": client_ip})
            return False

        # Per client IP, not per username: one admin account, and a username key
        # would let anyone lock the operator out.
        attempt_key = f"admin:{client_ip}"
        try:
            attempts = await reserve_login_attempt(redis, attempt_key)
        except HTTPException:
            logger.warning("Admin login refused: too many attempts", extra={"ip": client_ip})
            return False

        # Validate credentials: ADMIN_PASSWORD stores a bcrypt hash
        if secrets.compare_digest(username, settings.ADMIN_USERNAME) and verify_password(
            password, settings.ADMIN_PASSWORD
        ):
            await clear_login_attempts(redis, attempt_key)
            sid = secrets.token_urlsafe(32)
            try:
                await redis.set(
                    f"{_SESSION_PREFIX}{sid}", _credential_fingerprint(), ex=ADMIN_SESSION_SECONDS
                )
            except RedisError:
                logger.error("Admin login refused: Redis unavailable", extra={"ip": client_ip})
                return False
            # Regenerate session to prevent session fixation attacks
            request.session.clear()
            request.session.update({"admin_authenticated": True, "sid": sid})
            logger.info("Admin login successful", extra={"username": username, "ip": client_ip})
            return True

        await record_failed_login(redis, attempt_key, attempts)
        logger.warning(
            "Admin login failed: invalid credentials",
            extra={"username": username, "ip": client_ip},
        )
        return False

    async def logout(self, request: Request) -> bool:
        """End the server-side session and clear the cookie."""
        logger.info("Admin logout")
        sid = request.session.get("sid")
        if sid and redis_mod.redis_client is not None:
            try:
                await redis_mod.redis_client.delete(f"{_SESSION_PREFIX}{sid}")
            except RedisError:
                logger.error("Admin logout could not delete the server session")
        request.session.clear()
        return True

    async def authenticate(self, request: Request) -> bool:
        """Check if the current request is authenticated. Fails closed without Redis."""
        client_ip = request.client.host if request.client else "unknown"
        if not _is_ip_allowed(client_ip):
            return False
        sid = request.session.get("sid")
        redis = redis_mod.redis_client
        if not sid or redis is None:
            return False
        try:
            stored = await redis.get(f"{_SESSION_PREFIX}{sid}")
        except RedisError:
            logger.error("Admin session check failed: Redis unavailable")
            return False
        return stored is not None and secrets.compare_digest(stored, _credential_fingerprint())
