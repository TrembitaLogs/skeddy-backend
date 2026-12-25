import hashlib
import json
import logging
import secrets
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import cast
from uuid import UUID

import bcrypt
import jwt
from fastapi import HTTPException
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import delete, select
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.models.accept_failure import AcceptFailure
from app.models.paired_device import PairedDevice
from app.models.refresh_token import RefreshToken
from app.models.user import User
from app.services.email_service import mailbox_address

logger = logging.getLogger(__name__)

_ROUNDS = 12

# Bcrypt only uses the first 72 bytes of the input; longer inputs raise
# ValueError in bcrypt >=5.x. Truncate before hashing/verifying so callers
# never see that exception (matches bcrypt 4.x silent-truncation behavior
# under which any pre-existing hashes were created).
_BCRYPT_MAX_BYTES = 72

# --- Account lockout Redis key schema ---
# login_attempts:{email} → string counter
_LOGIN_ATTEMPTS_PREFIX = "login_attempts:"
_LOCKOUT_THRESHOLD = 5  # failed attempts before the account locks
_LOCKOUT_SECONDS = 900  # 15 min lockout
_LOCKOUT_COUNTER_TTL = 3600  # counting window, from the first attempt


async def reserve_login_attempt(redis: Redis, email: str) -> int | None:
    """Count this password attempt before the password is checked.

    Counting first makes the lockout hold under concurrent guesses: every
    request takes its own slot, so at most the threshold number of attempts
    reach bcrypt. Raises HTTPException(429 ACCOUNT_LOCKED) past the first
    threshold. Returns the attempt number, or None when Redis is unavailable.
    """
    key = f"{_LOGIN_ATTEMPTS_PREFIX}{email}"
    try:
        attempts = int(await redis.incr(key))
        # NX: never extend a running lockout, but never leave the key without a TTL
        await redis.expire(key, _LOCKOUT_COUNTER_TTL, nx=True)
    except RedisError:
        logger.warning("Redis unavailable for lockout check, allowing login")
        return None

    if attempts > _LOCKOUT_THRESHOLD:
        raise HTTPException(status_code=429, detail="ACCOUNT_LOCKED")
    return attempts


async def record_failed_login(redis: Redis, email: str, attempts: int | None) -> None:
    """Start the lockout when a reserved attempt that failed reached the threshold.

    Failures below the threshold leave the TTL alone: the counter TTL is set at
    reservation, and a slow earlier failure must not overwrite a lockout TTL
    that a later attempt already started.
    """
    if attempts is None or attempts < _LOCKOUT_THRESHOLD:
        return
    try:
        await redis.expire(f"{_LOGIN_ATTEMPTS_PREFIX}{email}", _LOCKOUT_SECONDS)
    except RedisError:
        logger.warning("Redis unavailable for login attempt tracking")


async def release_login_attempt(redis: Redis, email: str, attempts: int | None) -> None:
    """Give back a reserved attempt whose request failed before a password verdict.

    Keeps retries during a database outage from locking the account.
    """
    if attempts is None:
        return
    key = f"{_LOGIN_ATTEMPTS_PREFIX}{email}"
    try:
        if await redis.decr(key) <= 0:
            await redis.delete(key)
    except RedisError:
        logger.warning("Redis unavailable for releasing a login attempt")


async def clear_login_attempts(redis: Redis, email: str) -> None:
    """Clear failed login counter on successful login."""
    key = f"{_LOGIN_ATTEMPTS_PREFIX}{email}"
    try:
        await redis.delete(key)
    except RedisError:
        logger.warning("Redis unavailable for clearing login attempts")


# --- Password reset code Redis key schema (code-based) ---
# reset_code:{email} → JSON {"code_hash": "sha256...", "attempts": 0}
# reset_code:{email}:attempts → atomic attempt counter (same TTL as the code)
_RESET_CODE_PREFIX = "reset_code:"

# --- Email verification code Redis key schema (code-based) ---
# verify_code:{user_id} → JSON {"code_hash": "sha256...", "attempts": 0}
# verify_code:{user_id}:attempts → atomic attempt counter (same TTL as the code)
_VERIFY_CODE_PREFIX = "verify_code:"

# --- Failed code guesses across codes ---
# code_failures:{reset|verify}:{address} → counter, one fixed 24 h window. A new
# code gets a fresh per-code counter, so this one must survive a new code.
_CODE_FAILURES_PREFIX = "code_failures:"
_CODE_FAILURES_WINDOW = 86400


def _attempts_key(code_key: str) -> str:
    """Atomic attempt counter for a reset/verify code key (``{code_key}:attempts``)."""
    return f"{code_key}:attempts"


def hash_password(password: str) -> str:
    salt = bcrypt.gensalt(rounds=_ROUNDS)
    return bcrypt.hashpw(password.encode()[:_BCRYPT_MAX_BYTES], salt).decode()


def verify_password(plain_password: str, hashed_password: str) -> bool:
    return bcrypt.checkpw(plain_password.encode()[:_BCRYPT_MAX_BYTES], hashed_password.encode())


async def verify_reauth_password(
    db: AsyncSession, redis: Redis, user: User, password: str
) -> bool:
    """Re-check the password of a signed-in user under the same lockout as /login.

    Raises 429 ACCOUNT_LOCKED when locked; returns False on a wrong password.
    On success holds FOR UPDATE on the user row until the caller commits, so a
    concurrent password reset cannot be overwritten with the old password.
    """
    attempts = await reserve_login_attempt(redis, user.email)
    # FOR UPDATE at once: two requests upgrading from FOR SHARE would deadlock.
    if not verify_password(password, user.password_hash) or not await lock_password_if_current(
        db, user.id, user.password_hash, for_update=True
    ):
        await record_failed_login(redis, user.email, attempts)
        return False
    await clear_login_attempts(redis, user.email)
    return True


# Pre-computed bcrypt hash for timing-safe login verification: when a user is
# not found we still run verify_password against this dummy hash so an attacker
# cannot distinguish missing users from wrong passwords by response time.
_DUMMY_HASH: str | None = None


def get_dummy_hash() -> str:
    """Return a stable bcrypt hash for timing-safe password checks. Lazy-computed."""
    global _DUMMY_HASH
    if _DUMMY_HASH is None:
        _DUMMY_HASH = hash_password("timing-safe-dummy")
    return _DUMMY_HASH


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def epoch_us(dt: datetime) -> int:
    """Whole microseconds since the epoch, exact (no float rounding)."""
    return (dt - _EPOCH) // timedelta(microseconds=1)


def create_access_token(user_id: UUID) -> str:
    now = datetime.now(UTC)
    payload = {
        "sub": str(user_id),
        "jti": str(uuid.uuid4()),
        "exp": now + timedelta(hours=settings.JWT_ACCESS_TOKEN_EXPIRE_HOURS),
        "iat": now,
        # iat is whole seconds and cannot order against password_changed_at
        "iat_us": epoch_us(now),
    }
    return jwt.encode(payload, settings.JWT_SECRET, algorithm=settings.JWT_ALGORITHM)


def decode_access_token(token: str) -> dict | None:
    try:
        return jwt.decode(token, settings.JWT_SECRET, algorithms=[settings.JWT_ALGORITHM])
    except jwt.ExpiredSignatureError:
        return None
    except jwt.InvalidTokenError:
        return None


# --- Access token blacklist Redis key schema ---
# blacklist:{jti} → "1", TTL = remaining token lifetime
_BLACKLIST_PREFIX = "blacklist:"


async def blacklist_access_token(redis: Redis, token: str) -> None:
    """Add an access token's JTI to the Redis blacklist.

    The key expires when the token would have expired naturally,
    so no manual cleanup is needed.
    """
    payload = decode_access_token(token)
    if not payload:
        return
    jti = payload.get("jti")
    if not jti:
        return
    exp = payload.get("exp", 0)
    remaining = int(exp - datetime.now(UTC).timestamp())
    if remaining <= 0:
        return
    await redis.setex(f"{_BLACKLIST_PREFIX}{jti}", remaining, "1")


async def is_token_blacklisted(redis: Redis, jti: str) -> bool:
    """Check whether a JTI is present in the blacklist."""
    result: int = await redis.exists(f"{_BLACKLIST_PREFIX}{jti}")
    return result > 0


def create_refresh_token() -> str:
    return secrets.token_urlsafe(32)


def hash_refresh_token(token: str) -> str:
    """Hash a refresh token using SHA256."""
    return hashlib.sha256(token.encode()).hexdigest()


async def save_refresh_token(
    db: AsyncSession, user_id: UUID, token: str, expires_at: datetime
) -> RefreshToken:
    """Hash and save a refresh token to the database."""
    token_hash = hash_refresh_token(token)
    refresh_token = RefreshToken(user_id=user_id, token_hash=token_hash, expires_at=expires_at)
    db.add(refresh_token)
    await db.commit()
    await db.refresh(refresh_token)
    return refresh_token


async def get_refresh_token_by_hash(db: AsyncSession, token_hash: str) -> RefreshToken | None:
    """Find a refresh token record by its SHA256 hash."""
    result = await db.execute(select(RefreshToken).where(RefreshToken.token_hash == token_hash))
    return result.scalar_one_or_none()


async def lock_user_row(db: AsyncSession, user_id: UUID) -> None:
    """SELECT ... FOR UPDATE on the user row.

    refresh_tokens takes FOR SHARE on the same row before it rotates, so a
    revocation holding this lock either waits for an in-flight rotation and
    then deletes its successor, or finishes first so the rotation finds no row.
    """
    await db.execute(select(User.id).where(User.id == user_id).with_for_update())


async def lock_password_if_current(
    db: AsyncSession, user_id: UUID, verified_hash: str, *, for_update: bool = False
) -> bool:
    """FOR SHARE on the user row, then confirm the hash just verified is still stored.

    Call after a successful password check and keep the transaction open until
    the new token commits. A password change that committed during bcrypt makes
    this return False; one that starts later waits and then deletes the token.
    Pass for_update when the same transaction goes on to write the user row.
    """
    current = await db.scalar(
        select(User.password_hash).where(User.id == user_id).with_for_update(read=not for_update)
    )
    return current == verified_hash


async def lock_live_session(db: AsyncSession, redis: Redis, user: User, token: str) -> bool:
    """Lock the user row, then confirm the session that get_current_user accepted is still live.

    For writes that a password change or logout must undo: without the lock, a
    request already past authentication can write after the revocation.
    """
    await lock_user_row(db, user.id)
    changed_at = await db.scalar(select(User.password_changed_at).where(User.id == user.id))
    if changed_at != user.password_changed_at:
        return False
    jti = (decode_access_token(token) or {}).get("jti")
    return jti is None or not await is_token_blacklisted(redis, jti)


async def set_password(db: AsyncSession, user: User, password_hash: str) -> datetime:
    """Store a new password hash and delete every credential issued from the old one.

    Ends refresh tokens, the Search device token and the FCM token; access tokens die through
    password_changed_at. Does NOT commit. Returns the new password_changed_at.
    """
    await lock_user_row(db, user.id)
    # Taken after the lock: a rotation that held FOR SHARE minted its access
    # token earlier, so the token's iat_us falls before this timestamp.
    changed_at = datetime.now(UTC)
    user.password_hash = password_hash
    user.password_changed_at = changed_at
    # Pushes go to the device of the old session until it registers again.
    user.fcm_token = None
    await db.execute(delete(RefreshToken).where(RefreshToken.user_id == user.id))
    await db.execute(delete(PairedDevice).where(PairedDevice.user_id == user.id))
    await db.execute(delete(AcceptFailure).where(AcceptFailure.user_id == user.id))
    return changed_at


async def delete_user_refresh_tokens(db: AsyncSession, user_id: UUID) -> int:
    """Delete all refresh tokens for a user. Returns the number of deleted tokens."""
    await lock_user_row(db, user_id)
    result = cast(
        CursorResult[tuple[()]],
        await db.execute(delete(RefreshToken).where(RefreshToken.user_id == user_id)),
    )
    await db.commit()
    return result.rowcount


async def store_reset_code(redis: Redis, email: str, code: str) -> None:
    """Store a password reset code hash in Redis with 15-minute TTL.

    Any previous unused code for the same email is implicitly overwritten
    because the key ``reset_code:{email}`` is the same.
    """
    code_hash = hashlib.sha256(code.encode()).hexdigest()
    key = f"{_RESET_CODE_PREFIX}{email}"
    # Reset the counter before publishing, so a stale exhausted counter never
    # coexists with the new code.
    await redis.set(_attempts_key(key), 0, ex=settings.RESET_CODE_TTL)
    await redis.setex(
        key,
        settings.RESET_CODE_TTL,
        json.dumps({"code_hash": code_hash, "attempts": 0}),
    )


async def _verify_code(
    redis: Redis,
    key: str,
    code: str,
    *,
    max_attempts: int,
    failures_key: Callable[[dict], str],
    error_detail: str,
) -> dict:
    """Verify a 6-digit code against the stored hash.

    Shared logic for both password-reset and email-verification flows.
    Increments the attempt counter on each wrong guess.  After
    ``max_attempts`` wrong attempts the code is invalidated.  ``failures_key``
    names the daily counter for the stored record; a new code does not reset it.

    Returns the stored record that the code matched.
    Raises ``HTTPException(401)`` with the given ``error_detail`` on failure and
    ``HTTPException(429)`` during backoff or once the daily limit is spent.
    """
    raw = await redis.get(key)
    if raw is None:
        raise HTTPException(status_code=401, detail=error_detail)

    data: dict = json.loads(raw)

    if data["attempts"] >= max_attempts:
        await redis.delete(key)
        raise HTTPException(status_code=401, detail=error_detail)

    # Exponential backoff: enforce progressive delay between failed attempts
    if data["attempts"] > 0:
        last_failed = data.get("last_failed_at", 0)
        backoff_seconds = min(2 ** (data["attempts"] - 1), 60)
        if time.time() - last_failed < backoff_seconds:
            raise HTTPException(status_code=429, detail="TOO_MANY_ATTEMPTS")

    # Reserve this attempt atomically before comparing, so parallel guesses
    # cannot all read the same stale counter and exceed ``max_attempts``.
    attempts_key = _attempts_key(key)
    attempt = await redis.incr(attempts_key)
    if attempt == 1:
        ttl = await redis.ttl(key)
        await redis.expire(attempts_key, ttl if ttl > 0 else 1)
    if attempt > max_attempts:
        # Keep the counter (it expires with the code) so the code stays
        # locked even if a parallel request writes it back.
        await redis.delete(key)
        raise HTTPException(status_code=401, detail=error_detail)

    # Reserved before comparing, for the same reason as the counter above.
    daily_key = f"{_CODE_FAILURES_PREFIX}{failures_key(data)}"
    failures = int(await redis.incr(daily_key))
    await redis.expire(daily_key, _CODE_FAILURES_WINDOW, nx=True)
    if failures > settings.CODE_MAX_FAILURES_PER_DAY:
        raise HTTPException(status_code=429, detail="TOO_MANY_ATTEMPTS")

    code_hash = hashlib.sha256(code.encode()).hexdigest()

    if not secrets.compare_digest(code_hash, data["code_hash"]):
        # max(): codes stored before the counter existed keep their recorded failures.
        data["attempts"] = max(attempt, data["attempts"] + 1)
        data["last_failed_at"] = time.time()
        # XX: never recreate a code that was invalidated or expired meanwhile.
        await redis.set(key, json.dumps(data), xx=True, keepttl=True)
        raise HTTPException(status_code=401, detail=error_detail)

    # The caller proved access to the mailbox.
    await redis.delete(daily_key)
    return data


async def verify_reset_code(redis: Redis, email: str, code: str) -> bool:
    """Verify a 6-digit password reset code against the stored hash."""
    await _verify_code(
        redis,
        f"{_RESET_CODE_PREFIX}{email}",
        code,
        max_attempts=settings.RESET_CODE_MAX_ATTEMPTS,
        failures_key=lambda _: f"reset:{email}",
        error_detail="INVALID_RESET_CODE",
    )
    return True


async def delete_reset_code(redis: Redis, email: str) -> None:
    """Delete a reset code from Redis after successful password reset."""
    key = f"{_RESET_CODE_PREFIX}{email}"
    await redis.delete(key, _attempts_key(key))


async def store_verify_code(
    redis: Redis,
    user_id: str,
    code: str,
    *,
    email: str | None = None,
    new_email: str | None = None,
) -> None:
    """Store an email verification code hash in Redis with 30-minute TTL.

    Any previous unused code for the same user is implicitly overwritten
    because the key ``verify_code:{user_id}`` is the same.

    ``email`` is the current address that an initial verification code was sent
    to; the code then confirms only that address.
    If ``new_email`` is provided, it is stored alongside the code so that
    ``verify-email`` can apply the email change upon successful verification.
    """
    code_hash = hashlib.sha256(code.encode()).hexdigest()
    data: dict = {"code_hash": code_hash, "attempts": 0}
    if email is not None:
        data["email"] = email
    if new_email is not None:
        data["new_email"] = new_email
    key = f"{_VERIFY_CODE_PREFIX}{user_id}"
    # Reset the counter before publishing (see store_reset_code).
    await redis.set(_attempts_key(key), 0, ex=settings.VERIFY_CODE_TTL)
    await redis.setex(key, settings.VERIFY_CODE_TTL, json.dumps(data))


async def verify_verify_code(
    redis: Redis, user_id: str, code: str, *, current_email: str
) -> str | None:
    """Verify a 6-digit email verification code against the stored hash.

    Returns the pending new email that the code confirms, or None when it
    confirms ``current_email``. Callers must use this value, not an earlier read:
    a concurrent request can replace the stored code in between.
    """

    def pending_email(data: dict) -> str | None:
        # Lowercased here too: codes stored before emails were normalized keep their case.
        return (data.get("new_email") or "").lower() or None

    data = await _verify_code(
        redis,
        f"{_VERIFY_CODE_PREFIX}{user_id}",
        code,
        max_attempts=settings.VERIFY_CODE_MAX_ATTEMPTS,
        # Per mailbox, not per user: +tag accounts share one budget.
        failures_key=lambda d: f"verify:{mailbox_address(pending_email(d) or current_email)}",
        error_detail="INVALID_VERIFICATION_CODE",
    )
    pending = pending_email(data)
    if pending is None and data.get("email") not in (None, current_email):
        raise HTTPException(status_code=401, detail="INVALID_VERIFICATION_CODE")
    return pending


async def delete_verify_code(redis: Redis, user_id: str) -> None:
    """Delete a verification code from Redis after successful verification."""
    key = f"{_VERIFY_CODE_PREFIX}{user_id}"
    await redis.delete(key, _attempts_key(key))


async def get_user_by_phone(db: AsyncSession, phone_number: str) -> User | None:
    """Find a user by phone number."""
    result = await db.execute(select(User).where(User.phone_number == phone_number))
    return result.scalar_one_or_none()


async def refresh_tokens(db: AsyncSession, redis: Redis, old_refresh_token: str) -> dict:
    """Refresh token pair with Redis grace period for concurrent requests.

    If the same old token arrives again within 10s, returns the cached result
    from Redis instead of failing with 401. When Redis is unavailable, grace
    period is skipped (acceptable degradation).
    """
    old_hash = hash_refresh_token(old_refresh_token)
    cache_key = f"refresh_grace:{old_hash}"

    # Step 1: Check Redis grace cache first
    try:
        cached = await redis.get(cache_key)
        if cached:
            return dict(json.loads(cached))
    except RedisError:
        logger.warning("Redis unavailable during grace period check")

    # Step 2: Consume the old token atomically, serialized against revocation.
    user_id = await db.scalar(
        select(RefreshToken.user_id).where(RefreshToken.token_hash == old_hash)
    )
    if user_id is None:
        raise HTTPException(status_code=401, detail="INVALID_REFRESH_TOKEN")
    # FOR SHARE on the user row: a password change or logout holds FOR UPDATE
    # (lock_user_row), so it either finishes first or waits for this rotation.
    await db.execute(select(User.id).where(User.id == user_id).with_for_update(read=True))
    consumed = (
        await db.execute(
            delete(RefreshToken)
            .where(RefreshToken.token_hash == old_hash)
            .returning(RefreshToken.expires_at)
        )
    ).first()
    if consumed is None:  # revoked or rotated by a concurrent request
        await db.rollback()
        raise HTTPException(status_code=401, detail="INVALID_REFRESH_TOKEN")
    if consumed.expires_at < datetime.now(UTC):
        await db.commit()
        raise HTTPException(status_code=401, detail="REFRESH_TOKEN_EXPIRED")

    # Step 3: Mint and store the successor while holding the lock, so a waiting
    # password change stamps password_changed_at after this access token's iat_us.
    new_access = create_access_token(user_id)
    new_refresh = create_refresh_token()
    db.add(
        RefreshToken(
            user_id=user_id,
            token_hash=hash_refresh_token(new_refresh),
            expires_at=datetime.now(UTC) + timedelta(days=settings.JWT_REFRESH_TOKEN_EXPIRE_DAYS),
        )
    )
    await db.commit()

    # Step 4: Cache response with 10s TTL for grace period
    response = {
        "user_id": str(user_id),
        "access_token": new_access,
        "refresh_token": new_refresh,
    }
    try:
        await redis.setex(cache_key, 10, json.dumps(response))
    except RedisError:
        logger.warning("Redis unavailable during grace period cache write")

    return response
