import hashlib
import ipaddress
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
# login_attempts:{email}:{network} → failures of one client network; locks it for 15 min
# login_attempts:{email} → failures from everywhere; the ceiling for distributed guessing
# login_attempts:admin:{ip} → admin panel, one counter only
_LOGIN_ATTEMPTS_PREFIX = "login_attempts:"
_LOCKOUT_THRESHOLD = 5  # failed attempts before the client network locks
_LOCKOUT_TOTAL_THRESHOLD = 100  # per email and counting window, from all networks
_LOCKOUT_SECONDS = 900  # 15 min lockout
_LOCKOUT_COUNTER_TTL = 3600  # counting window, from the first attempt


def client_network(ip: str) -> str:
    """The unit that per-client counters use: an IPv4 address or an IPv6 /64.

    One IPv6 client usually owns a whole /64, so a full address would not limit it.
    """
    try:
        address = ipaddress.ip_address(ip)
    except ValueError:
        return "unknown"
    if isinstance(address, ipaddress.IPv6Address):
        if address.ipv4_mapped:
            return str(address.ipv4_mapped)
        return str(ipaddress.ip_network((address, 64), strict=False).network_address)
    return str(address)


def _login_counters(email: str, ip: str | None) -> list[tuple[str, int]]:
    """(key, threshold) pairs to count an attempt on, the one that locks first."""
    key = f"{_LOGIN_ATTEMPTS_PREFIX}{email}"
    if ip is None:
        return [(key, _LOCKOUT_THRESHOLD)]
    return [
        (f"{key}:{client_network(ip)}", _LOCKOUT_THRESHOLD),
        (key, _LOCKOUT_TOTAL_THRESHOLD),
    ]


async def reserve_login_attempt(redis: Redis, email: str, ip: str | None = None) -> int | None:
    """Count this password attempt before the password is checked.

    Counting first makes the lockout hold under concurrent guesses: every
    request takes its own slot, so at most the threshold number of attempts
    reach bcrypt. Raises HTTPException(429 ACCOUNT_LOCKED) past a threshold.
    With ``ip`` the low threshold applies to that client only, so a stranger
    cannot lock the owner out alone. Returns the attempt number of the first
    counter, or None when Redis is unavailable.
    """
    first: int | None = None
    try:
        for key, threshold in _login_counters(email, ip):
            attempts = int(await redis.incr(key))
            # NX: never extend a running lockout, but never leave the key without a TTL
            await redis.expire(key, _LOCKOUT_COUNTER_TTL, nx=True)
            # Raised before the next counter: a locked client must not use up the total.
            if attempts > threshold:
                raise HTTPException(status_code=429, detail="ACCOUNT_LOCKED")
            if first is None:
                first = attempts
    except RedisError:
        logger.warning("Redis unavailable for lockout check, allowing login")
        return None
    return first


async def record_failed_login(
    redis: Redis, email: str, attempts: int | None, ip: str | None = None
) -> None:
    """Start the lockout when a reserved attempt that failed reached the threshold.

    Failures below the threshold leave the TTL alone: the counter TTL is set at
    reservation, and a slow earlier failure must not overwrite a lockout TTL
    that a later attempt already started.
    """
    if attempts is None or attempts < _LOCKOUT_THRESHOLD:
        return
    try:
        await redis.expire(_login_counters(email, ip)[0][0], _LOCKOUT_SECONDS)
    except RedisError:
        logger.warning("Redis unavailable for login attempt tracking")


async def release_login_attempt(
    redis: Redis, email: str, attempts: int | None, ip: str | None = None
) -> None:
    """Give back a reserved attempt whose request failed before a password verdict.

    Keeps retries during a database outage from locking the account.
    """
    if attempts is None:
        return
    try:
        for key, _ in _login_counters(email, ip):
            if await redis.decr(key) <= 0:
                await redis.delete(key)
    except RedisError:
        logger.warning("Redis unavailable for releasing a login attempt")


async def clear_login_attempts(redis: Redis, email: str, ip: str | None = None) -> None:
    """Clear the failed login counters of this client and the total on successful login."""
    try:
        await redis.delete(*(key for key, _ in _login_counters(email, ip)))
    except RedisError:
        logger.warning("Redis unavailable for clearing login attempts")


# --- Password reset code Redis key schema (code-based) ---
# reset_code:{email}:{reset_id} → JSON {"code_hash": "sha256...", "attempts": 0, "issued_us": ...}
# reset_code:{email} → the same record of the latest request, for clients that send no reset_id
# {either key}:attempts → atomic attempt counter (same TTL as the code)
_RESET_CODE_PREFIX = "reset_code:"

# --- Email verification code Redis key schema (code-based) ---
# verify_code:{user_id} → JSON {"code_hash": "sha256...", "attempts": 0}
# verify_code:{user_id}:attempts → atomic attempt counter (same TTL as the code)
_VERIFY_CODE_PREFIX = "verify_code:"

# --- Failed code guesses across codes ---
# code_failures:{reset|verify}:{address}:{network} → guesses of one client network
# code_failures:{reset|verify}:{address} → guesses from everywhere
# One fixed 24 h window each. A new code gets a fresh per-code counter, so these
# must survive a new code.
_CODE_FAILURES_PREFIX = "code_failures:"
_CODE_FAILURES_WINDOW = 86400


# Deletes KEYS, or replaces KEYS[1], only while KEYS[1] still holds the record in
# ARGV[1]: a new code stored under the same key since it was read must survive.
_IF_SAME_CODE_LUA = """
local raw = redis.call('GET', KEYS[1])
if not raw then return 0 end
local current, record = cjson.decode(raw), cjson.decode(ARGV[1])
if current.code_hash ~= record.code_hash or current.issued_us ~= record.issued_us then
    return 0
end
if ARGV[2] == 'delete' then
    redis.call('DEL', unpack(KEYS))
else
    redis.call('SET', KEYS[1], ARGV[1], 'KEEPTTL')
end
return 1
"""


async def _if_same_code(redis: Redis, action: str, record: dict, *keys: str) -> None:
    await redis.eval(  # type: ignore[misc]
        _IF_SAME_CODE_LUA, len(keys), *keys, json.dumps(record), action
    )


def _attempts_key(code_key: str) -> str:
    """Atomic attempt counter for a reset/verify code key (``{code_key}:attempts``)."""
    return f"{code_key}:attempts"


def _reset_key(email: str, reset_id: str | None) -> str:
    key = f"{_RESET_CODE_PREFIX}{email}"
    return f"{key}:{reset_id}" if reset_id else key


def hash_password(password: str) -> str:
    salt = bcrypt.gensalt(rounds=_ROUNDS)
    return bcrypt.hashpw(password.encode()[:_BCRYPT_MAX_BYTES], salt).decode()


def verify_password(plain_password: str, hashed_password: str) -> bool:
    return bcrypt.checkpw(plain_password.encode()[:_BCRYPT_MAX_BYTES], hashed_password.encode())


async def verify_reauth_password(
    db: AsyncSession, redis: Redis, user: User, password: str, ip: str
) -> bool:
    """Re-check the password of a signed-in user under the same lockout as /login.

    Raises 429 ACCOUNT_LOCKED when locked; returns False on a wrong password.
    On success holds FOR UPDATE on the user row until the caller commits, so a
    concurrent password reset cannot be overwritten with the old password.
    """
    attempts = await reserve_login_attempt(redis, user.email, ip)
    # FOR UPDATE at once: two requests upgrading from FOR SHARE would deadlock.
    if not verify_password(password, user.password_hash) or not await lock_password_if_current(
        db, user.id, user.password_hash, for_update=True
    ):
        await record_failed_login(redis, user.email, attempts, ip)
        return False
    await clear_login_attempts(redis, user.email, ip)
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


# --- Logout Redis key schema ---
# sessions_revoked:{user_id} → epoch microseconds; access tokens minted earlier are dead.
# TTL = access token lifetime, after which every such token has expired by itself.
_SESSIONS_REVOKED_PREFIX = "sessions_revoked:"


async def revoke_access_tokens(redis: Redis, user_id: UUID) -> None:
    """End every access token issued to the user so far.

    Call while holding lock_user_row: a token rotation in flight has then either
    minted its access token before this moment or will find no refresh token.
    """
    await redis.setex(
        f"{_SESSIONS_REVOKED_PREFIX}{user_id}",
        settings.JWT_ACCESS_TOKEN_EXPIRE_HOURS * 3600,
        str(epoch_us(datetime.now(UTC))),
    )


def issued_before(payload: dict, moment_us: int) -> bool:
    """Whether the token was minted before the moment, in microseconds.

    Whole-second iat cannot order a mint and a revocation of the same second.
    """
    iat_us = payload.get("iat_us")
    if iat_us is not None:
        return bool(iat_us < moment_us)
    # Token from before iat_us existed: be strict, it expires within 24 h.
    iat = payload.get("iat")
    return iat is None or iat <= moment_us // 1_000_000


async def is_token_revoked(redis: Redis, payload: dict) -> bool:
    """Whether the token was blacklisted or its user logged out after it was minted."""
    jti = payload.get("jti")
    if jti and await is_token_blacklisted(redis, jti):
        return True
    revoked_at = await redis.get(f"{_SESSIONS_REVOKED_PREFIX}{payload.get('sub')}")
    return revoked_at is not None and issued_before(payload, int(revoked_at))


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
    payload = decode_access_token(token)
    return payload is not None and not await is_token_revoked(redis, payload)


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


async def store_reset_code(redis: Redis, email: str, code: str) -> str:
    """Store a password reset code hash in Redis with 15-minute TTL.

    Returns the reset_id of this request. The code is stored under that id, where
    no other request can replace it, and under the email alone, where the next
    request does: that copy serves clients that do not send a reset_id.
    """
    reset_id = secrets.token_urlsafe(16)
    record = json.dumps(
        {
            "code_hash": hashlib.sha256(code.encode()).hexdigest(),
            "attempts": 0,
            "issued_us": epoch_us(datetime.now(UTC)),
        }
    )
    for key in (_reset_key(email, None), _reset_key(email, reset_id)):
        # Reset the counter before publishing, so a stale exhausted counter never
        # coexists with the new code.
        await redis.set(_attempts_key(key), 0, ex=settings.RESET_CODE_TTL)
        await redis.setex(key, settings.RESET_CODE_TTL, record)
    return reset_id


async def _verify_code(
    redis: Redis,
    key: str,
    code: str,
    *,
    max_attempts: int,
    failures_key: Callable[[dict], str],
    ip: str,
    error_detail: str,
) -> dict:
    """Verify a 6-digit code against the stored hash.

    Shared logic for both password-reset and email-verification flows.
    Increments the attempt counter on each wrong guess.  After
    ``max_attempts`` wrong attempts the code is invalidated.  ``failures_key``
    names the daily counters for the stored record; a new code does not reset them.

    Returns the stored record that the code matched.
    Raises ``HTTPException(401)`` with the given ``error_detail`` on failure and
    ``HTTPException(429)`` during backoff or once the daily limit is spent.
    """
    raw = await redis.get(key)
    if raw is None:
        raise HTTPException(status_code=401, detail=error_detail)

    data: dict = json.loads(raw)

    if data["attempts"] >= max_attempts:
        await _if_same_code(redis, "delete", data, key)
        raise HTTPException(status_code=401, detail=error_detail)

    # Exponential backoff: enforce progressive delay between failed attempts
    if data["attempts"] > 0:
        last_failed = data.get("last_failed_at", 0)
        backoff_seconds = min(2 ** (data["attempts"] - 1), 60)
        if time.time() - last_failed < backoff_seconds:
            raise HTTPException(status_code=429, detail="TOO_MANY_ATTEMPTS")

    # Both counters are reserved before comparing, so parallel guesses cannot all
    # read the same stale value and exceed a limit. The daily ones go first: a
    # request they refuse must not use up an attempt of the code. The client's own
    # counter precedes the total: once spent, it must not use up the total.
    total_key = f"{_CODE_FAILURES_PREFIX}{failures_key(data)}"
    client_key = f"{total_key}:{client_network(ip)}"
    for daily_key, limit in (
        (client_key, settings.CODE_MAX_FAILURES_PER_DAY),
        (total_key, settings.CODE_MAX_FAILURES_PER_DAY_TOTAL),
    ):
        failures = int(await redis.incr(daily_key))
        await redis.expire(daily_key, _CODE_FAILURES_WINDOW, nx=True)
        if failures > limit:
            raise HTTPException(status_code=429, detail="TOO_MANY_ATTEMPTS")

    attempts_key = _attempts_key(key)
    attempt = await redis.incr(attempts_key)
    if attempt == 1:
        ttl = await redis.ttl(key)
        await redis.expire(attempts_key, ttl if ttl > 0 else 1)
    if attempt > max_attempts:
        # Keep the counter (it expires with the code) so the code stays
        # locked even if a parallel request writes it back.
        await _if_same_code(redis, "delete", data, key)
        raise HTTPException(status_code=401, detail=error_detail)

    code_hash = hashlib.sha256(code.encode()).hexdigest()

    if not secrets.compare_digest(code_hash, data["code_hash"]):
        # max(): codes stored before the counter existed keep their recorded failures.
        data["attempts"] = max(attempt, data["attempts"] + 1)
        data["last_failed_at"] = time.time()
        # Never recreates a code that was invalidated, expired or replaced meanwhile.
        await _if_same_code(redis, "update", data, key)
        raise HTTPException(status_code=401, detail=error_detail)

    # The caller proved access to the mailbox.
    await redis.delete(client_key, total_key)
    return data


async def verify_reset_code(
    redis: Redis, email: str, code: str, *, ip: str, reset_id: str | None = None
) -> dict:
    """Verify a 6-digit password reset code; returns the stored record it matched."""
    return await _verify_code(
        redis,
        _reset_key(email, reset_id),
        code,
        max_attempts=settings.RESET_CODE_MAX_ATTEMPTS,
        failures_key=lambda _: f"reset:{email}",
        ip=ip,
        error_detail="INVALID_RESET_CODE",
    )


async def delete_reset_code(
    redis: Redis, email: str, record: dict, reset_id: str | None = None
) -> None:
    """Delete a handled reset code, and the latest-request copy if it is the same code."""
    for key in {_reset_key(email, None), _reset_key(email, reset_id)}:
        await _if_same_code(redis, "delete", record, key, _attempts_key(key))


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
    redis: Redis, user_id: str, code: str, *, current_email: str, ip: str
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
        ip=ip,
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
