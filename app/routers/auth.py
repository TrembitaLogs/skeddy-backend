import asyncio
import json
import logging
import time
from datetime import UTC, datetime, timedelta

import aiosmtplib
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.security import HTTPAuthorizationCredentials
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database import get_db
from app.dependencies.auth import get_current_user, security
from app.dependencies.redis import require_redis
from app.middleware.rate_limiter import get_user_key, limiter
from app.models.credit_balance import CreditBalance
from app.models.credit_transaction import CreditTransaction, TransactionType
from app.models.refresh_token import RefreshToken
from app.models.search_filters import SearchFilters
from app.models.search_status import SearchStatus
from app.models.user import User
from app.redis import get_redis
from app.schemas.auth import (
    AuthResponse,
    ChangeEmailRequest,
    ChangePasswordRequest,
    DeleteAccountRequest,
    LoginRequest,
    OkResponse,
    ProfileResponse,
    RefreshRequest,
    RegisterRequest,
    RequestResetRequest,
    RequestResetResponse,
    ResetPasswordRequest,
    VerifyEmailRequest,
)
from app.schemas.errors import BEARER_TOKEN_ERRORS, responses_for
from app.schemas.pairing import SearchLoginRequest, SearchLoginResponse
from app.services.auth_service import (
    blacklist_access_token,
    clear_login_attempts,
    create_access_token,
    create_refresh_token,
    delete_reset_code,
    delete_user_refresh_tokens,
    delete_verify_code,
    epoch_us,
    get_dummy_hash,
    get_user_by_phone,
    hash_password,
    hash_refresh_token,
    lock_password_if_current,
    lock_user_row,
    record_failed_login,
    refresh_tokens,
    release_login_attempt,
    reserve_login_attempt,
    revoke_access_tokens,
    save_refresh_token,
    set_password,
    store_reset_code,
    store_verify_code,
    verify_password,
    verify_reauth_password,
    verify_reset_code,
    verify_verify_code,
)
from app.services.config_service import get_registration_bonus_credits
from app.services.credit_service import add_credits, cache_balance, claim_registration_bonus
from app.services.email_service import (
    send_email_change_code,
    send_password_reset_code,
    send_verification_code,
    send_welcome_email,
)
from app.services.fcm_service import clear_fcm_token
from app.services.pairing_service import search_login
from app.services.ping_service import validate_timezone
from app.utils.codes import generate_six_digit_code

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/auth", tags=["auth"])


def _client_ip(request: Request) -> str:
    return request.client.host if request.client else "unknown"


# NOTE: `request: Request` and `response: Response` parameters appear in every endpoint
# because slowapi's @limiter.limit() decorator requires `request` for key extraction
# and `response` for injecting rate-limit headers (X-RateLimit-*, Retry-After).


@router.post(
    "/register",
    response_model=AuthResponse,
    status_code=201,
    responses=responses_for(
        {
            409: ["EMAIL_ALREADY_EXISTS", "PHONE_ALREADY_EXISTS"],
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
        }
    ),
)
@limiter.limit("10/minute")
async def register(
    request: Request,
    response: Response,
    body: RegisterRequest,
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
):
    # Check email uniqueness
    result = await db.execute(select(User).where(User.email == body.email))
    if result.scalar_one_or_none():
        raise HTTPException(status_code=409, detail="EMAIL_ALREADY_EXISTS")

    # Check phone uniqueness (if provided)
    if body.phone_number:
        existing = await get_user_by_phone(db, body.phone_number)
        if existing:
            raise HTTPException(status_code=409, detail="PHONE_ALREADY_EXISTS")

    # Create user with hashed password
    user = User(
        email=body.email,
        password_hash=hash_password(body.password),
        phone_number=body.phone_number,
    )
    db.add(user)
    await db.flush()  # Get user.id before creating related records

    # Create related records with defaults
    search_filters = SearchFilters(user_id=user.id)
    search_status = SearchStatus(user_id=user.id)
    db.add_all([search_filters, search_status])

    # Create credit balance with zero balance (bonus granted after email verification)
    credit_balance = CreditBalance(user_id=user.id, balance=0)
    db.add(credit_balance)

    # Generate tokens
    access_token = create_access_token(user.id)
    refresh_token = create_refresh_token()

    # Prepare refresh token for DB storage (not using save_refresh_token
    # to avoid its internal commit — everything must commit together)
    token_hash = hash_refresh_token(refresh_token)
    expires_at = datetime.now(UTC) + timedelta(days=settings.JWT_REFRESH_TOKEN_EXPIRE_DAYS)
    db.add(RefreshToken(user_id=user.id, token_hash=token_hash, expires_at=expires_at))

    # Single commit for the entire operation
    try:
        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        detail = "PHONE_ALREADY_EXISTS" if "phone_number" in str(exc) else "EMAIL_ALREADY_EXISTS"
        raise HTTPException(status_code=409, detail=detail)

    # Send welcome email (failure must not break registration)
    try:
        await send_welcome_email(body.email, user.language, db, redis)
    except (aiosmtplib.SMTPException, RedisError, OSError):
        logger.warning("Failed to send welcome email for user %s", user.id)

    return AuthResponse(user_id=user.id, access_token=access_token, refresh_token=refresh_token)


@router.post(
    "/login",
    response_model=AuthResponse,
    responses=responses_for(
        {
            401: ["INVALID_CREDENTIALS"],
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED", "ACCOUNT_LOCKED"],
            500: ["INTERNAL_ERROR"],
        }
    ),
)
@limiter.limit("10/minute")
async def login(
    request: Request,
    response: Response,
    body: LoginRequest,
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
):
    client_ip = _client_ip(request)
    # Count the attempt before checking credentials (429 when locked)
    attempts = await reserve_login_attempt(redis, body.email, client_ip)

    # Find user by email
    try:
        result = await db.execute(select(User).where(User.email == body.email))
    except Exception:
        await release_login_attempt(redis, body.email, attempts, client_ip)
        raise
    user = result.scalar_one_or_none()

    # Always run bcrypt verify to prevent timing-based email enumeration
    password_valid = verify_password(
        body.password, user.password_hash if user else get_dummy_hash()
    )
    if user and password_valid:
        password_valid = await lock_password_if_current(db, user.id, user.password_hash)
    user_agent = request.headers.get("user-agent", "unknown")
    if not user or not password_valid:
        await record_failed_login(redis, body.email, attempts, client_ip)
        logger.warning(
            "Login failed: invalid credentials",
            extra={"email": body.email, "ip": client_ip, "user_agent": user_agent},
        )
        raise HTTPException(status_code=401, detail="INVALID_CREDENTIALS")

    # Clear lockout counter on successful login
    await clear_login_attempts(redis, body.email, client_ip)

    # Generate token pair
    access_token = create_access_token(user.id)
    refresh_token = create_refresh_token()
    await save_refresh_token(
        db,
        user.id,
        refresh_token,
        datetime.now(UTC) + timedelta(days=settings.JWT_REFRESH_TOKEN_EXPIRE_DAYS),
    )

    logger.info(
        "Login successful",
        extra={"user_id": str(user.id), "ip": client_ip, "user_agent": user_agent},
    )
    return AuthResponse(user_id=user.id, access_token=access_token, refresh_token=refresh_token)


@router.post(
    "/refresh",
    response_model=AuthResponse,
    responses=responses_for(
        {
            401: ["INVALID_REFRESH_TOKEN", "REFRESH_TOKEN_EXPIRED"],
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
        }
    ),
)
@limiter.limit("10/minute")
async def refresh(
    request: Request,
    response: Response,
    body: RefreshRequest,
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
):
    result = await refresh_tokens(db, redis, body.refresh_token)
    return AuthResponse(**result)


@router.get(
    "/me",
    response_model=ProfileResponse,
    responses=responses_for(
        {
            401: BEARER_TOKEN_ERRORS,
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("60/minute", key_func=get_user_key)
async def get_profile(
    request: Request,
    response: Response,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    has_legacy_claim = await db.execute(
        select(CreditTransaction.id)
        .where(
            CreditTransaction.user_id == current_user.id,
            CreditTransaction.type == TransactionType.LEGACY_IMPORT,
        )
        .limit(1)
    )
    return ProfileResponse(
        user_id=current_user.id,
        email=current_user.email,
        email_verified=current_user.email_verified,
        phone_number=current_user.phone_number,
        legacy_credits_restored=has_legacy_claim.scalar_one_or_none() is not None,
        created_at=current_user.created_at,
    )


@router.post(
    "/verify-email",
    response_model=OkResponse,
    responses=responses_for(
        {
            400: ["ALREADY_VERIFIED"],
            401: [*BEARER_TOKEN_ERRORS, "INVALID_VERIFICATION_CODE"],
            409: ["EMAIL_ALREADY_EXISTS"],
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED", "TOO_MANY_ATTEMPTS"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("10/minute", key_func=get_user_key)
async def verify_email(
    request: Request,
    response: Response,
    body: VerifyEmailRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(require_redis),
):
    # Read stored data to check for pending email change
    key = f"verify_code:{current_user.id}"
    raw = await redis.get(key)
    pending_email = None
    if raw:
        data = json.loads(raw)
        pending_email = data.get("new_email")

    # For initial verification (no pending email change), check if already verified
    if not pending_email and current_user.email_verified:
        raise HTTPException(status_code=400, detail="ALREADY_VERIFIED")

    # Verify code (raises 401 on failure)
    pending_email = await verify_verify_code(
        redis,
        str(current_user.id),
        body.code,
        current_email=current_user.email,
        ip=_client_ip(request),
    )

    if pending_email:
        # Email change flow — update email, keep verified
        current_user.email = pending_email
        current_user.email_verified = True
        try:
            await db.commit()
        except IntegrityError:
            await db.rollback()
            raise HTTPException(status_code=409, detail="EMAIL_ALREADY_EXISTS")
        logger.info("Email changed for user %s to %s", current_user.id, pending_email)
    else:
        # Initial verification flow — single atomic transaction for
        # email_verified + registration bonus (prevents orphaned state
        # where email is verified but bonus is missing with no recovery path).
        current_user.email_verified = True
        await db.flush()

        # Grant registration bonus now that email is verified (S-04 fix): once per
        # account, and once per address (the claim survives account deletion).
        new_balance: int | None = None
        already_paid = await db.scalar(
            select(CreditTransaction.id)
            .where(
                CreditTransaction.user_id == current_user.id,
                CreditTransaction.type == TransactionType.REGISTRATION_BONUS,
            )
            .limit(1)
        )
        if already_paid is None and await claim_registration_bonus(db, current_user.email):
            new_balance = await add_credits(
                user_id=current_user.id,
                amount=await get_registration_bonus_credits(db, redis),
                tx_type=TransactionType.REGISTRATION_BONUS,
                reference_id=None,
                db=db,
                redis=redis,
                commit=False,
            )

        await db.commit()
        logger.info("Email verified for user %s", current_user.id)

        # Update Redis cache after successful commit
        if new_balance is not None:
            await cache_balance(current_user.id, new_balance, redis)

    # Delete used code from Redis
    await delete_verify_code(redis, str(current_user.id))

    return OkResponse()


@router.post(
    "/change-email",
    response_model=OkResponse,
    responses=responses_for(
        {
            400: ["EMAIL_UNCHANGED"],
            401: [*BEARER_TOKEN_ERRORS, "INVALID_CREDENTIALS"],
            409: ["EMAIL_ALREADY_EXISTS"],
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED", "ACCOUNT_LOCKED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("3/hour", key_func=get_user_key)
async def change_email(
    request: Request,
    response: Response,
    body: ChangeEmailRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(require_redis),
):
    """Request email change. Sends a verification code to the new email address.

    The email is only updated after the code is confirmed via POST /auth/verify-email.
    """
    if not await verify_reauth_password(
        db, redis, current_user, body.password, _client_ip(request)
    ):
        raise HTTPException(status_code=401, detail="INVALID_CREDENTIALS")

    # Check if new email is the same as current
    if body.new_email == current_user.email:
        raise HTTPException(status_code=400, detail="EMAIL_UNCHANGED")

    # Check if new email is already taken
    result = await db.execute(select(User).where(User.email == body.new_email))
    if result.scalar_one_or_none():
        raise HTTPException(status_code=409, detail="EMAIL_ALREADY_EXISTS")

    # Store verification code with pending new_email
    code = generate_six_digit_code()
    await store_verify_code(redis, str(current_user.id), code, new_email=body.new_email)
    # Release the user row lock of the password check before the slow SMTP call.
    await db.commit()

    # Send verification code to the NEW email address
    try:
        await send_email_change_code(body.new_email, code, current_user.language, db, redis)
    except (aiosmtplib.SMTPException, RedisError, OSError):
        logger.warning("Failed to send email change verification for user %s", current_user.id)

    return OkResponse()


@router.post(
    "/resend-verification",
    response_model=OkResponse,
    responses=responses_for(
        {
            400: ["ALREADY_VERIFIED"],
            401: BEARER_TOKEN_ERRORS,
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("3/hour", key_func=get_user_key)
async def resend_verification(
    request: Request,
    response: Response,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(require_redis),
):
    # Check if already verified
    if current_user.email_verified:
        raise HTTPException(status_code=400, detail="ALREADY_VERIFIED")

    # Generate new verification code (overwrites previous in Redis)
    code = generate_six_digit_code()
    await store_verify_code(redis, str(current_user.id), code, email=current_user.email)

    # Return the connection of get_current_user to the pool before the SMTP call.
    await db.commit()

    # Send verification email (failure must not break the endpoint)
    try:
        await send_verification_code(
            current_user.email, code, current_user.language, db=None, redis=redis
        )
    except (aiosmtplib.SMTPException, RedisError, OSError):
        logger.warning("Failed to send verification email for user %s", current_user.id)

    return OkResponse()


@router.post(
    "/change-password",
    response_model=OkResponse,
    responses=responses_for(
        {
            401: [*BEARER_TOKEN_ERRORS, "INVALID_CURRENT_PASSWORD"],
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED", "ACCOUNT_LOCKED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("10/minute")
async def change_password(
    request: Request,
    response: Response,
    body: ChangePasswordRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
):
    if not await verify_reauth_password(
        db, redis, current_user, body.current_password, _client_ip(request)
    ):
        raise HTTPException(status_code=401, detail="INVALID_CURRENT_PASSWORD")

    await set_password(db, current_user, hash_password(body.new_password))
    await db.commit()
    return OkResponse()


@router.post(
    "/logout",
    response_model=OkResponse,
    responses=responses_for(
        {
            401: BEARER_TOKEN_ERRORS,
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("10/minute")
async def logout(
    request: Request,
    response: Response,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
):
    # Under the lock and first: /fcm/register checks it again under the same lock,
    # so a registration in flight cannot bind a token after it is cleared below.
    await lock_user_row(db, current_user.id)
    try:
        await revoke_access_tokens(redis, current_user.id)
    except RedisError:
        # Not a 200: the client would believe that its other sessions have ended.
        raise HTTPException(status_code=503, detail="SERVICE_UNAVAILABLE")
    await delete_user_refresh_tokens(db, current_user.id)
    await clear_fcm_token(db, current_user.id)
    return OkResponse()


@router.delete(
    "/account",
    response_model=OkResponse,
    responses=responses_for(
        {
            401: [*BEARER_TOKEN_ERRORS, "INVALID_CREDENTIALS"],
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED", "ACCOUNT_LOCKED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("60/minute", key_func=get_user_key)
async def delete_account(
    request: Request,
    response: Response,
    body: DeleteAccountRequest,
    credentials: HTTPAuthorizationCredentials = Depends(security),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(require_redis),
):
    if not await verify_reauth_password(
        db, redis, current_user, body.password, _client_ip(request)
    ):
        raise HTTPException(status_code=401, detail="INVALID_CREDENTIALS")

    # Blacklist the current access token so it cannot be reused after deletion
    await blacklist_access_token(redis, credentials.credentials)

    await db.delete(current_user)
    await db.commit()

    logger.info("Account deleted for user %s", current_user.id)
    return OkResponse()


@router.post(
    "/request-reset",
    response_model=RequestResetResponse,
    responses=responses_for(
        {
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("1/minute")
async def request_reset(
    request: Request,
    response: Response,
    body: RequestResetRequest,
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(require_redis),
):
    # Constant-time: record start so we can pad the response time
    start = time.monotonic()

    result = await db.execute(select(User).where(User.email == body.email))
    user = result.scalar_one_or_none()

    # Stored for unknown emails too (never sent): otherwise the attempt limits of
    # /reset-password would answer 429 only for registered emails.
    code = generate_six_digit_code()
    reset_id = await store_reset_code(redis, body.email, code)

    if user:
        try:
            await send_password_reset_code(body.email, code, user.language, db, redis)
        except (aiosmtplib.SMTPException, RedisError, OSError):
            logger.warning("Failed to send reset email for password reset request")

    # Constant-time delay: ensure minimum 0.2s regardless of code path
    # to prevent timing-based user enumeration
    elapsed = time.monotonic() - start
    remaining = 0.2 - elapsed
    if remaining > 0:
        await asyncio.sleep(remaining)

    logger.info("Password reset requested")

    # Always return 200 to prevent email enumeration
    return RequestResetResponse(reset_id=reset_id)


@router.post(
    "/reset-password",
    response_model=OkResponse,
    responses=responses_for(
        {
            401: ["INVALID_RESET_CODE"],
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED", "TOO_MANY_ATTEMPTS"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("10/minute")
async def reset_password(
    request: Request,
    response: Response,
    body: ResetPasswordRequest,
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(require_redis),
):
    # Verify reset code (raises 401 on failure)
    record = await verify_reset_code(
        redis, body.email, body.code, ip=_client_ip(request), reset_id=body.reset_id
    )

    # Locked before the check below and until commit: of two resets with different
    # live codes, the second must see the password change of the first.
    result = await db.execute(select(User).where(User.email == body.email).with_for_update())
    user = result.scalar_one_or_none()
    # Several codes can be live at once: a password change ends the older ones.
    stale = (
        user is not None
        and user.password_changed_at is not None
        and record.get("issued_us", 0) < epoch_us(user.password_changed_at)
    )
    if user is None or stale:
        # Code was valid but user doesn't exist (edge case: deleted between request-reset and reset)
        await delete_reset_code(redis, body.email, record, body.reset_id)
        raise HTTPException(status_code=401, detail="INVALID_RESET_CODE")

    # Ends refresh tokens and the Search device token: re-login everywhere.
    await set_password(db, user, hash_password(body.new_password))
    await db.commit()

    # Delete used reset code from Redis
    await delete_reset_code(redis, body.email, record, body.reset_id)

    # The user proved ownership of the email: lift any failed-login lockout.
    await clear_login_attempts(redis, body.email, _client_ip(request))

    logger.info("Password reset completed for user %s", user.id)
    return OkResponse()


@router.post(
    "/search-login",
    response_model=SearchLoginResponse,
    responses=responses_for(
        {
            401: ["INVALID_CREDENTIALS"],
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED", "ACCOUNT_LOCKED"],
            500: ["INTERNAL_ERROR"],
        }
    ),
)
@limiter.limit("5/minute")
async def search_login_endpoint(
    request: Request,
    response: Response,
    body: SearchLoginRequest,
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
):
    """Authenticate Search App via email/password and register the device.

    No JWT auth required — credentials are provided in the request body.
    On success, returns a long-lived device_token for subsequent device auth.
    Logging in on a new device replaces the old one (old device gets 401 on next ping).
    """
    # A malformed timezone is not a password attempt: reject it before counting.
    validate_timezone(body.timezone)
    client_ip = _client_ip(request)
    # Shares the /login failed-attempt counters, so neither endpoint bypasses the lockout.
    attempts = await reserve_login_attempt(redis, body.email, client_ip)

    user_agent = request.headers.get("user-agent", "unknown")
    try:
        device_token, user_id = await search_login(
            email=body.email,
            password=body.password,
            device_id=body.device_id,
            timezone_str=body.timezone,
            db=db,
            device_model=body.device_model,
        )
    except HTTPException as exc:
        if exc.detail == "INVALID_CREDENTIALS":
            await record_failed_login(redis, body.email, attempts, client_ip)
        else:
            await release_login_attempt(redis, body.email, attempts, client_ip)
        logger.warning(
            "Search login failed",
            extra={"email": body.email, "ip": client_ip, "user_agent": user_agent},
        )
        raise
    except Exception:
        await release_login_attempt(redis, body.email, attempts, client_ip)
        raise
    await clear_login_attempts(redis, body.email, client_ip)
    logger.info(
        "Search login successful",
        extra={"user_id": str(user_id), "ip": client_ip, "user_agent": user_agent},
    )
    return SearchLoginResponse(device_token=device_token, user_id=user_id)
