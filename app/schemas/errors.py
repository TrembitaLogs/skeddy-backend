"""OpenAPI error response schemas + builder helpers.

Centralizes the error envelope shape used by app/middleware/error_handler.py so
every endpoint's Swagger documentation can reuse the same Pydantic model and
example builder. See docs/AUTH.md and docs/DESIGN.md for the API contract.
"""

from typing import Any

from pydantic import BaseModel, Field


class ErrorDetail(BaseModel):
    code: str = Field(description="Stable machine-readable error identifier")
    message: str = Field(description="Human-readable fallback for debugging")


class ErrorResponse(BaseModel):
    error: ErrorDetail


class ValidationErrorFieldDetail(BaseModel):
    field: str
    message: str


class ValidationErrorContent(BaseModel):
    code: str = Field(default="VALIDATION_ERROR")
    message: str = Field(default="Invalid request data")
    details: list[ValidationErrorFieldDetail]


class ValidationErrorResponse(BaseModel):
    error: ValidationErrorContent


# Short user-facing messages — these are the EXACT strings the server returns
# in HTTPException responses. Imported by app/middleware/error_handler.py so
# there is one source of truth: Swagger UI examples match real server output.
ERROR_MESSAGES: dict[str, str] = {
    # Auth — credentials & tokens
    "INVALID_CREDENTIALS": "Invalid email or password",
    "INVALID_OR_EXPIRED_TOKEN": "Invalid or expired token",
    "INVALID_TOKEN_PAYLOAD": "Invalid token payload",
    "TOKEN_REVOKED": "Token has been revoked",
    "USER_NOT_FOUND": "User not found",
    "INVALID_REFRESH_TOKEN": "Invalid refresh token",
    "REFRESH_TOKEN_EXPIRED": "Refresh token has expired",
    "INVALID_CURRENT_PASSWORD": "Invalid current password",
    # Auth — verification / reset codes
    "INVALID_VERIFICATION_CODE": "Invalid or expired verification code",
    "INVALID_RESET_CODE": "Invalid or expired reset code",
    "ALREADY_VERIFIED": "Email already verified",
    "TOO_MANY_ATTEMPTS": "Too many attempts, please wait before retrying",
    "ACCOUNT_LOCKED": "Account temporarily locked due to failed login attempts",
    # Auth — email change
    "EMAIL_UNCHANGED": "New email is the same as the current email",
    "EMAIL_ALREADY_EXISTS": "Email is already registered",
    "PHONE_ALREADY_EXISTS": "Phone number is already registered",
    # Device & pairing
    "INVALID_DEVICE_TOKEN": "Invalid device token",
    "DEVICE_TOKEN_EXPIRED": "Device token has expired",
    "DEVICE_NOT_PAIRED": "Device is not paired",
    "INVALID_OR_EXPIRED_CODE": "Invalid or expired pairing code",
    "PAIRING_CODE_EXPIRED": "Pairing code has expired",
    "PAIRING_CODE_USED": "Pairing code already used",
    # Search / app
    "EMAIL_NOT_VERIFIED": "Please verify your email to start searching",
    "INSUFFICIENT_CREDITS": "Insufficient credits to start searching",
    "NO_PAIRED_DEVICE": "No paired device found",
    # Rides
    "INVALID_CURSOR": "Invalid cursor format",
    "INVALID_SINCE": "Invalid since format, expected ISO 8601 datetime",
    # Credits / billing
    "UNKNOWN_PRODUCT": "Unknown product ID",
    "INVALID_PRODUCT_CONFIG": "Invalid product configuration",
    "INVALID_PURCHASE_TOKEN": "Invalid Google Play purchase token",
    "ORDER_STATE_CONFLICT": "Order state conflict, retry safe",
    "ALREADY_RESTORED": "Purchase already restored",
    "NO_MATCH": "No matching purchase found",
    # Schedule / ping
    "INVALID_TIMEZONE": "Invalid IANA timezone identifier",
    "INVALID_TIME_FORMAT": "Invalid time format, expected HH:MM",
    # Validation / rate limiting / service
    "VALIDATION_ERROR": "Invalid request data",
    "UNSUPPORTED_MEDIA_TYPE": "Content-Type must be application/json",
    "RATE_LIMIT_EXCEEDED": "Rate limit exceeded",
    "SERVICE_UNAVAILABLE": "Service temporarily unavailable",
    "INTERNAL_ERROR": "Internal server error",
}


# Developer-facing descriptions used as `summary` in Swagger UI dropdowns.
# These are longer and explain WHEN the error fires, not what the user sees.
ERROR_DESCRIPTIONS: dict[str, str] = {
    # Auth — credentials & tokens
    "INVALID_CREDENTIALS": "Email/password (or device credentials) did not match any account.",
    "INVALID_OR_EXPIRED_TOKEN": "Access token is malformed or its `exp` claim has passed.",
    "INVALID_TOKEN_PAYLOAD": "Access token decoded but is missing required claims (e.g., `sub`).",
    "TOKEN_REVOKED": (
        "Token's jti is on the Redis blacklist, or was issued before the user's last "
        "password change."
    ),
    "USER_NOT_FOUND": "Token's user UUID does not match any row in `users` (account was deleted).",
    "INVALID_REFRESH_TOKEN": "Provided refresh token does not match any active session.",
    "REFRESH_TOKEN_EXPIRED": "Refresh token exists but its `expires_at` has passed.",
    "INVALID_CURRENT_PASSWORD": (
        "`current_password` supplied to /change-password does not match the stored hash."
    ),
    # Auth — verification / reset codes
    "INVALID_VERIFICATION_CODE": (
        "Email verification code is wrong, expired, or has exceeded its max-attempts cap."
    ),
    "INVALID_RESET_CODE": (
        "Password reset code is wrong, expired, or has exceeded its max-attempts cap."
    ),
    "ALREADY_VERIFIED": "Email is already verified — re-sending or re-verifying is a no-op.",
    "TOO_MANY_ATTEMPTS": (
        "Exponential backoff window not yet elapsed since the last failed code attempt."
    ),
    "ACCOUNT_LOCKED": (
        "Too many failed login attempts — account is temporarily locked (see `Retry-After`)."
    ),
    # Auth — email change
    "EMAIL_UNCHANGED": "`new_email` matches the user's current email.",
    "EMAIL_ALREADY_EXISTS": "Email is already registered to another account.",
    "PHONE_ALREADY_EXISTS": "Phone number is already registered to another account.",
    # Device & pairing
    "INVALID_DEVICE_TOKEN": "X-Device-Token header missing/invalid or device is unpaired.",
    "DEVICE_TOKEN_EXPIRED": "Device token decoded but its `expires_at` has passed.",
    "DEVICE_NOT_PAIRED": "X-Device-Id matches no paired device.",
    "INVALID_OR_EXPIRED_CODE": "Pairing code is wrong or has expired.",
    "PAIRING_CODE_EXPIRED": "Pairing code has expired.",
    "PAIRING_CODE_USED": "Pairing code was already consumed.",
    # Search / app
    "EMAIL_NOT_VERIFIED": "User must verify email before starting a search.",
    "INSUFFICIENT_CREDITS": (
        "Credit balance is zero or below threshold required to start a search."
    ),
    "NO_PAIRED_DEVICE": "User has no paired Search-app device to receive search commands.",
    # Rides
    "INVALID_CURSOR": "Pagination cursor in /rides/events is malformed.",
    "INVALID_SINCE": "`since` query parameter is not a valid ISO 8601 datetime.",
    # Credits / billing
    "UNKNOWN_PRODUCT": "`product_id` is not in the configured product catalog.",
    "INVALID_PRODUCT_CONFIG": "Server-side product config is inconsistent.",
    "INVALID_PURCHASE_TOKEN": (
        "Google Play returned `purchaseState != 0` or otherwise rejected the token."
    ),
    "ORDER_STATE_CONFLICT": (
        "Optimistic-lock conflict during purchase finalization — retry safe."
    ),
    "ALREADY_RESTORED": (
        "Purchase token has already been redeemed (idempotent restore returns the same response)."
    ),
    "NO_MATCH": "Restore request matched no purchase row in our DB.",
    # Schedule / ping
    "INVALID_TIMEZONE": "`timezone` is not a recognized IANA tz identifier.",
    "INVALID_TIME_FORMAT": "Schedule time string does not match `HH:MM` 24h format.",
    # Validation / rate limiting / service
    "VALIDATION_ERROR": (
        "Request body or query failed Pydantic validation. See `details` for per-field errors."
    ),
    "UNSUPPORTED_MEDIA_TYPE": "Content-Type must be application/json.",
    "RATE_LIMIT_EXCEEDED": "Too many requests — see `Retry-After` header.",
    "SERVICE_UNAVAILABLE": (
        "Upstream dependency (Redis / Google Play API) is unavailable. Retry-safe."
    ),
    "INTERNAL_ERROR": "Unhandled server error. Already reported to Sentry. Retry-safe.",
}


def _example_payload(code: str) -> dict[str, Any]:
    """Build the example response body — message matches real server output."""
    return {
        "error": {
            "code": code,
            "message": ERROR_MESSAGES.get(code, code),
        }
    }


def _validation_example() -> dict[str, Any]:
    return {
        "error": {
            "code": "VALIDATION_ERROR",
            "message": "Invalid request data",
            "details": [
                {"field": "body.email", "message": "value is not a valid email address"},
            ],
        }
    }


def build_error_response(codes: list[str]) -> dict[str, Any]:
    """Build a single status's response spec with one OpenAPI example per code.

    Renders in Swagger UI as a dropdown of named examples so frontend devs can
    see every variant of an error a status code can carry.
    """
    examples = {
        code: {
            "summary": ERROR_DESCRIPTIONS.get(code, code),
            "value": _example_payload(code),
        }
        for code in codes
    }
    return {
        "model": ErrorResponse,
        "description": " / ".join(codes),
        "content": {"application/json": {"examples": examples}},
    }


def _build_validation_response(codes: list[str]) -> dict[str, Any]:
    return {
        "model": ValidationErrorResponse,
        "description": " / ".join(codes) if codes else "VALIDATION_ERROR",
        "content": {
            "application/json": {
                "examples": {
                    "VALIDATION_ERROR": {
                        "summary": ERROR_DESCRIPTIONS["VALIDATION_ERROR"],
                        "value": _validation_example(),
                    }
                }
            }
        },
    }


# Status-code-to-codes presets reused across routers.
# Keep in sync with app/dependencies/auth.py (get_current_user) and
# app/dependencies/device_auth.py (verify_device).
BEARER_TOKEN_ERRORS = [
    "INVALID_OR_EXPIRED_TOKEN",
    "INVALID_TOKEN_PAYLOAD",
    "TOKEN_REVOKED",
    "USER_NOT_FOUND",
]

DEVICE_TOKEN_ERRORS = ["INVALID_DEVICE_TOKEN", "DEVICE_TOKEN_EXPIRED"]


def responses_for(spec: dict[int, list[str]]) -> dict[int | str, dict[str, Any]]:
    """Build a complete FastAPI ``responses=...`` dict from {status: [codes]}.

    Example:
        responses=responses_for({
            400: ["EMAIL_UNCHANGED"],
            401: ["INVALID_CREDENTIALS"],
            409: ["EMAIL_ALREADY_EXISTS"],
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        })
    """
    out: dict[int | str, dict[str, Any]] = {}
    for status, codes in spec.items():
        if status == 422:
            out[status] = _build_validation_response(codes)
        else:
            out[status] = build_error_response(codes)
    return out
