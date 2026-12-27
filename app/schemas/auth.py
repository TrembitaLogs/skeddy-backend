import re
import uuid
from datetime import datetime
from typing import Annotated

from pydantic import AfterValidator, BaseModel, EmailStr, Field, field_validator


def _validate_password_uppercase(v: str) -> str:
    """Require at least one uppercase letter in the password."""
    if not any(c.isupper() for c in v):
        raise ValueError("PASSWORD_REQUIRES_UPPERCASE")
    return v


def _validate_password_byte_length(v: str) -> str:
    """Reject passwords whose UTF-8 representation exceeds bcrypt's 72-byte input cap."""
    if len(v.encode()) > 72:
        raise ValueError("PASSWORD_TOO_LONG")
    return v


# One mailbox, one account: addresses are stored and matched in lowercase
# (users.email has a CHECK constraint to match).
NormalizedEmail = Annotated[EmailStr, AfterValidator(str.lower)]


PasswordStr = Annotated[
    str,
    Field(min_length=8),
    AfterValidator(_validate_password_uppercase),
    AfterValidator(_validate_password_byte_length),
]


class RegisterRequest(BaseModel):
    """Registration request schema."""

    email: NormalizedEmail
    password: PasswordStr
    phone_number: str | None = None

    @field_validator("phone_number")
    @classmethod
    def validate_phone_e164(cls, v: str | None) -> str | None:
        if v is None:
            return v
        if not re.match(r"^\+[0-9]{7,15}$", v):
            raise ValueError("INVALID_PHONE_FORMAT")
        return v


class LoginRequest(BaseModel):
    """Login request schema."""

    email: NormalizedEmail
    password: str


class AuthResponse(BaseModel):
    """Authentication response with JWT tokens."""

    user_id: uuid.UUID
    access_token: str
    refresh_token: str


class ChangePasswordRequest(BaseModel):
    """Change password request schema."""

    current_password: str
    new_password: PasswordStr


class RefreshRequest(BaseModel):
    """Token refresh request schema."""

    refresh_token: str


class ChangeEmailRequest(BaseModel):
    """Change email request schema."""

    new_email: NormalizedEmail
    password: str


class ProfileResponse(BaseModel):
    """User profile response."""

    user_id: uuid.UUID
    email: str
    email_verified: bool
    phone_number: str | None
    legacy_credits_restored: bool
    created_at: datetime


class RequestResetRequest(BaseModel):
    """Password reset request schema."""

    email: NormalizedEmail


class RequestResetResponse(BaseModel):
    """Same shape for known and unknown emails."""

    ok: bool = True
    reset_id: str


class ResetPasswordRequest(BaseModel):
    """Reset password with verification code schema."""

    email: NormalizedEmail
    code: str = Field(..., min_length=6, max_length=6, pattern=r"^\d{6}$")
    new_password: PasswordStr
    reset_id: str | None = Field(
        None,
        pattern=r"^[A-Za-z0-9_-]{22}$",
        description="From the request-reset response. Without it the latest code applies.",
    )


class VerifyEmailRequest(BaseModel):
    """Verify email with verification code schema."""

    code: str = Field(..., min_length=6, max_length=6, pattern=r"^\d{6}$")


class DeleteAccountRequest(BaseModel):
    """Delete account request schema."""

    password: str


class OkResponse(BaseModel):
    """Generic success response."""

    ok: bool = True
