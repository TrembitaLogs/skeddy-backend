import logging

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.dependencies.auth import get_current_user
from app.middleware.rate_limiter import get_user_key, limiter
from app.models.user import User
from app.schemas.errors import responses_for
from app.schemas.profile import UpdateProfileRequest, UpdateProfileResponse

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/profile", tags=["profile"])

_BEARER_TOKEN_ERRORS = [
    "INVALID_OR_EXPIRED_TOKEN",
    "INVALID_TOKEN_PAYLOAD",
    "TOKEN_REVOKED",
    "USER_NOT_FOUND",
]


@router.patch(
    "",
    response_model=UpdateProfileResponse,
    responses=responses_for(
        {
            401: _BEARER_TOKEN_ERRORS,
            409: ["PHONE_ALREADY_EXISTS"],
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("30/minute", key_func=get_user_key)
async def update_profile(
    request: Request,
    response: Response,
    body: UpdateProfileRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Update driver profile fields (phone_number).

    Only fields present in the request body are updated.
    Send null to clear a field. Omit a field to leave it unchanged.
    """
    fields_to_update = body.model_fields_set

    if not fields_to_update:
        return UpdateProfileResponse()

    if "phone_number" in fields_to_update:
        if body.phone_number is not None:
            existing = await db.execute(
                select(User).where(
                    User.phone_number == body.phone_number, User.id != current_user.id
                )
            )
            if existing.scalar_one_or_none():
                raise HTTPException(status_code=409, detail="PHONE_ALREADY_EXISTS")
        current_user.phone_number = body.phone_number

    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=409, detail="PHONE_ALREADY_EXISTS")

    return UpdateProfileResponse()
