from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.security import HTTPAuthorizationCredentials
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.dependencies.auth import get_current_user, security
from app.dependencies.redis import require_redis
from app.middleware.rate_limiter import get_user_key, limiter
from app.models.user import User
from app.schemas.auth import OkResponse
from app.schemas.errors import BEARER_TOKEN_ERRORS, responses_for
from app.schemas.fcm import FcmRegisterRequest
from app.services.auth_service import lock_live_session
from app.services.fcm_service import update_user_fcm_token

router = APIRouter(prefix="/fcm", tags=["fcm"])


@router.post(
    "/register",
    response_model=OkResponse,
    responses=responses_for(
        {
            401: BEARER_TOKEN_ERRORS,
            422: ["VALIDATION_ERROR"],
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
            503: ["SERVICE_UNAVAILABLE"],
        }
    ),
)
@limiter.limit("60/minute", key_func=get_user_key)
async def register_fcm_token(
    request: Request,
    response: Response,
    body: FcmRegisterRequest,
    credentials: HTTPAuthorizationCredentials = Depends(security),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(require_redis),
):
    """Register or update FCM token for push notifications."""
    try:
        live = await lock_live_session(db, redis, current_user, credentials.credentials)
    except RedisError:
        raise HTTPException(status_code=503, detail="SERVICE_UNAVAILABLE")
    if not live:
        raise HTTPException(status_code=401, detail="TOKEN_REVOKED")
    await update_user_fcm_token(db, current_user.id, body.fcm_token)
    return OkResponse()
