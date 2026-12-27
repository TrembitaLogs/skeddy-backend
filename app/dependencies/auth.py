import logging
from uuid import UUID

from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.dependencies.redis import require_redis
from app.middleware.request_id import user_id_ctx
from app.models.user import User
from app.services.auth_service import (
    decode_access_token,
    epoch_us,
    is_token_revoked,
    issued_before,
)

logger = logging.getLogger(__name__)

# auto_error=False so we can return the project-standard error envelope
# ({"error": {"code": "INVALID_OR_EXPIRED_TOKEN", ...}}) when Authorization
# is missing. With the default (auto_error=True), FastAPI would short-circuit
# with HTTPException(401, "Not authenticated") before get_current_user runs.
security = HTTPBearer(auto_error=False)


async def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(security),
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(require_redis),
) -> User:
    """Extract and validate JWT from Authorization header, return the authenticated User."""
    if credentials is None:
        raise HTTPException(status_code=401, detail="INVALID_OR_EXPIRED_TOKEN")
    payload = decode_access_token(credentials.credentials)
    if not payload:
        raise HTTPException(status_code=401, detail="INVALID_OR_EXPIRED_TOKEN")

    user_id = payload.get("sub")
    if not user_id:
        raise HTTPException(status_code=401, detail="INVALID_TOKEN_PAYLOAD")

    # Check logout and the blacklist (fail-closed: require_redis validates upfront,
    # but also catch mid-request Redis failures for resilience)
    try:
        if await is_token_revoked(redis, payload):
            raise HTTPException(status_code=401, detail="TOKEN_REVOKED")
    except RedisError:
        logger.error("Redis unavailable during token revocation check — denying access")
        raise HTTPException(status_code=503, detail="SERVICE_UNAVAILABLE")

    result = await db.execute(select(User).where(User.id == UUID(user_id)))
    user = result.scalar_one_or_none()
    if not user:
        raise HTTPException(status_code=401, detail="USER_NOT_FOUND")

    # Reject tokens issued before the last password change
    if user.password_changed_at is not None and issued_before(
        payload, epoch_us(user.password_changed_at)
    ):
        raise HTTPException(status_code=401, detail="TOKEN_REVOKED")

    # Inject user_id into logging context for all downstream log messages
    user_id_ctx.set(str(user.id))

    return user
