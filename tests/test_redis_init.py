import pytest

import app.redis as redis_mod
from app.redis import get_redis


@pytest.mark.asyncio
async def test_get_redis_raises_when_not_initialized():
    original = redis_mod.redis_client
    redis_mod.redis_client = None  # type: ignore[assignment]
    try:
        with pytest.raises(RuntimeError, match="Redis not initialized"):
            await get_redis()
    finally:
        redis_mod.redis_client = original
