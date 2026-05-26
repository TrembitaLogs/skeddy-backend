"""Regression test: background task modules must access redis_client via module
attribute access, not a direct import that binds the None value at import time.

If a task does ``from app.redis import redis_client`` the local name is bound
to the value of ``app.redis.redis_client`` at import time (None).  Even after
``init_redis()`` assigns a real client, the task's local name still points at
None.

The fix is to use ``import app.redis as redis_mod`` and then reference
``redis_mod.redis_client``, so the attribute lookup is deferred to call time.
"""

from unittest.mock import AsyncMock

import pytest

import app.redis as redis_mod


@pytest.mark.asyncio
async def test_task_modules_see_redis_client_after_init():
    """Regression: tasks must access redis_client via redis_mod.redis_client,
    not 'from app.redis import redis_client' (which binds to None at import).
    """
    # Set up a fake redis after task modules have already imported app.redis.
    fake_redis = AsyncMock()
    original = redis_mod.redis_client
    redis_mod.redis_client = fake_redis
    try:
        # Import task modules AFTER setting fake_redis to verify they read
        # the current value, not the import-time value.
        # (Re-imports are no-ops because modules are cached, so the
        # task module's view of redis_mod.redis_client should still
        # reflect the current assignment.)
        # All these modules should now see redis_mod.redis_client == fake_redis
        # The simplest robust check: assert that the module uses the indirection
        # pattern by scanning the source for the right idiom.
        import inspect

        from app.tasks import (
            balance_reconciliation,
            cluster_manager,
            low_balance_reminder,
            purchase_recovery,
            ride_verification,
        )

        for mod in (
            cluster_manager,
            ride_verification,
            purchase_recovery,
            low_balance_reminder,
            balance_reconciliation,
        ):
            src = inspect.getsource(mod)
            # The bug pattern is "from app.redis import redis_client"
            assert "from app.redis import redis_client" not in src, (
                f"{mod.__name__} still uses the buggy import pattern that "
                "binds redis_client to None at import time"
            )
            # The correct pattern uses redis_mod.redis_client or similar attribute access
            assert "redis_mod.redis_client" in src or "redis_module.redis_client" in src, (
                f"{mod.__name__} doesn't use the indirection pattern"
            )
    finally:
        redis_mod.redis_client = original
