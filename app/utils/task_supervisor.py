"""Background task supervisor: reports crashes via Sentry and restarts the task.

Start every background loop with `supervise(loop_function, name=...)`. A crash
is logged, sent to Sentry and followed by a restart after a backoff delay, so
one unexpected error (a DB outage raises OSError, not only OperationalError)
does not stop the task until the next deploy. Cancellation (task.cancel() on
shutdown) stops the task for good.
"""

import asyncio
import logging
import time
from collections.abc import Callable, Coroutine
from typing import Any

import sentry_sdk

logger = logging.getLogger(__name__)

RESTART_DELAY_MIN_SECONDS = 30
RESTART_DELAY_MAX_SECONDS = 300
# A run longer than this counts as healthy: the next crash starts the backoff again.
RESTART_DELAY_RESET_AFTER_SECONDS = 300


def _now() -> float:
    return time.monotonic()


def supervise(
    loop_function: Callable[[], Coroutine[Any, Any, Any]], *, name: str
) -> asyncio.Task[None]:
    """Run `loop_function()` as a task and restart it whenever it crashes."""
    return asyncio.create_task(_run_with_restarts(loop_function, name), name=name)


async def _run_with_restarts(
    loop_function: Callable[[], Coroutine[Any, Any, Any]], name: str
) -> None:
    delay = RESTART_DELAY_MIN_SECONDS
    while True:
        started = _now()
        try:
            await loop_function()
        except Exception as exc:  # broad: any crash must lead to a restart
            # A cancel that surfaced as another error (e.g. a DB error from the
            # session rollback) is a normal shutdown: no Sentry event, no restart.
            current = asyncio.current_task()
            if current is not None and current.cancelling():
                logger.warning("Background task '%s' raised while stopping: %s", name, exc)
                return
            logger.error("Background task '%s' crashed: %s", name, exc, exc_info=exc)
            sentry_sdk.capture_exception(exc)
        else:
            logger.info("Background task '%s' exited normally", name)
            return

        if _now() - started > RESTART_DELAY_RESET_AFTER_SECONDS:
            delay = RESTART_DELAY_MIN_SECONDS
        logger.warning("Background task '%s' restarts in %d s", name, delay)
        await asyncio.sleep(delay)
        delay = min(delay * 2, RESTART_DELAY_MAX_SECONDS)
