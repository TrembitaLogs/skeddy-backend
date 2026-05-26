"""Background task supervisor: logs and reports unexpected exits via Sentry.

Wrap any `asyncio.create_task` call with `supervise()` so silent crashes
become observable. Cancellation (via task.cancel() on shutdown) is treated
as normal.
"""

import asyncio
import logging
from collections.abc import Coroutine
from typing import Any

import sentry_sdk

logger = logging.getLogger(__name__)


def supervise(coro: Coroutine[Any, Any, Any], *, name: str) -> asyncio.Task[Any]:
    """Create a task and attach a done-callback that logs unexpected exits."""
    task = asyncio.create_task(coro, name=name)
    task.add_done_callback(lambda t: _on_done(t, name))
    return task


def _on_done(task: asyncio.Task[Any], name: str) -> None:
    if task.cancelled():
        return
    exc = task.exception()
    if exc is None:
        logger.info("Background task '%s' exited normally", name)
        return
    logger.error("Background task '%s' crashed: %s", name, exc, exc_info=exc)
    sentry_sdk.capture_exception(exc)
