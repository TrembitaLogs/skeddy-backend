import asyncio
import contextlib
import logging
from unittest.mock import AsyncMock, patch

import pytest

from app.utils.task_supervisor import supervise

SUPERVISOR = "app.utils.task_supervisor"


@pytest.mark.asyncio
async def test_crash_is_logged_reported_and_restarted(caplog):
    loop_function = AsyncMock(side_effect=[RuntimeError("boom"), None])

    with (
        caplog.at_level(logging.ERROR),
        patch(f"{SUPERVISOR}.sentry_sdk") as mock_sentry,
        patch(f"{SUPERVISOR}.asyncio.sleep", new_callable=AsyncMock) as mock_sleep,
    ):
        await supervise(loop_function, name="test-task")

    assert loop_function.await_count == 2
    mock_sleep.assert_awaited_once_with(30)
    mock_sentry.capture_exception.assert_called_once()
    assert any("test-task" in r.message and "boom" in r.message for r in caplog.records)


@pytest.mark.asyncio
async def test_restart_delay_doubles_up_to_the_cap():
    loop_function = AsyncMock(side_effect=OSError("name resolution failed"))
    delays: list[int] = []

    async def record_delay(seconds):
        delays.append(seconds)
        if len(delays) == 6:
            raise asyncio.CancelledError

    with (
        patch(f"{SUPERVISOR}.sentry_sdk"),
        patch(f"{SUPERVISOR}.asyncio.sleep", side_effect=record_delay),
        pytest.raises(asyncio.CancelledError),
    ):
        await supervise(loop_function, name="test-task")

    assert delays == [30, 60, 120, 240, 300, 300]


@pytest.mark.asyncio
async def test_restart_delay_resets_after_a_long_run():
    loop_function = AsyncMock(side_effect=OSError("db down"))
    delays: list[int] = []
    # Each run: start time, then crash time. The third run lasts 1000 s.
    clock = iter([0, 1, 1, 2, 2, 1002, 1002, 1003])

    async def record_delay(seconds):
        delays.append(seconds)
        if len(delays) == 4:
            raise asyncio.CancelledError

    with (
        patch(f"{SUPERVISOR}.sentry_sdk"),
        patch(f"{SUPERVISOR}._now", side_effect=lambda: next(clock)),
        patch(f"{SUPERVISOR}.asyncio.sleep", side_effect=record_delay),
        pytest.raises(asyncio.CancelledError),
    ):
        await supervise(loop_function, name="test-task")

    assert delays == [30, 60, 30, 60]


@pytest.mark.asyncio
async def test_cancellation_stops_the_task_silently():
    async def sleeper():
        await asyncio.sleep(10)

    with patch(f"{SUPERVISOR}.logger") as mock_logger:
        task = supervise(sleeper, name="test-task")
        await asyncio.sleep(0)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    mock_logger.error.assert_not_called()


@pytest.mark.asyncio
async def test_error_raised_while_cancelling_does_not_restart():
    """Shutdown cancels a task mid-query; the rollback raises a DB error instead."""
    calls = 0

    async def fails_on_cancel():
        nonlocal calls
        calls += 1
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            raise RuntimeError("cannot call Transaction.rollback(): connection is closed")

    with patch(f"{SUPERVISOR}.sentry_sdk") as mock_sentry:
        task = supervise(fails_on_cancel, name="test-task")
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.wait_for(task, timeout=1)

    assert calls == 1
    mock_sentry.capture_exception.assert_not_called()


@pytest.mark.asyncio
async def test_cancel_during_backoff_ends_the_task():
    """A deploy during a DB outage cancels the task while it waits to restart."""
    loop_function = AsyncMock(side_effect=OSError("db down"))

    with patch(f"{SUPERVISOR}.sentry_sdk"):
        task = supervise(loop_function, name="test-task")
        for _ in range(3):  # crash, then enter the real 30 s backoff sleep
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=1)

    assert loop_function.await_count == 1
    assert task.cancelled()
