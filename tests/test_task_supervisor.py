import asyncio
import contextlib
import logging
from unittest.mock import patch

import pytest

from app.utils.task_supervisor import supervise


@pytest.mark.asyncio
async def test_supervised_task_logs_unexpected_exit(caplog):
    async def crashing_task():
        raise RuntimeError("boom")

    with caplog.at_level(logging.ERROR):
        task = supervise(crashing_task(), name="test-task")
        with contextlib.suppress(RuntimeError):
            await task

    assert any("test-task" in r.message and "boom" in r.message for r in caplog.records)


@pytest.mark.asyncio
async def test_supervised_task_silent_on_cancellation():
    async def sleeper():
        await asyncio.sleep(10)

    with patch("app.utils.task_supervisor.logger") as mock_logger:
        task = supervise(sleeper(), name="test-task")
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

        mock_logger.error.assert_not_called()


@pytest.mark.asyncio
async def test_supervised_task_reports_to_sentry():
    async def crashing():
        raise ValueError("test crash")

    with patch("app.utils.task_supervisor.sentry_sdk") as mock_sentry:
        task = supervise(crashing(), name="test")
        with contextlib.suppress(ValueError):
            await task

        mock_sentry.capture_exception.assert_called_once()
