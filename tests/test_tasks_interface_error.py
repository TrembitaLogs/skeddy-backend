"""Every background task loop must survive a closed DB connection.

asyncpg reports a connection dropped mid-transaction as InterfaceError, not
OperationalError. On 2026-11-17 that error killed cluster-manager while
PostgreSQL was down. supervise() now restarts a crashed task, but only after a delay.
"""

import asyncio
import importlib
from contextlib import ExitStack, asynccontextmanager
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy.exc import InterfaceError

TASKS = [
    ("app.tasks.health_check", "check_device_health"),
    ("app.tasks.token_cleanup", "cleanup_expired_tokens"),
    ("app.tasks.data_cleanup", "cleanup_old_data"),
    ("app.tasks.low_balance_reminder", "run_low_balance_reminder"),
    ("app.tasks.ride_verification", "run_verification_fallback"),
    ("app.tasks.purchase_recovery", "run_purchase_recovery"),
    ("app.tasks.balance_reconciliation", "run_balance_reconciliation"),
    ("app.tasks.cluster_manager", "run_cluster_manager"),
]


@pytest.mark.parametrize(("module_name", "func_name"), TASKS)
@pytest.mark.asyncio
async def test_task_loop_survives_interface_error(module_name, func_name):
    module = importlib.import_module(module_name)
    sessions_opened = 0
    sleeps = 0

    @asynccontextmanager
    async def closed_connection_session():
        nonlocal sessions_opened
        sessions_opened += 1
        raise InterfaceError("SELECT 1", {}, Exception("connection is closed"))
        yield  # pragma: no cover

    async def stop_after_a_few_cycles(_seconds):
        nonlocal sleeps
        sleeps += 1
        if sleeps >= 4:
            raise asyncio.CancelledError

    with (
        patch(f"{module_name}.AsyncSessionLocal", side_effect=closed_connection_session),
        patch(f"{module_name}.asyncio.sleep", side_effect=stop_after_a_few_cycles),
        # No checkpoint or lock state: every task goes straight to its DB work.
        patch("app.redis.redis_client", AsyncMock(**{"get.return_value": None})),
        pytest.raises(asyncio.CancelledError),
    ):
        await getattr(module, func_name)()

    # The error was raised more than once: the loop came back after it.
    assert sessions_opened >= 2


# (task module, loop function, per-item work function, {discovery function: return value})
PER_ITEM_TASKS = [
    (
        "app.tasks.low_balance_reminder",
        "run_low_balance_reminder",
        "process_user",
        {"get_max_ride_credits": 5, "get_low_balance_users": [("user-a", 1), ("user-b", 1)]},
    ),
    (
        "app.tasks.ride_verification",
        "run_verification_fallback",
        "process_user_verifications",
        {"get_users_with_expired_rides": ["user-a", "user-b"]},
    ),
    (
        "app.tasks.purchase_recovery",
        "run_purchase_recovery",
        "recover_order",
        {"get_recoverable_order_ids": ["order-a", "order-b"], "get_stuck_order_ids": []},
    ),
    (
        "app.tasks.balance_reconciliation",
        "run_balance_reconciliation",
        "reconcile_user_balance",
        {
            "needs_full_run": False,
            "get_all_user_ids": ["user-a", "user-b"],
            "reconcile_ride_credits": None,
        },
    ),
]


@pytest.mark.parametrize(("module_name", "func_name", "work_name", "discovery"), PER_ITEM_TASKS)
@pytest.mark.asyncio
async def test_per_item_interface_error_skips_only_that_item(
    module_name, func_name, work_name, discovery
):
    """A closed connection while handling one item must not drop the rest of the cycle."""
    module = importlib.import_module(module_name)
    work = AsyncMock(
        side_effect=[InterfaceError("SELECT 1", {}, Exception("connection is closed")), True]
    )
    sleeps = 0

    @asynccontextmanager
    async def session():
        yield AsyncMock()

    async def stop_after_first_cycle(_seconds):
        nonlocal sleeps
        sleeps += 1
        if sleeps >= 2:  # initial delay, then the sleep after one full cycle
            raise asyncio.CancelledError

    with ExitStack() as stack:
        for name, value in discovery.items():
            stack.enter_context(patch(f"{module_name}.{name}", AsyncMock(return_value=value)))
        stack.enter_context(patch(f"{module_name}.{work_name}", work))
        stack.enter_context(patch(f"{module_name}.AsyncSessionLocal", side_effect=session))
        stack.enter_context(
            patch(f"{module_name}.asyncio.sleep", side_effect=stop_after_first_cycle)
        )
        stack.enter_context(patch("app.redis.redis_client", AsyncMock()))
        with pytest.raises(asyncio.CancelledError):
            await getattr(module, func_name)()

    assert work.await_count == 2, "the item after the failed one was not processed"
