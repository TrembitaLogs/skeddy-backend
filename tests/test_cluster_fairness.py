"""Cluster Lua scripts on a real Redis: slots rotate and a penalty cannot be shed."""

import json
import uuid

import pytest
from redis.asyncio import Redis

from app.config import settings
from app.services import cluster_service
from app.services.cluster_service import cluster_gate, remove_device_from_cluster


@pytest.fixture
async def cluster():
    """Two active members, one search slot every 10 seconds."""
    redis = Redis.from_url(settings.REDIS_URL, decode_responses=True)
    cid, a, b = (uuid.uuid4().hex for _ in range(3))
    await redis.setex(
        f"cluster:{cid}", 60, json.dumps({"active_members": 2, "search_interval": 10})
    )
    await redis.sadd(f"cluster_members:{cid}", a, b)
    await redis.expire(f"cluster_members:{cid}", 60)
    for device in (a, b):
        await redis.setex(
            f"device_cluster:{device}", 60, json.dumps({"cluster_id": cid, "status": "active"})
        )
    yield redis, cid, a, b
    await redis.aclose()


def _at(monkeypatch, seconds: float) -> None:
    monkeypatch.setattr(cluster_service.time, "time", lambda: 1_000_000 + seconds)


async def test_a_device_cannot_take_two_slots_in_one_round(cluster, monkeypatch):
    redis, _, a, b = cluster
    _at(monkeypatch, 0)
    assert await cluster_gate(a, redis, True) == {"search": True, "interval_seconds": 20}
    assert (await cluster_gate(b, redis, True))["search"] is False

    _at(monkeypatch, 10)  # the next slot opens, and the winner is first again
    assert (await cluster_gate(a, redis, True))["search"] is False
    assert (await cluster_gate(b, redis, True))["search"] is True

    _at(monkeypatch, 20)
    await redis.pexpire(f"cluster_device_slot:{a}", 900)  # its round is nearly over
    assert (await cluster_gate(a, redis, True))["search"] is True


async def test_last_second_of_the_wait_is_not_a_slot(cluster, monkeypatch):
    redis, _, a, b = cluster
    _at(monkeypatch, 0)
    await cluster_gate(a, redis, True)
    _at(monkeypatch, 9.5)
    assert await cluster_gate(b, redis, True) == {"search": False, "interval_seconds": 1}


async def test_leaving_the_cluster_keeps_the_penalty(cluster):
    redis, cid, a, b = cluster
    await cluster_service.penalize_device_in_cluster(a, redis)
    await remove_device_from_cluster(a, redis)

    assert (await cluster_gate(a, redis, True))["search"] is False
    assert json.loads(await redis.get(f"cluster:{cid}"))["active_members"] == 1
    assert (await cluster_gate(b, redis, True))["search"] is True


async def test_active_device_leaves_the_cluster(cluster):
    redis, cid, a, _ = cluster
    await remove_device_from_cluster(a, redis)

    assert await cluster_gate(a, redis, True) is None
    assert json.loads(await redis.get(f"cluster:{cid}"))["active_members"] == 1


async def test_repeated_removal_counts_the_device_once(cluster):
    redis, cid, a, _ = cluster
    keys = [f"device_cluster:{a}"] + [
        f"{k}:{cid}" for k in ("cluster", "cluster_members", "cluster_last_search")
    ]
    for _ in range(2):  # two callers that both read the mapping before either removed it
        await redis.eval(cluster_service.REMOVE_DEVICE_LUA, 4, *keys, a, "60")

    assert json.loads(await redis.get(f"cluster:{cid}"))["active_members"] == 1
