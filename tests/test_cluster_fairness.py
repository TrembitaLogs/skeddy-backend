"""Clusters: slots rotate, a penalty cannot be shed, and a chain cannot merge areas."""

import json
import uuid
from unittest.mock import AsyncMock

import pytest
from redis.asyncio import Redis

from app.config import settings
from app.services import cluster_service
from app.services.cluster_service import (
    build_clusters,
    cluster_gate,
    haversine_miles,
    remove_device_from_cluster,
)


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
    assert (await cluster_gate(a, redis, True))["search"] is True


async def test_early_ping_does_not_take_the_slot_of_a_waiting_device(cluster, monkeypatch):
    redis, _, a, b = cluster
    _at(monkeypatch, 0)
    await cluster_gate(a, redis, True)
    _at(monkeypatch, 19.1)
    assert await cluster_gate(a, redis, True) == {"search": False, "interval_seconds": 1}
    _at(monkeypatch, 19.5)
    assert (await cluster_gate(b, redis, True))["search"] is True


async def test_wait_shortens_when_the_others_leave(cluster, monkeypatch):
    redis, cid, a, b = cluster
    await redis.setex(
        f"cluster:{cid}", 60, json.dumps({"active_members": 2, "search_interval": 60})
    )
    _at(monkeypatch, 0)
    assert await cluster_gate(a, redis, True) == {"search": True, "interval_seconds": 120}
    await remove_device_from_cluster(b, redis)

    _at(monkeypatch, 59)
    assert await cluster_gate(a, redis, True) == {"search": False, "interval_seconds": 1}
    _at(monkeypatch, 60)
    assert await cluster_gate(a, redis, True) == {"search": True, "interval_seconds": 60}


async def test_stop_and_start_does_not_skip_the_queue(cluster, monkeypatch):
    redis, cid, a, b = cluster
    _at(monkeypatch, 0)
    await cluster_gate(a, redis, True)
    for device in (a, b):  # with and without a slot taken before
        await remove_device_from_cluster(device, redis)
        assert json.loads(await redis.get(f"cluster:{cid}"))["active_members"] == 1

        assert (await cluster_gate(device, redis, True))["search"] is False
        assert json.loads(await redis.get(f"cluster:{cid}"))["active_members"] == 2
        assert await redis.sismember(f"cluster_members:{cid}", device)
        assert 0 < await redis.ttl(f"device_cluster:{device}") <= 60

    _at(monkeypatch, 10)
    assert (await cluster_gate(a, redis, True))["search"] is False
    assert (await cluster_gate(b, redis, True))["search"] is True


async def test_device_is_solo_when_its_cluster_is_gone(cluster):
    redis, _, a, b = cluster
    await cluster_service.penalize_device_in_cluster(b, redis)
    for device in (b, a):  # the last active member ends the cluster
        await remove_device_from_cluster(device, redis)

    assert await cluster_gate(a, redis, True) is None
    assert await cluster_gate(b, redis, True) is None


async def test_ride_of_a_device_that_left_is_not_counted_twice(cluster):
    redis, cid, a, _ = cluster
    await remove_device_from_cluster(a, redis)
    await cluster_service.penalize_device_in_cluster(a, redis)

    assert json.loads(await redis.get(f"cluster:{cid}"))["active_members"] == 1
    assert (await cluster_gate(a, redis, True))["search"] is False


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

    assert not await redis.sismember(f"cluster_members:{cid}", a)
    assert json.loads(await redis.get(f"cluster:{cid}"))["active_members"] == 1


async def test_repeated_removal_counts_the_device_once(cluster):
    redis, cid, a, _ = cluster
    keys = [f"device_cluster:{a}"] + [
        f"{k}:{cid}" for k in ("cluster", "cluster_members", "cluster_last_search")
    ]
    for _ in range(2):
        await redis.eval(cluster_service.REMOVE_DEVICE_LUA, 4, *keys, a, "60")

    assert json.loads(await redis.get(f"cluster:{cid}"))["active_members"] == 1


def _chain(count: int, step_miles: float = 8.0) -> list[dict]:
    """Devices on one line, each close enough to the next to share a cluster."""
    return [
        {"device_id": f"d{i}", "lat": 40.0, "lon": -75.0 + i * step_miles / 53.0}
        for i in range(count)
    ]


def _width(devices: list[dict]) -> float:
    return max(
        haversine_miles(a["lat"], a["lon"], b["lat"], b["lon"]) for a in devices for b in devices
    )


async def test_a_chain_of_devices_does_not_grow_past_the_diameter():
    devices = _chain(15)

    unlimited = await build_clusters(devices, 16, AsyncMock(), 1000)
    limited = await build_clusters(devices, 16, AsyncMock(), 32)

    assert len(unlimited) == 1
    assert _width(next(iter(unlimited.values()))) > 100
    assert len(limited) > 1
    assert all(_width(members) <= 32 for members in limited.values())


async def test_cluster_result_does_not_depend_on_the_device_order():
    devices = _chain(15)

    def groups(clusters):
        return {frozenset(d["device_id"] for d in members) for members in clusters.values()}

    forward = await build_clusters(devices, 16, AsyncMock(), 32)
    backward = await build_clusters(devices[::-1], 16, AsyncMock(), 32)

    assert groups(forward) == groups(backward)
