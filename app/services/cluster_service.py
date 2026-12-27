"""Cluster service — device clustering via H3 hexagonal grid and Union-Find.

Handles cluster building, device removal/penalization, and search coordination
via an atomic Redis Lua script (cluster gate).
"""

import json
import logging
import math
import time
from collections import defaultdict
from typing import Any

import h3
from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Redis key templates & TTL
# ---------------------------------------------------------------------------

DEVICE_CLUSTER_KEY = "device_cluster:{device_id}"
CLUSTER_KEY = "cluster:{cluster_id}"
CLUSTER_MEMBERS_KEY = "cluster_members:{cluster_id}"
CLUSTER_LAST_SEARCH_KEY = "cluster_last_search:{cluster_id}"
# Time when the device last took a search slot. Not in _CLUSTER_KEY_PATTERNS: it
# expires by itself and must survive a cluster rebuild.
DEVICE_SLOT_KEY = "cluster_device_slot:{device_id}"
CLUSTER_TTL = 420  # 7 minutes

# ---------------------------------------------------------------------------
# Lua script for atomic search coordination
# ---------------------------------------------------------------------------

CLUSTER_GATE_LUA = """
-- KEYS[1] = cluster_last_search:{cluster_id}
-- KEYS[2] = cluster_device_slot:{device_id}
-- ARGV = now, search interval, key TTL, seconds of one round of the cluster
-- Returns 0 when the device takes the slot, else the seconds to wait.
local key = KEYS[1]
local now = tonumber(ARGV[1])
local interval = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])
local round = tonumber(ARGV[4])

-- One turn per round, or a device that pings when each slot opens takes them all.
-- The round is that of the cluster as it is now: it shortens when members leave.
local own = redis.call('GET', KEYS[2])
if own then
    local wait = tonumber(own) + round - now
    if wait > 0 then
        return math.ceil(wait)
    end
end

local last = redis.call('GET', key)
if last == false or (now - tonumber(last)) >= interval then
    redis.call('SET', key, ARGV[1])
    redis.call('EXPIRE', key, ttl)
    redis.call('SET', KEYS[2], ARGV[1], 'EX', math.max(ttl, math.ceil(round)))
    return 0
else
    return math.max(1, math.ceil(interval - (now - tonumber(last))))
end
"""

# ---------------------------------------------------------------------------
# Lua script for atomic device removal from cluster
# ---------------------------------------------------------------------------

REMOVE_DEVICE_LUA = """
-- KEYS[1] = device_cluster:{device_id}
-- KEYS[2] = cluster:{cluster_id}
-- KEYS[3] = cluster_members:{cluster_id}
-- KEYS[4] = cluster_last_search:{cluster_id}
-- ARGV[1] = device_id
-- ARGV[2] = default CLUSTER_TTL

local was_member = redis.call('SREM', KEYS[3], ARGV[1])

-- The mapping stays until it expires, or stopping and starting the search would
-- end a penalty or skip the queue. A device that starts again rejoins the cluster.
-- A penalized device is not among the active members, so their number stays.
local dc_raw = redis.call('GET', KEYS[1])
if not dc_raw then
    return 0
end
local was_active = 0
local dc_data = cjson.decode(dc_raw)
if dc_data['status'] ~= 'penalized' then
    was_active = was_member
    dc_data['status'] = 'left'
    redis.call('SET', KEYS[1], cjson.encode(dc_data), 'KEEPTTL')
end

local cluster_raw = redis.call('GET', KEYS[2])
if not cluster_raw then
    return 0
end

local cluster = cjson.decode(cluster_raw)
local active = (cluster['active_members'] or 1) - was_active
if active < 0 then active = 0 end

if active <= 0 then
    redis.call('DEL', KEYS[2], KEYS[3], KEYS[4])
    return 2
else
    cluster['active_members'] = active
    local ttl = redis.call('TTL', KEYS[2])
    if ttl > 0 then
        redis.call('SETEX', KEYS[2], ttl, cjson.encode(cluster))
    else
        redis.call('SETEX', KEYS[2], tonumber(ARGV[2]), cjson.encode(cluster))
    end
    return 1
end
"""

# ---------------------------------------------------------------------------
# Lua script for a removed device that searches again
# ---------------------------------------------------------------------------

REJOIN_DEVICE_LUA = """
-- KEYS[1] = device_cluster:{device_id}
-- KEYS[2] = cluster:{cluster_id}
-- KEYS[3] = cluster_members:{cluster_id}
-- ARGV[1] = device_id

local dc_raw = redis.call('GET', KEYS[1])
local cluster_raw = redis.call('GET', KEYS[2])
if not dc_raw or not cluster_raw then
    return 0
end
local dc_data = cjson.decode(dc_raw)
if dc_data['status'] ~= 'left' then
    return 0 -- a concurrent ping has rejoined and counted it
end

dc_data['status'] = 'active'
redis.call('SET', KEYS[1], cjson.encode(dc_data), 'KEEPTTL')
redis.call('SADD', KEYS[3], ARGV[1])
local cluster = cjson.decode(cluster_raw)
cluster['active_members'] = (cluster['active_members'] or 0) + 1
redis.call('SET', KEYS[2], cjson.encode(cluster), 'KEEPTTL')
return 1
"""

# ---------------------------------------------------------------------------
# Lua script for atomic device penalization in cluster
# ---------------------------------------------------------------------------

PENALIZE_DEVICE_LUA = """
-- KEYS[1] = device_cluster:{device_id}
-- KEYS[2] = cluster:{cluster_id}
-- KEYS[3] = cluster_members:{cluster_id}
-- ARGV[1] = device_id
-- ARGV[2] = default CLUSTER_TTL
-- ARGV[3] = device_cluster key prefix ("device_cluster:")

local dc_raw = redis.call('GET', KEYS[1])
if not dc_raw then
    return 0
end

local dc_data = cjson.decode(dc_raw)
local was_active = (dc_data['status'] or 'active') == 'active'
dc_data['status'] = 'penalized'

local dc_ttl = redis.call('TTL', KEYS[1])
if dc_ttl > 0 then
    redis.call('SETEX', KEYS[1], dc_ttl, cjson.encode(dc_data))
else
    redis.call('SETEX', KEYS[1], tonumber(ARGV[2]), cjson.encode(dc_data))
end

local cluster_raw = redis.call('GET', KEYS[2])
if not cluster_raw or not was_active then
    return 1
end

local cluster = cjson.decode(cluster_raw)
local active = (cluster['active_members'] or 1) - 1
if active < 0 then active = 0 end

if active <= 0 then
    local member_ids = redis.call('SMEMBERS', KEYS[3])
    local total = #member_ids

    for _, mid in ipairs(member_ids) do
        local mid_key = ARGV[3] .. mid
        local mid_raw = redis.call('GET', mid_key)
        if mid_raw then
            local mid_data = cjson.decode(mid_raw)
            mid_data['status'] = 'active'
            local mid_ttl = redis.call('TTL', mid_key)
            if mid_ttl > 0 then
                redis.call('SETEX', mid_key, mid_ttl, cjson.encode(mid_data))
            else
                redis.call('SETEX', mid_key, tonumber(ARGV[2]), cjson.encode(mid_data))
            end
        end
    end

    cluster['active_members'] = total
else
    cluster['active_members'] = active
end

local cluster_ttl = redis.call('TTL', KEYS[2])
if cluster_ttl > 0 then
    redis.call('SETEX', KEYS[2], cluster_ttl, cjson.encode(cluster))
else
    redis.call('SETEX', KEYS[2], tonumber(ARGV[2]), cjson.encode(cluster))
end

return active <= 0 and 2 or 1
"""

# ---------------------------------------------------------------------------
# Haversine distance (miles)
# ---------------------------------------------------------------------------

_EARTH_RADIUS_MILES = 3958.8


def haversine_miles(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Return the great-circle distance in miles between two lat/lon points."""
    lat1_r, lon1_r = math.radians(lat1), math.radians(lon1)
    lat2_r, lon2_r = math.radians(lat2), math.radians(lon2)
    dlat = lat2_r - lat1_r
    dlon = lon2_r - lon1_r
    a = math.sin(dlat / 2) ** 2 + math.cos(lat1_r) * math.cos(lat2_r) * math.sin(dlon / 2) ** 2
    return _EARTH_RADIUS_MILES * 2 * math.asin(math.sqrt(a))


def _min_distance_between(
    devices_a: list[dict[str, Any]], devices_b: list[dict[str, Any]]
) -> float:
    """Return the minimum pairwise haversine distance (miles) between two device groups."""
    min_dist = float("inf")
    for da in devices_a:
        for db in devices_b:
            dist = haversine_miles(da["lat"], da["lon"], db["lat"], db["lon"])
            if dist < min_dist:
                min_dist = dist
    return min_dist


def _within_diameter(
    devices_a: list[dict[str, Any]], devices_b: list[dict[str, Any]], diameter: int
) -> bool:
    """Whether every device of one group is within *diameter* miles of every one of the other."""
    return all(
        haversine_miles(da["lat"], da["lon"], db["lat"], db["lon"]) <= diameter
        for da in devices_a
        for db in devices_b
    )


# ---------------------------------------------------------------------------
# Union-Find
# ---------------------------------------------------------------------------


class UnionFind:
    """Standard Union-Find with path compression and union by rank."""

    def __init__(self, elements: Any) -> None:
        self.parent: dict[str, str] = {e: e for e in elements}
        self.rank: dict[str, int] = {e: 0 for e in elements}

    def find(self, x: str) -> str:
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]  # path compression
            x = self.parent[x]
        return x

    def union(self, x: str, y: str) -> None:
        rx, ry = self.find(x), self.find(y)
        if rx == ry:
            return
        if self.rank[rx] < self.rank[ry]:
            rx, ry = ry, rx
        self.parent[ry] = rx
        if self.rank[rx] == self.rank[ry]:
            self.rank[rx] += 1


# ---------------------------------------------------------------------------
# build_clusters
# ---------------------------------------------------------------------------


async def build_clusters(
    devices: list[dict[str, Any]],
    threshold_miles: int,
    redis: Redis,
    max_diameter_miles: int,
) -> dict[str, list[dict[str, Any]]]:
    """Build clusters from eligible devices using H3 cells and Union-Find.

    Each device dict must have keys: ``device_id``, ``lat``, ``lon``.
    Two groups join only while all their devices stay within ``max_diameter_miles``
    of each other. Without that limit a chain of cells, or one device with a false
    location between two areas, merges distant drivers into one cluster. Devices of
    one H3 cell (up to about 13 miles across) always stay together.
    Solo devices (cluster size 1) are excluded from the result and not written
    to Redis.

    Returns ``{cluster_id: [device, ...]}`` for clusters with 2+ members.
    """
    if not devices:
        return {}

    # Step 3a: distribute devices into H3 cells (resolution 5)
    cells: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for device in devices:
        cell = h3.latlng_to_cell(device["lat"], device["lon"], res=5)
        cells[cell].append(device)

    # Step 3b: Union-Find for neighbouring occupied cells within threshold
    uf = UnionFind(cells.keys())
    pairs = sorted(  # closest first, and the same result for any order of devices
        (_min_distance_between(cells[cell], cells[neighbor]), cell, neighbor)
        for cell in cells
        for neighbor in h3.grid_ring(cell, 1)
        if cell < neighbor and neighbor in cells
    )
    clusters = dict(cells)
    for distance, cell, neighbor in pairs:
        if distance > threshold_miles:
            break
        root_a, root_b = uf.find(cell), uf.find(neighbor)
        if root_a == root_b or not _within_diameter(
            clusters[root_a], clusters[root_b], max_diameter_miles
        ):
            continue
        uf.union(root_a, root_b)
        merged = clusters.pop(root_a) + clusters.pop(root_b)
        clusters[uf.find(root_a)] = merged

    # Filter out solo devices
    return {cid: members for cid, members in clusters.items() if len(members) >= 2}


# ---------------------------------------------------------------------------
# Write clusters to Redis (Step 6 from PRD)
# ---------------------------------------------------------------------------


async def write_clusters_to_redis(
    clusters: dict[str, list[dict[str, Any]]],
    device_statuses: dict[str, str],
    cluster_params: dict[str, dict[str, Any]],
    redis: Redis,
) -> None:
    """Write cluster data to Redis with TTL.

    Args:
        clusters: cluster_id -> list of device dicts
        device_statuses: device_id -> "active" | "penalized"
        cluster_params: cluster_id -> {"active_members": N, "search_interval": M}
    """
    pipe = redis.pipeline()
    for cluster_id, members in clusters.items():
        params = cluster_params.get(cluster_id, {})
        # cluster:{cluster_id}
        cluster_key = CLUSTER_KEY.format(cluster_id=cluster_id)
        pipe.setex(cluster_key, CLUSTER_TTL, json.dumps(params))

        # cluster_members:{cluster_id}
        members_key = CLUSTER_MEMBERS_KEY.format(cluster_id=cluster_id)
        pipe.delete(members_key)
        pipe.sadd(members_key, *[d["device_id"] for d in members])
        pipe.expire(members_key, CLUSTER_TTL)

        # device_cluster:{device_id} for each member
        for device in members:
            did = device["device_id"]
            status = device_statuses.get(did, "active")
            dc_key = DEVICE_CLUSTER_KEY.format(device_id=did)
            pipe.setex(
                dc_key,
                CLUSTER_TTL,
                json.dumps({"cluster_id": cluster_id, "status": status}),
            )

    await pipe.execute()


# ---------------------------------------------------------------------------
# remove_device_from_cluster
# ---------------------------------------------------------------------------


async def remove_device_from_cluster(device_id: str, redis: Redis) -> None:
    """Remove a device from its cluster in Redis (atomic via Lua).

    If the device is solo (no cluster key), this is a no-op.
    If the device was the last member, cleans up all cluster keys.
    """
    dc_key = DEVICE_CLUSTER_KEY.format(device_id=device_id)
    try:
        raw = await redis.get(dc_key)
    except RedisError:
        logger.warning("Redis unavailable when reading %s", dc_key)
        return

    if raw is None:
        return  # solo device

    try:
        data = json.loads(raw)
        cluster_id = data["cluster_id"]
    except (json.JSONDecodeError, KeyError):
        logger.warning("Invalid device_cluster data for %s: %r", device_id, raw)
        return

    cluster_key = CLUSTER_KEY.format(cluster_id=cluster_id)
    members_key = CLUSTER_MEMBERS_KEY.format(cluster_id=cluster_id)
    last_search_key = CLUSTER_LAST_SEARCH_KEY.format(cluster_id=cluster_id)

    try:
        await redis.eval(  # type: ignore[misc]
            REMOVE_DEVICE_LUA,
            4,
            dc_key,
            cluster_key,
            members_key,
            last_search_key,
            device_id,
            str(CLUSTER_TTL),
        )
    except RedisError:
        logger.warning("Redis error during remove_device_from_cluster for %s", device_id)


# ---------------------------------------------------------------------------
# penalize_device_in_cluster
# ---------------------------------------------------------------------------


async def penalize_device_in_cluster(device_id: str, redis: Redis) -> None:
    """Mark a device as penalized within its cluster (atomic via Lua).

    If all members become penalized, reset all penalties (everyone becomes active).
    """
    dc_key = DEVICE_CLUSTER_KEY.format(device_id=device_id)
    try:
        raw = await redis.get(dc_key)
    except RedisError:
        logger.warning("Redis unavailable when reading %s", dc_key)
        return

    if raw is None:
        return  # solo device

    try:
        data = json.loads(raw)
        cluster_id = data["cluster_id"]
    except (json.JSONDecodeError, KeyError):
        logger.warning("Invalid device_cluster data for %s: %r", device_id, raw)
        return

    cluster_key = CLUSTER_KEY.format(cluster_id=cluster_id)
    members_key = CLUSTER_MEMBERS_KEY.format(cluster_id=cluster_id)

    try:
        await redis.eval(  # type: ignore[misc]
            PENALIZE_DEVICE_LUA,
            3,
            dc_key,
            cluster_key,
            members_key,
            device_id,
            str(CLUSTER_TTL),
            "device_cluster:",
        )
    except RedisError:
        logger.warning("Redis error during penalize_device_in_cluster for %s", device_id)


# ---------------------------------------------------------------------------
# cluster_gate
# ---------------------------------------------------------------------------


async def cluster_gate(
    device_id: str,
    redis: Redis,
    clustering_enabled: bool,
) -> dict[str, Any] | None:
    """Determine whether this device should search or wait.

    Returns:
        None — skip clustering, device operates as solo (existing logic applies).
        {"search": True,  "interval_seconds": N} — device should search now.
        {"search": False, "interval_seconds": N} — device should wait N seconds.
    """
    if not clustering_enabled:
        return None

    dc_key = DEVICE_CLUSTER_KEY.format(device_id=device_id)
    try:
        raw = await redis.get(dc_key)
    except RedisError:
        logger.warning("Redis error in cluster_gate for %s, treating as solo", device_id)
        return None

    if raw is None:
        return None  # solo device

    try:
        data = json.loads(raw)
        cluster_id = data["cluster_id"]
        status = data.get("status", "active")
    except (json.JSONDecodeError, KeyError):
        logger.warning("Invalid device_cluster data in cluster_gate for %s", device_id)
        return None

    cluster_key = CLUSTER_KEY.format(cluster_id=cluster_id)
    last_search_key = CLUSTER_LAST_SEARCH_KEY.format(cluster_id=cluster_id)

    try:
        if status == "left":
            await redis.eval(  # type: ignore[misc]
                REJOIN_DEVICE_LUA,
                3,
                dc_key,
                cluster_key,
                CLUSTER_MEMBERS_KEY.format(cluster_id=cluster_id),
                device_id,
            )

        cluster_raw = await redis.get(cluster_key)
        if cluster_raw is None:
            return None  # cluster expired

        # Penalized device — no search, short retry interval
        if status == "penalized":
            return {"search": False, "interval_seconds": 60}

        # Active device — use Lua script for atomic coordination
        cluster_data = json.loads(cluster_raw)
        active_members = cluster_data.get("active_members", 1)
        search_interval = cluster_data.get("search_interval", 15)

        now = time.time()
        result = await redis.eval(  # type: ignore[misc]
            CLUSTER_GATE_LUA,
            2,
            last_search_key,
            DEVICE_SLOT_KEY.format(device_id=device_id),
            str(now),
            str(search_interval),
            str(CLUSTER_TTL),
            str(search_interval * active_members),
        )

        if result == 0:
            # This device wins the search slot
            return {
                "search": True,
                "interval_seconds": search_interval * active_members,
            }
        else:
            # Wait — result is remaining seconds
            return {"search": False, "interval_seconds": int(result)}

    except RedisError:
        logger.warning("Redis error in cluster_gate Lua for %s, treating as solo", device_id)
        return None
