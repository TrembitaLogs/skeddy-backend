"""Cache infrastructure: keys, TTL, in-memory fallback, invalidation.

Two-layer caching strategy
---------------------------
Redis is the primary cache and source of truth (TTL = 300 s / 5 min).
The in-process ``_memory_cache`` (TTL = 600 s / 10 min) is a *fallback*
that is consulted only when Redis raises ``RedisError`` — it keeps the
service functional during brief Redis outages rather than hammering the DB.

Normal read path (Redis available):
  1. Try Redis — on hit, also refresh ``_memory_cache`` and return.
  2. On Redis miss, query DB, write to both Redis and ``_memory_cache``.

Degraded path (Redis unavailable):
  1. ``RedisError`` is caught; ``_memory_cache`` is checked.
  2. On miss, fall back to DB (memory cache is populated but Redis is skipped).

Write / invalidation path:
  ``invalidate_config`` removes the key from both Redis and ``_memory_cache``
  atomically from the admin's perspective, so a write propagates to all
  in-process readers within one TTL cycle at most.

Multi-replica coherence note
-----------------------------
Because ``_memory_cache`` is in-process, each replica holds its own copy.
If an admin updates a config value while multiple replicas are running, a
replica whose Redis call succeeds will see the fresh value immediately (Redis
TTL = 5 min), while a replica in Redis-fallback mode may serve a stale value
for up to 10 minutes (``IN_MEMORY_TTL``).

This is acceptable as long as:
  * Config changes are rare administrative actions, not high-frequency writes.
  * Up to 10 minutes of staleness on a Redis-degraded replica is tolerable.
  * The deployment does not require sub-second consistency across replicas.

If any of those conditions no longer hold, remove ``_memory_cache`` entirely
(Redis alone is fast enough for config reads) or add Redis pub/sub invalidation.
"""

import logging
from typing import Any

from cachetools import TTLCache
from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Cache keys & TTL
# ---------------------------------------------------------------------------

CACHE_KEY = "app_config:min_search_app_version"
CACHE_KEY_INTERVAL = "app_config:search_interval"
CACHE_KEY_VERIFICATION_DEADLINE = "app_config:verification_deadline"
CACHE_KEY_VERIFICATION_CHECK_INTERVAL = "app_config:verification_check_interval"
CACHE_KEY_CREDIT_PRODUCTS = "app_config:credit_products"
CACHE_KEY_RIDE_CREDIT_TIERS = "app_config:ride_credit_tiers"
CACHE_KEY_REGISTRATION_BONUS = "app_config:registration_bonus"
CACHE_KEY_PUSH_TEMPLATES = "app_config:push_templates"
CACHE_KEY_EMAIL_TEMPLATES = "app_config:email_templates"
CACHE_KEY_CLUSTERING_ENABLED = "app_config:clustering_enabled"
CACHE_KEY_CLUSTERING_PENALTY = "app_config:clustering_penalty_minutes"
CACHE_KEY_CLUSTERING_THRESHOLD = "app_config:clustering_threshold_miles"
CACHE_KEY_CLUSTERING_REBUILD_INTERVAL = "app_config:clustering_rebuild_interval_minutes"
CACHE_TTL = 300  # 5 minutes (Redis)
IN_MEMORY_TTL = 600  # 10 minutes (fallback when Redis is unavailable)

# ---------------------------------------------------------------------------
# In-memory fallback cache (safety net when Redis is unavailable)
# ---------------------------------------------------------------------------

_memory_cache: TTLCache[str, Any] = TTLCache(maxsize=64, ttl=IN_MEMORY_TTL)

# Mapping: AppConfig DB key -> Redis cache key(s) to invalidate.
_DB_KEY_TO_CACHE_KEYS: dict[str, list[str]] = {
    "min_search_app_version": [CACHE_KEY],
    "requests_per_day": [CACHE_KEY_INTERVAL],
    "requests_per_hour": [CACHE_KEY_INTERVAL],
    "verification_deadline_minutes": [CACHE_KEY_VERIFICATION_DEADLINE],
    "verification_check_interval_minutes": [CACHE_KEY_VERIFICATION_CHECK_INTERVAL],
    "credit_products": [CACHE_KEY_CREDIT_PRODUCTS],
    "ride_credit_tiers": [CACHE_KEY_RIDE_CREDIT_TIERS],
    "registration_bonus_credits": [CACHE_KEY_REGISTRATION_BONUS],
    "push_notification_templates": [CACHE_KEY_PUSH_TEMPLATES],
    "clustering_enabled": [CACHE_KEY_CLUSTERING_ENABLED],
    "clustering_penalty_minutes": [CACHE_KEY_CLUSTERING_PENALTY],
    "clustering_threshold_miles": [CACHE_KEY_CLUSTERING_THRESHOLD],
    "clustering_rebuild_interval_minutes": [CACHE_KEY_CLUSTERING_REBUILD_INTERVAL],
}


async def invalidate_config(db_key: str, redis: Redis) -> None:
    """Remove a config value from both Redis and in-memory cache.

    Called from SQLAdmin ``after_model_change`` when an AppConfig entry is
    created or updated.  ``db_key`` is the ``AppConfig.key`` column value
    (e.g. ``"credit_products"``).
    """
    cache_keys = _DB_KEY_TO_CACHE_KEYS.get(db_key, [])
    for cache_key in cache_keys:
        _memory_cache.pop(cache_key, None)
        try:
            await redis.delete(cache_key)
        except RedisError:
            logger.warning("Redis unavailable when invalidating %s", cache_key)
