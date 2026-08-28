"""
Redis cache helper for the Query API service.

Frequently accessed query results are cached in Redis with a short TTL so
repeat requests are served without touching PostgreSQL, which reduces query
latency and database load.

Configuration (environment variables):
    CACHE_ENABLED  (default: "true")
    CACHE_TTL      seconds, default 30
"""
from __future__ import annotations

import os
from typing import Any, Callable, Optional

from utils.redis_stream_client import redis_stream_client

CACHE_ENABLED = os.getenv("CACHE_ENABLED", "true").lower() in {"1", "true", "yes"}
CACHE_TTL = int(os.getenv("CACHE_TTL", "30"))
CACHE_PREFIX = os.getenv("CACHE_PREFIX", "query:v1")


def cache_key(path: str, query_string: str = "") -> str:
    """Build a stable cache key from the request path + query string."""
    parts = [CACHE_PREFIX, path.strip("/").replace("/", ":")]

    if query_string:
        # Sort parameters so ordering does not change the key.
        params = sorted(query_string.split("&"))
        parts.append("?" + "&".join(params))

    return ":".join(parts)


def cached(
    path: str,
    query_string: str,
    ttl: Optional[int] = None,
):
    """
    Decorator-style helper: return the cached payload for this request, or
    ``None`` on a miss. Pair it with :func:`store`:

        payload = cached(path, query_string)
        if payload is None:
            payload = build_payload()
            store(path, query_string, payload)
    """
    if not CACHE_ENABLED:
        return None

    return redis_stream_client.cache_get(cache_key(path, query_string))


def store(
    path: str,
    query_string: str,
    payload: Any,
    ttl: Optional[int] = None,
) -> None:
    """Store ``payload`` in the cache for the given request."""
    if not CACHE_ENABLED:
        return

    redis_stream_client.cache_set(
        cache_key(path, query_string),
        payload,
        ttl_seconds=ttl or CACHE_TTL,
    )


def cache_around(builder: Callable[[], Any], path: str, query_string: str) -> Any:
    """
    Convenience wrapper: return the cached payload if present, otherwise call
    ``builder()``, cache its result and return it.

    Example:
        payload = cache_around(lambda: build_payload(), request.path, request.query_string.decode())
    """
    hit = cached(path, query_string)

    if hit is not None:
        return hit

    payload = builder()
    store(path, query_string, payload)
    return payload
