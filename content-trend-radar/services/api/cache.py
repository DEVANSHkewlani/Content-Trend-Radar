from __future__ import annotations
"""
Redis-backed response cache for FastAPI.
All API responses are cached to avoid hitting the DB on every request.
"""
import json
import os
from typing import Any

import redis as redis_sync
from shared.logger import get_logger

log = get_logger("api.cache")

class InMemoryRedis:
    def __init__(self):
        self.store = {}
        self.expirations = {}

    def ping(self):
        return True

    def get(self, key: str) -> str | None:
        import time
        if key in self.expirations and time.time() > self.expirations[key]:
            self.store.pop(key, None)
            self.expirations.pop(key, None)
        return self.store.get(key)

    def setex(self, key: str, ttl: int, value: str):
        import time
        self.store[key] = value
        self.expirations[key] = time.time() + ttl

    def delete(self, *keys: str):
        for key in keys:
            self.store.pop(key, None)
            self.expirations.pop(key, None)

    def keys(self, pattern: str) -> list[str]:
        import fnmatch
        return [k for k in self.store.keys() if fnmatch.fnmatch(k, pattern)]


_redis = None


def get_redis():
    global _redis
    if _redis is None:
        try:
            client = redis_sync.from_url(
                os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
                decode_responses=True,
                socket_connect_timeout=1,
                socket_timeout=1,
            )
            client.ping()
            _redis = client
            log.info("Successfully connected to Redis.")
        except Exception as e:
            log.warning(f"Failed to connect to Redis, falling back to InMemoryRedis: {e}")
            _redis = InMemoryRedis()
    return _redis


def cache_get(key: str) -> Any | None:
    try:
        val = get_redis().get(key)
        return json.loads(val) if val else None
    except Exception as e:
        log.error(f"Cache GET failed for {key}: {e}")
        return None


def cache_set(key: str, value: Any, ttl: int = 300):
    try:
        get_redis().setex(key, ttl, json.dumps(value, default=str))
    except Exception as e:
        log.error(f"Cache SET failed for {key}: {e}")


def cache_delete_pattern(pattern: str):
    try:
        keys = get_redis().keys(pattern)
        if keys:
            get_redis().delete(*keys)
    except Exception as e:
        log.error(f"Cache DELETE pattern {pattern} failed: {e}")
