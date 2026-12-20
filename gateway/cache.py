"""Exact cache: identical temperature-0 requests are answered from Redis.

"Exact" means the request must match to the byte (after sorting JSON keys): same key,
same model, same messages, same settings. One changed character is a different entry.
There is no guessing that two different questions "mean the same".

Only temperature 0 is cached: at higher temperatures the user wants a different answer
each time, and replaying a stored one would silently take that away.

Entries are scoped to the API key, so one customer can never receive (or detect, by
timing) another customer's cached answer.
"""

import hashlib
import json

from redis.exceptions import RedisError

CACHE_VERSION = "v1"  # bump to ignore every old entry after a format change

# Fields that do not change the answer's text, so they are left out of the cache key.
# (Asking for a stream or not still gets the same words.)
_NOT_IN_KEY = {"stream", "stream_options", "user"}


class CacheUnavailable(Exception):
    """Redis could not be reached."""


def is_cacheable(body: dict) -> bool:
    """Only temperature 0 (set explicitly) and one answer per request."""
    temperature = body.get("temperature")
    if isinstance(temperature, bool) or not isinstance(temperature, (int, float)) or temperature != 0:
        return False
    return body.get("n", 1) == 1


def make_cache_key(key_id: int, body: dict) -> str:
    """Redis key for this request: a SHA-256 fingerprint of everything that shapes the answer."""
    relevant = {k: v for k, v in body.items() if k not in _NOT_IN_KEY}
    canonical = json.dumps(relevant, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    return f"cache:{CACHE_VERSION}:{key_id}:{digest}"


class RedisCache:
    def __init__(self, redis_client, ttl_s: int):
        self.redis = redis_client
        self.ttl_s = ttl_s

    async def get(self, cache_key: str) -> dict | None:
        try:
            raw = await self.redis.get(cache_key)
        except (RedisError, OSError, TimeoutError) as e:
            raise CacheUnavailable(str(e)) from e
        if raw is None:
            return None
        try:
            entry = json.loads(raw)
        except ValueError:
            return None  # a broken entry is just a miss
        return entry if isinstance(entry, dict) and isinstance(entry.get("content"), str) else None

    async def put(self, cache_key: str, entry: dict) -> None:
        try:
            # EX = expire after ttl_s seconds, so old answers don't stay forever.
            await self.redis.set(cache_key, json.dumps(entry), ex=self.ttl_s)
        except (RedisError, OSError, TimeoutError) as e:
            raise CacheUnavailable(str(e)) from e
