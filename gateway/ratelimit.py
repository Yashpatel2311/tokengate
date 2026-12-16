"""Token buckets stored in Redis, used for both limits:

- requests per minute  (cost = 1 per request)
- tokens per minute    (cost = tokens reserved, then adjusted to the real usage)

All gateway instances share the same Redis, so the limits hold across instances.
Each change runs as one Lua script, so two instances can never both spend the
last token.
"""

from dataclasses import dataclass
from pathlib import Path

from redis.exceptions import RedisError

_LUA_DIR = Path(__file__).parent / "lua"
TOKEN_BUCKET_LUA = (_LUA_DIR / "token_bucket.lua").read_text()
TOKEN_ADJUST_LUA = (_LUA_DIR / "token_adjust.lua").read_text()


class LimiterUnavailable(Exception):
    """Redis could not be reached."""


@dataclass(frozen=True)
class Decision:
    allowed: bool
    remaining: float
    retry_after: float  # seconds; 0 when allowed


class RateLimiter:
    def __init__(self, redis_client):
        # register_script sends EVALSHA and re-uploads the script if Redis forgot it.
        self._take = redis_client.register_script(TOKEN_BUCKET_LUA)
        self._adjust = redis_client.register_script(TOKEN_ADJUST_LUA)

    async def take(self, bucket: str, capacity: float, refill_per_sec: float, cost: float = 1) -> Decision:
        _check(capacity, refill_per_sec)
        try:
            allowed, remaining, retry_after = await self._take(
                keys=[bucket], args=[capacity, refill_per_sec, cost]
            )
        except (RedisError, OSError) as exc:
            raise LimiterUnavailable(str(exc)) from exc
        return Decision(allowed=int(allowed) == 1, remaining=float(remaining), retry_after=float(retry_after))

    async def adjust(self, bucket: str, capacity: float, refill_per_sec: float, delta: float) -> float:
        """Refund (delta < 0) or charge extra (delta > 0). Returns tokens left."""
        _check(capacity, refill_per_sec)
        try:
            remaining = await self._adjust(keys=[bucket], args=[capacity, refill_per_sec, delta])
        except (RedisError, OSError) as exc:
            raise LimiterUnavailable(str(exc)) from exc
        return float(remaining)


def _check(capacity: float, refill_per_sec: float) -> None:
    if capacity <= 0 or refill_per_sec <= 0:
        raise ValueError("capacity and refill_per_sec must be positive")
