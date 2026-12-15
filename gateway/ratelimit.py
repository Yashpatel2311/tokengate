"""Per-key rate limiting with a token bucket stored in Redis.

All gateway instances share the same Redis, so the limit holds across instances.
The check-and-decrement runs as one Lua script, so two instances can never both
spend the last token.
"""

from dataclasses import dataclass
from pathlib import Path

from redis.exceptions import RedisError

TOKEN_BUCKET_LUA = (Path(__file__).parent / "lua" / "token_bucket.lua").read_text()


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
        self._script = redis_client.register_script(TOKEN_BUCKET_LUA)

    async def take(self, bucket: str, capacity: float, refill_per_sec: float, cost: float = 1) -> Decision:
        if capacity <= 0 or refill_per_sec <= 0:
            raise ValueError("capacity and refill_per_sec must be positive")
        try:
            allowed, remaining, retry_after = await self._script(
                keys=[bucket], args=[capacity, refill_per_sec, cost]
            )
        except (RedisError, OSError) as exc:
            raise LimiterUnavailable(str(exc)) from exc
        return Decision(allowed=int(allowed) == 1, remaining=float(remaining), retry_after=float(retry_after))
