"""Token bucket tests against a REAL Redis, started in Docker by Testcontainers.

Docker Desktop must be running. The container starts once for this file and is
deleted automatically at the end.
"""

import asyncio

import pytest
import redis.asyncio as aioredis

try:
    from testcontainers.community.redis import RedisContainer  # newer testcontainers
except ImportError:
    from testcontainers.redis import RedisContainer  # older testcontainers

from gateway.ratelimit import RateLimiter

pytestmark = pytest.mark.anyio
ALMOST_NO_REFILL = 0.001  # tokens per second, so refill can't affect a quick test


@pytest.fixture(scope="module")
def redis_url():
    with RedisContainer("redis:7-alpine") as container:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"


@pytest.fixture
async def limiter(redis_url):
    client = aioredis.from_url(redis_url, decode_responses=True)
    await client.flushdb()  # every test starts with empty buckets
    yield RateLimiter(client)
    await client.aclose()


async def test_allows_up_to_capacity_then_blocks(limiter):
    results = [await limiter.take("k1", capacity=3, refill_per_sec=ALMOST_NO_REFILL) for _ in range(4)]
    assert [r.allowed for r in results] == [True, True, True, False]
    assert results[-1].retry_after > 0


async def test_tokens_refill_over_time(limiter):
    assert (await limiter.take("k2", capacity=2, refill_per_sec=10)).allowed
    assert (await limiter.take("k2", capacity=2, refill_per_sec=10)).allowed
    assert not (await limiter.take("k2", capacity=2, refill_per_sec=10)).allowed
    await asyncio.sleep(0.25)  # 10 tokens/s x 0.25 s = 2.5 tokens, capped at 2
    assert (await limiter.take("k2", capacity=2, refill_per_sec=10)).allowed


async def test_each_key_has_its_own_bucket(limiter):
    assert (await limiter.take("k3", capacity=1, refill_per_sec=ALMOST_NO_REFILL)).allowed
    assert not (await limiter.take("k3", capacity=1, refill_per_sec=ALMOST_NO_REFILL)).allowed
    assert (await limiter.take("k4", capacity=1, refill_per_sec=ALMOST_NO_REFILL)).allowed


async def test_concurrent_requests_never_exceed_capacity(limiter):
    # 50 requests at the same moment for a bucket of 10. If check-and-decrement
    # were not atomic, several could read "1 left" at once and more than 10 would pass.
    decisions = await asyncio.gather(
        *[limiter.take("k5", capacity=10, refill_per_sec=ALMOST_NO_REFILL) for _ in range(50)]
    )
    assert sum(d.allowed for d in decisions) == 10


# --- token budget: reserve, then adjust ------------------------------------------

async def test_big_reservation_uses_cost(limiter):
    first = await limiter.take("t1", capacity=1000, refill_per_sec=ALMOST_NO_REFILL, cost=600)
    second = await limiter.take("t1", capacity=1000, refill_per_sec=ALMOST_NO_REFILL, cost=600)
    assert first.allowed and round(first.remaining) == 400
    assert not second.allowed  # only 400 left, 600 needed


async def test_refund_gives_unused_tokens_back(limiter):
    await limiter.take("t2", capacity=1000, refill_per_sec=ALMOST_NO_REFILL, cost=600)  # reserve 600
    left = await limiter.adjust("t2", capacity=1000, refill_per_sec=ALMOST_NO_REFILL, delta=-450)  # used 150
    assert round(left) == 850
    assert (await limiter.take("t2", capacity=1000, refill_per_sec=ALMOST_NO_REFILL, cost=600)).allowed


async def test_refund_never_goes_above_capacity(limiter):
    left = await limiter.adjust("t3", capacity=1000, refill_per_sec=ALMOST_NO_REFILL, delta=-5000)
    assert round(left) == 1000


async def test_extra_charge_can_go_below_zero(limiter):
    await limiter.take("t4", capacity=100, refill_per_sec=ALMOST_NO_REFILL, cost=100)
    left = await limiter.adjust("t4", capacity=100, refill_per_sec=ALMOST_NO_REFILL, delta=30)  # used 30 more
    assert round(left) == -30
    assert not (await limiter.take("t4", capacity=100, refill_per_sec=ALMOST_NO_REFILL, cost=1)).allowed
