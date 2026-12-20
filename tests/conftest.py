import httpx
import pytest

from gateway import main as gateway_main
from gateway import pricing
from gateway.main import app as gateway_app
from gateway.providers import Provider
from gateway.retry import RetryBudget
from helpers import GOOD_KEY, FakeCache, FakeDB, FakeKeyStore, FakeLedger, FakeLimiter, FakeRedis
from mock_upstream import server as mock_server


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def client(monkeypatch):
    """The gateway in memory, talking to the mock upstream in memory."""
    monkeypatch.setattr(mock_server, "CHUNK_DELAY", 0)  # no waiting between chunks in tests
    monkeypatch.setattr(gateway_main, "BACKOFF_BASE", 0)  # retry at once in tests
    monkeypatch.setattr(gateway_main, "BACKOFF_CAP", 0.5)  # mock-429 says retry-after 1 s: too long, give up
    # Test routes: two named providers (p1, p2) that both point at the in-memory mock.
    monkeypatch.setattr(gateway_main, "ROUTES", {
        "chain-test": [("p1", "mock-500"), ("p2", "mock")],
        "chain-bad-request": [("p1", "mock-400"), ("p2", "mock")],
        "single-test": [("p1", "mock-500")],
    })
    # Test prices: p1 and "default" are free, p2 is free unless a test makes it paid.
    monkeypatch.setattr(pricing, "PRICES", {"default": pricing.FREE, "cache": pricing.FREE, "p1": pricing.FREE, "p2": pricing.FREE})
    monkeypatch.setattr(pricing, "SPEND_CAPS", {})
    mock_server.CALLS.clear()
    mock_server.ATTEMPTS.clear()
    mock_server.OUTAGE["on"] = False

    upstream = httpx.AsyncClient(transport=httpx.ASGITransport(app=mock_server.app), base_url="http://mock/v1")
    # What lifespan normally sets up:
    gateway_app.state.http = upstream
    gateway_app.state.keys = FakeKeyStore()
    gateway_app.state.limiter = FakeLimiter()
    gateway_app.state.retry_budget = RetryBudget()
    gateway_app.state.providers = {"p1": Provider("p1", upstream, "k1"), "p2": Provider("p2", upstream, "k2")}
    gateway_app.state.breakers = {}
    gateway_app.state.redis = FakeRedis()
    gateway_app.state.db = FakeDB()
    gateway_app.state.ledger = FakeLedger()
    gateway_app.state.cache = FakeCache()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=gateway_app),
        base_url="http://gateway",
        headers={"Authorization": f"Bearer {GOOD_KEY}"},
    ) as c:
        yield c
    await upstream.aclose()
