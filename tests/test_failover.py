"""Failover between providers, circuit breakers in the request path, and /health/ready.

The fixture's test routes (see conftest.py):
  chain-test         p1 answers with mock-500 (always fails), p2 answers with mock
  chain-bad-request  p1 answers with mock-400, p2 answers with mock
  single-test        only p1, mock-500
"""

import pytest

from gateway import main as gateway_main
from gateway.breaker import OPEN, CircuitBreaker
from gateway.main import app as gateway_app
from helpers import MSG, URL, FakeRedis, sse_events
from mock_upstream import server as mock_server

pytestmark = pytest.mark.anyio


async def test_fails_over_to_the_next_provider(client):
    r = await client.post(URL, json={"model": "chain-test", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 200
    assert r.headers["x-tokengate-provider"] == "p2"
    assert mock_server.CALLS == ["mock-500", "mock"]  # p1 once, then p2, with no wait


async def test_stream_fails_over_too(client):
    r = await client.post(URL, json={"model": "chain-test", "messages": MSG, "stream": True, "max_tokens": 4})
    assert r.status_code == 200
    assert r.headers["x-tokengate-provider"] == "p2"
    assert sse_events(r.text)[-1] == "data: [DONE]"


async def test_breaker_opens_and_the_broken_provider_is_skipped(client):
    for _ in range(gateway_main.BREAKER_FAILURES):  # 5 requests: p1 fails each time, p2 answers
        r = await client.post(URL, json={"model": "chain-test", "messages": MSG, "max_tokens": 3})
        assert r.status_code == 200
    assert gateway_app.state.breakers["p1"].state == OPEN

    mock_server.CALLS.clear()
    r = await client.post(URL, json={"model": "chain-test", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 200
    assert mock_server.CALLS == ["mock"]  # p1 was not even called


async def test_half_open_test_request_closes_the_breaker_when_provider_recovers(client, monkeypatch):
    now = [1000.0]
    gateway_app.state.breakers["p1"] = CircuitBreaker("p1", failure_threshold=5, open_seconds=30,
                                                      clock=lambda: now[0])
    for _ in range(5):
        await client.post(URL, json={"model": "chain-test", "messages": MSG, "max_tokens": 3})
    assert gateway_app.state.breakers["p1"].state == OPEN

    # p1 "recovers": it now answers with the normal mock model.
    monkeypatch.setattr(gateway_main, "ROUTES", {"chain-test": [("p1", "mock"), ("p2", "mock")]})
    now[0] += 31  # cooldown over
    r = await client.post(URL, json={"model": "chain-test", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 200
    assert r.headers["x-tokengate-provider"] == "p1"
    assert gateway_app.state.breakers["p1"].state == "closed"


async def test_all_breakers_open_fails_fast_with_503(client):
    statuses = []
    for _ in range(3):
        r = await client.post(URL, json={"model": "single-test", "messages": MSG, "max_tokens": 3})
        statuses.append(r.status_code)
    # request 1: 3 attempts fail (3 failures); request 2: 2 more -> 5 -> breaker opens;
    # request 3: nothing is called at all.
    assert statuses == [500, 500, 503]
    assert mock_server.CALLS.count("mock-500") == 5
    assert "unavailable" in r.json()["error"]["message"]


async def test_bad_request_does_not_fail_over(client):
    r = await client.post(URL, json={"model": "chain-bad-request", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 400
    assert mock_server.CALLS == ["mock-400"]  # p2 never called: it would fail the same way
    assert gateway_app.state.breakers["p1"].failures == 0


async def test_route_with_no_configured_provider_returns_503(client, monkeypatch):
    monkeypatch.setattr(gateway_main, "ROUTES", {"ghost": [("not-configured", "x")]})
    r = await client.post(URL, json={"model": "ghost", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 503
    assert mock_server.CALLS == []


async def test_ready_when_everything_is_up(client):
    r = await client.get("/health/ready")
    assert r.status_code == 200
    assert r.json()["checks"]["redis"] == "ok"
    assert r.json()["checks"]["postgres"] == "ok"


async def test_not_ready_when_redis_is_down(client):
    gateway_app.state.redis = FakeRedis(down=True)
    r = await client.get("/health/ready")
    assert r.status_code == 503
    assert r.json()["checks"]["redis"] == "down"


async def test_not_ready_when_every_provider_breaker_is_open(client):
    for name in ("p1", "p2"):
        breaker = CircuitBreaker(name, failure_threshold=1)
        breaker.record_failure()
        gateway_app.state.breakers[name] = breaker
    r = await client.get("/health/ready")
    assert r.status_code == 503
    assert r.json()["checks"]["providers"] == {"p1": "open", "p2": "open"}
