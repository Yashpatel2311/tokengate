"""Gateway tests. Everything runs in memory: no ports, no Ollama, no Docker.

The gateway talks to the mock upstream through httpx.ASGITransport, and the key
store and rate limiter are replaced by small fakes, so each test is fast and
gives the same result every time.
"""

import json

import httpx
import pytest

from gateway import main as gateway_main
from gateway.auth import ApiKey, KeyStoreUnavailable
from gateway.main import app as gateway_app
from gateway.ratelimit import Decision, LimiterUnavailable
from mock_upstream import server as mock_server

pytestmark = pytest.mark.anyio
URL = "/v1/chat/completions"
MSG = [{"role": "user", "content": "hi"}]
GOOD_KEY = "tg_test_key"


class FakeKeyStore:
    def __init__(self, down: bool = False):
        self.down = down

    async def lookup(self, raw_key):
        if self.down:
            raise KeyStoreUnavailable("database down")
        if raw_key == GOOD_KEY:
            return ApiKey(id=1, name="test-app", requests_per_minute=60)
        return None


class FakeLimiter:
    def __init__(self, allowed: bool = True, down: bool = False):
        self.allowed = allowed
        self.down = down

    async def take(self, bucket, capacity, refill_per_sec, cost=1):
        if self.down:
            raise LimiterUnavailable("redis down")
        if self.allowed:
            return Decision(allowed=True, remaining=59, retry_after=0)
        return Decision(allowed=False, remaining=0, retry_after=2.5)


@pytest.fixture
async def client(monkeypatch):
    monkeypatch.setattr(mock_server, "CHUNK_DELAY", 0)  # no waiting between chunks in tests
    upstream = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=mock_server.app), base_url="http://mock/v1"
    )
    # What lifespan normally sets up:
    gateway_app.state.http = upstream
    gateway_app.state.keys = FakeKeyStore()
    gateway_app.state.limiter = FakeLimiter()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=gateway_app),
        base_url="http://gateway",
        headers={"Authorization": f"Bearer {GOOD_KEY}"},
    ) as c:
        yield c
    await upstream.aclose()


# --- basics ------------------------------------------------------------------

async def test_health_returns_ok_with_request_id(client):
    r = await client.get("/health/live")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}
    assert r.headers.get("x-request-id")


async def test_caller_request_id_is_echoed(client):
    r = await client.get("/health/live", headers={"x-request-id": "abc-123"})
    assert r.headers["x-request-id"] == "abc-123"


async def test_missing_fields_returns_400_with_request_id(client):
    r = await client.post(URL, json={})
    assert r.status_code == 400
    assert r.json()["error"]["type"] == "invalid_request_error"
    assert r.headers.get("x-request-id")


# --- passthrough -------------------------------------------------------------

async def test_non_streaming_answer_passes_through(client):
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 200
    data = r.json()
    assert data["object"] == "chat.completion"
    assert data["choices"][0]["message"]["content"] == "Hello from the"
    assert r.headers["x-ratelimit-remaining-requests"] == "59"


async def test_streaming_answer_passes_through(client):
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "stream": True, "max_tokens": 4})
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/event-stream")

    events = [e for e in r.text.split("\n\n") if e.strip()]
    assert events[-1] == "data: [DONE]"

    chunks = [json.loads(e[len("data: "):]) for e in events[:-1]]
    text = "".join(c["choices"][0]["delta"].get("content", "") for c in chunks)
    assert text == "Hello from the mock"
    assert chunks[-1]["choices"][0]["finish_reason"] == "stop"


@pytest.mark.parametrize("model, status", [("mock-429", 429), ("mock-500", 500)])
async def test_upstream_error_status_passes_through(client, model, status):
    r = await client.post(URL, json={"model": model, "messages": MSG})
    assert r.status_code == status
    assert "error" in r.json()
    assert r.headers.get("x-request-id")


async def test_unreachable_upstream_returns_502_with_request_id(client):
    def refuse(request):
        raise httpx.ConnectError("connection refused", request=request)

    down = httpx.AsyncClient(transport=httpx.MockTransport(refuse), base_url="http://down/v1")
    gateway_app.state.http = down
    r = await client.post(URL, json={"model": "mock", "messages": MSG})
    await down.aclose()

    assert r.status_code == 502
    assert r.json()["error"]["type"] == "upstream_error"
    assert r.headers.get("x-request-id")


# --- API keys ----------------------------------------------------------------

async def test_missing_api_key_returns_401(client):
    r = await client.post(URL, json={"model": "mock", "messages": MSG}, headers={"Authorization": ""})
    assert r.status_code == 401
    assert r.json()["error"]["type"] == "authentication_error"


async def test_wrong_api_key_returns_401(client):
    r = await client.post(URL, json={"model": "mock", "messages": MSG},
                          headers={"Authorization": "Bearer tg_not_a_real_key"})
    assert r.status_code == 401


async def test_key_store_down_returns_503(client):
    gateway_app.state.keys = FakeKeyStore(down=True)
    r = await client.post(URL, json={"model": "mock", "messages": MSG})
    assert r.status_code == 503


# --- rate limiting ------------------------------------------------------------

async def test_rate_limited_key_gets_429_with_retry_after(client):
    gateway_app.state.limiter = FakeLimiter(allowed=False)
    r = await client.post(URL, json={"model": "mock", "messages": MSG})
    assert r.status_code == 429
    assert r.json()["error"]["type"] == "rate_limit_error"
    assert r.headers["retry-after"] == "3"  # 2.5 s rounded up
    assert r.headers["x-ratelimit-remaining-requests"] == "0"


async def test_redis_down_fail_open_lets_request_through(client, monkeypatch):
    monkeypatch.setattr(gateway_main, "RATE_LIMIT_FAIL_MODE", "open")
    gateway_app.state.limiter = FakeLimiter(down=True)
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 1})
    assert r.status_code == 200


async def test_redis_down_fail_closed_returns_503(client, monkeypatch):
    monkeypatch.setattr(gateway_main, "RATE_LIMIT_FAIL_MODE", "closed")
    gateway_app.state.limiter = FakeLimiter(down=True)
    r = await client.post(URL, json={"model": "mock", "messages": MSG})
    assert r.status_code == 503
