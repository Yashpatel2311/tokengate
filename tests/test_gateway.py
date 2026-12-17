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
from gateway.retry import RetryBudget
from mock_upstream import server as mock_server

pytestmark = pytest.mark.anyio
URL = "/v1/chat/completions"
MSG = [{"role": "user", "content": "hi"}]
GOOD_KEY = "tg_test_key"
TPM = 1000  # the test key's token budget per minute

# What the gateway reserves for MSG: estimate_prompt_tokens(MSG) = 2 // 4 + 4 * 1 + 3 = 7
PROMPT_ESTIMATE = 7


class FakeKeyStore:
    def __init__(self, down: bool = False):
        self.down = down

    async def lookup(self, raw_key):
        if self.down:
            raise KeyStoreUnavailable("database down")
        if raw_key == GOOD_KEY:
            return ApiKey(id=1, name="test-app", requests_per_minute=60, tokens_per_minute=TPM)
        return None


class FakeLimiter:
    """Records every call. `deny` = bucket prefix that should be refused, e.g. 'rl:tok:'."""

    def __init__(self, deny: str | None = None, down: bool = False):
        self.deny = deny
        self.down = down
        self.takes = []    # (bucket, cost)
        self.adjusts = []  # (bucket, delta)

    async def take(self, bucket, capacity, refill_per_sec, cost=1):
        if self.down:
            raise LimiterUnavailable("redis down")
        self.takes.append((bucket, cost))
        if self.deny and bucket.startswith(self.deny):
            return Decision(allowed=False, remaining=0, retry_after=2.5)
        return Decision(allowed=True, remaining=capacity - cost, retry_after=0)

    async def adjust(self, bucket, capacity, refill_per_sec, delta):
        if self.down:
            raise LimiterUnavailable("redis down")
        self.adjusts.append((bucket, delta))
        return 0.0


@pytest.fixture
async def client(monkeypatch):
    monkeypatch.setattr(mock_server, "CHUNK_DELAY", 0)  # no waiting between chunks in tests
    monkeypatch.setattr(gateway_main, "BACKOFF_BASE", 0)  # retry at once in tests
    monkeypatch.setattr(gateway_main, "BACKOFF_CAP", 0.5)  # mock-429 says retry-after 1 s: too long, give up
    mock_server.CALLS.clear()
    mock_server.ATTEMPTS.clear()
    upstream = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=mock_server.app), base_url="http://mock/v1"
    )
    # What lifespan normally sets up:
    gateway_app.state.http = upstream
    gateway_app.state.keys = FakeKeyStore()
    gateway_app.state.limiter = FakeLimiter()
    gateway_app.state.retry_budget = RetryBudget()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=gateway_app),
        base_url="http://gateway",
        headers={"Authorization": f"Bearer {GOOD_KEY}"},
    ) as c:
        yield c
    await upstream.aclose()


def sse_events(text: str) -> list[str]:
    return [e for e in text.split("\n\n") if e.strip()]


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

    events = sse_events(r.text)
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


# --- request rate limit ---------------------------------------------------------

async def test_rate_limited_key_gets_429_with_retry_after(client):
    gateway_app.state.limiter = FakeLimiter(deny="rl:req:")
    r = await client.post(URL, json={"model": "mock", "messages": MSG})
    assert r.status_code == 429
    assert r.json()["error"]["type"] == "rate_limit_error"
    assert r.headers["retry-after"] == "3"  # 2.5 s rounded up
    assert r.headers["x-ratelimit-remaining-requests"] == "0"


async def test_redis_down_both_fail_open_lets_request_through(client, monkeypatch):
    monkeypatch.setattr(gateway_main, "RATE_LIMIT_FAIL_MODE", "open")
    monkeypatch.setattr(gateway_main, "TOKEN_BUDGET_FAIL_MODE", "open")
    gateway_app.state.limiter = FakeLimiter(down=True)
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 1})
    assert r.status_code == 200


async def test_redis_down_fail_closed_returns_503(client, monkeypatch):
    monkeypatch.setattr(gateway_main, "RATE_LIMIT_FAIL_MODE", "closed")
    gateway_app.state.limiter = FakeLimiter(down=True)
    r = await client.post(URL, json={"model": "mock", "messages": MSG})
    assert r.status_code == 503


# --- token budget ---------------------------------------------------------------

async def test_token_budget_reserves_then_refunds_unused_tokens(client):
    limiter = FakeLimiter()
    gateway_app.state.limiter = limiter
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 200

    reserved = PROMPT_ESTIMATE + 3                 # 10
    actual = r.json()["usage"]["total_tokens"]     # mock: 1 prompt + 3 completion = 4
    assert ("rl:tok:1", reserved) in limiter.takes
    assert limiter.adjusts == [("rl:tok:1", actual - reserved)]  # -6 = refund 6


async def test_default_max_tokens_is_added_when_missing(client):
    limiter = FakeLimiter()
    gateway_app.state.limiter = limiter
    r = await client.post(URL, json={"model": "mock", "messages": MSG})
    assert r.status_code == 200
    assert ("rl:tok:1", PROMPT_ESTIMATE + gateway_main.DEFAULT_MAX_TOKENS) in limiter.takes


async def test_stream_settles_with_provider_usage_and_hides_usage_chunk(client):
    limiter = FakeLimiter()
    gateway_app.state.limiter = limiter
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "stream": True, "max_tokens": 4})
    assert r.status_code == 200

    # The client did not ask for usage, so the usage chunk must not reach it.
    assert '"usage"' not in r.text
    # But the gateway used it: mock usage = 1 prompt + 4 completion = 5, reserved 7 + 4 = 11.
    assert limiter.adjusts == [("rl:tok:1", 5 - 11)]


async def test_stream_keeps_usage_chunk_when_client_asks_for_it(client):
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "stream": True, "max_tokens": 4,
                                     "stream_options": {"include_usage": True}})
    usage_events = [e for e in sse_events(r.text) if '"usage"' in e]
    assert len(usage_events) == 1


async def test_token_budget_exceeded_returns_429(client):
    gateway_app.state.limiter = FakeLimiter(deny="rl:tok:")
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 5})
    assert r.status_code == 429
    assert r.headers["x-ratelimit-remaining-tokens"] == "0"
    assert r.headers["retry-after"] == "3"


async def test_request_bigger_than_whole_budget_returns_400(client):
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": TPM + 1})
    assert r.status_code == 400
    assert "Lower max_tokens" in r.json()["error"]["message"]


async def test_upstream_error_refunds_the_whole_reservation(client):
    limiter = FakeLimiter()
    gateway_app.state.limiter = limiter
    r = await client.post(URL, json={"model": "mock-500", "messages": MSG, "max_tokens": 5})
    assert r.status_code == 500
    assert limiter.adjusts == [("rl:tok:1", -(PROMPT_ESTIMATE + 5))]


async def test_token_budget_fails_closed_by_default(client, monkeypatch):
    monkeypatch.setattr(gateway_main, "RATE_LIMIT_FAIL_MODE", "open")
    gateway_app.state.limiter = FakeLimiter(down=True)
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 1})
    assert r.status_code == 503
    assert "Token budget" in r.json()["error"]["message"]


# --- retries ----------------------------------------------------------------------

async def test_flaky_upstream_succeeds_on_third_attempt(client):
    r = await client.post(URL, json={"model": "mock-flaky", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 200
    assert r.json()["choices"][0]["message"]["content"] == "Hello from the"
    assert mock_server.CALLS.count("mock-flaky") == 3  # 503, 503, then 200


async def test_flaky_upstream_stream_succeeds_after_retries(client):
    r = await client.post(URL, json={"model": "mock-flaky", "messages": MSG, "stream": True, "max_tokens": 4})
    assert r.status_code == 200
    assert sse_events(r.text)[-1] == "data: [DONE]"
    assert mock_server.CALLS.count("mock-flaky") == 3


async def test_server_error_is_retried_then_passed_through(client):
    r = await client.post(URL, json={"model": "mock-500", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 500
    assert mock_server.CALLS.count("mock-500") == 3  # 1 try + MAX_RETRIES (2)


async def test_bad_request_is_never_retried(client):
    r = await client.post(URL, json={"model": "mock-400", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 400
    assert mock_server.CALLS.count("mock-400") == 1


async def test_long_retry_after_is_not_retried(client):
    # mock-429 asks for 1 s; our cap in tests is 0.5 s, so the 429 goes straight back.
    r = await client.post(URL, json={"model": "mock-429", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 429
    assert mock_server.CALLS.count("mock-429") == 1


async def test_unreachable_upstream_is_retried(client):
    calls = []

    def refuse(request):
        calls.append(1)
        raise httpx.ConnectError("connection refused", request=request)

    down = httpx.AsyncClient(transport=httpx.MockTransport(refuse), base_url="http://down/v1")
    gateway_app.state.http = down
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 3})
    await down.aclose()
    assert r.status_code == 502
    assert len(calls) == 3


async def test_slow_first_token_times_out_retries_then_504(client, monkeypatch):
    monkeypatch.setattr(gateway_main, "FIRST_TOKEN_TIMEOUT", 0.05)
    monkeypatch.setattr(mock_server, "SLOW_SECONDS", 0.5)
    r = await client.post(URL, json={"model": "mock-slow-first", "messages": MSG, "stream": True, "max_tokens": 3})
    assert r.status_code == 504
    assert r.json()["error"]["type"] == "upstream_timeout"
    assert mock_server.CALLS.count("mock-slow-first") == 3


async def test_empty_retry_budget_means_no_retries(client):
    gateway_app.state.retry_budget = RetryBudget(initial=0)
    r = await client.post(URL, json={"model": "mock-500", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 500
    assert mock_server.CALLS.count("mock-500") == 1
