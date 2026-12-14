"""Gateway tests. Everything runs in memory: no ports, no Ollama, no Docker.

The gateway talks to the mock upstream through httpx.ASGITransport, so each test
is fast and gives the same result every time.
"""

import json

import httpx
import pytest

from gateway.main import app as gateway_app
from mock_upstream import server as mock_server

pytestmark = pytest.mark.anyio
URL = "/v1/chat/completions"
MSG = [{"role": "user", "content": "hi"}]


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def client(monkeypatch):
    monkeypatch.setattr(mock_server, "CHUNK_DELAY", 0)  # no waiting between chunks in tests
    upstream = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=mock_server.app), base_url="http://mock/v1"
    )
    gateway_app.state.http = upstream  # what lifespan normally sets up
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=gateway_app), base_url="http://gateway"
    ) as c:
        yield c
    await upstream.aclose()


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


async def test_non_streaming_answer_passes_through(client):
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 200
    data = r.json()
    assert data["object"] == "chat.completion"
    assert data["choices"][0]["message"]["content"] == "Hello from the"
    assert r.headers.get("x-request-id")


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
