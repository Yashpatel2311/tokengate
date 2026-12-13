"""TokenGate - Day 1: an OpenAI-compatible proxy that forwards to Ollama.

Run:  uvicorn gateway.main:app --reload --port 8080
"""

import json
import os
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

UPSTREAM_BASE_URL = os.getenv("UPSTREAM_BASE_URL", "http://localhost:11434/v1")
UPSTREAM_API_KEY = os.getenv("UPSTREAM_API_KEY", "ollama")  # Ollama ignores the key

# Separate timeouts. "read" is the max gap between two chunks, not the total time.
TIMEOUT = httpx.Timeout(connect=5.0, read=60.0, write=10.0, pool=5.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # One shared client = connection pooling. Never create a client per request.
    app.state.http = httpx.AsyncClient(base_url=UPSTREAM_BASE_URL, timeout=TIMEOUT)
    yield
    await app.state.http.aclose()


app = FastAPI(title="TokenGate", lifespan=lifespan)


def openai_error(status: int, message: str, err_type: str) -> JSONResponse:
    """Errors in the same shape OpenAI uses, so the OpenAI SDK can parse them."""
    return JSONResponse(
        status_code=status,
        content={"error": {"message": message, "type": err_type, "code": None}},
    )


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    request_id = request.headers.get("x-request-id") or str(uuid.uuid4())

    try:
        body = await request.json()
    except json.JSONDecodeError:
        return openai_error(400, "Request body must be JSON", "invalid_request_error")
    if not isinstance(body, dict) or "model" not in body or "messages" not in body:
        return openai_error(400, "'model' and 'messages' are required", "invalid_request_error")

    http: httpx.AsyncClient = request.app.state.http
    headers = {"Authorization": f"Bearer {UPSTREAM_API_KEY}", "x-request-id": request_id}
    upstream_req = http.build_request("POST", "/chat/completions", json=body, headers=headers)

    # Open the upstream connection BEFORE we send anything to the client.
    # Until the first byte goes out we can still return a clean error (or, from Day 5, retry).
    try:
        upstream = await http.send(upstream_req, stream=True)
    except httpx.ConnectError:
        return openai_error(502, "Upstream is unreachable (is Ollama running?)", "upstream_error")
    except httpx.TimeoutException:
        return openai_error(504, "Upstream timed out before responding", "upstream_timeout")

    if upstream.status_code >= 400:
        # Upstream said no (bad model name, 429, 500...). Pass its status and body through.
        error_body = await upstream.aread()
        await upstream.aclose()
        return JSONResponse(
            status_code=upstream.status_code,
            content=_safe_json(error_body),
            headers={"x-request-id": request_id},
        )

    if body.get("stream") is True:
        return StreamingResponse(
            _relay(upstream),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",  # tells nginx (Day 8) not to buffer the stream
                "x-request-id": request_id,
            },
        )

    # Non-streaming: read the whole answer and return it.
    data = await upstream.aread()
    await upstream.aclose()
    return JSONResponse(content=_safe_json(data), headers={"x-request-id": request_id})


async def _relay(upstream: httpx.Response):
    """Send each upstream chunk to the client the moment it arrives."""
    try:
        async for chunk in upstream.aiter_raw():
            yield chunk
    except httpx.ReadTimeout:
        # The first byte is already sent, so we cannot retry or change the status code.
        # The honest option: send an error event, then end the stream.
        err = {"error": {"message": "Upstream stalled mid-stream", "type": "upstream_timeout"}}
        yield f"data: {json.dumps(err)}\n\n".encode()
    finally:
        # Runs on normal end, on error, and when the client disconnects.
        await upstream.aclose()


def _safe_json(raw: bytes):
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {"error": {"message": raw.decode(errors="replace")[:500], "type": "upstream_error"}}
