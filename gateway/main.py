"""TokenGate: an OpenAI-compatible gateway in front of LLM providers.

Run:  uvicorn gateway.main:app --reload --port 8080
Use the mock instead of Ollama:
      UPSTREAM_BASE_URL=http://localhost:9000/v1 uvicorn gateway.main:app --reload --port 8080
"""

import json
import math
import os
import time
import uuid
from contextlib import asynccontextmanager

import anyio
import asyncpg
import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.requests import ClientDisconnect

from gateway.auth import KeyStoreUnavailable, PostgresKeyStore
from gateway.log import log_event
from gateway.ratelimit import LimiterUnavailable, RateLimiter

UPSTREAM_BASE_URL = os.getenv("UPSTREAM_BASE_URL", "http://localhost:11434/v1")
UPSTREAM_API_KEY = os.getenv("UPSTREAM_API_KEY", "ollama")  # Ollama ignores the key
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://tokengate:tokengate_dev_only@localhost:5432/tokengate")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
# What to do when Redis is down: "open" = let requests through, "closed" = reject them.
RATE_LIMIT_FAIL_MODE = os.getenv("RATE_LIMIT_FAIL_MODE", "open")

# Separate timeouts. "read" is the max gap between two chunks, not the total time.
TIMEOUT = httpx.Timeout(connect=5.0, read=60.0, write=10.0, pool=5.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # One shared client/pool each = connection reuse. Never create them per request.
    app.state.http = httpx.AsyncClient(base_url=UPSTREAM_BASE_URL, timeout=TIMEOUT)
    db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    app.state.keys = PostgresKeyStore(db_pool)
    app.state.limiter = RateLimiter(redis_client)
    log_event("startup", upstream=UPSTREAM_BASE_URL, rate_limit_fail_mode=RATE_LIMIT_FAIL_MODE)
    yield
    await app.state.http.aclose()
    await redis_client.aclose()
    await db_pool.close()


app = FastAPI(title="TokenGate", lifespan=lifespan)


class ClosingStreamingResponse(StreamingResponse):
    """A StreamingResponse that ALWAYS closes its generator when it ends.

    Without this, when the client disconnects, the generator may stay paused until
    garbage collection, and the upstream LLM keeps generating tokens nobody reads.
    """

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        except (ClientDisconnect, OSError):
            pass  # client is gone; _relay() logs it as client_disconnected
        finally:
            aclose = getattr(self.body_iterator, "aclose", None)
            if aclose is not None:
                with anyio.CancelScope(shield=True):
                    await aclose()


def get_request_id(request: Request) -> str:
    """Reuse the caller's id if they sent one, so one id follows the request everywhere."""
    return request.headers.get("x-request-id") or str(uuid.uuid4())


def get_bearer_key(request: Request) -> str | None:
    auth = request.headers.get("authorization", "")
    scheme, _, token = auth.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        return None
    return token.strip()


def ms_since(start: float) -> float:
    return round((time.perf_counter() - start) * 1000, 1)


def openai_error(status: int, message: str, err_type: str, request_id: str,
                 extra_headers: dict | None = None) -> JSONResponse:
    """Errors in OpenAI's shape (so the SDK can parse them), always with the request id."""
    return JSONResponse(
        status_code=status,
        content={"error": {"message": message, "type": err_type, "code": None}},
        headers={"x-request-id": request_id, **(extra_headers or {})},
    )


@app.get("/health/live")
async def live(request: Request):
    return JSONResponse({"status": "ok"}, headers={"x-request-id": get_request_id(request)})


@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    start = time.perf_counter()
    request_id = get_request_id(request)

    # 1) Who is calling? -------------------------------------------------------
    raw_key = get_bearer_key(request)
    if raw_key is None:
        log_event("request_done", request_id=request_id, status=401, outcome="missing_api_key")
        return openai_error(401, "Missing API key. Send 'Authorization: Bearer <key>'.",
                            "authentication_error", request_id)
    try:
        key = await request.app.state.keys.lookup(raw_key)
    except KeyStoreUnavailable:
        log_event("request_done", request_id=request_id, status=503, outcome="key_store_unavailable")
        return openai_error(503, "Authentication is temporarily unavailable", "service_unavailable", request_id)
    if key is None:
        log_event("request_done", request_id=request_id, status=401, outcome="invalid_api_key")
        return openai_error(401, "Invalid API key", "authentication_error", request_id)

    # 2) Is this key over its limit? --------------------------------------------
    rl_headers: dict = {}
    try:
        decision = await request.app.state.limiter.take(
            f"rl:req:{key.id}",
            capacity=key.requests_per_minute,
            refill_per_sec=key.requests_per_minute / 60,
        )
    except LimiterUnavailable:
        if RATE_LIMIT_FAIL_MODE == "closed":
            log_event("request_done", request_id=request_id, key_id=key.id, status=503,
                      outcome="rate_limiter_unavailable")
            return openai_error(503, "Rate limiter is temporarily unavailable", "service_unavailable", request_id)
        log_event("rate_limiter_unavailable", request_id=request_id, key_id=key.id, action="fail_open")
        decision = None

    if decision is not None:
        rl_headers = {
            "x-ratelimit-limit-requests": str(key.requests_per_minute),
            "x-ratelimit-remaining-requests": str(int(decision.remaining)),
        }
        if not decision.allowed:
            retry = max(1, math.ceil(decision.retry_after))
            log_event("request_done", request_id=request_id, key_id=key.id, status=429,
                      outcome="rate_limited", retry_after_s=retry)
            return openai_error(
                429, f"Rate limit reached for key '{key.name}'. Try again in {retry}s.",
                "rate_limit_error", request_id, {**rl_headers, "retry-after": str(retry)},
            )

    # 3) Is the request valid? ----------------------------------------------------
    try:
        body = await request.json()
    except ValueError:
        log_event("request_done", request_id=request_id, key_id=key.id, status=400, outcome="invalid_json")
        return openai_error(400, "Request body must be JSON", "invalid_request_error", request_id, rl_headers)
    if not isinstance(body, dict) or "model" not in body or "messages" not in body:
        log_event("request_done", request_id=request_id, key_id=key.id, status=400, outcome="missing_fields")
        return openai_error(400, "'model' and 'messages' are required", "invalid_request_error",
                            request_id, rl_headers)

    stream = body.get("stream") is True
    fields = {"request_id": request_id, "key_id": key.id, "model": body.get("model"), "stream": stream}
    out_headers = {"x-request-id": request_id, **rl_headers}

    # 4) Call the upstream --------------------------------------------------------
    http: httpx.AsyncClient = request.app.state.http
    # Never forward the caller's key upstream: the gateway uses its own provider key.
    headers = {"Authorization": f"Bearer {UPSTREAM_API_KEY}", "x-request-id": request_id}
    upstream_req = http.build_request("POST", "/chat/completions", json=body, headers=headers)

    # Open the upstream connection BEFORE we send anything to the client.
    # Until the first byte goes out we can still return a clean error (later: retry).
    try:
        upstream = await http.send(upstream_req, stream=True)
    except httpx.ConnectError:
        log_event("request_done", **fields, status=502, outcome="upstream_unreachable", total_ms=ms_since(start))
        return openai_error(502, "Upstream is unreachable (is Ollama running?)", "upstream_error",
                            request_id, rl_headers)
    except httpx.TimeoutException:
        log_event("request_done", **fields, status=504, outcome="upstream_timeout", total_ms=ms_since(start))
        return openai_error(504, "Upstream timed out before responding", "upstream_timeout",
                            request_id, rl_headers)
    except httpx.TransportError:
        log_event("request_done", **fields, status=502, outcome="upstream_transport_error",
                  total_ms=ms_since(start))
        return openai_error(502, "Upstream connection failed", "upstream_error", request_id, rl_headers)

    upstream_ms = ms_since(start)

    if upstream.status_code >= 400:
        # Upstream said no (bad model, 429, 500...). Pass its status and body through.
        error_body = await upstream.aread()
        await upstream.aclose()
        log_event("request_done", **fields, status=upstream.status_code, outcome="upstream_error",
                  upstream_ms=upstream_ms, total_ms=ms_since(start))
        return JSONResponse(status_code=upstream.status_code, content=_safe_json(error_body), headers=out_headers)

    if stream:
        return ClosingStreamingResponse(
            _relay(upstream, fields, start, upstream_ms),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",  # tells nginx not to buffer the stream
                **out_headers,
            },
        )

    # Non-streaming: read the whole answer and return it.
    data = await upstream.aread()
    await upstream.aclose()
    log_event("request_done", **fields, status=200, outcome="ok", upstream_ms=upstream_ms, total_ms=ms_since(start))
    return JSONResponse(content=_safe_json(data), headers=out_headers)


async def _relay(upstream: httpx.Response, fields: dict, start: float, upstream_ms: float):
    """Send each upstream chunk to the client the moment it arrives, and log how it ended."""
    bytes_out = 0
    first_byte_ms = None
    outcome = "ok"
    try:
        async for chunk in upstream.aiter_raw():
            if first_byte_ms is None:
                first_byte_ms = ms_since(start)
            bytes_out += len(chunk)
            yield chunk
    except httpx.ReadTimeout:
        # The first byte is already sent: we cannot retry or change the status code.
        outcome = "upstream_stalled"
        yield _sse_error("Upstream stalled mid-stream", "upstream_timeout")
    except httpx.TransportError:
        outcome = "upstream_dropped"
        yield _sse_error("Upstream connection dropped mid-stream", "upstream_error")
    except (GeneratorExit, anyio.get_cancelled_exc_class()):
        outcome = "client_disconnected"
        raise
    finally:
        # Close the upstream connection no matter how we got here. "shield" stops a
        # cancellation from interrupting the close itself.
        with anyio.CancelScope(shield=True):
            await upstream.aclose()
        log_event("request_done", **fields, status=200, outcome=outcome, upstream_ms=upstream_ms,
                  first_byte_ms=first_byte_ms, bytes_out=bytes_out, total_ms=ms_since(start))


def _sse_error(message: str, err_type: str) -> bytes:
    return f"data: {json.dumps({'error': {'message': message, 'type': err_type}})}\n\n".encode()


def _safe_json(raw: bytes):
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {"error": {"message": raw.decode(errors="replace")[:500], "type": "upstream_error"}}
