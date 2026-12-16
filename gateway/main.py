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
from dataclasses import dataclass

import anyio
import asyncpg
import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.requests import ClientDisconnect

from gateway.auth import ApiKey, KeyStoreUnavailable, PostgresKeyStore
from gateway.log import log_event
from gateway.ratelimit import LimiterUnavailable, RateLimiter
from gateway.tokens import StreamStats, estimate_prompt_tokens, usage_total

UPSTREAM_BASE_URL = os.getenv("UPSTREAM_BASE_URL", "http://localhost:11434/v1")
UPSTREAM_API_KEY = os.getenv("UPSTREAM_API_KEY", "ollama")  # Ollama ignores the key
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://tokengate:tokengate_dev_only@localhost:5432/tokengate")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
# When Redis is down: "open" = let requests through, "closed" = reject them.
RATE_LIMIT_FAIL_MODE = os.getenv("RATE_LIMIT_FAIL_MODE", "open")      # request count: a few extra is cheap
TOKEN_BUDGET_FAIL_MODE = os.getenv("TOKEN_BUDGET_FAIL_MODE", "closed")  # tokens: overspending costs money
# Used when the client does not send max_tokens, so every request has a known worst case.
DEFAULT_MAX_TOKENS = int(os.getenv("DEFAULT_MAX_TOKENS", "512"))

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
    log_event("startup", upstream=UPSTREAM_BASE_URL, rate_limit_fail_mode=RATE_LIMIT_FAIL_MODE,
              token_budget_fail_mode=TOKEN_BUDGET_FAIL_MODE, default_max_tokens=DEFAULT_MAX_TOKENS)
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


@dataclass
class Reservation:
    """Tokens taken from a key's budget before calling the upstream."""
    key: ApiKey
    reserved: int
    prompt_estimate: int

    @property
    def bucket(self) -> str:
        return f"rl:tok:{self.key.id}"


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


async def settle(limiter, res: Reservation | None, actual: int, fields: dict, source: str) -> None:
    """Give back unused tokens (or charge extra) once the real usage is known."""
    if res is None:
        return
    delta = actual - res.reserved
    log_event("tokens_settled", **fields, reserved_tokens=res.reserved, actual_tokens=actual,
              usage_source=source, refund=-delta if delta < 0 else 0, extra_charge=max(delta, 0))
    if delta == 0:
        return
    try:
        with anyio.CancelScope(shield=True):
            await limiter.adjust(res.bucket, res.key.tokens_per_minute, res.key.tokens_per_minute / 60, delta)
    except LimiterUnavailable:
        log_event("token_settle_failed", **fields, delta=delta)


@app.get("/health/live")
async def live(request: Request):
    return JSONResponse({"status": "ok"}, headers={"x-request-id": get_request_id(request)})


@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    start = time.perf_counter()
    request_id = get_request_id(request)
    limiter = request.app.state.limiter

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

    # 2) Request-count limit ----------------------------------------------------
    rl_headers: dict = {}
    try:
        decision = await limiter.take(
            f"rl:req:{key.id}", capacity=key.requests_per_minute, refill_per_sec=key.requests_per_minute / 60,
        )
    except LimiterUnavailable:
        if RATE_LIMIT_FAIL_MODE == "closed":
            log_event("request_done", request_id=request_id, key_id=key.id, status=503,
                      outcome="rate_limiter_unavailable")
            return openai_error(503, "Rate limiter is temporarily unavailable", "service_unavailable", request_id)
        log_event("rate_limiter_unavailable", request_id=request_id, key_id=key.id, action="fail_open")
        decision = None

    if decision is not None:
        rl_headers["x-ratelimit-limit-requests"] = str(key.requests_per_minute)
        rl_headers["x-ratelimit-remaining-requests"] = str(int(decision.remaining))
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
    if (not isinstance(body, dict) or "model" not in body
            or not isinstance(body.get("messages"), list)):
        log_event("request_done", request_id=request_id, key_id=key.id, status=400, outcome="missing_fields")
        return openai_error(400, "'model' and 'messages' are required", "invalid_request_error",
                            request_id, rl_headers)

    max_tokens = body.get("max_completion_tokens", body.get("max_tokens"))
    if max_tokens is None:
        # Cap every request, so the worst case is known before we call the model.
        max_tokens = DEFAULT_MAX_TOKENS
        body["max_tokens"] = DEFAULT_MAX_TOKENS
    if not isinstance(max_tokens, int) or isinstance(max_tokens, bool) or max_tokens <= 0:
        log_event("request_done", request_id=request_id, key_id=key.id, status=400, outcome="bad_max_tokens")
        return openai_error(400, "'max_tokens' must be a positive integer", "invalid_request_error",
                            request_id, rl_headers)

    stream = body.get("stream") is True
    fields = {"request_id": request_id, "key_id": key.id, "model": body.get("model"), "stream": stream}

    # 4) Token budget: reserve the worst case now, settle after ---------------------
    prompt_estimate = estimate_prompt_tokens(body["messages"])
    reserve = prompt_estimate + max_tokens
    if reserve > key.tokens_per_minute:
        log_event("request_done", **fields, status=400, outcome="request_exceeds_budget", reserve=reserve)
        return openai_error(
            400, f"This request needs up to {reserve} tokens but key '{key.name}' allows "
                 f"{key.tokens_per_minute} per minute. Lower max_tokens.",
            "invalid_request_error", request_id, rl_headers,
        )

    res: Reservation | None = None
    try:
        tdec = await limiter.take(
            f"rl:tok:{key.id}", capacity=key.tokens_per_minute,
            refill_per_sec=key.tokens_per_minute / 60, cost=reserve,
        )
    except LimiterUnavailable:
        if TOKEN_BUDGET_FAIL_MODE != "open":
            log_event("request_done", **fields, status=503, outcome="token_budget_unavailable")
            return openai_error(503, "Token budget is temporarily unavailable", "service_unavailable",
                                request_id, rl_headers)
        log_event("token_budget_unavailable", **fields, action="fail_open")
        tdec = None

    if tdec is not None:
        rl_headers["x-ratelimit-limit-tokens"] = str(key.tokens_per_minute)
        rl_headers["x-ratelimit-remaining-tokens"] = str(int(tdec.remaining))
        if not tdec.allowed:
            retry = max(1, math.ceil(tdec.retry_after))
            log_event("request_done", **fields, status=429, outcome="token_budget_exceeded",
                      reserve=reserve, retry_after_s=retry)
            return openai_error(
                429, f"Token budget reached for key '{key.name}'. Try again in {retry}s.",
                "rate_limit_error", request_id, {**rl_headers, "retry-after": str(retry)},
            )
        res = Reservation(key=key, reserved=reserve, prompt_estimate=prompt_estimate)

    out_headers = {"x-request-id": request_id, **rl_headers}

    # Streams: ask the provider for real usage numbers in a final chunk.
    stats = None
    if stream:
        options = body.get("stream_options") or {}
        stats = StreamStats(client_wants_usage=bool(options.get("include_usage")))
        body["stream_options"] = {**options, "include_usage": True}

    # 5) Call the upstream --------------------------------------------------------
    http: httpx.AsyncClient = request.app.state.http
    # Never forward the caller's key upstream: the gateway uses its own provider key.
    headers = {"Authorization": f"Bearer {UPSTREAM_API_KEY}", "x-request-id": request_id}
    upstream_req = http.build_request("POST", "/chat/completions", json=body, headers=headers)

    # Open the upstream connection BEFORE we send anything to the client.
    # Until the first byte goes out we can still return a clean error (later: retry).
    try:
        upstream = await http.send(upstream_req, stream=True)
    except httpx.ConnectError:
        await settle(limiter, res, 0, fields, "not_called")
        log_event("request_done", **fields, status=502, outcome="upstream_unreachable", total_ms=ms_since(start))
        return openai_error(502, "Upstream is unreachable (is Ollama running?)", "upstream_error",
                            request_id, rl_headers)
    except httpx.TimeoutException:
        await settle(limiter, res, 0, fields, "not_called")
        log_event("request_done", **fields, status=504, outcome="upstream_timeout", total_ms=ms_since(start))
        return openai_error(504, "Upstream timed out before responding", "upstream_timeout",
                            request_id, rl_headers)
    except httpx.TransportError:
        await settle(limiter, res, 0, fields, "not_called")
        log_event("request_done", **fields, status=502, outcome="upstream_transport_error",
                  total_ms=ms_since(start))
        return openai_error(502, "Upstream connection failed", "upstream_error", request_id, rl_headers)

    upstream_ms = ms_since(start)

    if upstream.status_code >= 400:
        # Upstream said no (bad model, 429, 500...). Nothing was generated: refund everything.
        error_body = await upstream.aread()
        await upstream.aclose()
        await settle(limiter, res, 0, fields, "upstream_error")
        log_event("request_done", **fields, status=upstream.status_code, outcome="upstream_error",
                  upstream_ms=upstream_ms, total_ms=ms_since(start))
        return JSONResponse(status_code=upstream.status_code, content=_safe_json(error_body), headers=out_headers)

    if stream:
        return ClosingStreamingResponse(
            _relay(upstream, fields, start, upstream_ms, stats, limiter, res, prompt_estimate),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",  # tells nginx not to buffer the stream
                **out_headers,
            },
        )

    # Non-streaming: read the whole answer, then settle with the real usage.
    data = _safe_json(await upstream.aread())
    await upstream.aclose()
    actual = usage_total(data.get("usage")) if isinstance(data, dict) else None
    source = "provider"
    if actual is None:
        actual, source = prompt_estimate + _estimate_answer_tokens(data), "estimated"
    await settle(limiter, res, actual, fields, source)
    log_event("request_done", **fields, status=200, outcome="ok", upstream_ms=upstream_ms, total_ms=ms_since(start))
    return JSONResponse(content=data, headers=out_headers)


async def _relay(upstream: httpx.Response, fields: dict, start: float, upstream_ms: float,
                 stats: StreamStats, limiter, res: Reservation | None, prompt_estimate: int):
    """Forward each SSE event as soon as it is complete, read usage from it, and settle at the end."""
    buffer = b""
    bytes_out = 0
    first_byte_ms = None
    outcome = "ok"
    try:
        async for chunk in upstream.aiter_raw():
            buffer += chunk
            # An SSE event ends with a blank line. Forward every complete event now.
            while b"\n\n" in buffer:
                event, buffer = buffer.split(b"\n\n", 1)
                out = stats.inspect(event)
                if out is None:
                    continue
                if first_byte_ms is None:
                    first_byte_ms = ms_since(start)
                bytes_out += len(out)
                yield out
        if buffer.strip():
            yield buffer  # anything left that was not a complete event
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
            actual = usage_total(stats.usage)
            source = "provider"
            if actual is None:  # no usage chunk (provider doesn't send it, or the stream broke)
                actual, source = prompt_estimate + stats.completion_chars // 4 + 1, "estimated"
            await settle(limiter, res, actual, fields, source)
        log_event("request_done", **fields, status=200, outcome=outcome, upstream_ms=upstream_ms,
                  first_byte_ms=first_byte_ms, bytes_out=bytes_out, total_ms=ms_since(start))


def _estimate_answer_tokens(data) -> int:
    try:
        return len(data["choices"][0]["message"]["content"] or "") // 4 + 1
    except (KeyError, IndexError, TypeError):
        return 0


def _sse_error(message: str, err_type: str) -> bytes:
    return f"data: {json.dumps({'error': {'message': message, 'type': err_type}})}\n\n".encode()


def _safe_json(raw: bytes):
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {"error": {"message": raw.decode(errors="replace")[:500], "type": "upstream_error"}}
