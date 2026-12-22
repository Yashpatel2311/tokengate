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
from decimal import Decimal

import anyio
import asyncpg
import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from starlette.requests import ClientDisconnect

from gateway import metrics, pricing
from gateway import providers as provider_config
from gateway.auth import ApiKey, KeyStoreUnavailable, PostgresKeyStore
from gateway.breaker import OPEN, CircuitBreaker
from gateway.cache import CacheUnavailable, RedisCache, is_cacheable, make_cache_key
from gateway.ledger import LedgerUnavailable, PostgresLedger, UsageRow
from gateway.log import add_listener, log_event
from gateway.providers import Provider
from gateway.ratelimit import LimiterUnavailable, RateLimiter
from gateway.retry import RETRYABLE_STATUS, RetryBudget, backoff_delay, parse_retry_after
from gateway.tokens import StreamStats, estimate_prompt_tokens, usage_split

UPSTREAM_BASE_URL = os.getenv("UPSTREAM_BASE_URL", "http://localhost:11434/v1")
UPSTREAM_API_KEY = os.getenv("UPSTREAM_API_KEY", "ollama")  # Ollama ignores the key
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://tokengate:tokengate_dev_only@localhost:5432/tokengate")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
# When Redis is down: "open" = let requests through, "closed" = reject them.
RATE_LIMIT_FAIL_MODE = os.getenv("RATE_LIMIT_FAIL_MODE", "open")      # request count: a few extra is cheap
TOKEN_BUDGET_FAIL_MODE = os.getenv("TOKEN_BUDGET_FAIL_MODE", "closed")  # tokens: overspending costs money
# Used when the client does not send max_tokens, so every request has a known worst case.
DEFAULT_MAX_TOKENS = int(os.getenv("DEFAULT_MAX_TOKENS", "512"))

# Three timeouts, because a stream fails in different ways at different moments:
CONNECT_TIMEOUT = float(os.getenv("CONNECT_TIMEOUT_S", "5"))          # reach the provider at all
FIRST_TOKEN_TIMEOUT = float(os.getenv("FIRST_TOKEN_TIMEOUT_S", "10"))  # stream: first event must arrive by then
TOTAL_TIMEOUT = float(os.getenv("TOTAL_TIMEOUT_S", "120"))             # whole answer, stream or not
CHUNK_GAP_TIMEOUT = float(os.getenv("CHUNK_GAP_TIMEOUT_S", "30"))      # max silence between two chunks
# Retries happen only before the first byte reaches the client.
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "2"))            # so at most 3 attempts in total
BACKOFF_BASE = float(os.getenv("BACKOFF_BASE_S", "0.2"))    # waits: up to 0.2 s, then up to 0.4 s, ...
BACKOFF_CAP = float(os.getenv("BACKOFF_CAP_S", "2"))        # ...never more than 2 s
RETRY_BUDGET_RATIO = float(os.getenv("RETRY_BUDGET_RATIO", "0.1"))  # retries <= 10% of requests
# Circuit breaker per provider.
BREAKER_FAILURES = int(os.getenv("BREAKER_FAILURES", "5"))     # failures in a row before it opens
BREAKER_OPEN_S = float(os.getenv("BREAKER_OPEN_S", "30"))      # how long it stays open before a test request
ROUTES = provider_config.ROUTES
INSTANCE_NAME = os.getenv("INSTANCE_NAME", "local")  # "a" or "b" when two copies run behind nginx
# Exact cache (temperature 0 only).
CACHE_TTL_S = int(os.getenv("CACHE_TTL_S", "3600"))            # forget an answer after 1 hour
CACHE_MAX_CHARS = int(os.getenv("CACHE_MAX_CHARS", "64000"))   # don't store huge answers
REPLAY_CHUNK_CHARS = 24                                        # cached answers are re-streamed in small pieces

# Every log event also updates the Prometheus metrics (see gateway/metrics.py).
add_listener(metrics.on_event)
metrics.set_known_models(ROUTES)

TIMEOUT = httpx.Timeout(connect=CONNECT_TIMEOUT, read=CHUNK_GAP_TIMEOUT, write=10.0, pool=5.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # One shared client/pool each = connection reuse. Never create them per request.
    app.state.http = httpx.AsyncClient(base_url=UPSTREAM_BASE_URL, timeout=TIMEOUT)
    db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    app.state.keys = PostgresKeyStore(db_pool)
    app.state.ledger = PostgresLedger(db_pool)
    app.state.cache = RedisCache(redis_client, CACHE_TTL_S)
    app.state.limiter = RateLimiter(redis_client)
    app.state.retry_budget = RetryBudget(ratio=RETRY_BUDGET_RATIO)
    app.state.providers = provider_config.build_providers(TIMEOUT)
    app.state.breakers = {}
    app.state.redis = redis_client
    app.state.db = db_pool
    log_event("startup", instance=INSTANCE_NAME, upstream=UPSTREAM_BASE_URL, rate_limit_fail_mode=RATE_LIMIT_FAIL_MODE,
              token_budget_fail_mode=TOKEN_BUDGET_FAIL_MODE, default_max_tokens=DEFAULT_MAX_TOKENS,
              max_retries=MAX_RETRIES, first_token_timeout_s=FIRST_TOKEN_TIMEOUT, total_timeout_s=TOTAL_TIMEOUT,
              providers=sorted(app.state.providers), breaker_failures=BREAKER_FAILURES, breaker_open_s=BREAKER_OPEN_S,
              spend_caps_usd={k: str(v) for k, v in pricing.SPEND_CAPS.items()}, cache_ttl_s=CACHE_TTL_S)
    yield
    await app.state.http.aclose()
    for provider in app.state.providers.values():
        await provider.client.aclose()
    await redis_client.aclose()
    await db_pool.close()


app = FastAPI(title="TokenGate", lifespan=lifespan)


class InstanceHeader:
    """Adds `x-tokengate-instance` to every response, so you can see which copy answered.

    Written as plain ASGI (not @app.middleware("http")) because that kind of middleware
    can interfere with streaming responses and client-disconnect handling.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        async def send_with_header(message):
            if message["type"] == "http.response.start":
                message["headers"] = [*message.get("headers", []),
                                      (b"x-tokengate-instance", INSTANCE_NAME.encode())]
            await send(message)

        await self.app(scope, receive, send_with_header)


app.add_middleware(InstanceHeader)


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


@dataclass
class Bill:
    """Everything the ledger row needs, except the token numbers (known only at the end)."""
    ledger: object
    entry_id: uuid.UUID  # made here, once per request: the ledger's idempotency key
    request_id: str
    key_id: int
    provider: str
    model: str
    provider_model: str


@dataclass
class StreamStart:
    """A stream that already produced its first visible event, so it is safe to commit to 200."""
    upstream: httpx.Response
    chunks: object          # the upstream's raw byte iterator, already partly read
    buffer: bytes           # bytes read after the first event, not yet a complete event
    first: bytes            # the first event(s) to send to the client
    stats: StreamStats


class UpstreamFailure(Exception):
    """One attempt failed before anything was sent to the client."""

    def __init__(self, outcome: str, status: int, message: str, err_type: str,
                 retry_after: float | None = None, body=None):
        super().__init__(message)
        self.outcome = outcome
        self.status = status
        self.message = message
        self.err_type = err_type
        self.retry_after = retry_after
        self.body = body  # the provider's own error body, passed through if we give up

    @property
    def retryable(self) -> bool:
        return self.status in RETRYABLE_STATUS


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


async def record_usage(bill: Bill | None, outcome: str, prompt_tokens: int, completion_tokens: int,
                       source: str, fields: dict) -> None:
    """Write the request's ledger row. A ledger failure never breaks the user's answer."""
    if bill is None:
        return
    cost = pricing.cost_usd(bill.provider, prompt_tokens, completion_tokens)
    if cost is None:
        log_event("price_unknown", **{**fields, "provider": bill.provider})
        cost = Decimal("0")
    row = UsageRow(
        entry_id=bill.entry_id, request_id=bill.request_id, key_id=bill.key_id, provider=bill.provider,
        model=bill.model, provider_model=bill.provider_model, outcome=outcome, prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens, usage_source=source, cost_usd=cost,
    )
    try:
        with anyio.CancelScope(shield=True):
            inserted = await bill.ledger.record(row)
    except LedgerUnavailable as e:
        # Keep the whole row in the log, so it can be added to the ledger later by hand.
        log_event("ledger_write_failed", **fields, error=str(e), row=row.__dict__)
        return
    log_event("ledger_written" if inserted else "ledger_duplicate", **fields, entry_id=str(bill.entry_id),
              prompt_tokens=prompt_tokens, completion_tokens=completion_tokens, cost_usd=str(cost))


async def spend_cap_allows(app: FastAPI, provider: str, prompt_tokens: int, max_tokens: int,
                           fields: dict) -> bool:
    """May we send this request to `provider` without going over its spending cap?

    Uses the WORST case (the full max_tokens), so one request can't jump over the cap.
    If the ledger can't be read, a paid provider is not used (fail closed: it's money).
    """
    cap = pricing.SPEND_CAPS.get(provider)
    if cap is None:
        return True  # a free provider
    worst = pricing.cost_usd(provider, prompt_tokens, max_tokens)
    if worst is None:
        log_event("provider_skipped", **fields, provider=provider, reason="price_unknown")
        return False
    try:
        spent = await app.state.ledger.spent(provider)
    except LedgerUnavailable:
        log_event("provider_skipped", **fields, provider=provider, reason="ledger_unavailable")
        return False
    if spent + worst > cap:
        log_event("provider_skipped", **fields, provider=provider, reason="spend_cap",
                  spent_usd=str(spent), worst_case_usd=str(worst), cap_usd=str(cap))
        return False
    return True


def get_provider(app: FastAPI, name: str) -> Provider:
    if name == "default":  # the single upstream from UPSTREAM_BASE_URL
        return Provider("default", app.state.http, UPSTREAM_API_KEY)
    return app.state.providers[name]


def get_breaker(app: FastAPI, name: str) -> CircuitBreaker:
    breakers = app.state.breakers
    if name not in breakers:
        breakers[name] = CircuitBreaker(
            name, failure_threshold=BREAKER_FAILURES, open_seconds=BREAKER_OPEN_S,
            on_change=lambda n, old, new, why: log_event("breaker_state", provider=n, old=old, new=new, reason=why),
        )
    return breakers[name]


def resolve_route(app: FastAPI, model: str) -> list[tuple[str, str]]:
    """Fallback chain for a model name. Providers that are not configured are left out."""
    if model in ROUTES:
        return [(p, m) for p, m in ROUTES[model] if p in app.state.providers]
    return [("default", model)]


@app.get("/health/ready")
async def ready(request: Request):
    """Can this instance serve traffic? Checks its dependencies without calling any LLM."""
    app_state = request.app.state
    checks = {}
    try:
        with anyio.fail_after(2):
            await app_state.redis.ping()
        checks["redis"] = "ok"
    except Exception:  # any failure here simply means "not ready"
        checks["redis"] = "down"
    try:
        with anyio.fail_after(2):
            await app_state.db.fetchval("SELECT 1")
        checks["postgres"] = "ok"
    except Exception:
        checks["postgres"] = "down"
    provider_states = {
        name: (app_state.breakers[name].state if name in app_state.breakers else "closed")
        for name in app_state.providers
    }
    checks["providers"] = provider_states
    any_provider = any(state != OPEN for state in provider_states.values())
    is_ready = checks["redis"] == "ok" and checks["postgres"] == "ok" and any_provider
    return JSONResponse({"status": "ready" if is_ready else "not_ready", "checks": checks},
                        status_code=200 if is_ready else 503)


@app.get("/metrics")
async def prometheus_metrics() -> Response:
    """Numbers for Prometheus. Meant for your own monitoring, not for clients:
    in production, keep it off the public internet (nginx will block it later)."""
    body, content_type = metrics.render()
    return Response(body, media_type=content_type)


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

    # 4) Exact cache: was this exact temperature-0 request answered before? ----------
    # Checked before the token budget: a cached answer uses no model tokens.
    cache_key: str | None = None
    cache_status = "bypass"  # not cacheable (temperature is not 0)
    if is_cacheable(body):
        cache_key = make_cache_key(key.id, body)
        try:
            entry = await request.app.state.cache.get(cache_key)
            cache_status = "miss"
        except CacheUnavailable:
            # The cache only saves time and money: if Redis is down, just call the model.
            log_event("cache_unavailable", **fields, action="treat_as_miss")
            entry, cache_key, cache_status = None, None, "unavailable"
        if entry is not None:
            return await _serve_from_cache(request.app, entry, body, key, request_id, fields,
                                           rl_headers, start, stream)
    fields = {**fields, "cache": cache_status}

    # 5) Token budget: reserve the worst case now, settle after ---------------------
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

    out_headers = {"x-request-id": request_id, **rl_headers, "x-tokengate-cache": cache_status}

    # Streams: ask the provider for real usage numbers in a final chunk.
    client_wants_usage = False
    if stream:
        options = body.get("stream_options") or {}
        client_wants_usage = bool(options.get("include_usage"))
        body["stream_options"] = {**options, "include_usage": True}

    # 6) Pick a provider and call it. Retries and failover happen only before the first byte.
    chain = resolve_route(request.app, body["model"])
    if not chain:
        await settle(limiter, res, 0, fields, "no_provider")
        log_event("request_done", **fields, status=503, outcome="no_provider_configured")
        return openai_error(503, f"No provider is configured for model '{body['model']}'",
                            "service_unavailable", request_id, rl_headers)
    budget: RetryBudget = request.app.state.retry_budget
    budget.on_request()

    result = None
    last_fail: UpstreamFailure | None = None
    chosen: Provider | None = None
    chosen_model: str | None = None
    breaker: CircuitBreaker | None = None
    pos = 0          # position in the fallback chain to try next
    attempt = 0
    capped = False   # did we skip a provider because of its spending cap?
    while attempt < 1 + MAX_RETRIES:
        # First provider (from `pos` on) that is under its spending cap and whose
        # circuit breaker lets a request through. (Cap first: allow() may use up the
        # breaker's one half-open test request.)
        pick = None
        for i in range(pos, len(chain)):
            if not await spend_cap_allows(request.app, chain[i][0], prompt_estimate, max_tokens, fields):
                capped = True
                continue
            if get_breaker(request.app, chain[i][0]).allow():
                pick = i
                break
            log_event("provider_skipped", **fields, provider=chain[i][0], reason="circuit_open")
        if pick is None:
            break

        attempt += 1
        name, upstream_model = chain[pick]
        provider = get_provider(request.app, name)
        breaker = get_breaker(request.app, name)
        # Never forward the caller's key upstream: each provider gets the gateway's own key.
        headers = {"Authorization": f"Bearer {provider.api_key}", "x-request-id": request_id}
        try:
            result = await _attempt(provider.client, {**body, "model": upstream_model}, headers,
                                    stream, client_wants_usage)
            breaker.record_success()
            chosen = provider
            chosen_model = upstream_model
            break
        except UpstreamFailure as fail:
            last_fail = fail
            if not fail.retryable:
                breaker.record_success()  # e.g. 400: the provider is up, the request is wrong
                break
            breaker.record_failure()
            if attempt >= 1 + MAX_RETRIES:
                break
            if pick + 1 < len(chain):
                # Fail over to the next provider straight away: no wait, and it adds no load
                # to the provider that is struggling, so it does not use the retry budget.
                log_event("provider_failover", **fields, attempt=attempt, provider=name,
                          next_provider=chain[pick + 1][0], reason=fail.outcome, status=fail.status)
                pos = pick + 1
                continue
            # Same provider again: wait a random time first, and only within the retry budget.
            delay = backoff_delay(attempt, BACKOFF_BASE, BACKOFF_CAP, fail.retry_after)
            if delay is None:
                break
            if not budget.try_spend():
                log_event("retry_budget_exhausted", **fields, attempt=attempt, provider=name,
                          reason=fail.outcome)
                break
            log_event("upstream_retry", **fields, attempt=attempt, provider=name, reason=fail.outcome,
                      status=fail.status, wait_ms=round(delay * 1000, 1))
            await anyio.sleep(delay)
            pos = pick

    if result is None:
        # Give up: nothing was generated for the client, so refund the whole reservation.
        await settle(limiter, res, 0, fields, "upstream_failed")
        if last_fail is None:  # we did not even try: every provider was skipped
            if capped:
                log_event("request_done", **fields, status=503, outcome="spend_cap_reached", attempts=0,
                          total_ms=ms_since(start))
                return openai_error(503, "The paid provider for this model has reached its spending cap.",
                                    "service_unavailable", request_id, rl_headers)
            log_event("request_done", **fields, status=503, outcome="all_providers_open", attempts=0,
                      total_ms=ms_since(start))
            return openai_error(503, "All providers for this model are unavailable right now. Try again shortly.",
                                "service_unavailable", request_id, rl_headers)
        log_event("request_done", **fields, status=last_fail.status, outcome=last_fail.outcome,
                  attempts=attempt, skipped_for_spend_cap=capped, total_ms=ms_since(start))
        if last_fail.body is not None:  # the provider's own error, passed through unchanged
            return JSONResponse(status_code=last_fail.status, content=last_fail.body, headers=out_headers)
        return openai_error(last_fail.status, last_fail.message, last_fail.err_type, request_id, rl_headers)

    fields = {**fields, "provider": chosen.name}
    out_headers = {**out_headers, "x-tokengate-provider": chosen.name}
    bill = Bill(ledger=request.app.state.ledger, entry_id=uuid.uuid4(), request_id=request_id, key_id=key.id,
                provider=chosen.name, model=str(body["model"]), provider_model=str(chosen_model))

    upstream_ms = ms_since(start)

    if stream:
        return ClosingStreamingResponse(
            _relay(result, fields, start, upstream_ms, limiter, res, prompt_estimate, attempt, breaker, bill,
                   (request.app, cache_key, str(body["model"]))),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",  # tells nginx not to buffer the stream
                **out_headers,
            },
        )

    # Non-streaming: we already have the whole answer. Settle with the real usage.
    data = result
    split = usage_split(data.get("usage")) if isinstance(data, dict) else None
    source = "provider"
    if split is None:
        split, source = (prompt_estimate, _estimate_answer_tokens(data)), "estimated"
    await settle(limiter, res, split[0] + split[1], fields, source)
    await record_usage(bill, "ok", split[0], split[1], source, fields)
    if cache_key is not None and isinstance(data, dict):
        try:
            choice = data["choices"][0]
            await _store_in_cache(request.app, cache_key, str(body["model"]), chosen.name,
                                  choice["message"]["content"], choice.get("finish_reason"),
                                  data.get("usage"), fields)
        except (KeyError, IndexError, TypeError):
            pass  # an answer we don't understand is simply not cached
    log_event("request_done", **fields, status=200, outcome="ok", attempts=attempt,
              upstream_ms=upstream_ms, total_ms=ms_since(start))
    return JSONResponse(content=data, headers=out_headers)


async def _close_quietly(upstream: httpx.Response | None) -> None:
    if upstream is not None:
        with anyio.CancelScope(shield=True):
            await upstream.aclose()


async def _attempt(http: httpx.AsyncClient, body: dict, headers: dict, stream: bool, client_wants_usage: bool):
    """One call to the upstream.

    Non-stream: returns the parsed JSON answer.
    Stream: returns a StreamStart once the FIRST visible event has arrived. Only then does
    the caller send 200 to the client, so every failure up to that point can be retried.
    Raises UpstreamFailure for anything that went wrong before that moment.
    """
    upstream = None
    try:
        # One app-level clock for "until the client can get its first byte".
        with anyio.fail_after(FIRST_TOKEN_TIMEOUT if stream else TOTAL_TIMEOUT):
            request = http.build_request("POST", "/chat/completions", json=body, headers=headers)
            upstream = await http.send(request, stream=True)

            if upstream.status_code >= 400:
                raw = await upstream.aread()
                await upstream.aclose()
                raise UpstreamFailure(
                    "upstream_error", upstream.status_code, f"Upstream returned {upstream.status_code}",
                    "upstream_error", retry_after=parse_retry_after(upstream.headers.get("retry-after")),
                    body=_safe_json(raw),
                )

            if not stream:
                raw = await upstream.aread()
                await upstream.aclose()
                return _safe_json(raw)

            stats = StreamStats(client_wants_usage=client_wants_usage)
            chunks = upstream.aiter_raw()
            buffer, first = b"", b""
            while not first:
                try:
                    chunk = await chunks.__anext__()
                except StopAsyncIteration:
                    if buffer.strip():
                        first, buffer = buffer, b""
                        break
                    raise UpstreamFailure("upstream_empty_stream", 502,
                                          "Upstream closed the stream before sending anything", "upstream_error")
                buffer += chunk
                while b"\n\n" in buffer:
                    event, buffer = buffer.split(b"\n\n", 1)
                    out = stats.inspect(event)
                    if out is not None:
                        first += out
            return StreamStart(upstream=upstream, chunks=chunks, buffer=buffer, first=first, stats=stats)

    except UpstreamFailure:
        await _close_quietly(upstream)
        raise
    except TimeoutError:
        await _close_quietly(upstream)
        limit = FIRST_TOKEN_TIMEOUT if stream else TOTAL_TIMEOUT
        what = "start answering" if stream else "finish answering"
        raise UpstreamFailure("upstream_timeout", 504, f"Upstream did not {what} within {limit:g}s",
                              "upstream_timeout") from None
    except httpx.ConnectError:
        await _close_quietly(upstream)
        raise UpstreamFailure("upstream_unreachable", 502, "Upstream is unreachable (is Ollama running?)",
                              "upstream_error") from None
    except httpx.TimeoutException:
        await _close_quietly(upstream)
        raise UpstreamFailure("upstream_timeout", 504, "Upstream timed out", "upstream_timeout") from None
    except httpx.TransportError:
        await _close_quietly(upstream)
        raise UpstreamFailure("upstream_transport_error", 502, "Upstream connection failed",
                              "upstream_error") from None


async def _relay(s: StreamStart, fields: dict, start: float, upstream_ms: float,
                 limiter, res: Reservation | None, prompt_estimate: int, attempts: int,
                 breaker: "CircuitBreaker | None" = None, bill: Bill | None = None,
                 cache_ctx: tuple | None = None):
    """Send the first event, then forward each later SSE event as soon as it is complete."""
    buffer = s.buffer
    bytes_out = 0
    first_byte_ms = None
    outcome = "ok"
    deadline = start + TOTAL_TIMEOUT
    try:
        first_byte_ms = ms_since(start)
        bytes_out += len(s.first)
        yield s.first
        # From here on the client has a 200 and some text: no more retries are possible.
        while b"\n\n" in buffer:  # complete events that arrived together with the first one
            event, buffer = buffer.split(b"\n\n", 1)
            out = s.stats.inspect(event)
            if out is not None:
                bytes_out += len(out)
                yield out
        async for chunk in s.chunks:
            buffer += chunk
            while b"\n\n" in buffer:
                event, buffer = buffer.split(b"\n\n", 1)
                out = s.stats.inspect(event)
                if out is None:
                    continue
                bytes_out += len(out)
                yield out
            if time.perf_counter() > deadline:
                outcome = "total_timeout"
                yield _sse_error(f"Answer took longer than {TOTAL_TIMEOUT:g}s", "upstream_timeout")
                break
        if outcome == "ok" and buffer.strip():
            yield buffer  # anything left that was not a complete event
    except httpx.ReadTimeout:
        outcome = "upstream_stalled"
        yield _sse_error("Upstream stalled mid-stream", "upstream_timeout")
    except httpx.TransportError:
        outcome = "upstream_dropped"
        yield _sse_error("Upstream connection dropped mid-stream", "upstream_error")
    except (GeneratorExit, anyio.get_cancelled_exc_class()):
        outcome = "client_disconnected"
        raise
    finally:
        # A provider that breaks mid-answer counts as a failure for its circuit breaker.
        if breaker is not None and outcome in ("upstream_dropped", "upstream_stalled", "total_timeout"):
            breaker.record_failure()
        # Close the upstream connection no matter how we got here. "shield" stops a
        # cancellation from interrupting the close itself.
        with anyio.CancelScope(shield=True):
            await s.upstream.aclose()
            split = usage_split(s.stats.usage)
            source = "provider"
            if split is None:  # no usage chunk (provider doesn't send it, or the stream broke)
                split, source = (prompt_estimate, s.stats.completion_chars // 4 + 1), "estimated"
            await settle(limiter, res, split[0] + split[1], fields, source)
            # Bill what was generated, even if the client left early: the provider still charged us.
            await record_usage(bill, outcome, split[0], split[1], source, fields)
            # Cache only a COMPLETE answer: not one cut off by a drop, a stall or a client leaving.
            if cache_ctx is not None and cache_ctx[1] is not None and outcome == "ok" and s.stats.finish_reason:
                app_, cache_key, model = cache_ctx
                await _store_in_cache(app_, cache_key, model, fields.get("provider", ""), "".join(s.stats.text),
                                      s.stats.finish_reason, s.stats.usage, fields)
        log_event("request_done", **fields, status=200, outcome=outcome, attempts=attempts,
                  upstream_ms=upstream_ms, first_byte_ms=first_byte_ms, bytes_out=bytes_out,
                  total_ms=ms_since(start))


async def _store_in_cache(app: FastAPI, cache_key: str, model: str, provider: str, content,
                          finish_reason, usage, fields: dict) -> None:
    if not isinstance(content, str) or not finish_reason:
        return
    if len(content) > CACHE_MAX_CHARS:
        log_event("cache_skipped", **fields, reason="too_big", chars=len(content))
        return
    entry = {"content": content, "finish_reason": finish_reason, "model": model, "provider": provider,
             "usage": usage if isinstance(usage, dict) else None}
    try:
        with anyio.CancelScope(shield=True):
            await app.state.cache.put(cache_key, entry)
    except CacheUnavailable:
        log_event("cache_store_failed", **fields)
        return
    log_event("cache_stored", **fields, chars=len(content), ttl_s=CACHE_TTL_S)


async def _serve_from_cache(app: FastAPI, entry: dict, body: dict, key: ApiKey, request_id: str,
                            fields: dict, rl_headers: dict, start: float, stream: bool):
    """Answer from the cache: no token reservation, no provider call, cost $0."""
    fields = {**fields, "provider": "cache", "cache": "hit"}
    headers = {"x-request-id": request_id, **rl_headers,
               "x-tokengate-cache": "hit", "x-tokengate-provider": "cache"}
    bill = Bill(ledger=app.state.ledger, entry_id=uuid.uuid4(), request_id=request_id, key_id=key.id,
                provider="cache", model=str(body["model"]), provider_model=f"cached:{entry.get('provider', '')}")
    await record_usage(bill, "cache_hit", 0, 0, "cache", fields)
    log_event("request_done", **fields, status=200, outcome="cache_hit", attempts=0,
              cached_from=entry.get("provider"), total_ms=ms_since(start))
    if stream:
        wants_usage = bool((body.get("stream_options") or {}).get("include_usage"))
        return StreamingResponse(_replay(entry, wants_usage), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", **headers})
    answer = {
        "id": f"chatcmpl-cache-{uuid.uuid4().hex[:12]}", "object": "chat.completion",
        "created": int(time.time()), "model": entry.get("model"),
        "choices": [{"index": 0, "message": {"role": "assistant", "content": entry["content"]},
                     "finish_reason": entry.get("finish_reason")}],
    }
    if entry.get("usage"):
        answer["usage"] = entry["usage"]
    return JSONResponse(answer, headers=headers)


async def _replay(entry: dict, include_usage: bool):
    """Re-send a cached answer in the same SSE format a provider uses, so clients can't tell."""
    cid, created, model = f"chatcmpl-cache-{uuid.uuid4().hex[:12]}", int(time.time()), entry.get("model")

    def chunk(delta: dict, finish_reason=None) -> bytes:
        obj = {"id": cid, "object": "chat.completion.chunk", "created": created, "model": model,
               "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}]}
        return f"data: {json.dumps(obj)}\n\n".encode()

    yield chunk({"role": "assistant", "content": ""})
    text = entry["content"]
    for i in range(0, len(text), REPLAY_CHUNK_CHARS):
        yield chunk({"content": text[i:i + REPLAY_CHUNK_CHARS]})
    yield chunk({}, entry.get("finish_reason"))
    if include_usage and entry.get("usage"):
        obj = {"id": cid, "object": "chat.completion.chunk", "created": created, "model": model,
               "choices": [], "usage": entry["usage"]}
        yield f"data: {json.dumps(obj)}\n\n".encode()
    yield b"data: [DONE]\n\n"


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
