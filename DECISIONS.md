# Decisions

Short records of design choices: what was decided, why, and what was measured.

## D-01 · Language and framework · 2026-12-12
**Decision:** Python + FastAPI.
**Why:** I already know FastAPI well, which lets me spend the time on gateway behaviour instead of learning a new stack.

## D-02 · Upstream timeouts · 2026-12-12
**Decision:** connect timeout 5 s, maximum gap between streamed chunks 60 s.
**Why:** temporary values; to be tuned once retries and failover exist.

## D-03 · Error behaviour · 2026-12-13
- Missing `model` or `messages` → 400, rejected at the gateway; the upstream is never called.
- Unknown model → 404 from Ollama, passed through unchanged.
- Upstream unreachable → 502 "Upstream is unreachable".
- Known gap: 400 and 502 responses do not include `x-request-id` yet.

## Measurements
Setup: llama3.2:1b on Ollama, Apple M5, everything local.

| What | Value |
|---|---|
| Time to first token, cold start (first request after Ollama starts) | ~896 ms |
| Time to first token, warm | 16–36 ms |
| "Say hi": prompt / completion tokens | 27 / 3 |

## D-04 · Client disconnect and mid-stream failures · 2026-12-13
**Decision:** always close the upstream stream when the response ends, and shield the close from cancellation.
**Measured:** client left after 26 of 200 mock chunks → upstream stopped at 26 (87% of generation saved).
**Mid-stream drop:** after the first byte the status is already 200, so the gateway sends an SSE error event instead of retrying.

## D-05 · Testing approach · 2026-12-13
**Decision:** run the gateway and the mock in memory with httpx.ASGITransport.
**Why:** 8 tests run in 0.1 s with no ports, Ollama or Docker; Testcontainers will be added once Redis is involved.

## D-06 · API keys · 2026-12-14
**Decision:** store only a SHA-256 hash of each key; show the key once at creation.
**Why:** keys are long random strings, so a fast hash is safe and cheap per request; a database leak does not leak usable keys.

## D-07 · Request rate limit · 2026-12-14
**Decision:** token bucket per key in Redis, updated by one Lua script; capacity = requests per minute, refill = rpm / 60 per second.
**Measured:** 20 simultaneous requests across 2 gateway instances on a 10 rpm key → exactly 10 × 200 and 10 × 429.
**Measured:** 50 concurrent takes on a bucket of 10 against real Redis (Testcontainers) → exactly 10 allowed.
**Redis down:** fail open by default for the request limit (`RATE_LIMIT_FAIL_MODE=open`); a short outage should not take the gateway down. Revisit for the token budget, where overspending costs money.

## D-08 · Token budget · 2026-12-15
**Decision:** a second token bucket per key (tokens per minute). Before the call, reserve prompt estimate (chars/4) + max_tokens; after the call, refund or charge the difference using the provider's usage numbers.
**Defaults:** if the client sends no max_tokens, the gateway sets 512 so every request has a known worst case. A request whose worst case exceeds the whole budget gets 400, not 429, because waiting would never help.
**Streams:** the gateway adds stream_options.include_usage to read real usage, and hides that extra chunk from clients that did not ask for it. Falls back to a chars/4 estimate if usage is missing.
**Redis down:** token budget fails closed (503); overspending costs money. The request limit still fails open.
**Measured (mock, 300 tpm key):** reserved 257, used 251, refunded 6; the next request got 429 with retry-after 37 s.
**Measured (Ollama llama3.2:1b):** Ollama sends usage in streams (usage_source = provider). Smoke test with no max_tokens: reserved 524-529, used 39-74, about 90% refunded.
**Trade-off:** a large default max_tokens is safe but holds budget while requests run, so fewer requests fit at once. Clients should send a realistic max_tokens.

## D-09 · Timeouts and retries · 2026-12-16
**Decision:** retry only before the first byte reaches the client. For streams, the gateway waits for the first real event before sending 200, so a slow or broken start is still retryable.
**What is retried:** 429, 500, 502, 503, 504, connection errors and timeouts. Never 400/401/404. A Retry-After longer than 2 s is not retried inside the request; the 429 goes back to the client.
**How:** at most 2 retries, full jitter backoff (random wait in 0–0.2 s, then 0–0.4 s, capped at 2 s).
**Retry budget:** per instance, in memory; each request earns 0.1 retry, so retries stay near 10% of traffic and cannot multiply load during an outage. Kept out of Redis so it still works when Redis is down.
**Timeouts:** connect 5 s, first token 10 s, gap between chunks 30 s, whole answer 120 s.
**Measured (mock):** mock-flaky → 200 in 0.23 s after 3 attempts (waits 143 ms, 41 ms). mock-400 → 1 attempt. mock-slow-first with a 2 s first-token timeout → 504 in 6.3 s after 3 attempts; the client never saw a half answer.

## D-10 · Circuit breakers and failover · 2026-12-17
**Decision:** one circuit breaker per provider, per gateway instance, in memory. Opens after 5 failures in a row, stays open 30 s, then lets one test request through (half-open): success closes it, failure opens it again.
**Routes:** a model name can be a fallback chain ("chat" = Ollama then DeepSeek). Failing over to a different provider happens at once and does not use the retry budget; retrying the same provider uses jittered backoff and the budget. A 400 never fails over.
**What counts as a failure:** 429, 5xx, timeouts, connection errors, and streams that break mid-answer. A 400 counts as a success (the provider is up).
**Readiness:** /health/ready is 503 when Redis or Postgres is down or every provider's breaker is open.
**Measured (two mocks, 15 s cooldown):** during an outage on the primary, 8 of 8 requests returned 200 from the backup; the primary received only 5 calls before its breaker opened, then none. After the outage ended and the cooldown passed, one test request closed the breaker and traffic returned to the primary.
**Without a DeepSeek key:** the "chat" route has only Ollama, so an Ollama outage returns 502 after 3 attempts.

## D-11 · Usage ledger and spending cap · 2026-12-19
**Decision:** one Postgres row per answered request (usage_ledger): key, provider, prompt and completion tokens, cost in USD as NUMERIC(12,6). Prices are $ per 1M tokens, kept as Decimal.
**Idempotency:** the primary key is entry_id, a UUID made by the gateway once per request, not the client's x-request-id (a client could reuse that id to avoid being billed). Writes are retried up to 3 times with INSERT ... ON CONFLICT (entry_id) DO NOTHING, so a retried write never bills twice.
**Cap:** before calling a paid provider, the gateway checks spent + worst case (prompt estimate + full max_tokens at its price) <= cap. Over the cap, the provider is skipped; if no provider is left, 503. If the ledger can't be read, paid providers are skipped (fail closed); free ones still answer. A failed ledger write never breaks the answer; the full row is logged as ledger_write_failed.
**Known limit:** requests checked at the same moment can each pass, so spending can go over the cap by about one worst case per request in flight.
**Measured (mock-paid, made-up price $10,000 / $30,000 per 1M):** with max_tokens 20, requests 1-3 cost $0.61 each; request 4 was refused (spent $1.83 + worst case $0.67 > $2). Writing the same entry_id twice gave INSERT 0 1, then INSERT 0 0.
**DeepSeek:** used only if DEEPSEEK_API_KEY and both price variables are set; there is no default price, because prices change.

## D-12 · Exact cache · 2026-12-19
**Decision:** cache answers in Redis only when the client sends temperature 0 (and n = 1). The key is SHA-256 of the request with sorted JSON keys, without stream/stream_options/user, scoped per API key: cache:v1:<key id>:<hash>. Entries expire after 1 hour (CACHE_TTL_S).
**Why exact, not semantic:** a semantic cache can return an answer to a different question. Exact matching is never wrong; it just hits less often.
**Why per key:** a shared cache would let one customer learn, by timing, that another customer asked the same question.
**What is stored:** only complete answers (the provider sent a finish_reason). Streams that broke, stalled or were left by the client are never stored. Answers over 64,000 characters are not stored.
**On a hit:** no token reservation, no provider call; the answer is replayed in the same SSE or JSON format, with x-tokengate-cache: hit and x-tokengate-provider: cache. A ledger row is written with provider "cache" and cost 0. The request still counts toward the requests-per-minute limit.
**Order:** the cache is checked before the token budget, so a hit needs no reservation.
**Redis down:** treated as a miss (the cache only saves time). In practice the token budget fails closed first, so the request gets 503 anyway.
**Measured (mocks):** miss 52 ms, hit 4 ms; temperature 0.7 always reached the model.

## D-13 · Metrics · 2026-12-20
**Decision:** GET /metrics in Prometheus format (prometheus-client). Metrics are fed by the same events as the JSON logs (log.add_listener), so every number matches searchable log lines and no request path needed extra code.
**What:** requests by model/provider/status/outcome/cache; request duration and time-to-first-token histograms; tokens and cost from ledger rows; retries, failovers and skipped providers by reason; breaker state as a gauge; Redis/Postgres errors.
**Cardinality:** label values come from small fixed sets. Unknown model names become "other"; request ids and key ids are never labels (they stay in the logs).
**Safety:** a failing metrics listener can never break a request (errors are caught and printed).
**Exposure:** /metrics has no auth, so it must not be public; nginx will block it from outside.
**Prometheus:** runs in Docker Compose (prom/prometheus:v3.13.0), scraping host.docker.internal:8080 every 5 s.

## D-14 · Two instances behind nginx, everything in Docker Compose · 2026-12-22
**Decision:** one image (python:3.12-slim, non-root user) runs gateway-a, gateway-b and both mocks. nginx (1.27-alpine) is the only public entry on :8080 and balances round robin. `docker compose up -d --build` starts all 8 services; healthchecks make nginx wait until both gateways answer /health/live.
**Shared vs per instance:** rate limits, token budgets, the cache (Redis) and keys and the ledger (Postgres) are shared, so limits hold across instances. Circuit breakers and the retry budget are per instance (in memory): during an outage each instance needs its own 5 failures before its breaker opens.
**nginx:** proxy_buffering off so streams arrive token by token; proxy_read_timeout 130 s (above the gateway's 120 s total); proxy_next_upstream only on connect errors/timeouts, so a POST that reached a gateway is never sent twice; /metrics returns 404 from outside, and Prometheus scrapes each instance inside Docker.
**Visibility:** every response carries x-tokengate-instance (a or b), added by a plain ASGI middleware so streaming and disconnect handling are untouched.
**Fresh setup:** on an empty database, Postgres runs migrations/*.sql once from docker-entrypoint-initdb.d.
**Measured:** round robin a/b/a/b; 20 requests at once with a 10/min key through nginx gave 10 × 200 and 10 × 429 across both instances; with gateway-a stopped, every request still returned 200 from gateway-b.

## D-16 · Load test and fault runs · 2026-12-25
**Tool:** scripts/load_test.py (Python, httpx): N users each send streaming requests back to back through nginx; records status, TTFT, total time, whether [DONE] arrived, and the instance. k6 was not used, to avoid depending on an SSE extension.
**Setup:** Docker Compose stack on a MacBook (Apple M5), 2 gateways behind nginx, model chat-demo (mock: 50 ms per chunk, 20 tokens, so about 1 s per answer), key with a very high limit.
**Baseline (20 users, 30 s):** 580 requests, 18.8 req/s, 0% errors; TTFT p50 10 ms / p95 29 ms / p99 40 ms; total p50 1,060 ms / p95 1,092 ms; split a 290 / b 290. Throughput matches users / seconds per request (20 / 1.06 s = 18.9): the model is the bottleneck; the gateway adds about 10 ms before the first token.
**Cache (temperature 0, 20 users, 15 s):** 10,688 requests, 711.6 req/s (38x the baseline), 0% errors, total p50 14 ms / p95 85 ms.
**Gateway-a stopped mid-run (docker compose stop), then restarted:** 763 requests, 0% errors, 0 cut streams (a 180 / b 583). A graceful stop lets in-flight streams finish while nginx sends new requests to gateway-b. A crash (docker kill) would give no such warning.
**Model outage (mock-primary down about 10 s):** 580 requests, 0% errors; breakers and failover moved traffic to mock-backup. A small dip (90 instead of 100 per 5 s) while the first requests tried the primary before its breaker opened.
**Redis stopped about 8 s:** 503 only while Redis was down (token budget fails closed; each refusal took about 1 ms, so the script retried quickly and the count of 2,533 is inflated); back to 100% ok as soon as Redis returned, with no restart.
