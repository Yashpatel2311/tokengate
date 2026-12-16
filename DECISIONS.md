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
