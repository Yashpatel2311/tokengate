# TokenGate

[![CI](https://github.com/Yashpatel2311/tokengate/actions/workflows/ci.yml/badge.svg)](https://github.com/Yashpatel2311/tokengate/actions/workflows/ci.yml)

An OpenAI-compatible LLM gateway. Apps send requests to TokenGate instead of calling a model directly. TokenGate checks the API key, enforces per-key request and token limits, retries and fails over when a provider has problems, streams the answer back token by token, answers repeated questions from a cache, records the cost of every request, and caps spending on paid providers.

Built with Python 3.12 and FastAPI, Redis, Postgres, nginx, Prometheus and Docker Compose. 89 tests, with CI on every push.

```python
from openai import OpenAI

client = OpenAI(base_url="http://localhost:8080/v1", api_key="tg_...")   # the only change in your app
for chunk in client.chat.completions.create(model="chat-demo", stream=True,
                                            messages=[{"role": "user", "content": "Say hi"}]):
    print(chunk.choices[0].delta.content or "", end="")
```

## Measured results

Measured on a MacBook (Apple M5) with the whole stack in Docker Compose: 2 gateway instances behind nginx, against a mock model that streams 20 tokens at 50 ms each (about 1 s per answer). Load test with `scripts/load_test.py`, 20 concurrent streaming users.

| Scenario | Throughput | Errors | Latency |
|---|---|---|---|
| Baseline, 30 s | 18.8 req/s | 0% (580 requests) | TTFT p50 10 ms, p95 29 ms, p99 40 ms; total p50 1,060 ms |
| Exact cache hits (temperature 0), 15 s | **711.6 req/s** (38x) | 0% (10,688 requests) | total p50 14 ms, p95 85 ms |
| One gateway stopped mid-run, then restarted | 18.6 req/s | **0%, 0 cut streams** | gateway-b took over; both again after restart |
| Primary model down ~10 s | 18.7 req/s | **0%** | breaker opened, traffic failed over to the backup |
| Redis stopped ~8 s | – | 503 only while Redis was down | recovered by itself when Redis returned |

Throughput equals users ÷ seconds per answer (20 ÷ 1.06 s ≈ 18.9). The model is the bottleneck; the gateway adds about 10 ms before the first token.

Other measurements, each recorded in [DECISIONS.md](DECISIONS.md):

| What | Result |
|---|---|
| Shared rate limit across 2 instances | 20 simultaneous requests, limit 10/min → exactly 10 × 200 and 10 × 429 |
| Token budget refunds | ~525 tokens reserved per request, 39–74 used: ~90% refunded at settlement |
| Client leaves mid-stream | upstream stopped after 26 of 200 chunks: 87% of the generation never paid for |
| Flaky provider (fails twice) | 200 after 3 attempts in 0.23 s |
| Spending cap | at $1.83 spent, a request whose worst case was $0.67 was refused under a $2 cap |
| Duplicate ledger write | `INSERT 0 1`, then `INSERT 0 0`: billed once |
| First request after an instance was stopped | took 39 s with nginx's default 60 s connect timeout; now bounded by `proxy_connect_timeout 2s` |
| CI | tests job ~29 s, full-stack job ~54 s |

## Architecture

```mermaid
flowchart LR
    C[Client / OpenAI SDK] --> N[nginx :8080<br/>round robin]
    N --> A[gateway-a]
    N --> B[gateway-b]
    A & B --> R[(Redis<br/>limits, budgets, cache)]
    A & B --> P[(Postgres<br/>API keys, usage ledger)]
    A & B --> M1[mock-primary :9000]
    A & B --> M2[mock-backup :9001]
    A & B --> O[Ollama on the host]
    A & B -.optional.-> D[DeepSeek]
    PR[Prometheus :9090] -.scrapes.-> A & B
```

What happens to one request, in order:

1. **API key**: SHA-256 hash looked up in Postgres. Unknown or revoked → `401`.
2. **Request limit**: token bucket in Redis, updated by a Lua script so instances can't race each other. Empty → `429` with `Retry-After`.
3. **Validation**: bad body → `400`; `max_tokens` defaults to 512.
4. **Exact cache**: only for `temperature: 0`. A hit is replayed as a normal stream: no model call, $0.
5. **Token budget**: reserve the worst case (prompt estimate + `max_tokens`) from the key's token bucket. Larger than the whole budget → `400`; not enough left → `429`.
6. **Routing**: walk the model's fallback chain, skipping providers whose circuit breaker is open or whose spending cap would be exceeded.
7. **Call and retry**: retry temporary failures (429, 5xx, timeouts, connection errors) **only before the first byte reaches the client**, with full-jitter backoff and a retry budget. A different provider is tried at once.
8. **Stream**: chunks are relayed as they arrive. If the client disconnects, the upstream call is closed.
9. **Settle**: refund the unused part of the reservation using the provider's real token usage, write one ledger row, update metrics.

## Quick start

Needs Docker (Docker Desktop on a Mac). Ollama is optional, and only needed for the `chat` route.

```bash
git clone https://github.com/Yashpatel2311/tokengate.git
cd tokengate
docker compose up -d --build          # 8 services; waits for healthchecks
docker compose exec gateway-a python scripts/create_key.py demo --rpm 60 --tpm 20000
export TOKENGATE_API_KEY=tg_...       # the key printed above (shown only once)

curl -N http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer $TOKENGATE_API_KEY" -H "Content-Type: application/json" \
  -d '{"model":"chat-demo","stream":true,"messages":[{"role":"user","content":"hi"}]}'
```

| URL | What |
|---|---|
| http://localhost:8080/v1/chat/completions | The gateway (through nginx) |
| http://localhost:8080/health/ready | Readiness: Redis, Postgres, each provider's breaker |
| http://localhost:9090 | Prometheus (`/metrics` is blocked at nginx and scraped inside Docker) |
| `curl -X POST localhost:9000/admin/outage/on` | Simulate a primary model outage (`off` to end it) |

Stop with `docker compose down` (data stays in the `pgdata` volume; `down -v` deletes it).

### Models

| `model` | Route | Notes |
|---|---|---|
| `chat` | Ollama (`llama3.2:1b`) → DeepSeek | DeepSeek is added only if `DEEPSEEK_API_KEY` **and** both price variables are set |
| `chat-demo` | mock-primary → mock-backup | Free failover demo |
| `chat-paid-demo` | mock-primary → mock-paid | Spending-cap demo with a made-up, very high price |
| anything else | passed to `UPSTREAM_BASE_URL` (Ollama) | e.g. `llama3.2:1b` |

### Response headers

`x-request-id`, `x-tokengate-instance` (a / b), `x-tokengate-provider`, `x-tokengate-cache` (hit / miss / bypass / unavailable), `x-ratelimit-limit-requests`, `x-ratelimit-remaining-requests`, `x-ratelimit-limit-tokens`, `x-ratelimit-remaining-tokens`, and `retry-after` on 429.

## How the main pieces work

| Piece | Design | Why |
|---|---|---|
| Rate limit | Token bucket per key in Redis, atomic Lua script, uses Redis `TIME` | Bursts allowed, long-run rate enforced, correct across instances |
| Token budget | Reserve worst case → settle with real usage; debt allowed when a stream ran long | You only know the cost at the end; reserving first stops parallel requests overspending |
| Fail modes | Request limit **fails open**, token budget **fails closed** | Briefly unlimited is better than down; money checks must not be skipped |
| Retries | Before the first byte only; full jitter (base 0.2 s, cap 2 s); max 2; retry budget of 10% | After the first byte a retry would splice two answers; jitter and the budget prevent retry storms |
| Timeouts | Connect 5 s, first token 10 s, gap between chunks 30 s, total 120 s | Each one catches a different way a provider can hang |
| Circuit breaker | Per provider: 5 failures in a row → open 30 s → one half-open trial | Users skip a dead provider at once, and it isn't flooded while it recovers |
| Exact cache | SHA-256 of the request (sorted JSON, without `stream`), scoped per API key, 1 h TTL; only complete answers | Exact never returns a wrong answer; per-key scope prevents timing leaks between customers |
| Ledger | One row per request in Postgres, `NUMERIC` cost, primary key is a gateway-made UUID, `ON CONFLICT DO NOTHING` | A retried write never bills twice; the client's request id isn't trusted for billing |
| Spending cap | Before a paid provider: spent + worst case ≤ cap, else skip; ledger unreadable → skip | One request can't jump over the cap |
| Metrics | Built from the same events as the JSON logs; bounded label values | Logs and metrics never disagree; no high-cardinality labels |
| Load balancing | nginx round robin, `proxy_buffering off`, retries only on connect errors | Streams arrive token by token; a POST that reached a gateway is never sent twice |

## Development

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q              # 89 tests; the Redis tests start a real Redis with Testcontainers (Docker must be running)
```

Load test and fault runs (stack running):

```bash
docker compose exec gateway-a python scripts/create_key.py load --rpm 1000000 --tpm 1000000000
TOKENGATE_API_KEY=tg_... python scripts/load_test.py --users 20 --seconds 30
# in another terminal, during the run: docker compose stop gateway-a | stop redis | curl -X POST localhost:9000/admin/outage/on
```

Other scripts: `scripts/race_test.py` (simultaneous requests against the shared limit), `scripts/smoke_test.py`.

### Main settings (environment variables)

| Variable | Default | |
|---|---|---|
| `DEFAULT_MAX_TOKENS` | 512 | Used when the client doesn't set `max_tokens` |
| `MAX_RETRIES`, `BACKOFF_BASE_S`, `BACKOFF_CAP_S`, `RETRY_BUDGET_RATIO` | 2, 0.2, 2, 0.1 | Retries |
| `CONNECT_TIMEOUT_S`, `FIRST_TOKEN_TIMEOUT_S`, `CHUNK_GAP_TIMEOUT_S`, `TOTAL_TIMEOUT_S` | 5, 10, 30, 120 | Timeouts |
| `BREAKER_FAILURES`, `BREAKER_OPEN_S` | 5, 30 | Circuit breakers |
| `RATE_LIMIT_FAIL_MODE`, `TOKEN_BUDGET_FAIL_MODE` | open, closed | Behaviour when Redis is down |
| `CACHE_TTL_S` | 3600 | Exact cache lifetime |
| `DEEPSEEK_API_KEY`, `DEEPSEEK_PRICE_IN_PER_M`, `DEEPSEEK_PRICE_OUT_PER_M`, `DEEPSEEK_SPEND_CAP_USD` | –, –, –, 2 | Optional paid fallback; no default price because prices change |

### Layout

```
gateway/        main.py (request path), auth, ratelimit + lua/, tokens, retry, breaker,
                providers, cache, ledger, pricing, metrics, log
mock_upstream/  fake model with failure scenarios and an outage switch
migrations/     api_keys, token budget, usage_ledger
scripts/        create_key, load_test, race_test, smoke_test
tests/          89 tests
nginx/, prometheus.yml, docker-compose.yml, Dockerfile, .github/workflows/ci.yml
DECISIONS.md    D-01 … D-16: each decision, why, and what was measured
```

## Known limits

- **Breakers and the retry budget are per instance** (in memory). With 2 instances, a dead provider gets up to 10 failed calls before both breakers open. Many instances would need shared state.
- **The spending cap can be exceeded slightly**: requests checked at the same moment can each pass, by up to one worst case per request in flight. A stricter version would reserve money like tokens.
- **Prompt tokens are estimated** (characters ÷ 4 + overhead) for the reservation; settlement uses the provider's real usage when it sends it.
- **DeepSeek failover is implemented but not exercised live** (no API key was used). Failover is demonstrated with the two mock providers.
- **Measurements use a mock model on one laptop.** Real models are slower and less predictable; the numbers show gateway behaviour, not provider performance.
- **Exact cache only**: no semantic matching, on purpose.
- Not production-hardened: no TLS, no admin API for keys (a script is used), single region.
