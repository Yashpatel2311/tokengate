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
