"""Prometheus metrics at GET /metrics.

Prometheus visits /metrics every few seconds ("scrapes" it) and keeps the numbers over
time, so you can ask: requests per second? how many 429s? p95 time to first token?

The numbers are fed by the gateway's log events (gateway/log.py calls on_event for every
event). So every metric matches a log line you can search for.

Label values are always from a small, fixed set. Never put request ids, key ids or
free text in a label: every new value creates a new time series, and Prometheus slows
down (this is called "high cardinality"). That's why an unknown model name becomes "other".
"""

from decimal import Decimal

from prometheus_client import (CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge, Histogram,
                               generate_latest)

REGISTRY = CollectorRegistry()
_SECONDS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120)

REQUESTS = Counter("tokengate_requests", "Finished requests by result",
                   ["model", "provider", "status", "outcome", "cache"], registry=REGISTRY)
DURATION = Histogram("tokengate_request_duration_seconds", "Whole request, first byte in to last byte out",
                     ["stream", "cache"], buckets=_SECONDS, registry=REGISTRY)
TTFT = Histogram("tokengate_time_to_first_token_seconds", "Streams: time until the first byte reached the client",
                 ["provider"], buckets=_SECONDS, registry=REGISTRY)
TOKENS = Counter("tokengate_tokens", "Tokens recorded in the ledger", ["provider", "kind"], registry=REGISTRY)
COST = Counter("tokengate_cost_usd", "Dollars recorded in the ledger", ["provider"], registry=REGISTRY)
RETRIES = Counter("tokengate_upstream_retries", "Retries of the same provider", ["provider", "reason"],
                  registry=REGISTRY)
FAILOVERS = Counter("tokengate_failovers", "Switches to the next provider in a route", ["provider", "reason"],
                    registry=REGISTRY)
SKIPPED = Counter("tokengate_provider_skipped", "Providers skipped without a call (breaker open, spending cap)",
                  ["provider", "reason"], registry=REGISTRY)
BREAKER = Gauge("tokengate_breaker_state", "Circuit breaker: 0 closed, 1 half-open, 2 open", ["provider"],
                registry=REGISTRY)
DEPENDENCY_ERRORS = Counter("tokengate_dependency_errors", "Times Redis or Postgres could not be used",
                            ["dependency", "what"], registry=REGISTRY)

_BREAKER_VALUE = {"closed": 0, "half_open": 1, "open": 2}
_known_models: set = set()

# Log events that mean "Redis/Postgres was down", and which one.
_DEPENDENCY_EVENTS = {
    "rate_limiter_unavailable": "redis", "token_budget_unavailable": "redis", "token_settle_failed": "redis",
    "cache_unavailable": "redis", "cache_store_failed": "redis", "ledger_write_failed": "postgres",
}
_DEPENDENCY_OUTCOMES = {  # requests refused because a dependency was down (fail closed)
    "key_store_unavailable": "postgres", "rate_limiter_unavailable": "redis", "token_budget_unavailable": "redis",
}


def set_known_models(names) -> None:
    _known_models.clear()
    _known_models.update(names)


def _model_label(model) -> str:
    if model is None:
        return "none"
    return model if model in _known_models else "other"


def on_event(event: str, f: dict) -> None:
    provider = str(f.get("provider") or "none")
    if event == "request_done":
        cache = str(f.get("cache") or "none")
        outcome = str(f.get("outcome") or "unknown")
        REQUESTS.labels(_model_label(f.get("model")), provider, str(f.get("status")), outcome, cache).inc()
        if f.get("total_ms") is not None:
            DURATION.labels(str(bool(f.get("stream"))).lower(), cache).observe(f["total_ms"] / 1000)
        if f.get("first_byte_ms") is not None:
            TTFT.labels(provider).observe(f["first_byte_ms"] / 1000)
        if outcome in _DEPENDENCY_OUTCOMES:
            DEPENDENCY_ERRORS.labels(_DEPENDENCY_OUTCOMES[outcome], outcome).inc()
    elif event == "ledger_written" or event == "ledger_write_failed":
        row = f.get("row") or f  # a failed write carries the whole row
        TOKENS.labels(provider, "prompt").inc(int(row.get("prompt_tokens") or 0))
        TOKENS.labels(provider, "completion").inc(int(row.get("completion_tokens") or 0))
        COST.labels(provider).inc(float(Decimal(str(row.get("cost_usd") or 0))))
    elif event == "upstream_retry":
        RETRIES.labels(provider, str(f.get("reason"))).inc()
    elif event == "provider_failover":
        FAILOVERS.labels(provider, str(f.get("reason"))).inc()
    elif event == "provider_skipped":
        SKIPPED.labels(provider, str(f.get("reason"))).inc()
        if f.get("reason") == "ledger_unavailable":
            DEPENDENCY_ERRORS.labels("postgres", "ledger_unavailable").inc()
    elif event == "breaker_state":
        BREAKER.labels(provider).set(_BREAKER_VALUE.get(str(f.get("new")), 0))
    if event in _DEPENDENCY_EVENTS:
        DEPENDENCY_ERRORS.labels(_DEPENDENCY_EVENTS[event], event).inc()


def render() -> tuple[bytes, str]:
    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST
