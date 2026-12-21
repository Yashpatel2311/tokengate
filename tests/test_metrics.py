"""Prometheus metrics. The registry lives for the whole test run, so each test
compares numbers before and after (a delta) instead of expecting exact totals."""

import pytest

from gateway import metrics
from gateway.log import log_event
from helpers import MSG, URL

pytestmark = pytest.mark.anyio


def value(name: str, **labels) -> float:
    return metrics.REGISTRY.get_sample_value(name, labels) or 0.0


async def test_metrics_page_is_prometheus_text(client):
    r = await client.get("/metrics")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/plain")
    assert "# TYPE tokengate_requests_total counter" in r.text


async def test_each_finished_request_is_counted_with_its_result(client):
    ok = dict(model="other", provider="default", status="200", outcome="ok", cache="bypass")
    bad = dict(model="none", provider="none", status="401", outcome="invalid_api_key", cache="none")
    before_ok, before_bad = value("tokengate_requests_total", **ok), value("tokengate_requests_total", **bad)
    await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 3})
    await client.post(URL, json={"model": "mock", "messages": MSG}, headers={"Authorization": "Bearer nope"})
    assert value("tokengate_requests_total", **ok) == before_ok + 1
    assert value("tokengate_requests_total", **bad) == before_bad + 1


async def test_cache_hits_are_counted(client):
    ask = {"model": "mock", "messages": MSG, "max_tokens": 3, "temperature": 0}
    labels = dict(model="other", provider="cache", status="200", outcome="cache_hit", cache="hit")
    before = value("tokengate_requests_total", **labels)
    await client.post(URL, json=ask)
    await client.post(URL, json=ask)
    assert value("tokengate_requests_total", **labels) == before + 1


async def test_stream_records_time_to_first_token(client):
    before = value("tokengate_time_to_first_token_seconds_count", provider="default")
    await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 3, "stream": True})
    assert value("tokengate_time_to_first_token_seconds_count", provider="default") == before + 1


async def test_tokens_come_from_the_ledger_rows(client):
    before = value("tokengate_tokens_total", provider="default", kind="completion")
    await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 4})
    assert value("tokengate_tokens_total", provider="default", kind="completion") == before + 4


async def test_retries_are_counted(client):
    before = value("tokengate_upstream_retries_total", provider="default", reason="upstream_error")
    await client.post(URL, json={"model": "mock-500", "messages": MSG, "max_tokens": 3})
    assert value("tokengate_upstream_retries_total", provider="default", reason="upstream_error") == before + 2


def test_unknown_model_names_do_not_create_new_series():
    before = value("tokengate_requests_total", model="other", provider="none", status="400", outcome="x", cache="none")
    log_event("request_done", model="some-random-name-123", status=400, outcome="x")
    after = value("tokengate_requests_total", model="other", provider="none", status="400", outcome="x", cache="none")
    assert after == before + 1  # counted as "other", not as a new label value


def test_breaker_state_is_a_number():
    log_event("breaker_state", provider="p9", old="closed", new="open", reason="test")
    assert value("tokengate_breaker_state", provider="p9") == 2
    log_event("breaker_state", provider="p9", old="open", new="half_open", reason="test")
    assert value("tokengate_breaker_state", provider="p9") == 1
