"""Exact cache for temperature-0 requests (FakeCache in tests/helpers.py stands in for Redis)."""

import json

import httpx
import pytest

from gateway.cache import is_cacheable, make_cache_key
from gateway.main import app as gateway_app
from helpers import MSG, URL, FakeCache, sse_events
from mock_upstream import server as mock_server

pytestmark = pytest.mark.anyio

ASK = {"model": "mock", "messages": MSG, "max_tokens": 3, "temperature": 0}


def stream_text(text: str) -> str:
    out = []
    for event in sse_events(text):
        payload = event.removeprefix("data: ")
        if payload == "[DONE]":
            continue
        for choice in json.loads(payload).get("choices", []):
            out.append(choice["delta"].get("content") or "")
    return "".join(out)


def test_only_explicit_temperature_zero_is_cacheable():
    assert is_cacheable({"temperature": 0})
    assert is_cacheable({"temperature": 0.0})
    assert not is_cacheable({})                      # OpenAI's default temperature is 1
    assert not is_cacheable({"temperature": 0.7})
    assert not is_cacheable({"temperature": 0, "n": 3})
    assert not is_cacheable({"temperature": False})  # not a number


def test_cache_key_covers_what_shapes_the_answer():
    base = make_cache_key(1, ASK)
    assert make_cache_key(1, {**ASK, "stream": True}) == base        # same words either way
    assert make_cache_key(1, dict(reversed(list(ASK.items())))) == base  # key order doesn't matter
    assert make_cache_key(2, ASK) != base                            # another API key
    assert make_cache_key(1, {**ASK, "max_tokens": 4}) != base
    assert make_cache_key(1, {**ASK, "messages": [{"role": "user", "content": "hi!"}]}) != base


async def test_second_identical_request_is_answered_from_the_cache(client):
    first = await client.post(URL, json=ASK)
    second = await client.post(URL, json=ASK)
    assert first.headers["x-tokengate-cache"] == "miss"
    assert second.headers["x-tokengate-cache"] == "hit"
    assert second.headers["x-tokengate-provider"] == "cache"
    assert mock_server.CALLS == ["mock"]  # the model was called once
    assert second.json()["choices"][0]["message"]["content"] == first.json()["choices"][0]["message"]["content"]


async def test_cached_stream_replays_the_same_words(client):
    first = await client.post(URL, json={**ASK, "stream": True})
    second = await client.post(URL, json={**ASK, "stream": True})
    assert second.headers["x-tokengate-cache"] == "hit"
    assert stream_text(second.text) == stream_text(first.text) != ""
    assert sse_events(second.text)[-1] == "data: [DONE]"
    assert mock_server.CALLS == ["mock"]


async def test_a_streamed_answer_also_serves_a_non_stream_request(client):
    await client.post(URL, json={**ASK, "stream": True})
    r = await client.post(URL, json=ASK)
    assert r.headers["x-tokengate-cache"] == "hit"
    assert r.json()["choices"][0]["message"]["content"] == "Hello from the"


async def test_cached_stream_sends_usage_only_when_asked(client):
    await client.post(URL, json=ASK)
    plain = await client.post(URL, json={**ASK, "stream": True})
    with_usage = await client.post(URL, json={**ASK, "stream": True, "stream_options": {"include_usage": True}})
    assert '"usage"' not in plain.text
    assert '"usage"' in with_usage.text


async def test_other_temperatures_always_call_the_model(client):
    for _ in range(2):
        r = await client.post(URL, json={**ASK, "temperature": 0.7})
        assert r.headers["x-tokengate-cache"] == "bypass"
    assert mock_server.CALLS == ["mock", "mock"]


async def test_hit_uses_no_token_budget_and_is_billed_zero(client):
    await client.post(URL, json=ASK)
    limiter = gateway_app.state.limiter
    takes_before = list(limiter.takes)
    await client.post(URL, json=ASK)
    new_takes = limiter.takes[len(takes_before):]
    assert [b for b, _ in new_takes] == ["rl:req:1"]  # request count only, no rl:tok reservation
    hit_rows = [r for r in gateway_app.state.ledger.rows.values() if r.provider == "cache"]
    assert len(hit_rows) == 1 and hit_rows[0].cost_usd == 0 and hit_rows[0].outcome == "cache_hit"


async def test_failed_answers_are_not_cached(client):
    await client.post(URL, json={**ASK, "model": "mock-500"})
    assert gateway_app.state.cache.entries == {}


async def test_answer_cut_off_mid_stream_is_not_cached(client):
    # Let the mock's "connection cut" reach the gateway as a broken stream, not as a test crash.
    gateway_app.state.http = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=mock_server.app, raise_app_exceptions=False), base_url="http://mock/v1")
    for _ in range(2):
        await client.post(URL, json={**ASK, "model": "mock-drop", "max_tokens": 10, "stream": True})
    assert gateway_app.state.cache.entries == {}
    assert mock_server.CALLS == ["mock-drop", "mock-drop"]  # no hit: both went to the model


async def test_cache_down_still_answers_from_the_model(client):
    gateway_app.state.cache = FakeCache(down=True)
    r = await client.post(URL, json=ASK)
    assert r.status_code == 200
    assert r.headers["x-tokengate-cache"] == "unavailable"
    assert r.headers["x-tokengate-provider"] == "default"
