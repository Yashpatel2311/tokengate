"""Usage ledger and spending caps.

These tests use FakeLedger (tests/helpers.py), which behaves like the real table:
one row per entry_id, and a second write of the same entry is ignored.
The real SQL (ON CONFLICT DO NOTHING) is checked by hand against Postgres.
"""

import uuid
from decimal import Decimal

import pytest

from gateway import main as gateway_main
from gateway import pricing
from gateway.main import Bill, app as gateway_app, record_usage
from helpers import MSG, URL, FakeLedger
from mock_upstream import server as mock_server

pytestmark = pytest.mark.anyio

PAID = pricing.Price(Decimal("10000"), Decimal("30000"))  # $ per 1M tokens: made up, very high


def rows():
    return list(gateway_app.state.ledger.rows.values())


def make_p2_paid(monkeypatch, cap="2", spent="0"):
    monkeypatch.setitem(pricing.PRICES, "p2", PAID)
    monkeypatch.setitem(pricing.SPEND_CAPS, "p2", Decimal(cap))
    gateway_app.state.ledger = FakeLedger(spent={"p2": Decimal(spent)})


def test_cost_is_tokens_times_price_per_million(monkeypatch):
    monkeypatch.setitem(pricing.PRICES, "x", PAID)
    # 7 prompt tokens * $10,000/1M + 20 completion tokens * $30,000/1M = 0.07 + 0.60
    assert pricing.cost_usd("x", 7, 20) == Decimal("0.670000")
    assert pricing.cost_usd("not-priced", 7, 20) is None


async def test_answer_writes_one_ledger_row(client):
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 200
    [row] = rows()
    assert row.request_id == r.headers["x-request-id"]
    assert (row.provider, row.model, row.outcome) == ("default", "mock", "ok")
    assert (row.prompt_tokens, row.completion_tokens, row.usage_source) == (1, 3, "provider")
    assert row.cost_usd == Decimal("0")


async def test_stream_writes_its_row_when_the_stream_ends(client):
    r = await client.post(URL, json={"model": "mock", "messages": MSG, "stream": True, "max_tokens": 4})
    assert r.status_code == 200
    [row] = rows()
    assert (row.completion_tokens, row.usage_source, row.outcome) == (4, "provider", "ok")


async def test_failed_request_writes_no_row(client):
    r = await client.post(URL, json={"model": "mock-500", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 500
    assert rows() == []


async def test_writing_the_same_entry_twice_keeps_one_row(client):
    ledger = gateway_app.state.ledger
    bill = Bill(ledger=ledger, entry_id=uuid.uuid4(), request_id="req-1", key_id=1,
                provider="p1", model="m", provider_model="m")
    await record_usage(bill, "ok", 5, 5, "provider", {})
    await record_usage(bill, "ok", 5, 5, "provider", {})  # e.g. a retried INSERT
    assert ledger.write_calls == 2
    assert len(rows()) == 1


async def test_paid_provider_is_billed_at_its_price(client, monkeypatch):
    make_p2_paid(monkeypatch)
    r = await client.post(URL, json={"model": "chain-test", "messages": MSG, "max_tokens": 3})
    assert r.headers["x-tokengate-provider"] == "p2"
    [row] = rows()
    assert row.provider == "p2"
    assert row.cost_usd == pricing.cost_usd("p2", row.prompt_tokens, row.completion_tokens) > 0


async def test_provider_over_its_cap_is_skipped(client, monkeypatch):
    make_p2_paid(monkeypatch, cap="2", spent="1.99")
    r = await client.post(URL, json={"model": "chain-test", "messages": MSG, "max_tokens": 3})
    # p1 fails, p2 would cost more than the 1 cent left, so it is never called.
    assert r.status_code == 500
    assert mock_server.CALLS == ["mock-500"]
    assert rows() == []


async def test_cap_counts_the_worst_case_not_just_what_was_spent(client, monkeypatch):
    make_p2_paid(monkeypatch, cap="2", spent="1.50")  # 50 cents left
    monkeypatch.setattr(gateway_main, "ROUTES", {"paid-only": [("p2", "mock")]})
    # max_tokens 100 could cost 100 * $30,000/1M = $3.00: more than what is left.
    r = await client.post(URL, json={"model": "paid-only", "messages": MSG, "max_tokens": 100})
    assert r.status_code == 503
    assert "spending cap" in r.json()["error"]["message"]
    # A small request still fits: 3 * $0.03 = $0.09 (+ prompt) < $0.50.
    r = await client.post(URL, json={"model": "paid-only", "messages": MSG, "max_tokens": 3})
    assert r.status_code == 200


async def test_ledger_down_paid_provider_is_not_used_but_free_one_still_answers(client, monkeypatch):
    make_p2_paid(monkeypatch)
    gateway_app.state.ledger = FakeLedger(down=True)
    monkeypatch.setattr(gateway_main, "ROUTES", {"paid-then-free": [("p2", "mock"), ("p1", "mock")]})
    r = await client.post(URL, json={"model": "paid-then-free", "messages": MSG, "max_tokens": 3})
    # Can't check the spending, so the paid provider is skipped (fail closed: it's money).
    # The free provider answers, and the failed ledger write does not break the answer.
    assert r.status_code == 200
    assert r.headers["x-tokengate-provider"] == "p1"
