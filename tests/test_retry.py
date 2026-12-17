"""Unit tests for the retry rules (no network, no Docker)."""

from gateway.retry import RETRYABLE_STATUS, RetryBudget, backoff_delay, parse_retry_after


def test_full_jitter_stays_inside_the_window():
    for attempt, window in [(1, 0.2), (2, 0.4), (3, 0.8), (6, 2.0)]:  # 0.2 * 2^5 = 6.4, capped at 2
        waits = [backoff_delay(attempt, base=0.2, cap=2.0) for _ in range(200)]
        assert all(0 <= w <= window for w in waits)
        assert max(waits) > window / 2  # random, so it really spreads out


def test_retry_after_is_used_when_short_and_refused_when_long():
    assert backoff_delay(1, base=0.2, cap=2.0, retry_after=1.5) == 1.5
    assert backoff_delay(1, base=0.2, cap=2.0, retry_after=30) is None


def test_parse_retry_after():
    assert parse_retry_after("3") == 3.0
    assert parse_retry_after(None) is None
    assert parse_retry_after("Wed, 21 Oct 2026 07:28:00 GMT") is None


def test_only_temporary_failures_are_retryable():
    assert {429, 500, 502, 503, 504} == set(RETRYABLE_STATUS)
    assert 400 not in RETRYABLE_STATUS and 401 not in RETRYABLE_STATUS


def test_retry_budget_allows_about_ten_percent():
    budget = RetryBudget(ratio=0.1, initial=0)
    for _ in range(25):          # 25 requests x 0.1 = 2.5 tokens
        budget.on_request()
    assert budget.try_spend()    # retry 1
    assert budget.try_spend()    # retry 2
    assert not budget.try_spend()  # only 0.5 left


def test_retry_budget_never_grows_past_its_cap():
    budget = RetryBudget(ratio=0.1, initial=10, max_tokens=10)
    for _ in range(1000):
        budget.on_request()
    spent = sum(budget.try_spend() for _ in range(50))
    assert spent == 10
