"""Retry rules for upstream calls.

- Only retry BEFORE the first byte reaches the client (the caller decides that).
- Only retry failures that might succeed a moment later (RETRYABLE_STATUS).
- Wait a random time between attempts ("full jitter"), so many clients that failed
  together do not all retry at the same instant.
- A retry budget stops retries from multiplying load when the provider is struggling.
"""

import random

# 429 = slow down, 5xx = provider-side trouble. 4xx like 400/401/404 will fail again: never retry.
RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


def backoff_delay(attempt: int, base: float, cap: float, retry_after: float | None = None) -> float | None:
    """Seconds to wait before the next attempt, or None if we should not retry.

    attempt=1 means "the first call just failed". Full jitter:
        wait = random between 0 and min(cap, base * 2^(attempt-1))
    If the provider told us how long to wait (Retry-After) we use that, unless it is
    longer than `cap`; then retrying inside this request makes no sense.
    """
    if retry_after is not None:
        return retry_after if retry_after <= cap else None
    return random.uniform(0, min(cap, base * 2 ** (attempt - 1)))


def parse_retry_after(value: str | None) -> float | None:
    """Retry-After in seconds. (The HTTP-date form is ignored.)"""
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:
        return None
    return seconds if seconds >= 0 else None


class RetryBudget:
    """Retries may be at most `ratio` of requests (plus a small starting allowance).

    Every request deposits `ratio` tokens; every retry spends 1 token.
    With ratio=0.1: 100 requests earn 10 retries. When the provider is down and
    every request fails, this caps extra load at about +10% instead of +200%.

    It lives in each gateway instance's memory (not Redis): each instance protects
    its own outgoing traffic, and it keeps working even if Redis is down.
    """

    def __init__(self, ratio: float = 0.1, initial: float = 10.0, max_tokens: float = 10.0):
        self.ratio = ratio
        self.max_tokens = max_tokens
        self.tokens = min(initial, max_tokens)

    def on_request(self) -> None:
        self.tokens = min(self.max_tokens, self.tokens + self.ratio)

    def try_spend(self) -> bool:
        if self.tokens >= 1:
            self.tokens -= 1
            return True
        return False
