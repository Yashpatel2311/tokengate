"""Circuit breaker: stop calling a provider that keeps failing, then test it again later.

    CLOSED     normal. Count failures in a row; after `failure_threshold` -> OPEN.
    OPEN       skip this provider completely (fail fast / use the fallback).
               After `open_seconds` -> HALF_OPEN.
    HALF_OPEN  let exactly ONE test request through.
               success -> CLOSED, failure -> OPEN again for another `open_seconds`.

Each gateway instance keeps its own breakers in memory. Every instance learns quickly
on its own, and the breaker keeps working when Redis is down.
"""

import time
from typing import Callable

CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"


class CircuitBreaker:
    def __init__(self, name: str, failure_threshold: int = 5, open_seconds: float = 30.0,
                 clock: Callable[[], float] = time.monotonic,
                 on_change: Callable[[str, str, str, str], None] | None = None):
        self.name = name
        self.failure_threshold = failure_threshold
        self.open_seconds = open_seconds
        self.clock = clock
        self.on_change = on_change
        self.state = CLOSED
        self.failures = 0             # failures in a row
        self.opened_at = 0.0
        self.trial_started_at = None  # when the half-open test request was let through

    def allow(self) -> bool:
        """May we send a request to this provider right now?"""
        now = self.clock()
        if self.state == OPEN:
            if now - self.opened_at < self.open_seconds:
                return False
            self._set(HALF_OPEN, f"{self.open_seconds:g}s cooldown over")
            self.trial_started_at = None
        if self.state == HALF_OPEN:
            # One test request at a time. If that test never reports back (for example the
            # client hung up), allow a new one after another cooldown, so we never get stuck.
            if self.trial_started_at is not None and now - self.trial_started_at < self.open_seconds:
                return False
            self.trial_started_at = now
            return True
        return True

    def record_success(self) -> None:
        self.failures = 0
        self.trial_started_at = None
        if self.state != CLOSED:
            self._set(CLOSED, "test request succeeded")

    def record_failure(self) -> None:
        now = self.clock()
        if self.state == HALF_OPEN:
            self.opened_at = now
            self.trial_started_at = None
            self._set(OPEN, "test request failed")
            return
        self.failures += 1
        if self.state == CLOSED and self.failures >= self.failure_threshold:
            self.opened_at = now
            self._set(OPEN, f"{self.failures} failures in a row")

    def _set(self, new_state: str, reason: str) -> None:
        old = self.state
        self.state = new_state
        if self.on_change is not None and old != new_state:
            self.on_change(self.name, old, new_state, reason)
