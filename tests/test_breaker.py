"""Unit tests for the circuit breaker state machine, with a fake clock (no waiting)."""

from gateway.breaker import CLOSED, HALF_OPEN, OPEN, CircuitBreaker


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def make(threshold=3, open_seconds=30):
    clock = FakeClock()
    changes = []
    breaker = CircuitBreaker("p", failure_threshold=threshold, open_seconds=open_seconds, clock=clock,
                             on_change=lambda name, old, new, why: changes.append((old, new)))
    return breaker, clock, changes


def test_opens_after_threshold_failures_in_a_row():
    b, _, changes = make(threshold=3)
    for _ in range(2):
        b.record_failure()
    assert b.state == CLOSED and b.allow()
    b.record_failure()
    assert b.state == OPEN
    assert not b.allow()
    assert changes == [(CLOSED, OPEN)]


def test_a_success_resets_the_count():
    b, _, _ = make(threshold=3)
    b.record_failure()
    b.record_failure()
    b.record_success()
    b.record_failure()
    b.record_failure()
    assert b.state == CLOSED  # only 2 in a row since the success


def test_half_open_after_cooldown_lets_exactly_one_request_through():
    b, clock, _ = make(threshold=1, open_seconds=30)
    b.record_failure()
    clock.now += 29
    assert not b.allow()      # still cooling down
    clock.now += 2
    assert b.allow()          # the one test request
    assert b.state == HALF_OPEN
    assert not b.allow()      # a second request must wait for the test's result


def test_successful_test_request_closes_the_breaker():
    b, clock, changes = make(threshold=1)
    b.record_failure()
    clock.now += 31
    assert b.allow()
    b.record_success()
    assert b.state == CLOSED and b.allow()
    assert changes == [(CLOSED, OPEN), (OPEN, HALF_OPEN), (HALF_OPEN, CLOSED)]


def test_failed_test_request_opens_it_again_for_a_full_cooldown():
    b, clock, _ = make(threshold=1, open_seconds=30)
    b.record_failure()
    clock.now += 31
    assert b.allow()
    b.record_failure()
    assert b.state == OPEN
    clock.now += 29
    assert not b.allow()
    clock.now += 2
    assert b.allow()


def test_a_lost_test_request_does_not_block_forever():
    b, clock, _ = make(threshold=1, open_seconds=30)
    b.record_failure()
    clock.now += 31
    assert b.allow()          # test request sent, but its result never comes back
    clock.now += 31
    assert b.allow()          # after another cooldown a new test is allowed
