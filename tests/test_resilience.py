import asyncio

import pytest

from polls.errors import DependencyUnavailableError
from polls.resilience import Backoff, BreakerState, CircuitBreaker, InFlightLimiter, guarded_call


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


async def failing() -> None:
    raise ConnectionError("down")


async def succeeding() -> str:
    return "ok"


async def hanging() -> None:
    await asyncio.sleep(10)


def test_breaker_opens_after_threshold_and_refuses_calls():
    clock = FakeClock()
    breaker = CircuitBreaker("db", failure_threshold=3, reset_timeout_s=5, clock=clock)

    for _ in range(3):
        breaker.record_failure()

    assert breaker.state is BreakerState.OPEN
    assert breaker.allow() is False


def test_breaker_lets_one_trial_call_after_reset_timeout():
    clock = FakeClock()
    breaker = CircuitBreaker("db", failure_threshold=1, reset_timeout_s=5, clock=clock)
    breaker.record_failure()
    clock.now = 5.0

    first = breaker.allow()
    second = breaker.allow()

    assert first is True
    assert second is False
    assert breaker.state is BreakerState.HALF_OPEN


def test_successful_trial_closes_and_failed_trial_reopens():
    clock = FakeClock()
    breaker = CircuitBreaker("db", failure_threshold=1, reset_timeout_s=5, clock=clock)
    breaker.record_failure()
    clock.now = 5.0
    breaker.allow()
    breaker.record_failure()
    reopened = breaker.state
    clock.now = 10.0
    breaker.allow()
    breaker.record_success()

    assert reopened is BreakerState.OPEN
    assert breaker.state is BreakerState.CLOSED


def test_disabled_breaker_always_allows():
    breaker = CircuitBreaker("db", failure_threshold=1, enabled=False)
    breaker.record_failure()

    assert breaker.allow() is True


async def test_guarded_call_counts_timeouts_as_failures():
    breaker = CircuitBreaker("db", failure_threshold=1, reset_timeout_s=60)

    with pytest.raises(DependencyUnavailableError):
        await guarded_call(breaker, 0.01, hanging, (ConnectionError,))
    with pytest.raises(DependencyUnavailableError):
        await guarded_call(breaker, 0.01, succeeding, (ConnectionError,))

    assert breaker.state is BreakerState.OPEN


async def test_guarded_call_maps_dependency_errors():
    breaker = CircuitBreaker("db", failure_threshold=5)

    with pytest.raises(DependencyUnavailableError):
        await guarded_call(breaker, 1.0, failing, (ConnectionError,))
    result = await guarded_call(breaker, 1.0, succeeding, (ConnectionError,))

    assert result == "ok"
    assert breaker.state is BreakerState.CLOSED


def test_backoff_never_exceeds_cap():
    backoff = Backoff(initial_s=0.1, max_s=1.0)

    delays = [backoff.delay(attempt) for attempt in range(1, 20)]

    assert all(0 <= delay <= 1.0 for delay in delays)


def test_in_flight_limiter_sheds_above_limit():
    limiter = InFlightLimiter(2)

    admitted = [limiter.try_acquire() for _ in range(3)]
    limiter.release()
    after_release = limiter.try_acquire()

    assert admitted == [True, True, False]
    assert after_release is True
