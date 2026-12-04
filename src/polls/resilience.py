import asyncio
import random
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import Enum
from typing import TypeVar

from polls import metrics
from polls.errors import DependencyUnavailableError

T = TypeVar("T")


class BreakerState(Enum):
    CLOSED = 0
    OPEN = 1
    HALF_OPEN = 2


class CircuitBreaker:
    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        reset_timeout_s: float = 5.0,
        enabled: bool = True,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.name = name
        self._failure_threshold = failure_threshold
        self._reset_timeout_s = reset_timeout_s
        self._enabled = enabled
        self._clock = clock
        self._state = BreakerState.CLOSED
        self._failures = 0
        self._opened_at = 0.0
        self._trial_running = False

    @property
    def state(self) -> BreakerState:
        return self._state

    def allow(self) -> bool:
        if not self._enabled or self._state is BreakerState.CLOSED:
            return True
        if self._state is BreakerState.OPEN:
            elapsed = self._clock() - self._opened_at
            if elapsed < self._reset_timeout_s:
                return False
            self._state = BreakerState.HALF_OPEN
            self._trial_running = False
        if self._trial_running:
            return False
        self._trial_running = True
        return True

    def record_success(self) -> None:
        self._failures = 0
        self._trial_running = False
        if self._state is not BreakerState.CLOSED:
            self._state = BreakerState.CLOSED
            metrics.BREAKER_OPEN.labels(self.name).set(0)

    def record_failure(self) -> None:
        self._trial_running = False
        if self._state is BreakerState.HALF_OPEN:
            self._open()
            return
        self._failures += 1
        if self._failures >= self._failure_threshold:
            self._open()

    def _open(self) -> None:
        self._state = BreakerState.OPEN
        self._opened_at = self._clock()
        metrics.BREAKER_OPEN.labels(self.name).set(1)


def _consume_outcome(task: asyncio.Task) -> None:
    if not task.cancelled():
        task.exception()


async def guarded_call(
    breaker: CircuitBreaker,
    timeout_s: float,
    call: Callable[[], Awaitable[T]],
    failures: tuple[type[BaseException], ...],
) -> T:
    if not breaker.allow():
        raise DependencyUnavailableError(breaker.name)
    coroutine = call()
    task = asyncio.ensure_future(coroutine)
    done, _ = await asyncio.wait({task}, timeout=timeout_s)
    if not done:
        task.add_done_callback(_consume_outcome)
        task.cancel()
        breaker.record_failure()
        raise DependencyUnavailableError(breaker.name)
    try:
        result = task.result()
    except failures as error:
        breaker.record_failure()
        raise DependencyUnavailableError(breaker.name) from error
    breaker.record_success()
    return result


@dataclass(frozen=True)
class Backoff:
    initial_s: float = 0.05
    max_s: float = 2.0
    multiplier: float = 2.0

    def delay(self, attempt: int) -> float:
        exponential = self.initial_s * self.multiplier ** (attempt - 1)
        capped = min(exponential, self.max_s)
        return random.uniform(0, capped)


async def retry_forever(
    call: Callable[[], Awaitable[T]],
    retryable: tuple[type[BaseException], ...],
    backoff: Backoff,
    on_error: Callable[[BaseException], None],
) -> T:
    attempt = 0
    while True:
        attempt += 1
        try:
            return await call()
        except retryable as error:
            on_error(error)
            delay = backoff.delay(attempt)
            await asyncio.sleep(delay)


class InFlightLimiter:
    def __init__(self, limit: int):
        self._limit = limit
        self.in_flight = 0

    def try_acquire(self) -> bool:
        if self._limit > 0 and self.in_flight >= self._limit:
            return False
        self.in_flight += 1
        return True

    def release(self) -> None:
        self.in_flight -= 1
