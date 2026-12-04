import math
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

NANOS_PER_MILLI = 1_000_000
NANOS_PER_SECOND = 1_000_000_000


@dataclass(frozen=True)
class LatencyStats:
    requests: int
    errors: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    mean_ms: float
    max_ms: float
    throughput_rps: float

    @classmethod
    def from_samples(cls, latencies_ns: list[int], failed: list[bool], elapsed_ns: int) -> "LatencyStats":
        pairs = zip(latencies_ns, failed, strict=True)
        successful = sorted(latency for latency, is_failed in pairs if not is_failed)
        requests = len(latencies_ns)
        errors = requests - len(successful)
        if not successful:
            return cls(requests, errors, 0, 0, 0, 0, 0, 0)
        p50 = _percentile(successful, 50)
        p95 = _percentile(successful, 95)
        p99 = _percentile(successful, 99)
        total_ns = sum(successful)
        count = len(successful)
        return cls(
            requests=requests,
            errors=errors,
            p50_ms=p50,
            p95_ms=p95,
            p99_ms=p99,
            mean_ms=total_ns / count / NANOS_PER_MILLI,
            max_ms=successful[-1] / NANOS_PER_MILLI,
            throughput_rps=count / (elapsed_ns / NANOS_PER_SECOND),
        )


def _percentile(sorted_ns: list[int], percent: int) -> float:
    count = len(sorted_ns)
    rank = math.ceil(percent / 100 * count)
    index = max(rank - 1, 0)
    return sorted_ns[index] / NANOS_PER_MILLI


class RequestCounter:
    def __init__(self, total: int):
        self._total = total
        self._next = 0
        self._lock = threading.Lock()

    def take(self) -> int | None:
        with self._lock:
            if self._next >= self._total:
                return None
            index = self._next
            self._next += 1
            return index


class LoadRunner:
    def run(self, requests: int, threads: int, action: Callable[[int], None]) -> LatencyStats:
        latencies_ns = [0] * requests
        failed = [False] * requests
        counter = RequestCounter(requests)
        started_at = time.perf_counter_ns()
        with ThreadPoolExecutor(max_workers=threads) as workers:
            for _ in range(threads):
                workers.submit(self._run_requests, action, counter, latencies_ns, failed)
        elapsed_ns = time.perf_counter_ns() - started_at
        return LatencyStats.from_samples(latencies_ns, failed, elapsed_ns)

    @staticmethod
    def _run_requests(action, counter: RequestCounter, latencies_ns: list[int], failed: list[bool]) -> None:
        index = counter.take()
        while index is not None:
            started_at = time.perf_counter_ns()
            try:
                action(index)
            except Exception:
                failed[index] = True
            latencies_ns[index] = time.perf_counter_ns() - started_at
            index = counter.take()
