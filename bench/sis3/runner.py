import math
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

import psycopg

from bench.sis3.workload import Operation, Request


@dataclass(frozen=True)
class Sample:
    operation: Operation
    latency_ms: float
    ok: bool


@dataclass(frozen=True)
class LatencyStats:
    operation: str
    requests: int
    errors: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    throughput_rps: float


def run(requests: list[Request], threads: int, action: Callable[[Request], None]) -> tuple[list[Sample], float]:
    samples: list[Sample | None] = [None] * len(requests)
    lock = threading.Lock()
    next_index = [0]

    def take_index() -> int:
        with lock:
            index = next_index[0]
            next_index[0] = index + 1
            return index

    def worker() -> None:
        index = take_index()
        while index < len(requests):
            request = requests[index]
            started = time.perf_counter()
            try:
                action(request)
                ok = True
            except psycopg.Error:
                ok = False
            elapsed_ms = (time.perf_counter() - started) * 1000
            samples[index] = Sample(request.operation, elapsed_ms, ok)
            index = take_index()

    workers = [threading.Thread(target=worker) for _ in range(threads)]
    started = time.perf_counter()
    for thread in workers:
        thread.start()
    for thread in workers:
        thread.join()
    elapsed_s = time.perf_counter() - started
    return samples, elapsed_s


def percentile(sorted_values: list[float], percent: float) -> float:
    count = len(sorted_values)
    rank = math.ceil(percent / 100 * count)
    return sorted_values[rank - 1]


def summarize(name: str, samples: list[Sample], elapsed_s: float) -> LatencyStats:
    latencies = sorted(sample.latency_ms for sample in samples if sample.ok)
    requests = len(samples)
    errors = requests - len(latencies)
    p50 = percentile(latencies, 50)
    p95 = percentile(latencies, 95)
    p99 = percentile(latencies, 99)
    return LatencyStats(name, requests, errors, p50, p95, p99, requests / elapsed_s)


def summarize_by_operation(samples: list[Sample], elapsed_s: float) -> list[LatencyStats]:
    stats = []
    for operation in Operation:
        operation_samples = [sample for sample in samples if sample.operation is operation]
        operation_stats = summarize(operation.value, operation_samples, elapsed_s)
        stats.append(operation_stats)
    total_stats = summarize("All", samples, elapsed_s)
    stats.append(total_stats)
    return stats
