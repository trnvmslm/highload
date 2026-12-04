import asyncio
import itertools
import math
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import grpc

from polls.v1 import polls_pb2_grpc

CALL_TIMEOUT_S = 2.0

CallFactory = Callable[[polls_pb2_grpc.PollServiceStub, int], Awaitable[object]]


@dataclass(frozen=True)
class Call:
    at_s: float
    latency_ms: float
    code: str
    label: str


@dataclass(frozen=True)
class LoadStats:
    requests: int
    ok: int
    errors: dict[str, int]
    p50_ms: float
    p95_ms: float
    p99_ms: float
    throughput_rps: float


def percentile(sorted_values: list[float], percent: float) -> float:
    if not sorted_values:
        return math.nan
    count = len(sorted_values)
    rank = math.ceil(percent / 100 * count)
    index = max(rank - 1, 0)
    return sorted_values[index]


def summarize(calls: list[Call], duration_s: float) -> LoadStats:
    latencies = sorted(call.latency_ms for call in calls if call.code == "OK")
    codes = Counter(call.code for call in calls if call.code != "OK")
    errors = dict(codes)
    ok = len(latencies)
    p50 = percentile(latencies, 50)
    p95 = percentile(latencies, 95)
    p99 = percentile(latencies, 99)
    requests = len(calls)
    return LoadStats(requests, ok, errors, p50, p95, p99, ok / duration_s)


def window(calls: list[Call], start_s: float, end_s: float) -> list[Call]:
    return [call for call in calls if start_s <= call.at_s < end_s]


async def closed_loop(
    target: str,
    concurrency: int,
    duration_s: float,
    calls_by_label: dict[str, CallFactory],
    weights: dict[str, int] | None = None,
    refused_pause_s: float = 0.0,
) -> list[Call]:
    channel = grpc.aio.insecure_channel(target)
    stub = polls_pb2_grpc.PollServiceStub(channel)
    labels = list(calls_by_label)
    pattern = []
    for label in labels:
        repeats = 1 if weights is None else weights[label]
        pattern.extend([label] * repeats)
    counter = itertools.count()
    calls: list[Call] = []
    loop = asyncio.get_running_loop()
    started_at = loop.time()
    deadline = started_at + duration_s

    async def worker() -> None:
        while loop.time() < deadline:
            index = next(counter)
            label = pattern[index % len(pattern)]
            factory = calls_by_label[label]
            began = time.perf_counter()
            code = "OK"
            try:
                await factory(stub, index)
            except grpc.aio.AioRpcError as error:
                status = error.code()
                code = status.name
            elapsed_ms = (time.perf_counter() - began) * 1000
            at_s = loop.time() - started_at
            result = Call(at_s, elapsed_ms, code, label)
            calls.append(result)
            if code == "RESOURCE_EXHAUSTED":
                await asyncio.sleep(refused_pause_s)

    workers = [worker() for _ in range(concurrency)]
    await asyncio.gather(*workers)
    await channel.close()
    return calls
