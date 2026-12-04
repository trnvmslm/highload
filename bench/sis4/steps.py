import asyncio
import time
import uuid
from dataclasses import dataclass, field
from functools import partial

import grpc

from bench.sis4 import stack
from bench.sis4.load import CALL_TIMEOUT_S, Call, LoadStats, closed_loop, summarize, window
from polls.v1 import polls_pb2, polls_pb2_grpc

DAY_MS = 24 * 60 * 60 * 1000
OPTIONS = ["Java", "Python", "Go", "Kotlin"]
SPREAD_POLLS = 50
OUTAGE_START_S = 8.0
OUTAGE_END_S = 23.0
OUTAGE_STEADY_S = 10.0
FRESHNESS_TIMEOUT_S = 15.0
REFUSED_PAUSE_S = 0.05


@dataclass
class Row:
    step: str
    variant: str
    stats: LoadStats
    extra: dict[str, float] = field(default_factory=dict)
    timeline: list[dict] = field(default_factory=list)


async def create_polls(count: int) -> list[int]:
    channel = grpc.aio.insecure_channel(stack.API_TARGET)
    stub = polls_pb2_grpc.PollServiceStub(channel)
    now_ms = time.time() * 1000
    ends_at_ms = int(now_ms) + DAY_MS
    poll_ids = []
    for _ in range(count):
        key = uuid.uuid4().hex
        request = polls_pb2.CreatePollRequest(
            idempotency_key=key, owner_id=7, question="Best language?", options=OPTIONS, ends_at_epoch_ms=ends_at_ms
        )
        response = await stub.CreatePoll(request, timeout=CALL_TIMEOUT_S)
        poll_ids.append(response.poll_id)
    await channel.close()
    return poll_ids


def results_call(poll_ids: list[int]):
    async def call(stub, index: int):
        poll_id = poll_ids[index % len(poll_ids)]
        request = polls_pb2.GetResultsRequest(poll_id=poll_id)
        return await stub.GetResults(request, timeout=CALL_TIMEOUT_S)

    return call


def poll_call(poll_ids: list[int]):
    async def call(stub, index: int):
        poll_id = poll_ids[index % len(poll_ids)]
        request = polls_pb2.GetPollRequest(poll_id=poll_id, user_id=index + 1)
        return await stub.GetPoll(request, timeout=CALL_TIMEOUT_S)

    return call


def vote_call(poll_ids: list[int], first_user: int):
    async def call(stub, index: int):
        poll_id = poll_ids[index % len(poll_ids)]
        option_id = 1 + index % len(OPTIONS)
        request = polls_pb2.CastVoteRequest(poll_id=poll_id, user_id=first_user + index, option_id=option_id)
        return await stub.CastVote(request, timeout=CALL_TIMEOUT_S)

    return call


def pause_between(service: str, start_s: float, end_s: float):
    async def outage() -> None:
        await asyncio.sleep(start_s)
        await asyncio.to_thread(stack.compose, "pause", service)
        await asyncio.sleep(end_s - start_s)
        await asyncio.to_thread(stack.compose, "unpause", service)

    return outage


def timeline(calls: list[Call], duration_s: float, step_s: float, label: str = "") -> list[dict]:
    points = []
    start = 0.0
    while start < duration_s:
        end = start + step_s
        bucket = [call for call in window(calls, start, end) if not label or call.label == label]
        stats = summarize(bucket, step_s)
        error_counts = stats.errors.values()
        errors = sum(error_counts)
        points.append({"from_s": start, "ok_rps": stats.throughput_rps, "errors": errors, "p99_ms": stats.p99_ms})
        start = end
    return points


async def run_with_api(overrides: dict[str, str], work):
    stack.reset_data()
    api = await stack.start_api(overrides)
    try:
        return await work()
    finally:
        await asyncio.to_thread(api.stop)


async def measure_cache(variant: str, duration_s: float, concurrency: int) -> Row:
    poll_ids = await create_polls(1)
    call = results_call(poll_ids)
    await closed_loop(stack.API_TARGET, concurrency, 2.0, {"GetResults": call})
    before = stack.scrape(stack.METRICS_PORTS["api"])
    calls = await closed_loop(stack.API_TARGET, concurrency, duration_s, {"GetResults": call})
    after = stack.scrape(stack.METRICS_PORTS["api"])
    queries_before = stack.metric_total(before, "polls_db_queries_total")
    queries_after = stack.metric_total(after, "polls_db_queries_total")
    queries = queries_after - queries_before
    stats = summarize(calls, duration_s)
    reads = max(stats.ok, 1)
    extra = {"db_queries_per_s": queries / duration_s, "db_queries_per_read": queries / reads}
    return Row("1. Hot poll results", variant, stats, extra)


async def step_cache(duration_s: float, concurrency: int) -> list[Row]:
    variants = [
        ("no cache, every read from PostgreSQL", {"CACHE_ENABLED": "false"}),
        ("Redis cache-aside", {"LOCAL_CACHE_ENABLED": "false"}),
        ("in-process cache 1 s + Redis", {}),
    ]
    rows = []
    for variant, overrides in variants:
        work = partial(measure_cache, variant, duration_s, concurrency)
        row = await run_with_api(overrides, work)
        rows.append(row)
    return rows


async def freshness_probe(poll_id: int, duration_s: float, first_user: int) -> list[float]:
    channel = grpc.aio.insecure_channel(stack.API_TARGET)
    stub = polls_pb2_grpc.PollServiceStub(channel)
    request = polls_pb2.GetResultsRequest(poll_id=poll_id)
    delays = []
    expected = 0
    user_id = first_user
    deadline = time.monotonic() + duration_s
    while time.monotonic() < deadline:
        user_id += 1
        vote = polls_pb2.CastVoteRequest(poll_id=poll_id, user_id=user_id, option_id=1)
        await stub.CastVote(vote, timeout=CALL_TIMEOUT_S)
        voted_at = time.monotonic()
        expected += 1
        while time.monotonic() - voted_at < FRESHNESS_TIMEOUT_S:
            results = await stub.GetResults(request, timeout=CALL_TIMEOUT_S)
            if results.total_votes >= expected:
                elapsed = time.monotonic() - voted_at
                delays.append(elapsed * 1000)
                break
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.2)
    await channel.close()
    return delays


async def measure_writes(variant: str, asynchronous: bool, duration_s: float, concurrency: int) -> Row:
    poll_ids = await create_polls(2)
    hot, probe = poll_ids
    call = vote_call([hot], 1_000_000)
    await asyncio.sleep(stack.STATS_FLUSH_S)
    updates_before = await asyncio.to_thread(stack.counter_row_updates)
    load = closed_loop(stack.API_TARGET, concurrency, duration_s, {"CastVote": call})
    delays = []
    if asynchronous:
        probe_task = freshness_probe(probe, duration_s, 50_000_000)
        calls, delays = await asyncio.gather(load, probe_task)
    else:
        calls = await load
    drained_after_s = await stack.wait_until_counted(60.0)
    await asyncio.sleep(stack.STATS_FLUSH_S)
    updates_after = await asyncio.to_thread(stack.counter_row_updates)
    stats = summarize(calls, duration_s)
    accepted = max(stats.ok, 1)
    updates = updates_after - updates_before
    extra = {"drain_s": drained_after_s, "counter_updates_per_vote": updates / accepted}
    if delays:
        delays.sort()
        extra["freshness_p50_ms"] = delays[len(delays) // 2]
        extra["freshness_max_ms"] = delays[-1]
    return Row("2. Votes on one hot poll", variant, stats, extra)


async def step_writes(duration_s: float, concurrency: int) -> list[Row]:
    variants = [
        ("counter updated in the vote transaction", False, {"VOTE_COUNTER_MODE": "inline", "CACHE_ENABLED": "false"}),
        ("outbox + Kafka + aggregator", True, {}),
    ]
    rows = []
    for variant, asynchronous, overrides in variants:
        work = partial(measure_writes, variant, asynchronous, duration_s, concurrency)
        row = await run_with_api(overrides, work)
        rows.append(row)
    return rows


async def step_kafka_outage(duration_s: float, concurrency: int) -> list[Row]:
    async def work():
        poll_ids = await create_polls(SPREAD_POLLS)
        call = vote_call(poll_ids, 2_000_000)
        samples = []

        async def sample_backlog() -> None:
            started = time.monotonic()
            while time.monotonic() - started < duration_s + 30:
                uncounted, backlog = await asyncio.to_thread(stack.pending_counts)
                elapsed = time.monotonic() - started
                samples.append((elapsed, uncounted, backlog))
                if time.monotonic() - started > duration_s and uncounted == 0:
                    return
                await asyncio.sleep(1.0)

        load = closed_loop(stack.API_TARGET, concurrency, duration_s, {"CastVote": call})
        outage = pause_between("kafka", OUTAGE_START_S, OUTAGE_END_S)
        sampler = sample_backlog()
        outage_task = outage()
        calls, _, _ = await asyncio.gather(load, outage_task, sampler)
        outage_calls = window(calls, OUTAGE_START_S, OUTAGE_END_S)
        stats = summarize(outage_calls, OUTAGE_END_S - OUTAGE_START_S)
        peak = max(sample[1] for sample in samples)
        recovered = [at for at, uncounted, _ in samples if at > OUTAGE_END_S and uncounted == 0]
        caught_up_s = recovered[0] - OUTAGE_END_S if recovered else float("nan")
        extra = {"peak_uncounted_votes": peak, "caught_up_after_s": caught_up_s}
        points = timeline(calls, duration_s, 5.0)
        for point in points:
            matching = [sample for sample in samples if point["from_s"] <= sample[0] < point["from_s"] + 5.0]
            point["uncounted_votes"] = max((sample[1] for sample in matching), default=0)
        return Row("3. Kafka down for 15 s", "votes during the outage", stats, extra, points)

    row = await run_with_api({}, work)
    return [row]


async def measure_outage(
    name: str, variant: str, service: str, calls_by_label, duration_s: float, concurrency: int, focus: str
) -> Row:
    poll_ids = await create_polls(SPREAD_POLLS)
    factories = calls_by_label(poll_ids)
    load = closed_loop(stack.API_TARGET, concurrency, duration_s, factories)
    outage = pause_between(service, OUTAGE_START_S, OUTAGE_END_S)
    outage_task = outage()
    calls, _ = await asyncio.gather(load, outage_task)
    steady_start = OUTAGE_START_S + 2.0
    in_outage = window(calls, steady_start, OUTAGE_END_S)
    steady = [call for call in in_outage if call.label == focus]
    stats = summarize(steady, OUTAGE_END_S - steady_start)
    total_ms = sum(call.latency_ms for call in steady)
    steady_size = len(steady)
    steady_count = max(steady_size, 1)
    extra = {"mean_ms_all_calls": total_ms / steady_count}
    for label in factories:
        labelled = [call for call in in_outage if call.label == label]
        ok = sum(1 for call in labelled if call.code == "OK")
        labelled_size = len(labelled)
        labelled_count = max(labelled_size, 1)
        extra[f"{label}_ok_share"] = ok / labelled_count
        extra[f"{label}_ok_per_s"] = ok / (OUTAGE_END_S - steady_start)
    points = timeline(calls, duration_s, 5.0, focus)
    return Row(name, variant, stats, extra, points)


async def outage_step(
    name: str, service: str, base: dict[str, str], calls_by_label, duration_s: float, concurrency: int, focus: str
) -> list[Row]:
    rows = []
    for variant, breakers in [("no circuit breaker", "false"), ("circuit breaker", "true")]:
        overrides = {**base, "BREAKERS_ENABLED": breakers}
        work = partial(measure_outage, name, variant, service, calls_by_label, duration_s, concurrency, focus)
        row = await run_with_api(overrides, work)
        rows.append(row)
    return rows


async def step_redis_outage(duration_s: float, concurrency: int) -> list[Row]:
    def calls(poll_ids):
        return {"GetResults": results_call(poll_ids)}

    base = {"LOCAL_CACHE_ENABLED": "false"}
    name = "4. Redis frozen for 15 s"
    return await outage_step(name, "redis", base, calls, duration_s, concurrency, "GetResults")


async def step_replica_outage(duration_s: float, concurrency: int) -> list[Row]:
    def calls(poll_ids):
        return {"GetPoll": poll_call(poll_ids)}

    base = {"CACHE_ENABLED": "false"}
    name = "5. Read replica frozen for 15 s"
    return await outage_step(name, "postgres-replica", base, calls, duration_s, concurrency, "GetPoll")


async def step_primary_outage(duration_s: float, concurrency: int) -> list[Row]:
    def calls(poll_ids):
        return {"CastVote": vote_call(poll_ids, 3_000_000), "GetResults": results_call(poll_ids)}

    name = "6. Primary frozen for 15 s"
    return await outage_step(name, "postgres-primary", {}, calls, duration_s, concurrency, "CastVote")


async def measure_shedding(variant: str, duration_s: float, concurrency: int) -> Row:
    poll_ids = await create_polls(SPREAD_POLLS)
    factories = {"CastVote": vote_call(poll_ids, 5_000_000)}
    calls = await closed_loop(stack.API_TARGET, concurrency, duration_s, factories, None, REFUSED_PAUSE_S)
    stats = summarize(calls, duration_s)
    refused = [call.latency_ms for call in calls if call.code == "RESOURCE_EXHAUSTED"]
    refused_mean = sum(refused) / len(refused) if refused else 0.0
    extra = {"refused_mean_ms": refused_mean}
    return Row("7. Overload: 256 clients voting, DB pool of 4", variant, stats, extra)


async def step_load_shedding(duration_s: float, concurrency: int) -> list[Row]:
    rows = []
    for variant, limit in [("no limit", "0"), ("at most 64 calls in flight", "64")]:
        work = partial(measure_shedding, variant, duration_s, concurrency)
        overrides = {"MAX_IN_FLIGHT": limit, "DB_POOL_SIZE": "4"}
        row = await run_with_api(overrides, work)
        rows.append(row)
    return rows
