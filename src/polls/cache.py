import asyncio
import json
import time
from collections.abc import Awaitable, Callable, Hashable
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError

from polls import metrics
from polls.errors import DependencyUnavailableError
from polls.models import CreatePollCommand, Poll, Tally
from polls.ports import PollStore, TallyStore
from polls.resilience import CircuitBreaker, guarded_call

MISSING = object()


def poll_key(poll_id: int) -> str:
    return f"poll:{poll_id}"


def tally_key(poll_id: int) -> str:
    return f"tally:{poll_id}"


def encode_poll(poll: Poll) -> str:
    body = [poll.id, poll.owner_id, poll.question, list(poll.options), poll.ends_at_ms]
    return json.dumps(body, separators=(",", ":"))


def decode_poll(raw: bytes) -> Poll:
    poll_id, owner_id, question, options, ends_at_ms = json.loads(raw)
    option_texts = tuple(options)
    return Poll(poll_id, owner_id, question, option_texts, ends_at_ms)


def encode_tally(tally: Tally) -> str:
    body = [list(tally.counts), tally.counted_at_ms]
    return json.dumps(body, separators=(",", ":"))


def decode_tally(raw: bytes) -> Tally:
    counts, counted_at_ms = json.loads(raw)
    option_counts = tuple(counts)
    return Tally(option_counts, counted_at_ms)


class TtlCache:
    def __init__(self, name: str, ttl_s: float, max_entries: int = 10_000, clock: Callable[[], float] = time.monotonic):
        self._name = name
        self._ttl_s = ttl_s
        self._max_entries = max_entries
        self._clock = clock
        self._entries: dict[Hashable, tuple[float, Any]] = {}
        self._loads: dict[Hashable, asyncio.Task] = {}

    async def get_or_load(self, key: Hashable, loader: Callable[[], Awaitable[Any]]) -> Any:
        entry = self._entries.get(key)
        if entry is not None and entry[0] > self._clock():
            metrics.CACHE_LOOKUPS.labels(self._name, "hit").inc()
            return entry[1]
        load = self._loads.get(key)
        if load is None:
            metrics.CACHE_LOOKUPS.labels(self._name, "miss").inc()
            coroutine = self._load(key, loader)
            load = asyncio.ensure_future(coroutine)
            self._loads[key] = load
        else:
            metrics.CACHE_LOOKUPS.labels(self._name, "coalesced").inc()
        return await asyncio.shield(load)

    def invalidate(self, key: Hashable) -> None:
        self._entries.pop(key, None)

    async def _load(self, key: Hashable, loader: Callable[[], Awaitable[Any]]) -> Any:
        try:
            value = await loader()
        finally:
            self._loads.pop(key, None)
        if value is not None:
            self._store(key, value)
        return value

    def _store(self, key: Hashable, value: Any) -> None:
        if len(self._entries) >= self._max_entries:
            keys = iter(self._entries)
            oldest = next(keys)
            self._entries.pop(oldest)
        self._entries[key] = (self._clock() + self._ttl_s, value)


class RedisCache:
    def __init__(self, client: Redis, breaker: CircuitBreaker, timeout_s: float):
        self.client = client
        self._breaker = breaker
        self._timeout_s = timeout_s

    async def get(self, key: str) -> bytes | None:
        call = lambda: self.client.get(key)
        return await self._quietly(call, None)

    async def set(self, key: str, value: str, ttl_s: float, only_if_absent: bool = False) -> None:
        ttl_ms = int(ttl_s * 1000)
        call = lambda: self.client.set(key, value, px=ttl_ms, nx=only_if_absent)
        await self._quietly(call, None)

    async def set_many(self, values: dict[str, str], ttl_s: float) -> None:
        await self._quietly(lambda: self._set_many(values, ttl_s), None)

    async def delete(self, key: str) -> None:
        call = lambda: self.client.delete(key)
        await self._quietly(call, None)

    async def run(self, call: Callable[[], Awaitable[Any]], fallback: Any) -> Any:
        return await self._quietly(call, fallback)

    async def _set_many(self, values: dict[str, str], ttl_s: float) -> None:
        ttl_ms = int(ttl_s * 1000)
        async with self.client.pipeline(transaction=False) as pipeline:
            for key, value in values.items():
                pipeline.set(key, value, px=ttl_ms)
            await pipeline.execute()

    async def _quietly(self, call: Callable[[], Awaitable[Any]], fallback: Any) -> Any:
        try:
            return await guarded_call(self._breaker, self._timeout_s, call, (RedisError, OSError))
        except DependencyUnavailableError:
            metrics.DEGRADED.labels("redis").inc()
            return fallback


class CachedPollStore:
    def __init__(self, inner: PollStore, redis: RedisCache | None, local: TtlCache | None, ttl_s: float):
        self._inner = inner
        self._redis = redis
        self._local = local
        self._ttl_s = ttl_s

    async def create(self, idempotency_key: str, command: CreatePollCommand) -> int:
        return await self._inner.create(idempotency_key, command)

    async def find(self, poll_id: int) -> Poll | None:
        if self._local is None:
            return await self._load(poll_id)
        loader = lambda: self._load(poll_id)
        return await self._local.get_or_load(poll_id, loader)

    async def close(self, poll_id: int, now_ms: int) -> Poll | None:
        poll = await self._inner.close(poll_id, now_ms)
        if self._redis is not None:
            key = poll_key(poll_id)
            await self._redis.delete(key)
        if self._local is not None:
            self._local.invalidate(poll_id)
        return poll

    async def _load(self, poll_id: int) -> Poll | None:
        if self._redis is None:
            return await self._inner.find(poll_id)
        key = poll_key(poll_id)
        cached = await self._redis.get(key)
        if cached is not None:
            metrics.CACHE_LOOKUPS.labels("redis_poll", "hit").inc()
            return decode_poll(cached)
        metrics.CACHE_LOOKUPS.labels("redis_poll", "miss").inc()
        poll = await self._inner.find(poll_id)
        if poll is not None:
            encoded = encode_poll(poll)
            await self._redis.set(key, encoded, self._ttl_s)
        return poll


class CachedTallyStore:
    def __init__(self, inner: TallyStore, redis: RedisCache | None, local: TtlCache | None, ttl_s: float):
        self._inner = inner
        self._redis = redis
        self._local = local
        self._ttl_s = ttl_s

    async def tally(self, poll_id: int) -> Tally | None:
        if self._local is None:
            return await self._load(poll_id)
        loader = lambda: self._load(poll_id)
        return await self._local.get_or_load(poll_id, loader)

    async def _load(self, poll_id: int) -> Tally | None:
        if self._redis is None:
            return await self._inner.tally(poll_id)
        key = tally_key(poll_id)
        cached = await self._redis.get(key)
        if cached is not None:
            metrics.CACHE_LOOKUPS.labels("redis_tally", "hit").inc()
            return decode_tally(cached)
        metrics.CACHE_LOOKUPS.labels("redis_tally", "miss").inc()
        tally = await self._inner.tally(poll_id)
        if tally is not None:
            encoded = encode_tally(tally)
            await self._redis.set(key, encoded, self._ttl_s, only_if_absent=True)
        return tally


class RedisVoteLimiter:
    def __init__(self, redis: RedisCache, votes_per_second: int, clock: Callable[[], float] = time.time):
        self._redis = redis
        self._votes_per_second = votes_per_second
        self._clock = clock

    async def allow(self, user_id: int) -> bool:
        if self._votes_per_second <= 0:
            return True
        now = self._clock()
        window = int(now)
        key = f"rate:{user_id}:{window}"
        count = await self._redis.run(lambda: self._count(key), 0)
        return count <= self._votes_per_second

    async def _count(self, key: str) -> int:
        async with self._redis.client.pipeline(transaction=False) as pipeline:
            pipeline.incr(key)
            pipeline.expire(key, 2)
            count, _ = await pipeline.execute()
        return count
