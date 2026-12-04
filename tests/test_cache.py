import asyncio

import fakeredis
import pytest

from polls.cache import (
    CachedPollStore,
    CachedTallyStore,
    RedisCache,
    RedisVoteLimiter,
    TtlCache,
    encode_tally,
    tally_key,
)
from polls.models import CreatePollCommand, Poll, Tally
from polls.resilience import CircuitBreaker


class FakeClock:
    def __init__(self):
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


class CountingStore:
    def __init__(self):
        self.poll_loads = 0
        self.tally_loads = 0
        self.counts = (3, 1)

    async def create(self, idempotency_key: str, command: CreatePollCommand) -> int:
        return 1

    async def find(self, poll_id: int) -> Poll | None:
        self.poll_loads += 1
        await asyncio.sleep(0.01)
        return Poll(poll_id, 7, "Question?", ("Yes", "No"), 2_000_000_000_000)

    async def close(self, poll_id: int, now_ms: int) -> Poll | None:
        return Poll(poll_id, 7, "Question?", ("Yes", "No"), now_ms)

    async def tally(self, poll_id: int) -> Tally | None:
        self.tally_loads += 1
        return Tally(self.counts, 1)


class BrokenRedis:
    async def get(self, key):
        raise ConnectionError("redis is down")

    async def set(self, *args, **kwargs):
        raise ConnectionError("redis is down")

    async def delete(self, key):
        raise ConnectionError("redis is down")


@pytest.fixture
def redis_cache() -> RedisCache:
    client = fakeredis.FakeAsyncRedis()
    breaker = CircuitBreaker("redis")
    return RedisCache(client, breaker, 0.5)


async def test_single_flight_loads_once_for_concurrent_readers():
    cache = TtlCache("test", ttl_s=1.0)
    store = CountingStore()
    loader = lambda: store.find(1)

    readers = [cache.get_or_load(1, loader) for _ in range(20)]
    polls = await asyncio.gather(*readers)

    assert store.poll_loads == 1
    assert len({poll.id for poll in polls}) == 1


async def test_local_entry_expires_after_ttl():
    clock = FakeClock()
    cache = TtlCache("test", ttl_s=1.0, clock=clock)
    store = CountingStore()
    loader = lambda: store.find(1)

    await cache.get_or_load(1, loader)
    await cache.get_or_load(1, loader)
    clock.now += 1.5
    await cache.get_or_load(1, loader)

    assert store.poll_loads == 2


async def test_poll_is_read_from_redis_after_first_load(redis_cache):
    store = CountingStore()
    cached = CachedPollStore(store, redis_cache, None, 60)

    first = await cached.find(1)
    second = await cached.find(1)

    assert first == second
    assert store.poll_loads == 1


async def test_close_invalidates_cached_poll(redis_cache):
    store = CountingStore()
    cached = CachedPollStore(store, redis_cache, None, 60)
    await cached.find(1)

    await cached.close(1, 5)
    await cached.find(1)

    assert store.poll_loads == 2


async def test_aggregator_refresh_wins_over_read_through(redis_cache):
    store = CountingStore()
    cached = CachedTallyStore(store, redis_cache, None, 10)
    fresh = Tally((10, 5), 2)
    key = tally_key(1)
    encoded = encode_tally(fresh)
    await redis_cache.set(key, encoded, 10)

    tally = await cached.tally(1)

    assert tally == fresh
    assert store.tally_loads == 0


async def test_redis_failure_falls_back_to_store():
    breaker = CircuitBreaker("redis", failure_threshold=2)
    client = BrokenRedis()
    broken = RedisCache(client, breaker, 0.1)
    store = CountingStore()
    cached = CachedTallyStore(store, broken, None, 10)

    tallies = [await cached.tally(1) for _ in range(5)]

    assert all(tally.counts == (3, 1) for tally in tallies)
    assert store.tally_loads == 5
    assert breaker.allow() is False


async def test_vote_limiter_allows_up_to_limit_per_second(redis_cache):
    clock = FakeClock()
    limiter = RedisVoteLimiter(redis_cache, votes_per_second=3, clock=clock)

    allowed = [await limiter.allow(42) for _ in range(5)]
    clock.now += 1
    next_second = await limiter.allow(42)

    assert allowed == [True, True, True, False, False]
    assert next_second is True
