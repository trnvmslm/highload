from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

from redis.asyncio import Redis

from polls.cache import CachedPollStore, CachedTallyStore, RedisCache, RedisVoteLimiter, TtlCache
from polls.config import Settings
from polls.memory import InMemoryStore
from polls.postgres import GuardedPool, PostgresStore, open_pool
from polls.resilience import CircuitBreaker
from polls.service import PollService


@dataclass
class Resources:
    closers: list[Callable[[], Awaitable[None]]] = field(default_factory=list)

    async def close(self) -> None:
        for close in reversed(self.closers):
            await close()


def build_redis(settings: Settings, resources: Resources) -> RedisCache:
    client = Redis.from_url(settings.redis_url, socket_connect_timeout=1.0, health_check_interval=10)
    resources.closers.append(client.aclose)
    breaker = CircuitBreaker("redis", enabled=settings.breakers_enabled)
    return RedisCache(client, breaker, settings.redis_timeout_s)


async def build_pool(
    name: str, dsn: str, size: int, timeout_s: float, breakers: bool, resources: Resources
) -> GuardedPool:
    pool = open_pool(name, dsn, size)
    await pool.open(wait=False)
    resources.closers.append(pool.close)
    breaker = CircuitBreaker(name, enabled=breakers)
    return GuardedPool(name, pool, breaker, timeout_s)


async def build_store(settings: Settings, resources: Resources) -> PostgresStore:
    size = settings.db_pool_size
    timeout_s = settings.db_timeout_s
    breakers = settings.breakers_enabled
    primary = await build_pool("primary", settings.primary_dsn, size, timeout_s, breakers, resources)
    replica = primary
    if settings.replica_dsn and settings.replica_dsn != settings.primary_dsn:
        replica = await build_pool("replica", settings.replica_dsn, size, timeout_s, breakers, resources)
    return PostgresStore(primary, replica, settings.vote_counter_mode)


async def build_service(settings: Settings) -> tuple[PollService, Resources]:
    resources = Resources()
    if settings.storage == "memory":
        store = InMemoryStore()
        return PollService(store, store, store), resources
    store = await build_store(settings, resources)
    redis = build_redis(settings, resources)
    limiter = RedisVoteLimiter(redis, settings.votes_per_user_per_second)
    if not settings.cache_enabled:
        return PollService(store, store, store, limiter), resources
    local_polls = None
    local_tallies = None
    if settings.local_cache_enabled:
        local_polls = TtlCache("local_poll", settings.local_poll_ttl_s)
        local_tallies = TtlCache("local_tally", settings.local_results_ttl_s)
    polls = CachedPollStore(store, redis, local_polls, settings.poll_cache_ttl_s)
    tallies = CachedTallyStore(store, redis, local_tallies, settings.results_cache_ttl_s)
    return PollService(polls, store, tallies, limiter), resources
