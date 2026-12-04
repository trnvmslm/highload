import logging

from aiokafka import AIOKafkaConsumer
from psycopg import AsyncConnection

from polls import metrics
from polls.cache import RedisCache, encode_tally, tally_key
from polls.events import VoteEvent, decode_event
from polls.models import Tally
from polls.postgres import GuardedPool, fetch_one

log = logging.getLogger(__name__)

APPLY_EVENTS_SQL = """
WITH fresh AS (
    INSERT INTO applied_events (event_id)
    SELECT unnest(%(event_ids)s::bigint[])
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id
), deltas AS (
    SELECT batch.poll_id, batch.option_id, count(*) AS votes
    FROM unnest(%(event_ids)s::bigint[], %(poll_ids)s::bigint[], %(option_ids)s::smallint[])
         AS batch(event_id, poll_id, option_id)
    JOIN fresh ON fresh.event_id = batch.event_id
    GROUP BY batch.poll_id, batch.option_id
), counted AS (
    UPDATE poll_options o SET vote_count = o.vote_count + deltas.votes
    FROM deltas
    WHERE o.poll_id = deltas.poll_id AND o.option_id = deltas.option_id
    RETURNING o.poll_id
), touched AS (
    UPDATE polls p SET counted_at = now()
    WHERE p.poll_id IN (SELECT DISTINCT poll_id FROM counted)
    RETURNING p.poll_id
)
SELECT (SELECT count(*) FROM fresh), (SELECT count(*) FROM touched)
"""

TALLIES_SQL = """
SELECT p.poll_id, (extract(epoch FROM p.counted_at) * 1000)::bigint, array_agg(o.vote_count ORDER BY o.option_id)
FROM polls p
JOIN poll_options o ON o.poll_id = p.poll_id
WHERE p.poll_id = ANY(%s)
GROUP BY p.poll_id
"""

FORGET_EVENTS_SQL = "DELETE FROM applied_events WHERE applied_at < now() - make_interval(secs => %s)"


class ResultsAggregator:
    def __init__(self, pool: GuardedPool, redis: RedisCache | None, tally_ttl_s: float):
        self._pool = pool
        self._redis = redis
        self._tally_ttl_s = tally_ttl_s

    async def apply(self, events: list[VoteEvent]) -> dict[int, Tally]:
        unique = {event.event_id: event for event in events}
        if not unique:
            return {}
        values = unique.values()
        batch = list(values)
        return await self._pool.run(lambda connection: self._apply(connection, batch))

    async def refresh_cache(self, tallies: dict[int, Tally]) -> None:
        if self._redis is None or not tallies:
            return
        values = {}
        for poll_id, tally in tallies.items():
            key = tally_key(poll_id)
            values[key] = encode_tally(tally)
        await self._redis.set_many(values, self._tally_ttl_s)

    async def forget_old_events(self, retention_s: int) -> None:
        await self._pool.run(lambda connection: connection.execute(FORGET_EVENTS_SQL, (retention_s,)))

    async def _apply(self, connection: AsyncConnection, events: list[VoteEvent]) -> dict[int, Tally]:
        params = {
            "event_ids": [event.event_id for event in events],
            "poll_ids": [event.poll_id for event in events],
            "option_ids": [event.option_id for event in events],
        }
        async with connection.transaction():
            row = await fetch_one(connection, APPLY_EVENTS_SQL, params)
            fresh, touched = row
            poll_ids = sorted({event.poll_id for event in events})
            cursor = await connection.execute(TALLIES_SQL, (poll_ids,))
            rows = await cursor.fetchall()
        metrics.EVENTS_APPLIED.inc(fresh)
        duplicates = len(events) - fresh
        metrics.EVENTS_DUPLICATE.inc(duplicates)
        tallies = {}
        for poll_id, counted_at_ms, counts in rows:
            option_counts = tuple(counts)
            tallies[poll_id] = Tally(option_counts, counted_at_ms)
        return tallies


def decode_batch(records) -> list[VoteEvent]:
    events = []
    for record in records:
        try:
            event = decode_event(record.value)
        except (ValueError, KeyError, TypeError) as error:
            metrics.EVENTS_POISON.inc()
            log.error("skipping unreadable event at %s/%s: %s", record.partition, record.offset, error)
            continue
        events.append(event)
    return events


async def consumer_lag(consumer: AIOKafkaConsumer) -> int:
    lag = 0
    for partition in consumer.assignment():
        end = consumer.highwater(partition)
        if end is None:
            continue
        position = await consumer.position(partition)
        lag += max(end - position, 0)
    return lag
