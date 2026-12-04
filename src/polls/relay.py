import asyncio
import logging

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from psycopg import AsyncConnection

from polls import metrics
from polls.errors import DependencyUnavailableError
from polls.events import VoteEvent, encode_event, event_key
from polls.postgres import GuardedPool, fetch_one

log = logging.getLogger(__name__)

TAKE_EVENTS_SQL = """
SELECT event_id, poll_id, option_id, (extract(epoch FROM created_at) * 1000)::bigint
FROM vote_events
ORDER BY event_id
LIMIT %s
FOR UPDATE SKIP LOCKED
"""

DELETE_EVENTS_SQL = "DELETE FROM vote_events WHERE event_id = ANY(%s)"

BACKLOG_SQL = "SELECT count(*) FROM vote_events"

RELAY_ERRORS = (KafkaError, DependencyUnavailableError, OSError, asyncio.TimeoutError)


class OutboxRelay:
    def __init__(self, pool: GuardedPool, producer: AIOKafkaProducer, topic: str, batch_size: int):
        self._pool = pool
        self._producer = producer
        self._topic = topic
        self._batch_size = batch_size

    async def relay_once(self) -> int:
        return await self._pool.run(self._relay_batch)

    async def backlog(self) -> int:
        row = await self._pool.run(lambda connection: fetch_one(connection, BACKLOG_SQL, ()))
        return row[0]

    async def _relay_batch(self, connection: AsyncConnection) -> int:
        async with connection.transaction():
            cursor = await connection.execute(TAKE_EVENTS_SQL, (self._batch_size,))
            rows = await cursor.fetchall()
            if not rows:
                return 0
            events = [VoteEvent(*row) for row in rows]
            await self._publish(events)
            event_ids = [event.event_id for event in events]
            await connection.execute(DELETE_EVENTS_SQL, (event_ids,))
        published = len(events)
        metrics.EVENTS_PUBLISHED.inc(published)
        return published

    async def _publish(self, events: list[VoteEvent]) -> None:
        deliveries = []
        for event in events:
            key = event_key(event.poll_id)
            value = encode_event(event)
            delivery = await self._producer.send(self._topic, value=value, key=key)
            deliveries.append(delivery)
        await asyncio.gather(*deliveries)
