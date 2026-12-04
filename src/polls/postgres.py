from collections.abc import Awaitable, Callable
from typing import TypeVar

import psycopg
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from polls import metrics
from polls.errors import DependencyUnavailableError
from polls.models import CreatePollCommand, Poll, Tally, VoteOutcome
from polls.resilience import CircuitBreaker, guarded_call

T = TypeVar("T")

CONNECTION_KWARGS = {"autocommit": True, "prepare_threshold": None}
DB_FAILURES = (psycopg.OperationalError, psycopg.errors.QueryCanceled, PoolTimeout)

FIND_REQUEST_SQL = "SELECT poll_id FROM poll_requests WHERE idempotency_key = %s"

CREATE_POLL_SQL = """
WITH new_poll AS (
    INSERT INTO polls (owner_id, question, ends_at)
    VALUES (%(owner_id)s, %(question)s, to_timestamp(%(ends_at_ms)s / 1000.0))
    RETURNING poll_id
), new_options AS (
    INSERT INTO poll_options (poll_id, option_id, text)
    SELECT new_poll.poll_id, option.position, option.text
    FROM new_poll, unnest(%(options)s::text[]) WITH ORDINALITY AS option(text, position)
)
SELECT poll_id FROM new_poll
"""

ENSURE_PARTITIONS_SQL = "SELECT ensure_vote_partitions(%s)"

CLAIM_REQUEST_SQL = """
INSERT INTO poll_requests (idempotency_key, poll_id) VALUES (%s, %s)
ON CONFLICT (idempotency_key) DO NOTHING
"""

FIND_POLL_SQL = """
SELECT p.poll_id, p.owner_id, p.question, array_agg(o.text ORDER BY o.option_id),
       (extract(epoch FROM p.ends_at) * 1000)::bigint
FROM polls p
JOIN poll_options o ON o.poll_id = p.poll_id
WHERE p.poll_id = %s
GROUP BY p.poll_id
"""

CLOSE_POLL_SQL = "UPDATE polls SET ends_at = now() WHERE poll_id = %s AND ends_at > now()"

CAST_VOTE_SQL = """
WITH poll AS (
    SELECT p.ends_at > now() AS is_open,
           EXISTS (
               SELECT 1 FROM poll_options o
               WHERE o.poll_id = %(poll_id)s AND o.option_id = %(option_id)s
           ) AS valid_option
    FROM polls p
    WHERE p.poll_id = %(poll_id)s
), inserted AS (
    INSERT INTO votes (poll_id, user_id, option_id)
    SELECT %(poll_id)s, %(user_id)s, %(option_id)s FROM poll WHERE is_open AND valid_option
    ON CONFLICT (poll_id, user_id) DO NOTHING
    RETURNING option_id
), {counter}
SELECT poll.is_open, poll.valid_option, EXISTS (SELECT 1 FROM inserted),
       (SELECT v.option_id FROM votes v WHERE v.poll_id = %(poll_id)s AND v.user_id = %(user_id)s)
FROM poll
"""

OUTBOX_COUNTER = """counted AS (
    INSERT INTO vote_events (poll_id, option_id)
    SELECT %(poll_id)s, option_id FROM inserted
)"""

INLINE_COUNTER = """counted AS (
    UPDATE poll_options SET vote_count = vote_count + 1
    WHERE poll_id = %(poll_id)s AND option_id IN (SELECT option_id FROM inserted)
)"""

FIND_VOTE_SQL = "SELECT option_id FROM votes WHERE poll_id = %s AND user_id = %s"

TALLY_SQL = """
SELECT (extract(epoch FROM p.counted_at) * 1000)::bigint, array_agg(o.vote_count ORDER BY o.option_id)
FROM polls p
JOIN poll_options o ON o.poll_id = p.poll_id
WHERE p.poll_id = %s
GROUP BY p.poll_id
"""

COUNTER_SQL = {"outbox": OUTBOX_COUNTER, "inline": INLINE_COUNTER}


class KeyAlreadyClaimed(Exception):
    pass


class GuardedPool:
    def __init__(self, name: str, pool: AsyncConnectionPool, breaker: CircuitBreaker, timeout_s: float):
        self.name = name
        self.pool = pool
        self._breaker = breaker
        self._timeout_s = timeout_s

    async def run(self, work: Callable[[AsyncConnection], Awaitable[T]]) -> T:
        metrics.DB_QUERIES.labels(self.name).inc()
        call = lambda: self._run_on_connection(work)
        return await guarded_call(self._breaker, self._timeout_s, call, DB_FAILURES)

    async def _run_on_connection(self, work: Callable[[AsyncConnection], Awaitable[T]]) -> T:
        async with self.pool.connection() as connection:
            return await work(connection)


def open_pool(name: str, dsn: str, size: int) -> AsyncConnectionPool:
    return AsyncConnectionPool(
        dsn,
        min_size=size,
        max_size=size,
        kwargs=CONNECTION_KWARGS,
        name=name,
        open=False,
        reconnect_timeout=3600,
    )


async def fetch_one(connection: AsyncConnection, sql: str, params) -> tuple | None:
    cursor = await connection.execute(sql, params)
    return await cursor.fetchone()


def to_poll(row: tuple) -> Poll:
    poll_id, owner_id, question, options, ends_at_ms = row
    option_texts = tuple(options)
    return Poll(poll_id, owner_id, question, option_texts, ends_at_ms)


def to_outcome(row: tuple, option_id: int, existing_now: int | None) -> VoteOutcome:
    is_open, valid_option, accepted, existing = row
    if not valid_option:
        return VoteOutcome.INVALID_OPTION
    if not is_open:
        return VoteOutcome.POLL_CLOSED
    if accepted:
        return VoteOutcome.ACCEPTED
    previous = existing if existing is not None else existing_now
    if previous == option_id:
        return VoteOutcome.ALREADY_COUNTED
    return VoteOutcome.CONFLICT


class PostgresStore:
    def __init__(self, primary: GuardedPool, replica: GuardedPool, counter_mode: str = "outbox"):
        self._primary = primary
        self._replica = replica
        counter = COUNTER_SQL[counter_mode]
        self._cast_sql = CAST_VOTE_SQL.format(counter=counter)

    async def create(self, idempotency_key: str, command: CreatePollCommand) -> int:
        if idempotency_key:
            existing = await self._primary.run(lambda connection: self._find_request(connection, idempotency_key))
            if existing is not None:
                return existing
        return await self._primary.run(lambda connection: self._insert_poll(connection, idempotency_key, command))

    async def find(self, poll_id: int) -> Poll | None:
        work = lambda connection: self._find_poll(connection, poll_id)
        poll = await self._read(work)
        if poll is None:
            poll = await self._primary.run(work)
        return poll

    async def close(self, poll_id: int, now_ms: int) -> Poll | None:
        return await self._primary.run(lambda connection: self._close_poll(connection, poll_id))

    async def cast(self, poll_id: int, user_id: int, option_id: int, now_ms: int) -> VoteOutcome | None:
        return await self._primary.run(lambda connection: self._cast(connection, poll_id, user_id, option_id))

    async def find_vote(self, poll_id: int, user_id: int) -> int | None:
        return await self._read(lambda connection: self._find_vote(connection, poll_id, user_id))

    async def tally(self, poll_id: int) -> Tally | None:
        return await self._read(lambda connection: self._tally(connection, poll_id))

    async def _read(self, work: Callable[[AsyncConnection], Awaitable[T]]) -> T:
        if self._replica is self._primary:
            return await self._primary.run(work)
        try:
            return await self._replica.run(work)
        except DependencyUnavailableError:
            metrics.DEGRADED.labels("replica").inc()
            return await self._primary.run(work)

    async def _find_request(self, connection: AsyncConnection, idempotency_key: str) -> int | None:
        row = await fetch_one(connection, FIND_REQUEST_SQL, (idempotency_key,))
        return None if row is None else row[0]

    async def _insert_poll(self, connection: AsyncConnection, idempotency_key: str, command: CreatePollCommand) -> int:
        params = {
            "owner_id": command.owner_id,
            "question": command.question,
            "ends_at_ms": command.ends_at_ms,
            "options": list(command.options),
        }
        try:
            async with connection.transaction():
                row = await fetch_one(connection, CREATE_POLL_SQL, params)
                poll_id = row[0]
                await connection.execute(ENSURE_PARTITIONS_SQL, (poll_id,))
                if idempotency_key:
                    cursor = await connection.execute(CLAIM_REQUEST_SQL, (idempotency_key, poll_id))
                    if cursor.rowcount == 0:
                        raise KeyAlreadyClaimed()
        except KeyAlreadyClaimed:
            return await self._find_request(connection, idempotency_key)
        return poll_id

    async def _find_poll(self, connection: AsyncConnection, poll_id: int) -> Poll | None:
        row = await fetch_one(connection, FIND_POLL_SQL, (poll_id,))
        return None if row is None else to_poll(row)

    async def _close_poll(self, connection: AsyncConnection, poll_id: int) -> Poll | None:
        await connection.execute(CLOSE_POLL_SQL, (poll_id,))
        return await self._find_poll(connection, poll_id)

    async def _cast(
        self, connection: AsyncConnection, poll_id: int, user_id: int, option_id: int
    ) -> VoteOutcome | None:
        params = {"poll_id": poll_id, "user_id": user_id, "option_id": option_id}
        row = await fetch_one(connection, self._cast_sql, params)
        if row is None:
            return None
        existing_now = None
        if row[0] and row[1] and not row[2] and row[3] is None:
            existing_now = await self._find_vote(connection, poll_id, user_id)
        return to_outcome(row, option_id, existing_now)

    async def _find_vote(self, connection: AsyncConnection, poll_id: int, user_id: int) -> int | None:
        row = await fetch_one(connection, FIND_VOTE_SQL, (poll_id, user_id))
        return None if row is None else row[0]

    async def _tally(self, connection: AsyncConnection, poll_id: int) -> Tally | None:
        row = await fetch_one(connection, TALLY_SQL, (poll_id,))
        if row is None:
            return None
        counted_at_ms, counts = row
        option_counts = tuple(counts)
        return Tally(option_counts, counted_at_ms)
