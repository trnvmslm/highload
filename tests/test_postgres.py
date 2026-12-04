import asyncio
import os
from pathlib import Path

import psycopg
import pytest

from polls.aggregator import ResultsAggregator
from polls.events import decode_event
from polls.models import CreatePollCommand, VoteOutcome
from polls.postgres import GuardedPool, PostgresStore, open_pool
from polls.relay import OutboxRelay
from polls.resilience import CircuitBreaker

DATABASE_URL = os.environ.get("TEST_DATABASE_URL")
SCHEMA = Path(__file__).parent.parent / "db" / "schema.sql"
FAR_FUTURE_MS = 4_000_000_000_000
TABLES = "votes, vote_events, applied_events, poll_requests, poll_options, polls"

pytestmark = pytest.mark.skipif(DATABASE_URL is None, reason="needs TEST_DATABASE_URL")


class FakeProducer:
    def __init__(self):
        self.sent = []

    async def send(self, topic, value, key):
        self.sent.append((topic, key, value))
        future = asyncio.get_running_loop().create_future()
        future.set_result(None)
        return future


def reset_schema() -> None:
    schema = SCHEMA.read_text()
    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        connection.execute(f"DROP TABLE IF EXISTS {TABLES} CASCADE")
        connection.execute(schema)


@pytest.fixture
async def pool():
    reset_schema()
    raw_pool = open_pool("test", DATABASE_URL, 4)
    await raw_pool.open(wait=True)
    breaker = CircuitBreaker("test")
    yield GuardedPool("test", raw_pool, breaker, 5.0)
    await raw_pool.close()


@pytest.fixture
def store(pool) -> PostgresStore:
    return PostgresStore(pool, pool)


def new_poll() -> CreatePollCommand:
    return CreatePollCommand(7, "Best language?", ("Java", "Python", "Go"), FAR_FUTURE_MS)


async def create_poll(store: PostgresStore) -> int:
    command = new_poll()
    return await store.create("", command)


async def test_create_is_idempotent_and_round_trips(store):
    command = new_poll()

    first = await store.create("key-1", command)
    retried = await store.create("key-1", command)
    poll = await store.find(first)

    assert retried == first
    assert poll.options == ("Java", "Python", "Go")
    assert poll.ends_at_ms == FAR_FUTURE_MS


async def test_concurrent_creates_with_one_key_make_one_poll(store):
    command = new_poll()
    creates = [store.create("same-key", command) for _ in range(10)]

    poll_ids = await asyncio.gather(*creates)

    distinct = set(poll_ids)
    assert len(distinct) == 1


async def test_vote_outcomes_match_the_in_memory_store(store):
    poll_id = await create_poll(store)

    accepted = await store.cast(poll_id, 42, 1, 0)
    repeated = await store.cast(poll_id, 42, 1, 0)
    conflict = await store.cast(poll_id, 42, 2, 0)
    invalid = await store.cast(poll_id, 43, 9, 0)
    missing = await store.cast(999_999, 43, 1, 0)
    my_vote = await store.find_vote(poll_id, 42)

    assert (accepted, repeated, conflict, invalid) == (
        VoteOutcome.ACCEPTED,
        VoteOutcome.ALREADY_COUNTED,
        VoteOutcome.CONFLICT,
        VoteOutcome.INVALID_OPTION,
    )
    assert missing is None
    assert my_vote == 1


async def test_closed_poll_rejects_votes_and_close_is_idempotent(store):
    poll_id = await create_poll(store)

    first = await store.close(poll_id, 0)
    second = await store.close(poll_id, 0)
    outcome = await store.cast(poll_id, 42, 1, 0)

    assert first.ends_at_ms == second.ends_at_ms
    assert outcome is VoteOutcome.POLL_CLOSED


async def test_concurrent_votes_of_one_user_store_one_vote_and_one_event(store, pool):
    poll_id = await create_poll(store)
    casts = [store.cast(poll_id, 42, 2, 0) for _ in range(20)]

    outcomes = await asyncio.gather(*casts)
    counts = await pool.run(lambda connection: count_rows(connection, poll_id))

    assert outcomes.count(VoteOutcome.ACCEPTED) == 1
    assert set(outcomes) <= {VoteOutcome.ACCEPTED, VoteOutcome.ALREADY_COUNTED}
    assert counts == (1, 1)


async def count_rows(connection, poll_id: int) -> tuple[int, int]:
    votes = await connection.execute("SELECT count(*) FROM votes WHERE poll_id = %s", (poll_id,))
    events = await connection.execute("SELECT count(*) FROM vote_events WHERE poll_id = %s", (poll_id,))
    vote_row = await votes.fetchone()
    event_row = await events.fetchone()
    return vote_row[0], event_row[0]


async def test_relay_publishes_outbox_keyed_by_poll_and_empties_it(store, pool):
    poll_id = await create_poll(store)
    for user_id in range(5):
        await store.cast(poll_id, user_id, 1, 0)
    producer = FakeProducer()
    relay = OutboxRelay(pool, producer, "vote-events", 100)

    published = await relay.relay_once()
    backlog = await relay.backlog()

    assert published == 5
    assert backlog == 0
    assert {key for _, key, _ in producer.sent} == {str(poll_id).encode()}


async def test_aggregator_counts_each_event_once_even_when_redelivered(store, pool):
    poll_id = await create_poll(store)
    for user_id, option_id in [(1, 1), (2, 1), (3, 2)]:
        await store.cast(poll_id, user_id, option_id, 0)
    producer = FakeProducer()
    relay = OutboxRelay(pool, producer, "vote-events", 100)
    await relay.relay_once()
    events = [decode_event(value) for _, _, value in producer.sent]
    aggregator = ResultsAggregator(pool, None, 10)

    first = await aggregator.apply(events)
    redelivered = await aggregator.apply(events)
    tally = await store.tally(poll_id)

    assert first[poll_id].counts == (2, 1, 0)
    assert redelivered[poll_id].counts == (2, 1, 0)
    assert tally.counts == (2, 1, 0)


async def test_partitions_are_created_ahead_of_poll_ids(store, pool):
    await pool.run(lambda connection: connection.execute("ALTER TABLE polls ALTER poll_id RESTART WITH 199999"))

    poll_id = await create_poll(store)
    outcome = await store.cast(poll_id, 1, 1, 0)
    next_poll_id = await create_poll(store)
    next_outcome = await store.cast(next_poll_id, 1, 1, 0)

    assert poll_id == 199999
    assert outcome is VoteOutcome.ACCEPTED
    assert next_outcome is VoteOutcome.ACCEPTED
