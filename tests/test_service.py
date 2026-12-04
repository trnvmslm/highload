import asyncio

import pytest

from polls.errors import InvalidPollError, NotPollOwnerError, PollNotFoundError, RateLimitedError
from polls.memory import InMemoryStore
from polls.models import CreatePollCommand, VoteOutcome
from polls.service import PollService

NOW_MS = 1_800_000_000_000
DAY_MS = 24 * 60 * 60 * 1000
OWNER_ID = 7
USER_ID = 42


def poll_ending_at(ends_at_ms: int) -> CreatePollCommand:
    return CreatePollCommand(OWNER_ID, "Best language?", ("Java", "Python", "Go"), ends_at_ms)


def fixed_clock() -> int:
    return NOW_MS


class NobodyAllowed:
    async def allow(self, user_id: int) -> bool:
        return False


@pytest.fixture
def poll_service() -> PollService:
    store = InMemoryStore()
    return PollService(store, store, store, clock=fixed_clock)


@pytest.fixture
async def poll_id(poll_service: PollService) -> int:
    command = poll_ending_at(NOW_MS + DAY_MS)
    return await poll_service.create_poll("key-1", command)


async def test_first_vote_is_accepted(poll_service, poll_id):
    outcome = await poll_service.cast_vote(poll_id, USER_ID, 1)

    assert outcome is VoteOutcome.ACCEPTED


async def test_repeated_same_vote_is_counted_once(poll_service, poll_id):
    await poll_service.cast_vote(poll_id, USER_ID, 1)

    outcome = await poll_service.cast_vote(poll_id, USER_ID, 1)
    results = await poll_service.get_results(poll_id)

    assert outcome is VoteOutcome.ALREADY_COUNTED
    assert results.total_votes == 1


async def test_vote_for_another_option_is_conflict(poll_service, poll_id):
    await poll_service.cast_vote(poll_id, USER_ID, 1)

    outcome = await poll_service.cast_vote(poll_id, USER_ID, 2)

    assert outcome is VoteOutcome.CONFLICT


async def test_vote_after_end_is_rejected(poll_service):
    command = poll_ending_at(NOW_MS - 1)
    closed_poll_id = await poll_service.create_poll("key-closed", command)

    outcome = await poll_service.cast_vote(closed_poll_id, USER_ID, 1)

    assert outcome is VoteOutcome.POLL_CLOSED


async def test_unknown_option_is_rejected(poll_service, poll_id):
    outcome = await poll_service.cast_vote(poll_id, USER_ID, 99)

    assert outcome is VoteOutcome.INVALID_OPTION


async def test_vote_in_unknown_poll_is_not_found(poll_service):
    with pytest.raises(PollNotFoundError):
        await poll_service.cast_vote(999, USER_ID, 1)


async def test_same_idempotency_key_returns_same_poll(poll_service, poll_id):
    command = poll_ending_at(NOW_MS + DAY_MS)

    retried_poll_id = await poll_service.create_poll("key-1", command)
    other_poll_id = await poll_service.create_poll("key-2", command)

    assert retried_poll_id == poll_id
    assert other_poll_id != poll_id


async def test_poll_needs_two_to_ten_options(poll_service):
    one_option = CreatePollCommand(OWNER_ID, "Question?", ("Only",), NOW_MS + DAY_MS)

    with pytest.raises(InvalidPollError):
        await poll_service.create_poll("key-invalid", one_option)


async def test_concurrent_votes_of_one_user_are_counted_once(poll_service, poll_id):
    votes = [poll_service.cast_vote(poll_id, USER_ID, 2) for _ in range(50)]

    outcomes = await asyncio.gather(*votes)
    results = await poll_service.get_results(poll_id)

    assert outcomes.count(VoteOutcome.ACCEPTED) == 1
    assert results.total_votes == 1


async def test_results_contain_counts_and_percents(poll_service, poll_id):
    for user_id, option_id in [(1, 1), (2, 1), (3, 1), (4, 2)]:
        await poll_service.cast_vote(poll_id, user_id, option_id)

    results = await poll_service.get_results(poll_id)

    assert results.total_votes == 4
    assert results.options[0].votes == 3
    assert results.options[0].percent == 75.0
    assert results.options[1].percent == 25.0


async def test_get_poll_shows_my_vote(poll_service, poll_id):
    await poll_service.cast_vote(poll_id, USER_ID, 2)

    voter = await poll_service.get_poll(poll_id, USER_ID)
    stranger = await poll_service.get_poll(poll_id, 1)

    assert voter.my_option_id == 2
    assert stranger.my_option_id == 0


async def test_only_author_can_close_and_close_is_idempotent(poll_service, poll_id):
    with pytest.raises(NotPollOwnerError):
        await poll_service.close_poll(poll_id, USER_ID)

    first_close = await poll_service.close_poll(poll_id, OWNER_ID)
    second_close = await poll_service.close_poll(poll_id, OWNER_ID)
    outcome = await poll_service.cast_vote(poll_id, USER_ID, 1)

    assert first_close.ends_at_ms == second_close.ends_at_ms == NOW_MS
    assert outcome is VoteOutcome.POLL_CLOSED


async def test_rate_limited_user_cannot_vote():
    store = InMemoryStore()
    limiter = NobodyAllowed()
    limited_service = PollService(store, store, store, limiter, fixed_clock)
    command = poll_ending_at(NOW_MS + DAY_MS)
    limited_poll_id = await limited_service.create_poll("key-limited", command)

    with pytest.raises(RateLimitedError):
        await limited_service.cast_vote(limited_poll_id, USER_ID, 1)
