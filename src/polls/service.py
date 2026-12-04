import time
from collections.abc import Callable

from polls.errors import InvalidPollError, NotPollOwnerError, PollNotFoundError, RateLimitedError
from polls.models import (
    NOT_VOTED,
    CreatePollCommand,
    OptionCount,
    Poll,
    PollDetails,
    PollResults,
    Tally,
    VoteOutcome,
)
from polls.ports import PollStore, TallyStore, Unlimited, VoteLimiter, VoteStore

MIN_OPTIONS = 2
MAX_OPTIONS = 10
MAX_TEXT_LENGTH = 255


def current_time_ms() -> int:
    now = time.time()
    return int(now * 1000)


class PollService:
    def __init__(
        self,
        polls: PollStore,
        votes: VoteStore,
        tallies: TallyStore,
        limiter: VoteLimiter | None = None,
        clock: Callable[[], int] = current_time_ms,
    ):
        self._polls = polls
        self._votes = votes
        self._tallies = tallies
        self._limiter = limiter or Unlimited()
        self._clock = clock

    async def create_poll(self, idempotency_key: str, command: CreatePollCommand) -> int:
        _validate(command)
        return await self._polls.create(idempotency_key, command)

    async def cast_vote(self, poll_id: int, user_id: int, option_id: int) -> VoteOutcome:
        allowed = await self._limiter.allow(user_id)
        if not allowed:
            raise RateLimitedError(user_id)
        now_ms = self._clock()
        outcome = await self._votes.cast(poll_id, user_id, option_id, now_ms)
        if outcome is None:
            raise PollNotFoundError(poll_id)
        return outcome

    async def get_results(self, poll_id: int) -> PollResults:
        poll = await self._find_poll(poll_id)
        tally = await self._tallies.tally(poll_id)
        if tally is None:
            raise PollNotFoundError(poll_id)
        return build_results(poll, tally)

    async def get_poll(self, poll_id: int, user_id: int) -> PollDetails:
        poll = await self._find_poll(poll_id)
        my_option_id = await self._votes.find_vote(poll_id, user_id)
        now_ms = self._clock()
        is_open = poll.is_open_at(now_ms)
        return PollDetails(poll, is_open, my_option_id or NOT_VOTED)

    async def close_poll(self, poll_id: int, user_id: int) -> Poll:
        poll = await self._find_poll(poll_id)
        if poll.owner_id != user_id:
            raise NotPollOwnerError(poll_id, user_id)
        now_ms = self._clock()
        closed = await self._polls.close(poll_id, now_ms)
        if closed is None:
            raise PollNotFoundError(poll_id)
        return closed

    async def _find_poll(self, poll_id: int) -> Poll:
        poll = await self._polls.find(poll_id)
        if poll is None:
            raise PollNotFoundError(poll_id)
        return poll


def build_results(poll: Poll, tally: Tally) -> PollResults:
    total_votes = sum(tally.counts)
    options = []
    for index, text in enumerate(poll.options):
        votes = tally.counts[index]
        percent = percent_of(votes, total_votes)
        option = OptionCount(index + 1, text, votes, percent)
        options.append(option)
    option_results = tuple(options)
    return PollResults(poll.id, total_votes, option_results, tally.counted_at_ms)


def percent_of(votes: int, total_votes: int) -> float:
    if total_votes == 0:
        return 0.0
    return round(votes * 100.0 / total_votes, 1)


def _validate(command: CreatePollCommand) -> None:
    if not command.question or not command.question.strip():
        raise InvalidPollError("Question must not be empty")
    if len(command.question) > MAX_TEXT_LENGTH:
        raise InvalidPollError(f"Question must be at most {MAX_TEXT_LENGTH} characters")
    if not MIN_OPTIONS <= len(command.options) <= MAX_OPTIONS:
        raise InvalidPollError(f"A poll needs {MIN_OPTIONS}-{MAX_OPTIONS} options")
    for option in command.options:
        if not option.strip() or len(option) > MAX_TEXT_LENGTH:
            raise InvalidPollError(f"Each option needs 1-{MAX_TEXT_LENGTH} characters")
