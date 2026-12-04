from polls.models import CreatePollCommand, Poll, Tally, VoteOutcome


class InMemoryStore:
    def __init__(self):
        self._last_id = 0
        self._polls: dict[int, Poll] = {}
        self._poll_id_by_key: dict[str, int] = {}
        self._option_by_voter: dict[tuple[int, int], int] = {}
        self._counts: dict[int, list[int]] = {}

    async def create(self, idempotency_key: str, command: CreatePollCommand) -> int:
        if idempotency_key in self._poll_id_by_key:
            return self._poll_id_by_key[idempotency_key]
        self._last_id += 1
        poll = Poll(self._last_id, command.owner_id, command.question, command.options, command.ends_at_ms)
        self._polls[poll.id] = poll
        self._counts[poll.id] = [0] * len(poll.options)
        if idempotency_key:
            self._poll_id_by_key[idempotency_key] = poll.id
        return poll.id

    async def find(self, poll_id: int) -> Poll | None:
        return self._polls.get(poll_id)

    async def close(self, poll_id: int, now_ms: int) -> Poll | None:
        poll = self._polls.get(poll_id)
        if poll is None:
            return None
        if poll.is_open_at(now_ms):
            poll = poll.closed_at(now_ms)
            self._polls[poll_id] = poll
        return poll

    async def cast(self, poll_id: int, user_id: int, option_id: int, now_ms: int) -> VoteOutcome | None:
        poll = self._polls.get(poll_id)
        if poll is None:
            return None
        if not poll.has_option(option_id):
            return VoteOutcome.INVALID_OPTION
        if not poll.is_open_at(now_ms):
            return VoteOutcome.POLL_CLOSED
        voter = (poll_id, user_id)
        previous_option = self._option_by_voter.get(voter)
        if previous_option is None:
            self._option_by_voter[voter] = option_id
            self._counts[poll_id][option_id - 1] += 1
            return VoteOutcome.ACCEPTED
        if previous_option == option_id:
            return VoteOutcome.ALREADY_COUNTED
        return VoteOutcome.CONFLICT

    async def find_vote(self, poll_id: int, user_id: int) -> int | None:
        return self._option_by_voter.get((poll_id, user_id))

    async def tally(self, poll_id: int) -> Tally | None:
        counts = self._counts.get(poll_id)
        if counts is None:
            return None
        option_counts = tuple(counts)
        return Tally(option_counts, 0)
