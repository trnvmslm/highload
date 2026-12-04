from typing import Protocol

from polls.models import CreatePollCommand, Poll, Tally, VoteOutcome


class PollStore(Protocol):
    async def create(self, idempotency_key: str, command: CreatePollCommand) -> int: ...

    async def find(self, poll_id: int) -> Poll | None: ...

    async def close(self, poll_id: int, now_ms: int) -> Poll | None: ...


class VoteStore(Protocol):
    async def cast(self, poll_id: int, user_id: int, option_id: int, now_ms: int) -> VoteOutcome | None: ...

    async def find_vote(self, poll_id: int, user_id: int) -> int | None: ...


class TallyStore(Protocol):
    async def tally(self, poll_id: int) -> Tally | None: ...


class VoteLimiter(Protocol):
    async def allow(self, user_id: int) -> bool: ...


class Unlimited:
    async def allow(self, user_id: int) -> bool:
        return True
