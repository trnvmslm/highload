import random
from dataclasses import dataclass
from enum import Enum

from bench.sis3 import queries
from bench.sis3.connections import Database
from bench.sis3.stages import Stage, VoteMode

POLLS = 1000
OPTIONS = 4
SEEDED_VOTERS = 1000000


class Operation(Enum):
    GET_POLL = "GetPoll"
    GET_RESULTS = "GetResults"
    CAST_VOTE = "CastVote"


OPERATIONS = (Operation.GET_POLL, Operation.GET_RESULTS, Operation.CAST_VOTE)
WEIGHTS = (5, 5, 1)


@dataclass(frozen=True)
class Request:
    operation: Operation
    poll_id: int
    user_id: int
    option_id: int


def build_requests(count: int, seed: int, first_new_voter: int) -> list[Request]:
    rng = random.Random(seed)
    operations = rng.choices(OPERATIONS, weights=WEIGHTS, k=count)
    requests = []
    for index, operation in enumerate(operations):
        poll_id = rng.randint(1, POLLS)
        option_id = rng.randint(1, OPTIONS)
        if operation is Operation.CAST_VOTE:
            user_id = first_new_voter + index
        else:
            user_id = rng.randint(1, SEEDED_VOTERS)
        request = Request(operation, poll_id, user_id, option_id)
        requests.append(request)
    return requests


def execute(database: Database, stage: Stage, request: Request) -> None:
    if request.operation is Operation.CAST_VOTE:
        with database.writes.connection() as connection:
            if stage.vote_mode is VoteMode.UPSERT:
                queries.cast_vote_upsert(connection, request.poll_id, request.user_id, request.option_id)
            else:
                queries.cast_vote_check_then_insert(connection, request.poll_id, request.user_id, request.option_id)
    elif request.operation is Operation.GET_RESULTS:
        with database.reads.connection() as connection:
            queries.get_results(connection, request.poll_id)
    else:
        with database.reads.connection() as connection:
            queries.get_poll(connection, request.poll_id, request.user_id)
