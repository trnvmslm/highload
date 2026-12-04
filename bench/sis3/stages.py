import os
from dataclasses import dataclass
from enum import Enum

PRIMARY_DSN = os.environ.get(
    "BENCH_PRIMARY_DSN", "host=localhost port=15432 dbname=polls_bench user=polls password=polls"
)
REPLICA_DSN = os.environ.get(
    "BENCH_REPLICA_DSN", "host=localhost port=15433 dbname=polls_bench user=polls password=polls"
)
POOLER_DSN = os.environ.get(
    "BENCH_POOLER_DSN", "host=localhost port=16432 dbname=polls_bench user=polls password=polls"
)
POOLER_REPLICA_DSN = os.environ.get(
    "BENCH_POOLER_REPLICA_DSN", "host=localhost port=16432 dbname=polls_bench_replica user=polls password=polls"
)


class VoteMode(Enum):
    CHECK_THEN_INSERT = "SELECT, then INSERT"
    UPSERT = "INSERT ... ON CONFLICT DO NOTHING"


class ArchiveMode(Enum):
    DELETE_ROWS = "DELETE FROM votes"
    DROP_PARTITION = "DETACH + DROP partition"


@dataclass(frozen=True)
class Stage:
    name: str
    change: str
    schema_file: str
    vote_mode: VoteMode
    pooled: bool
    writer_dsn: str
    reader_dsn: str
    archive_mode: ArchiveMode | None


STAGES = (
    Stage(
        "1-baseline",
        "Surrogate keys only, new connection per request",
        "baseline.sql",
        VoteMode.CHECK_THEN_INSERT,
        False,
        PRIMARY_DSN,
        PRIMARY_DSN,
        ArchiveMode.DELETE_ROWS,
    ),
    Stage(
        "2-indexes",
        "Composite primary keys, covering index, ON CONFLICT",
        "indexed.sql",
        VoteMode.UPSERT,
        False,
        PRIMARY_DSN,
        PRIMARY_DSN,
        ArchiveMode.DELETE_ROWS,
    ),
    Stage(
        "3-partitioning",
        "votes partitioned by RANGE (poll_id)",
        "partitioned.sql",
        VoteMode.UPSERT,
        False,
        PRIMARY_DSN,
        PRIMARY_DSN,
        ArchiveMode.DROP_PARTITION,
    ),
    Stage(
        "4-pooling",
        "PgBouncer in transaction mode",
        "partitioned.sql",
        VoteMode.UPSERT,
        True,
        POOLER_DSN,
        POOLER_DSN,
        None,
    ),
    Stage(
        "5-replica",
        "Reads go to the streaming replica",
        "partitioned.sql",
        VoteMode.UPSERT,
        True,
        POOLER_DSN,
        POOLER_REPLICA_DSN,
        None,
    ),
)
