import time

from bench.sis3.connections import open_connection
from bench.sis3.stages import PRIMARY_DSN, ArchiveMode

DELETE_SQL = "DELETE FROM votes WHERE poll_id <= 250"
DETACH_SQL = "ALTER TABLE votes DETACH PARTITION votes_p1"
DROP_SQL = "DROP TABLE votes_p1"


def archive_oldest_polls(mode: ArchiveMode) -> float:
    with open_connection(PRIMARY_DSN) as connection:
        started = time.perf_counter()
        if mode is ArchiveMode.DELETE_ROWS:
            connection.execute(DELETE_SQL)
        else:
            connection.execute(DETACH_SQL)
            connection.execute(DROP_SQL)
        elapsed_s = time.perf_counter() - started
    return elapsed_s * 1000
