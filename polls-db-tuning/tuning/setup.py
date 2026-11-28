import time
from pathlib import Path

from tuning.connections import open_connection
from tuning.stages import PRIMARY_DSN, REPLICA_DSN

PROJECT_DIR = Path(__file__).parent.parent
SQL_DIR = PROJECT_DIR / "sql"
REPLICA_POLL_INTERVAL_S = 0.2


def read_sql(file_name: str) -> str:
    path = SQL_DIR / file_name
    return path.read_text(encoding="utf-8")


def prepare_database(schema_file: str) -> None:
    schema_sql = read_sql(schema_file)
    seed_sql = read_sql("seed.sql")
    with open_connection(PRIMARY_DSN) as connection:
        connection.execute(schema_sql)
        connection.execute(seed_sql)
        connection.execute("VACUUM ANALYZE")


def wait_for_replica() -> None:
    with open_connection(PRIMARY_DSN) as primary:
        cursor = primary.execute("SELECT pg_current_wal_lsn()::text")
        row = cursor.fetchone()
    primary_lsn = row[0]
    with open_connection(REPLICA_DSN) as replica:
        while True:
            cursor = replica.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (primary_lsn,))
            row = cursor.fetchone()
            if row[0]:
                return
            time.sleep(REPLICA_POLL_INTERVAL_S)
