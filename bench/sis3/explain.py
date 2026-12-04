from dataclasses import dataclass
from pathlib import Path

from bench.sis3 import queries
from bench.sis3.connections import Database
from bench.sis3.stages import Stage, VoteMode

EXPLAIN = "EXPLAIN (ANALYZE, BUFFERS) "
SAMPLE_POLL_ID = 750
SAMPLE_VOTER_ID = 749
NEW_VOTER_ID = 99999999
SAMPLE_OPTION_ID = 1


@dataclass(frozen=True)
class Plan:
    query: str
    text: str
    execution_ms: float


def execution_time_ms(lines: list[str]) -> float:
    last_line = lines[-1]
    value = last_line.split(":")[1]
    number = value.split()[0]
    return float(number)


def explain(connection, query: str, sql: str, params: tuple) -> Plan:
    cursor = connection.execute(EXPLAIN + sql, params)
    rows = cursor.fetchall()
    lines = [row[0] for row in rows]
    text = "\n".join(lines)
    execution_ms = execution_time_ms(lines)
    return Plan(query, text, execution_ms)


def capture_plans(database: Database, stage: Stage) -> list[Plan]:
    with database.reads.connection() as connection:
        poll_options = explain(connection, "poll_options", queries.POLL_OPTIONS_SQL, (SAMPLE_POLL_ID,))
        my_vote = explain(connection, "my_vote", queries.MY_VOTE_SQL, (SAMPLE_POLL_ID, SAMPLE_VOTER_ID))
        results = explain(connection, "results", queries.RESULTS_SQL, (SAMPLE_POLL_ID,))
    vote_sql = queries.UPSERT_VOTE_SQL if stage.vote_mode is VoteMode.UPSERT else queries.INSERT_VOTE_SQL
    vote_params = (SAMPLE_POLL_ID, NEW_VOTER_ID, SAMPLE_OPTION_ID)
    with database.writes.connection() as connection:
        with connection.transaction(force_rollback=True):
            insert_vote = explain(connection, "insert_vote", vote_sql, vote_params)
    return [poll_options, my_vote, results, insert_vote]


def save_plans(plans: list[Plan], directory: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    for plan in plans:
        path = directory / f"{plan.query}.txt"
        path.write_text(plan.text + "\n", encoding="utf-8")
