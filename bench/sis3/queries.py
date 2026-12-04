POLL_OPTIONS_SQL = """
SELECT p.question, p.ends_at, o.option_id, o.text
FROM polls p
JOIN poll_options o ON o.poll_id = p.poll_id
WHERE p.poll_id = %s
ORDER BY o.option_id
"""

MY_VOTE_SQL = "SELECT option_id FROM votes WHERE poll_id = %s AND user_id = %s"

RESULTS_SQL = """
SELECT option_id, count(*) AS votes
FROM votes
WHERE poll_id = %s
GROUP BY option_id
ORDER BY option_id
"""

INSERT_VOTE_SQL = "INSERT INTO votes (poll_id, user_id, option_id) VALUES (%s, %s, %s)"

UPSERT_VOTE_SQL = """
INSERT INTO votes (poll_id, user_id, option_id) VALUES (%s, %s, %s)
ON CONFLICT (poll_id, user_id) DO NOTHING
"""


def get_poll(connection, poll_id: int, user_id: int):
    options_cursor = connection.execute(POLL_OPTIONS_SQL, (poll_id,))
    options = options_cursor.fetchall()
    vote_cursor = connection.execute(MY_VOTE_SQL, (poll_id, user_id))
    my_vote = vote_cursor.fetchone()
    return options, my_vote


def get_results(connection, poll_id: int):
    cursor = connection.execute(RESULTS_SQL, (poll_id,))
    return cursor.fetchall()


def cast_vote_check_then_insert(connection, poll_id: int, user_id: int, option_id: int) -> bool:
    with connection.transaction():
        cursor = connection.execute(MY_VOTE_SQL, (poll_id, user_id))
        existing = cursor.fetchone()
        if existing is not None:
            return False
        connection.execute(INSERT_VOTE_SQL, (poll_id, user_id, option_id))
        return True


def cast_vote_upsert(connection, poll_id: int, user_id: int, option_id: int) -> bool:
    cursor = connection.execute(UPSERT_VOTE_SQL, (poll_id, user_id, option_id))
    return cursor.rowcount == 1
