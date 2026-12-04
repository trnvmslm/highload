CREATE TABLE IF NOT EXISTS polls (
    poll_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_id   int NOT NULL,
    question   varchar(255) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    ends_at    timestamptz NOT NULL,
    counted_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS poll_options (
    poll_id    bigint NOT NULL REFERENCES polls (poll_id),
    option_id  smallint NOT NULL,
    text       varchar(255) NOT NULL,
    vote_count bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (poll_id, option_id)
);

CREATE TABLE IF NOT EXISTS poll_requests (
    idempotency_key varchar(64) PRIMARY KEY,
    poll_id         bigint NOT NULL REFERENCES polls (poll_id),
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS votes (
    poll_id    bigint NOT NULL,
    user_id    int NOT NULL,
    option_id  smallint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (poll_id, user_id) INCLUDE (option_id)
) PARTITION BY RANGE (poll_id);

CREATE TABLE IF NOT EXISTS vote_events (
    event_id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    poll_id    bigint NOT NULL,
    option_id  smallint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS applied_events (
    event_id   bigint PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS applied_events_applied_at ON applied_events (applied_at);

CREATE OR REPLACE FUNCTION ensure_vote_partitions(p_poll_id bigint) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    range_size constant bigint := 100000;
    first_range int := ((p_poll_id - 1) / range_size)::int;
    current_range int;
    partition_name text;
BEGIN
    FOR current_range IN first_range .. first_range + 1 LOOP
        partition_name := format('votes_p%s', current_range);
        IF to_regclass(partition_name) IS NULL THEN
            PERFORM pg_advisory_xact_lock(hashtext('votes_partitions'));
            IF to_regclass(partition_name) IS NULL THEN
                EXECUTE format(
                    'CREATE TABLE %I PARTITION OF votes FOR VALUES FROM (%s) TO (%s)',
                    partition_name,
                    current_range * range_size + 1,
                    (current_range + 1) * range_size + 1
                );
            END IF;
        END IF;
    END LOOP;
END
$$;

SELECT ensure_vote_partitions(1);
