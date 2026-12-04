DROP TABLE IF EXISTS votes, poll_options, polls;

CREATE TABLE polls (
    poll_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_id   int NOT NULL,
    question   varchar(255) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    ends_at    timestamptz NOT NULL
);

CREATE TABLE poll_options (
    poll_id   bigint NOT NULL REFERENCES polls (poll_id),
    option_id smallint NOT NULL,
    text      varchar(255) NOT NULL,
    PRIMARY KEY (poll_id, option_id)
);

CREATE TABLE votes (
    poll_id    bigint NOT NULL,
    user_id    int NOT NULL,
    option_id  smallint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (poll_id, user_id) INCLUDE (option_id)
) PARTITION BY RANGE (poll_id);

CREATE TABLE votes_p1 PARTITION OF votes FOR VALUES FROM (1) TO (251);
CREATE TABLE votes_p2 PARTITION OF votes FOR VALUES FROM (251) TO (501);
CREATE TABLE votes_p3 PARTITION OF votes FOR VALUES FROM (501) TO (751);
CREATE TABLE votes_p4 PARTITION OF votes FOR VALUES FROM (751) TO (1001);
