DROP TABLE IF EXISTS votes, poll_options, polls;

CREATE TABLE polls (
    poll_id    bigserial PRIMARY KEY,
    owner_id   int NOT NULL,
    question   varchar(255) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    ends_at    timestamptz NOT NULL
);

CREATE TABLE poll_options (
    id        bigserial PRIMARY KEY,
    poll_id   bigint NOT NULL REFERENCES polls (poll_id),
    option_id smallint NOT NULL,
    text      varchar(255) NOT NULL
);

CREATE TABLE votes (
    id         bigserial PRIMARY KEY,
    poll_id    bigint NOT NULL,
    user_id    int NOT NULL,
    option_id  smallint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
