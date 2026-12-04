INSERT INTO polls (owner_id, question, created_at, ends_at)
SELECT 1 + g % 50000, 'Question ' || g, now() - interval '1 day', now() + interval '7 days'
FROM generate_series(1, 1000) AS g;

INSERT INTO poll_options (poll_id, option_id, text)
SELECT p, o, 'Option ' || o
FROM generate_series(1, 1000) AS p, generate_series(1, 4) AS o;

SELECT setseed(0.42);

INSERT INTO votes (poll_id, user_id, option_id, created_at)
SELECT 1 + g % 1000, g, 1 + floor(random() * 4)::int, now() - random() * interval '1 day'
FROM generate_series(1, 1000000) AS g;
