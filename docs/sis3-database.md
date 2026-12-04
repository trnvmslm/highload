# SIS #3 — Database tuning: Polls & Voting on PostgreSQL

> Part of the [Polls & Voting project](../README.md). Since SIS #4 the service itself runs on the tuned
> schema (`db/schema.sql`: composite keys, covering index, `votes` partitioned by `poll_id`), behind PgBouncer,
> with reads on the replica. The before/after benchmark below uses its own database, `polls_bench`.

Database layer of the Polls and Voting service, tuned step by step for its workload:

1. schema and indexes designed for the queries;
2. query plans checked with `EXPLAIN ANALYZE`;
3. the `votes` table partitioned;
4. connection pooling with PgBouncer;
5. reads moved to a streaming read replica.

Every step is measured with the same benchmark, so each gain is shown as before/after p95/p99.

## 1. Workload

The queries come from the SIS #1 API. SIS #1 assumes that results are read 10 times more often than votes are cast, so the benchmark mix is **GetPoll : GetResults : CastVote = 5 : 5 : 1**.

| Operation | SQL | Runs on |
|---|---|---|
| GetPoll | poll with its options + "my vote" lookup by `(poll_id, user_id)` | reader |
| GetResults | `count(*) ... WHERE poll_id = ? GROUP BY option_id` | reader |
| CastVote | insert one vote, at most one vote per user per poll | writer |

Data: 1,000 polls, 4,000 options, 1,000,000 votes (1,000 votes per poll).

## 2. Architecture

```mermaid
flowchart LR
    B[Benchmark<br/>16 threads] -->|stages 1-3:<br/>new connection per request| P
    B -->|stages 4-5| PB[PgBouncer<br/>transaction pooling]
    PB -->|writes| P[(Primary<br/>1 CPU)]
    PB -->|stage 5: reads| R[(Read replica<br/>1 CPU)]
    P -->|WAL streaming replication| R
```

Each Postgres container is limited to 1 CPU, so the primary and the replica behave like two separate servers.

## 3. Schema and indexes

```mermaid
erDiagram
    polls ||--|{ poll_options : has
    polls ||--o{ votes : receives
    polls {
        bigint poll_id PK
        int owner_id
        varchar question
        timestamptz created_at
        timestamptz ends_at
    }
    poll_options {
        bigint poll_id PK
        smallint option_id PK
        varchar text
    }
    votes {
        bigint poll_id PK
        int user_id PK
        smallint option_id "INCLUDE in PK index"
        timestamptz created_at
    }
```

| | Baseline (`bench/sis3/sql/baseline.sql`) | Tuned (`bench/sis3/sql/indexed.sql`) |
|---|---|---|
| `poll_options` key | surrogate `id`, no index on `poll_id` | `PRIMARY KEY (poll_id, option_id)` |
| `votes` key | surrogate `id` only | `PRIMARY KEY (poll_id, user_id) INCLUDE (option_id)` |
| CastVote | `SELECT` to check, then `INSERT` | `INSERT ... ON CONFLICT (poll_id, user_id) DO NOTHING` |

Why this design:

- **One index serves all three vote queries.** `(poll_id, user_id)`:
  - enforces "one vote per user per poll";
  - finds "my vote" by the full key;
  - finds all votes of a poll by its prefix `poll_id`.
- **`INCLUDE (option_id)` makes the index covering.** GetResults and "my vote" read `option_id` straight from the index (Index Only Scan), without visiting the table.
- **Foreign key columns are indexed.** PostgreSQL does not index them automatically; the baseline scans the whole `poll_options` table to find 4 options.
- **No other indexes.** No query filters by `votes.created_at` or by `user_id` alone, and every extra index makes each insert slower.
- **`ON CONFLICT` fixes correctness too.** The baseline check-then-insert has a race: two parallel requests both see "no vote" and both insert. With the primary key, the database guarantees uniqueness.

## 4. Query plans (EXPLAIN ANALYZE)

All plans are in `results/sis3/plans/<stage>/`. Key lines for poll 750:

**"My vote" lookup**

```
Baseline:  Parallel Seq Scan on votes
             Rows Removed by Filter: ~333,000   (x3 workers)
             Buffers: ~7,350 pages
           Execution Time: 21.319 ms

Indexed:   Index Only Scan using votes_pkey on votes
             Index Cond: ((poll_id = 750) AND (user_id = 749))
             Heap Fetches: 0
             Buffers: 7 pages
           Execution Time: 0.064 ms
```

**GetResults**

```
Baseline:     Parallel Seq Scan on votes, Rows Removed by Filter: ~333,000 (x3)
              Execution Time: 92.902 ms

Indexed:      Index Only Scan using votes_pkey on votes, rows=1000, Heap Fetches: 0
              Execution Time: 0.223 ms

Partitioned:  Index Only Scan using votes_p3_pkey on votes_p3   <- only 1 of 4 partitions
              Execution Time: 0.246 ms
```

**Poll options**

```
Baseline:  Seq Scan on poll_options, Rows Removed by Filter: 3996
Indexed:   Bitmap Index Scan on poll_options_pkey
```

**Insert vote:** `Conflict Arbiter Indexes: votes_pkey`, so the primary key itself rejects a duplicate vote. One insert takes 0.1–0.4 ms in every stage; the difference between stages is within the noise of a single measurement. Each index still adds work to every insert, which is why only the indexes the workload needs were added.

| Stage | poll_options | my_vote | results | insert_vote |
|---|---|---|---|---|
| 1-baseline | 0.242 | 21.319 | 92.902 | 0.310 |
| 2-indexes | 0.139 | 0.064 | 0.223 | 0.166 |
| 3-partitioning | 0.127 | 0.062 | 0.246 | 0.366 |

Execution time in ms, from one `EXPLAIN (ANALYZE, BUFFERS)` per query.

## 5. Partitioning

```mermaid
flowchart LR
    V[votes<br/>PARTITION BY RANGE poll_id] --> P1[votes_p1<br/>polls 1-250<br/>oldest]
    V --> P2[votes_p2<br/>251-500]
    V --> P3[votes_p3<br/>501-750]
    V --> P4[votes_p4<br/>751-1000<br/>newest]
    P1 -.->|DETACH + DROP<br/>instead of DELETE| A[(archive)]
```

`votes` is the only large table (SIS #1: ~700 GB per year), so only it is partitioned (`bench/sis3/sql/partitioned.sql`).

- **Why the key is `poll_id`.** In PostgreSQL a primary key of a partitioned table must contain the partition key. With `poll_id` the key stays `(poll_id, user_id)`, so "one vote per user per poll" is still enforced. Partitioning by `created_at` would break this guarantee.
- **Why RANGE, not HASH.** `poll_id` grows with time, so old polls sit in old partitions. A whole partition can be archived at once, which is the 90-day archive from SIS #1. HASH spreads old and new polls across all partitions, so nothing can be dropped.
- **Partition pruning.** A query with `poll_id = ?` touches only one partition and its 4x smaller index; the other partitions are not opened.

## 6. Connection pooling

`deploy/pgbouncer/pgbouncer.ini`: `pool_mode = transaction`, `default_pool_size = 20`.

- **Before:** every request opens a new connection to PostgreSQL. That means a TCP handshake, SCRAM authentication and a new backend process, which costs tens of ms. The query itself takes 0.05–0.4 ms.
- **After:** the application keeps its connections to PgBouncer open. PgBouncer keeps 20 warm connections to PostgreSQL and lends one for each transaction.
- **At scale:** with many stateless service pods (SIS #1), thousands of client connections share a small pool of server connections. Each PostgreSQL connection is a separate process that uses memory.
- **Prepared statements are off** (`prepare_threshold=None`). In transaction mode the next statement can go to another server connection, where a prepared statement does not exist.

## 7. Read replica

`deploy/postgres/replica.sh` clones the primary with `pg_basebackup -R` and starts it as a hot standby with asynchronous streaming replication.

- **Routing:** PgBouncer has two databases, `polls` (primary) and `polls_replica` (replica). GetPoll and GetResults go to the replica, CastVote goes to the primary.
- **Replication lag.** The replica lags slightly behind the primary.
  - Results: SIS #1 already accepts a 1–2 s lag for results.
  - "My vote" right after voting: this read should go to the primary for a few seconds (read-your-writes). The benchmark sends all reads to the replica.

## 8. Results

Measured with `docker compose` on a Windows laptop (Docker in WSL2): PostgreSQL 16, PgBouncer, each Postgres container limited to 1 CPU. 4000 requests per stage after 400 warm-up requests, 16 threads. Full report: `results/sis3/report.md`.

### All operations

| Stage | p50 ms | p95 ms | p99 ms | Throughput rps |
|---|---|---|---|---|
| 1-baseline | 1399.86 | 2095.98 | 2395.21 | 11 |
| 2-indexes | 99.91 | 182.71 | 190.69 | 158 |
| 3-partitioning | 100.74 | 184.32 | 193.04 | 152 |
| 4-pooling | 5.48 | 10.99 | 18.96 | 2647 |
| 5-replica | 5.24 | 10.11 | 12.79 | 2861 |

Baseline → final: **p95 2096 → 10.1 ms, p99 2395 → 12.8 ms, throughput 11 → 2861 rps.** The SIS #1 target, p99 < 100 ms, is met.

### Per operation, p95 / p99 ms

| Stage | GetPoll | GetResults | CastVote |
|---|---|---|---|
| 1-baseline | 2009.47 / 2398.84 | 1999.16 / 2298.79 | 2297.46 / 2407.53 |
| 2-indexes | 185.28 / 193.40 | 178.16 / 189.16 | 182.82 / 191.18 |
| 3-partitioning | 186.52 / 195.52 | 180.57 / 189.49 | 187.16 / 194.25 |
| 4-pooling | 12.40 / 21.28 | 6.93 / 9.61 | 10.29 / 26.30 |
| 5-replica | 11.33 / 13.90 | 6.62 / 8.68 | 9.31 / 11.87 |

### Archiving the oldest 250 polls (250,000 votes)

| Stage | Method | Time ms |
|---|---|---|
| 1-baseline | `DELETE FROM votes WHERE poll_id <= 250` | 207.3 |
| 2-indexes | same `DELETE` | 163.1 |
| 3-partitioning | `DETACH PARTITION` + `DROP TABLE` | 12.7 |

## 9. Explanation of every gain

**1 → 2, indexes: p99 2395 → 191 ms (12x), throughput 11 → 158 rps (14x).**
- Every read and the vote check did a sequential scan of 1,000,000 rows (~7,350 pages, 21–93 ms). Now they do an index-only scan of 7 pages (0.06–0.22 ms), hundreds of times faster.
- The remaining ~100 ms is not the query: it is opening a new connection for every request, which is fixed in step 4.

**2 → 3, partitioning: latency about the same (p99 191 → 193 ms), archiving 163 → 12.7 ms (13x).**
- For point queries by `poll_id` the index was already fast. The plan shows pruning (only `votes_p3` is scanned), but reading 1,000 index entries costs the same in a big or a small index, so request time does not change.
- The real gain is maintenance:
  - `DELETE` removes 250,000 rows one by one. It writes every removed row to WAL, and the dead rows stay in the table until `VACUUM`.
  - `DETACH` + `DROP` only changes the catalog and deletes the files.
  - At SIS #1 scale (~86 million votes per day) this is the difference between minutes or hours of `DELETE` and milliseconds.

**3 → 4, pooling: p99 193 → 19 ms (10x), throughput 152 → 2647 rps (17x).**
- Connection setup (TCP, SCRAM, new process) was 95 % of each request (p50 100.7 → 5.5 ms). With PgBouncer and kept connections, a request is just the query and the network round trip.

**4 → 5, read replica: p99 19.0 → 12.8 ms, CastVote p99 26.3 → 11.9 ms (2.2x), throughput +8 %.**
- Before, 10 reads for every vote ran on the one CPU of the primary. Under that load some requests waited in the CPU queue, so the tail was long: CastVote p99 26.3 ms and GetPoll p99 21.3 ms.
- Now reads run on the replica's CPU and the primary only writes, so the tail shrinks for all operations.
- p50 barely changes (5.5 → 5.2 ms): a single request was already fast. The replica adds capacity and removes queueing, which shows in p99 and throughput.

## 10. How to run

From the project root (see the main README for `make install`):

```bash
make infra
make bench-sis3
docker compose down -v
```

1. Start the primary, the replica, PgBouncer, Redis and Kafka (`docker compose up -d --build`).
2. Run all five stages against the `polls_bench` database. It takes about 5 minutes; the baseline is the slow part. It writes `results/sis3/report.md` and `results/sis3/plans/`.
3. Stop everything and remove the data.

Options: `.venv/bin/python -m bench.sis3 --requests 2000 --warmup 200 --threads 16`.

Ports on the host: primary 15432, replica 15433, PgBouncer 16432 (user `polls`, password `polls`).

## 11. Project structure

```
bench/sis3/
  sql/baseline.sql     schema before tuning
  sql/indexed.sql      composite primary keys, covering index
  sql/partitioned.sql  + votes partitioned by RANGE (poll_id)
  sql/seed.sql         1,000 polls, 4,000 options, 1,000,000 votes
  stages.py            the five stages and their settings
  connections.py       new connection per request vs kept connections, reader/writer routing
  queries.py           SQL of the workload
  workload.py          request mix and execution
  runner.py            threads, latency, p50/p95/p99
  explain.py           EXPLAIN (ANALYZE, BUFFERS) for each query
  archive.py           DELETE vs DETACH + DROP
  setup.py             create schema, seed, VACUUM ANALYZE, wait for the replica
  report.py            results/sis3/report.md
deploy/postgres/       pg_hba.conf, replication role and databases, replica start script
deploy/pgbouncer/      PgBouncer image and config
docker-compose.yml     primary, replica, PgBouncer (+ Redis, Kafka and the service since SIS #4)
```
