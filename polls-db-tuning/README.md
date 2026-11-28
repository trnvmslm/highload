# SIS #3 - Database tuning: Polls & Voting on PostgreSQL

Database layer of the Polls & Voting service from SIS #1 (topic T8) and SIS #2, tuned step by step for its workload:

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

| | Baseline (`sql/baseline.sql`) | Tuned (`sql/indexed.sql`) |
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

All plans are in `results/plans/<stage>/`. Key lines for poll 750:

**"My vote" lookup**

```
Baseline:  Parallel Seq Scan on votes
             Rows Removed by Filter: 333346   (x3 workers)
             Buffers: shared hit=7354
           Execution Time: 65.534 ms

Indexed:   Index Only Scan using votes_pkey on votes
             Index Cond: ((poll_id = 750) AND (user_id = 749))
             Heap Fetches: 0
             Buffers: shared hit=7
           Execution Time: 0.050 ms
```

**GetResults**

```
Baseline:     Parallel Seq Scan on votes, Rows Removed by Filter: 333013 (x3)
              Execution Time: 69.287 ms

Indexed:      Index Only Scan using votes_pkey on votes, rows=1000, Heap Fetches: 0
              Execution Time: 0.400 ms

Partitioned:  Index Only Scan using votes_p3_pkey on votes_p3   <- only 1 of 4 partitions
              Execution Time: 0.212 ms
```

**Poll options**

```
Baseline:  Seq Scan on poll_options, Rows Removed by Filter: 3996
Indexed:   Bitmap Index Scan on poll_options_pkey
```

**Insert vote:** `Conflict Arbiter Indexes: votes_pkey`. The insert itself is slower with the index (0.145 → 0.320 ms), because the index must be updated. This is the price of the index, and it is why only the indexes the workload needs were added.

| Stage | poll_options | my_vote | results | insert_vote |
|---|---|---|---|---|
| 1-baseline | 0.241 | 65.534 | 69.287 | 0.145 |
| 2-indexes | 0.151 | 0.050 | 0.400 | 0.320 |
| 3-partitioning | 0.100 | 0.036 | 0.212 | 0.203 |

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

`votes` is the only large table (SIS #1: ~700 GB per year), so only it is partitioned (`sql/partitioned.sql`).

- **Why the key is `poll_id`.** In PostgreSQL a primary key of a partitioned table must contain the partition key. With `poll_id` the key stays `(poll_id, user_id)`, so "one vote per user per poll" is still enforced. Partitioning by `created_at` would break this guarantee.
- **Why RANGE, not HASH.** `poll_id` grows with time, so old polls sit in old partitions. A whole partition can be archived at once, which is the 90-day archive from SIS #1. HASH spreads old and new polls across all partitions, so nothing can be dropped.
- **Partition pruning.** A query with `poll_id = ?` touches only one partition and its 4x smaller index; the other partitions are not opened.

## 6. Connection pooling

`pgbouncer/pgbouncer.ini`: `pool_mode = transaction`, `default_pool_size = 20`.

- **Before:** every request opens a new connection to PostgreSQL. That means a TCP handshake, SCRAM authentication and a new backend process, which costs tens of ms. The query itself takes 0.05–0.4 ms.
- **After:** the application keeps its connections to PgBouncer open. PgBouncer keeps 20 warm connections to PostgreSQL and lends one for each transaction.
- **At scale:** with many stateless service pods (SIS #1), thousands of client connections share a small pool of server connections. Each PostgreSQL connection is a separate process that uses memory.
- **Prepared statements are off** (`prepare_threshold=None`). In transaction mode the next statement can go to another server connection, where a prepared statement does not exist.

## 7. Read replica

`postgres/replica.sh` clones the primary with `pg_basebackup -R` and starts it as a hot standby with asynchronous streaming replication.

- **Routing:** PgBouncer has two databases, `polls` (primary) and `polls_replica` (replica). GetPoll and GetResults go to the replica, CastVote goes to the primary.
- **Replication lag.** The replica lags slightly behind the primary.
  - Results: SIS #1 already accepts a 1–2 s lag for results.
  - "My vote" right after voting: this read should go to the primary for a few seconds (read-your-writes). The benchmark sends all reads to the replica.

## 8. Results

Measured with PostgreSQL 16 and PgBouncer 1.22 on Linux. The primary and the replica each have 1 CPU. 4000 requests per stage after 400 warm-up requests, 16 threads. Full report: `results/report.md`.

### All operations

| Stage | p50 ms | p95 ms | p99 ms | Throughput rps |
|---|---|---|---|---|
| 1-baseline | 755.59 | 953.97 | 1060.46 | 23 |
| 2-indexes | 68.22 | 104.54 | 121.35 | 232 |
| 3-partitioning | 66.48 | 100.72 | 116.67 | 238 |
| 4-pooling | 2.68 | 8.26 | 12.41 | 4976 |
| 5-replica | 2.82 | 6.37 | 8.35 | 5336 |

Baseline → final: **p95 954 → 6.4 ms, p99 1060 → 8.4 ms, throughput 23 → 5336 rps.** The SIS #1 target, p99 < 100 ms, is met.

### Per operation, p95 / p99 ms

| Stage | GetPoll | GetResults | CastVote |
|---|---|---|---|
| 1-baseline | 977.82 / 1100.99 | 921.87 / 1003.80 | 999.27 / 1092.22 |
| 2-indexes | 107.02 / 122.01 | 95.84 / 110.85 | 119.14 / 140.78 |
| 3-partitioning | 104.38 / 117.11 | 91.43 / 110.75 | 111.70 / 124.69 |
| 4-pooling | 6.16 / 8.06 | 4.31 / 6.63 | 13.46 / 16.04 |
| 5-replica | 7.23 / 8.94 | 5.48 / 7.47 | 2.23 / 3.75 |

### Archiving the oldest 250 polls (250,000 votes)

| Stage | Method | Time ms |
|---|---|---|
| 1-baseline | `DELETE FROM votes WHERE poll_id <= 250` | 240.3 |
| 2-indexes | same `DELETE` | 89.4 |
| 3-partitioning | `DETACH PARTITION` + `DROP TABLE` | 6.4 |

## 9. Explanation of every gain

**1 → 2, indexes: p99 1060 → 121 ms (9x), throughput 10x.**
- Every read and the vote check did a sequential scan of 1,000,000 rows (7,354 pages, ~65 ms). Now they do an index-only scan of 7 pages (0.05–0.4 ms), more than 100 times faster.
- The remaining ~70 ms is not the query: it is opening a new connection for every request, which is fixed in step 4.

**2 → 3, partitioning: latency about the same (p99 121 → 117 ms), archiving 89 → 6 ms (14x).**
- For point queries by `poll_id` the index was already fast. Pruning to one partition makes the results query cheaper in `EXPLAIN` (0.40 → 0.21 ms), but the request time is still dominated by connection setup.
- The real gain is maintenance:
  - `DELETE` removes 250,000 rows one by one. It writes every removed row to WAL, and the dead rows stay in the table until `VACUUM`.
  - `DETACH` + `DROP` only changes the catalog and deletes the files.
  - At SIS #1 scale (~86 million votes per day) this is the difference between minutes or hours of `DELETE` and milliseconds.

**3 → 4, pooling: p99 117 → 12.4 ms (9x), throughput 238 → 4976 rps (21x).**
- Connection setup (TCP, SCRAM, new process) was 95 % of each request. With PgBouncer and kept connections, a request is just the query and the network round trip.

**4 → 5, read replica: p99 12.4 → 8.4 ms, CastVote p99 16.0 → 3.8 ms (4x), throughput +7 %.**
- Before, 10 reads for every vote ran on the one CPU of the primary. Votes waited in the CPU queue behind reads, so CastVote had the worst latency (p50 8.3 ms).
- Now the primary only writes, and votes are fast (p50 0.8 ms).
- Reads became slightly slower (GetPoll p95 6.2 → 7.2 ms): now one replica CPU serves all reads. More replicas would spread them.
- The main effect of a replica is capacity for reads and isolation of writes from read load.

## 10. How to run

Requirements: Docker with Docker Compose.

```bash
docker compose up -d --build
docker compose run --rm bench
docker compose down -v
```

1. Start the primary, the replica and PgBouncer.
2. Run all five stages. It takes about 5 minutes; the baseline is the slow part. It writes `results/report.md` and `results/plans/`.
3. Stop everything and remove the data.

Options: `docker compose run --rm bench python -m tuning --requests 2000 --warmup 200 --threads 16`.

Ports on the host: primary 15432, replica 15433, PgBouncer 16432 (user `polls`, password `polls`).

## 11. Project structure

```
sql/
  baseline.sql       schema before tuning
  indexed.sql        composite primary keys, covering index
  partitioned.sql    + votes partitioned by RANGE (poll_id)
  seed.sql           1,000 polls, 4,000 options, 1,000,000 votes
postgres/            pg_hba.conf, replication role, replica start script
pgbouncer/           PgBouncer image and config
tuning/
  stages.py          the five stages and their settings
  connections.py     new connection per request vs kept connections, reader/writer routing
  queries.py         SQL of the workload
  workload.py        request mix and execution
  runner.py          threads, latency, p50/p95/p99
  explain.py         EXPLAIN (ANALYZE, BUFFERS) for each query
  archive.py         DELETE vs DETACH + DROP
  setup.py           create schema, seed, VACUUM ANALYZE, wait for the replica
  report.py          results/report.md
docker-compose.yml   primary, replica, pgbouncer, bench
```
