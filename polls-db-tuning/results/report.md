# Database tuning benchmark

Mixed workload: 4000 requests per stage after 400 warm-up requests, 16 threads, GetPoll : GetResults : CastVote = 5 : 5 : 1.
Data: 1,000 polls, 4,000 options, 1,000,000 votes (1,000 per poll).

## Stages

| Stage | Change |
|---|---|
| 1-baseline | Surrogate keys only, new connection per request |
| 2-indexes | Composite primary keys, covering index, ON CONFLICT |
| 3-partitioning | votes partitioned by RANGE (poll_id) |
| 4-pooling | PgBouncer in transaction mode |
| 5-replica | Reads go to the streaming replica |

## Latency

| Stage | Operation | p50 ms | p95 ms | p99 ms | Throughput rps | Errors |
|---|---|---|---|---|---|---|
| 1-baseline | GetPoll | 788.43 | 977.82 | 1100.99 | 10 | 0 |
| 1-baseline | GetResults | 724.48 | 921.87 | 1003.80 | 11 | 0 |
| 1-baseline | CastVote | 721.93 | 999.27 | 1092.22 | 2 | 0 |
| 1-baseline | All | 755.59 | 953.97 | 1060.46 | 23 | 0 |
| 2-indexes | GetPoll | 73.35 | 107.02 | 122.01 | 103 | 0 |
| 2-indexes | GetResults | 62.15 | 95.84 | 110.85 | 108 | 0 |
| 2-indexes | CastVote | 77.90 | 119.14 | 140.78 | 21 | 0 |
| 2-indexes | All | 68.22 | 104.54 | 121.35 | 232 | 0 |
| 3-partitioning | GetPoll | 70.46 | 104.38 | 117.11 | 106 | 0 |
| 3-partitioning | GetResults | 61.10 | 91.43 | 110.75 | 111 | 0 |
| 3-partitioning | CastVote | 76.40 | 111.70 | 124.69 | 22 | 0 |
| 3-partitioning | All | 66.48 | 100.72 | 116.67 | 238 | 0 |
| 4-pooling | GetPoll | 3.07 | 6.16 | 8.06 | 2217 | 0 |
| 4-pooling | GetResults | 1.66 | 4.31 | 6.63 | 2310 | 0 |
| 4-pooling | CastVote | 8.31 | 13.46 | 16.04 | 449 | 0 |
| 4-pooling | All | 2.68 | 8.26 | 12.41 | 4976 | 0 |
| 5-replica | GetPoll | 3.78 | 7.23 | 8.94 | 2377 | 0 |
| 5-replica | GetResults | 1.95 | 5.48 | 7.47 | 2477 | 0 |
| 5-replica | CastVote | 0.82 | 2.23 | 3.75 | 482 | 0 |
| 5-replica | All | 2.82 | 6.37 | 8.35 | 5336 | 0 |

## EXPLAIN ANALYZE execution time, ms

| Stage | poll_options | my_vote | results | insert_vote |
|---|---|---|---|---|
| 1-baseline | 0.241 | 65.534 | 69.287 | 0.145 |
| 2-indexes | 0.151 | 0.050 | 0.400 | 0.320 |
| 3-partitioning | 0.100 | 0.036 | 0.212 | 0.203 |
| 4-pooling | 0.065 | 0.038 | 0.203 | 0.039 |
| 5-replica | 0.062 | 0.028 | 0.200 | 0.037 |

## Archiving the oldest 250 polls (250000 votes)

| Stage | Method | Time ms |
|---|---|---|
| 1-baseline | DELETE FROM votes | 240.3 |
| 2-indexes | DELETE FROM votes | 89.4 |
| 3-partitioning | DETACH + DROP partition | 6.4 |
