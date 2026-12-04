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
| 1-baseline | GetPoll | 1401.73 | 2009.47 | 2398.84 | 5 | 0 |
| 1-baseline | GetResults | 1304.43 | 1999.16 | 2298.79 | 5 | 0 |
| 1-baseline | CastVote | 1600.07 | 2297.46 | 2407.53 | 1 | 0 |
| 1-baseline | All | 1399.86 | 2095.98 | 2395.21 | 11 | 0 |
| 2-indexes | GetPoll | 102.08 | 185.28 | 193.40 | 70 | 0 |
| 2-indexes | GetResults | 97.72 | 178.16 | 189.16 | 73 | 0 |
| 2-indexes | CastVote | 100.62 | 182.82 | 191.18 | 14 | 0 |
| 2-indexes | All | 99.91 | 182.71 | 190.69 | 158 | 0 |
| 3-partitioning | GetPoll | 102.76 | 186.52 | 195.52 | 68 | 0 |
| 3-partitioning | GetResults | 98.59 | 180.57 | 189.49 | 71 | 0 |
| 3-partitioning | CastVote | 101.60 | 187.16 | 194.25 | 14 | 0 |
| 3-partitioning | All | 100.74 | 184.32 | 193.04 | 152 | 0 |
| 4-pooling | GetPoll | 7.38 | 12.40 | 21.28 | 1179 | 0 |
| 4-pooling | GetResults | 3.60 | 6.93 | 9.61 | 1229 | 0 |
| 4-pooling | CastVote | 6.29 | 10.29 | 26.30 | 239 | 0 |
| 4-pooling | All | 5.48 | 10.99 | 18.96 | 2647 | 0 |
| 5-replica | GetPoll | 7.11 | 11.33 | 13.90 | 1275 | 0 |
| 5-replica | GetResults | 3.53 | 6.62 | 8.68 | 1328 | 0 |
| 5-replica | CastVote | 5.88 | 9.31 | 11.87 | 258 | 0 |
| 5-replica | All | 5.24 | 10.11 | 12.79 | 2861 | 0 |

## EXPLAIN ANALYZE execution time, ms

| Stage | poll_options | my_vote | results | insert_vote |
|---|---|---|---|---|
| 1-baseline | 0.242 | 21.319 | 92.902 | 0.310 |
| 2-indexes | 0.139 | 0.064 | 0.223 | 0.166 |
| 3-partitioning | 0.127 | 0.062 | 0.246 | 0.366 |
| 4-pooling | 0.050 | 0.020 | 0.219 | 0.102 |
| 5-replica | 0.050 | 0.032 | 0.219 | 0.052 |

## Archiving the oldest 250 polls (250000 votes)

| Stage | Method | Time ms |
|---|---|---|
| 1-baseline | DELETE FROM votes | 207.3 |
| 2-indexes | DELETE FROM votes | 163.1 |
| 3-partitioning | DETACH + DROP partition | 12.7 |
