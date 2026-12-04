# SIS #4 local benchmark

- 2026-12-04 23:42, Linux, 2 CPUs, Python 3.13.18
- 20 s per measured run, closed loop over one gRPC channel
- infrastructure: docker compose (PostgreSQL primary + replica, PgBouncer, Redis, Kafka, relay, aggregator)
- outage steps report the frozen window after the first 2 s; timelines below show the whole run

## Summary

| Step | Variant | OK /s | p50 ms | p95 ms | p99 ms | Errors | Notes |
|---|---|---|---|---|---|---|---|
| 1. Hot poll results | no cache, every read from PostgreSQL | 876 | 71.06 | 103 | 119 | 0 | DB queries/s 1,752; DB queries per read 2.00 |
| 1. Hot poll results | Redis cache-aside | 1,443 | 43.57 | 64.07 | 76.80 | 0 | DB queries/s 0.65; DB queries per read 0.00 |
| 1. Hot poll results | in-process cache 1 s + Redis | 3,983 | 14.36 | 26.34 | 36.29 | 0 | DB queries/s 0.10; DB queries per read 0.00 |
| 2. Votes on one hot poll | counter updated in the vote transaction | 980 | 31.22 | 47.02 | 59.88 | 0 | all votes counted after load, s 0.01; counter row updates per vote 0.98 |
| 2. Votes on one hot poll | outbox + Kafka + aggregator | 955 | 31.69 | 51.66 | 63.69 | 0 | all votes counted after load, s 0.01; counter row updates per vote 0.07; vote visible in results, p50 ms 780; vote visible in results, max ms 1,118 |
| 3. Kafka down for 15 s | votes during the outage | 953 | 15.91 | 26.19 | 35.71 | 0 | peak uncounted votes 13,913; caught up after recovery, s 7.07 |
| 4. Redis frozen for 15 s | no circuit breaker | 151 | 209 | 223 | 243 | 0 | mean ms 211; GetResults OK share 100.0 %; GetResults OK/s 151 |
| 4. Redis frozen for 15 s | circuit breaker | 928 | 33.13 | 49.51 | 60.64 | 0 | mean ms 34.47; GetResults OK share 100.0 %; GetResults OK/s 928 |
| 5. Read replica frozen for 15 s | no circuit breaker | 0.00 | n/a | n/a | n/a | DEADLINE_EXCEEDED 416 | mean ms 1,005; GetPoll OK share 0.0 %; GetPoll OK/s 0.00 |
| 5. Read replica frozen for 15 s | circuit breaker | 964 | 31.62 | 48.42 | 57.83 | 0 | mean ms 33.17; GetPoll OK share 100.0 %; GetPoll OK/s 964 |
| 6. Primary frozen for 15 s | no circuit breaker | 0.00 | n/a | n/a | n/a | UNAVAILABLE 832 | mean ms 503; CastVote OK share 0.0 %; CastVote OK/s 0.00; GetResults OK share 100.0 %; GetResults OK/s 64.00 |
| 6. Primary frozen for 15 s | circuit breaker | 0.00 | n/a | n/a | n/a | UNAVAILABLE 26541 | mean ms 7.84; CastVote OK share 0.0 %; CastVote OK/s 0.00; GetResults OK share 100.0 %; GetResults OK/s 2,042 |
| 7. Overload: 256 clients voting, DB pool of 4 | no limit | 682 | 355 | 460 | 487 | UNAVAILABLE 824 | refusal takes, ms 0.00 |
| 7. Overload: 256 clients voting, DB pool of 4 | at most 64 calls in flight | 497 | 231 | 317 | 361 | RESOURCE_EXHAUSTED 20579 | refusal takes, ms 85.62 |

## Timelines

### 3. Kafka down for 15 s: votes during the outage

| t, s | OK /s | errors | p99 ms | uncounted votes |
|---|---|---|---|---|
| 0-5 | 788 | 0 | 38.69 | 157 |
| 5-10 | 802 | 0 | 42.11 | 1146 |
| 10-15 | 1,003 | 0 | 30.22 | 6196 |
| 15-20 | 867 | 0 | 44.62 | 10830 |
| 20-25 | 901 | 0 | 44.14 | 13913 |
| 25-30 | 708 | 0 | 43.11 | 170 |

### 4. Redis frozen for 15 s: no circuit breaker

| t, s | OK /s | errors | p99 ms |
|---|---|---|---|
| 0-5 | 1,352 | 0 | 50.48 |
| 5-10 | 904 | 0 | 259 |
| 10-15 | 152 | 0 | 229 |
| 15-20 | 151 | 0 | 228 |
| 20-25 | 597 | 0 | 233 |
| 25-30 | 1,621 | 0 | 38.13 |

### 4. Redis frozen for 15 s: circuit breaker

| t, s | OK /s | errors | p99 ms |
|---|---|---|---|
| 0-5 | 1,607 | 0 | 49.59 |
| 5-10 | 1,251 | 0 | 67.35 |
| 10-15 | 943 | 0 | 58.36 |
| 15-20 | 886 | 0 | 67.48 |
| 20-25 | 1,196 | 0 | 59.58 |
| 25-30 | 1,585 | 0 | 40.19 |

### 5. Read replica frozen for 15 s: no circuit breaker

| t, s | OK /s | errors | p99 ms |
|---|---|---|---|
| 0-5 | 914 | 0 | 53.86 |
| 5-10 | 620 | 32 | 50.85 |
| 10-15 | 0.00 | 160 | n/a |
| 15-20 | 0.00 | 160 | n/a |
| 20-25 | 310 | 123 | 158 |
| 25-30 | 1,072 | 0 | 43.92 |

### 5. Read replica frozen for 15 s: circuit breaker

| t, s | OK /s | errors | p99 ms |
|---|---|---|---|
| 0-5 | 833 | 0 | 63.25 |
| 5-10 | 820 | 1 | 69.93 |
| 10-15 | 841 | 0 | 64.38 |
| 15-20 | 1,009 | 0 | 54.48 |
| 20-25 | 1,009 | 0 | 54.27 |
| 25-30 | 902 | 0 | 68.42 |

### 6. Primary frozen for 15 s: no circuit breaker

| t, s | OK /s | errors | p99 ms |
|---|---|---|---|
| 0-5 | 508 | 0 | 69.49 |
| 5-10 | 520 | 96 | 55.53 |
| 10-15 | 0.00 | 320 | n/a |
| 15-20 | 0.00 | 320 | n/a |
| 20-25 | 219 | 205 | 497 |
| 25-30 | 647 | 0 | 60.60 |

### 6. Primary frozen for 15 s: circuit breaker

| t, s | OK /s | errors | p99 ms |
|---|---|---|---|
| 0-5 | 580 | 0 | 61.21 |
| 5-10 | 447 | 2128 | 59.70 |
| 10-15 | 0.00 | 9565 | n/a |
| 15-20 | 0.00 | 11647 | n/a |
| 20-25 | 0.00 | 9987 | n/a |
| 25-30 | 629 | 600 | 74.85 |
