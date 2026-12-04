# Polls & Voting — Highload course project (SIS #1 – SIS #4)

One service, built step by step over the semester:

| SIS | Topic | Where |
|---|---|---|
| #1 | System design (topic T8, Polls & Voting) | [docs/sis1-design.md](docs/sis1-design.md) |
| #2 | Protocol implementation: gRPC service + REST baseline, idempotency, timeouts, retries | [docs/sis2-protocol.md](docs/sis2-protocol.md), `bench/sis2` |
| #3 | Database tuning: schema, indexes, partitioning, PgBouncer, read replica | [docs/sis3-database.md](docs/sis3-database.md), `bench/sis3`, `results/sis3` |
| **#4** | **Scale-out and resilience: caching, Kafka, resilience patterns, Kubernetes + HPA, load test, bottleneck analysis** | **this README**, `bench/sis4`, `bench/k8s`, `results/sis4` |

Since SIS #4 everything is one Python project: the gRPC service from SIS #2 runs on the PostgreSQL schema
tuned in SIS #3 (PgBouncer, partitioned `votes`, reads on the replica), and SIS #4 adds caching,
asynchronous vote counting through Kafka, resilience patterns and a Kubernetes deployment with autoscaling.

## Contents

1. [SIS #4 requirements and where they are covered](#1-sis-4-requirements-and-where-they-are-covered)
2. [Architecture](#2-architecture)
3. [Caching](#3-caching)
4. [Asynchronous processing with Kafka](#4-asynchronous-processing-with-kafka)
5. [Resilience patterns](#5-resilience-patterns)
6. [Kubernetes deployment and autoscaling](#6-kubernetes-deployment-and-autoscaling)
7. [Load test on Kubernetes](#7-load-test-on-kubernetes)
8. [Before/after measurements of each mechanism](#8-beforeafter-measurements-of-each-mechanism)
9. [Bottleneck analysis](#9-bottleneck-analysis)
10. [How to run](#10-how-to-run)
11. [Project structure](#11-project-structure)
12. [Test environment and limitations](#12-test-environment-and-limitations)

## 1. SIS #4 requirements and where they are covered

| Requirement | Implementation | Evidence |
|---|---|---|
| Caching | Redis cache-aside for poll metadata and results + 1 s in-process cache with single-flight | §3, §8 step 1: 4.5× throughput, DB reads 1,752 → 0.1 per second |
| Asynchronous processing (Kafka) | Transactional outbox → relay → Kafka topic `vote-events` (6 partitions, key = `poll_id`) → aggregator consumer group, idempotent apply | §4, §8 steps 2–3: votes keep working while Kafka is down |
| Resilience patterns | Timeouts, circuit breakers, bulkheads, retries with jitter, rate limiting, load shedding, deadline propagation, graceful degradation, health checks, graceful shutdown | §5, §8 steps 4–7 |
| Deploy to Kubernetes | `deploy/k8s`: StatefulSets for PostgreSQL primary/replica and Kafka, Deployments for API, relay, aggregator, PgBouncer, Redis; probes, PDB | §6 |
| Horizontal pod autoscaling | HPA `polls-api` on CPU, 2 → 8 pods (2 → 6 in the small-node overlay) | §7: 2 → 3 → 6 pods under load, back down after it |
| Load test | k6 gRPC, ramping arrival rate 100 → 1,000 req/s, CPU of every pod, HPA state, outbox backlog and Kafka lag sampled every 15 s | §7, `results/sis4/k8s-loadtest.md` |
| Bottleneck analysis | Ordered list of bottlenecks with the numbers that show them and the next step for each | §9 |

## 2. Architecture

```mermaid
flowchart LR
    client["Clients<br/>(k6, gRPC client)"] -->|gRPC :50051| svc["Service polls-api<br/>(NodePort / ClusterIP)"]
    svc --> api1["polls-api pod"]
    svc --> api2["polls-api pod"]
    svc --> apiN["... up to 8 pods (HPA)"]
    api1 & api2 & apiN -->|cache-aside, rate limit| redis[("Redis")]
    api1 & api2 & apiN -->|SQL| pgb["PgBouncer<br/>transaction pooling"]
    pgb -->|writes| primary[("PostgreSQL primary<br/>votes partitioned by poll_id<br/>+ vote_events outbox")]
    pgb -->|reads| replica[("PostgreSQL replica<br/>streaming replication")]
    primary -. WAL .-> replica
    relay["polls-relay"] -->|"SELECT ... FOR UPDATE SKIP LOCKED"| pgb
    relay -->|"produce, key = poll_id"| kafka[["Kafka topic vote-events<br/>6 partitions"]]
    kafka -->|consumer group results-aggregator| agg["polls-aggregator x2"]
    agg -->|batched counter update| pgb
    agg -->|fresh tallies| redis
```

**Write path (CastVote).** One SQL statement checks that the poll is open and the option exists, inserts the
vote (`ON CONFLICT DO NOTHING` = at most one vote per user per poll) and, in the same transaction, writes a row to
the `vote_events` outbox. The API answers as soon as this transaction commits. Counting happens later:

```mermaid
sequenceDiagram
    participant C as Client
    participant A as polls-api
    participant P as PostgreSQL primary
    participant R as polls-relay
    participant K as Kafka
    participant G as polls-aggregator
    participant X as Redis
    C->>A: CastVote(poll, user, option)
    A->>P: INSERT vote + INSERT vote_events (one transaction)
    P-->>A: committed
    A-->>C: ACCEPTED (or ALREADY_VOTED)
    loop every 50 ms or when a batch is full
        R->>P: lock up to 500 outbox rows (SKIP LOCKED)
        R->>K: produce (idempotent producer, acks=all)
        R->>P: delete sent rows
    end
    G->>K: poll a batch (up to 1,000 events)
    G->>P: skip events already in applied_events, add the rest to poll_options.vote_count (one statement)
    G->>K: commit offsets
    G->>X: overwrite tally:{poll} for the polls in the batch
```

**Read path (GetResults / GetPoll).** In-process cache (1–2 s) → Redis (results 10 s, poll metadata 60 s)
→ PostgreSQL replica through PgBouncer → primary if the replica is unavailable or does not have the poll yet
(read-your-writes right after CreatePoll).

The SIS #1 design planned Debezium (CDC) to move votes into Kafka. A transactional outbox gives the same
guarantee — an event exists if and only if the vote was committed — without running Kafka Connect, so it is
what this project uses; §9 lists the cost of the polling relay.

## 3. Caching

| Data | Where | TTL | Invalidation | Why this TTL |
|---|---|---|---|---|
| Poll metadata (question, options, end time, closed flag) | Redis `poll:{id}` + process memory | 60 s Redis, 2 s local | deleted on ClosePoll | changes only on close |
| Results (`tally:{id}`) | Redis + process memory | 10 s Redis, 1 s local | overwritten by the aggregator after each batch | SIS #1 allows results to lag by about a second |
| Votes per user per second | Redis `rate:{user}:{second}` | 1 s | expires | fixed-window rate limit |

- **Cache-aside**: the API reads Redis, on a miss reads PostgreSQL and fills Redis with `SET NX`, so a slow
  reader cannot overwrite a newer tally written by the aggregator.
- **Single-flight** in the in-process cache: when a hot key expires, one coroutine loads it and the others
  wait for that result, so a hot poll does not cause a stampede on Redis or the database.
- Every response carries `counted_at_epoch_ms`, so the client sees how fresh the counts are.
- If Redis is slow or down, its breaker opens and the API reads PostgreSQL directly (§5).

Effect (step 1 in §8): 876 → 3,983 OK/s, p99 119 → 36 ms, database queries 1,752/s → 0.1/s.

## 4. Asynchronous processing with Kafka

| Part | Decision | Why |
|---|---|---|
| Producer side | Transactional outbox `vote_events`, written in the vote transaction | No dual write: an event is never lost and never sent for a vote that rolled back |
| Relay | `FOR UPDATE SKIP LOCKED`, batches of 500, idempotent producer, `acks=all` | Several relays can run without sending the same row twice at the same time; broker retries do not duplicate |
| Topic | `vote-events`, 6 partitions, key = `poll_id` | Events of one poll stay in order on one partition; partitions are the unit of consumer parallelism |
| Consumer | Group `results-aggregator`, 2 replicas, batches up to 1,000 | Partitions are split between replicas; scaling up to 6 replicas needs no code change |
| Delivery | At-least-once from Kafka, **exactly-once effect** in the database | The aggregator inserts event ids into `applied_events` and counts only the newly inserted ones, in the same statement that updates the counters, then commits offsets |
| Bad messages | Events that cannot be decoded are logged, counted in a metric and skipped | One poison message must not stop counting |
| Fallback | `VOTE_COUNTER_MODE=inline` updates the counter in the vote transaction | Used as the "before" variant in §8 step 2 |

Why counting is asynchronous: a popular poll is a single hot row. With synchronous counting every vote
updates the same `poll_options` row (0.98 updates per vote in §8 step 2); with the aggregator the votes of a
batch are added in one update (0.07 updates per vote, 14× fewer), and a Kafka or aggregator outage no longer
affects voting at all (§8 step 3: 0 errors, counts caught up 7 s after Kafka came back).
The price is freshness: a vote is visible in the results after 0.8 s (p50), 1.1 s at most.

## 5. Resilience patterns

| Pattern | Where | Settings | Shown by |
|---|---|---|---|
| Timeouts | every PostgreSQL and Redis call (`guarded_call`) | DB 0.5 s, Redis 50 ms | §8 steps 4–6 |
| Circuit breaker | one per dependency: primary, replica, Redis | opens after 5 failures, half-open after 5 s | §8 steps 4–6 |
| Graceful degradation | Redis down → read PostgreSQL; replica down → read primary; primary down → reads keep working from cache and replica, votes fail fast | — | §8 steps 4–6 |
| Bulkhead | separate connection pools for primary and replica, separate pool for workers | `DB_POOL_SIZE` | §8 step 5: a frozen replica does not use up connections of the primary |
| Retries with exponential backoff and full jitter | gRPC client (`src/polls/clients`), relay and aggregator loops | gRPC: UNAVAILABLE via the channel retry policy; REST: connection errors, timeouts, 5xx; all calls are idempotent | `tests/test_retry.py`, `tests/test_clients.py` |
| Idempotency | CreatePoll by idempotency key, CastVote by `(poll_id, user_id)`, aggregator by event id | — | SIS #2, §4 |
| Rate limiting | votes per user, Redis fixed window, fails open if Redis is down | 5 votes/s per user | `tests/test_cache.py` |
| Load shedding | gRPC interceptor limits calls in flight, extra calls get RESOURCE_EXHAUSTED at once | `MAX_IN_FLIGHT=64` per pod | §8 step 7 |
| Deadline propagation | server budget = min(1 s, client deadline − 10 ms); work past the budget is cancelled | `REQUEST_BUDGET_S=1.0` | `tests/test_grpc.py` |
| Health checks | gRPC health service; readiness turns NOT_SERVING on shutdown | probes every 2 s | §6 |
| Graceful shutdown | SIGTERM → NOT_SERVING → 5 s drain → stop with 5 s grace | `terminationGracePeriodSeconds: 20` | 100 % OK while the HPA removed pods in §7 |
| Connection rebalancing | `max_connection_age` 30 s, clients reconnect and reach new pods | gRPC keeps one HTTP/2 connection, so without it new pods get no traffic | `src/polls/transport/grpc_server.py` |

## 6. Kubernetes deployment and autoscaling

`deploy/k8s/base` (applied with `kubectl apply -k`):

| Object | Kind | Notes |
|---|---|---|
| `postgres-primary`, `postgres-replica` | StatefulSet + headless Service | PVC per pod; the replica clones the primary with `pg_basebackup` on first start (`deploy/postgres/replica.sh`) |
| `pgbouncer` | Deployment + Service | transaction pooling, databases `polls` (primary) and `polls_replica` |
| `kafka` | StatefulSet + headless Service | single broker, KRaft |
| `redis` | Deployment + Service | cache and rate limiter, no persistence |
| `polls-api` | Deployment + NodePort 30051 + HPA + PDB | gRPC startup/readiness/liveness probes, `maxUnavailable: 0`, requests 250m CPU, limit 1 CPU |
| `polls-relay` | Deployment, 1 replica | outbox → Kafka |
| `polls-aggregator` | Deployment, 2 replicas | Kafka → counters + Redis |
| `polls-config`, `polls-secrets` | ConfigMap, Secret | all settings are environment variables (`src/polls/config.py`) |

HPA for `polls-api`:

```yaml
minReplicas: 2
maxReplicas: 8
metrics: cpu averageUtilization 60
behavior:
  scaleUp:   no stabilization, +2 pods per 15 s
  scaleDown: 60 s stabilization, -1 pod per 30 s
```

The API is stateless (all state is in PostgreSQL, Redis and Kafka), so it scales horizontally. Scale-up is fast
because a spike of votes is short; scale-down is slow so the HPA does not remove pods between two waves.
CPU is the right signal here: the API spends its time in Python on gRPC and protobuf work (§9).

`deploy/k8s/small-node` is an overlay for a cluster with 2 CPUs: it lowers CPU requests so all pods fit on
one node and caps the HPA at 6 pods. The load test in §7 used it.

## 7. Load test on Kubernetes

- Tool: k6 with the gRPC module (`bench/k8s/loadtest.js`), open model (`ramping-arrival-rate`), so a slow server
  does not slow down the arrival rate the way a closed loop does.
- Data: 200 polls created in `setup`; 30 % of calls go to one hot poll.
- Mix: 45 % GetResults, 45 % GetPoll, 10 % CastVote (reads dominate, as in SIS #1).
- Profile: 1 min at 100 req/s → ramp to 1,000 req/s over 3 min → 2 min at 1,000 → down to 100 in 1 min → 2 min at 100.
- `bench/k8s/sampler.py` records every 15 s: HPA desired replicas and CPU, ready API pods, CPU of every pod
  (metrics API), outbox backlog and Kafka consumer lag (from the pods' Prometheus metrics).
- Full table: [results/sis4/k8s-loadtest.md](results/sis4/k8s-loadtest.md); raw data: `results/sis4/k8s-loadtest-*.json`.

![k8s load test](docs/images/sis4-k8s-loadtest.png)

| Method | calls | OK % | p50 ms | p95 ms | p99 ms |
|---|---|---|---|---|---|
| CastVote | 25,151 | 99.9 | 30.2 | 300.4 | 489.1 |
| GetResults | 113,552 | 100.0 | 14.7 | 225.9 | 368.5 |
| GetPoll | 113,584 | 99.9 | 28.6 | 417.6 | 617.4 |

Selected 15 s phases (CPU in millicores, summed over all pods of a workload):

| t, s | target req/s | sent req/s | p50 ms | p99 ms | API pods | HPA CPU % | CPU api | CPU primary | CPU replica | outbox | Kafka lag |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 100 | 100 | 1.8 | 7.6 | 2 | 2 | 3 | 14 | 4 | 0 | 0 |
| 45 | 100 | 100 | 1.6 | 6.1 | 3 | 70 | 171 | 36 | 23 | 0 | 0 |
| 135 | 512 | 512 | 1.8 | 19.6 | 6 | 122 | 497 | 69 | 57 | 1 | 0 |
| 150 | 588 | 586 | 3.8 | 82.1 | 6 | 113 | 554 | 71 | 64 | 9 | 0 |
| 180 | 738 | 722 | 23.3 | 209.4 | 6 | 112 | 672 | 95 | 79 | 7 | 4 |
| 255 | 1,000 | 975 | 58.2 | 438.3 | 6 | 140 | 838 | 105 | 100 | 4 | 2 |
| 330 | 1,000 | 666 | 245.7 | 791.7 | 6 | 143 | 853 | 111 | 82 | 6 | 1 |
| 390 | 438 | 438 | 2.3 | 25.4 | 6 | 120 | 717 | 100 | 83 | 0 | 0 |
| 480 | 100 | 100 | 2.2 | 8.4 | 5 | 32 | 169 | 37 | 26 | 0 | 0 |

What happened:

1. **Autoscaling works.** The HPA added a pod at 30 s and went to 6 pods (the overlay's maximum) between
   105 and 135 s, when load passed ~400 req/s. After the load dropped it waited the 60 s stabilization window
   and removed pods one by one from 480 s. No pod restarted, and no calls failed while pods were added or removed.
2. **Up to ~600 req/s the SIS #1 latency target (p99 < 100 ms) holds**: p99 is 20 ms at 512 req/s and
   82 ms at 588 req/s.
3. **Above ~600 req/s the cluster is saturated.** At 1,000 req/s p99 grows to 400–800 ms, all 200 k6 VUs are
   busy and k6 could not start 17,678 iterations (sent rate 666–989 req/s instead of 1,000). Failed calls stay at
   0.1 % or less.
4. **The asynchronous path is not the bottleneck**: outbox backlog stays under 10 events and Kafka lag under 20
   at peak, so counts stay about 1 s fresh even when the API is saturated.
5. **Load shedding did not fire** (0 RESOURCE_EXHAUSTED): each pod had far fewer than 64 calls in flight. The
   API ran out of CPU before it ran out of concurrency, so the limit protects against a slow dependency
   (§8 step 7), not against CPU saturation; CPU saturation is the HPA's job.

## 8. Before/after measurements of each mechanism

`python -m bench.sis4` runs the stack from `docker-compose.yml` (PostgreSQL primary + replica, PgBouncer,
Redis, Kafka, relay, aggregator) and starts the API with different settings for each variant. Outages are
made with `docker pause` (the process freezes, connections stay open — the worst case for timeouts) for 15 s.
Closed loop over one gRPC channel, 20 s per variant. Full report with 5 s timelines:
[results/sis4/bench.md](results/sis4/bench.md).

| Step | Variant | OK /s | p50 ms | p99 ms | Errors | Notes |
|---|---|---|---|---|---|---|
| 1. Hot poll results, 64 clients | no cache | 876 | 71.1 | 119 | 0 | 1,752 DB queries/s |
| | Redis cache-aside | 1,443 | 43.6 | 76.8 | 0 | 0.65 DB queries/s |
| | in-process 1 s + Redis | **3,983** | **14.4** | **36.3** | 0 | 0.10 DB queries/s |
| 2. Votes on one hot poll, 32 clients | counter in the vote transaction | 980 | 31.2 | 59.9 | 0 | 0.98 counter row updates per vote |
| | outbox + Kafka + aggregator | 955 | 31.7 | 63.7 | 0 | **0.07** updates per vote; vote visible after 780 ms p50, 1,118 ms max |
| 3. Kafka down 15 s, 16 clients voting | outbox + Kafka | 953 | 15.9 | 35.7 | **0** | up to 13,913 votes waiting; all counted 7.1 s after Kafka came back |
| 4. Redis frozen 15 s, GetResults | no breaker | 151 | 209 | 243 | 0 | each call waits for Redis timeouts |
| | breaker | **928** | **33.1** | **60.6** | 0 | reads go to PostgreSQL |
| 5. Replica frozen 15 s, GetPoll | no breaker | **0** | — | — | 416 DEADLINE_EXCEEDED | two reads × 0.5 s timeout = whole 1 s budget |
| | breaker | **964** | **31.6** | **57.8** | 0 | reads go to the primary |
| 6. Primary frozen 15 s, votes + results | no breaker | 0 votes | — | — | 832 UNAVAILABLE | a vote fails after 503 ms; results 64/s |
| | breaker | 0 votes | — | — | 26,541 UNAVAILABLE | a vote fails after **7.8 ms**; results **2,042/s** |
| 7. Overload: 256 clients voting, DB pool of 4 | no limit | 682 | 355 | 487 | 824 UNAVAILABLE | calls wait 0.5 s for a connection, then fail |
| | at most 64 in flight | 497 | 231 | 361 | 20,579 RESOURCE_EXHAUSTED | 0 timeouts; refusal in 86 ms |

How to read it:

- **Step 2** shows no throughput gain from Kafka on this machine: the write path is limited by CPU of the
  API process, not by the counter row. The gain is in contention (14× fewer updates of the hot row) and in
  isolation (step 3). On a database with many cores and a very hot poll, row-lock waits on the counter would
  be the limit of the synchronous variant.
- **Step 6** cannot keep votes working — a vote must be written to the primary, and accepting it anywhere
  else would risk losing it. What the breaker changes: a vote fails in 8 ms instead of holding a worker for
  0.5 s, and because workers are not stuck, results keep being served from cache at 2,042/s instead of 64/s.
  After the primary comes back votes recover within 2–5 s (the breaker's half-open delay).
- **Step 7** is a trade-off, not a free win: without a limit 824 votes waited the full 0.5 s and still failed,
  and p99 of successful votes was 487 ms; with the limit nobody waits into a timeout and successful votes are
  faster, but refusals still cost CPU on the same 2 cores, so goodput fell from 682 to 497/s. The limit should
  follow the slowest dependency (here 4 DB connections, so 16–32 would fit better than 64).

## 9. Bottleneck analysis

Ordered from the first limit the system hits to the next ones.

| # | Bottleneck | Evidence | What was done / next step |
|---|---|---|---|
| 1 | **CPU of the node** | §7: after 6 pods the sent rate stays at ~900 req/s and latency grows, while the HPA shows 140 % CPU of requests; the API pods together use ~0.85 CPU, PostgreSQL ~0.2, everything else ~0.2, and k6 runs on the same 2-CPU node | More pods do not help once the node is full. Next step: more nodes (Cluster Autoscaler), the load generator on its own machine, realistic CPU requests (`base` uses 250m) so the scheduler does not pack more pods than the node can run |
| 2 | **CPU per request in the API (Python, gRPC, protobuf)** | §7: ~0.85 CPU for ~900 req/s ≈ 1 ms of CPU per call; §8 step 2: the write path is CPU-bound, not DB-bound | Stateless API + HPA (done). Next: uvloop, several worker processes per pod, more cores per node |
| 3 | **Database reads for hot results** | §8 step 1: 1,752 queries/s without cache | Two-level cache: 0.1 queries/s, 4.5× throughput (done) |
| 4 | **Hot counter row on a popular poll** | §8 step 2: 0.98 row updates per vote with synchronous counting | Kafka + batched aggregation: 0.07 updates per vote (done). Price: ~0.8 s freshness |
| 5 | **GetPoll "my vote" lookup** | §7: GetPoll has the highest p99 (617 ms); it is the only read that always reaches the database because the answer is per user; replica CPU follows the GetPoll rate | Served by the replica (done). Next: more replicas behind PgBouncer, a short per-user cache entry written on CastVote |
| 6 | **Single primary for writes** | §8 step 6: no votes while the primary is down | Votes fail fast and reads keep working (done). Next: automatic failover (Patroni) and sharding by `poll_id` as planned in SIS #1 |
| 7 | **Outbox relay** | §7: backlog < 10, lag < 20 at 100 votes/s; the relay polls the outbox every 50 ms even when idle | Not a bottleneck at this load. Next: several relays (SKIP LOCKED already allows it), more topic partitions and aggregator replicas, or Debezium CDC instead of polling |

Summary: caching and asynchronous counting removed the database as the first bottleneck — at peak PostgreSQL
used ~0.2 CPU while the API used ~0.85. The system now scales by adding API pods, and on the test cluster it
stopped scaling at the node's CPU, not inside the application.

## 10. How to run

Requirements: Docker (Docker Desktop with WSL 2 or Docker Engine inside WSL), Python 3.12, `make`;
for Kubernetes also `kind`, `kubectl` and `k6`. On Windows run everything inside WSL.

```bash
make install            # .venv with the project and dev tools
make lint test          # ruff + unit tests (no database needed)

make up                 # PostgreSQL primary + replica, PgBouncer, Redis, Kafka, API, relay, aggregator
make test-pg            # PostgreSQL tests against the compose database
make bench-sis4         # §8, writes results/sis4/bench.md and bench.json
make down

make k8s-cluster        # kind cluster "polls" + metrics-server
make k8s-up             # build images, load them into kind, apply deploy/k8s/base, wait for rollout
kubectl -n polls get pods,hpa
make k8s-loadtest       # §7, writes results/sis4/k8s-loadtest.md and the chart
make k8s-down
```

On a small machine use the overlay: `make k8s-up K8S_OVERLAY=deploy/k8s/small-node`. Load test options:
`.venv/bin/python -m bench.k8s --target localhost:30051 --base-rps 100 --peak-rps 1000 --max-vus 200`.
Older benchmarks: `make bench-sis2`, `make bench-sis3` (see the docs of those assignments).

Main settings (environment variables, defaults in `src/polls/config.py`):

| Variable | Default | Meaning |
|---|---|---|
| `STORAGE` | `postgres` | `memory` runs the SIS #2 in-memory store |
| `VOTE_COUNTER_MODE` | `outbox` | `inline` counts in the vote transaction |
| `CACHE_ENABLED`, `LOCAL_CACHE_ENABLED` | `true` | Redis cache, in-process cache |
| `BREAKERS_ENABLED` | `true` | circuit breakers |
| `DB_TIMEOUT_S`, `REDIS_TIMEOUT_S` | `0.5`, `0.05` | dependency timeouts |
| `REQUEST_BUDGET_S` | `1.0` | server-side budget per call |
| `MAX_IN_FLIGHT` | `64` | load shedding limit per process, `0` = off |
| `VOTES_PER_USER_PER_SECOND` | `5` | rate limit |

## 11. Project structure

```
proto/polls/v1/polls.proto      gRPC contract (SIS #2, + counted_at_epoch_ms)
src/polls/
  service.py                    business rules, independent of storage and transport
  postgres.py                   PostgreSQL store: CTE writes, outbox, replica reads with fallback
  memory.py                     in-memory store (SIS #2)
  cache.py                      in-process + Redis caches, Redis rate limiter
  resilience.py                 timeouts, circuit breaker, backoff, in-flight limiter
  relay.py, aggregator.py       outbox -> Kafka -> counters
  kafka.py, events.py           topic setup, producer, event format
  transport/                    gRPC server (interceptors, health), REST baseline
  clients/                      gRPC and REST clients with retries
  metrics.py, config.py, wiring.py, main.py
db/schema.sql                   tuned schema from SIS #3 + outbox tables
deploy/k8s/base, small-node     Kubernetes manifests (kustomize)
deploy/postgres, deploy/pgbouncer
docker-compose.yml, Dockerfile, Makefile
bench/sis2, bench/sis3          benchmarks of SIS #2 and SIS #3
bench/sis4                      before/after benchmark of caching, Kafka and resilience
bench/k8s                       k6 load test, sampler, report, chart
results/                        measured results
docs/                           SIS #1–#3 write-ups and images
tests/                          unit and PostgreSQL tests
```

## 12. Test environment and limitations

- Results in `results/sis4` were measured on a Linux VM with **2 vCPU and 8 GB RAM**. The Kubernetes test ran
  on single-node k3s v1.31 with the `small-node` overlay (the same manifests run on kind with
  `deploy/k8s/kind-cluster.yaml`), and k6 ran on the same VM, so it took CPU from the cluster.
- The Kafka container in these runs was a single-node, Kafka-protocol-compatible broker used under the
  `apache/kafka:3.9.0` tag, because the official image could not be pulled on that VM. Re-running
  `make bench-sis4` and `make k8s-loadtest` on a machine with the official image refreshes all numbers.
- One node means one failure domain: PodDisruptionBudget and several API replicas protect against pod
  restarts, not against losing the node. PostgreSQL failover is not automated.
- Kafka runs as one broker with replication factor 1; in production it would be 3 brokers with
  `min.insync.replicas=2`.
