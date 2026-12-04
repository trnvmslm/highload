# SIS #1 — System design: Polls & Voting (topic T8)

> Part of the [Polls & Voting project](../README.md). This is the design document submitted for SIS #1,
> kept as it was. SIS #2–#4 implement it step by step; where the implementation differs from the design,
> the main README says why.

## 1. Requirements

**Functional requirements**

1. A user can create a poll that contains a question, 2–10 options and an end time.
2. A user can vote only once in a poll, for one option.
3. A user can see the results: vote count and percent for each option.
4. The creator of a poll can close it early; otherwise the poll closes automatically at its end time.

**Non-functional requirements**

1. Peak voting load: ~3,000 RPS
2. Concurrently active polls: 100,000
3. Latency: p99 < 100 ms for voting and for reading results
4. Vote consistency: strong, no duplicate votes
5. Availability: 99.9%

**Assumptions for the estimates**

1. Peak traffic is 3 times higher than average
2. Results are read 10 times more often than votes are cast
3. A poll is open for a week on average.
4. An active user votes ~2 times per day on average.

## 2. Entity model

**User**

| Field | Type | Size |
|---|---|---|
| user_id | int | 4B |

**Poll**

| Field | Type | Size |
|---|---|---|
| poll_id | bigint | 8B |
| owner_id | int, fk to user | 4B |
| question | varchar(255) | ~150B |
| options | `list<PollOption>` | |
| is_active | bool | 1B |
| created_at | timestamp | 8B |
| ends_at | timestamp | 8B |

Total: ~179B

**PollOption**

| Field | Type | Size |
|---|---|---|
| poll_id | bigint, fk to poll | 8B |
| option_id | smallint | 2B |
| text | varchar(255) | ~150B |
| vote_count | bigint | 8B |

Total: ~168B per option

**Vote**

| Field | Type | Size |
|---|---|---|
| poll_id | bigint, fk to poll | 8B |
| user_id | int, fk to user | 4B |
| option_id | smallint, fk to PollOption | 2B |
| created_at | timestamp | 8B |

Total: 22B

## 3. Capacity estimates

**Traffic**

- Votes, peak: ~3,000 RPS
- Votes, average: 3,000 / 3 = ~1,000 RPS
- Votes per day: 1,000 * 86,400 s = ~86,000,000
- Results reads, peak: 3,000 * 10 = ~30,000 RPS
- Poll creation: 100,000 / 7 days = ~14,300 polls per day = ~0.2 RPS
- DAU: 86,000,000 votes per day / ~2 votes per user = ~43,000,000 DAU

**Storage**

- Votes per day: 86,000,000 * 22 B = ~1.9 GB per day
- Votes per year: 1.9 GB * 365 = ~700 GB per year
- One poll with 10 options: 179 B + 10 * 168 B = ~1.9 KB
- Polls per year: 1.9 KB * 14,300 * 365 = ~10 GB per year, negligible

**Redis**

- Counters: 100,000 polls * 10 options * 10 B (option_id + count) = ~10 MB
- Poll metadata: 100,000 polls * ~1.7 KB (question + option texts) = ~170 MB

## 4. API model

| Endpoint | What it does | Answer |
|---|---|---|
| `POST /v1/polls` | create a poll | 201 |
| `GET /v1/polls/{poll_id}` | poll, options, status, my vote | 200 |
| `POST /v1/polls/{poll_id}/votes` | vote | 201 / 200 / 409 |
| `GET /v1/polls/{poll_id}/results` | results | 200 |
| `POST /v1/polls/{poll_id}/close` | close the poll(creator only) | 200 |

## 5. Scaling type

1. Horizontally - services (Poll, Vote, Results) are stateless, we add more pods behind the load balancer.
2. Read replicas - votes are written to the master, polls and results are read from replicas.
3. Sharding by poll_id – all votes of one poll are on one shard, so the “already voted” check and counting are local. 4 shards, ~45 GB of hot data per shard. We shard not because of volume or RPS (one Postgres handles both), but to limit the blast radius: if one shard fails, only 1/4 of polls are affected. It also leaves room for growth without resharding.
4. Cache - Redis Cluster for counters and poll metadata (~180 MB), so 30,000 RPS of reads do not go to the database.
5. AZ zones - services and replicas are spread across 3 availability zones.
6. Hot poll - one popular poll gets most of the traffic, so reads go through cache and counters are updated in batches, not on every vote.

## 6. Architecture

![SIS #1 architecture](images/sis1-architecture.png)

The source of the diagram is [sis1-architecture.excalidraw](sis1-architecture.excalidraw) (open it at excalidraw.com).

A double click or two devices voting at once:

![Double vote](images/sis1-double-click.png)

## 7. Failure modes

1. **Vote / Results Service pod crashes.** User sees: nothing or one retry. Data is safe: services are stateless. Mitigation: LB health checks, HPA starts a new pod; a retry is safe because of the PK.
2. **Double click or two devices at the same time.** User sees: the second request gets 200 or 409. Data is safe: PK (poll_id, user_id). Mitigation: uniqueness at the DB level, not at the application level.
3. **Postgres shard primary fails.** User sees: 503 on votes in 1/4 of polls for 10–30 s. Data is safe: the sync replica has all committed votes. Mitigation: Patroni does failover; the client retries with exponential backoff; the other shards keep working.
4. **Redis node fails.** User sees: results lag up to ~5 s instead of 1–2 s. Data is safe: counters are derived data, the truth is in votes. Mitigation: a replica in Redis Cluster becomes master; until then Results Service falls back to poll_options.vote_count in Postgres (the aggregator flushes it every 5 s); counters in Redis are rebuilt with GROUP BY over votes.
5. **Kafka or Debezium is down.** User sees: voting works, results “freeze”. Data is safe: votes are already in the DB; the Debezium replication slot keeps the WAL on the primary until it is read. Risk: during a long outage the WAL fills the primary’s disk and voting stops. Mitigation: alert on consumer lag and on the size of the replication slot; max_slot_wal_keep_size (e.g. 50 GB) caps how much WAL the slot can hold. After recovery Debezium continues from the last position. If the limit was exceeded, Postgres drops the slot, Debezium takes a new snapshot and the counters in Redis are rebuilt with GROUP BY over votes. updated_at in the response shows the lag.
6. **Aggregator crashes in the middle of a batch.** User sees: nothing. Data is safe: Kafka delivers the events again. Mitigation: the LSN check in the Lua script drops already counted events, an exactly-once effect.
7. **Viral poll (all traffic to one poll_id).** User sees: nothing. Mitigation: INSERT without locks, batching in the aggregator, L1 cache 1 s, and a sharded counter if needed.
8. **Vote at the moment of closing.** User sees: maybe 201, but the vote does not get into the final result. Mitigation: the final count uses the filter created_at <= ends_at. On early close ends_at is set to now(), so the filter works for both cases. Both timestamps are set by the DB clock (polls and votes of one poll are on the same shard), so app server clock drift does not matter.
9. **Bots and vote manipulation.** User sees: 429. Mitigation: rate limit per user and IP on the API Gateway; only authorized users can vote.
10. **A whole AZ fails.** User sees: a short latency increase. Data is safe: pods and replicas are spread across 3 AZs. Mitigation: the Postgres sync replica is in another AZ; Redis and Kafka are also spread across AZs.
