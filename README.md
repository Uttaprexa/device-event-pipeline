# Device Event Pipeline: queue to Postgres

Simulated camera events (`motion`, `person_detected`, `tamper`, `offline`, ...) flow
**producer -> queue -> consumer -> Postgres**. The goal is a pipeline you can kill, flake, and
replay without losing or duplicating a row.

```
producer --(batches of 10, retry failed entries w/ jittered backoff)--> queue (SQS semantics)
queue --> consumer --(validate)--> ONE txn: INSERT ... ON CONFLICT (event_id) DO NOTHING --> delete msgs
                 |                                   (delete only AFTER commit)
                 +-- invalid msg --> dead-letter queue immediately
queue redrive policy (maxReceiveCount=5) --> DLQ for valid messages that never succeed
```

## Guarantees (and the mechanism behind each)

| Failure | What happens | Why it is safe |
|---|---|---|
| Producer send partially fails | only the failed entries are retried (backoff + full jitter) | no re-send of entries that succeeded |
| Producer re-sends after lost ack | duplicate messages reach the queue | `event_id` PRIMARY KEY + `ON CONFLICT DO NOTHING` |
| DB error before write | retried in-process, then left for redelivery | messages not deleted until commit |
| DB commit succeeds but ack is lost | retry re-sends rows already stored | replay is a no-op |
| Consumer dies between commit and delete | message redelivered after visibility timeout | replay is a no-op |
| Malformed message | dead-lettered immediately with a reason | retrying can never help; doesn't block the batch |
| Valid message that never succeeds | queue redrives to DLQ after 5 receives | alarm on DLQ depth (`infra/main.tf`) |

This is **at-least-once delivery + idempotent writes**, which gives exactly-once *effect* in the
table. It is not exactly-once delivery.

## Run it

```bash
python -m unittest discover -s tests -t . -v      # 34 tests, no dependencies
python bench.py                                    # local: SQLite + in-memory SQS-semantics queue (no services)

# real backends
docker compose up -d
pip install -r requirements.txt
python bench.py --store postgres --queue sqs --events 20000 --out results/postgres_sqs.json

# recovery run + dashboard (database outage mid-run; samples telemetry 4x/second)
python bench.py --store postgres --queue sqs --only recovery --out results/postgres_sqs_recovery.json
python dashboard.py results/postgres_sqs_recovery.json     # -> results/postgres_sqs_recovery.html
```

## Dashboard

`dashboard.py` turns a recovery run into one self-contained HTML page (inline SVG, no JavaScript, no
dependencies, light and dark mode). `bench.py --only recovery` runs a paced producer and two consumers
with background faults (2% send failures, 5% duplicates, 2% DB errors before write, 2% after commit, 2%
consumer crashes), then makes the database reject every write for a few seconds. A sampler records queue
backlog, DLQ depth, rows committed and cumulative injected faults four times a second. The page shows:

- committed vs produced throughput (falls to zero during the outage, then overshoots while the backlog drains)
- queue backlog (builds up during the outage; messages aren't deleted until their transaction commits)
- dead-letter depth (stays at the number of malformed messages: no valid message is dead-lettered)
- injected faults over time, with the outage window shaded on every chart

Screenshots of `results/postgres_sqs_recovery.html` from the Postgres + SQS run (dark mode; the page also has a light theme):

![Summary cards and throughput chart: committed throughput falls from 600/s to 0 during a 4 s database outage, then catches up at up to 1,797/s](docs/dashboard_summary_throughput.png)

![Queue backlog peaks at 2,566 messages during the outage and clears about 3 s after recovery; the dead-letter queue stays flat at 100](docs/dashboard_backlog_dlq.png)

![Cumulative injected faults over the run: duplicate messages, producer send failures, DB errors, consumer crashes](docs/dashboard_faults.png)

Design note: a valid message is dead-lettered if it is received `maxReceiveCount` times without being
deleted, so an outage longer than about `maxReceiveCount x visibility timeout` (5 x 2 s here) would start
sending valid messages to the DLQ. That is what the DLQ alarm is for, and the outage length is a parameter
(`--outage-seconds`). `tests/test_consumer.py` covers the redrive path.

## Measured results

### Real backends: PostgreSQL 16 + SQS (LocalStack 3), both in Docker on a MacBook Air (Apple silicon, macOS 15, Python 3.14)

Raw output of the final run: `results/postgres_sqs.json`. Command:
`python bench.py --store postgres --queue sqs --events 20000`.

**Correctness under simultaneous faults.** 20,000 events + 100 malformed messages. Faults are
injected by `pipeline/faults.py` at fixed rates with fixed seeds.

| | 1 consumer | 4 consumers |
|---|---|---|
| Duplicate messages sent | 1,077 | 1,077 |
| Producer send failures (retried) | 1,083 | 1,083 |
| DB errors before write | 244 | 249 |
| DB errors after commit (lost ack) | 127 | 111 |
| Consumer crashes between commit and delete | 120 | 115 |
| Replayed rows absorbed by `ON CONFLICT` | 3,264 | 3,169 |
| **Rows in DB / expected** | **20,000 / 20,000** | **20,000 / 20,000** |
| **Missing / duplicated** | **0 / 0** | **0 / 0** |
| **Dead-letter queue depth** | **100 (the malformed ones)** | **100** |

A 2,000-event smoke run gave the same result. Drain time was 26.0 s with one consumer and 9.7 s with
four, but that figure includes injected faults, in-process backoff sleeps and a 2 s visibility
timeout, so it is not a clean scaling benchmark.

**Throughput, no faults.** 20,000 events, one consumer, preloaded queue.

| Batch size | Events/sec | Batch latency p50 / p95 / p99 |
|---|---|---|
| 1 message per transaction | 148 | 6.6 / 9.7 / 11.3 ms |
| 10 messages per transaction | 1,211 | 7.6 / 10.5 / 12.3 ms |

Batching 10 messages per transaction was 8.2x faster in the final run (7.5x to 8.2x across three
runs). Per-cycle latency barely moves (6.6 ms to 7.6 ms) because each cycle is dominated by network
round trips and one commit, not by row count.

Absolute rates reflect LocalStack in Docker on a laptop with one network call per receive and per
delete; they are not production SQS/RDS throughput.

### Logic check on a local stack (SQLite + in-memory SQS-semantics queue, 1 vCPU sandbox)

Same fault-injection scenario at 100,000 events: 0 missing, 0 duplicated, DLQ = the 100 malformed
messages, in 3 of 3 runs. Raw output in `results/local_sqlite_memory_run*.json`.

### Recovery run on real backends (PostgreSQL 16 + LocalStack SQS; dashboard: `results/postgres_sqs_recovery.html`)

20,000 events produced at 600/s, 2 consumers, 2 s visibility timeout, background faults on throughout,
then a 4.0 s database outage starting at t=8.0 s (every write rejected). Raw data:
`results/postgres_sqs_recovery.json`.

| | |
|---|---|
| Committed throughput | 600/s before the outage, 0/s during, 1,797/s peak while catching up |
| Queue backlog | 48 at baseline, 2,566 at peak, back near baseline 2.8 s after recovery (includes the 2 s visibility timeout) |
| Rows stored | 20,000 / 20,000, 0 missing, 0 duplicated |
| Dead-letter queue | 100 (exactly the injected malformed messages) |
| Absorbed | 1,310 writes rejected during the outage; 1,741 replayed rows skipped by `ON CONFLICT` |

The backlog peak matches the arithmetic: 600 events/s x 4 s is about 2,400, plus about 5% injected
duplicates and the baseline. The second bump in the catch-up throughput is consistent with messages that
were in flight when the outage began becoming visible again after the 2 s visibility timeout.

## Not yet verified

- Real AWS SQS and RDS. Everything above ran against LocalStack and a local Postgres container.
- `infra/main.tf` has not been through `terraform validate`.
- Threads share a GIL, so the multi-consumer runs show concurrency safety, not CPU scaling.
