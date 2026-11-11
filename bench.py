#!/usr/bin/env python3
"""Benchmarks for the device-event pipeline.

Local (no services needed; SQLite + in-memory SQS-semantics queue):
    python bench.py

Real backends (Postgres + SQS via LocalStack; see docker-compose.yml):
    python bench.py --store postgres --dsn postgresql://postgres:postgres@localhost:5432/events \
                    --queue sqs --sqs-endpoint http://localhost:4566 --events 20000

Two scenarios:
  throughput  one consumer, preloaded queue, no faults, batch size 1 vs 10
  chaos       every fault injected at once; verifies zero loss / zero duplicates
"""
import argparse
import json
import math
import os
import platform
import random
import sqlite3
import sys
import tempfile
import threading
import time

from pipeline.consumer import Consumer, ConsumerStats
from pipeline.faults import FlakyQueue, FlakyStore
from pipeline.models import POISON_BODIES, generate
from pipeline.msgqueue import InMemoryQueue, SqsQueue
from pipeline.producer import Producer
from pipeline.store import PostgresStore, SqliteStore
from pipeline.telemetry import Sampler, recovery_metrics


def pct(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    return xs[min(len(xs) - 1, math.ceil(p / 100 * len(xs)) - 1)]


def make_store(a):
    if a.store == "sqlite":
        return SqliteStore(os.path.join(tempfile.mkdtemp(prefix="bench-"), "events.db"),
                           synchronous=a.sqlite_sync)
    s = PostgresStore(a.dsn)
    s.reset()
    return s


def make_queue(a, vt):
    if a.queue == "memory":
        return InMemoryQueue(visibility_timeout=vt, max_receive_count=5)
    import boto3
    c = boto3.client("sqs", region_name="us-east-1", endpoint_url=a.sqs_endpoint,
                     aws_access_key_id="test", aws_secret_access_key="test")
    tag = f"{int(time.time() * 1000)}-{random.randrange(10**6)}"
    dlq = c.create_queue(QueueName=f"evt-dlq-{tag}")["QueueUrl"]
    dlq_arn = c.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    url = c.create_queue(QueueName=f"evt-{tag}", Attributes={
        "VisibilityTimeout": str(max(1, math.ceil(vt))),
        "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "5"})})["QueueUrl"]
    return SqsQueue(url, dlq, client=c)


def preload(q, events, extra_bodies=()):
    res = Producer(q, sleep=lambda s: None).publish(events)
    if extra_bodies:
        inner = getattr(q, "inner", q)
        for i in range(0, len(extra_bodies), 10):
            inner.send_batch(list(extra_bodies[i:i + 10]))
    return res


def scenario_throughput(a, batch_size):
    q = make_queue(a, vt=30)
    store = make_store(a)
    events = list(generate(a.throughput_events, seed=42))
    preload(q, events)
    c = Consumer(q, store, batch_size=batch_size)
    t0 = time.perf_counter()
    c.run_until_drained()
    dt = time.perf_counter() - t0
    lat = [x * 1000 for x in c.stats.batch_latencies]
    ok = store.all_ids() == {e.event_id for e in events}
    return {
        "scenario": "throughput", "batch_size": batch_size, "events": len(events),
        "seconds": round(dt, 2), "events_per_sec": round(len(events) / dt),
        "batch_latency_ms": {"p50": round(pct(lat, 50), 2), "p95": round(pct(lat, 95), 2),
                             "p99": round(pct(lat, 99), 2)},
        "all_events_stored_exactly_once": ok and store.count() == len(events),
    }


def scenario_chaos(a, n_consumers):
    n = a.chaos_events
    vt = 0.05 if a.queue == "memory" else 2
    inner_q = make_queue(a, vt=vt)
    q = FlakyQueue(inner_q, send_fail_rate=0.05, dup_rate=0.05, seed=1)
    events = list(generate(n, seed=7))
    pub = Producer(q, sleep=lambda s: None).publish(events)
    dropped = {json.loads(b)["event_id"] for b in pub.dropped}
    expected = {e.event_id for e in events} - dropped
    poison = POISON_BODIES * 25                      # 100 malformed messages
    for i in range(0, len(poison), 10):
        inner_q.send_batch(poison[i:i + 10])

    store = FlakyStore(make_store(a), fail_before_rate=0.10, fail_after_rate=0.05, seed=2)
    consumers = []
    for i in range(n_consumers):
        rng = random.Random(1000 + i)
        consumers.append(Consumer(inner_q, store, batch_size=10, max_attempts=4,
                                  crash_after_commit=lambda r=rng: r.random() < 0.05, rng=rng))
    t0 = time.perf_counter()
    threads = [threading.Thread(target=c.run_until_drained) for c in consumers]
    [t.start() for t in threads]
    [t.join() for t in threads]
    dt = time.perf_counter() - t0

    total = ConsumerStats()
    [total.merge(c.stats) for c in consumers]
    have = store.all_ids()
    return {
        "scenario": "chaos", "consumers": n_consumers, "valid_events": n, "poison_messages": len(poison),
        "injected": {
            "producer_send_failures": q.injected_send_failures,
            "duplicate_messages_sent": q.injected_duplicates,
            "db_errors_before_write": store.injected_before,
            "db_errors_after_commit_lost_ack": store.injected_after,
            "consumer_crashes_after_commit": total.crashes,
        },
        "absorbed": {
            "producer_retries": pub.retries,
            "producer_dropped": len(pub.dropped),
            "db_retries_in_process": total.store_retries,
            "queue_redeliveries": getattr(inner_q, "redeliveries", None),
            "replayed_rows_skipped_by_on_conflict": total.duplicates_skipped,
        },
        "result": {
            "rows_in_db": len(have), "expected_rows": len(expected),
            "missing": len(expected - have), "unexpected_extra": len(have - expected),
            "dead_letter_queue_depth": inner_q.dlq_depth(),
            "seconds_to_drain": round(dt, 2),
        },
        "invariants_hold": (have == expected and store.count() == len(expected)
                            and inner_q.dlq_depth() == len(poison)),
    }


def scenario_recovery(a):
    """Steady producer + consumers + background faults, then the database goes DOWN for a few
    seconds. Samples queue backlog, DLQ depth, committed rows and injected faults 4x/second so
    dashboard.py can draw the outage and the recovery."""
    n = a.recovery_events
    if a.outage_at + a.outage_seconds >= n / a.produce_rate:
        raise SystemExit("outage must end before the producer finishes: lower --outage-at/--outage-seconds "
                         "or raise --recovery-events")
    inner_q = make_queue(a, vt=a.visibility_timeout)
    q = FlakyQueue(inner_q, send_fail_rate=0.02, dup_rate=0.05, seed=3)
    events = list(generate(n, seed=99))
    store = FlakyStore(make_store(a), fail_before_rate=0.02, fail_after_rate=0.02, seed=4)
    poison = POISON_BODIES * 25                         # 100 malformed messages, sent up front
    for i in range(0, len(poison), 10):
        inner_q.send_batch(poison[i:i + 10])

    consumers = []
    for i in range(a.recovery_consumers):
        rng = random.Random(2000 + i)
        consumers.append(Consumer(inner_q, store, batch_size=10, max_attempts=4,
                                  crash_after_commit=lambda r=rng: r.random() < 0.02, rng=rng))
    producer = Producer(q)
    done = threading.Event()
    published = [0]
    dropped_ids = set()
    marks = []

    def sample():
        return {
            "queue_depth": inner_q.depth(),
            "dlq_depth": inner_q.dlq_depth(settle=False),
            "rows": store.count(),
            "published": published[0],
            "dup_injected": q.injected_duplicates,
            "send_fail_injected": q.injected_send_failures,
            "db_err_injected": store.injected_before + store.injected_after,
            "crashes": sum(c.stats.crashes for c in consumers),
        }

    sampler = Sampler(sample, interval=0.25)

    def produce():
        t0 = time.perf_counter()
        for i in range(0, n, 10):
            chunk = events[i:i + 10]
            res = producer.publish(chunk)
            published[0] += len(chunk) - len(res.dropped)
            dropped_ids.update(json.loads(b)["event_id"] for b in res.dropped)
            wait = t0 + (i + 10) / a.produce_rate - time.perf_counter()
            if wait > 0:
                time.sleep(wait)
        done.set()

    def outage():
        time.sleep(a.outage_at)
        marks.append({"t": round(sampler.now(), 3), "label": "database outage starts"})
        store.outage = True
        time.sleep(a.outage_seconds)
        store.outage = False
        marks.append({"t": round(sampler.now(), 3), "label": "database recovers"})

    sampler.start()
    threads = [threading.Thread(target=c.run_until_drained, kwargs={"producer_done": done.is_set})
               for c in consumers]
    threads += [threading.Thread(target=produce), threading.Thread(target=outage)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    total_s = sampler.now()
    time.sleep(1.0)                                     # flat tail: shows the settled state
    series = sampler.stop()

    stats = ConsumerStats()
    [stats.merge(c.stats) for c in consumers]
    expected = {e.event_id for e in events} - dropped_ids
    have = store.all_ids()
    dlq = inner_q.dlq_depth()
    return {
        "scenario": "recovery", "consumers": len(consumers), "valid_events": n,
        "poison_messages": len(poison), "produce_rate_per_sec": a.produce_rate,
        "visibility_timeout_s": a.visibility_timeout,
        "outage": {"starts_at_s": marks[0]["t"], "ends_at_s": marks[1]["t"],
                   "seconds": round(marks[1]["t"] - marks[0]["t"], 2)},
        "background_fault_rates": {"producer_send_failure": 0.02, "duplicate_message": 0.05,
                                   "db_error_before_write": 0.02, "db_error_after_commit": 0.02,
                                   "consumer_crash_after_commit": 0.02},
        "injected": {
            "duplicate_messages_sent": q.injected_duplicates,
            "producer_send_failures": q.injected_send_failures,
            "db_errors_background": store.injected_before + store.injected_after,
            "consumer_crashes_after_commit": stats.crashes,
            "db_writes_rejected_during_outage": store.outage_errors,
        },
        "absorbed": {
            "producer_dropped": len(dropped_ids),
            "db_retries_in_process": stats.store_retries,
            "batches_left_for_redelivery": stats.batches_left_for_redelivery,
            "replayed_rows_skipped_by_on_conflict": stats.duplicates_skipped,
        },
        "result": {
            "rows_in_db": len(have), "expected_rows": len(expected),
            "missing": len(expected - have), "unexpected_extra": len(have - expected),
            "dead_letter_queue_depth": dlq, "seconds_to_finish": round(total_s, 2),
        },
        "recovery": recovery_metrics(series, marks[0]["t"], marks[1]["t"]),
        "invariants_hold": (have == expected and store.count() == len(expected) and dlq == len(poison)),
        "sampler_errors": sampler.errors, "marks": marks, "timeseries": series,
    }


def save(path, results):
    with open(path, "w") as f:
        json.dump(results, f, indent=2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--store", choices=["sqlite", "postgres"], default="sqlite")
    ap.add_argument("--dsn", default="postgresql://postgres:postgres@localhost:5432/events")
    ap.add_argument("--queue", choices=["memory", "sqs"], default="memory")
    ap.add_argument("--sqs-endpoint", default="http://localhost:4566")
    ap.add_argument("--sqlite-sync", default="FULL", choices=["FULL", "NORMAL"])
    ap.add_argument("--throughput-events", type=int, default=20000)
    ap.add_argument("--chaos-events", type=int, default=100000)
    ap.add_argument("--events", type=int, help="shortcut: sets both event counts")
    ap.add_argument("--skip-throughput", action="store_true", help="skip the throughput scenarios")
    ap.add_argument("--only", choices=["throughput", "chaos", "recovery"],
                    help="run just one scenario family")
    ap.add_argument("--recovery-events", type=int, default=20000)
    ap.add_argument("--produce-rate", type=float, default=600.0, help="recovery: events/sec produced")
    ap.add_argument("--outage-at", type=float, default=8.0, help="recovery: seconds until the DB goes down")
    ap.add_argument("--outage-seconds", type=float, default=4.0, help="recovery: how long the DB stays down")
    ap.add_argument("--visibility-timeout", type=float, default=2.0, help="recovery: queue visibility timeout (s)")
    ap.add_argument("--recovery-consumers", type=int, default=2)
    ap.add_argument("--out", default="results.json")
    a = ap.parse_args()
    if a.events:
        a.throughput_events = a.chaos_events = a.recovery_events = a.events

    env = {
        "store": a.store + (f" (sqlite {sqlite3.sqlite_version}, WAL, synchronous={a.sqlite_sync})"
                            if a.store == "sqlite" else ""),
        "queue": a.queue, "python": platform.python_version(), "cpus": os.cpu_count(),
        "platform": platform.platform(),
    }
    print(json.dumps(env), file=sys.stderr)
    results = {"environment": env, "runs": []}
    run_tp = a.only in (None, "throughput") and not a.skip_throughput
    run_chaos = a.only in (None, "chaos")
    run_rec = a.only in (None, "recovery")
    for bs in ((1, 10) if run_tp else ()):
        r = scenario_throughput(a, bs)
        results["runs"].append(r)
        print(json.dumps(r), flush=True)
        save(a.out, results)
    for nc in ((1, 4) if run_chaos else ()):
        r = scenario_chaos(a, nc)
        results["runs"].append(r)
        print(json.dumps(r), flush=True)
        save(a.out, results)
    if run_rec:
        r = scenario_recovery(a)
        results["runs"].append(r)
        print(json.dumps({k: v for k, v in r.items() if k != "timeseries"}), flush=True)
        save(a.out, results)
    if not all(r.get("invariants_hold", r.get("all_events_stored_exactly_once")) for r in results["runs"]):
        sys.exit("INVARIANT VIOLATION")


if __name__ == "__main__":
    main()
