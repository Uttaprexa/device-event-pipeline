import threading
import time
import unittest

from pipeline.consumer import Consumer
from pipeline.faults import FlakyStore
from pipeline.models import generate
from pipeline.msgqueue import InMemoryQueue, SqsQueue
from pipeline.producer import Producer
from pipeline.store import TransientStoreError
from pipeline.telemetry import Sampler, rates, recovery_metrics
from tests.helpers import temp_store


class SamplerTests(unittest.TestCase):
    def test_collects_samples_and_takes_a_final_one(self):
        n = [0]

        def probe():
            n[0] += 1
            return {"x": n[0]}
        s = Sampler(probe, interval=0.01)
        s.start()
        time.sleep(0.12)
        series = s.stop()
        self.assertGreaterEqual(len(series), 5)
        self.assertEqual([r["x"] for r in series], sorted(r["x"] for r in series))
        self.assertTrue(all(b["t"] >= a["t"] for a, b in zip(series, series[1:])))

    def test_a_failing_probe_skips_the_tick_instead_of_killing_the_sampler(self):
        calls = [0]

        def probe():
            calls[0] += 1
            if calls[0] == 2:
                raise RuntimeError("transient")
            return {"x": calls[0]}
        s = Sampler(probe, interval=0.01)
        s.start()
        time.sleep(0.08)
        series = s.stop()
        self.assertEqual(s.errors, 1)
        self.assertGreaterEqual(len(series), 3)


class RateTests(unittest.TestCase):
    def test_rate_of_a_cumulative_counter(self):
        series = [{"t": i * 0.25, "rows": i * 100} for i in range(13)]   # 400 rows/s
        r = rates(series, "rows", window=1.0)
        self.assertAlmostEqual(r[-1][1], 400.0)

    def test_recovery_metrics_on_a_synthetic_outage(self):
        series = []
        rows = 0
        for i in range(0, 41):
            t = i * 0.25
            outage = 3.0 <= t < 5.0
            rows += 0 if outage else (800 if t >= 5.0 and t < 6.0 else 100)
            depth = 10 if t < 3 else (10 + int((t - 3) * 400) if outage else max(10, 800 - int((t - 5) * 800)))
            series.append({"t": t, "rows": rows, "queue_depth": depth})
        m = recovery_metrics(series, 3.0, 5.0)
        self.assertEqual(m["baseline_backlog"], 10)
        self.assertEqual(m["peak_backlog"], max(s["queue_depth"] for s in series))
        self.assertEqual(m["committed_per_sec_during_outage"], 0.0)
        self.assertGreater(m["peak_committed_per_sec_after_outage"], m["committed_per_sec_before_outage"])
        self.assertIsNotNone(m["backlog_cleared_after_s"])


class OutageAndLiveConsumerTests(unittest.TestCase):
    def test_outage_switch_rejects_every_write_then_recovers(self):
        s = FlakyStore(temp_store())
        evs = list(generate(10, seed=1))
        s.outage = True
        with self.assertRaises(TransientStoreError):
            s.insert_batch(evs)
        self.assertEqual((s.outage_errors, s.count()), (1, 0))
        s.outage = False
        self.assertEqual(s.insert_batch(evs), 10)

    def test_consumer_keeps_polling_until_the_producer_is_done(self):
        q, store = InMemoryQueue(), temp_store()
        done = threading.Event()
        c = Consumer(q, store)
        t = threading.Thread(target=c.run_until_drained, kwargs={"producer_done": done.is_set, "idle_sleep": 0.001})
        t.start()
        time.sleep(0.1)
        self.assertTrue(t.is_alive())               # queue is empty but the producer isn't done
        Producer(q).publish(generate(100, seed=5))
        done.set()
        t.join(timeout=10)
        self.assertFalse(t.is_alive())
        self.assertEqual(store.count(), 100)

    def test_consumer_without_producer_done_still_exits_on_empty_queue(self):
        q, store = InMemoryQueue(), temp_store()
        t = threading.Thread(target=Consumer(q, store).run_until_drained)
        t.start()
        t.join(timeout=5)
        self.assertFalse(t.is_alive())


class _DepthStub:
    def get_queue_attributes(self, QueueUrl, AttributeNames):
        if QueueUrl == "dlq":
            return {"Attributes": {"ApproximateNumberOfMessages": "7"}}
        return {"Attributes": {"ApproximateNumberOfMessages": "30",
                               "ApproximateNumberOfMessagesNotVisible": "12"}}


class SqsDepthTests(unittest.TestCase):
    def test_depth_is_visible_plus_in_flight_and_dlq_probe_can_skip_the_settle_sleep(self):
        q = SqsQueue("main", "dlq", client=_DepthStub())
        self.assertEqual(q.depth(), 42)
        t0 = time.perf_counter()
        self.assertEqual(q.dlq_depth(settle=False), 7)
        self.assertLess(time.perf_counter() - t0, 0.5)


if __name__ == "__main__":
    unittest.main()
