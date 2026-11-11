import re
import unittest
import xml.etree.ElementTree as ET
from types import SimpleNamespace

import bench
import dashboard


def fake_results():
    ts = [{"t": i * 0.25, "queue_depth": 50 + (i * 40 if 12 <= i < 20 else 0), "dlq_depth": 100 if i > 1 else 0,
           "rows": i * 100, "published": i * 100, "dup_injected": i, "send_fail_injected": i,
           "db_err_injected": i // 2, "crashes": i // 3} for i in range(41)]
    return {"environment": {"store": "sqlite", "queue": "memory", "python": "3", "cpus": 1}, "runs": [{
        "scenario": "recovery", "consumers": 2, "valid_events": 4000, "poison_messages": 100,
        "produce_rate_per_sec": 400, "visibility_timeout_s": 2,
        "outage": {"starts_at_s": 3.0, "ends_at_s": 5.0, "seconds": 2.0},
        "background_fault_rates": {"duplicate_message": 0.05},
        "injected": {"db_writes_rejected_during_outage": 55},
        "absorbed": {"replayed_rows_skipped_by_on_conflict": 321},
        "result": {"rows_in_db": 4000, "expected_rows": 4000, "missing": 0, "unexpected_extra": 0,
                   "dead_letter_queue_depth": 100},
        "recovery": {"baseline_backlog": 50, "peak_backlog": 370, "peak_backlog_at_s": 5.0,
                     "backlog_cleared_after_s": 1.5, "committed_per_sec_before_outage": 400.0,
                     "committed_per_sec_during_outage": 0.0, "peak_committed_per_sec_after_outage": 900.0},
        "invariants_hold": True, "marks": [], "timeseries": ts}]}


class DashboardTests(unittest.TestCase):
    def test_renders_four_wellformed_svg_charts_and_the_key_numbers(self):
        h = dashboard.build(fake_results(), "x.json")
        svgs = re.findall(r"<svg.*?</svg>", h, flags=re.S)
        self.assertEqual(len(svgs), 4)
        for s in svgs:
            ET.fromstring(s)                          # well-formed XML
        for text in ("4,000 / 4,000", "0 lost, 0 duplicated", "100 in DLQ", "400 \u2192 0 /s", "peak 370", "321"):
            self.assertIn(text, h)

    def test_flags_a_failed_run_in_red(self):
        r = fake_results()
        r["runs"][0]["result"]["missing"] = 3
        r["runs"][0]["invariants_hold"] = False
        self.assertIn('class="bad">3 lost', dashboard.build(r))

    def test_untrusted_text_is_escaped(self):
        r = fake_results()
        r["environment"]["store"] = "<script>alert(1)</script>"
        self.assertNotIn("<script>alert(1)</script>", dashboard.build(r))

    def test_clear_error_when_no_recovery_run(self):
        with self.assertRaises(SystemExit):
            dashboard.build({"runs": [{"scenario": "chaos"}]})


class RecoveryScenarioEndToEnd(unittest.TestCase):
    def test_small_outage_run_loses_nothing_and_records_the_outage(self):
        a = SimpleNamespace(store="sqlite", queue="memory", sqlite_sync="NORMAL", recovery_events=3000,
                            produce_rate=3000.0, outage_at=0.3, outage_seconds=0.4, visibility_timeout=0.5,
                            recovery_consumers=2)
        r = bench.scenario_recovery(a)
        self.assertTrue(r["invariants_hold"], r["result"])
        self.assertEqual((r["result"]["missing"], r["result"]["unexpected_extra"]), (0, 0))
        self.assertGreater(r["injected"]["db_writes_rejected_during_outage"], 0)
        self.assertEqual(r["recovery"]["committed_per_sec_during_outage"], None)   # outage < 1 s: no stable window
        self.assertGreater(len(r["timeseries"]), 4)
        self.assertGreater(r["recovery"]["peak_backlog"], r["recovery"]["baseline_backlog"])

    def test_refuses_an_outage_that_outlasts_the_producer(self):
        a = SimpleNamespace(recovery_events=100, produce_rate=100.0, outage_at=5.0, outage_seconds=5.0)
        with self.assertRaises(SystemExit):
            bench.scenario_recovery(a)


if __name__ == "__main__":
    unittest.main()
