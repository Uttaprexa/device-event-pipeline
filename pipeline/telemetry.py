"""Run telemetry: a background sampler plus helpers that turn sampled counters into rates and
recovery metrics. bench.py records the series; dashboard.py draws it."""
import statistics
import threading
import time


class Sampler:
    """Calls sample_fn() every `interval` seconds on a background thread.
    Each row is {"t": seconds since start(), **sample_fn()}. A failing probe skips that tick."""

    def __init__(self, sample_fn, interval: float = 0.25, clock=time.perf_counter):
        self.sample_fn = sample_fn
        self.interval = interval
        self.clock = clock
        self.series = []
        self.errors = 0
        self._stop = threading.Event()
        self._thread = None
        self.t0 = None

    def start(self):
        self.t0 = self.clock()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def now(self) -> float:
        return self.clock() - self.t0

    def _take(self):
        try:
            row = self.sample_fn()
        except Exception:
            self.errors += 1
            return
        self.series.append({"t": round(self.now(), 3), **row})

    def _run(self):
        while not self._stop.is_set():
            self._take()
            self._stop.wait(self.interval)

    def stop(self):
        self._stop.set()
        self._thread.join()
        self._take()  # final sample
        return self.series


def rates(series, key, window: float = 1.0):
    """Per-second rate of a cumulative counter over a trailing window -> [(t, rate)]."""
    out, j = [], 0
    for i, s in enumerate(series):
        while j < i and series[j]["t"] < s["t"] - window:
            j += 1
        if j == i:
            continue
        dt = s["t"] - series[j]["t"]
        out.append((s["t"], (s[key] - series[j][key]) / dt if dt > 0 else 0.0))
    return out


def recovery_metrics(series, t_start, t_end, backlog_tolerance: int = 50):
    """Summarise how the pipeline behaved around an outage window [t_start, t_end]."""
    pre = [s["queue_depth"] for s in series if t_start - 3 <= s["t"] < t_start]
    baseline = statistics.median(pre) if pre else 0
    peak = max(series, key=lambda s: s["queue_depth"])
    cleared = next((s["t"] for s in series
                    if s["t"] >= t_end and s["queue_depth"] <= baseline + backlog_tolerance), None)
    committed = rates(series, "rows")

    def mean_between(a, b):
        vals = [r for t, r in committed if a <= t < b]
        return round(sum(vals) / len(vals), 1) if vals else None

    after = [r for t, r in committed if t >= t_end]
    return {
        "baseline_backlog": baseline,
        "peak_backlog": peak["queue_depth"],
        "peak_backlog_at_s": peak["t"],
        "backlog_cleared_after_s": round(cleared - t_end, 2) if cleared is not None else None,
        "committed_per_sec_before_outage": mean_between(max(0.0, t_start - 3), t_start),
        # skip the first second: the trailing 1 s window still contains pre-outage commits
        "committed_per_sec_during_outage": mean_between(t_start + 1.0, t_end),
        "peak_committed_per_sec_after_outage": round(max(after), 1) if after else None,
    }
