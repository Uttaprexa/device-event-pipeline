#!/usr/bin/env python3
"""Render a self-contained HTML dashboard from a bench.py results file (no dependencies).

    python bench.py --only recovery --out results/run.json
    python dashboard.py results/run.json            # writes results/run.html

Shows, over time: committed vs produced throughput, queue backlog, dead-letter depth and the
faults being injected, with the database-outage window shaded so recovery is visible.
"""
import argparse
import html
import json
import math
import os
import sys

from pipeline.telemetry import rates

W, H = 920, 230
ML, MR, MT, MB = 58, 16, 16, 30

CSS = """
:root { color-scheme: light dark;
  --bg:#ffffff; --fg:#1b1f24; --muted:#5b6670; --grid:#e3e7eb; --card:#f4f6f8; --band:rgba(214,64,64,.13);
  --c1:#2563eb; --c2:#8a96a3; --c3:#d97706; --c4:#059669; --c5:#7c3aed; --good:#1b7f3b; --bad:#c62828; }
@media (prefers-color-scheme: dark) { :root {
  --bg:#0f1317; --fg:#e6e9ec; --muted:#9aa5b1; --grid:#27303a; --card:#171c21; --band:rgba(255,99,99,.17);
  --c1:#6ea8fe; --c2:#8794a1; --c3:#f0a64a; --c4:#4cc38a; --c5:#b197fc; --good:#4cc38a; --bad:#ff7b7b; } }
* { box-sizing: border-box; }
body { margin:0; background:var(--bg); color:var(--fg);
  font:15px/1.5 -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; }
main { max-width:980px; margin:0 auto; padding:24px 16px 48px; }
h1 { font-size:24px; margin:0 0 4px; } h2 { font-size:16px; margin:28px 0 4px; }
.sub, .note { color:var(--muted); font-size:13px; }
.kpis { display:grid; grid-template-columns:repeat(auto-fit,minmax(180px,1fr)); gap:10px; margin:18px 0 6px; }
.kpi { background:var(--card); border-radius:8px; padding:10px 12px; }
.kpi b { display:block; font-size:21px; line-height:1.2; } .kpi span { font-size:12px; color:var(--muted); }
.good { color:var(--good); } .bad { color:var(--bad); }
.legend { display:flex; gap:14px; flex-wrap:wrap; font-size:12.5px; color:var(--muted); margin:2px 0 4px; }
.legend span { margin-right:2px; }
.legend i { display:inline-block; width:10px; height:10px; border-radius:2px; margin-right:5px; vertical-align:-1px; }
.c1b{background:var(--c1)} .c2b{background:var(--c2)} .c3b{background:var(--c3)} .c4b{background:var(--c4)} .c5b{background:var(--c5)}
svg { width:100%; height:auto; display:block; }
svg text { fill:var(--muted); font:11px -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; }
svg .grid { stroke:var(--grid); stroke-width:1; } svg .axis { stroke:var(--muted); stroke-width:1; }
svg .band { fill:var(--band); } svg .bandlabel { fill:var(--bad); font-weight:600; }
svg .s { fill:none; stroke-width:2; stroke-linejoin:round; stroke-linecap:round; }
.c1{stroke:var(--c1)} .c2{stroke:var(--c2)} .c3{stroke:var(--c3)} .c4{stroke:var(--c4)} .c5{stroke:var(--c5)}
svg .dot { fill:var(--fg); } svg .anno { fill:var(--fg); font-weight:600; }
table { border-collapse:collapse; font-size:13.5px; margin:8px 0; width:100%; }
th, td { text-align:left; padding:5px 10px; border-bottom:1px solid var(--grid); } th { color:var(--muted); font-weight:600; }
"""


def nice_ticks(hi, n=5):
    """Round-number ticks from 0 up to (and including) a value >= hi."""
    hi = max(hi, 1e-9)
    raw = hi / max(n - 1, 1)
    mag = 10 ** math.floor(math.log10(raw))
    step = next(m * mag for m in (1, 2, 2.5, 5, 10) if m * mag >= raw)
    ticks, v = [0.0], 0.0
    while v < hi - 1e-12 and len(ticks) < 14:
        v += step
        ticks.append(round(v, 10))
    return ticks


def tick_label(v):
    if abs(v) >= 10000:
        return f"{v / 1000:g}k"
    return f"{v:,.0f}" if float(v).is_integer() else f"{v:g}"


def chart(series, t_max, band=None, step=False, annotate=(), aria=""):
    """series: [(label, css_class, [(t, value), ...])] -> inline <svg> markup."""
    vals = [v for _, _, pts in series for _, v in pts]
    yt = nice_ticks(max(vals + [1]) * 1.05)   # a little headroom so lines aren't pinned to the top
    top = yt[-1]
    px = lambda t: ML + (t / t_max) * (W - ML - MR)
    py = lambda v: MT + (1 - v / top) * (H - MT - MB)
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" role="img" '
           f'aria-label="{html.escape(aria, quote=True)}"><title>{html.escape(aria)}</title>']
    if band:
        x0, x1 = px(band[0]), px(band[1])
        out.append(f'<rect class="band" x="{x0:.1f}" y="{MT}" width="{max(x1 - x0, 1):.1f}" height="{H - MT - MB}"/>')
        out.append(f'<text class="bandlabel" x="{(x0 + x1) / 2:.1f}" y="{MT + 12}" text-anchor="middle">DB outage</text>')
    for v in yt:
        y = py(v)
        out.append(f'<line class="grid" x1="{ML}" x2="{W - MR}" y1="{y:.1f}" y2="{y:.1f}"/>')
        out.append(f'<text x="{ML - 8}" y="{y + 4:.1f}" text-anchor="end">{tick_label(v)}</text>')
    for t in [t for t in nice_ticks(t_max, 8) if t <= t_max * 1.0001]:
        out.append(f'<text x="{px(t):.1f}" y="{H - 10}" text-anchor="middle">{t:g}s</text>')
    out.append(f'<line class="axis" x1="{ML}" x2="{W - MR}" y1="{H - MB}" y2="{H - MB}"/>')
    for _, cls, pts in series:
        if len(pts) < 2:
            continue
        if step:
            d = f"M{px(pts[0][0]):.1f},{py(pts[0][1]):.1f}" + "".join(
                f" H{px(t):.1f} V{py(v):.1f}" for t, v in pts[1:])
        else:
            d = "M" + " L".join(f"{px(t):.1f},{py(v):.1f}" for t, v in pts)
        out.append(f'<path class="s {cls}" d="{d}"/>')
    for t, v, text in annotate:
        x, y = px(t), py(v)
        anchor, dx = ("end", -8) if x > W - 150 else ("start", 8)
        out.append(f'<circle class="dot" cx="{x:.1f}" cy="{y:.1f}" r="3.5"/>')
        out.append(f'<text class="anno" x="{x + dx:.1f}" y="{max(y + 4, MT + 26):.1f}" text-anchor="{anchor}">{html.escape(text)}</text>')
    out.append("</svg>")
    return "".join(out)


def block(title, legend, svg, note=""):
    leg = "".join(f'<span><i class="{c}b"></i>{html.escape(l)}</span>' for l, c in legend)
    n = f'<div class="note">{html.escape(note)}</div>' if note else ""
    return f'<h2>{html.escape(title)}</h2><div class="legend">{leg}</div>{svg}{n}'


def kpi(value, label, cls=""):
    return f'<div class="kpi"><b class="{cls}">{html.escape(str(value))}</b><span>{html.escape(label)}</span></div>'


def fnum(v, unit=""):
    return "n/a" if v is None else f"{v:,.0f}{unit}"


def recovery_section(r):
    ts, o, res, rec = r["timeseries"], r["outage"], r["result"], r["recovery"]
    t_max = max(ts[-1]["t"], 1.0)
    band = (o["starts_at_s"], o["ends_at_s"])
    committed = rates(ts, "rows")
    produced = rates(ts, "published")
    peak_t, peak_v = rec["peak_backlog_at_s"], rec["peak_backlog"]
    poison, dlq = r["poison_messages"], res["dead_letter_queue_depth"]
    lost, dup = res["missing"], res["unexpected_extra"]
    ok = r["invariants_hold"]

    kpis = "".join([
        kpi(f'{res["rows_in_db"]:,} / {res["expected_rows"]:,}', "events stored / expected", "good" if ok else "bad"),
        kpi(f"{lost} lost, {dup} duplicated", "checked by comparing event-ID sets", "good" if (lost == 0 and dup == 0) else "bad"),
        kpi(f"{dlq} in DLQ", f"{poison} malformed messages were injected", "good" if dlq == poison else "bad"),
        kpi(f'{o["seconds"]:g} s outage', f'starting at t={o["starts_at_s"]:g} s; every DB write failed'),
        kpi(f"{fnum(rec['committed_per_sec_before_outage'])} \u2192 {fnum(rec['committed_per_sec_during_outage'])} /s",
            "committed throughput before \u2192 during outage"),
        kpi(f"{peak_v:,} msgs", f"peak backlog (baseline {rec['baseline_backlog']:,.0f})"),
        kpi(f"{fnum(rec['peak_committed_per_sec_after_outage'])} /s", "peak catch-up throughput after recovery"),
        kpi("n/a" if rec["backlog_cleared_after_s"] is None else f'{rec["backlog_cleared_after_s"]:g} s',
            "until backlog back near baseline (incl. visibility timeout)"),
    ])
    c1 = block("Throughput (events per second, 1 s window)",
               [("committed to the database", "c1"), ("produced into the queue", "c2")],
               chart([("committed", "c1", committed), ("produced", "c2", produced)], t_max, band,
                     aria="Committed versus produced events per second over time, with the outage shaded"),
               "Committed throughput falls to zero while the database is down, then exceeds the produce rate while the backlog drains.")
    c2 = block("Queue backlog (messages visible + in flight)", [("backlog", "c3")],
               chart([("backlog", "c3", [(s["t"], s["queue_depth"]) for s in ts])], t_max, band,
                     annotate=[(peak_t, peak_v, f"peak {peak_v:,}")],
                     aria="Queue backlog over time, with the outage shaded"),
               "Messages are never deleted until their transaction commits, so the backlog piles up during the outage and nothing is lost.")
    note3 = (f"Flat at {dlq} after the {poison} malformed messages were dead-lettered: no valid message was dead-lettered."
             if dlq == poison else f"{dlq} messages in the DLQ, of which {poison} are the injected malformed ones.")
    c3 = block("Dead-letter queue depth", [("DLQ depth", "c5")],
               chart([("dlq", "c5", [(s["t"], s["dlq_depth"]) for s in ts])], t_max, band, step=True,
                     aria="Dead-letter queue depth over time"), note3)
    c4 = block("Injected background faults (cumulative)",
               [("duplicate messages", "c1"), ("producer send failures", "c3"),
                ("DB errors (background)", "c4"), ("consumer crashes after commit", "c5")],
               chart([("dups", "c1", [(s["t"], s["dup_injected"]) for s in ts]),
                      ("send", "c3", [(s["t"], s["send_fail_injected"]) for s in ts]),
                      ("db", "c4", [(s["t"], s["db_err_injected"]) for s in ts]),
                      ("crash", "c5", [(s["t"], s["crashes"]) for s in ts])], t_max, band,
                     aria="Cumulative injected faults over time"),
               f'Every one of these was absorbed: retries, redelivery, and ON CONFLICT skipped {r["absorbed"]["replayed_rows_skipped_by_on_conflict"]:,} replayed rows. '
               f'The outage itself rejected {r["injected"]["db_writes_rejected_during_outage"]:,} write attempts (not plotted).')
    return kpis, c1 + c2 + c3 + c4


def other_tables(runs):
    out = []
    tp = [r for r in runs if r.get("scenario") == "throughput"]
    if tp:
        rows = "".join(f"<tr><td>{r['batch_size']}</td><td>{r['events_per_sec']:,}</td>"
                       f"<td>{r['batch_latency_ms']['p50']} / {r['batch_latency_ms']['p95']} / {r['batch_latency_ms']['p99']} ms</td></tr>"
                       for r in tp)
        out.append("<h2>Throughput by batch size (no faults)</h2><table><tr><th>Batch size</th><th>Events/sec</th>"
                   f"<th>Batch latency p50 / p95 / p99</th></tr>{rows}</table>")
    ch = [r for r in runs if r.get("scenario") == "chaos"]
    if ch:
        rows = "".join(f"<tr><td>{r['consumers']}</td><td>{r['result']['rows_in_db']:,} / {r['result']['expected_rows']:,}</td>"
                       f"<td>{r['result']['missing']} / {r['result']['unexpected_extra']}</td>"
                       f"<td>{r['result']['dead_letter_queue_depth']}</td></tr>" for r in ch)
        out.append("<h2>Fault-injection runs</h2><table><tr><th>Consumers</th><th>Rows stored / expected</th>"
                   f"<th>Missing / duplicated</th><th>DLQ depth</th></tr>{rows}</table>")
    return "".join(out)


def build(results, source=""):
    runs = results["runs"]
    rec = [r for r in runs if r.get("scenario") == "recovery" and r.get("timeseries")]
    if not rec:
        raise SystemExit("no recovery run with a timeseries in this file; run: python bench.py --only recovery --out FILE")
    r = rec[-1]
    env = results.get("environment", {})
    kpis, charts = recovery_section(r)
    env_line = f'{env.get("store", "?")} + {env.get("queue", "?")} queue, Python {env.get("python", "?")}, {env.get("cpus", "?")} CPUs'
    rates_line = ", ".join(f"{int(v * 100)}% {k.replace('_', ' ')}" for k, v in r["background_fault_rates"].items())
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Device event pipeline: recovery dashboard</title><style>{CSS}</style></head>
<body><main>
<h1>Device event pipeline: recovery dashboard</h1>
<div class="sub">{html.escape(env_line)} &middot; {r["valid_events"]:,} events at {r["produce_rate_per_sec"]:g}/s,
{r["consumers"]} consumers, {r["visibility_timeout_s"]:g} s visibility timeout{(' &middot; source: ' + html.escape(source)) if source else ''}</div>
<div class="kpis">{kpis}</div>
{charts}
{other_tables(runs)}
<h2>How to read this</h2>
<p class="note">The run samples the queue, dead-letter queue and database four times a second while a paced producer
publishes events. Background faults are injected throughout ({html.escape(rates_line)}), and at
t={r["outage"]["starts_at_s"]:g} s the database is made to reject every write for {r["outage"]["seconds"]:g} s.
Backlog is messages visible plus in flight. &ldquo;Backlog cleared&rdquo; is the first sample after recovery within 50 messages of the
pre-outage median, so it includes up to one visibility timeout for messages that were in flight. Lost/duplicated is checked by
comparing the set of event IDs in the database with the set that was successfully published. Generated by dashboard.py from the run's JSON.</p>
</main></body></html>"""


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("results", help="results JSON from bench.py containing a recovery run")
    ap.add_argument("-o", "--out", help="output HTML (default: next to the JSON)")
    a = ap.parse_args()
    with open(a.results) as f:
        results = json.load(f)
    out = a.out or os.path.splitext(a.results)[0] + ".html"
    with open(out, "w", encoding="utf-8") as f:
        f.write(build(results, os.path.basename(a.results)))
    print(f"wrote {out}", file=sys.stderr)


if __name__ == "__main__":
    main()
