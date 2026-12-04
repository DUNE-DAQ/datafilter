#!/usr/bin/env python3
"""Estimate time spent in each pipeline phase from TRD/FO/DF/FRW TLOG logs.

Phases follow docs/diagram/DataFilter_v5.puml (HDF5 storage mode):
conf -> start, bootstrap, per HDF5 file cycle (with per-TR stages),
BK chain cycle completion.

Usage:
  phase_timing.py --logdir logs                     # trd.log fo.log df.log frw.log
  phase_timing.py --logdir logs --stamp 20261109_2344
  phase_timing.py --trd a.log --fo b.log --df c.log --frw d.log
"""

import argparse
import glob
import os
import re
import statistics
from datetime import datetime

LINE_RE = re.compile(
    r"^(\d{4}-\w{3}-\d\d \d\d:\d\d:\d\d,\d{3}) \w+ \[.*? at \S+:\d+\] (.*)$")

# (app, key, substring). A line can hit several keys.
MARKERS = {
    "trd": [
        ("conf_begin", "TRDispatcher_0 do_conf()"),
        ("conf_end", "exist do_conf()"),
        ("start_begin", "TRD do_start(): ENTER"),
        ("start_end", "TRD do_start: EXIT"),
        ("req_rx", "received request_next_tr from FO"),
        ("dispatch", "Dispatching from "),
        ("in_file", "Dispatching from "),
        ("tr_sent", "Trigger number "),
        ("send_done", "HDF5 TR send thread done"),
        ("tr_timing", "TRD TR timing trigger="),
        ("final_bk", "sent final BK (kReRecorded)"),
        ("writejson", "WriteJSON done"),
        ("cycle_done", "always-on BK cb: completed seq="),
    ],
    "fo": [
        ("conf_begin", "Configure IOManager..."),
        ("conf_end", "exist do_conf()"),
        ("start_begin", ": do_start()"),
        ("start_end", "worker thread started"),
    ],
    "df": [
        ("conf_begin", "DataFilter_0 do_conf()"),
        ("conf_end", "DF: pre-created T"),
        ("start_end", "tracking attached to"),
        ("req_tx", "request_next_tr() sent"),
        ("total_tr", "msg.total_tr ="),
        ("filt_begin", "processing TR with"),
        ("filt_end", "kept "),
        ("filt_end", "fragments rejected for trigger="),  # whole TR dropped
        ("sink_send", "TR rewriter send TR"),
        ("out_bytes", "TR total size in bytes"),
        ("bk_retired", "write_to_file: retired"),
        ("workers", "filter worker(s)"),
    ],
    "frw": [
        ("conf_begin", "FilterResultWriter_0 do_conf()"),
        ("conf_end", "exist do_conf()"),
        ("start_end", "receive_attrs starting"),
        ("entry_queued", "dispatch entry queued (record_type=TR"),
        ("dispatching", "dispatching record_type=TR"),
        ("tr_recv", "Received TR "),
        ("tr_written", "Successfully wrote TR "),
        ("out_file", "Successfully wrote TR "),
        ("all_written", "TRs received and written"),
        ("final_bk", "Send final bookkeeping"),
    ],
}

# Captured group 1 is stored with the event (int if numeric).
CAPTURE = {
    ("trd", "tr_sent"): re.compile(r"Trigger number (\d+)"),
    ("df", "filt_begin"): re.compile(r"trigger=(\d+)"),
    ("df", "filt_end"): re.compile(r"trigger=(\d+)"),
    ("frw", "tr_recv"): re.compile(r"trigger: (\d+)"),
    ("frw", "tr_written"): re.compile(r"trigger_number (\d+)"),
    ("trd", "in_file"): re.compile(r" file (\S+)\s*$"),
    ("trd", "tr_timing"): re.compile(r"(read_ms=.*\S)"),
    ("df", "out_bytes"): re.compile(r"size in bytes (\d+)"),
    ("df", "workers"): re.compile(r"(\d+) filter worker"),
    ("frw", "out_file"): re.compile(r"-> (\S+)\s*$"),
}


# Request spam keys: keep only the first event, count the rest in "<key>_n".
FIRST_ONLY = {("trd", "req_rx"), ("df", "req_tx")}

MONTHS = {m: i for i, m in enumerate(
    "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(), 1)}


def parse_ts(s):
    """Parse 'YYYY-Mon-DD HH:MM:SS,mmm' (much faster than strptime)."""
    return datetime(int(s[0:4]), MONTHS[s[5:8]], int(s[9:11]), int(s[12:14]),
                    int(s[15:17]), int(s[18:20]), int(s[21:24]) * 1000)


def scan(app, path, t0=None, t1=None):
    """Return {key: [(time, capture_or_None), ...]} for one app log."""
    ev = {k: [] for k, _ in MARKERS[app]}
    ev.update({f"{k}_n": 0 for a, k in FIRST_ONLY if a == app})
    subs = MARKERS[app]
    with open(path, errors="replace") as f:
        for line in f:
            keys = [k for k, s in subs if s in line]
            if not keys:
                continue
            spam = len(keys) == 1 and (app, keys[0]) in FIRST_ONLY
            if spam and ev[keys[0]] and not (t0 or t1):
                ev[f"{keys[0]}_n"] += 1
                continue
            m = LINE_RE.match(line)
            if not m:
                continue
            t = parse_ts(m.group(1))
            if (t0 and t < t0) or (t1 and t > t1):
                continue
            if spam:
                ev[f"{keys[0]}_n"] += 1
                if ev[keys[0]]:
                    continue
            for key in keys:
                val = None
                rx = CAPTURE.get((app, key))
                mm = rx.search(m.group(2)) if rx else None
                if mm:
                    val = mm.group(1)
                    val = int(val) if val.isdigit() else val
                ev[key].append((t, val))
    return ev


def first(ev, key):
    return ev[key][0][0] if ev.get(key) else None


def last(ev, key):
    return ev[key][-1][0] if ev.get(key) else None


def dt(a, b):
    return (b - a).total_seconds() if a and b else None


def fmt(x):
    return "n/a" if x is None else f"{x:9.3f} s"


def row(name, a, b):
    ts = a.strftime("%H:%M:%S.%f")[:-3] if a else "-"
    print(f"  {name:44s} {ts:>12s}  {fmt(dt(a, b))}")


def stats(name, vals, unit="s"):
    vals = [v for v in vals if v is not None]
    if not vals:
        print(f"  {name:44s} n/a")
        return
    print(f"  {name:44s} n={len(vals):4d}  min={min(vals):8.3f}  "
          f"med={statistics.median(vals):8.3f}  max={max(vals):8.3f}  "
          f"sum={sum(vals):9.3f} {unit}")


def fsize(path):
    try:
        return os.path.getsize(path)
    except (OSError, TypeError):
        return None


def mb(b):
    return "n/a" if b is None else f"{b / 1e6:10.1f} MB"


def by_trig(evs):
    return {trig: t for t, trig in evs if trig is not None}


def resolve(args):
    paths = {}
    for app in ("trd", "fo", "df", "frw"):
        p = getattr(args, app)
        if not p and args.logdir:
            pat = f"{app}_{args.stamp}*.log" if args.stamp else f"{app}.log"
            hits = sorted(glob.glob(os.path.join(args.logdir, pat)))
            p = hits[0] if hits else None
        paths[app] = p
    return paths


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--logdir")
    ap.add_argument("--stamp", help="log file stamp prefix, e.g. 20261109_2344")
    for app in ("trd", "fo", "df", "frw"):
        ap.add_argument(f"--{app}", help=f"{app} log path")
    ap.add_argument("--since", help="ignore lines before 'YYYY-Mon-DD HH:MM:SS'")
    ap.add_argument("--until", help="ignore lines after 'YYYY-Mon-DD HH:MM:SS'")
    args = ap.parse_args()

    t0 = parse_ts(args.since + ",000") if args.since else None
    t1 = parse_ts(args.until + ",000") if args.until else None
    paths = resolve(args)
    ev = {}
    for app, p in paths.items():
        print(f"{app:4s}: {p or '(missing)'}")
        ev[app] = scan(app, p, t0, t1) if p else {k: [] for k, _ in MARKERS[app]}
    trd, fo, df, frw = ev["trd"], ev["fo"], ev["df"], ev["frw"]

    print("\n[1] conf -> start (per app; apps are not synchronised)")
    for app in ("trd", "fo", "df", "frw"):
        row(f"{app} do_conf", first(ev[app], "conf_begin"),
            last(ev[app], "conf_end"))
    row("trd do_start ENTER -> EXIT", first(trd, "start_begin"),
        first(trd, "start_end"))
    row("fo do_start -> worker started", first(fo, "start_begin"),
        first(fo, "start_end"))
    row("df conf end -> tracking attached", last(df, "conf_end"),
        first(df, "start_end"))
    row("frw conf end -> receive_attrs starting", last(frw, "conf_end"),
        first(frw, "start_end"))
    begins = [first(ev[a], "conf_begin") for a in ev if first(ev[a], "conf_begin")]
    starts = [first(trd, "start_begin"), first(fo, "start_begin"),
              first(df, "start_end"), first(frw, "start_end")]
    ends = [first(trd, "start_end"), first(fo, "start_end"),
            first(df, "start_end"), first(frw, "start_end")]
    confs_end = [last(ev[a], "conf_end") for a in ev if last(ev[a], "conf_end")]
    row("all apps: first conf -> last start", min(begins, default=None),
        max([e for e in ends if e], default=None))
    s0 = min([s for s in starts if s], default=None)
    if s0 and confs_end and s0 < max(confs_end):
        print("  note: a do_start began before every do_conf ended")

    print("\n[2] Bootstrap")
    row("df first next_tr -> trd first request", first(df, "req_tx"),
        first(trd, "req_rx"))
    row("trd start EXIT -> first Dispatching", first(trd, "start_end"),
        first(trd, "dispatch"))
    print(f"  DF next_tr requests sent (incl. 30 s idle re-sends): "
          f"{df.get('req_tx_n', 0)}")

    # TRD re-logs "Dispatching from" every poll while waiting for a request;
    # a cycle starts at the last such line before TRs are actually sent.
    raw = [t for t, _ in trd["dispatch"]]
    sent_all = [t for t, _ in trd["tr_sent"]]
    dispatches = [d for i, d in enumerate(raw)
                  if any(d <= t < (raw[i + 1] if i + 1 < len(raw) else t + d.resolution)
                         for t in sent_all)]

    def window(i):
        d0 = dispatches[i]
        d1 = dispatches[i + 1] if i + 1 < len(dispatches) else None
        return d0, d1, lambda e: [(t, g) for t, g in e
                                  if t >= d0 and (not d1 or t < d1)]

    def nxt(evs):
        return next((t for t, _ in evs), None)

    print(f"\n[3] Per HDF5 file cycle: {len(dispatches)} file(s) "
          f"({len(raw) - len(dispatches)} idle re-polls ignored)")
    for i in range(len(dispatches)):
        d0, _, inwin = window(i)
        sent = inwin(trd["tr_sent"])
        print(f"  -- file {i}: {len(sent)} TR sent, "
              f"{len(inwin(frw['tr_recv']))} TR at FRW")
        row("dispatch -> first TR sent", d0, sent[0][0] if sent else None)
        row("TRD send (first TR -> send thread done)",
            sent[0][0] if sent else None, nxt(inwin(trd["send_done"])))
        row("FRW BK1 entry queued (from dispatch)", d0,
            nxt(inwin(frw["entry_queued"])))
        fin = nxt(inwin(frw["final_bk"]))
        row("file processing time (dispatch -> final BK)", d0, fin)
        f_in = fsize(next((v for _, v in inwin(trd["in_file"])), None))
        b_out = sum(v for _, v in inwin(df["out_bytes"]) if v)
        f_out = [fsize(v) for _, v in inwin(frw["out_file"])]
        f_out = sum(f_out) if f_out and None not in f_out else None
        body = dt(d0, fin)
        print(f"  {'input HDF5 file':44s} {mb(f_in)}")
        print(f"  {'DF -> FRW TR payload':44s} {mb(b_out)}"
              + (f"  ({100 * b_out / f_in:.1f}% of input)" if f_in else ""))
        print(f"  {'filtered files on disk':44s} {mb(f_out)}")
        if f_in and body:
            print(f"  {'raw data processing rate':44s} "
                  f"{f_in / 1e6 / body:10.1f} MB/s")
    print("  per-TR stages (matched by trigger number):")
    t_sent = by_trig(trd["tr_sent"])
    t_kept = by_trig(df["filt_end"])
    t_recv = by_trig(frw["tr_recv"])
    t_wrt = by_trig(frw["tr_written"])
    sent_ts = [t for t, _ in trd["tr_sent"]]
    stats("TRD gap between TR sends (read+ser+send)",
          [dt(a, b) for a, b in zip(sent_ts, sent_ts[1:])])
    # Per-TR TRD split (read / ser+deser or wait for lookahead read / try_send).
    tim = [dict(kv.split("=") for kv in v.split())
           for _, v in trd["tr_timing"] if v]
    # Older logs: "wait_ms" is the same value as "read_delay_ms".
    for d in tim:
        if "wait_ms" in d:
            d.setdefault("read_delay_ms", d.pop("wait_ms"))
    for k in ("read_ms", "serdes_ms", "read_delay_ms", "send_ms"):
        if any(k in d for d in tim):
            stats(f"TRD {k[:-3].replace('_', ' ')} per TR", [float(d[k]) / 1e3 for d in tim if k in d])
    # filter_threads > 1 interleaves TRs: pair by trigger when the begin
    # line carries it, else (older logs) by order.
    fb, fe = df["filt_begin"], df["filt_end"]
    if fb and all(g is not None for _, g in fb):
        ends = by_trig(fe)
        pairs = [(t, ends[g]) for t, g in fb if g in ends]
    else:
        pairs = list(zip([t for t, _ in fb], [t for t, _ in fe]))
    stats("DataFilter Processing (processing -> kept)",
          [dt(a, b) for a, b in pairs])
    edges = sorted([(a, 1) for a, _ in pairs] + [(b, -1) for _, b in pairs],
                   key=lambda e: (e[0], e[1]))
    level = peak = 0
    for _, d in edges:
        level += d
        peak = max(peak, level)
    nw = df["workers"][-1][1] if df["workers"] else "n/a (old log)"
    print(f"  DF filter workers (filter_threads): {nw}")
    print(f"  max TRs filtered concurrently in DF: {peak}")
    stats("TRD sent -> DF filter done", [dt(t_sent[k], t_kept[k])
                                         for k in t_sent if k in t_kept])
    stats("DF filter done -> FRW received", [dt(t_kept[k], t_recv[k])
                                             for k in t_kept if k in t_recv])
    stats("FRW received -> written", [dt(t_recv[k], t_wrt[k])
                                      for k in t_recv if k in t_wrt])
    stats("end to end excl. HDF5 read (sent -> written)",
          [dt(t_sent[k], t_wrt[k]) for k in t_sent if k in t_wrt])
    out_b = [v / 1e6 for _, v in df["out_bytes"] if v is not None]
    stats("DF -> FRW TR size", out_b, "MB")
    print(f"  TRs dropped by filter (sent, never written): "
          f"{len([k for k in t_sent if k not in t_wrt])}")

    print("\n[4] BookKeeping chain: cycle completion")
    for i in range(len(dispatches)):
        _, d1, inwin = window(i)
        fin = nxt(inwin(frw["final_bk"]))
        print(f"  -- file {i}")
        row("FRW final BK -> TRD final kReRecorded", fin,
            nxt(inwin(trd["final_bk"])))
        row("FRW final BK -> TRD WriteJSON done", fin,
            nxt(inwin(trd["writejson"])))
        row("FRW final BK -> DF BK JSON retired", fin,
            nxt(inwin(df["bk_retired"])))
        if d1:
            row("TRD cycle completed -> next Dispatching",
                nxt(inwin(trd["cycle_done"])), d1)

if __name__ == "__main__":
    main()
