#!/usr/bin/env python3
"""Tables for the README from bench_placed_queue's CSV output.

    python3 bench/summarize.py results.csv [more.csv ...]

Each figure is the median over the core pairs of the per-pair median over the rounds. The first table takes this
queue and SPSCQueueOPT at 56 bytes and rigtorp::SPSCQueue at 64 (where it does better than at 56).
"""
import csv, statistics as st, sys
from collections import defaultdict

d = defaultdict(lambda: defaultdict(list))  # (queue, bytes, measure, column) -> pair -> values
for path in sys.argv[1:]:
    for r in csv.DictReader(open(path)):
        for c in ("v1", "v2", "v3"):
            if r[c]:
                d[(r["queue"], int(r["bytes"]), r["measure"], c)][r["pair"]].append(float(r[c]))

def val(queue, nbytes, measure, col="v1"):
    p = d.get((queue, nbytes, measure, col))
    return st.median(st.median(v) for v in p.values()) if p else None

def cell(*xs, fmt="{:.0f}"):
    return "" if any(x is None for x in xs) else " / ".join(fmt.format(x) for x in xs)

QUEUES = [("placed", 56, "placed"), ("not-placed", 56, "not placed"), ("spscqueueopt", 56, "MengRao `SPSCQueueOPT`"), ("rigtorp", 64, "`rigtorp::SPSCQueue`")]
QUEUES = [q for q in QUEUES if any(val(q[0], q[1], m) is not None for m in ("rt", "ow", "burst", "burst_stamp_all"))]
STATES = ["sat_p0_c32", "sat_p0_c8", "sat_p0_c0", "sat_p4_c0", "sat_p16_c0"]

def sat(q, b):
    xs = [val(q, b, s) for s in STATES]
    xs = [x for x in xs if x is not None]
    return "" if not xs else f"{min(xs):.1f}-{max(xs):.1f}" if max(xs) - min(xs) >= 0.05 else f"{xs[0]:.1f}"

def burst(q, b, m):
    last = val(q, b, m, "v2")
    if last is None:
        return ""
    batch = val(q, b, m.replace("burst", "burst_batch"), "v2")
    return f"{last:.0f}" + (f" ({batch:.0f} with `push_batch`)" if batch is not None else "")

pairs = sorted({p for v in d.values() for p in v})
print(f"{len(pairs)} core pairs: {', '.join(pairs)}\n")
print("| | " + " | ".join(q[2] for q in QUEUES) + " |")
print("|---|" + "---|" * len(QUEUES))
rows = [
    ("request/response round trip, back to back", lambda q, b: cell(val(q, b, "rt"))),
    ("one way, a message per microsecond, p50 / p99", lambda q, b: cell(val(q, b, "ow"), val(q, b, "ow", "v2"))),
    ("request/response, client idle 2 us, p50 / p99", lambda q, b: cell(val(q, b, "idle"), val(q, b, "idle", "v2"))),
    ("saturated stream, per message", sat),
    ("burst of 16 from idle, last message", lambda q, b: burst(q, b, "burst")),
    ("the same, receiver stamping every message", lambda q, b: burst(q, b, "burst_stamp_all")),
]
for name, f in rows:
    cells = [f(q[0], q[1]) for q in QUEUES]
    if any(cells):
        print(f"| {name} | " + " | ".join(cells) + " |")

sizes = sorted({k[1] for k in d if k[2] == "rt"})
if len(sizes) > 1:
    print("\nRound trip by message size:\n")
    print("| bytes | " + " | ".join(str(s) for s in sizes) + " |")
    print("|---|" + "---|" * len(sizes))
    for q, _, name in [("placed", 0, "placed"), ("not-placed", 0, "not placed"), ("spscqueueopt", 0, "MengRao `SPSCQueueOPT`"), ("rigtorp", 0, "`rigtorp::SPSCQueue`")]:
        cells = [cell(val(q, s, "rt")) for s in sizes]
        if any(cells):
            print(f"| {name} | " + " | ".join(cells) + " |")
