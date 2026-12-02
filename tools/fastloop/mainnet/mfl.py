#!/usr/bin/env python3
"""mfl.py LABEL...: per-block newPayload, stage and exec ms of BASE and HEAD from run.sh runs in ~/bronze (MFL_DIR overrides);
a label ending in h is HEAD, else BASE. A block's ratio is the geomean of its HEAD runs over the geomean of its BASE runs.
GEOMEAN lines: geomean of the block ratios per group, 95% bootstrap interval over blocks. Groups: slow and typ from set.tsv
(next to this file), set = both, wide = every block from the first set block on."""
import collections
import math
import os
import random
import re
import statistics as st
import sys

labels = sys.argv[1:]
D = os.environ.get("MFL_DIR", os.path.expanduser("~/bronze"))
group = dict(line.split() for line in open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "set.tsv")).read().splitlines()[1:])
first = min(map(int, group))
ANSI = re.compile(r"\x1b\[[0-9;]*m")
BLK = re.compile(r"\[np-phase\] stage\s.*?\bblk=(\d+)\s")
KV = re.compile(r"\b(stage|exec)=([\d.]+)(ns|µs|us|ms|s)\b")
UNIT = {"ns": 1e-6, "µs": 1e-3, "us": 1e-3, "ms": 1.0, "s": 1000.0}
METRICS = ("np", "stage", "exec")


def phases(log):
    d = collections.defaultdict(dict)
    for line in open(log, errors="ignore"):
        m = "[np-phase] stage" in line and BLK.search(line := ANSI.sub("", line))
        if m:
            for k, v, u in KV.findall(line):
                d[m[1]][k] = float(v) * UNIT[u]
    return d


data = collections.defaultdict(lambda: collections.defaultdict(lambda: ([], [])))  # block -> metric -> (base ms per run, head ms per run)
meta = {}
for L in labels:
    arm = L[-1] == "h"
    ph = phases(os.path.join(D, L + ".log"))
    seen = set()
    for line in open(os.path.join(D, L + ".tsv")):
        f = line.split("\t")
        n = f[0]
        if int(n) < first:
            continue
        data[n]["np"][arm].append(float(f[4]))
        for k, v in ph.get(n, {}).items():
            data[n][k][arm].append(v)
        meta[n] = (int(f[1]) / 1e6, int(f[2]))
        seen.add(n)
    if not group.keys() <= seen:
        sys.exit(f"MFL_INCOMPLETE {L}: {len(group.keys() - seen)} decision blocks missing")


def gm(v):
    return math.exp(st.mean(math.log(x) for x in v))


def ratio(p):
    return gm(p[1]) / gm(p[0])


print(f"runs={' '.join(labels)} set={len(group)} wide={len(data)}")
print(f"{'block':>9s} {'group':>5s} {'Mgas':>5s} {'txs':>4s}" + "".join(f" {k + ' base':>10s} {k + ' head':>10s} {k:>7s}" for k in METRICS))
for n in sorted(group):
    row = f"{n:>9s} {group[n]:>5s} {meta[n][0]:5.1f} {meta[n][1]:4d}"
    for k in METRICS:
        p = data[n][k]
        row += f" {st.median(p[0]):10.2f} {st.median(p[1]):10.2f} {100 * (ratio(p) - 1):+6.2f}%" if p[0] and p[1] else f" {'-':>10s} {'-':>10s} {'-':>7s}"
    print(row)

rnd = random.Random(1)
for k in METRICS:
    for g in ("slow", "typ", "set", "wide"):
        ns = [n for n in data if g == "wide" or group.get(n) == g or (g == "set" and n in group)]
        lr = [math.log(ratio(data[n][k])) for n in ns if data[n][k][0] and data[n][k][1]]
        if not lr:
            continue
        boot = sorted(st.mean(rnd.choices(lr, k=len(lr))) for _ in range(2000))
        pct = lambda x: 100 * (math.exp(x) - 1)
        print(f"GEOMEAN {k} {g} blocks={len(lr)} head/base {math.exp(st.mean(lr)):.4f} ({pct(st.mean(lr)):+.2f}%) 95% [{pct(boot[50]):+.2f}%, {pct(boot[1949]):+.2f}%]")
