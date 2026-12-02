#!/usr/bin/env python3
"""mfl.py NAME ROUNDS: per-block newPayload and exec ms of BASE and HEAD on the decision set (set.tsv next to this file), from the
mfl.sh rounds NAME-r<r> in ~/bronze (MFL_DIR overrides); odd rounds node A = BASE. A block's HEAD/BASE ratio is the geomean over
rounds, so the bias of the node sent second (it finds the first node's reads in the page cache) cancels.
GEOMEAN lines: geomean of the block ratios per group, 95% bootstrap interval over blocks."""
import collections
import math
import os
import random
import re
import statistics as st
import sys

name, rounds = sys.argv[1], int(sys.argv[2])
D = os.environ.get("MFL_DIR", os.path.expanduser("~/bronze"))
group = dict(line.split() for line in open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "set.tsv")).read().splitlines()[1:])
ANSI = re.compile(r"\x1b\[[0-9;]*m")
STAGE = re.compile(r"\[np-phase\] stage\s.*?\bblk=(\d+)\s.*?\bexec=([\d.]+)(ns|µs|us|ms|s)\b")
UNIT = {"ns": 1e-6, "µs": 1e-3, "us": 1e-3, "ms": 1.0, "s": 1000.0}


def execs(log):
    d = {}
    for line in open(log, errors="ignore"):
        m = "[np-phase] stage" in line and STAGE.search(ANSI.sub("", line))
        if m:
            d[m[1]] = float(m[2]) * UNIT[m[3]]
    return d


data = collections.defaultdict(lambda: collections.defaultdict(list))  # block -> metric -> [(base, head)] per round
meta, second = {}, []
for r in range(1, rounds + 1):
    L = os.path.join(D, f"{name}-r{r}")
    ea, eb = execs(L + ".log"), execs(L + "-b.log")
    seen = set()
    for line in open(L + ".tsv"):
        f = line.rstrip("\n").split("\t")
        n = f[0]
        if n not in group:
            continue
        a, b, first = float(f[4]), float(f[6]), int(f[8])
        second.append(a - b if first else b - a)
        swap = r % 2 == 0
        data[n]["np"].append((b, a) if swap else (a, b))
        if n in ea and n in eb:
            data[n]["exec"].append((eb[n], ea[n]) if swap else (ea[n], eb[n]))
        meta[n] = (int(f[1]) / 1e6, int(f[2]))
        seen.add(n)
    if seen != group.keys():
        sys.exit(f"MFL_INCOMPLETE {L}: {len(group) - len(seen)} decision blocks missing")


def ratio(pairs):
    return math.exp(st.mean(math.log(h / b) for b, h in pairs))


print(f"rounds={rounds} blocks={len(data)}")
print(f"{'block':>9s} {'group':>5s} {'Mgas':>5s} {'txs':>4s} {'np base':>8s} {'np head':>8s} {'np':>7s} {'exec base':>9s} {'exec head':>9s} {'exec':>7s}")
for n in sorted(data):
    row = f"{n:>9s} {group[n]:>5s} {meta[n][0]:5.1f} {meta[n][1]:4d}"
    for k in ("np", "exec"):
        p = data[n][k]
        if p:
            row += f" {st.median(b for b, _ in p):8.2f} {st.median(h for _, h in p):8.2f} {100 * (ratio(p) - 1):+6.2f}%"
    print(row)

rnd = random.Random(1)
for k in ("np", "exec"):
    for g in ("slow", "typ", "all"):
        lr = [math.log(ratio(data[n][k])) for n in data if data[n][k] and g in ("all", group[n])]
        if not lr:
            continue
        boot = sorted(st.mean(rnd.choices(lr, k=len(lr))) for _ in range(2000))
        pct = lambda x: 100 * (math.exp(x) - 1)
        print(f"GEOMEAN {k} {g} blocks={len(lr)} head/base {math.exp(st.mean(lr)):.4f} ({pct(st.mean(lr)):+.2f}%) 95% [{pct(boot[50]):+.2f}%, {pct(boot[1949]):+.2f}%]")
print(f"ORDER second-minus-first np median {st.median(second):+.3f} ms over {len(second)} block sends")
