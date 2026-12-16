"""Keeps, for each load level of each rpc_perf pattern, the slowest-call flight-recorder trace.

Usage: select_slow_traces.py <vegeta bin dir> <trace dir> <out dir> [--prune]
With --prune, also deletes from <trace dir> every trace older than 30 s that is not the slowest of its row:
such a trace can no longer be selected, and the traces of a whole run do not fit on the disk.
Repetition windows come from the rpc_perf files <YYYYmmddHHMMSS>_<chain>_<client>_<method>_<qps>_<dur>_<rep>.bin;
traces are slow_<unix ms>_<duration us>_<method>.trace, named when the slow call finished.
"""
import os, re, shutil, sys, datetime, time

bin_dir, trace_dir, out_dir = sys.argv[1:4]
prune = "--prune" in sys.argv[4:]
os.makedirs(out_dir, exist_ok=True)

reps = []
for name in (os.listdir(bin_dir) if os.path.isdir(bin_dir) else []):
    m = re.match(r"^(\d{14})_[^_]+_[^_]+_(.+)_(\d+)_(\d+)_(\d+)\.bin$", name)
    if m:
        start = datetime.datetime.strptime(m.group(1), "%Y%m%d%H%M%S").timestamp()
        reps.append((start, m.group(2), int(m.group(3)), int(m.group(4)), int(m.group(5)), name))
reps.sort()

# A row is a run of consecutive repetitions with the same method and load (one row of the compare table).
rows, prev = [], None
for r in reps:
    key = (r[1], r[2])
    if key != prev:
        rows.append([])
        prev = key
    rows[-1].append(r)

traces = []
for name in os.listdir(trace_dir):
    m = re.match(r"^slow_(\d+)_(\d+)_(.+)\.trace$", name)
    if m:
        traces.append((int(m.group(1)) / 1000, int(m.group(2)) / 1000, m.group(3), name))

kept, selected = set(), set()
with open(os.path.join(out_dir, "index.tsv"), "w") as idx:
    idx.write("row\tmethod\tqps\trep\tcall_ms\tcall_method\tend_unix\ttrace\n")
    for i, row in enumerate(rows):
        best = None
        for start, method, qps, dur, rep, binname in row:
            for end, ms, call_method, tname in traces:
                if start <= end <= start + dur + 2 and (best is None or ms > best[0]):
                    best = (ms, call_method, end, tname, rep)
        method, qps = row[0][1], row[0][2]
        if best is None:
            idx.write(f"{i}\t{method}\t{qps}\t-\t-\t-\t-\t-\n")
            continue
        ms, call_method, end, tname, rep = best
        kept.add(tname)
        dst = f"row{i:02d}_{method}_{qps}_rep{rep}_{ms:.0f}ms_{call_method}.trace"
        selected.add(dst)
        if not os.path.exists(os.path.join(out_dir, dst)):
            shutil.copy(os.path.join(trace_dir, tname), os.path.join(out_dir, dst))
        idx.write(f"{i}\t{method}\t{qps}\t{rep}\t{ms:.1f}\t{call_method}\t{end:.3f}\t{dst}\n")
        for start, m2, q2, d2, r2, binname in row:
            csv = os.path.join(bin_dir, binname[:-4] + ".proc.csv")
            if os.path.exists(csv):
                shutil.copy(csv, out_dir)

for name in os.listdir(out_dir):
    if name.startswith("row") and name.endswith(".trace") and name not in selected:
        os.remove(os.path.join(out_dir, name))

if prune:
    now = time.time()
    for end, ms, call_method, tname in traces:
        if tname not in kept and end < now - 30:
            os.remove(os.path.join(trace_dir, tname))
