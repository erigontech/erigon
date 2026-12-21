#!/usr/bin/env python3
# go test -exec wrapper: peak RSS of the package and of each top-level test, appended to $RSS_LOG
import os, re, resource, subprocess, sys, threading, time

log = os.environ["RSS_LOG"]
pkg = os.path.relpath(os.getcwd(), os.environ["GITHUB_WORKSPACE"])
args = sys.argv[1:]
if not any(a.startswith("-test.v") for a in args):
    args.append("-test.v")
t0 = time.time()
p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1, errors="replace")
running, peak = set(), {}
lock = threading.Lock()

def rss():
    try:
        with open(f"/proc/{p.pid}/status") as f:
            for l in f:
                if l.startswith("VmRSS:"):
                    return int(l.split()[1]) // 1024
    except OSError:
        pass
    return 0

def sample():
    while p.poll() is None:
        r = rss()
        with lock:
            for t in running:
                peak[t] = max(peak.get(t, 0), r)
        time.sleep(0.5)

threading.Thread(target=sample, daemon=True).start()
ev = re.compile(r"^(=== RUN|=== CONT|=== PAUSE|--- PASS:|--- FAIL:|--- SKIP:)\s+(\S+)")
quiet = re.compile(r"^\s*(=== RUN|=== CONT|=== PAUSE|=== NAME|--- PASS:|--- SKIP:)")
for line in p.stdout:
    m = ev.match(line)
    if m:
        kind, name = m.group(1), m.group(2).split("/")[0]
        with lock:
            if kind in ("=== RUN", "=== CONT"):
                running.add(name)
            else:
                running.discard(name)
    if not quiet.match(line):
        sys.stdout.write(line)
code = p.wait()
maxrss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss // 1024
top = sorted(peak.items(), key=lambda kv: -kv[1])[:5]
with open(log, "a") as f:
    f.write(f"PKG {maxrss} {int(time.time() - t0)} {pkg}\n")
    for t, r in top:
        f.write(f"TEST {r} {pkg} {t}\n")
sys.exit(code)
