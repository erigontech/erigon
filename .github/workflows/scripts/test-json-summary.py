# usage: test-json-summary.py run.log; package start/end/elapsed and the slowest tests from go test -json
import json, sys
from datetime import datetime
pk, tests = {}, []
for line in open(sys.argv[1], errors="replace"):
    if not line.startswith("{"):
        continue
    try:
        e = json.loads(line)
    except ValueError:
        continue
    p = e.get("Package", "").replace("github.com/erigontech/erigon/", "")
    t = datetime.fromisoformat(e["Time"][:26]) if "Time" in e else None
    if not e.get("Test"):
        if e["Action"] == "start":
            pk.setdefault(p, {})["start"] = t
        elif e["Action"] in ("pass", "fail", "skip") and "Elapsed" in e:
            pk.setdefault(p, {}).update(end=t, el=e["Elapsed"], res=e["Action"])
    elif e["Action"] in ("pass", "fail") and "/" not in e["Test"] and "Elapsed" in e:
        tests.append((e["Elapsed"], p, e["Test"], e["Action"]))
starts = [v["start"] for v in pk.values() if "start" in v]
t0 = min(starts)
print("PKGS by elapsed: elapsed start end package")
for p, v in sorted(pk.items(), key=lambda kv: -kv[1].get("el", 0))[:30]:
    if "start" in v and "end" in v:
        print(f"PKG {v['el']:7.1f} {(v['start']-t0).total_seconds():6.0f} {(v['end']-t0).total_seconds():6.0f} {v['res']} {p}")
print("TESTS by elapsed")
for el, p, t, a in sorted(tests, reverse=True)[:60]:
    print(f"TEST {el:7.1f} {a} {p} {t}")
