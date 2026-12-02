# summary.py BASE.txt HEAD.txt: per case median newPayload, delta and a range-overlap mark; stage deltas (ms); geomean.
import sys, re, math, statistics as st, collections
def load(p):
    d = collections.defaultdict(lambda: collections.defaultdict(list))
    for l in open(p):
        if not l.startswith('Benchmark'): continue
        f = l.split(); name = re.sub(r'^BenchmarkEngineXFixtures/|-\d+$', '', f[0])
        for i in range(2, len(f) - 1, 2):
            try: d[name][f[i + 1]].append(float(f[i]))
            except ValueError: pass
    return d
a, b = load(sys.argv[1]), load(sys.argv[2])
def sig(x, y): return '*' if min(x) > max(y) or max(x) < min(y) else ' '
print(f"{'case':<72} n" + '  base_ms  head_ms   delta  mgas/s  allocs/tx   B/tx')
logs = []
for c in a:
    if c not in b: continue
    x, y = a[c]['ns/op'], b[c]['ns/op']
    mx, my = st.median(x), st.median(y); logs.append(math.log(my / mx))
    al = lambda m: (st.median(a[c][m]), st.median(b[c].get(m, [0])))
    ga, gb = al('mgas/s'); aa, ab = al('allocs/tx'); ba, bb = al('B/tx')
    print(f'{c[:72]:<72} {min(len(x), len(y)):2d} {mx/1e6:8.1f} {my/1e6:8.1f} {100*(my/mx-1):+6.2f}%{sig(x, y)} {ga:5.0f}>{gb:<5.0f} {100*(ab/aa-1) if aa else 0:+6.1f}% {100*(bb/ba-1) if ba else 0:+6.1f}%')
if logs: print(f'GEOMEAN newPayload {100*(math.exp(sum(logs)/len(logs))-1):+.2f}% over {len(logs)} cases (* = ranges do not overlap)')
stages = ['setup_ms', 'txroot_ms', 'insert_ms', 'sendwait_ms', 'exec_ms', 'spine_ms', 'wkwait_ms', 'applylag_ms', 'commit_ms', 'accum_ms', 'rcptroot_ms', 'tail_ms']
print('\nstage ms base>head (median)')
print(f"{'case':<72}" + ''.join(f'{s[:-3]:>14}' for s in stages))
for c in a:
    if c not in b or 'spine_ms' not in a[c]: continue
    row = ''
    for s in stages:
        x, y = a[c].get(s), b[c].get(s)
        row += f'{st.median(x):6.1f}>{st.median(y):<7.1f}' if x and y else f"{'-':>14}"
    print(f'{c[:72]:<72}' + row)
