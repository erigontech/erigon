# Fast loop: Benchmarkoor fixtures in-process

`BenchmarkEngineXFixtures` (execution/engineapi/engineapitester/engine_x_bench_test.go) loads the EEST tests-benchmark
engine-x fixtures that Benchmarkoor runs, starts one in-process Erigon node per pre-alloc group (genesis from the
pre-alloc, default commitment, the normal parallel exec) and sends each test's payloads through the engine API, tests back
to back as Benchmarkoor does. ns/op is the newPayload of the test block. It also reports mgas/s, ns/tx, allocs/tx, B/tx and,
when the np-split timers are built in, the stage split (setup, txroot, insert, sendwait, exec, spine, wkwait, applylag,
commit, accum, rcptroot, tail; ms).

`run.sh` builds two commits and runs an interleaved A/B; one round is one fresh process per arm.

## How to run (n5)

```
# queue it, never run beside another measurement
~/lab/boxq.sh front 'bash ~/fastloop/run.sh <BASE_SHA> <HEAD_SHA> > ~/fastloop/<name>.log 2>&1'
# BAL-on, more rounds, the gap set, an env stub on the same binary:
BAL=on COUNT=6 bash ~/fastloop/run.sh <SHA> <SHA>
RUN=gap bash ~/fastloop/run.sh <BASE_SHA> <HEAD_SHA>
bash ~/fastloop/run.sh <SHA> <SHA> 'STUB_X=true'          # HEAD_ENV goes to the HEAD arm only
CPUS=0-15 PROCS=16 bash ~/fastloop/run.sh <BASE> <HEAD>   # when sender wait matters
```

- Pass SHAs (a SHA missing in `~/fastloop/repo` must be full 40 chars) or branch names (fetched). Each SHA gets the bench files from `BENCH_REF`
  (default `alex/fastloop_test_39_dbg`) and the np-split timers when they cherry-pick (else `NO_TIMERS`: no stage columns,
  newPayload numbers are still valid). The runner file is taken from `BENCH_REF`, so bases older than 2026-11-25 may not build.
- `BAL=off`: Osaka fixtures (`FIXTURES_OFF`, default `~/eest-bench-v0.0.9/.../for_osaka_at_0150M`), the BAL-off path.
  `BAL=on`: Amsterdam balfix fixtures (`FIXTURES_ON`, default `~/bench/balfix/.../for_amsterdam_at_0150M`).
- `RUN` is a regex on the full test name. Default: 4 ether_transfers rows (warm_access True/False x a_to_diff_acc /
  diff_acc_to_diff_acc, non_empty, amount_1) + ether_transfers_to_precompile 0x04/0x09/0x0c amount 0/1.
  `RUN=gap` adds the worst rows of mixed_dependency_graph, log_benchmark, returndatacopy, create, storage_access_cold,
  auth_transaction, dup, push, keccak, calldatacopy_from_origin, memory_access (gap.re; rows missing in a fixture set are skipped).
- Defaults: cores 8-15, GOMAXPROCS=8, 6 rounds. Wall time: BAL-off 10 rows ~10 s per round, BAL-on ~50 s per round
  (genesis of the 116 MB pre-alloc), plus ~80 s per new build.
- Output: `~/fastloop/runs/<time>-<base>-<head>-<bal>/` with raw base.txt/head.txt, benchstat.txt and summary.txt.
  The log ends with `FASTLOOP_DONE <dir> <seconds>`.

## How to read it

- summary.txt: per row median newPayload base/head, delta (negative = faster), `*` when the ranges do not overlap,
  mgas/s, allocs/tx and B/tx change; then the median stage split per row; then `GEOMEAN newPayload` over the rows.
- Check `EVM.run%64` in the `BIN` lines: equal in both arms, or the delta can be layout (pad commit 1acb7b8f56).
- Noise (2026-12-02, A/A): BAL-off rows within +-1.7%, geomean +0.06% (10 rounds); BAL-on rows up to +-4%, geomean +0.2% (6 rounds)
  and once -2.3% (10 rounds, older harness): BAL-on needs a bigger margin.
\-\ BAL\-on\ gate\:\ run\ BAL\-on\ decisions\ with\ \`CPUS\=3\-7\,11\-15\ PROCS\=10\`\ \(Benchmarkoor\'s\ cpuset\)\.\ There\ the\ et\-row\ spine\ is\ within\ 12\%\ of\ same\-box\ Benchmarkoor\ \(x0\.88\-1\.00\)\ and\ setup\ within\ 20\%\ in\ 3\ of\ 4\ rows\ \(wF_a_to\ x0\.70\)\.\ Setup\-side\ and\ tail\-side\ levers\ still\ go\ to\ the\ box\ screen\.
- BAL-on gate: run BAL-on decisions with `CPUS=3-7,11-15 PROCS=10` (Benchmarkoor's cpuset). There the et-row spine is within 12% of same-box Benchmarkoor (x0.88-1.00) and setup within 20% in 3 of 4 rows (wF_a_to x0.70). Setup-side and tail-side levers still go to the box screen.
- Decision rule: decide on BAL-off for anything under 3%. A candidate must show >= 1-2% on the gap set geomean (and
  beyond the A/A band on its target rows) before it gets a box screen or a full Benchmarkoor pair.

## Calibration (n5, 2026-12-02)

| check | fast loop | Benchmarkoor |
|---|---|---|
| #26941 BAL-on, et_pre 0x09 amount_1 | +6.5% mgas/s (1451 -> 1546) | +5.9% (903 -> 956) |
| #26941 BAL-on, et / et_pre rows | +4..7% / +4..11% | +4.8% / +5.8% |
| #26941 BAL-off, et / et_pre rows | +2.0..3.3% / +0.2..1.8% | +2.2% / +3.1..3.5% |
| chargebase 16cce91f53, BAL-off wF_dd / wT_dd / a_to rows | -3.6% / -5.1% / flat | -3.6% / -1.7% / flat |
| quiet-below 4e7dd0eb91, BAL-on et rows / set | +1.6..2.5% slower / -0.3% | 0.98-0.99 / full -0.59% |

Stage split of the et rows (BAL-off, same box): exec (spine + worker wait) and tail within 20% of the Benchmarkoor share
on 9 of 10 cells. Setup is ~2.7x shorter (4.5 vs 12 ms: tx root hash, insert, and GC in a long-lived container) and the
sender wait is longer with 8 CPUs than Benchmarkoor's 16 HT (`CPUS=0-15 PROCS=16` brings wF_a_to to 16.3 vs 16.6 ms).
