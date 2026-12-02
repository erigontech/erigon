# Mainnet fast loop: A/B on real blocks (n0)

`mfl.sh` A/B-tests two SHAs on the Bronze decision set `set.tsv`: the 20 slowest mainnet blocks per gas
(/Users/alex/prof/mainnet-slow-2026-12-02) and 98 typical blocks (every 12th block from position 112). The blocks come from
`~/bz/blocks-v3.jsonl`, which are the blocks after the head of `/erigon-data/mainnet39_v3_src` (26478428). The script feeds the
first 1,316 blocks, which are all the blocks up to the last block in the set. It reports the per-block ratio only for the
blocks in the set. The first 111 blocks are warmup.

It reuses `~/lab/replay/run.sh` with real binaries, the engine API, parallel exec and commitment v3 (the default). Only one
node runs at a time, each on a fresh clone of `mainnet39_v3_src`:
- First comes a discarded warm-up run (300 blocks, BASE), then `base head head base` per round (ROUNDS, default 1).
  The ABBA order cancels a linear drift.
- A block's ratio is the geomean of its HEAD runs divided by the geomean of its BASE runs.
- The script builds both SHAs with `bzb.sh`, prints `EVM.run%64` for both, pauses the v3 tip node and holds `vmbench-calls.lock`.
- run.sh's paired mode (two nodes, every block to both) is not usable on n0. Two 22G chaindata copies do not fit in the page
  cache (62G RAM), so np rose from ~39 ms to ~190 ms median.

## How to run

```
# n0, always through the queue; tag the line so it never starts in the 14:20-18:00Z calls window
~/lab/boxq.sh add 'bash ~/mfl/mfl.sh NAME BASE_SHA HEAD_SHA [HEAD_ENV] > ~/mfl/NAME.out 2>&1 # vmbench-calls.lock window'
ROUNDS=2 bash ~/mfl/mfl.sh ...           # 8 measured runs for small effects
bash ~/mfl/mfl.sh NAME SHA SHA 'STUB_X=true'   # env stub on one binary: HEAD_ENV goes to the HEAD arm only
```
- Pass full SHAs, or 12-char prefixes of binaries that already exist in `~/bz/bin`.
- Deploy: copy `mfl.sh`, `mfl.py` and `set.tsv` to `~/mfl/` on n0.
- Per-run logs: `~/bronze/NAME-<i><b|h>.{tsv,log}`; `NAME-w` is the warm-up run.
- Output: `~/mfl/NAME.txt` holds the BIN lines, a per-block table (np and exec ms for base and head, head/base change) and the
  GEOMEAN lines per group (slow, typ, all) for newPayload and stage exec, with a 95% bootstrap interval over blocks. The BIN and
  GEOMEAN lines also go to `~/labq/ledger.tsv` with the tag `NAME-mfl`.
- Wall time: TBD from the calibration runs (estimate ~6 min per run, ~28 min per A/B with the default).

## What it does not cover

- It covers only the commitment-v3 mainnet blocks at one point in time (Dec 2026), with BAL off, as on mainnet.
- It never measures cold-start blocks, because the set starts after 111 warmup blocks.
- The numbers are client newPayload time over HTTP, so the flush wait of the previous block's FCU is in np. Use `exec` when
  np is noisy.
