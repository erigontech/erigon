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
- SHAs from before commitment v3 became the default need `XFLAGS=--experimental.commitment-v3` (run.sh passes XFLAGS to every node).
- Deploy: copy `mfl.sh`, `mfl.py` and `set.tsv` to `~/mfl/` on n0.
- Per-run logs: `~/bronze/NAME-<i><b|h>.{tsv,log}`; `NAME-w` is the warm-up run.
- Output: `~/mfl/NAME.txt` holds the BIN lines, a per-block table for the set (np, stage and exec ms for base and head, and the
  head/base change) and GEOMEAN lines. These cover `np` (client newPayload), `stage` (exec + commitment) and `exec`, for each group:
  slow (20), typ (98), set (both) and wide (all 1,205 blocks from the first set block on). Each has a 95% bootstrap interval over
  blocks. The BIN and GEOMEAN lines also go to `~/labq/ledger.tsv` with the tag `NAME-mfl`.
- Wall time: 32 min per A/B (5 runs of ~6.4 min each, builds excluded).

## How to read it

- Decide on `stage wide` and `exec wide`. Use `stage slow` / `exec slow` as the target-group check.
- `np` is for reference only. The flush wait after the previous block's FCU lands in newPayload at random, for example 266 vs
  57 ms on the same block.
- Check `EVMrun%64` in the BIN lines. When the two arms differ, the result can be layout.
- A/A noise (2616625193 against itself, 2026-12-02), 95% interval:

| metric | slow (20) | typ (98) | set (118) | wide (1,205) |
|---|---|---|---|---|
| np | -10.0% [-25.2, +6.6] | +3.0% [-7.1, +14.3] | +0.7% [-8.2, +9.8] | -0.1% [-2.8, +2.6] |
| stage | -0.5% [-4.9, +3.8] | -0.9% [-3.0, +1.2] | -0.8% [-2.7, +1.0] | +0.1% [-0.6, +0.7] |
| exec | -0.3% [-4.7, +4.5] | -0.8% [-2.9, +1.2] | -0.7% [-2.5, +1.1] | -0.0% [-0.7, +0.7] |

- Rule: a move counts when the `stage wide` or `exec wide` interval excludes 0 and the move is larger than ~1% (twice the A/A
  half-width). `slow` alone needs more than ~5%. For a smaller effect, use ROUNDS=2.

## What it does not cover

- It covers only the commitment-v3 mainnet blocks at one point in time (Dec 2026), with BAL off, as on mainnet.
- It never measures cold-start blocks, because the set starts after 111 warmup blocks.
- The numbers are client newPayload time over HTTP, so the flush wait of the previous block's FCU is in np. Use `exec` when
  np is noisy.

## Calibration (n0, 2026-12-02/03)

| pair | EVMrun%64 | stage wide | exec wide | stage slow | vrep2 (6 runs, ~50 min) |
|---|---|---|---|---|---|
| A/A 2616625193 | 0 / 0 | +0.07% [-0.59, +0.72] | -0.02% [-0.66, +0.66] | -0.49% [-4.85, +3.78] | - |
| convoy stub 2616625193 -> fea88e00f6 | 0 / 32 | -1.52% [-2.12, -0.94] | -1.65% [-2.28, -1.03] | +3.12% [-3.85, +10.88] | np median 39.1 -> 39.1, exec 31 -> 31 ms |
| vspn 168a5baab3 -> 4fa38e625a (XFLAGS v3) | 32 / 32 | +17.98% [+16.96, +19.10] | +21.56% [+20.34, +22.77] | +3.02% [-1.43, +7.56] | np median +15%, exec 31 -> 36 ms |

- The known mover is found with a tight interval. The slow-20 alone hide it (+3%): slow blocks are bound by a critical path,
  and this lever acts on the typical block. So decide on `wide`, not on `slow`.
- The convoy stub's -1.5% is outside the A/A band, but the arms differ in layout (0 vs 32). vrep2's "0.0%" was a median with
  exec rounded to whole ms, which cannot show 1.5%. Re-run with matched layout before calling it.
