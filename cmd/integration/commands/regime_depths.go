// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package commands

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/node/debug"
)

var cmdRegimeDepths = &cobra.Command{
	Use:   "regime-depths",
	Short: "Compute unwind DEPTHS that verifiably hit each runtime regime, from db out to merged snapshots.",
	Long: `Emits a DEPTHS line and a matching REGIMES line, ordered as the
progression they describe — db, then db plus progressively deeper snapshots:
  1 = in changeset   (target above CanUnwindToBlockNum, mode-A window)
  2 = in mdbx        (target below changeset floor, target step has no .kv file)
  3 = volatile range (target step is the one below the newest boundary, where
                      files are still being built, merged and published)
  4 = per-step file  (target step is in a settled commitment .kv, width=1)
  5 = multi-step     (target step is in a merged commitment .kv, width>1)

File layout at soak-driver call time governs which target blocks satisfy
each regime — the subcommand computes them fresh per invocation. Fails
loudly (exit 1) if regime 4 or 5 is unreachable, so the driver never runs
with silent regime-coverage loss. Regime 3 is the one that may be absent;
when it is, the rest keep their numbers rather than closing the gap, so a
consumer mapping regime to mode never relabels a settled file as volatile.`,
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := debug.SetupCobra(cmd, "integration")
		ctx := cmd.Context()

		dirs := datadir.New(datadirCli)
		// regime-depths only reads — TxNums, the head block, and the
		// commitment file names. Opening it read-write and applying
		// migrations means it cannot be pointed at a datadir worth keeping,
		// which is the state a boundary target is most worth computing for.
		// Default is unchanged so the soak's Phase 3.5 keeps its behaviour.
		db, err := openDB(ctx, dbCfg(dbcfg.ChainDB, dirs.Chaindata).Readonly(regimeDepthsReadonly),
			!regimeDepthsReadonly, logger)
		if err != nil {
			return fmt.Errorf("open DB: %w", err)
		}
		defer db.Close()

		tx, err := db.BeginTemporalRo(ctx)
		if err != nil {
			return fmt.Errorf("begin temporal ro: %w", err)
		}
		defer tx.Rollback()

		stepSize := tx.Debug().StepSize()
		if stepSize == 0 {
			return errors.New("aggregator StepSize == 0")
		}

		headPtr := rawdb.ReadCurrentBlockNumber(tx)
		if headPtr == nil {
			return errors.New("ReadCurrentBlockNumber returned nil")
		}
		headBlock := *headPtr

		changesetFloor, err := rawtemporaldb.CanUnwindToBlockNum(tx)
		if err != nil {
			return fmt.Errorf("CanUnwindToBlockNum: %w", err)
		}

		commitmentFiles, err := scanCommitmentKVFiles(dirs.SnapDomain, stepSize)
		if err != nil {
			return fmt.Errorf("scan commitment .kv files: %w", err)
		}
		if len(commitmentFiles) == 0 {
			return errors.New("no commitment .kv files found")
		}

		maxEndStep := uint64(0)
		for _, f := range commitmentFiles {
			if f.toStep > maxEndStep {
				maxEndStep = f.toStep
			}
		}

		blockAtStepEnd := func(step uint64) (uint64, error) {
			if step == 0 {
				return 0, nil
			}
			bn, ok, ferr := rawdbv3.TxNums.FindBlockNum(ctx, tx, step*stepSize-1)
			if ferr != nil {
				return 0, ferr
			}
			if !ok {
				return 0, fmt.Errorf("FindBlockNum(step=%d, txN=%d): not found", step, step*stepSize-1)
			}
			return bn, nil
		}

		// Regime 1: in changeset — target strictly between changesetFloor
		// and head. Pick middle of the window; fall back to floor+1 for
		// very narrow windows.
		if headBlock <= changesetFloor+1 {
			return fmt.Errorf("regime 1 unreachable: no room between changesetFloor and head head=%v changesetFloor=%v", headBlock, changesetFloor)
		}
		r1Target := (changesetFloor + headBlock) / 2
		if r1Target <= changesetFloor {
			r1Target = changesetFloor + 1
		}

		// Regime 2: in MDBX — target step > maxEndStep (no file yet), below changesetFloor.
		blockMaxStep, err := blockAtStepEnd(maxEndStep)
		if err != nil {
			return fmt.Errorf("blockAtStepEnd(maxEndStep) maxEndStep=%v: %w", maxEndStep, err)
		}
		if changesetFloor <= blockMaxStep {
			return fmt.Errorf("regime 2 unreachable: changesetFloor is inside the in-MDBX region blockMaxStep=%v changesetFloor=%v", blockMaxStep, changesetFloor)
		}
		r2Target := (blockMaxStep + changesetFloor) / 2

		// Regime 3: in per-step file — first commitment .kv with width == 1.
		var perStepFile *commitmentKV
		for i := range commitmentFiles {
			if commitmentFiles[i].width() == 1 {
				perStepFile = &commitmentFiles[i]
				break
			}
		}
		if perStepFile == nil {
			// Name the unwind that would create one, so the caller can act
			// instead of waiting out a boundary that is hours away at chain
			// cadence.
			if step, ok := rebuildTargetStep(commitmentFiles); ok {
				if bn, berr := blockAtStepEnd(step); berr == nil {
					fmt.Printf("REBUILD_TARGET=%d\n", bn)
				}
			}
			return errors.New("regime 4 unreachable: no commitment .kv file with width==1")
		}
		r3Lo, err := blockAtStepEnd(perStepFile.fromStep)
		if err != nil {
			return fmt.Errorf("blockAtStepEnd(per-step from): %w", err)
		}
		r3Hi, err := blockAtStepEnd(perStepFile.toStep)
		if err != nil {
			return fmt.Errorf("blockAtStepEnd(per-step to): %w", err)
		}
		r3Target := (r3Lo + r3Hi) / 2

		// Regime 4: in multi-step file — widest MERGED file (fromStep>0)
		// whose txN range maps to distinct blocks in this datadir.
		// Unwind into the initial frozen `.0-N.kv` IS supported, but the
		// resulting depth is huge for a soak iter; the shallower
		// non-frozen merged files exercise the same regime with a
		// tractable iter runtime. AND a multi-step file whose txN range
		// predates the datadir's block-level index (fresh sync under
		// --prune.mode=minimal where preverified blocks/txns cover only
		// a subset of the historical state files) is also unusable —
		// blockAtStepEnd collapses both fromStep and toStep to the
		// same fallback block, and the emitted lo/hi range degenerates.
		// Iterate by width, largest first, keeping the first file whose
		// range maps to distinct blocks.
		candidates := make([]int, 0, len(commitmentFiles))
		for i := range commitmentFiles {
			if commitmentFiles[i].width() > 1 && commitmentFiles[i].fromStep > 0 {
				candidates = append(candidates, i)
			}
		}
		sort.Slice(candidates, func(a, b int) bool {
			return commitmentFiles[candidates[a]].width() > commitmentFiles[candidates[b]].width()
		})
		var multiStepFile *commitmentKV
		var r4Lo, r4Hi uint64
		for _, i := range candidates {
			lo, err := blockAtStepEnd(commitmentFiles[i].fromStep)
			if err != nil {
				logger.Error("blockAtStepEnd(multi-step from)", "err", err, "file", commitmentFiles[i].name)
				continue
			}
			hi, err := blockAtStepEnd(commitmentFiles[i].toStep)
			if err != nil {
				logger.Error("blockAtStepEnd(multi-step to)", "err", err, "file", commitmentFiles[i].name)
				continue
			}
			if lo >= hi {
				// Degenerate: fromStep and toStep both map to the same
				// fallback block. File's txN range predates the datadir's
				// block-level index. Try the next candidate.
				continue
			}
			multiStepFile = &commitmentFiles[i]
			r4Lo = lo
			r4Hi = hi
			break
		}
		if multiStepFile == nil {
			return errors.New("regime 5 unreachable: no multi-step commitment .kv file (fromStep>0, width>1) whose txN range maps to distinct blocks in the datadir; every candidate collapses to a single block via blockAtStepEnd")
		}
		r4Target := (r4Lo + r4Hi) / 2

		// TxNums-index corruption guard: shift back up to 100 blocks if the
		// picked target's TxNums.Max returns a value > head's txN (the
		// anomaly we saw at cleanrun6 block 3,007,257).
		headTxN, err := rawdbv3.TxNums.Max(ctx, tx, headBlock)
		if err != nil {
			return fmt.Errorf("TxNums.Max(head): %w", err)
		}
		targets := []*uint64{&r1Target, &r2Target, &r3Target, &r4Target}
		for _, t := range targets {
			for shift := uint64(0); shift < 100 && *t > shift; shift++ {
				candTx, terr := rawdbv3.TxNums.Max(ctx, tx, *t-shift)
				if terr == nil && candTx <= headTxN {
					*t -= shift
					break
				}
			}
		}

		var emitted []regimeDepth
		emit := func(regime int, target, lo, hi uint64, in string) {
			depth := headBlock - target
			fmt.Printf("regime=%d depth=%d target=%d in=%s lo=%d hi=%d\n",
				regime, depth, target, in, lo, hi)
			emitted = append(emitted, regimeDepth{regime: regime, depth: depth})
		}
		emit(1, r1Target, changesetFloor+1, headBlock-1, "changeset")
		emit(2, r2Target, blockMaxStep+1, changesetFloor-1, "mdbx")

		// Regime 3 is the volatile snapshot range: the step below the newest
		// boundary, where files are still being built, merged and published.
		// It is the only optional regime — when it cannot be named the others
		// keep their numbers, so a consumer mapping regime to mode never
		// relabels a settled file as a volatile one.
		if vStep, ok := volatileTargetStep(commitmentFiles); ok {
			vLo, loErr := blockAtStepEnd(vStep)
			vHi, hiErr := blockAtStepEnd(vStep + 1)
			switch {
			case loErr != nil || hiErr != nil:
				logger.Warn("volatile regime unavailable: step does not map to blocks",
					"step", vStep, "loErr", loErr, "hiErr", hiErr)
			case vLo >= vHi:
				logger.Warn("volatile regime unavailable: step collapses to one block",
					"step", vStep, "lo", vLo, "hi", vHi)
			default:
				vTarget := (vLo + vHi) / 2
				emit(3, vTarget, vLo+1, vHi, fmt.Sprintf("volatile-step:%d", vStep))
				fmt.Printf("VOLATILE_DEPTH=%d\n", headBlock-vTarget)
			}
		} else {
			logger.Warn("volatile regime unavailable: no step below the newest boundary")
		}

		emit(4, r3Target, r3Lo+1, r3Hi, "per-step:"+perStepFile.name)
		emit(5, r4Target, r4Lo+1, r4Hi, "multi-step:"+multiStepFile.name)

		depths, regimes := depthsAndRegimes(emitted)
		fmt.Printf("DEPTHS=%s\n", depths)
		fmt.Printf("REGIMES=%s\n", regimes)

		return nil
	},
}

type commitmentKV struct {
	name     string
	fromStep uint64
	toStep   uint64
}

func (c commitmentKV) width() uint64 { return c.toStep - c.fromStep }

// maxRebuildSteps caps a regime-3 rebuild. On hoodi a step is ~7.5k
// blocks; past this the unwind costs more than the iteration it is
// preparing for.
const maxRebuildSteps = 8

// rebuildTargetStep names the step to unwind to so that forward
// re-execution leaves a width-1 commitment file behind. A bootstrap
// whose files all arrive merged has no such file and cannot build one
// at chain cadence, where a step takes hours. Unwinding into the
// shallowest merged boundary trims it, and the rebuild then lays the
// range down one step at a time.
func rebuildTargetStep(files []commitmentKV) (uint64, bool) {
	var target, frontier uint64
	found := false
	for _, f := range files {
		if f.toStep > frontier {
			frontier = f.toStep
		}
		if f.width() > 1 && (!found || f.fromStep > target) {
			target, found = f.fromStep, true
		}
	}
	if !found || frontier-target > maxRebuildSteps {
		return 0, false
	}
	return target, true
}

// volatileTargetStep names the step an unwind must land in to cross the newest
// step boundary: the one immediately below the frontier. The four regimes pick
// a target by how its step is stored, so none of them lands there on purpose,
// and the node is still building that step while the unwind runs.
// regimeDepth pairs a regime with how far back from head its target sits.
type regimeDepth struct {
	regime int
	depth  uint64
}

// depthsAndRegimes renders the two parallel CSVs the soak consumes, ordered by
// regime so the list reads as the progression it is: db, db, volatile
// snapshots, settled snapshots, merged snapshots. The soak randomises
// execution order per iteration; this ordering is for the reader.
func depthsAndRegimes(entries []regimeDepth) (depths, regimes string) {
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b regimeDepth) int { return a.regime - b.regime })
	ds := make([]string, 0, len(sorted))
	rs := make([]string, 0, len(sorted))
	for _, e := range sorted {
		ds = append(ds, strconv.FormatUint(e.depth, 10))
		rs = append(rs, strconv.Itoa(e.regime))
	}
	return strings.Join(ds, ","), strings.Join(rs, ",")
}

func volatileTargetStep(files []commitmentKV) (uint64, bool) {
	var frontier uint64
	for _, f := range files {
		if f.toStep > frontier {
			frontier = f.toStep
		}
	}
	if frontier < 2 {
		return 0, false
	}
	return frontier - 1, true
}

func scanCommitmentKVFiles(domainDir string, stepSize uint64) ([]commitmentKV, error) {
	entries, err := os.ReadDir(domainDir)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", domainDir, err)
	}
	var out []commitmentKV
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(name, ".kv") {
			continue
		}
		if !strings.Contains(name, "-commitment.") {
			continue
		}
		info, _, parsed := snaptype.ParseFileName("", name)
		if !parsed || info.From >= info.To {
			continue
		}
		var fromStep, toStep uint64
		if info.Version.Cmp(version.TxNumNamingPivot) < 0 {
			fromStep, toStep = info.From, info.To
		} else {
			fromStep, toStep = info.From/stepSize, info.To/stepSize
		}
		out = append(out, commitmentKV{name: name, fromStep: fromStep, toStep: toStep})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].fromStep < out[j].fromStep })
	return out, nil
}

var regimeDepthsReadonly bool

func init() {
	withDataDir(cmdRegimeDepths)
	withChain(cmdRegimeDepths)
	cmdRegimeDepths.Flags().BoolVar(&regimeDepthsReadonly, "readonly", false,
		"open the datadir read-only and skip migrations; safe against a datadir being kept or one a node holds open")
	rootCmd.AddCommand(cmdRegimeDepths)
}
