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

package storage

import (
	"context"
	"fmt"
	"sort"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// unwindSnapshotsPastBlock removes every snapshot file whose entire
// content lies past toBlock: block files with FromBlock > toBlock and
// state/history/idx files with FromStep >= stepBoundary. Straddle
// files stay — block straddles source [FromBlock, toBlock] for the
// writable DB, state straddles are regen-truncated in place by
// regenerateBoundaryStepFiles. Caplin/meta/salt files are out of
// scope (different axes).
//
// Per-file: Inventory.RemoveFile → FS delete (file + .torrent) →
// downloaderClient.Delete → republishChainToml. Returns the sorted
// removed names for caller logging.
func (p *Provider) unwindSnapshotsPastBlock(ctx context.Context, tx kv.TemporalRwTx, toBlock uint64) ([]string, error) {
	if p.Inventory == nil {
		// No inventory to traverse; nothing to trim. Tools / tests
		// that construct a bare Provider without the snapshot-flow
		// component hit this branch.
		return nil, nil
	}

	stepBoundary, lastTxNum, err := p.computeStepBoundaryForBlock(ctx, tx, toBlock)
	if err != nil {
		return nil, err
	}

	toRemove := p.collectFilesPastBlock(toBlock, stepBoundary, lastTxNum)

	// Block-snapshot straddle rebuilds. The file whose [FromBlock,
	// ToBlock) straddles toBlock has valid block-data for blocks ≤
	// toBlock that the writable DB doesn't carry. Under the universal
	// two-v4-then-merge lifecycle, the rebuild produces v4 #1:
	// [FromBlock, toBlock+1) — a raw-block file preserving every
	// block up to and including toBlock. Non-1000-aligned newTo is
	// the whole point of v4 naming (%07d-%07d in FileInfo.As), so
	// frozen data stays in files rather than being seeded into the
	// writable DB.
	//
	// Each type (Headers, Bodies, Transactions) gets a per-file
	// rebuild that copies entries for [FromBlock, newTo) into a new
	// .seg with the v4 name. Order matters: Transactions'
	// IndexBuilderFunc reads the bodies file at the same range, so
	// bodies must be rebuilt before transactions.
	newTo := toBlock + 1
	rebuildPaths, straddleRefs, err := p.rebuildBlockStraddles(ctx, tx, toBlock, newTo)
	if err != nil {
		return nil, err
	}
	for _, r := range straddleRefs {
		toRemove = append(toRemove, &snapshot.FileEntry{Name: r.Name})
	}

	if len(toRemove) == 0 && len(rebuildPaths) == 0 {
		return nil, nil
	}

	names := make([]string, 0, len(toRemove))
	paths := make([]string, 0, len(toRemove))
	for _, e := range toRemove {
		names = append(names, e.Name)
		// Resolve against the kind subdir (domain/, history/, …);
		// FileEntry.Name is the bare basename but the file on disk
		// lives wherever the downloader wrote it. Same fix as
		// [[provider_unwind_state_regen_wire.go]] / [[flow/orchestrator.go:70]].
		paths = append(paths, snapshot.ResolveExistingPath(p.snapDir, e.Name))
	}

	// Stage the FS / inventory / downloader / republish ops for
	// post-commit execution. None of these are tx-bound, and once
	// an FS unlink or downloader notify lands it can't be reversed
	// by the mode-B tx rolling back. Staging here + executing in
	// FinalizeUnwind (after tx.Commit) means a failed/rolled-back
	// mode-B leaves the datadir unchanged and retriable. See
	// Provider.pendingTrim + FinalizeUnwind / AbortUnwind.
	sort.Strings(names)
	p.pendingTrimLock.Lock()
	p.pendingTrim = &pendingTrimState{names: names, paths: paths, toBlock: toBlock, stepBoundary: stepBoundary}
	if len(rebuildPaths) > 0 {
		p.pendingRebuild = &pendingRebuildState{paths: rebuildPaths}
	}
	p.pendingTrimLock.Unlock()
	return names, nil
}

// computeStepBoundaryForBlock returns the first step that must be
// trimmed entirely — i.e. files whose ToStep > stepBoundary cover only
// txnums past lastTxNum and must go; files whose ToStep == stepBoundary
// (the file containing lastTxNum) stay.
//
// The boundary = `(lastTxNum / stepSize) + 1`. For aligned cuts
// (lastTxNum is the last txnum of step stepContaining), this collapses
// to `(lastTxNum + 1) / stepSize`; for non-aligned cuts the file
// containing lastTxNum has excess coverage past lastTxNum that is
// handled at read time by the writable shadow's boundary-step
// diff-replay (see WipeWritableShadowPast).
//
// Returns 0 with no error when the Provider has no Aggregator
// (state-file trim is skipped; the caller checks Aggregator-nil
// separately).
func (p *Provider) computeStepBoundaryForBlock(ctx context.Context, tx kv.TemporalRwTx, toBlock uint64) (stepBoundary, lastTxNum uint64, err error) {
	if p.Aggregator == nil {
		return 0, 0, nil
	}
	lastTxNum, err = rawdbv3.TxNums.Max(ctx, tx, toBlock)
	if err != nil {
		return 0, 0, fmt.Errorf("read TxNums.Max(%d): %w", toBlock, err)
	}
	stepSize := p.Aggregator.StepSize()
	if stepSize == 0 {
		return 0, 0, fmt.Errorf("aggregator StepSize() == 0 — chain misconfigured")
	}
	return (lastTxNum / stepSize) + 1, lastTxNum, nil
}

// collectFilesPastBlock walks the inventory and returns every file
// whose content lies entirely past toBlock. Block files use
// FromBlock > toBlock (the straddle file FromBlock ≤ toBlock <
// ToBlock stays because it still holds blocks ≤ toBlock); state
// files use FromStep >= stepBoundary (the straddle file FromStep <
// stepBoundary ≤ ToStep stays and is regen-truncated in place by
// regenerateBoundaryStepFiles). State files are only collected when
// p.Aggregator != nil — without an aggregator the stepBoundary input
// is 0 and would over-trim everything.
func (p *Provider) collectFilesPastBlock(toBlock, stepBoundary, lastTxNum uint64) []*snapshot.FileEntry {
	var out []*snapshot.FileEntry
	var blockHits, stateHits, stateScanned int
	domainsScanned := 0

	for _, e := range p.Inventory.BlockFiles() {
		if e.FromBlock > toBlock {
			out = append(out, e)
			blockHits++
		}
	}

	if p.Aggregator != nil {
		for _, domain := range p.Inventory.Domains() {
			domainsScanned++
			for _, e := range p.Inventory.AllDomainFiles(domain) {
				stateScanned++
				if stateFileStartsPast(e, stepBoundary, lastTxNum) {
					out = append(out, e)
					stateHits++
				}
			}
		}
	}
	if p.logger != nil {
		p.logger.Info("[storage] collectFilesPastBlock",
			"toBlock", toBlock, "stepBoundary", stepBoundary,
			"block_hits", blockHits, "state_hits", stateHits,
			"state_scanned", stateScanned, "domains_scanned", domainsScanned,
			"aggregator_nil", p.Aggregator == nil)
	}

	return out
}

// stateFileStartsPast reports whether a state file holds nothing at or below
// the unwind target. v4 files are cut mid-step, so they are judged by their
// exact first txNum against lastTxNum rather than by step.
func stateFileStartsPast(e *snapshot.FileEntry, stepBoundary, lastTxNum uint64) bool {
	if e.IsTxNumNamed() {
		return e.FromTxNum > lastTxNum
	}
	return e.FromStep >= stepBoundary
}
