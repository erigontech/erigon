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

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// regenPair captures the on-disk paths a single domain's boundary-step
// regenerate-and-swap touches. FinalizeUnwind atomically promotes
// regenPath → finalPath; if oldBroadPath differs from finalPath, the
// old broad file gets removed (it's a wider step range whose content
// the regen has now replaced with a narrower truncated file).
//
// Three shapes:
//
//   - Aligned: stepBoundary == boundary.ToStep — the boundary file is
//     already at exactly the unwind-target step. No name change, the
//     regen replaces the file in place. finalPath == oldBroadPath.
//
//   - Truncated: stepBoundary < boundary.ToStep — the boundary file is
//     a wider (merged) range that straddles the unwind target. The
//     regen output covers only [FromStep, stepBoundary) of state, so
//     it MUST live under a filename naming that narrower range. The
//     wider pre-merge file at oldBroadPath co-existing with the
//     narrower regen output is the 2026-06-25 union-cover wedge.
//
//   - Split-stub: mode-D (target in a merged/multi-step wide file) emits
//     two files per domain — an aligned wide file (step-aligned name
//     covering [FromStep, targetStep)) and a stub v4 (mid-step raw-txnum
//     name confined to the target's step). Both replace the SAME old
//     broad file. The aligned pair carries oldBroadPath (does the .old
//     dance + retires the broad); the stub pair leaves oldBroadPath
//     empty so FinalizeUnwind skips the retire and only lands the new
//     file + Inventory entry. Without the split the single wide v4
//     spans multiple steps and overlaps with the retire that fires
//     when forward-exec crosses the next step boundary, causing
//     accessor/data-mmap mismatches (leg-M iter 4 SIGBUS 2026-08-15).
//     For mode-C (target in a per-step file) only the stub is emitted —
//     the OLD file already spans one step, there's no wider range to
//     preserve, and an aligned file would have a 0-width range.
type regenPair struct {
	regenPath    string // <snapDir>/domain/<truncatedName>.kv.regen
	finalPath    string // <snapDir>/domain/<truncatedName>.kv  (truncated name when ToStep narrowed)
	oldBroadPath string // <snapDir>/domain/<originalName>.kv   (removed in FinalizeUnwind when != finalPath; "" when a peer pair owns the retire)
	domain       kv.Domain

	// staged holds the accessors written beside regenPath. They are
	// published when the primary is renamed into place and discarded when
	// it is not, so neither half of the set can survive the other.
	staged state.StagedAccessors
}

// removalEntry captures a state-domain .kv file that the mode-B
// unwind staged for removal. The file's [FromStep, ToStep) range is
// entirely past the unwind boundary (FromStep >= stepBoundary), so
// its content reflects state at steps that haven't happened post-
// unwind — stale. FinalizeUnwind unlinks the .kv + its accessors
// (.bt/.kvi/.kvei) + the .torrent sidecar + drops the Inventory
// entry. The post-unwind forward-exec re-creates this step range
// from MDBX live state; a future retire produces a fresh canonical
// file under the same name.
type removalEntry struct {
	path   string // absolute path of the .kv file on disk
	name   string // basename + kind-subdir prefix (matches Inventory FileEntry.Name)
	domain kv.Domain
}

// historyRegenPair is the paired .v + .ef counterpart to regenPair.
// Mode-C's v4 boundary emit produces a paired history/index pair filtered
// so its entries stop at lastTxN (matching the v4 .kv's advertised horizon)
// — closing the straddler gap that fed stale post-target history into
// subsequent computes (the mode-C-after-mode-C wrong-root reproduced
// 2026-08-21, evidence at /erigon/tmp/mode-c-repro/cycle-002/).
//
// Both .regen files are written during Provider.Unwind; FinalizeUnwind
// promotes them atomically alongside the paired .kv (rename→final, build
// paired .vi/.efi accessors, remove the straddler + its accessors).
// AbortUnwind unlinks the .regen files on rollback.
//
// The Old* fields are empty when no straddler existed on disk (fresh sync
// hasn't retired that step yet); FinalizeUnwind skips the removal in that
// case and just lands the new v4 pair.
type historyRegenPair struct {
	domain kv.Domain

	// .ef triple
	efRegenPath string // <snapDir>/idx/v4.0-{d}.{fromTxN}-{lastTxN+1}.ef.regen
	efFinalPath string // <snapDir>/idx/v4.0-{d}.{fromTxN}-{lastTxN+1}.ef
	efOldName   string // Inventory Name of straddler .ef ("" if none)
	efOldPath   string // resolved on-disk path of straddler .ef ("" if none)

	// .v triple
	vRegenPath string // <snapDir>/history/v4.0-{d}.{fromTxN}-{lastTxN+1}.v.regen
	vFinalPath string // <snapDir>/history/v4.0-{d}.{fromTxN}-{lastTxN+1}.v
	vOldName   string // Inventory Name of straddler .v ("" if none)
	vOldPath   string // resolved on-disk path of straddler .v ("" if none)
}

// pendingRegenState is the deferred set of boundary-step regeneration
// + entirely-past-boundary removal ops mode-B staged for post-commit
// execution. FinalizeUnwind atomically swaps each .regen → .kv,
// rebuilds accessors, and unlinks the removals; AbortUnwind unlinks
// each .regen on rollback and leaves the removals untouched (their
// files were never mutated during Provider.Unwind).
type pendingRegenState struct {
	pairs        []regenPair
	historyPairs []historyRegenPair
	removals     []removalEntry
	refills      []rangeRefill
	// refetches are the names a rebuild cannot reach, so the cut has to
	// release them for a peer copy instead of leaving them to the producer.
	refetches []string
	disables  []string
}

// regenerateBoundaryStepFiles walks every state domain
// (snapshot.AllDomains) and, for each domain's boundary-step file —
// the file whose step coverage straddles the unwind target —
// regenerates it via RegenerateBoundaryStepFile so its entries
// reflect chain state at lastTxNum rather than the file's previous
// max txNum. The new .kv files are written to <originalPath>.regen
// and staged via Provider.pendingRegen for FinalizeUnwind to swap +
// rebuild accessors atomically post-commit. AbortUnwind unlinks them
// if mode-B's tx rolls back.
//
// For the commitment domain, the KeyCommitmentState entry is replaced
// with an anchor blob encoding (blockNum=toBlock, txNum=lastTxNum,
// trieState=encodedTrieState). encodedTrieState comes from
// ensureCommitmentAtBlockCompute's recompute result — the same trie
// state ensureCommitmentAtBlockApply writes to the writable shadow.
//
// AsOfLookup is wired to tx.GetAsOf at ts=lastTxNum+1, so a key whose
// last write predates lastTxNum but has no history entry at/after
// lastTxNum falls through to GetLatest and is kept (not dropped).
//
// Returns a *pendingRegenState (or nil if no boundary-step files
// existed for any domain — defensive; in practice every domain has
// one once the chain has progressed past the first step). The caller
// stages it via Provider.pendingRegen for FinalizeUnwind /
// AbortUnwind.
func (p *Provider) regenerateBoundaryStepFiles(
	ctx context.Context,
	tx kv.TemporalRwTx,
	toBlock, lastTxNum uint64,
	recompute *commitmentRecomputeResult,
) (result *pendingRegenState, returnErr error) {
	if p.Aggregator == nil {
		return nil, nil // tests / tools without an Aggregator skip cleanly
	}
	if p.Inventory == nil {
		return nil, nil
	}
	if recompute == nil {
		return nil, fmt.Errorf("regenerateBoundaryStepFiles: nil recompute")
	}
	stepSize := p.Aggregator.StepSize()
	if stepSize == 0 {
		return nil, fmt.Errorf("aggregator StepSize() == 0")
	}

	// Encode the commitment anchor once — every regen of the
	// commitment domain plants the same blob.
	_, commitmentAnchor, err := commitmentdb.CommitmentStateRecord(recompute.encodedTrieState, lastTxNum, toBlock)
	if err != nil {
		return nil, fmt.Errorf("encode commitment anchor: %w", err)
	}

	// tx.GetAsOf (not tx.HistorySeek) so the lookup falls through to
	// GetLatest when history has no change at or after ts. For a key
	// last written before the unwind target and never modified since,
	// HistorySeek returns NOT FOUND (no entry at ts) — the regen would
	// drop the key from the rebuilt boundary file and downstream reads
	// at lastTxNum would return zero, surfacing as wrong-state gas-
	// mismatch in catchup. GetAsOf treats history NOT FOUND as "no
	// change since some past write" and reads the surviving current
	// value via GetLatest. ts is lastTxNum+1 so a change at exactly
	// lastTxNum is included in the answer (matching the wipe path's
	// GetAsOf(_, _, lastTxNum+1) convention).
	lookup := func(domain kv.Domain, key []byte, ts uint64) ([]byte, bool, error) {
		return tx.GetAsOf(domain, key, ts+1)
	}

	pairs := make([]regenPair, 0, len(snapshot.AllDomains))
	historyPairs := make([]historyRegenPair, 0)
	removals := make([]removalEntry, 0)
	refills := make([]rangeRefill, 0)
	refetches := make([]string, 0)
	var disables []string
	// On error return, unlink every .regen already written so we don't
	// leak partial artifacts between Provider.Unwind failures.
	// AbortUnwind only cleans pendingRegen.pairs, which is never set
	// when this function returns an error.
	defer func() {
		if returnErr == nil {
			return
		}
		for _, pr := range pairs {
			_ = dir.RemoveFile(pr.regenPath)
		}
		for i := range historyPairs {
			_ = dir.RemoveFile(historyPairs[i].efRegenPath)
			_ = dir.RemoveFile(historyPairs[i].vRegenPath)
		}
	}()
	for _, sd := range snapshot.AllDomains {
		kvDomain, ok := snapshotDomainToKVDomain(sd)
		if !ok {
			return nil, fmt.Errorf("unknown storage domain %q: no kv.Domain mapping", sd)
		}

		// mode-D residual diagnostic (2026-08-20): log entry into each
		// domain's regen loop so timeouts show progress. Regen is
		// sequential per domain; a hang in domain N stalls all N+1.
		p.logger.Info("[dbg-regen] domain entry",
			"domain", string(sd), "toBlock", toBlock, "lastTxNum", lastTxNum)

		// planStateFileActions handles ALL local .kv files per domain
		// uniformly — regen straddlers, remove entirely-past.
		domainFiles, ranges := localKVRanges(p.Inventory.AllDomainFiles(sd))
		if len(ranges) == 0 {
			// Domain has no .kv files yet (early chain). Skip.
			continue
		}
		p.logger.Info("[dbg-regen] domain files scanned",
			"domain", string(sd), "fileCount", len(domainFiles), "rangeCount", len(ranges))

		compression := p.Aggregator.DomainCompression(kvDomain)
		var anchor []byte
		if kvDomain == kv.CommitmentDomain {
			anchor = commitmentAnchor
		}

		// A regen's per-key AsOf reads the domain's own history at the
		// unwind target. Ask what the history covers, not where its first
		// record sits: a prune floor lands on a step boundary and the txNum
		// of that record belongs to the step below, so no domain records a
		// change on the floor itself.
		reportUnwindConditions(ctx)
		conditions := unwindConditions(tx.Debug(), lastTxNum, p)
		if !conditions.OwnHistory(string(sd)) {
			p.logger.Warn("mode-B unwind: domain history does not cover target",
				"domain", sd, "coverageStart", tx.Debug().HistoryCoverageStart(kvDomain), "target", lastTxNum+1)
		}

		// Walk every file; map each to an action via classifyStateFileForUnwind.
		for _, fileEntry := range domainFiles {
			plan := planStateFileUnwind(fileEntry, stepSize, lastTxNum, recompute.alignedTxNum, recompute.alignedBranches != nil)
			action := plan.action
			decision, err := resolveUnwindAction(action, string(sd), conditions)
			if err != nil {
				return nil, fmt.Errorf("classify %s file %s: %w", sd, fileEntry.Name, err)
			}
			action = decision.action
			if decision.disable != "" {
				disables = append(disables, decision.disable)
			}
			if len(decision.refill) > 0 {
				if recoveryOfCutFile(plan, fileEntry.FromStep) == ReacquireRefetch {
					refetches = append(refetches, fileEntry.Name)
				} else {
					refills = append(refills, rangeRefill{
						typ:       string(sd),
						name:      fileEntry.Name,
						fromTxNum: plan.fromTxNum,
						toTxNum:   lastTxNum + 1,
					})
				}
			}
			switch action {
			case actionKeep:
				// content valid post-unwind; nothing to do.
				continue
			case actionRemove:
				// File entirely past boundary. Stage for removal at
				// FinalizeUnwind time; the file itself isn't touched
				// during Provider.Unwind so AbortUnwind doesn't need
				// to undo anything for it.
				removals = append(removals, removalEntry{
					path:   snapshot.ResolveExistingPath(p.snapDir, fileEntry.Name),
					name:   fileEntry.Name,
					domain: kvDomain,
				})
				continue
			case actionRegenInPlace, actionRegenTruncate:
				// Regen straddler. Continue below.
			default:
				return nil, fmt.Errorf("unhandled stateFileAction %d for %s", action, fileEntry.Name)
			}

			// Resolve oldPath against the live disk via Inventory's
			// Name (which carries the kind-subdir prefix). Plain
			// filepath.Join(snapDir, name) only finds files in the
			// legacy flat-layout case.
			oldPath := snapshot.ResolveExistingPath(p.snapDir, fileEntry.Name)

			// Split-emit gate: mode-D (target in a merged/multi-step wide
			// file) needs TWO files — aligned wide covering [fromStep,
			// targetStep) + stub v4 for the head step. Detect mode-D
			// as: mid-step target (alignedBranches non-nil) AND the OLD
			// file's fromStep < targetStep (spans more than the target
			// step alone). For mode-C (per-step straddler, fromStep ==
			// targetStep) only the stub is needed; the plain v4 truncate
			// path below handles that.
			splitEmit := action == actionRegenTruncate && plan.splitEmit

			// Mode-C boundary regen dispatch:
			//   - Commitment truncate → WriteCommitmentBoundaryFileV4 (uses the
			//     compute's captured branches; iterating the OLD file would
			//     replay its stale post-lastTxN branch set — the 2026-06-03
			//     subversion).
			//   - Non-commitment truncate → WriteStateBoundaryFileV4 (walks
			//     HistoryKeyTxNumRange over the file's advertised window; the
			//     prior iterate-OLD-file emit missed keys first-written in the
			//     window that weren't in the OLD file, causing forward-exec of
			//     the very-next block to SLOAD-empty and mis-price SSTOREs by
			//     hundreds of KB of gas — leg P v7 iter 4 mode_b symptom).
			//     ensureHistoryForUnwindWalk guarantees the domain's .v file
			//     covers the window on disk under --prune.mode=minimal.
			//   - In-place regen (actionRegenInPlace) → RegenerateBoundaryStepFile
			//     (aligned target: OLD file is complete for the step, so
			//     iterating it is correct).
			switch {
			case splitEmit:
				alignedPairEntry, stubPairEntry, err := p.emitSplitStraddler(
					ctx, tx, kvDomain, fileEntry, stepSize,
					lastTxNum, recompute, anchor, compression, oldPath, lookup,
				)
				if err != nil {
					return nil, err
				}
				pairs = append(pairs, alignedPairEntry, stubPairEntry)
				// History takes no aligned/stub split: its entries are a
				// record rather than a latest value, so one copy stopping at
				// lastTxN already matches the stub's frontier.
				if hp, err := p.emitPairedHistoryV4(ctx, sd, kvDomain, fileEntry, plan.fromTxNum, lastTxNum); err != nil {
					return nil, fmt.Errorf("emit paired v4 history for %s: %w", sd, err)
				} else if hp != nil {
					historyPairs = append(historyPairs, *hp)
				}
				continue
			case kvDomain == kv.CommitmentDomain && action == actionRegenTruncate:
				finalPath := boundaryRegenFinalPath(p.Aggregator, kvDomain, plan.fromTxNum, action, lastTxNum, oldPath)
				regenPath := finalPath + ".regen"
				if recompute.regenBranches == nil {
					return nil, fmt.Errorf("regenerateBoundaryStepFiles: commitment truncate needs recompute.regenBranches (Apply must run first)")
				}
				staged, err := WriteCommitmentBoundaryFileV4(
					ctx, recompute.regenBranches, anchor, regenPath,
					p.snapTmpDir, compression, p.Aggregator, p.logger,
				)
				if err != nil {
					return nil, fmt.Errorf("emit v4 commitment file %s: %w", regenPath, err)
				}
				pairs = append(pairs, regenPair{
					regenPath:    regenPath,
					finalPath:    finalPath,
					oldBroadPath: oldPath,
					domain:       kvDomain,
					staged:       staged,
				})
			case action == actionRegenTruncate:
				finalPath := boundaryRegenFinalPath(p.Aggregator, kvDomain, plan.fromTxNum, action, lastTxNum, oldPath)
				regenPath := finalPath + ".regen"
				fromTxN := plan.fromTxNum
				walker := historyKeyWalker(tx, kvDomain, fromTxN, lastTxNum)
				staged, err := WriteStateBoundaryFileV4(
					ctx, kvDomain, walker, lookup, lastTxNum,
					regenPath, p.snapTmpDir, compression, p.Aggregator, p.logger,
				)
				if err != nil {
					return nil, fmt.Errorf("emit v4 %s file %s: %w", sd, regenPath, err)
				}
				pairs = append(pairs, regenPair{
					regenPath:    regenPath,
					finalPath:    finalPath,
					oldBroadPath: oldPath,
					domain:       kvDomain,
					staged:       staged,
				})

				// Paired v4 .v/.ef: filter the straddler history/index
				// files so their entries stop at lastTxN too. Without
				// this the straddler tail (lastTxN, stepEnd) fed stale
				// history into subsequent computes — the mode-C-after-
				// mode-C wrong-root reproduced 2026-08-21.
				if hp, err := p.emitPairedHistoryV4(ctx, sd, kvDomain, fileEntry, fromTxN, lastTxNum); err != nil {
					return nil, fmt.Errorf("emit paired v4 history for %s: %w", sd, err)
				} else if hp != nil {
					historyPairs = append(historyPairs, *hp)
				}
			default:
				finalPath := boundaryRegenFinalPath(p.Aggregator, kvDomain, plan.fromTxNum, action, lastTxNum, oldPath)
				regenPath := finalPath + ".regen"
				if err := RegenerateBoundaryStepFile(
					ctx, kvDomain, oldPath, regenPath, lookup, lastTxNum,
					compression, anchor, p.snapTmpDir, p.logger,
				); err != nil {
					return nil, fmt.Errorf("regen %s boundary-step file %s: %w", sd, fileEntry.Name, err)
				}
				pairs = append(pairs, regenPair{
					regenPath:    regenPath,
					finalPath:    finalPath,
					oldBroadPath: oldPath,
					domain:       kvDomain,
				})
			}
		}
	}

	if len(pairs) == 0 && len(historyPairs) == 0 && len(removals) == 0 {
		return nil, nil
	}
	return &pendingRegenState{
		pairs: pairs, historyPairs: historyPairs, removals: removals,
		refills: refills, refetches: refetches, disables: namespacesToDisable(disables),
	}, nil
}

// emitPairedHistoryV4 looks up the straddler .v + .ef files paired with
// kvEntry (same step range, same domain) and, when both exist,
// filter-copies them into v4 .regen files whose entries stop at lastTxN.
// Returns (nil, nil) when the domain has no history (commitment) or when
// no straddler exists on disk yet (fresh sync hasn't retired that step).
//
// Straddler-not-present is a legitimate skip: the v4 .kv still emits
// correctly, and there is no orphaned .v/.ef with entries past lastTxN
// to fix. When a straddler DOES exist, the paired v4 emit is required to
// prevent the mode-C-after-mode-C wrong-root (see doc header on
// historyRegenPair).
func (p *Provider) emitPairedHistoryV4(
	ctx context.Context,
	sd snapshot.Domain,
	kvDomain kv.Domain,
	kvEntry *snapshot.FileEntry,
	fromTxN, lastTxNum uint64,
) (*historyRegenPair, error) {
	efEntry, vEntry := p.pairedHistoryStraddler(sd, kvEntry)
	if efEntry == nil || vEntry == nil {
		return nil, nil
	}

	efFinalPath := p.Aggregator.EFFilePathV4(kvDomain, fromTxN, lastTxNum+1)
	vFinalPath := p.Aggregator.HistoryFilePathV4(kvDomain, fromTxN, lastTxNum+1)
	efRegenPath := efFinalPath + ".regen"
	vRegenPath := vFinalPath + ".regen"

	efOldPath := snapshot.ResolveExistingPath(p.snapDir, efEntry.Name)
	vOldPath := snapshot.ResolveExistingPath(p.snapDir, vEntry.Name)

	efComp, vComp := p.Aggregator.HistoryCompressions(kvDomain)
	if err := TruncateStraddlerHistoryFile(ctx,
		efOldPath, vOldPath,
		efRegenPath, vRegenPath,
		fromTxN, lastTxNum,
		efComp, vComp,
		p.snapTmpDir, p.logger,
	); err != nil {
		return nil, fmt.Errorf("truncate straddler .v/.ef for %s: %w", sd, err)
	}

	return &historyRegenPair{
		domain:      kvDomain,
		efRegenPath: efRegenPath,
		efFinalPath: efFinalPath,
		efOldName:   efEntry.Name,
		efOldPath:   efOldPath,
		vRegenPath:  vRegenPath,
		vFinalPath:  vFinalPath,
		vOldName:    vEntry.Name,
		vOldPath:    vOldPath,
	}, nil
}

// pairedHistoryStraddler returns the straddler .v (KindHistory) and .ef
// (KindIdx) FileEntries for the given domain whose step range matches
// kvEntry's exactly. Returns (nil, nil) if either is absent — the caller
// treats that as "no history straddler to reconstitute" and skips the
// paired emit.
func (p *Provider) pairedHistoryStraddler(sd snapshot.Domain, kvEntry *snapshot.FileEntry) (efEntry, vEntry *snapshot.FileEntry) {
	if p.Inventory == nil {
		return nil, nil
	}
	for _, e := range p.Inventory.AllDomainFiles(sd) {
		if e.FromStep != kvEntry.FromStep || e.ToStep != kvEntry.ToStep ||
			e.FromTxNum != kvEntry.FromTxNum || e.ToTxNum != kvEntry.ToTxNum {
			continue
		}
		switch e.Kind {
		case snapshot.KindHistory:
			vEntry = e
		case snapshot.KindIdx:
			efEntry = e
		}
	}
	return efEntry, vEntry
}

// emitSplitStraddler emits BOTH files for a mid-step unwind
// straddler — an aligned wide file at the target step boundary and a
// stub v4 confined to the target's step. Returns the two regenPair
// entries the caller stages into pendingRegenState.
//
// Aligned pair carries oldBroadPath so FinalizeUnwind runs the .old
// dance + retires the broad; stub pair leaves oldBroadPath empty and
// only lands the new file + Inventory entry.
//
// Contract: recompute.alignedBranches is non-nil (caller gates on it
// as the split trigger). The aligned compute already produced the
// aligned commitment state; state domains re-walk the aligned window
// here.
func (p *Provider) emitSplitStraddler(
	ctx context.Context,
	tx kv.TemporalTx,
	kvDomain kv.Domain,
	fileEntry *snapshot.FileEntry,
	stepSize uint64,
	lastTxNum uint64,
	recompute *commitmentRecomputeResult,
	targetAnchor []byte,
	compression seg.FileCompression,
	oldPath string,
	lookup AsOfLookup,
) (regenPair, regenPair, error) {
	if recompute.alignedBranches == nil {
		return regenPair{}, regenPair{}, fmt.Errorf("emitSplitStraddler: alignedBranches required for split emit")
	}
	fromStep := kv.Step(fileEntry.FromStep)
	fromTxN := uint64(fromStep) * stepSize
	alignedTxN := recompute.alignedTxNum
	// splitTxN is the first txN of the step containing lastTxN — the
	// boundary the aligned file ends at (exclusive) and the stub file
	// starts at (inclusive). Derived from alignedTxN so it stays in sync
	// with the compute (alignedTxN = splitTxN - 1 by construction).
	splitTxN := alignedTxN + 1
	targetStep := kv.Step(splitTxN / stepSize)

	// Aligned pair — step-aligned wide file naming, endStep = targetStep.
	alignedFinal := p.Aggregator.DomainKVFilePath(kvDomain, fromStep, targetStep)
	alignedRegen := alignedFinal + ".regen"

	// Stub pair — v4.0 raw-txnum naming confined to the target's step.
	stubFinal := p.Aggregator.DomainKVFilePathV4(kvDomain, splitTxN, lastTxNum+1)
	stubRegen := stubFinal + ".regen"

	var (
		alignedStaged, stubStaged state.StagedAccessors
		err                       error
	)

	if kvDomain == kv.CommitmentDomain {
		// CommitmentStateRecord, not the legacy envelope directly: only HPH
		// wraps, so wrapping unconditionally stores a double-wrapped blob
		// under the v3 key and the next unwind's baseline restore rejects it.
		_, alignedAnchor, encErr := commitmentdb.CommitmentStateRecord(recompute.alignedEncodedState, alignedTxN, 0)
		if encErr != nil {
			return regenPair{}, regenPair{}, fmt.Errorf("encode aligned commitment anchor: %w", encErr)
		}
		alignedStaged, err = WriteCommitmentBoundaryFileV4(
			ctx, recompute.alignedBranches, alignedAnchor, alignedRegen,
			p.snapTmpDir, compression, p.Aggregator, p.logger,
		)
		if err != nil {
			return regenPair{}, regenPair{}, fmt.Errorf("emit aligned commitment file %s: %w", alignedRegen, err)
		}
		if recompute.regenBranches == nil {
			return regenPair{}, regenPair{}, fmt.Errorf("emitSplitStraddler: stub commitment emit needs recompute.regenBranches (Apply must run first)")
		}
		// Both computes measured against the same baseline — files ending at or
		// below maxStep — so the stub has to restate what its aligned peer holds
		// and it does not, or the peer's older value wins the read.
		maxStep := kv.Step((lastTxNum + 1) / stepSize)
		stubStaged, err = WriteCommitmentStubFileV4(
			ctx, recompute.regenBranches,
			&CommitmentShadow{
				KVPath:      alignedRegen,
				Compression: compression,
				Baseline: func(key []byte) ([]byte, error) {
					enc, _, _, bErr := tx.Debug().GetLatestFromFilesUpToStep(kv.CommitmentDomain, key, maxStep)
					return enc, bErr
				},
			},
			targetAnchor, stubRegen,
			p.snapTmpDir, compression, p.Aggregator, p.logger,
		)
		if err != nil {
			return regenPair{}, regenPair{}, fmt.Errorf("emit stub commitment file %s: %w", stubRegen, err)
		}
	} else {
		// Aligned walker covers (fromTxN, alignedTxN]; lookup at alignedTxN.
		alignedWalker := historyKeyWalker(tx, kvDomain, fromTxN, alignedTxN)
		alignedStaged, err = WriteStateBoundaryFileV4(
			ctx, kvDomain, alignedWalker, lookup, alignedTxN,
			alignedRegen, p.snapTmpDir, compression, p.Aggregator, p.logger,
		)
		if err != nil {
			return regenPair{}, regenPair{}, fmt.Errorf("emit aligned %s file %s: %w", kvDomain, alignedRegen, err)
		}
		// Stub walker covers (alignedTxN, lastTxNum]; lookup at lastTxNum.
		stubWalker := historyKeyWalker(tx, kvDomain, alignedTxN, lastTxNum)
		stubStaged, err = WriteStateBoundaryFileV4(
			ctx, kvDomain, stubWalker, lookup, lastTxNum,
			stubRegen, p.snapTmpDir, compression, p.Aggregator, p.logger,
		)
		if err != nil {
			return regenPair{}, regenPair{}, fmt.Errorf("emit stub %s file %s: %w", kvDomain, stubRegen, err)
		}
	}

	alignedPairEntry := regenPair{
		regenPath:    alignedRegen,
		finalPath:    alignedFinal,
		oldBroadPath: oldPath, // aligned owns retire of the old broad
		domain:       kvDomain,
		staged:       alignedStaged,
	}
	stubPairEntry := regenPair{
		regenPath:    stubRegen,
		finalPath:    stubFinal,
		oldBroadPath: "", // stub is additive; aligned peer already retires the broad
		domain:       kvDomain,
		staged:       stubStaged,
	}
	return alignedPairEntry, stubPairEntry, nil
}

// boundaryRegenFinalPath picks the destination path a mode-B/C regen
// writes to for a single straddler or aligned boundary file.
//
//   - actionRegenTruncate: file straddles a mid-step unwind target.
//     Emit under a v4.0 raw-txnum-named path with endTxN = lastTxN+1
//     so the file's advertised horizon matches its as-of-lastTxN
//     content (the mode-C/D completeness invariant restored 2026-08-03).
//   - actionRegenInPlace (or anything else that reaches this helper):
//     file's endStep already equals the unwind target's step boundary.
//     Rewrite in place under its own step-aligned name.
//
// Pure logic — no I/O, no side effects — so its two branches can be
// pinned with a stub-aggregator unit test without any real disk or tx.
func boundaryRegenFinalPath(agg StateAggregator, kvDomain kv.Domain, fromTxN uint64, action stateFileAction, lastTxNum uint64, oldPath string) string {
	if action != actionRegenTruncate {
		return oldPath
	}
	return agg.DomainKVFilePathV4(kvDomain, fromTxN, lastTxNum+1)
}

// snapshotDomainToKVDomain maps storage's string-typed Domain enum to
// the kv package's integer-typed Domain enum. A domain this mapping
// does not name aborts the unwind, so it must cover snapshot.AllDomains
// in full.
func snapshotDomainToKVDomain(d snapshot.Domain) (kv.Domain, bool) {
	switch d {
	case snapshot.DomainAccounts:
		return kv.AccountsDomain, true
	case snapshot.DomainStorage:
		return kv.StorageDomain, true
	case snapshot.DomainCode:
		return kv.CodeDomain, true
	case snapshot.DomainCommitment:
		return kv.CommitmentDomain, true
	case snapshot.DomainReceipt:
		return kv.ReceiptDomain, true
	case snapshot.DomainRCache:
		return kv.RCacheDomain, true
	}
	return 0, false
}

// Compile-time assertion that seg is imported — referenced indirectly
// via RegenerateBoundaryStepFile's seg.FileCompression parameter.
var _ = seg.CompressNone
