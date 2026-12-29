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
	"os"
	"path/filepath"
	"strings"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/snapshotsync/fileset"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// FinalizeUnwind executes the FS / inventory / downloader / republish
// ops that Provider.Unwind staged for post-commit execution. Called
// by setHeadModeB after tx.Commit succeeds.
//
// Ops are intentionally best-effort: at this point the chain head has
// already moved (the tx is committed). A stale torrent or undeleted
// .seg leftover is recoverable on operator restart; treating them as
// fatal here would just risk leaving the chain in an inconsistent
// committed-but-not-finalized state.
//
// Drains Provider.pendingTrim. Safe to call when nothing is staged.
//
// Also drains Provider.pendingRebuild — those new files are already
// on disk (written during Unwind), so post-commit they're the
// canonical state; nothing to do beyond clearing the list.
//
// After the deletes land, refresh the in-memory snapshot view via
// AllSnapshots.OpenFolder so the rebuilt straddle file is picked up
// + the deleted old files drop out of the visible set. Without this
// refresh the view stays stale until the next process restart, and
// reads of the rebuilt range can hit the old file's mmap (which
// Linux keeps live across unlink) and return stale data.
func (p *Provider) FinalizeUnwind() error {
	p.pendingTrimLock.Lock()
	staged := p.pendingTrim
	rebuilt := p.pendingRebuild
	regen := p.pendingRegen
	p.pendingTrim = nil
	p.pendingRebuild = nil
	p.pendingRegen = nil
	p.pendingTrimLock.Unlock()

	// Every name this run takes out of the inventory carries a claim that a
	// local producer will put it back, settled once the cut is committed.
	var claimed []string

	hadRegen := regen != nil && len(regen.pairs) > 0
	hadHistoryPairs := regen != nil && len(regen.historyPairs) > 0
	hadRemovals := regen != nil && len(regen.removals) > 0
	hadDisables := regen != nil && len(regen.disables) > 0
	if (staged == nil || len(staged.names) == 0) && rebuilt == nil && !hadRegen && !hadHistoryPairs && !hadRemovals && !hadDisables {
		// A cut above the frozen tip takes no file, so there is nothing to do
		// and nothing left outstanding. Leaving the record standing would bound
		// every later start by a target already reached.
		return p.clearUnwindRecord(context.Background())
	}

	// Before any file goes: the refusal is recorded, the offer withdrawn and the
	// writing stopped. A consumer must never be left holding a name whose
	// supplier has already dropped it, and a restart must not find the
	// namespace back on over a range nothing filled.
	if hadDisables {
		if err := p.persistNamespacesOff(context.Background(), regen.disables); err != nil {
			return err
		}
		p.withdrawNamespaces(regen.disables)
		p.stopProducing(regen.disables)
	}

	// Before a name leaves the inventory: a removal retracts the producer's
	// claim, and nothing may read that retraction as an invitation to fetch
	// the range from a peer. The cut is what knows its target on both axes.
	if staged != nil && p.Orchestrator != nil {
		p.Orchestrator.DisownAbove(staged.toBlock, staged.stepBoundary)
	}

	if staged != nil && len(staged.names) > 0 {
		if p.Inventory != nil {
			for _, name := range staged.names {
				p.Inventory.RemoveFile(name)
				claimed = append(claimed, name)
			}
		}

		// Everything the trim takes is named before any of it is unlinked, so
		// the offer can come down for the whole lot first.
		names := append([]string{}, staged.names...)
		paths := append([]string{}, staged.paths...)
		for _, path := range staged.paths {
			if !strings.HasSuffix(path, ".kv") {
				continue
			}
			for _, sibling := range p.accessorSiblings(path) {
				names = append(names, filepath.Base(sibling))
				paths = append(paths, sibling)
			}
		}

		sweptNames := p.sweepBlockOrphansPastBlock(staged.toBlock)
		claimed = append(claimed, sweptNames...)
		names = append(names, sweptNames...)

		p.reclaim(names, paths)

		if p.republishChainToml != nil {
			if err := p.republishChainToml(); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: republishChainToml failed (continuing)", "err", err)
			}
		}
	}

	// Boundary-step state-domain regen swap. Each pair was prepared
	// during Provider.Unwind as <finalPath>.regen — atomically rename
	// it over the original via a .old dance so the running process's
	// mmap of the old inode gets released by AllSnapshots.OpenFolder
	// (which keys close-decisions on FILE NAME, not inode). Without
	// the .old dance the new file inode replaces the old one under
	// the same filename, OpenFolder doesn't close the old mmap, and
	// reads keep serving pre-regen content until restart.
	//
	// Sequence per pair:
	//   1. rename finalPath → finalPath.old   (old inode now anonymous-named)
	//   2. AllSnapshots.OpenFolder()           (closes old mmap — file at finalPath is gone)
	//   3. rename regenPath → finalPath        (new inode at the live name)
	// Then a single Aggregator.BuildMissedAccessors rebuilds .kvi/.bt/
	// .kvei against the new content (old accessors were left in place
	// pointing at the OLD inode's offsets, which is wrong; rebuild
	// invalidates them).  Then a second OpenFolder picks up the new
	// content's mmap. Finally .old is unlinked, freeing the old inode.
	if hadRegen {
		// The old broad .kv we're retiring is at pair.oldBroadPath
		// (equals pair.finalPath in the aligned case where the
		// boundary file's ToStep matched the unwind-target step;
		// differs when the regen output got a truncated filename to
		// reflect its actual coverage — see regen_wire.go's
		// regenPair doc for the two shapes).
		// Stop serving before touching the bytes. A registered torrent reads
		// pieces straight out of the file, so a peer request arriving during
		// the swap below reads the old piece layout against the new, shorter
		// content — which the torrent library turns into a panic rather than
		// an error, taking the process down. Nothing here controls when a
		// peer asks, so the window has to be closed rather than narrowed.
		// The post-swap Delete still runs: it also cancels in-flight torrents
		// and clears .part files for the retired broad.
		if p.downloaderClient != nil {
			seen := map[string]struct{}{}
			var preSwap []string
			for _, pair := range regen.pairs {
				for _, path := range []string{pair.oldBroadPath, pair.finalPath} {
					if path == "" {
						continue
					}
					base := filepath.Base(path)
					if _, dup := seen[base]; dup {
						continue
					}
					seen[base] = struct{}{}
					preSwap = append(preSwap, base)
				}
			}
			if len(preSwap) > 0 {
				if err := p.downloaderClient.Delete(context.Background(), preSwap); err != nil && p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: downloaderClient.Delete before regen swap failed — the file stays servable while it changes", "err", err, "files", len(preSwap))
				}
			}
		}

		var accessorOlds []string
		for _, pair := range regen.pairs {
			if pair.oldBroadPath == "" {
				// Split-emit stub pair: peer aligned pair owns the
				// broad retire. Nothing to .old here.
				continue
			}
			oldSidecar := pair.oldBroadPath + ".old"
			if err := os.Rename(pair.oldBroadPath, oldSidecar); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: rename old broad .kv → .old failed (continuing — regen will be retried on next mode-B)", "err", err, "path", pair.oldBroadPath)
			}
			accessorOlds = append(accessorOlds, p.renameAccessorsToOld(pair.oldBroadPath)...)
		}
		if p.AllSnapshots != nil {
			if err := p.AllSnapshots.OpenFolder(); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: pre-regen OpenFolder failed (continuing — restart will refresh)", "err", err)
			}
		}
		var regenBaseNames []string
		var removedBroadBaseNames []string
		for _, pair := range regen.pairs {
			if err := os.Rename(pair.regenPath, pair.finalPath); err != nil {
				if pair.staged != nil {
					pair.staged.Discard()
				}
				if p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: rename .regen → .kv failed (continuing — restart will recover from .old)", "err", err, "regen", pair.regenPath, "final", pair.finalPath)
				}
				continue
			}
			if pair.staged != nil {
				if err := pair.staged.Publish(); err != nil && p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: publishing the accessors staged with the regen failed", "err", err, "final", pair.finalPath)
				}
			}
			// Regen rewrote the file; the seed's .torrent sidecar now claims
			// a stale hash and the downloader would discard the .kv and re-fetch it.
			_ = dir.RemoveFile(pair.finalPath + ".torrent")
			regenBaseNames = append(regenBaseNames, filepath.Base(pair.finalPath))
			// Inventory write-through for the new truncated file. The
			// block-side rebuildBlockStraddles does the analogous
			// AddFile (provider_unwind_snapshot_rebuild.go:209); without
			// the symmetric call here the truncated .kv would exist on
			// disk + show up in Aggregator.dirtyFiles via OpenFolder,
			// but the storage component's Inventory would have no entry
			// for it — chain.toml emission reads Inventory and would
			// silently fail to advertise the new file. Audited
			// 2026-06-30 alongside the truncated-rename landing.
			if p.Inventory != nil {
				entry := &snapshot.FileEntry{
					Name:         snapshot.RelPathForName(filepath.Base(pair.finalPath)),
					Local:        true,
					Advertisable: true,
				}
				snapshot.PopulateFromName(entry)
				if err := p.Inventory.AddFile(entry); err != nil && p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: Inventory.AddFile for regen output failed (chain.toml will not advertise this file until next disk-scan reconcile)",
						"name", entry.Name, "err", err)
				}
			}
			// Truncated case: the old broad file's .torrent sidecar
			// would still advertise the now-retired file. Remove it
			// alongside the broad .kv itself (the .kv was renamed to
			// .old above and will be unlinked at the end of this
			// block; the .torrent has no .old indirection so we drop
			// it directly here). Split-stub pairs have no broad to
			// retire (peer aligned pair owns it).
			if pair.oldBroadPath != "" && pair.oldBroadPath != pair.finalPath {
				_ = dir.RemoveFile(pair.oldBroadPath + ".torrent")
				removedBroadBaseNames = append(removedBroadBaseNames, filepath.Base(pair.oldBroadPath))
			}
		}
		// Tell the downloader about both the new (regen'd) basenames
		// and the removed broad basenames in one call — the latter so
		// any in-flight torrent for the retired broad gets cancelled
		// and the .part file (if any) cleaned up.
		downloaderDeletes := regenBaseNames
		if len(removedBroadBaseNames) > 0 {
			downloaderDeletes = append(append([]string{}, regenBaseNames...), removedBroadBaseNames...)
		}
		if p.downloaderClient != nil && len(downloaderDeletes) > 0 {
			if err := p.downloaderClient.Delete(context.Background(), downloaderDeletes); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: downloaderClient.Delete for regen failed (continuing)", "err", err, "files", len(downloaderDeletes))
			}
		}
		// Truncated case: the broad's Inventory entry is now stale
		// (its file is on disk only as a .old sidecar awaiting unlink).
		// Drop it so visible-set readers don't keep advertising it.
		// The new (truncated) filename gets added to Inventory on the
		// Aggregator.OpenFolder pass below.
		if p.Inventory != nil {
			for _, name := range removedBroadBaseNames {
				p.Inventory.RemoveFile(name)
				claimed = append(claimed, name)
			}
		}
		if p.Aggregator != nil {
			if err := p.Aggregator.OpenFolder(p.ChainDB); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: post-rename Aggregator.OpenFolder failed (continuing — accessor rebuild may be skipped)", "err", err)
			}
		}
		if p.Aggregator != nil {
			if err := p.Aggregator.BuildMissedAccessors(context.Background(), p.ChainDB, 1); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: BuildMissedAccessors failed (continuing — accessors will be built on next process start)", "err", err)
			}
		}
		for _, pair := range regen.pairs {
			if pair.oldBroadPath == "" {
				continue
			}
			oldSidecar := pair.oldBroadPath + ".old"
			if err := dir.RemoveFile(oldSidecar); err != nil && !os.IsNotExist(err) && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: remove .old sidecar failed (harmless leftover; cleanup on next restart)", "err", err, "path", oldSidecar)
			}
		}
		for _, oldPath := range accessorOlds {
			if err := dir.RemoveFile(oldPath); err != nil && !os.IsNotExist(err) && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: remove accessor .old sidecar failed (harmless leftover; cleanup on next restart)", "err", err, "path", oldPath)
			}
		}
		// Trigger chain.toml republish: the regen swap changed the
		// set of advertisable state files (new truncated names, broad
		// removed). Without this call, chain.toml on disk would carry
		// the old broad advertisement until some unrelated downstream
		// event (next retire/merge) re-emitted. Same call site as the
		// staged-trim block above; lives here so state-domain-only
		// mode-B unwinds (where no block files were trimmed) still
		// surface the regen output in the next published manifest.
		if p.republishChainToml != nil {
			if err := p.republishChainToml(); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: republishChainToml after regen failed (continuing — next inventory-change event will retry)", "err", err)
			}
		}
	}

	// Paired v4 history-family promotion. Each historyRegenPair carries
	// a filtered .v + .ef pair sized to match the paired v4 .kv's window
	// (baselineTxN, targetTxN]. Same .old-dance as the .kv pairs block:
	//
	//   1. Rename straddler .v, .ef + their .vi, .efi accessors → .old.
	//   2. AllSnapshots.OpenFolder() to release the pre-rename mmaps.
	//   3. Rename .regen .v/.ef → final v4 names.
	//   4. Build paired .vi + .efi at v4 names (BuildHistoryAccessors /
	//      BuildIndexAccessors — the aggregator's built-in
	//      BuildMissedAccessors doesn't recognise v4-shaped history
	//      items and would land accessors at step-form paths).
	//   5. Aggregator.OpenFolder() to bring the new files + accessors
	//      into the visible set.
	//   6. Unlink the .old sidecars.
	//
	// Without this block the v4 .kv from the pairs block lands but its
	// paired .v/.ef stays as the straddler — the mode-C-after-mode-C
	// wrong-root the stage-2/3/4 stack is designed to fix.
	if hadHistoryPairs {
		var histAccessorOlds []string
		for i := range regen.historyPairs {
			hp := &regen.historyPairs[i]
			if hp.efOldPath != "" {
				if err := os.Rename(hp.efOldPath, hp.efOldPath+".old"); err != nil && !os.IsNotExist(err) && p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: rename straddler .ef → .old failed (continuing)", "err", err, "path", hp.efOldPath)
				}
				histAccessorOlds = append(histAccessorOlds, p.renameHistoryAccessorsToOld(hp.efOldPath)...)
			}
			if hp.vOldPath != "" {
				if err := os.Rename(hp.vOldPath, hp.vOldPath+".old"); err != nil && !os.IsNotExist(err) && p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: rename straddler .v → .old failed (continuing)", "err", err, "path", hp.vOldPath)
				}
				histAccessorOlds = append(histAccessorOlds, p.renameHistoryAccessorsToOld(hp.vOldPath)...)
			}
		}
		if p.AllSnapshots != nil {
			if err := p.AllSnapshots.OpenFolder(); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: pre-history OpenFolder failed (continuing)", "err", err)
			}
		}
		var histNewNames, histOldNames []string
		for i := range regen.historyPairs {
			hp := &regen.historyPairs[i]
			if err := os.Rename(hp.efRegenPath, hp.efFinalPath); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: rename .ef.regen → final failed (continuing)", "err", err, "regen", hp.efRegenPath, "final", hp.efFinalPath)
				continue
			}
			if err := os.Rename(hp.vRegenPath, hp.vFinalPath); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: rename .v.regen → final failed (continuing)", "err", err, "regen", hp.vRegenPath, "final", hp.vFinalPath)
				continue
			}
			_ = dir.RemoveFile(hp.efFinalPath + ".torrent")
			_ = dir.RemoveFile(hp.vFinalPath + ".torrent")

			if p.Aggregator != nil {
				if err := p.Aggregator.BuildIndexAccessors(context.Background(), hp.domain, hp.efFinalPath, hp.efFinalPath); err != nil && p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: BuildIndexAccessors failed (continuing — .efi missing, .ef will be invisible until manual rebuild)", "err", err, "path", hp.efFinalPath)
				}
				if err := p.Aggregator.BuildHistoryAccessors(context.Background(), hp.domain, hp.vFinalPath, hp.efFinalPath, hp.vFinalPath); err != nil && p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: BuildHistoryAccessors failed (continuing — .vi missing, .v will be invisible until manual rebuild)", "err", err, "path", hp.vFinalPath)
				}
			}
			if p.Inventory != nil {
				for _, path := range []string{hp.efFinalPath, hp.vFinalPath} {
					entry := &snapshot.FileEntry{
						Name:         historyInventoryName(path),
						Local:        true,
						Advertisable: true,
					}
					snapshot.PopulateFromName(entry)
					if err := p.Inventory.AddFile(entry); err != nil && p.logger != nil {
						p.logger.Warn("[storage] Provider.FinalizeUnwind: Inventory.AddFile for history regen failed", "name", entry.Name, "err", err)
					}
				}
				if hp.efOldName != "" {
					p.Inventory.RemoveFile(hp.efOldName)
					claimed = append(claimed, hp.efOldName)
				}
				if hp.vOldName != "" {
					p.Inventory.RemoveFile(hp.vOldName)
					claimed = append(claimed, hp.vOldName)
				}
			}
			histNewNames = append(histNewNames, filepath.Base(hp.efFinalPath), filepath.Base(hp.vFinalPath))
			if hp.efOldPath != "" {
				histOldNames = append(histOldNames, filepath.Base(hp.efOldPath))
				_ = dir.RemoveFile(hp.efOldPath + ".torrent")
			}
			if hp.vOldPath != "" {
				histOldNames = append(histOldNames, filepath.Base(hp.vOldPath))
				_ = dir.RemoveFile(hp.vOldPath + ".torrent")
			}
		}

		if p.Aggregator != nil {
			if err := p.Aggregator.OpenFolder(p.ChainDB); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: post-history OpenFolder failed (continuing)", "err", err)
			}
		}

		if p.downloaderClient != nil && (len(histNewNames) > 0 || len(histOldNames) > 0) {
			deletes := append(append([]string{}, histNewNames...), histOldNames...)
			if err := p.downloaderClient.Delete(context.Background(), deletes); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: downloaderClient.Delete for history regen failed", "err", err, "files", len(deletes))
			}
		}

		for i := range regen.historyPairs {
			hp := &regen.historyPairs[i]
			if hp.efOldPath != "" {
				if err := dir.RemoveFile(hp.efOldPath + ".old"); err != nil && !os.IsNotExist(err) && p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: remove straddler .ef.old failed (harmless leftover)", "err", err, "path", hp.efOldPath+".old")
				}
			}
			if hp.vOldPath != "" {
				if err := dir.RemoveFile(hp.vOldPath + ".old"); err != nil && !os.IsNotExist(err) && p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: remove straddler .v.old failed (harmless leftover)", "err", err, "path", hp.vOldPath+".old")
				}
			}
		}
		for _, oldPath := range histAccessorOlds {
			if err := dir.RemoveFile(oldPath); err != nil && !os.IsNotExist(err) && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: remove history accessor .old failed (harmless leftover)", "err", err, "path", oldPath)
			}
		}
		if p.republishChainToml != nil {
			if err := p.republishChainToml(); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: republishChainToml after history regen failed (continuing)", "err", err)
			}
		}
	}

	// State-domain removal block. Files entirely past stepBoundary
	// (FromStep >= stepBoundary, per planStateFileActions's
	// actionRemove classification) contain state at steps that
	// haven't happened post-unwind — stale. Drop them now;
	// post-unwind forward-exec re-creates the range into MDBX, and
	// a future retire produces fresh canonical files under the same
	// names. The block-side analog is sweepBlockOrphansPastBlock
	// (called inside the staged-trim block above for block files);
	// this is the state-domain analog the iter-3 mode_b wedge on
	// 2026-06-30 surfaced as missing.
	if hadRemovals {
		removalNames := make([]string, 0, len(regen.removals))
		removalOldKVs := make([]string, 0, len(regen.removals))
		removalAccessorOlds := make([]string, 0)
		for _, r := range regen.removals {
			oldSidecar := r.path + ".old"
			if err := os.Rename(r.path, oldSidecar); err != nil {
				if os.IsNotExist(err) {
					// Already gone, by a sweep that claimed it on the way out.
					// The cut still owes the retraction for a name it planned
					// to remove.
					if p.Inventory != nil {
						p.Inventory.RemoveFile(r.name)
						claimed = append(claimed, r.name)
					}
					continue
				}
				if p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: rename past-boundary .kv → .old failed (continuing)", "err", err, "path", r.path)
				}
				continue
			}
			removalOldKVs = append(removalOldKVs, oldSidecar)
			removalAccessorOlds = append(removalAccessorOlds, p.renameAccessorsToOld(r.path)...)
			_ = dir.RemoveFile(r.path + ".torrent")
			if p.Inventory != nil {
				p.Inventory.RemoveFile(r.name)
				claimed = append(claimed, r.name)
			}
			removalNames = append(removalNames, filepath.Base(r.path))
		}
		// Close the now-unlinked .old mmaps before unlinking the
		// inodes — same .old-dance reasoning as the regen swap above.
		if p.AllSnapshots != nil {
			if err := p.AllSnapshots.OpenFolder(); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: removal OpenFolder failed (continuing)", "err", err)
			}
		}
		if p.Aggregator != nil {
			if err := p.Aggregator.OpenFolder(p.ChainDB); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: removal Aggregator.OpenFolder failed (continuing)", "err", err)
			}
		}
		// Drop downloader entries so any in-flight torrent for the
		// retired files gets cancelled.
		if p.downloaderClient != nil && len(removalNames) > 0 {
			if err := p.downloaderClient.Delete(context.Background(), removalNames); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: downloaderClient.Delete for past-boundary removals failed (continuing)", "err", err, "files", len(removalNames))
			}
		}
		// Final unlink of the .old sidecars (the actual inodes go
		// away now that the new OpenFolder closed the mmaps).
		for _, oldPath := range removalOldKVs {
			if err := dir.RemoveFile(oldPath); err != nil && !os.IsNotExist(err) && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: remove past-boundary .old sidecar failed (harmless leftover; cleanup on next restart)", "err", err, "path", oldPath)
			}
		}
		for _, oldPath := range removalAccessorOlds {
			if err := dir.RemoveFile(oldPath); err != nil && !os.IsNotExist(err) && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: remove past-boundary accessor .old failed (harmless leftover; cleanup on next restart)", "err", err, "path", oldPath)
			}
		}
		// Republish chain.toml so the retired files drop out of the
		// advertised set.
		if p.republishChainToml != nil {
			if err := p.republishChainToml(); err != nil && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: republishChainToml after past-boundary removals failed (continuing)", "err", err)
			}
		}
	}

	// Refresh the in-memory snapshot view whenever files changed —
	// either trimmed (staged), rebuilt, or regenerated.
	// AllSnapshots.OpenFolder re-scans snapDir, picks up any new/
	// regenerated files, and (via closeWhatNotInList →
	// DirtySegment.close → Decompressor.Close → mmap.Munmap) releases
	// the mmap for files that were deleted from disk. Without this
	// refresh on the trim-only path the process keeps serving the OLD
	// (deleted) inode via its still-mapped segments — Linux keeps an
	// unlinked inode alive until every reference drops — so reads
	// continue to return blocks that should now be unreachable.
	// Live-rig 2026-06-03: post-mode-B with the empty-rebuild-range
	// fix (04c568a71d) deleted the straddle .seg/.idx files from disk
	// but the running process served blocks past the unwind target via
	// `(deleted)` mmaps, wedging the catch-up downloader until restart.
	//
	// Best-effort: a refresh failure is recoverable on next restart.
	hadTrim := staged != nil && len(staged.names) > 0
	hadRebuild := rebuilt != nil
	if (hadTrim || hadRebuild || hadRegen) && p.AllSnapshots != nil {
		if err := p.AllSnapshots.OpenFolder(); err != nil && p.logger != nil {
			p.logger.Warn("[storage] Provider.FinalizeUnwind: AllSnapshots.OpenFolder failed (continuing — restart will refresh)", "err", err)
		}
	}

	if p.logger != nil {
		fileCount := 0
		if staged != nil {
			fileCount = len(staged.names)
		}
		rebuildCount := 0
		if rebuilt != nil {
			rebuildCount = len(rebuilt.paths)
		}
		regenCount := 0
		historyRegenCount := 0
		if regen != nil {
			regenCount = len(regen.pairs)
			historyRegenCount = len(regen.historyPairs)
		}
		p.logger.Info("[storage] Provider.FinalizeUnwind: deferred snapshot-trim ops executed", "deleted", fileCount, "rebuilt", rebuildCount, "regenerated", regenCount, "historyRegenerated", historyRegenCount)
	}

	// A removal claims the name for a local producer, which is what stops a
	// peer's copy landing over bytes a rebuild is still writing. Only a refill
	// brings a name back, so every other removed name must have its claim
	// retracted or it stays owned by a producer that never runs — and nothing
	// may fetch a peer's copy of a name a producer owns.
	owedToARefill := make(map[string]struct{})
	if regen != nil {
		for _, r := range regen.refills {
			owedToARefill[r.name] = struct{}{}
		}
		claimed = append(claimed, regen.refetches...)
	}
	retracted := make([]string, 0, len(claimed))
	for _, name := range claimed {
		if _, owed := owedToARefill[name]; owed {
			continue
		}
		if p.Inventory != nil && p.Inventory.AbandonRebuild(name) {
			retracted = append(retracted, name)
		}
	}
	var refetchable []string
	if regen != nil {
		refetchable = regen.refetches
	}
	if released := namesAPeerMaySupply(retracted, refetchable); len(released) > 0 {
		if p.logger != nil {
			p.logger.Info("[storage] Provider.FinalizeUnwind: the cut cannot rebuild these names, so they may come from a peer",
				"files", len(released), "first", released[0])
		}
		p.Orchestrator.ReleasedForRefetch(released...)
	}
	// The cut is done and committed, so what it owes can be asked for. Asking
	// before this point would run a producer against the files the swap is
	// still moving.
	if regen != nil && p.eventBus != nil {
		if req, owed := coalesceRefills(regen.refills); owed {
			if p.logger != nil {
				p.logger.Info("[storage] Provider.FinalizeUnwind: asking for the range the cut owes",
					"types", req.Types, "fromTxNum", req.FromTxNum, "toTxNum", req.ToTxNum)
			}
			p.eventBus.Publish(req)
		}
	}
	// Last, because the record stands for exactly this work.
	return p.clearUnwindRecord(context.Background())
}

// clearUnwindRecord discharges the cut's record of its target. Only the work
// the record stands for may do it: while it stands, a start treats the files
// above the target as the node's to remove rather than as coverage.
func (p *Provider) clearUnwindRecord(ctx context.Context) error {
	if p.ChainDB == nil {
		return nil
	}
	return p.ChainDB.Update(ctx, kvcfg.ClearUnwindTo)
}

// sweepBlockOrphansPastBlock walks p.snapDir and removes any file
// whose parsed block range extends past the chunk-aligned tip, plus
// its .torrent sidecar. Returns the primary names removed so the
// caller can drop them from the downloader. Inventory entries are
// removed in lockstep.
//
// Delegates the predicate to fileset.StalePastTip — see
// db/snapshotsync/fileset/rules.go for the rules contract. A file
// with From ≤ toBlock < To still contains blocks past the new tip
// (a "straddler") and the rules module catches both that case and
// entirely-past orphans with one predicate.
//
// State-domain files live under domain/ and history/ subdirs; this
// sweep scopes to the top-level snapDir entries which is where block
// snapshot files (and their accessors) live.
func (p *Provider) sweepBlockOrphansPastBlock(toBlock uint64) []string {
	if p.snapDir == "" {
		return nil
	}
	// toBlock=0 is the sentinel for "no target set" — tests that stage
	// pendingTrim directly without going through unwindSnapshotsPastBlock
	// hit this path. Sweeping with toBlock=0 would delete every block
	// snapshot file.
	if toBlock == 0 {
		return nil
	}
	// Under the two-v4-then-merge lifecycle the rebuild produces v4 #1
	// at [FromBlock, toBlock+1) — a raw-block file whose upper bound
	// is target+1 regardless of 1000-alignment. Orphan-sweep must
	// preserve any file whose range ends at or below that boundary.
	newTo := toBlock + 1
	entries, err := os.ReadDir(p.snapDir)
	if err != nil {
		return nil
	}
	type onDisk struct {
		name    string
		primary string
	}
	var disk []onDisk
	var ranges []fileset.Tagged
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		primary := strings.TrimSuffix(name, ".torrent")
		fi, _, ok := snaptype.ParseFileName(p.snapDir, primary)
		if !ok {
			continue
		}
		disk = append(disk, onDisk{name: name, primary: primary})
		ranges = append(ranges, fileset.Tagged{Range: fileset.Range{From: fi.From, To: fi.To}})
	}
	stale := fileset.StalePastTip(ranges, newTo)
	var removedPrimaries []string
	for _, idx := range stale {
		entry := disk[idx]
		_ = dir.RemoveFile(filepath.Join(p.snapDir, entry.name))
		if entry.primary == entry.name {
			if p.Inventory != nil {
				p.Inventory.RemoveFile(entry.name)
			}
			removedPrimaries = append(removedPrimaries, entry.name)
		}
	}
	if len(removedPrimaries) > 0 && p.logger != nil {
		p.logger.Info("[storage] Provider.FinalizeUnwind: orphan-past-toBlock sweep", "files", len(removedPrimaries), "toBlock", toBlock, "newTo", newTo)
	}
	return removedPrimaries
}

// accessorSiblings names the accessor files (.bt / .kvi / .kvei) built from
// this .kv, without touching them. Discovery is separate from removal so a
// reclaim can take the offer down for every name before any of the bytes go.
func (p *Provider) accessorSiblings(kvPath string) []string {
	kvBase := filepath.Base(kvPath)
	_, after, ok := strings.Cut(kvBase, "-")
	if !ok {
		return nil
	}
	suffix := strings.TrimSuffix(after, ".kv")
	if suffix == after {
		return nil
	}
	kvDir := filepath.Dir(kvPath)
	var paths []string
	for _, ext := range []string{".bt", ".kvi", ".kvei"} {
		matches, err := filepath.Glob(filepath.Join(kvDir, "v*-"+suffix+ext))
		if err != nil {
			continue
		}
		paths = append(paths, matches...)
	}
	return paths
}

// renameHistoryAccessorsToOld is renameAccessorsToOld for .v/.ef
// primaries: given a primary path like <snapDir>/history/v2.1-<d>.<a>-<b>.v
// or <snapDir>/idx/v3.1-<d>.<a>-<b>.ef, rename the matching accessor
// (.vi for .v, .efi for .ef) under <snapDir>/accessor/ to a .old sidecar
// and unlink its .torrent. Returns the .old paths so the caller can
// unlink them after the post-swap OpenFolder releases the mmaps.
func (p *Provider) renameHistoryAccessorsToOld(primaryPath string) []string {
	primaryBase := filepath.Base(primaryPath)
	// primaryBase shape: v{maj}.{min}-{filenameBase}.{fromStep}-{toStep}.<ext>
	_, after, ok := strings.Cut(primaryBase, "-")
	if !ok {
		return nil
	}
	var accessorExt string
	switch {
	case strings.HasSuffix(primaryBase, ".v"):
		accessorExt = ".vi"
	case strings.HasSuffix(primaryBase, ".ef"):
		accessorExt = ".efi"
	default:
		return nil
	}
	suffix := strings.TrimSuffix(after, filepath.Ext(primaryBase))
	if suffix == after {
		return nil
	}
	primaryDir := filepath.Dir(primaryPath)
	accessorDir := filepath.Join(filepath.Dir(primaryDir), "accessor")
	matches, err := filepath.Glob(filepath.Join(accessorDir, "v*-"+suffix+accessorExt))
	if err != nil {
		return nil
	}
	var olds []string
	for _, m := range matches {
		oldPath := m + ".old"
		if err := os.Rename(m, oldPath); err != nil {
			if !os.IsNotExist(err) && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: rename history accessor → .old failed (continuing)", "err", err, "path", m)
			}
			continue
		}
		olds = append(olds, oldPath)
		_ = dir.RemoveFile(m + ".torrent")
	}
	return olds
}

// historyInventoryName returns the Inventory-name for a .v or .ef file
// path: "history/<basename>" for .v, "idx/<basename>" for .ef. Matches
// the kind-subdir prefix scheme snapshot.PopulateFromName expects.
func historyInventoryName(absPath string) string {
	base := filepath.Base(absPath)
	switch {
	case strings.HasSuffix(base, ".v"):
		return "history/" + base
	case strings.HasSuffix(base, ".ef"):
		return "idx/" + base
	}
	return base
}

// renameAccessorsToOld renames every accessor file (.bt / .kvi /
// .kvei) sharing the regenerated .kv's domain + step-range to a .old
// sidecar, and unlinks each accessor's .torrent sidecar. Without the
// rename fileItemsWithMissedAccessors sees the stale accessor and
// skips the rebuild, serving the new .kv via the OLD accessor's
// offsets. Without the .torrent unlink the sidecar orphans against
// the rebuilt accessor (whose InfoHash differs).
func (p *Provider) renameAccessorsToOld(finalPath string) []string {
	finalBase := filepath.Base(finalPath)
	_, after, ok := strings.Cut(finalBase, "-")
	if !ok {
		return nil
	}
	suffix := strings.TrimSuffix(after, ".kv")
	if suffix == after {
		return nil
	}
	finalDir := filepath.Dir(finalPath)
	var olds []string
	for _, ext := range []string{".bt", ".kvi", ".kvei"} {
		matches, err := filepath.Glob(filepath.Join(finalDir, "v*-"+suffix+ext))
		if err != nil {
			continue
		}
		for _, m := range matches {
			oldPath := m + ".old"
			if err := os.Rename(m, oldPath); err != nil {
				if !os.IsNotExist(err) && p.logger != nil {
					p.logger.Warn("[storage] Provider.FinalizeUnwind: rename accessor → .old failed (continuing — fileItemsWithMissedAccessors will see stale accessor on disk and skip the rebuild; manual cleanup may be required)", "err", err, "path", m)
				}
				continue
			}
			olds = append(olds, oldPath)
			if err := dir.RemoveFile(m + ".torrent"); err != nil && !os.IsNotExist(err) && p.logger != nil {
				p.logger.Warn("[storage] Provider.FinalizeUnwind: remove accessor .torrent sidecar failed (continuing — Downloader close-time sweep will pick it up)", "err", err, "path", m+".torrent")
			}
		}
	}
	return olds
}

// AbortUnwind drops the FS / inventory / downloader / republish ops
// staged by Provider.Unwind without executing any of them. Called by
// setHeadModeB on every error path where FinalizeUnwind will not run
// — guaranteeing that a failed/rolled-back mode-B leaves the datadir
// in the same state it was in before the call.
//
// Drains pendingRebuild too: rebuilt files were written to disk
// during Unwind (FS writes aren't tx-bound), so on the rollback path
// they must be deleted to restore the pre-mode-B datadir state.
//
// Safe to call when nothing is staged.
func (p *Provider) AbortUnwind() {
	p.pendingTrimLock.Lock()
	staged := p.pendingTrim
	rebuilt := p.pendingRebuild
	regen := p.pendingRegen
	p.pendingTrim = nil
	p.pendingRebuild = nil
	p.pendingRegen = nil
	p.pendingTrimLock.Unlock()

	if rebuilt != nil {
		for _, path := range rebuilt.paths {
			_ = dir.RemoveFile(path)
		}
	}

	// Regen .regen files were written during Unwind but not yet swapped
	// into place — they're tx-orphan FS artifacts on rollback. Drop them
	// so the pre-mode-B datadir is byte-identical to before the call.
	regenCount := 0
	historyRegenCount := 0
	if regen != nil {
		for _, pair := range regen.pairs {
			_ = dir.RemoveFile(pair.regenPath)
			if pair.staged != nil {
				pair.staged.Discard()
			}
			regenCount++
		}
		for i := range regen.historyPairs {
			hp := &regen.historyPairs[i]
			_ = dir.RemoveFile(hp.efRegenPath)
			_ = dir.RemoveFile(hp.vRegenPath)
			historyRegenCount++
		}
	}

	if (staged != nil && len(staged.names) > 0) || rebuilt != nil || regenCount > 0 || historyRegenCount > 0 {
		if p.logger != nil {
			stagedCount := 0
			if staged != nil {
				stagedCount = len(staged.names)
			}
			rebuiltCount := 0
			if rebuilt != nil {
				rebuiltCount = len(rebuilt.paths)
			}
			p.logger.Info("[storage] Provider.AbortUnwind: staged ops dropped", "staged", stagedCount, "rebuiltFilesDeleted", rebuiltCount, "regenFilesDeleted", regenCount, "historyRegenFilesDeleted", historyRegenCount)
		}
	}
}
