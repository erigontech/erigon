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

package snapshotsync

import (
	"slices"
	"strings"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/chain"
)

// FilterPreverifiedByPruneMode returns the subset of preverified items a node
// under this prune mode downloads. The tip comes from the manifest rather than
// the node, because at fresh bootstrap the node has no head to measure a window
// against — a head-anchored horizon collapses to "keep everything" there, which
// is what used to make a minimal node pull the whole archive.
func FilterPreverifiedByPruneMode(items snapcfg.PreverifiedItems, cc *chain.Config, pruneMode prune.Mode) snapcfg.PreverifiedItems {
	var blockTip, frontierStep uint64
	if pruneMode.Initialised && (pruneMode.Blocks.Enabled() || pruneMode.History.Enabled()) {
		tips := DeriveManifestTips(items)
		blockTip, frontierStep = tips.BlockTip, tips.StateTipStep
	}
	keeper := NewPruneKeeper(pruneMode, cc, blockTip, frontierStep)
	out := make(snapcfg.PreverifiedItems, 0, len(items))
	for _, p := range items {
		if keeper.Keeps(p.Name) {
			out = append(out, p)
		}
	}
	return out
}

// isPrunableBlockFile reports whether a file's content is subject to
// block-distance pruning. Headers are NOT prunable — they're tiny
// and the entire chain's headers must remain available for
// ancestor / fork-choice lookups. Bodies and transactions ARE
// prunable: minimal-mode publishers only keep the recent window
// (Distance(100_000) blocks back from tip), so older entries can
// be dropped at bootstrap rather than downloaded then pruned.
func isPrunableBlockFile(name string) bool {
	if isCLData(name) {
		return false
	}
	return strings.Contains(name, "bodies") ||
		strings.Contains(name, "transactions")
}

// isCLData reports whether a preverified item name describes CL
// (consensus-layer) data. Matches four substring patterns:
// "caplin/" prefix (beacon state), "beaconblocks" (historical beacon
// blocks), "blobsidecars" (blob sidecar .seg), and "blocksidecars"
// (blob sidecar .idx — K-not-B is the internal Index.Name for
// BlobSidecarSlot).
func isCLData(name string) bool {
	return strings.HasPrefix(name, "caplin/") ||
		strings.Contains(name, "beaconblocks") ||
		strings.Contains(name, "blobsidecars") ||
		strings.Contains(name, "blocksidecars")
}

// filterPreverifiedByLocalTip drops block-snapshot entries whose
// upper range extends past our local processed tip. Symmetric to
// db/downloader/chaintoml_consumer.go's filterDiscoveredByLocalTip —
// applied in SyncSnapshots' reconcile-missing path so we don't
// re-request files that mode-B sweep removed from disk but that
// peer-driven SetToml left in snapcfg.Preverified.Items.
//
// Cold-start (localTip == 0) is a pass-through so initial sync works.
// Non-block entries (state-domain, meta, salt, CL) pass through
// unconditionally; their lifecycle is owned by other filters.
func filterPreverifiedByLocalTip(items snapcfg.PreverifiedItems, localTip uint64) snapcfg.PreverifiedItems {
	if localTip == 0 {
		return items
	}
	out := make(snapcfg.PreverifiedItems, 0, len(items))
	for _, p := range items {
		if isCLData(p.Name) {
			out = append(out, p)
			continue
		}
		// State-domain and config entries — not block range gated.
		if strings.HasPrefix(p.Name, "domain/") ||
			strings.HasPrefix(p.Name, "history/") ||
			strings.HasPrefix(p.Name, "idx/") ||
			strings.HasPrefix(p.Name, "accessor/") {
			out = append(out, p)
			continue
		}
		if !strings.HasSuffix(p.Name, ".seg") && !strings.HasSuffix(p.Name, ".idx") {
			out = append(out, p)
			continue
		}
		// Block-snapshot file: derive range; keep only if its upper
		// bound is at or below our local processed tip.
		info, isStateFile, ok := snaptype.ParseFileName("", p.Name)
		if !ok || isStateFile {
			// Unknown shape — pass through rather than silently drop.
			out = append(out, p)
			continue
		}
		if info.To > 0 && info.To <= localTip+1 {
			out = append(out, p)
		}
	}
	return out
}

// PruneKeeper answers, for one offered file, whether a node under this prune
// mode downloads it. The bootstrap manifest and the running consumer ask the
// same question, so they read the same answer: what a node keeps is its own
// policy and not a property of the path that happens to be asking.
//
// The history axis is otherwise all or nothing, and so subsumes commitment and
// receipt history, which SyncSnapshots' running-node filter prunes by their own
// windows instead. Placing those windows needs frozen bodies on disk to turn a
// block boundary into a step, which a node choosing what to fetch does not
// have. A node that keeps commitment history therefore refuses an offered copy
// and rebuilds it by executing: slower, never wrong.
//
// A node that resumes reads the step below the state it resumes at, so its
// frontier for those domains sits one step lower. The offer supplies the tip
// and the node still supplies the window: where its own first read starts is
// not the publisher's retention. See the spec's "a start is a resume".
type PruneKeeper struct {
	cc           *chain.Config
	mode         prune.Mode
	blockHorizon uint64
	// frontierStep is the step the offered state ends at, which is where a node
	// taking the offer resumes.
	frontierStep uint64
}

// NewPruneKeeper fixes the policy against a chain tip. blockTip is the highest
// block the offer reaches and frontierStep the step its state ends at, which
// are the only tips a node has before it syncs; 0 leaves that window
// unapplied, because an unplaced window that refused would starve the node
// rather than save it anything.
func NewPruneKeeper(mode prune.Mode, cc *chain.Config, blockTip, frontierStep uint64) PruneKeeper {
	k := PruneKeeper{cc: cc, mode: mode, frontierStep: frontierStep}
	if mode.Initialised && mode.Blocks.Enabled() && blockTip > 0 {
		k.blockHorizon = mode.Blocks.PruneTo(blockTip)
	}
	return k
}

// resumeReadDomains are the domains a replay of the resumed block reads.
// execution/state.StateHistoryDomains is the authority; a db-layer package
// cannot reach it without inverting the dependency.
var resumeReadDomains = []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain}

// ResumeStep is the step the block straddling a values frontier begins in.
// A frontier is a step boundary and a block is far shorter than a step, so the
// block always begins in the step below.
func ResumeStep(frontierStep uint64) uint64 {
	if frontierStep == 0 {
		return 0
	}
	return frontierStep - 1
}

// resumeReachesAbove reports whether a state-history file reaches above the
// read frontier of a node resuming at frontierStep. Replaying the block the
// state ends inside reads the step below that point, so the frontier these
// files are measured against sits one step lower and the file straddling it is
// kept by the ordinary rule rather than by an exception to it.
func (k PruneKeeper) resumeReachesAbove(name string) bool {
	if k.frontierStep == 0 {
		return false
	}
	resumeFrontier := ResumeStep(k.frontierStep)
	info, isStateFile, ok := snaptype.ParseFileName("", name)
	if !ok || !isStateFile || info.To <= resumeFrontier {
		return false
	}
	return slices.ContainsFunc(resumeReadDomains, func(d kv.Domain) bool {
		return d.String() == info.TypeString
	})
}

// Keeps reports whether a node under this policy downloads name.
func (k PruneKeeper) Keeps(name string) bool {
	if !k.mode.Initialised {
		return true
	}
	historyEnabled := k.mode.History.Enabled()
	if historyEnabled && isCLData(name) {
		return false
	}
	if historyEnabled && isStateHistory(name) {
		return k.resumeReachesAbove(name)
	}
	if strings.Contains(name, "transactions") &&
		k.mode.Blocks == prune.KeepPostMergeBlocksPruneMode &&
		k.cc != nil && k.cc.MergeHeight != nil {
		if info, _, ok := snaptype.ParseFileName("", name); ok && k.cc.IsPreMerge(info.From) {
			return false
		}
	}
	if k.blockHorizon > 0 && isPrunableBlockFile(name) {
		info, isStateFile, ok := snaptype.ParseFileName("", name)
		if ok && !isStateFile && info.To > 0 && info.To <= k.blockHorizon {
			return false
		}
	}
	return true
}
