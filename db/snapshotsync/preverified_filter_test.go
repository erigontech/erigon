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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/preverified"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/execution/chain"
)

// TestFilterPreverifiedByPruneMode locks the bug-N policy: the
// bootstrap-from-preverified path filters preverified entries against
// the running prune.Mode so a --prune.mode=minimal publisher doesn't
// pull the full archive (state history) it would just prune anyway.
//
// Each case asserts the EXACT set of survivors so a change to the
// filter that drops a different set of files trips this test.
func TestFilterPreverifiedByPruneMode(t *testing.T) {
	t.Parallel()

	// Synthetic preverified covering every file shape the filter could
	// decide on:
	//   - state primary (.kv in domain/) — always kept
	//   - state history (.v in history/, .ef in idx/, .vi in accessor/)
	//     — dropped iff History pruning is enabled (every mode except
	//     Archive)
	//   - block snapshot files (top-level *.seg)
	//   - pre-merge transactions — dropped iff Blocks == DefaultBlocksPruneMode
	//     (Full mode only, by current prune.Mode constants)
	//   - chain config (salt-*.txt, erigondb.toml) — always kept
	//   - caplin — always kept
	items := snapcfg.PreverifiedItems{
		preverified.Item{Name: "domain/v1.0-accounts.0-1024.kv", Hash: "0001"},
		preverified.Item{Name: "domain/v1.0-storage.0-1024.kv", Hash: "0002"},
		preverified.Item{Name: "domain/v1.0-commitment.0-1024.kv", Hash: "0003"},
		preverified.Item{Name: "history/v1.0-accountsHistory.0-1024.v", Hash: "0004"},
		preverified.Item{Name: "history/v1.0-storageHistory.0-1024.v", Hash: "0005"},
		preverified.Item{Name: "idx/v1.0-accountsIdx.0-1024.ef", Hash: "0006"},
		preverified.Item{Name: "idx/v1.0-logAddrIdx.0-1024.ef", Hash: "0007"},
		preverified.Item{Name: "accessor/v1.0-history.0-1024.vi", Hash: "0008"},
		preverified.Item{Name: "v1.0-000000-000500-headers.seg", Hash: "0009"},
		preverified.Item{Name: "v1.0-000000-000500-bodies.seg", Hash: "000a"},
		preverified.Item{Name: "v1.0-000000-000500-transactions.seg", Hash: "000b"}, // pre-merge
		// Post-merge fixtures cover headers + bodies + transactions
		// at the same height so DeriveManifestTips returns a realistic
		// BlockTip. Without matching headers+bodies at the high end,
		// minOfMax(maxHeaders, maxBodies, maxTxs) collapses to the
		// pre-merge tip and the bug-Z block-prune-horizon path keeps
		// pre-merge transactions in FullMode.
		preverified.Item{Name: "v1.0-020000-020500-headers.seg", Hash: "00c1"},
		preverified.Item{Name: "v1.0-020000-020500-bodies.seg", Hash: "00c2"},
		preverified.Item{Name: "v1.0-020000-020500-transactions.seg", Hash: "000c"}, // post-merge
		preverified.Item{Name: "caplin/v1.1-000000-000010-beaconblocks.seg", Hash: "000d"},
		preverified.Item{Name: "salt-state.txt", Hash: "000e"},
		preverified.Item{Name: "erigondb.toml", Hash: "000f"},
		// Bug X regression sentinel: mainnet preverified carries
		// top-level beaconblocks/blobsidecars entries (no caplin/
		// prefix). The earlier filter only checked HasPrefix("caplin/")
		// so 501 blobsidecars + 1050 beaconblocks slipped through and
		// the live publisher pulled 1.7 TB of CL history under
		// minimal mode. Both top-level patterns must drop in every
		// non-archive mode, mirroring SyncSnapshots' three-substring
		// check at snapshotsync.go:398.
		preverified.Item{Name: "v1.1-012090-012100-blobsidecars.seg", Hash: "0010"},
		preverified.Item{Name: "v1.1-012090-012100-beaconblocks.seg", Hash: "0011"},
		// Bug AB regression sentinel: blob-sidecar accessor INDEX
		// files use the substring "blocksidecars" (with K, not B —
		// see snaptype/type.go:157 BlobSidecarSlot.Name). 565 of
		// these slipped through the bug-X fix because that filter
		// only matched "blobsidecars" (with B). They're CL data and
		// must drop under non-archive modes too.
		preverified.Item{Name: "v1.1-012090-012100-blocksidecars.idx", Hash: "0012"},
	}

	// Chain config: merge at block 15M (mainnet-ish). Pre-merge =
	// transactions whose .From < 15_000_000. With ×1000 multiplier
	// embedded in the snaptype filename parser, the v1.0-000000-000500
	// segment covers block range [0, 500_000) — pre-merge. The
	// v1.0-020000-020500 segment covers [20_000_000, 20_500_000) —
	// post-merge.
	mergeHeight := uint64(15_000_000)
	cc := &chain.Config{MergeHeight: &mergeHeight}

	t.Run("archive keeps everything", func(t *testing.T) {
		got := FilterPreverifiedByPruneMode(items, cc, prune.ArchiveMode)
		require.Len(t, got, len(items),
			"archive mode must keep every preverified entry — pruning is disabled on every axis")
		// Compare by name set for clarity.
		gotNames := namesOf(got)
		for _, want := range items {
			require.Contains(t, gotNames, want.Name)
		}
	})

	t.Run("minimal drops state history AND caplin archive; keeps state primary + blocks + config", func(t *testing.T) {
		got := FilterPreverifiedByPruneMode(items, cc, prune.MinimalMode)
		gotNames := namesOf(got)

		// Kept under minimal. Headers stay regardless (small, needed
		// for ancestor lookups). State primary + config always kept.
		// The post-merge tx file at 020000-020500 stays because it's
		// above MinimalPruneDistance from the BlockTip — bug-Z's
		// horizon only drops bodies + transactions below tip - 100K,
		// not headers.
		mustKeep := []string{
			"domain/v1.0-accounts.0-1024.kv",
			"domain/v1.0-storage.0-1024.kv",
			"domain/v1.0-commitment.0-1024.kv",
			"v1.0-000000-000500-headers.seg",
			"v1.0-020000-020500-headers.seg",
			"v1.0-020000-020500-bodies.seg",
			"v1.0-020000-020500-transactions.seg",
			"salt-state.txt",
			"erigondb.toml",
		}
		for _, name := range mustKeep {
			require.Contains(t, gotNames, name,
				"minimal must keep %s — it's state primary / blocks / config", name)
		}

		// Dropped under minimal (bug-N regression sentinel — these are
		// the ~1.3 TB of mainnet state history + ~150 GB of caplin
		// archive that filled the disk):
		mustDrop := []string{
			"history/v1.0-accountsHistory.0-1024.v",
			"history/v1.0-storageHistory.0-1024.v",
			"idx/v1.0-accountsIdx.0-1024.ef",
			"idx/v1.0-logAddrIdx.0-1024.ef",
			"accessor/v1.0-history.0-1024.vi",
			"caplin/v1.1-000000-000010-beaconblocks.seg",
			// Bug X: top-level CL data also drops under non-archive
			// modes — substring match, not just caplin/ prefix.
			"v1.1-012090-012100-blobsidecars.seg",
			"v1.1-012090-012100-beaconblocks.seg",
			// Bug AB: blocksidecars.idx (BlobSidecarSlot accessor
			// index, K-not-B internal naming) is CL data too.
			"v1.1-012090-012100-blocksidecars.idx",
			// Bug Z: bodies + transactions below MinimalPruneDistance
			// horizon are dropped at bootstrap. With BlockTip ≈ 20.5M
			// and MinimalPruneDistance = 100K, the horizon ≈ 20.4M;
			// the 0-500K pre-merge bodies + transactions land well
			// below it. Headers stay regardless. See
			// TestFilterPreverifiedByPruneMode_BugZ for the full set.
			"v1.0-000000-000500-bodies.seg",
			"v1.0-000000-000500-transactions.seg",
		}
		for _, name := range mustDrop {
			require.NotContains(t, gotNames, name,
				"minimal must drop %s — state history (idx/, history/, accessor/) and caplin archive are not part of the minimal-mode publish set", name)
		}
	})

	t.Run("full mode drops state history AND pre-merge transactions", func(t *testing.T) {
		got := FilterPreverifiedByPruneMode(items, cc, prune.FullMode)
		gotNames := namesOf(got)

		// Full has History.Enabled() == true (DefaultPruneDistance) so
		// state-history drops. AND Full has Blocks == DefaultBlocksPruneMode,
		// triggering pre-merge transaction filtering via the existing
		// isTransactionsSegmentExpired predicate.
		require.NotContains(t, gotNames, "history/v1.0-accountsHistory.0-1024.v")
		require.NotContains(t, gotNames, "idx/v1.0-accountsIdx.0-1024.ef")
		require.NotContains(t, gotNames, "accessor/v1.0-history.0-1024.vi")
		require.NotContains(t, gotNames, "v1.0-000000-000500-transactions.seg",
			"full mode drops pre-merge transactions (this is the Blocks == DefaultBlocksPruneMode + IsPreMerge branch)")
		// Post-merge transactions kept.
		require.Contains(t, gotNames, "v1.0-020000-020500-transactions.seg")
	})

	t.Run("blocks mode drops state history + caplin; keeps all transactions", func(t *testing.T) {
		got := FilterPreverifiedByPruneMode(items, cc, prune.BlocksMode)
		gotNames := namesOf(got)
		require.NotContains(t, gotNames, "history/v1.0-accountsHistory.0-1024.v")
		require.NotContains(t, gotNames, "caplin/v1.1-000000-000010-beaconblocks.seg",
			"every non-archive mode drops caplin/ — coupled to prune.History.Enabled()")
		require.NotContains(t, gotNames, "v1.1-012090-012100-blobsidecars.seg",
			"every non-archive mode drops top-level blobsidecars (bug X)")
		require.NotContains(t, gotNames, "v1.1-012090-012100-beaconblocks.seg",
			"every non-archive mode drops top-level beaconblocks (bug X)")
		// Blocks mode has Blocks=KeepAllBlocksPruneMode, which is NOT
		// DefaultBlocksPruneMode, so pre-merge tx filter is a no-op.
		require.Contains(t, gotNames, "v1.0-000000-000500-transactions.seg")
		require.Contains(t, gotNames, "v1.0-020000-020500-transactions.seg")
	})

	t.Run("uninitialised mode is a defensive no-op pass-through", func(t *testing.T) {
		var zero prune.Mode // Initialised == false
		got := FilterPreverifiedByPruneMode(items, cc, zero)
		require.Len(t, got, len(items),
			"uninitialised mode must not silently behave as archive (or anything else) — callers must pass an initialised mode")
	})
}

func namesOf(items snapcfg.PreverifiedItems) []string {
	names := make([]string, len(items))
	for i, p := range items {
		names[i] = p.Name
	}
	return names
}

// TestFilterIsSubsetOfArchive pins the monotonicity invariant the
// bootstrap-side filter shares with SyncSnapshots' inline filter:
// no mode ever produces a larger kept set than archive (the no-op
// case). A regression that synthesizes entries — for instance a
// future "merge two adjacent items into one" optimisation — would
// trip this immediately. Caught here instead of in the live publisher.
//
// Also catches accidental rule inversions: if someone flips a
// `continue` check the wrong way, a prune mode could end up keeping
// MORE than archive, which is nonsensical.
func TestFilterIsSubsetOfArchive(t *testing.T) {
	t.Parallel()

	const sampleHash = "0123456789abcdef0123456789abcdef01234567"
	items := snapcfg.PreverifiedItems{
		preverified.Item{Name: "domain/v1.0-accounts.0-1024.kv", Hash: sampleHash},
		preverified.Item{Name: "history/v1.0-accountsHistory.0-1024.v", Hash: sampleHash},
		preverified.Item{Name: "idx/v1.0-accountsIdx.0-1024.ef", Hash: sampleHash},
		preverified.Item{Name: "accessor/v1.0-history.0-1024.vi", Hash: sampleHash},
		preverified.Item{Name: "v1.0-000000-000500-headers.seg", Hash: sampleHash},
		preverified.Item{Name: "v1.0-000000-000500-bodies.seg", Hash: sampleHash},
		preverified.Item{Name: "v1.0-000000-000500-transactions.seg", Hash: sampleHash},
		preverified.Item{Name: "v1.0-020000-020500-transactions.seg", Hash: sampleHash},
		preverified.Item{Name: "caplin/v1.1-000000-000010-beaconblocks.seg", Hash: sampleHash},
		preverified.Item{Name: "v1.1-012090-012100-blobsidecars.seg", Hash: sampleHash},
		preverified.Item{Name: "v1.1-012090-012100-beaconblocks.seg", Hash: sampleHash},
		preverified.Item{Name: "salt-state.txt", Hash: sampleHash},
		preverified.Item{Name: "erigondb.toml", Hash: sampleHash},
	}
	mergeHeight := uint64(15_000_000)
	cc := &chain.Config{MergeHeight: &mergeHeight}

	archive := FilterPreverifiedByPruneMode(items, cc, prune.ArchiveMode)
	archiveSet := make(map[string]struct{}, len(archive))
	for _, p := range archive {
		archiveSet[p.Name] = struct{}{}
	}

	for _, mode := range []struct {
		name string
		m    prune.Mode
	}{
		{"full", prune.FullMode},
		{"blocks", prune.BlocksMode},
		{"minimal", prune.MinimalMode},
	} {
		t.Run(mode.name+" is subset of archive", func(t *testing.T) {
			got := FilterPreverifiedByPruneMode(items, cc, mode.m)
			require.LessOrEqual(t, len(got), len(archive),
				"%s mode must never keep more entries than archive", mode.name)
			for _, p := range got {
				_, inArchive := archiveSet[p.Name]
				require.Truef(t, inArchive,
					"%s mode kept %q but archive dropped it — this means a non-archive mode is producing entries archive doesn't, which is nonsensical (modes only restrict, never relax)",
					mode.name, p.Name)
			}
		})
	}
}

// TestFilterPreverifiedByPruneMode_BugZ pins the bug-Z behaviour:
// under modes that prune block data with a finite distance (minimal),
// transactions + bodies below the prune horizon (block_tip - 100K)
// are dropped at bootstrap. Headers always kept regardless of mode.
// Archive / full / blocks modes are unaffected — their Blocks.PruneTo
// returns 0 (no horizon).
func TestFilterPreverifiedByPruneMode_BugZ(t *testing.T) {
	t.Parallel()

	// Synthetic manifest with headers/bodies/transactions across a
	// range simulating a chain at block_tip ≈ 25M (mainnet-ish).
	// Headers/bodies/transactions all extend to the same range so
	// DeriveManifestTips's min-of-maxes gives a clean block_tip.
	items := snapcfg.PreverifiedItems{}
	for _, segRange := range []struct{ from, to uint64 }{
		{0, 1000},
		{1000, 5000},
		{5000, 10000},
		{10000, 20000},
		{20000, 24000},
		{24000, 24500},
		{24500, 24900},
		{24900, 25000},
		{25000, 25069},
	} {
		ranges := []string{
			fmt.Sprintf("v1.1-%06d-%06d-headers.seg", segRange.from, segRange.to),
			fmt.Sprintf("v1.1-%06d-%06d-bodies.seg", segRange.from, segRange.to),
			fmt.Sprintf("v1.1-%06d-%06d-transactions.seg", segRange.from, segRange.to),
		}
		for _, name := range ranges {
			items = append(items, preverified.Item{Name: name, Hash: "01"})
		}
	}
	// Plus state-domain entries (always kept regardless of horizon).
	items = append(items,
		preverified.Item{Name: "domain/v2.0-accounts.0-8192.kv", Hash: "01"},
		preverified.Item{Name: "domain/v2.0-commitment.0-8192.kv", Hash: "01"},
	)

	cc := &chain.Config{} // empty — MergeHeight unset, pre-merge tx filter is a no-op

	t.Run("minimal mode drops bodies/transactions below tip-100K", func(t *testing.T) {
		got := FilterPreverifiedByPruneMode(items, cc, prune.MinimalMode)
		gotNames := namesOf(got)

		// block_tip = 25069*1000 - 1 = 25068999
		// horizon  = 25068999 - 100_000 = 24968999
		// Files with To*1000 <= 24968999 (i.e. range To <= 24968) drop.
		// Concrete: bodies/transactions for ranges 000000-001000 (To=1000*1000=1M ≤ horizon),
		// 001000-005000, 005000-010000, 010000-020000, 020000-024000, 024000-024500,
		// 024500-024900 are all below horizon — DROPPED.
		// Range 024900-025000 (To=25000*1000=25M > horizon=24.97M) is KEPT.
		// Range 025000-025069 (To=25.069M > horizon) is KEPT.
		require.NotContains(t, gotNames, "v1.1-000000-001000-bodies.seg",
			"pre-horizon bodies dropped")
		require.NotContains(t, gotNames, "v1.1-000000-001000-transactions.seg",
			"pre-horizon transactions dropped")
		require.NotContains(t, gotNames, "v1.1-020000-024000-transactions.seg",
			"transactions just below horizon dropped")
		require.Contains(t, gotNames, "v1.1-024900-025000-bodies.seg",
			"post-horizon bodies kept")
		require.Contains(t, gotNames, "v1.1-025000-025069-transactions.seg",
			"post-horizon transactions kept (the recent window)")

		// Headers always kept regardless of horizon — needed for
		// ancestor/fork-choice across full chain.
		require.Contains(t, gotNames, "v1.1-000000-001000-headers.seg",
			"headers always kept under minimal mode (full chain needed for ancestor lookups)")
		require.Contains(t, gotNames, "v1.1-025000-025069-headers.seg",
			"recent headers kept")

		// State-domain entries unaffected (different filter logic).
		require.Contains(t, gotNames, "domain/v2.0-commitment.0-8192.kv",
			"state-domain entries unaffected by block-prune logic")
	})

	t.Run("archive mode keeps everything", func(t *testing.T) {
		got := FilterPreverifiedByPruneMode(items, cc, prune.ArchiveMode)
		gotNames := namesOf(got)
		// All transactions kept, including pre-horizon.
		require.Contains(t, gotNames, "v1.1-000000-001000-transactions.seg",
			"archive keeps all transactions — no block pruning")
		require.Contains(t, gotNames, "v1.1-020000-024000-bodies.seg",
			"archive keeps all bodies — no block pruning")
	})

	t.Run("blocks mode keeps everything blocks-wise", func(t *testing.T) {
		got := FilterPreverifiedByPruneMode(items, cc, prune.BlocksMode)
		gotNames := namesOf(got)
		// BlocksMode = KeepAllBlocksPruneMode (Distance(MaxUint64-1))
		// PruneTo returns 0 for that → blockPruneHorizon stays 0 → no drops.
		require.Contains(t, gotNames, "v1.1-000000-001000-transactions.seg",
			"blocks mode keeps all transactions (Blocks=KeepAll)")
	})

	t.Run("full mode keeps everything (Blocks=DefaultBlocksPruneMode)", func(t *testing.T) {
		got := FilterPreverifiedByPruneMode(items, cc, prune.FullMode)
		gotNames := namesOf(got)
		// FullMode.Blocks = DefaultBlocksPruneMode (Distance(MaxUint64))
		// → Enabled() = false → blockPruneHorizon stays 0 → no drops
		// based on block-distance. (pre-merge tx filter is separate.)
		require.Contains(t, gotNames, "v1.1-025000-025069-transactions.seg",
			"full mode block-distance pruning is no-op")
	})
}

// TestFilterPreverifiedByLocalTip_ColdStart pins the bootstrap escape:
// localTip == 0 must be a pass-through so initial-sync works.
func TestFilterPreverifiedByLocalTip_ColdStart(t *testing.T) {
	t.Parallel()
	items := snapcfg.PreverifiedItems{
		preverified.Item{Name: "v1.1-000000-000500-headers.seg", Hash: "h0"},
		preverified.Item{Name: "v1.1-020000-020500-transactions.seg", Hash: "h1"},
	}
	got := filterPreverifiedByLocalTip(items, 0)
	require.Equal(t, items, got, "tip=0 (cold start) must be pass-through")
}

// TestFilterPreverifiedByLocalTip_PostUnwind pins the 2026-06-29 iter-4
// regression: post-mode-B sweep, snapcfg.Preverified.Items still
// contains entries above our local tip (peer-driven SetToml merge).
// SyncSnapshots' reconcile-missing would then re-request those swept
// files. The local-tip gate must reject any entry whose To extends
// past localTip+1.
func TestFilterPreverifiedByLocalTip_PostUnwind(t *testing.T) {
	t.Parallel()
	items := snapcfg.PreverifiedItems{
		// Past localTip — REJECT (we'll produce locally via retire).
		preverified.Item{Name: "v1.1-003040-003050-headers.seg", Hash: "rej-1"},
		preverified.Item{Name: "v1.1-003040-003050-bodies.seg", Hash: "rej-2"},
		preverified.Item{Name: "v1.1-003060-003061-headers.seg", Hash: "rej-3"},
		// Below localTip — ACCEPT (within our local coverage).
		preverified.Item{Name: "v1.1-003000-003010-headers.seg", Hash: "ok-1"},
		preverified.Item{Name: "v1.1-003020-003030-headers.seg", Hash: "ok-2"},
	}
	localTip := uint64(3_047_999)
	got := filterPreverifiedByLocalTip(items, localTip)
	gotNames := namesOf(got)

	for _, name := range []string{
		"v1.1-003040-003050-headers.seg",
		"v1.1-003040-003050-bodies.seg",
		"v1.1-003060-003061-headers.seg",
	} {
		require.NotContains(t, gotNames, name,
			"entry whose To extends past localTip+1 must be rejected: "+name)
	}
	for _, name := range []string{
		"v1.1-003000-003010-headers.seg",
		"v1.1-003020-003030-headers.seg",
	} {
		require.Contains(t, gotNames, name,
			"entry entirely within localTip must be accepted: "+name)
	}
}

// TestFilterPreverifiedByLocalTip_NonBlockPassThrough pins that
// state-domain, history, idx, accessor, meta/salt, and CL entries
// pass through unconditionally regardless of localTip. They have
// their own filtering paths (or none).
func TestFilterPreverifiedByLocalTip_NonBlockPassThrough(t *testing.T) {
	t.Parallel()
	items := snapcfg.PreverifiedItems{
		preverified.Item{Name: "domain/v1.0-accounts.0-1024.kv", Hash: "h-dom"},
		preverified.Item{Name: "history/v1.0-accountsHistory.0-1024.v", Hash: "h-hist"},
		preverified.Item{Name: "idx/v1.0-accountsIdx.0-1024.ef", Hash: "h-idx"},
		preverified.Item{Name: "accessor/v1.0-history.0-1024.vi", Hash: "h-acc"},
		preverified.Item{Name: "salt-state.txt", Hash: "h-salt"},
		preverified.Item{Name: "erigondb.toml", Hash: "h-meta"},
		preverified.Item{Name: "caplin/v1.1-000000-000010-beaconblocks.seg", Hash: "h-cl"},
	}
	got := filterPreverifiedByLocalTip(items, 3_047_999)
	require.Equal(t, items, got, "non-block entries must pass through")
}

// A node that starts with an empty database resumes inside the block its state
// files end in, and replays that block from the state history of the step below
// the frontier. Refusing that one step saves 19MB and costs the node its start.
func TestMinimalKeepsTheHistoryItsFirstBlockReplaysFrom(t *testing.T) {
	t.Parallel()

	mergeHeight := uint64(15_000_000)
	cc := &chain.Config{MergeHeight: &mergeHeight}

	items := snapcfg.PreverifiedItems{
		// Values end at step 407, so commitment puts the frontier there.
		preverified.Item{Name: "domain/v2.0-commitment.406-407.kv", Hash: "0001"},
		preverified.Item{Name: "domain/v2.1-accounts.406-407.kv", Hash: "0002"},
		// The step below the frontier, for the domains the guard reads.
		preverified.Item{Name: "history/v2.1-accounts.406-407.v", Hash: "0003"},
		preverified.Item{Name: "history/v2.0-storage.406-407.v", Hash: "0004"},
		preverified.Item{Name: "history/v2.1-code.406-407.v", Hash: "0005"},
		preverified.Item{Name: "idx/v3.1-accounts.406-407.ef", Hash: "0006"},
		preverified.Item{Name: "idx/v3.0-storage.406-407.ef", Hash: "0007"},
		preverified.Item{Name: "idx/v3.1-code.406-407.ef", Hash: "0008"},
		// Below the frontier: nothing replays from these.
		preverified.Item{Name: "history/v2.1-accounts.400-404.v", Hash: "0009"},
		preverified.Item{Name: "idx/v3.1-accounts.400-404.ef", Hash: "000a"},
		// At the frontier but not read by the resume.
		preverified.Item{Name: "history/v2.1-rcache.406-407.v", Hash: "000b"},
		preverified.Item{Name: "idx/v3.1-commitment.406-407.ef", Hash: "000c"},
	}

	got := namesOf(FilterPreverifiedByPruneMode(items, cc, prune.MinimalMode))

	for _, want := range []string{
		"history/v2.1-accounts.406-407.v",
		"history/v2.0-storage.406-407.v",
		"history/v2.1-code.406-407.v",
		"idx/v3.1-accounts.406-407.ef",
		"idx/v3.0-storage.406-407.ef",
		"idx/v3.1-code.406-407.ef",
	} {
		require.Contains(t, got, want,
			"the first block replays from this step, and a node that cannot replay it cannot start")
	}

	for _, notWant := range []string{
		"history/v2.1-accounts.400-404.v",
		"idx/v3.1-accounts.400-404.ef",
		"history/v2.1-rcache.406-407.v",
		"idx/v3.1-commitment.406-407.ef",
	} {
		require.NotContains(t, got, notWant,
			"a resume reads the step below its frontier for accounts, storage and code, and nothing else")
	}
}
