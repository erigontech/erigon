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

package clparams

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snaptype"
)

func TestResolveRetention(t *testing.T) {
	beaconCfg := MainnetBeaconConfig
	oldest := OldestStoredResult{
		Blocks:   StoredSlot{Slot: 100, Holds: true},
		Sidecars: StoredSlot{Slot: 200, Holds: true},
		States:   StoredSlot{Slot: 300, Holds: true},
	}
	spec := CaplinRetention{Mode: CaplinPruneModeSpec}
	archive := CaplinRetention{Mode: CaplinPruneModeArchive}
	prunedAllBlocks := CaplinRetention{Mode: CaplinPruneModePruned, Blocks: CaplinAllFloor()}
	fixed := CaplinRetention{Mode: CaplinPruneModePruned, Blocks: CaplinSlotFloor(100_000), Sidecars: CaplinSlotFloor(100_000), States: CaplinDistanceFloor(0)}
	laterFixed := CaplinRetention{Mode: CaplinPruneModePruned, Blocks: CaplinSlotFloor(200_000), Sidecars: CaplinSlotFloor(200_000), States: CaplinDistanceFloor(0)}
	tests := []struct {
		name       string
		stored     CaplinRetention
		found      bool
		requested  CaplinRetention
		source     CaplinRetentionSource
		oldest     OldestStoredResult
		want       CaplinRetention
		wantAction CaplinRetentionAction
		wantError  string
	}{
		{name: "first default", requested: spec, source: CaplinRetentionSourceDefault, want: specRetention(t, spec, &beaconCfg), wantAction: CaplinRetentionActionStore},
		{name: "first new flags", requested: archive, source: CaplinRetentionSourceNewFlags, want: specRetention(t, archive, &beaconCfg), wantAction: CaplinRetentionActionStore},
		{name: "first legacy exact", requested: archive, source: CaplinRetentionSourceLegacyExact, want: specRetention(t, archive, &beaconCfg), wantAction: CaplinRetentionActionStore},
		{name: "first legacy inexact with data", requested: spec, source: CaplinRetentionSourceLegacyInexact, oldest: oldest, want: specRetention(t, spec, &beaconCfg), wantAction: CaplinRetentionActionStore},
		{name: "first legacy inexact empty", requested: spec, source: CaplinRetentionSourceLegacyInexact, want: specRetention(t, spec, &beaconCfg), wantAction: CaplinRetentionActionStore},
		{name: "inherit default", stored: archive, found: true, requested: spec, source: CaplinRetentionSourceDefault, want: specRetention(t, archive, &beaconCfg), wantAction: CaplinRetentionActionKeep},
		{name: "inherit legacy inexact", stored: archive, found: true, requested: spec, source: CaplinRetentionSourceLegacyInexact, want: specRetention(t, archive, &beaconCfg), wantAction: CaplinRetentionActionKeep},
		{name: "equal floors", stored: spec, found: true, requested: spec, source: CaplinRetentionSourceNewFlags, want: specRetention(t, spec, &beaconCfg), wantAction: CaplinRetentionActionKeep},
		{name: "toward tip archive to spec", stored: archive, found: true, requested: spec, source: CaplinRetentionSourceNewFlags, want: specRetention(t, spec, &beaconCfg), wantAction: CaplinRetentionActionStore},
		{name: "legacy exact cannot replace stored archive blocks", stored: prunedAllBlocks, found: true, requested: spec, source: CaplinRetentionSourceLegacyExact, want: specRetention(t, prunedAllBlocks, &beaconCfg), wantAction: CaplinRetentionActionKeep},
		{name: "toward tip later fixed slot", stored: fixed, found: true, requested: laterFixed, source: CaplinRetentionSourceNewFlags, want: laterFixed, wantAction: CaplinRetentionActionStore},
		{name: "away from tip spec to archive", stored: spec, found: true, requested: archive, source: CaplinRetentionSourceNewFlags, wantError: "capcli seg regime set"},
		{name: "away from tip fixed slot to all", stored: fixed, found: true, requested: archive, source: CaplinRetentionSourceNewFlags, wantError: "capcli seg regime set"},
		{name: "invalid stored", stored: CaplinRetention{Mode: CaplinPruneMode(99)}, found: true, requested: spec, source: CaplinRetentionSourceDefault, wantError: "invalid caplin prune mode"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, action, err := ResolveRetention(test.stored, test.found, test.requested, test.source, test.oldest, 15_660_000, &beaconCfg, "erigon", "<dir>")
			if test.wantError != "" {
				require.ErrorContains(t, err, test.wantError)
				if test.name != "invalid stored" {
					require.True(t, strings.Contains(err.Error(), "capcli seg regime set"))
				}
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, got)
			require.Equal(t, test.wantAction, action)
		})
	}
}

func specRetention(t *testing.T, retention CaplinRetention, beaconCfg *BeaconChainConfig) CaplinRetention {
	t.Helper()
	normalized, err := retention.Normalize(beaconCfg)
	require.NoError(t, err)
	return normalized
}

func TestHintPreservesFixedSidecar(t *testing.T) {
	cfg := &MainnetBeaconConfig
	target, exact, err := LegacyRetention(CaplinConfig{ArchiveBlocks: true, ArchiveBlobs: true, BlobsArchiveFromSlot: 14_000_000}, cfg)
	require.NoError(t, err)
	require.False(t, exact)
	_, _, err = ResolveRetention(CaplinRetention{Mode: CaplinPruneModeSpec}, true, target, CaplinRetentionSourceNewFlags, OldestStoredResult{}, 15_660_000, cfg, "erigon", "<dir>")
	require.ErrorContains(t, err, "capcli seg regime set")
	_, start, ok := strings.Cut(err.Error(), "; erigon ")
	require.True(t, ok)
	require.Equal(t, "--datadir=<dir>", start)
	set, _, _ := strings.Cut(err.Error(), "; ")
	require.Contains(t, set, fmt.Sprintf("--sidecars=slot:%d", target.Sidecars.Value))
}

func TestHintResetsMissingPrefix(t *testing.T) {
	first := StoredSlot{Slot: 14_000_000, Holds: true}
	_, _, err := ResolveRetention(CaplinRetention{Mode: CaplinPruneModeSpec}, true, CaplinRetention{Mode: CaplinPruneModeArchive}, CaplinRetentionSourceNewFlags, OldestStoredResult{Blocks: first, Sidecars: first, States: first}, 15_660_000, &MainnetBeaconConfig, "erigon", "<dir>")
	require.ErrorContains(t, err, "capcli seg regime set archive")
	if !strings.Contains(err.Error(), "capcli seg reset") {
		t.Fatalf("missing reset: %s", err)
	}
}

func TestResolveStoredInexactKeepsStoredRegime(t *testing.T) {
	oldest := OldestStoredResult{Blocks: StoredSlot{Slot: 14_000_000, Holds: true}}
	stored := CaplinRetention{Mode: CaplinPruneModeSpec}
	target := CaplinRetention{Mode: CaplinPruneModePruned, Blocks: CaplinAllFloor()}
	got, action, err := ResolveRetention(stored, true, target, CaplinRetentionSourceLegacyInexact, oldest, 15_660_000, &MainnetBeaconConfig, "erigon", "<dir>")
	require.NoError(t, err)
	require.Equal(t, CaplinRetentionActionKeep, action)
	require.Equal(t, specRetention(t, stored, &MainnetBeaconConfig), got)
}

func TestResolveNewArchiveRefusesWithCompleteHistory(t *testing.T) {
	cfg := MainnetBeaconConfig
	cfg.GenesisSlot = cfg.SlotsPerEpoch
	genesis := StoredSlot{Slot: cfg.GenesisSlot, Holds: true}
	oldest := OldestStoredResult{
		Blocks:   genesis,
		Sidecars: StoredSlot{Slot: cfg.DenebForkEpoch * cfg.SlotsPerEpoch, Holds: true},
		States:   genesis,
	}
	target := CaplinRetention{Mode: CaplinPruneModeArchive}
	_, action, err := ResolveRetention(CaplinRetention{Mode: CaplinPruneModeSpec}, true, target, CaplinRetentionSourceNewFlags, oldest, 15_660_000, &cfg, "erigon", "<dir>")
	require.ErrorContains(t, err, "caplin retention request moves away")
	require.ErrorContains(t, err, "capcli seg regime set archive")
	require.Equal(t, CaplinRetentionActionRefuse, action)
}

func TestResolveRetentionComparesExactFloors(t *testing.T) {
	stored := CaplinRetention{Mode: CaplinPruneModePruned, Blocks: CaplinSlotFloor(110_100), Sidecars: CaplinSlotFloor(120_000)}
	requested := stored
	requested.Blocks = CaplinSlotFloor(110_099)
	oldest := OldestStoredResult{Blocks: StoredSlot{Slot: stored.Blocks.Value, Holds: true}}
	_, action, err := ResolveRetention(stored, true, requested, CaplinRetentionSourceNewFlags, oldest, 15_660_000, &MainnetBeaconConfig, "erigon", "<dir>")
	require.ErrorContains(t, err, "capcli seg regime set")
	require.Equal(t, CaplinRetentionActionRefuse, action)
}

func TestApplyRetentionKeepsDataColumns(t *testing.T) {
	cfg := &MainnetBeaconConfig
	head := (cfg.FuluForkEpoch + 2*cfg.MinEpochsForDataColumnSidecarsRequests) * cfg.SlotsPerEpoch
	serveFloor := cfg.DataColumnSidecarServeRangeStartSlot(head)
	require.Positive(t, serveFloor)
	for _, tc := range []struct {
		name      string
		retention CaplinRetention
		want      uint64
	}{
		{name: "archive", retention: CaplinRetention{Mode: CaplinPruneModeArchive}},
		{name: "all sidecars", retention: CaplinRetention{Mode: CaplinPruneModePruned, Blocks: CaplinAllFloor(), Sidecars: CaplinAllFloor()}},
		{name: "fixed sidecars", retention: CaplinRetention{Mode: CaplinPruneModePruned, Blocks: CaplinAllFloor(), Sidecars: CaplinSlotFloor(serveFloor - 1)}, want: serveFloor - 1},
		{name: "fixed sidecars within serve window", retention: CaplinRetention{Mode: CaplinPruneModePruned, Blocks: CaplinAllFloor(), Sidecars: CaplinSlotFloor(serveFloor + 1)}, want: serveFloor},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var runtime CaplinConfig
			require.NoError(t, ApplyRetention(tc.retention, cfg, &runtime))
			require.Equal(t, tc.want, runtime.ColumnRetentionFloor(cfg, head))
		})
	}
}

func TestFixedSidecarRetentionClampsToBlobServeWindow(t *testing.T) {
	cfg := &MainnetBeaconConfig
	head := (cfg.DenebForkEpoch + 2*cfg.MinEpochsForBlobSidecarsRequests) * cfg.SlotsPerEpoch
	target := CaplinRetention{Mode: CaplinPruneModePruned, Blocks: CaplinAllFloor(), Sidecars: CaplinSlotFloor(head)}
	floors, err := target.Floors(cfg, head)
	require.NoError(t, err)
	want := cfg.BlobSidecarServeRangeStartSlot(head)
	require.Equal(t, want-want%snaptype.CaplinMergeLimit, floors.Sidecars)
}

func TestEmptyRetentionHintNeedsNoReset(t *testing.T) {
	target := CaplinRetention{Mode: CaplinPruneModeArchive}
	hint := CaplinRetentionHint(target, OldestStoredResult{}, 15_660_000, &MainnetBeaconConfig, "erigon", "<dir>")
	require.Contains(t, hint, "capcli seg regime set archive")
	require.NotContains(t, hint, "capcli seg reset")
}

const resolveLegacyHead = 15_660_000

func TestResolveLegacyFullArchiveMidBackfillKeepsArchiving(t *testing.T) {
	beaconCfg := MainnetBeaconConfig
	legacy := CaplinConfig{ArchiveBlocks: true, ArchiveBlobs: true, ArchiveStates: true}
	requested, exact, err := LegacyRetention(legacy, &beaconCfg)
	require.NoError(t, err)
	require.False(t, exact)
	oldest := OldestStoredResult{
		Blocks:   StoredSlot{Slot: 8_000_000, Holds: true},
		Sidecars: StoredSlot{Slot: 8_626_176, Holds: true},
		States:   StoredSlot{Slot: 0, Holds: true},
	}
	resolved, _, err := ResolveRetention(CaplinRetention{}, false, requested, CaplinRetentionSourceLegacyInexact, oldest, resolveLegacyHead, &beaconCfg, "erigon", "/d")
	require.NoError(t, err)
	cfg := legacy
	require.NoError(t, ApplyRetention(resolved, &beaconCfg, &cfg))
	require.True(t, cfg.ArchiveBlocks, "resolved %s: block backfill stops", resolved)
	require.True(t, cfg.ArchiveStates, "resolved %s: state reconstruction stops", resolved)
}

func TestResolveLegacyBlobsArchiveExistingDatadirKeepsArchiving(t *testing.T) {
	beaconCfg := MainnetBeaconConfig
	legacy := CaplinConfig{ArchiveBlocks: true, ArchiveBlobs: true}
	requested, _, err := LegacyRetention(legacy, &beaconCfg)
	require.NoError(t, err)
	oldest := OldestStoredResult{
		Blocks:   StoredSlot{Slot: 8_000_000, Holds: true},
		Sidecars: StoredSlot{Slot: 9_000_000, Holds: true},
	}
	resolved, _, err := ResolveRetention(CaplinRetention{}, false, requested, CaplinRetentionSourceLegacyInexact, oldest, resolveLegacyHead, &beaconCfg, "erigon", "/d")
	require.NoError(t, err)
	cfg := legacy
	require.NoError(t, ApplyRetention(resolved, &beaconCfg, &cfg))
	require.True(t, cfg.ArchiveBlocks, "resolved %s", resolved)
}

func TestResolveLegacyFullArchiveNoStatesKeepsArchiving(t *testing.T) {
	beaconCfg := MainnetBeaconConfig
	legacy := CaplinConfig{ArchiveBlocks: true, ArchiveBlobs: true, ArchiveStates: true}
	requested, _, err := LegacyRetention(legacy, &beaconCfg)
	require.NoError(t, err)
	oldest := OldestStoredResult{
		Blocks:   StoredSlot{Slot: 8_000_000, Holds: true},
		Sidecars: StoredSlot{Slot: 8_626_176, Holds: true},
	}
	resolved, _, err := ResolveRetention(CaplinRetention{}, false, requested, CaplinRetentionSourceLegacyInexact, oldest, resolveLegacyHead, &beaconCfg, "erigon", "/d")
	require.NoError(t, err)
	cfg := legacy
	require.NoError(t, ApplyRetention(resolved, &beaconCfg, &cfg))
	require.True(t, cfg.ArchiveBlocks && cfg.ArchiveStates, "resolved %s", resolved)
}

func TestResolveLegacyNoPruningExistingDatadirStarts(t *testing.T) {
	beaconCfg := MainnetBeaconConfig
	requested, exact, err := LegacyRetention(CaplinConfig{BlobPruningDisabled: true}, &beaconCfg)
	require.NoError(t, err)
	require.False(t, exact)
	oldest := OldestStoredResult{
		Blocks:   StoredSlot{Slot: 14_600_000, Holds: true},
		Sidecars: StoredSlot{Slot: 8_626_176, Holds: true},
	}
	_, _, err = ResolveRetention(CaplinRetention{}, false, requested, CaplinRetentionSourceLegacyInexact, oldest, resolveLegacyHead, &beaconCfg, "erigon", "/d")
	require.NoError(t, err)
}

func TestResolveLegacyArchiveFlagsOnPrunedDatadirRefused(t *testing.T) {
	beaconCfg := MainnetBeaconConfig
	legacy := CaplinConfig{ArchiveBlocks: true, ArchiveBlobs: true, ArchiveStates: true}
	requested, _, err := LegacyRetention(legacy, &beaconCfg)
	require.NoError(t, err)
	oldest := OldestStoredResult{
		Blocks:   StoredSlot{Slot: 15_100_000, Holds: true},
		Sidecars: StoredSlot{Slot: 15_540_000, Holds: true},
	}
	_, action, err := ResolveRetention(CaplinRetention{}, false, requested, CaplinRetentionSourceLegacyInexact, oldest, resolveLegacyHead, &beaconCfg, "erigon", "/d")
	require.Error(t, err)
	require.Equal(t, CaplinRetentionActionRefuse, action)
	require.Contains(t, err.Error(), "capcli seg reset")
}

func TestResolveLegacyArchiveFlagsMixedBackfillProgressStarts(t *testing.T) {
	beaconCfg := MainnetBeaconConfig
	legacy := CaplinConfig{ArchiveBlocks: true, ArchiveBlobs: true, ArchiveStates: true}
	requested, _, err := LegacyRetention(legacy, &beaconCfg)
	require.NoError(t, err)
	oldest := OldestStoredResult{
		Blocks:   StoredSlot{Slot: 8_000_000, Holds: true},
		Sidecars: StoredSlot{Slot: 15_540_000, Holds: true},
	}
	resolved, _, err := ResolveRetention(CaplinRetention{}, false, requested, CaplinRetentionSourceLegacyInexact, oldest, resolveLegacyHead, &beaconCfg, "erigon", "/d")
	require.NoError(t, err)
	require.Equal(t, CaplinPruneModeArchive, resolved.Mode)
}

func TestResolveLegacyLongColumnWindowStarts(t *testing.T) {
	beaconCfg := MainnetBeaconConfig
	legacy := CaplinConfig{ColumnKeepSlots: 2_000_000}
	requested, _, err := LegacyRetention(legacy, &beaconCfg)
	require.NoError(t, err)
	resolved, _, err := ResolveRetention(CaplinRetention{}, false, requested, CaplinRetentionSourceLegacyInexact, OldestStoredResult{}, resolveLegacyHead, &beaconCfg, "erigon", "/d")
	require.NoError(t, err)
	cfg := legacy
	require.NoError(t, ApplyRetention(resolved, &beaconCfg, &cfg))
	require.EqualValues(t, 2_000_000, cfg.ColumnKeepSlots)
}

func TestHintNamesBuiltInChain(t *testing.T) {
	archive := CaplinRetention{Mode: CaplinPruneModeArchive}
	for _, chain := range []string{"sepolia", "hoodi", "gnosis", "chiado"} {
		cfg := MainnetBeaconConfig
		cfg.ConfigName = chain
		hint := CaplinRetentionHint(archive, OldestStoredResult{}, 15_660_000, &cfg, "erigon", "<dir>")
		require.Equal(t, 2, strings.Count(hint, "--chain="+chain), hint)
	}
	hint := CaplinRetentionHint(archive, OldestStoredResult{}, 15_660_000, &MainnetBeaconConfig, "erigon", "<dir>")
	require.NotContains(t, hint, "--chain")
}
