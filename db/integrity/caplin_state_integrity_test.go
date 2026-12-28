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

package integrity

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/compress"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/node/ethconfig"
)

func writeRootSeg(t *testing.T, dirs datadir.Dirs, table string, from, to uint64, words [][]byte) snaptype.FileInfo {
	t.Helper()
	name := snaptype.BeaconBlocks.FileName(version.ZeroVersion, from, to)
	name = strings.ReplaceAll(name, "beaconblocks", table)
	info, _, ok := snaptype.ParseFileName(dirs.SnapCaplin, name)
	require.True(t, ok)
	c, err := seg.NewCompressor(context.Background(), "test", info.Path, dirs.Tmp, seg.DefaultCfg, log.LvlCrit, log.New())
	require.NoError(t, err)
	defer c.Close()
	for _, w := range words {
		require.NoError(t, c.AddWord(w))
	}
	require.NoError(t, c.Compress())
	return info
}

func TestCheckPtcWindowEpoch(t *testing.T) {
	setup := func(t *testing.T, wordCount int, forkRow []byte) (datadir.Dirs, *clparams.BeaconChainConfig) {
		t.Helper()
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.MkdirAll(dirs.SnapCaplin, 0o755))
		require.NoError(t, os.MkdirAll(dirs.Tmp, 0o755))
		words := make([][]byte, wordCount)
		for slot := 4; slot < wordCount; slot += 4 {
			words[slot] = forkRow
		}
		writeRootSeg(t, dirs, kv.PtcWindowEpochTable, 0, 8, words)
		cfg := clparams.MainnetBeaconConfig
		cfg.SlotsPerEpoch = 4
		cfg.GloasForkEpoch = 1
		return dirs, &cfg
	}

	t.Run("complete", func(t *testing.T) {
		dirs, cfg := setup(t, 8, []byte("compressed-window"))
		require.NoError(t, CheckPtcWindowEpoch(context.Background(), dirs, cfg))
	})

	t.Run("missing post-fork epoch", func(t *testing.T) {
		dirs, cfg := setup(t, 8, nil)
		err := CheckPtcWindowEpoch(context.Background(), dirs, cfg)
		require.Error(t, err)
		require.ErrorContains(t, err, "slot 4")
	})

	t.Run("truncated segment range", func(t *testing.T) {
		dirs, cfg := setup(t, 5, []byte("compressed-window"))
		err := CheckPtcWindowEpoch(context.Background(), dirs, cfg)
		require.Error(t, err)
		require.ErrorContains(t, err, "word count 5, expected 8")
	})

	t.Run("overlong segment range", func(t *testing.T) {
		dirs, cfg := setup(t, 9, []byte("compressed-window"))
		err := CheckPtcWindowEpoch(context.Background(), dirs, cfg)
		require.Error(t, err)
		require.ErrorContains(t, err, "word count 9, expected 8")
	})
}

func TestCheckCaplinStateRoots(t *testing.T) {
	ctx, logger := context.Background(), log.New()

	fullRoots := func() [][]byte {
		root := make([]byte, length.Hash)
		w := make([][]byte, 0, 20)
		for range 20 {
			w = append(w, root)
		}
		return w
	}
	holed := func() [][]byte {
		w := fullRoots()
		w[7] = nil
		return w
	}
	setup := func(t *testing.T) datadir.Dirs {
		t.Helper()
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.MkdirAll(dirs.SnapCaplin, 0o755))
		require.NoError(t, os.MkdirAll(dirs.Tmp, 0o755))
		return dirs
	}

	t.Run("all roots present", func(t *testing.T) {
		dirs := setup(t)
		writeRootSeg(t, dirs, "BlockRoot", 0, 50000, fullRoots())
		writeRootSeg(t, dirs, "StateRoot", 0, 50000, fullRoots())
		require.NoError(t, CheckCaplinStateRoots(ctx, dirs, true, logger))
	})

	t.Run("hole in BlockRoot", func(t *testing.T) {
		dirs := setup(t)
		writeRootSeg(t, dirs, "BlockRoot", 50000, 100000, holed())
		err := CheckCaplinStateRoots(ctx, dirs, true, logger)
		require.Error(t, err)
		require.Contains(t, err.Error(), "BlockRoot")
		require.Contains(t, err.Error(), "invalid root")
	})

	t.Run("hole in StateRoot", func(t *testing.T) {
		dirs := setup(t)
		writeRootSeg(t, dirs, "BlockRoot", 0, 50000, fullRoots())
		writeRootSeg(t, dirs, "StateRoot", 50000, 100000, holed())
		err := CheckCaplinStateRoots(ctx, dirs, true, logger)
		require.Error(t, err)
		require.Contains(t, err.Error(), "StateRoot")
		require.Contains(t, err.Error(), "invalid root")
	})
}

func TestCheckCaplinStateAcceptsValidTables(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	root := make([]byte, length.Hash)
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, [][]byte{root, root, root, root, root, root, root, root})
	sparse := make([][]byte, 8)
	sparse[1], sparse[3], sparse[6] = []byte{1}, []byte{2}, []byte{3}
	writeRootSeg(t, dirs, kv.BalancesDump, 0, 8, sparse)
	cfg := clparams.MainnetBeaconConfig
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.BalancesDump}, true)

	require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New()))
}

func TestCheckCaplinStateRejectsGap(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	writeRootSeg(t, dirs, kv.BlockRoot, 16, 24, stateWords(8, length.Hash))
	cfg := clparams.MainnetBeaconConfig
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, "BlockRoot snapshot segment v1.1-000000016-000000024-BlockRoot.seg is not visible")
}

func TestCheckCaplinStateIgnoresBeaconDataBeyondRootCoverage(t *testing.T) {
	const covered = uint64(8)
	const beaconTo = uint64(12)
	dirs := datadir.New(t.TempDir())
	info := writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, 0, beaconTo, func(uint64) []byte { return nil })
	writeCaplinIntegrityIndex(t, info, dirs.Tmp, 0, map[uint64]uint64{covered + 2: 1})
	writeRootSeg(t, dirs, kv.BlockRoot, 0, covered, stateWords(int(covered), length.Hash))
	writeRootSeg(t, dirs, kv.StateRoot, 0, covered, stateWords(int(covered), length.Hash))
	cfg := clparams.MainnetBeaconConfig
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, true, log.New()))
}

func TestCheckCaplinStateDoesNotUseGenesisForLateBeaconHistory(t *testing.T) {
	const size = snaptype.CaplinMergeLimit
	parent := common.Hash{0xbb}
	for _, tc := range []struct {
		name     string
		boundary common.Hash
		wantErr  bool
	}{
		{"boundary holds the header parent", parent, false},
		{"boundary holds another root", common.Hash{0xcc}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := caplinBlocksIntegrityConfig()
			dirs := datadir.New(t.TempDir())
			block, root := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, size, parent)
			writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, size, 2*size, slotWords{size: encodeBeaconBlockSnapshot(t, block)}.at)
			blockRoots := stateWords(2*size, length.Hash)
			copy(blockRoots[size-1], tc.boundary[:])
			for slot := size; slot < 2*size; slot++ {
				copy(blockRoots[slot], root[:])
			}
			writeRootSeg(t, dirs, kv.BlockRoot, 0, 2*size, blockRoots)
			writeRootSeg(t, dirs, kv.StateRoot, 0, 2*size, stateWords(2*size, length.Hash))
			stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
			beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
			genesis := common.Hash{0xaa}

			err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, &genesis, nil, true, true, log.New())
			if tc.wantErr {
				require.ErrorContains(t, err, "slot 10000: expected parent root")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCheckCaplinStateRejectsConflictingLeadingMissedRoots(t *testing.T) {
	const size = uint64(8)
	cfg := clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, size, func(uint64) []byte { return nil })
	blockRoots := stateWords(int(size), length.Hash)
	for slot := uint64(1); slot < size; slot++ {
		blockRoots[slot][0] = 0xaa
	}
	writeRootSeg(t, dirs, kv.BlockRoot, 0, size, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, size, stateWords(int(size), length.Hash))
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, "consecutive missed slots have different block roots")
}

func TestCheckCaplinStateRootsChecksArchiveFilename(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	info := writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, make([][]byte, 8))
	name := "archive-BlockRoot.seg"
	require.NoError(t, os.Rename(info.Path, filepath.Join(dirs.SnapCaplin, name)))

	err := CheckCaplinStateRoots(t.Context(), dirs, true, log.New())
	require.ErrorContains(t, err, name)
}

func TestCheckCaplinStateRejectsShortSegment(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(7, length.Hash))
	cfg := clparams.MainnetBeaconConfig
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.EqualError(t, err, "CaplinState: v1.1-000000000-000000008-BlockRoot.seg: BlockRoot snapshot segment v1.1-000000000-000000008-BlockRoot.seg: expected 8 words, got 7")
}

func TestCheckCaplinStateRejectsWrongIndexBase(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	info := writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	writeCaplinIntegrityIndex(t, info, dirs.Tmp, 1, nil)
	cfg := clparams.MainnetBeaconConfig
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, false)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, "expected index base 0, got 1")
}

func TestCheckCaplinStateRejectsShortRootWord(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash-1))
	cfg := clparams.MainnetBeaconConfig
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.EqualError(t, err, "CaplinState: v1.1-000000000-000000008-BlockRoot.seg: state table BlockRoot slot 0: expected 32 bytes, got 31")
}

func TestCheckCaplinStateRejectsMalformedSlotDataRow(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	words := stateWords(8, 1)
	raw := []byte{byte(clparams.FuluVersion)}
	raw = binary.BigEndian.AppendUint64(raw, 1)
	words[0] = append(raw, 0)
	writeRootSeg(t, dirs, kv.SlotData, 0, 8, words)
	cfg := clparams.MainnetBeaconConfig
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.SlotData}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, "SlotData")
	require.ErrorContains(t, err, "slot 0")
}

func TestCheckCaplinStateRejectsMalformedEpochDataRow(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	words := stateWords(8, 1)
	raw := binary.LittleEndian.AppendUint64(nil, 1)
	words[0] = append(raw, 0)
	writeRootSeg(t, dirs, kv.EpochData, 0, 8, words)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = math.MaxUint64
	cfg.BellatrixForkEpoch = math.MaxUint64
	cfg.CapellaForkEpoch = math.MaxUint64
	cfg.DenebForkEpoch = math.MaxUint64
	cfg.ElectraForkEpoch = math.MaxUint64
	cfg.FuluForkEpoch = math.MaxUint64
	cfg.GloasForkEpoch = math.MaxUint64
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.EpochData}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, "EpochData")
	require.ErrorContains(t, err, "slot 0")
}

func TestCheckCaplinStateRejectsTrailingRowData(t *testing.T) {
	cfg := denebBlockIntegrityConfig()
	for _, tc := range []struct {
		table     string
		serialize func(io.Writer) error
	}{
		{kv.SlotData, (&state_accessors.SlotData{Version: clparams.DenebVersion, Eth1Data: &cltypes.Eth1Data{}, Fork: &cltypes.Fork{}}).Serialize},
		{kv.EpochData, (&state_accessors.EpochData{Version: clparams.DenebVersion, JustificationBits: &cltypes.JustificationBits{}}).Serialize},
	} {
		t.Run(tc.table, func(t *testing.T) {
			var frame bytes.Buffer
			require.NoError(t, tc.serialize(&frame))
			dirs := datadir.New(t.TempDir())
			words := stateWords(8, 0)
			words[0] = append(frame.Bytes(), 0xff)
			writeRootSeg(t, dirs, tc.table, 0, 8, words)
			snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{tc.table}, true)

			err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
			require.ErrorContains(t, err, "state table "+tc.table+" slot 0: declared payload length")
		})
	}
}

func TestCheckCaplinStateRejectsDifferentEndSlots(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	writeRootSeg(t, dirs, kv.RandaoMixes, 0, 16, stateWords(16, length.Hash))
	cfg := clparams.MainnetBeaconConfig
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.RandaoMixes}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.EqualError(t, err, "CaplinState: table RandaoMixes ends at slot 16, expected BlockRoot to end at slot 8")
}

func TestCheckCaplinStateRejectsTableStartingAfterGenesis(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 8, 16, stateWords(8, length.Hash))
	cfg := clparams.MainnetBeaconConfig
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, "table BlockRoot starts at slot 8, expected slot 0")
}

func TestCheckCaplinStateStartNotRequiredAtZero(t *testing.T) {
	for _, tc := range []struct {
		name    string
		gap     bool
		wantErr string
	}{
		{"starts above slot 0", false, ""},
		{"gap above the start", true, "is not visible"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			writeRootSeg(t, dirs, kv.BlockRoot, 8, 16, stateWords(8, length.Hash))
			if tc.gap {
				writeRootSeg(t, dirs, kv.BlockRoot, 24, 32, stateWords(8, length.Hash))
			}
			cfg := clparams.MainnetBeaconConfig
			snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, true)
			err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, false, true, log.New())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCheckCaplinStateRejectsWrongOrdinalOffset(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	info := writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	writeCaplinIntegrityIndex(t, info, dirs.Tmp, 0, map[uint64]uint64{0: 1})
	cfg := clparams.MainnetBeaconConfig
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, false)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, "index ordinal 0 points to offset 1, word starts at 0")
	require.ErrorContains(t, err, filepath.Base(info.Type.IdxFileName(info.Version, info.From, info.To)))
}

func TestCheckCaplinStateRejectsPresentPtcWindowEpochEndMismatch(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	writeRootSeg(t, dirs, kv.PtcWindowEpochTable, 0, 4, stateWords(4, 1))
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 4
	cfg.GloasForkEpoch = 1
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.PtcWindowEpochTable}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.EqualError(t, err, "CaplinState: table PtcWindowEpoch ends at slot 4, expected BlockRoot to end at slot 8")
}

func TestCheckCaplinStateRejectsEmptyPtcWindowEpochBoundaryWord(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	window := stateWords(8, 1)
	window[4] = nil
	writeRootSeg(t, dirs, kv.PtcWindowEpochTable, 0, 8, window)
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 4
	cfg.GloasForkEpoch = 1
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.PtcWindowEpochTable}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, kv.PtcWindowEpochTable)
	require.ErrorContains(t, err, "slot 4")
}

func TestCheckCaplinStateAllowsMissingPtcWindowEpochBeforeGloas(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 4, stateWords(4, length.Hash))
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 4
	cfg.GloasForkEpoch = 1
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, true)

	require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New()))
}

func TestCheckCaplinStateRejectsMissingPtcWindowEpochAfterGloas(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 4
	cfg.GloasForkEpoch = 1
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.PtcWindowEpochTable}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	require.EqualError(t, err, "CaplinState: table PtcWindowEpoch is missing; expected it to end at slot 8 after Gloas slot 4")
}

func TestCheckCaplinStateRandaoMixesEpochStartRows(t *testing.T) {
	for _, slotsPerEpoch := range []uint64{8, 16} {
		cfg := clparams.MainnetBeaconConfig
		cfg.SlotsPerEpoch = slotsPerEpoch
		to := 2 * slotsPerEpoch
		checkWith := func(t *testing.T, cfg *clparams.BeaconChainConfig, mixes [][]byte) error {
			t.Helper()
			dirs := datadir.New(t.TempDir())
			writeRootSeg(t, dirs, kv.BlockRoot, 0, to, stateWords(int(to), length.Hash))
			writeRootSeg(t, dirs, kv.RandaoMixes, 0, to, mixes)
			snapshots := openCaplinStateSnapshotsWithNames(t, dirs, cfg, []string{kv.BlockRoot, kv.RandaoMixes}, true)
			return CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, cfg, nil, nil, true, true, log.New())
		}
		check := func(t *testing.T, mixes [][]byte) error {
			t.Helper()
			return checkWith(t, &cfg, mixes)
		}
		sparse := func() [][]byte {
			mixes := make([][]byte, to)
			for slot := uint64(0); slot < to; slot += slotsPerEpoch {
				mixes[slot] = make([]byte, length.Hash)
			}
			return mixes
		}

		t.Run("empty words at other slots pass", func(t *testing.T) {
			require.NoError(t, check(t, sparse()))
		})

		t.Run("empty epoch start word is reported", func(t *testing.T) {
			mixes := sparse()
			mixes[slotsPerEpoch] = nil
			err := check(t, mixes)
			require.ErrorContains(t, err, kv.RandaoMixes)
			require.ErrorContains(t, err, fmt.Sprintf("slot %d", slotsPerEpoch))
		})

		t.Run("empty epoch start words before the genesis epoch pass", func(t *testing.T) {
			genesisCfg := cfg
			genesisCfg.GenesisSlot = slotsPerEpoch
			mixes := sparse()
			mixes[0] = nil
			require.NoError(t, checkWith(t, &genesisCfg, mixes))
		})

		for _, genesisSlot := range []uint64{slotsPerEpoch, slotsPerEpoch + 1} {
			t.Run(fmt.Sprintf("genesis slot %d requires its epoch's word", genesisSlot), func(t *testing.T) {
				genesisCfg := cfg
				genesisCfg.GenesisSlot = genesisSlot
				mixes := sparse()
				mixes[slotsPerEpoch] = nil
				err := checkWith(t, &genesisCfg, mixes)
				require.ErrorContains(t, err, kv.RandaoMixes)
				require.ErrorContains(t, err, fmt.Sprintf("slot %d", slotsPerEpoch))
			})
		}
	}
}

func serializedSlotData(t *testing.T, validators uint64) []byte {
	t.Helper()
	row := &state_accessors.SlotData{Version: clparams.Phase0Version, Eth1Data: &cltypes.Eth1Data{}, Fork: &cltypes.Fork{}, ValidatorLength: validators}
	var buf bytes.Buffer
	require.NoError(t, row.Serialize(&buf))
	return buf.Bytes()
}

func TestCheckCaplinStateEffectiveBalanceRequiredRows(t *testing.T) {
	// blocks maps a slot to the validator count of its block; rows lists the slots with a ValidatorEffectiveBalance row.
	check := func(t *testing.T, slotsPerEpoch uint64, files [][2]uint64, blocks map[uint64]uint64, rows []uint64, names ...string) error {
		t.Helper()
		cfg := clparams.MainnetBeaconConfig
		cfg.SlotsPerEpoch = slotsPerEpoch
		dirs := datadir.New(t.TempDir())
		for _, file := range files {
			slotData := make([][]byte, file[1]-file[0])
			effectiveBalances := make([][]byte, file[1]-file[0])
			for slot, validators := range blocks {
				if slot >= file[0] && slot < file[1] {
					slotData[slot-file[0]] = serializedSlotData(t, validators)
				}
			}
			for _, slot := range rows {
				if slot >= file[0] && slot < file[1] {
					effectiveBalances[slot-file[0]] = []byte{1}
				}
			}
			writeRootSeg(t, dirs, kv.SlotData, file[0], file[1], slotData)
			writeRootSeg(t, dirs, kv.ValidatorEffectiveBalance, file[0], file[1], effectiveBalances)
		}
		snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, names, true)
		return CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, true, log.New())
	}
	both := []string{kv.SlotData, kv.ValidatorEffectiveBalance}
	one := [][2]uint64{{0, 8}}
	two := [][2]uint64{{0, 8}, {8, 16}}

	t.Run("missing row at an epoch crossing is reported", func(t *testing.T) {
		err := check(t, 4, one, map[uint64]uint64{3: 10, 4: 10}, nil, both...)
		require.ErrorContains(t, err, kv.ValidatorEffectiveBalance)
		require.ErrorContains(t, err, "000000000-000000008")
		require.ErrorContains(t, err, "slot 4")
	})
	t.Run("missing row at a validator count change is reported", func(t *testing.T) {
		err := check(t, 16, one, map[uint64]uint64{0: 10, 3: 10, 5: 11}, nil, both...)
		require.ErrorContains(t, err, kv.ValidatorEffectiveBalance)
		require.ErrorContains(t, err, "slot 5")
	})
	t.Run("missing row after a file boundary is reported", func(t *testing.T) {
		err := check(t, 16, two, map[uint64]uint64{0: 10, 7: 10, 8: 11}, nil, both...)
		require.ErrorContains(t, err, kv.ValidatorEffectiveBalance)
		require.ErrorContains(t, err, "000000008-000000016")
		require.ErrorContains(t, err, "slot 8")
	})
	t.Run("complete sparse rows pass", func(t *testing.T) {
		require.NoError(t, check(t, 16, two, map[uint64]uint64{0: 10, 3: 10, 5: 11, 7: 11, 8: 12}, []uint64{5, 8}, both...))
	})
	t.Run("absent SlotData gives no report", func(t *testing.T) {
		require.NoError(t, check(t, 4, one, map[uint64]uint64{3: 10, 4: 10}, nil, kv.ValidatorEffectiveBalance))
	})
}

func TestCheckCaplinStateRejectsMissingRequiredTable(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = math.MaxUint64
	snapshots := openAllCaplinStateSnapshots(t, dirs, &cfg, true)

	logger, logs := caplinTestLogger()
	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, false, logger)
	require.ErrorContains(t, err, "table ValidatorEffectiveBalance is missing")
	require.Contains(t, logs.String(), "table StateRoot is missing")
}

func TestCheckCaplinStateReportsRootMismatchBeforeUnreadableBlock(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = math.MaxUint64
	dirs := datadir.New(t.TempDir())
	block0, root0 := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 0, common.Hash{})
	block2, root2 := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 2, root0)
	words := map[uint64][]byte{
		0: encodeBeaconBlockSnapshot(t, block0),
		2: encodeBeaconBlockSnapshot(t, block2),
		5: {1},
	}
	blockRoots := stateWords(8, length.Hash)
	for slot := range blockRoots {
		root := root0
		if slot >= 2 {
			root = root2
		}
		copy(blockRoots[slot], root[:])
	}
	stateRoots := stateWords(8, length.Hash)
	stateRoots[2][0] = 0xaa
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 8, func(slot uint64) []byte { return words[slot] })
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 8, stateRoots)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	logger, logs := caplinTestLogger()

	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, &root0, nil, true, false, logger)
	require.ErrorContains(t, err, "slot 2: expected state root")
	require.Contains(t, logs.String(), "slot 2: expected state root")
}

func TestCheckCaplinStateReportsUnreadableWordBeforeLeadingRoots(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	cfg := denebBlockIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	block, root := newCaplinIntegrityBlock(t, &cfg, clparams.DenebVersion, 0, common.Hash{})
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, slotWords{0: encodeBeaconBlockSnapshot(t, block)}.at)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(slot uint64) []byte {
		switch slot {
		case limit:
		case limit + 1:
			return nil
		case limit + 2:
			return []byte{1}
		}
		return nil
	})
	blockRoots := stateWords(2*limit, length.Hash)
	for slot := range blockRoots {
		copy(blockRoots[slot], root[:])
	}
	blockRoots[limit][0] = 0xaa
	blockRoots[limit+1][0] = 0xaa
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 2*limit, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 2*limit, stateWords(2*limit, length.Hash))
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	logger, logs := caplinTestLogger()
	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, &root, nil, true, false, logger)
	require.ErrorContains(t, err, "slot 10002: read block header")
	require.Contains(t, logs.String(), "slot 10000-10001: expected block root")
}

func TestCheckCaplinStateDropsPendingRootsAfterUnreadableBeacon(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 4, slotWords{1: []byte{1}}.at)
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 4, common.Hash{})
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 4, 8, slotWords{4: encodeBeaconBlockSnapshot(t, block)}.at)
	blockRoots := stateWords(8, length.Hash)
	blockRoots[0][0] = 0xaa
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 8, stateWords(8, length.Hash))
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	logger, logs := caplinTestLogger()
	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, false, logger)
	require.ErrorContains(t, err, "slot 1: read block header")
	require.NotContains(t, logs.String(), "slot 0: expected block root")
}

func TestCheckCaplinStateKeepsHeaderChainOverUnreadableRootFiles(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = math.MaxUint64
	dirs := datadir.New(t.TempDir())
	block0, root0 := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 0, common.Hash{})
	block2, root2 := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 2, root0)
	block5, root5 := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 5, root2)
	words := make([][]byte, 8)
	words[0], words[2], words[5] = encodeBeaconBlockSnapshot(t, block0), encodeBeaconBlockSnapshot(t, block2), encodeBeaconBlockSnapshot(t, block5)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 8, func(slot uint64) []byte { return words[slot] })
	blockRoots := stateWords(8, length.Hash)
	copy(blockRoots[0], root0[:])
	copy(blockRoots[1], root0[:])
	copy(blockRoots[2], root2[:])
	copy(blockRoots[3], root2[:])
	copy(blockRoots[4], root2[:])
	for slot := 5; slot < 8; slot++ {
		copy(blockRoots[slot], root5[:])
	}
	blockRoots[2] = make([]byte, length.Hash-1)
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 2, blockRoots[:2])
	writeRootSeg(t, dirs, kv.BlockRoot, 2, 4, blockRoots[2:4])
	writeRootSeg(t, dirs, kv.BlockRoot, 4, 8, blockRoots[4:])
	stateRoots := stateWords(8, length.Hash)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 2, stateRoots[:2])
	writeRootSeg(t, dirs, kv.StateRoot, 2, 4, [][]byte{make([]byte, length.Hash-1), stateRoots[3]})
	writeRootSeg(t, dirs, kv.StateRoot, 4, 8, stateRoots[4:])
	state := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	beacon := openReviewBeaconSnapshots(t, dirs, &cfg)
	logger, logs := caplinTestLogger()

	err := CheckCaplinStateWithBlocks(t.Context(), state, beacon, &cfg, nil, nil, true, false, logger)
	require.ErrorContains(t, err, "expected 32 bytes, got 31")
	require.NotContains(t, logs.String(), "expected parent root")
}

func TestCheckCaplinStateReportsEarlierRootFileAfterLaterFailure(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 8, func(uint64) []byte { return nil })
	firstRoots := stateWords(4, length.Hash)
	secondRoots := stateWords(4, length.Hash)
	secondRoots[0] = make([]byte, length.Hash-1)
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 4, firstRoots)
	writeRootSeg(t, dirs, kv.BlockRoot, 4, 8, secondRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 8, stateWords(8, length.Hash))
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	genesisRoot := common.Hash{0xaa}
	logger, logs := caplinTestLogger()
	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, &genesisRoot, nil, true, false, logger)
	require.ErrorContains(t, err, "expected 32 bytes, got 31")
	require.Contains(t, logs.String(), "slot 0-3: expected block root")
}

func TestCheckCaplinStateDoesNotUseGenesisBeforeSelectedWalk(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	first, previousRoot := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	second, selectedRoot := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 4, previousRoot)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 4, slotWords{0: encodeBeaconBlockSnapshot(t, first)}.at)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 4, 8, slotWords{4: encodeBeaconBlockSnapshot(t, second)}.at)
	blockRoots := stateWords(2, length.Hash)
	stateRoots := stateWords(2, length.Hash)
	copy(blockRoots[0], selectedRoot[:])
	copy(blockRoots[1], selectedRoot[:])
	writeRootSeg(t, dirs, kv.BlockRoot, 6, 8, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 6, 8, stateRoots)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	genesisRoot := common.Hash{0xaa}
	logger, logs := caplinTestLogger()
	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, &genesisRoot, nil, true, false, logger)
	require.ErrorContains(t, err, "starts at slot 6")
	require.NotContains(t, logs.String(), "expected parent root")
}

func TestCheckCaplinStateAuthenticatesPredecessorInsideBeaconSegment(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = math.MaxUint64
	genesis := common.Hash{0xaa}
	for _, tc := range []struct {
		name       string
		parentRoot common.Hash
		wantErr    bool
	}{
		{"parent of the preceding header", common.Hash{}, false},
		{"wrong parent", common.Hash{0xbb}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			block1, root1 := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 1, genesis)
			parent := root1
			if tc.wantErr {
				parent = tc.parentRoot
			}
			block5, root5 := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 5, parent)
			words := make([][]byte, 8)
			words[1], words[5] = encodeBeaconBlockSnapshot(t, block1), encodeBeaconBlockSnapshot(t, block5)
			writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 8, func(slot uint64) []byte { return words[slot] })
			blockRoots := stateWords(4, length.Hash)
			copy(blockRoots[0], root1[:])
			copy(blockRoots[1], root5[:])
			copy(blockRoots[2], root5[:])
			copy(blockRoots[3], root5[:])
			writeRootSeg(t, dirs, kv.BlockRoot, 4, 8, blockRoots)
			writeRootSeg(t, dirs, kv.StateRoot, 4, 8, stateWords(4, length.Hash))
			state := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
			beacon := openReviewBeaconSnapshots(t, dirs, &cfg)
			logger, logs := caplinTestLogger()
			err := CheckCaplinStateWithBlocks(t.Context(), state, beacon, &cfg, &genesis, nil, true, false, logger)
			require.ErrorContains(t, err, "starts at slot 4")
			if tc.wantErr {
				require.Contains(t, logs.String(), "slot 5: expected parent root")
			} else {
				require.NotContains(t, logs.String(), "expected parent root")
				require.NotContains(t, logs.String(), "expected block root")
			}
		})
	}
}

func TestCheckCaplinStateChecksLeadingMissedRootAfterLateBeaconStart(t *testing.T) {
	const size = snaptype.CaplinMergeLimit
	for _, tc := range []struct {
		name    string
		leading common.Hash
		wantErr bool
	}{
		{"correct", common.Hash{0xbb}, false},
		{"wrong", common.Hash{0xcc}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := caplinBlocksIntegrityConfig()
			dirs := datadir.New(t.TempDir())
			parent := common.Hash{0xbb}
			block, root := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, size+1, parent)
			writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, size, 2*size, slotWords{size + 1: encodeBeaconBlockSnapshot(t, block)}.at)
			blockRoots := stateWords(2*size, length.Hash)
			copy(blockRoots[size-1], parent[:])
			copy(blockRoots[size], tc.leading[:])
			for slot := size + 1; slot < 2*size; slot++ {
				copy(blockRoots[slot], root[:])
			}
			writeRootSeg(t, dirs, kv.BlockRoot, 0, 2*size, blockRoots)
			writeRootSeg(t, dirs, kv.StateRoot, 0, 2*size, stateWords(2*size, length.Hash))
			stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
			beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
			err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, true, log.New())
			if tc.wantErr {
				require.Error(t, err, "wrong BlockRoot at missed slot %d must fail", size)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCheckCaplinStateReportsLeadingMissedRootAtItsSlot(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	parent := common.Hash{0xbb}
	block, root := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 2, parent)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 4, slotWords{2: encodeBeaconBlockSnapshot(t, block)}.at)
	firstRoot := common.Hash{0xcc}
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 1, [][]byte{firstRoot[:]})
	blockRoots := stateWords(3, length.Hash)
	copy(blockRoots[0], parent[:])
	copy(blockRoots[1], root[:])
	copy(blockRoots[2], root[:])
	writeRootSeg(t, dirs, kv.BlockRoot, 1, 4, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 4, stateWords(4, length.Hash))
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, "slot 0: expected block root")
}

func TestCheckCaplinStateStopsAfterShortRootWord(t *testing.T) {
	cfg := denebBlockIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	block0, root0 := newCaplinIntegrityBlock(t, &cfg, clparams.DenebVersion, 0, common.Hash{})
	block2, root2 := newCaplinIntegrityBlock(t, &cfg, clparams.DenebVersion, 2, root0)
	words := map[uint64][]byte{0: encodeBeaconBlockSnapshot(t, block0), 2: encodeBeaconBlockSnapshot(t, block2)}
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 4, func(slot uint64) []byte { return words[slot] })
	blockRoots := stateWords(4, length.Hash)
	stateRoots := stateWords(4, length.Hash)
	copy(blockRoots[0], root0[:])
	copy(blockRoots[1], root0[:])
	copy(blockRoots[2], root2[:])
	copy(blockRoots[3], root2[:])
	stateRoots[1] = make([]byte, length.Hash-1)
	stateRoots[2][0] = 0xaa
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 4, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 4, stateRoots)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	logger := log.New()
	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, &root0, nil, true, false, logger)
	require.ErrorContains(t, err, "StateRoot slot 1: expected 32 bytes, got 31")
}

func TestCheckCaplinStateIgnoresBlocksBeyondRootCoverage(t *testing.T) {
	cfg := denebBlockIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 12, slotWords{10: []byte{1}}.at)
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	writeRootSeg(t, dirs, kv.StateRoot, 0, 8, stateWords(8, length.Hash))
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, true, log.New()))
}

func TestCheckCaplinStateFailFastReportsFirstMismatch(t *testing.T) {
	previousProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previousProcs)
	const size = snaptype.CaplinMergeLimit
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = math.MaxUint64
	cfg.BellatrixForkEpoch = math.MaxUint64
	cfg.CapellaForkEpoch = math.MaxUint64
	cfg.DenebForkEpoch = math.MaxUint64
	cfg.ElectraForkEpoch = math.MaxUint64
	cfg.FuluForkEpoch = math.MaxUint64
	cfg.GloasForkEpoch = math.MaxUint64
	dirs := datadir.New(t.TempDir())
	block, root := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 0, common.Hash{})
	blockNext, rootNext := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, size, common.Hash{})
	wrongBodyRoot := common.Hash{0x01}
	wrongHeader := *block.SignedBeaconBlockHeader().Header
	wrongHeader.BodyRoot = wrongBodyRoot
	wrongHeaderRootValue, err := wrongHeader.HashSSZ()
	require.NoError(t, err)
	wrongHeaderRoot := common.Hash(wrongHeaderRootValue)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, size, slotWords{0: encodeBeaconBlockSnapshotWithBodyRoot(t, block, wrongBodyRoot)}.at)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, size, 2*size, slotWords{size: encodeBeaconBlockSnapshot(t, blockNext), 2*size - 1: []byte{1}}.at)
	blockRoots := stateWords(2*size, length.Hash)
	for slot := range blockRoots {
		blockRoot := root
		if slot == 0 {
			blockRoot = wrongHeaderRoot
		}
		if slot >= size {
			blockRoot = rootNext
		}
		copy(blockRoots[slot], blockRoot[:])
	}
	stateRoots := stateWords(2*size, length.Hash)
	stateRoots[0][0] = 0xaa
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 2*size, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 2*size, stateRoots)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	err = CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, "v1.1-000000-000020-StateRoot.seg slot 0: expected state root")
	require.NotErrorIs(t, err, context.Canceled)
}

func TestCheckCaplinStateFailFastReportsLaterSegmentFailure(t *testing.T) {
	previousProcs := runtime.GOMAXPROCS(3)
	t.Cleanup(func() { runtime.GOMAXPROCS(previousProcs) })
	const size = snaptype.CaplinMergeLimit
	cfg := denebBlockIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, size, slotWords{}.at)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, size, 2*size, slotWords{size: []byte{1}}.at)
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 2*size, stateWords(2*size, length.Hash))
	writeRootSeg(t, dirs, kv.StateRoot, 0, 2*size, stateWords(2*size, length.Hash))
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, "slot 10000: read block header")
	require.NotErrorIs(t, err, context.Canceled)
}

func TestCheckCaplinStateStopsOnCanceledContext(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	cfg := clparams.MainnetBeaconConfig
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, true)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, CheckCaplinStateWithBlocks(ctx, snapshots, nil, &cfg, nil, nil, true, false, log.New()), context.Canceled)
}

func TestCheckCaplinStateContinuesAfterBadRootSegment(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = math.MaxUint64
	dirs := datadir.New(t.TempDir())
	block, root := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 8, common.Hash{})
	blockWords := make([][]byte, 16)
	blockWords[8] = encodeBeaconBlockSnapshot(t, block)
	blockRoots := stateWords(16, length.Hash)
	copy(blockRoots[8], root[:])
	stateRoots := stateWords(16, length.Hash)
	stateRoots[0] = make([]byte, length.Hash-1)
	stateRoots[8][0] = 0xaa
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 16, func(slot uint64) []byte { return blockWords[slot] })
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 16, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 8, stateRoots[:8])
	writeRootSeg(t, dirs, kv.StateRoot, 8, 16, stateRoots[8:])
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	logger, logs := caplinTestLogger()

	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, false, logger)
	require.ErrorContains(t, err, "StateRoot slot 0: expected 32 bytes, got 31")
	require.Contains(t, logs.String(), "slot 8: expected state root")
}

func TestCheckCaplinStateRejectsConflictingLeadingMissedRootRun(t *testing.T) {
	const size = snaptype.CaplinMergeLimit
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = math.MaxUint64
	dirs := datadir.New(t.TempDir())
	firstBlock, previousRoot := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 0, common.Hash{})
	secondBlock, secondRoot := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, size+3, previousRoot)
	words := make([][]byte, 2*size)
	words[0] = encodeBeaconBlockSnapshot(t, firstBlock)
	words[size+3] = encodeBeaconBlockSnapshot(t, secondBlock)
	blockRoots := stateWords(2*size, length.Hash)
	for slot := range blockRoots {
		root := previousRoot
		if slot >= size && slot != size+1 && slot < size+3 {
			root = common.Hash{0xaa}
		}
		if slot >= size+3 {
			copy(blockRoots[slot], secondRoot[:])
			continue
		}
		copy(blockRoots[slot], root[:])
	}
	stateRoots := stateWords(2*size, length.Hash)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, size, func(slot uint64) []byte { return words[slot] })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, size, 2*size, func(slot uint64) []byte { return words[slot] })
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 2*size, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 2*size, stateRoots)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	logger := log.New()

	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, &previousRoot, nil, true, false, logger)
	require.ErrorContains(t, err, "slot 10000: expected block root")
}

func TestCheckCaplinStateDoesNotReopenTruncatedPtcWindowEpoch(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	info := writeRootSeg(t, dirs, kv.PtcWindowEpochTable, 0, 8, stateWords(8, 1))
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), info, 1, dirs.Tmp, &background.Progress{}, log.LvlCrit, log.New()))
	stat, err := os.Stat(info.Path)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(info.Path, stat.Size()-1))
	cfg := clparams.MainnetBeaconConfig
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.PtcWindowEpochTable}, false)

	var checkErr error
	require.NotPanics(t, func() {
		checkErr = CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, &cfg, nil, nil, true, false, log.New())
	})
	require.ErrorContains(t, checkErr, "word 7 ends at offset")
}

func TestCaplinStateIsAvailableIntegrityCheck(t *testing.T) {
	require.Contains(t, AllChecks, CaplinState)
	require.NotContains(t, FastChecks, CaplinState)
	require.Contains(t, SlowChecks, CaplinState)
}

func stateWords(count, size int) [][]byte {
	words := make([][]byte, count)
	for i := range words {
		words[i] = make([]byte, size)
	}
	return words
}

func openAllCaplinStateSnapshots(t *testing.T, dirs datadir.Dirs, cfg *clparams.BeaconChainConfig, buildIndexes bool) *snapshotsync.CaplinStateSnapshots {
	t.Helper()
	return openCaplinStateSnapshotsWithNames(t, dirs, cfg, nil, buildIndexes)
}

func openCaplinStateSnapshotsWithNames(t *testing.T, dirs datadir.Dirs, cfg *clparams.BeaconChainConfig, names []string, buildIndexes bool) *snapshotsync.CaplinStateSnapshots {
	t.Helper()
	allTypes := snapshotsync.MakeCaplinStateSnapshotsTypes(nil, cfg)
	if len(names) > 0 {
		stateTypes := snapshotsync.SnapshotTypes{
			KeyValueGetters: make(map[string]snapshotsync.KeyValueGetter, len(names)),
			Compression:     make(map[string]bool, len(names)),
			GloasForkSlot:   allTypes.GloasForkSlot,
			HezeForkSlot:    allTypes.HezeForkSlot,
		}
		for _, name := range names {
			stateTypes.KeyValueGetters[name] = allTypes.KeyValueGetters[name]
			stateTypes.Compression[name] = allTypes.Compression[name]
		}
		allTypes = stateTypes
	}
	snapshots := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, dirs, allTypes, log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	if buildIndexes {
		require.NoError(t, snapshots.BuildMissingIndices(t.Context(), log.New()))
	}
	return snapshots
}

func openCaplinStateRootsFixture(t *testing.T, mutate func([][]byte, [][]byte)) (*snapshotsync.CaplinStateSnapshots, *freezeblocks.CaplinSnapshots, *clparams.BeaconChainConfig, common.Hash) {
	t.Helper()
	const to = 8
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 1
	dirs := datadir.New(t.TempDir())
	blockWords := make([][]byte, to)
	blockRoots := stateWords(to, length.Hash)
	stateRoots := stateWords(to, length.Hash)
	var root0, lastRoot common.Hash
	for slot := range blockRoots {
		if slot == 0 || slot == 2 || slot == 5 {
			stateByte := byte(0x10 + slot)
			block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, uint64(slot), lastRoot)
			block.Block.StateRoot[0] = stateByte
			rootValue, err := block.SignedBeaconBlockHeader().Header.HashSSZ()
			require.NoError(t, err)
			lastRoot = common.Hash(rootValue)
			if slot == 0 {
				root0 = lastRoot
			}
			blockWords[slot] = encodeBeaconBlockSnapshot(t, block)
			stateRoots[slot][0] = stateByte
		}
		copy(blockRoots[slot], lastRoot[:])
	}
	mutate(blockRoots, stateRoots)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, to, func(slot uint64) []byte {
		return blockWords[slot]
	})
	writeRootSeg(t, dirs, kv.BlockRoot, 0, to, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, to, stateRoots)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	return stateSnapshots, beaconSnapshots, &cfg, root0
}

func TestCheckCaplinStateRootsAgainstBlocksAcceptsValidPair(t *testing.T) {
	stateSnapshots, beaconSnapshots, cfg, genesisRoot := openCaplinStateRootsFixture(t, func(blockRoots, stateRoots [][]byte) {
		stateRoots[1][0] = 0x11
		stateRoots[3][0] = 0x22
		stateRoots[4][0] = 0x33
		stateRoots[6][0] = 0x44
		stateRoots[7][0] = 0x55
	})
	require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, cfg, &genesisRoot, nil, true, true, log.New()))
}

func TestCheckCaplinStateRootsAgainstBlocksRejectsChangedStateRoot(t *testing.T) {
	stateSnapshots, beaconSnapshots, cfg, genesisRoot := openCaplinStateRootsFixture(t, func(_ [][]byte, stateRoots [][]byte) {
		stateRoots[2][0] = 0xaa
	})
	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, cfg, &genesisRoot, nil, true, true, log.New())
	require.ErrorContains(t, err, "StateRoot")
	require.ErrorContains(t, err, "slot 2: expected state root")
}

func TestCheckCaplinStateRootsAgainstBlocksRejectsChangedBlockRoot(t *testing.T) {
	stateSnapshots, beaconSnapshots, cfg, genesisRoot := openCaplinStateRootsFixture(t, func(blockRoots, _ [][]byte) {
		blockRoots[2][0] = 0xaa
	})
	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, cfg, &genesisRoot, nil, true, true, log.New())
	require.ErrorContains(t, err, "BlockRoot")
	require.ErrorContains(t, err, "slot 2: expected block root")
}

func TestCheckCaplinStateRootsAgainstBlocksRejectsChangedMissedBlockRoot(t *testing.T) {
	stateSnapshots, beaconSnapshots, cfg, genesisRoot := openCaplinStateRootsFixture(t, func(blockRoots, _ [][]byte) {
		blockRoots[1][0] = 0xaa
	})
	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, cfg, &genesisRoot, nil, true, true, log.New())
	require.ErrorContains(t, err, "BlockRoot")
	require.ErrorContains(t, err, "slot 1: expected block root")
}

func TestCheckCaplinStateRootsAgainstBlocksSkipsMissedStateRoots(t *testing.T) {
	stateSnapshots, beaconSnapshots, cfg, genesisRoot := openCaplinStateRootsFixture(t, func(_, stateRoots [][]byte) {
		stateRoots[1][0] = 0xaa
	})
	logger, output := caplinTestLogger()
	require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, cfg, &genesisRoot, nil, true, true, logger))
	require.Contains(t, output.String(), "state roots not checked for missed slots")
	require.Contains(t, output.String(), "slots=5")
}

func TestCaplinStateAcceptsCollidingTableNames(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	names := []string{kv.RandaoMixes, kv.IntraRandaoMixes, kv.BalancesDump, kv.EffectiveBalancesDump}
	for _, name := range names {
		size := 1
		if name == kv.RandaoMixes || name == kv.IntraRandaoMixes {
			size = length.Hash
		}
		writeRootSeg(t, dirs, name, 0, 8, stateWords(8, size))
	}
	snaps := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, names, true)
	require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), snaps, nil, &cfg, nil, nil, true, true, log.New()))
}

func TestCheckCaplinStateRejectsConflictingMissedRootsAcrossSegments(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 4, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 4, 8, func(uint64) []byte { return nil })
	firstRoots := stateWords(4, length.Hash)
	secondRoots := stateWords(4, length.Hash)
	for i := range secondRoots {
		secondRoots[i][0] = 1
	}
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 4, firstRoots)
	writeRootSeg(t, dirs, kv.BlockRoot, 4, 8, secondRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 8, stateWords(8, length.Hash))
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, false, log.New())
	require.ErrorContains(t, err, "consecutive missed slots have different block roots")
	require.ErrorContains(t, err, "slot 4")
}

func TestCaplinBlocksRejectsUnsupportedIndexVersion(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 8, func(uint64) []byte { return nil })
	current := filepath.Join(dirs.Snap, snaptype.BeaconBlocks.IdxFileName(snaptype.BeaconBlocks.Versions().Current, 0, 8))
	unsupported := filepath.Join(dirs.Snap, snaptype.BeaconBlocks.IdxFileName(version.V2_0, 0, 8))
	require.NoError(t, os.Rename(current, unsupported))
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New())
	require.ErrorContains(t, err, "unsupported index version")
	require.ErrorContains(t, err, filepath.Base(unsupported))
}

func TestCheckCaplinStateKeepsBlockChecksAfterStateWordError(t *testing.T) {
	stateSnapshots, beaconSnapshots, cfg, genesisRoot := openCaplinStateRootsFixture(t, func(blockRoots, stateRoots [][]byte) {
		stateRoots[1] = make([]byte, 31)
		blockRoots[2][0] = 0xaa
	})
	logger, logs := caplinTestLogger()
	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, cfg, &genesisRoot, nil, true, false, logger)
	require.ErrorContains(t, err, "StateRoot")
	require.Contains(t, logs.String(), "BlockRoot")
	require.Contains(t, logs.String(), "slot 2: expected block root")
}

func TestCheckCaplinStateReportsBothRootFilesAtOneBlock(t *testing.T) {
	stateSnapshots, beaconSnapshots, cfg, genesisRoot := openCaplinStateRootsFixture(t, func(blockRoots, stateRoots [][]byte) {
		blockRoots[2][0] = 0xaa
		stateRoots[2][0] = 0xbb
	})
	logger, logs := caplinTestLogger()
	_ = CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, cfg, &genesisRoot, nil, true, false, logger)
	require.Contains(t, logs.String(), "BlockRoot")
	require.Contains(t, logs.String(), "StateRoot")
}

func TestCaplinBlocksReportsParentErrorsAtEachBoundary(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	block0, root0 := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	block1, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 2, common.Hash{0xaa})
	block2, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 4, common.Hash{0xbb})
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 2, slotWords{0: encodeBeaconBlockSnapshot(t, block0)}.at)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 2, 4, slotWords{2: encodeBeaconBlockSnapshot(t, block1)}.at)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 4, 6, slotWords{4: encodeBeaconBlockSnapshot(t, block2)}.at)
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	logger, logs := caplinTestLogger()
	_ = CheckCaplinBlocks(t.Context(), snapshots, &cfg, &root0, true, false, logger)
	require.Contains(t, logs.String(), "slot 2: expected parent root")
	require.Contains(t, logs.String(), "slot 4: expected parent root")
}

func TestCheckCaplinStateAcceptsReadablePrefixOfLongBeaconSegment(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	info := writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, 0, 11, func(uint64) []byte { return nil })
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), info, 1, dirs.Tmp, &background.Progress{}, log.LvlCrit, log.New()))
	longName := snaptype.BeaconBlocks.FileName(info.Version, 0, 12)
	longInfo, _, ok := snaptype.ParseFileName(dirs.Snap, longName)
	require.True(t, ok)
	oldIndex := filepath.Join(dirs.Snap, snaptype.BeaconBlocks.IdxFileName(info.Version, 0, 11))
	newIndex := filepath.Join(dirs.Snap, snaptype.BeaconBlocks.IdxFileName(info.Version, 0, 12))
	require.NoError(t, os.Rename(info.Path, longInfo.Path))
	require.NoError(t, os.Rename(oldIndex, newIndex))
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	writeRootSeg(t, dirs, kv.StateRoot, 0, 8, stateWords(8, length.Hash))
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, true, log.New()))
}

func TestCheckCaplinStateChecksBeaconPrefixLayout(t *testing.T) {
	const covered, declared, words = uint64(8), uint64(12), uint64(11)
	open := func(t *testing.T, deltas map[uint64]uint64, corruptTail bool) (*snapshotsync.CaplinStateSnapshots, *freezeblocks.CaplinSnapshots, *clparams.BeaconChainConfig) {
		t.Helper()
		dirs := datadir.New(t.TempDir())
		info := writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, 0, words, func(uint64) []byte { return nil })
		longInfo, _, ok := snaptype.ParseFileName(dirs.Snap, snaptype.BeaconBlocks.FileName(info.Version, 0, declared))
		require.True(t, ok)
		require.NoError(t, os.Rename(info.Path, longInfo.Path))
		writeCaplinIntegrityIndex(t, longInfo, dirs.Tmp, 0, deltas)
		if corruptTail {
			stat, err := os.Stat(longInfo.Path)
			require.NoError(t, err)
			require.NoError(t, os.Truncate(longInfo.Path, stat.Size()-1))
		}
		writeRootSeg(t, dirs, kv.BlockRoot, 0, covered, stateWords(int(covered), length.Hash))
		writeRootSeg(t, dirs, kv.StateRoot, 0, covered, stateWords(int(covered), length.Hash))
		cfg := clparams.MainnetBeaconConfig
		return openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true), openReviewBeaconSnapshots(t, dirs, &cfg), &cfg
	}

	t.Run("valid prefix with a missing tail", func(t *testing.T) {
		state, beacon, cfg := open(t, nil, false)
		require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), state, beacon, cfg, nil, nil, true, true, log.New()))
	})
	t.Run("valid prefix with a corrupt tail", func(t *testing.T) {
		state, beacon, cfg := open(t, nil, true)
		require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), state, beacon, cfg, nil, nil, true, true, log.New()))
	})
	t.Run("wrong prefix ordinal", func(t *testing.T) {
		state, beacon, cfg := open(t, map[uint64]uint64{3: 1}, false)
		err := CheckCaplinStateWithBlocks(t.Context(), state, beacon, cfg, nil, nil, true, true, log.New())
		require.ErrorContains(t, err, "index ordinal 3 points to offset")
	})
	t.Run("wrong tail ordinal", func(t *testing.T) {
		state, beacon, cfg := open(t, map[uint64]uint64{9: 1}, false)
		require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), state, beacon, cfg, nil, nil, true, true, log.New()))
	})
}

func TestCheckCaplinStateRootsContinuesAfterTruncatedWord(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	blockWords := stateWords(8, length.Hash)
	blockWords[7] = []byte{1, 2, 3, 4, 5, 6, 7, 8}
	blockInfo := writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, blockWords)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 8, func() [][]byte {
		words := stateWords(8, length.Hash)
		words[1] = nil
		return words
	}())
	stat, err := os.Stat(blockInfo.Path)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(blockInfo.Path, stat.Size()-1))
	logger, logs := caplinTestLogger()
	err = CheckCaplinStateRoots(t.Context(), dirs, false, logger)
	require.ErrorContains(t, err, "BlockRoot")
	require.Contains(t, logs.String(), "StateRoot")
	require.Error(t, CheckCaplinStateRoots(t.Context(), dirs, true, log.New()))
}

func TestCaplinStateDoesNotRepeatBeaconBodyChecks(t *testing.T) {
	for _, tc := range []struct {
		name       string
		blockBytes func(*testing.T, *clparams.BeaconChainConfig) ([]byte, common.Hash)
		diagnostic string
	}{
		{
			name:       "body root",
			diagnostic: "slot 0: expected body root",
			blockBytes: func(t *testing.T, cfg *clparams.BeaconChainConfig) ([]byte, common.Hash) {
				block, root := newCaplinIntegrityBlock(t, cfg, clparams.GloasVersion, 0, common.Hash{})
				bodyRoot, err := block.Block.Body.HashSSZ()
				require.NoError(t, err)
				block.Block.Body.Graffiti[0] = 1
				return encodeBeaconBlockSnapshotWithBodyRoot(t, block, common.Hash(bodyRoot)), root
			},
		},
		{
			name:       "version",
			diagnostic: "expected version",
			blockBytes: func(t *testing.T, cfg *clparams.BeaconChainConfig) ([]byte, common.Hash) {
				block, root := newCaplinIntegrityBlock(t, cfg, clparams.AltairVersion, 0, common.Hash{})
				return encodeBeaconBlockSnapshot(t, block), root
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, failFast := range []bool{true, false} {
				cfg := caplinBlocksIntegrityConfig()
				dirs := datadir.New(t.TempDir())
				word, root := tc.blockBytes(t, &cfg)
				writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 8, slotWords{0: word}.at)
				blockRoots := stateWords(8, length.Hash)
				stateRoots := stateWords(8, length.Hash)
				for slot := range blockRoots {
					copy(blockRoots[slot], root[:])
				}
				writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, blockRoots)
				writeRootSeg(t, dirs, kv.StateRoot, 0, 8, stateRoots)
				beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
				stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
				blockErr := CheckCaplinBlocks(t.Context(), beaconSnapshots, &cfg, nil, true, failFast, log.New())
				stateErr := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, failFast, log.New())
				require.ErrorContains(t, blockErr, tc.diagnostic)
				require.NoError(t, stateErr)
			}
		})
	}
}

func TestCaplinChecksStopOnCanceledContext(t *testing.T) {
	const size = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	block, root := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, size, slotWords{0: encodeBeaconBlockSnapshot(t, block)}.at)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, size, 2*size, func(uint64) []byte { return nil })
	blockRoots := stateWords(int(2*size), length.Hash)
	stateRoots := stateWords(int(2*size), length.Hash)
	for slot := range blockRoots {
		copy(blockRoots[slot], root[:])
	}
	stateRoots[0][0] = 0xaa
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 2*size, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 2*size, stateRoots)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, CheckCaplinBlocks(ctx, beaconSnapshots, &cfg, nil, true, false, log.New()), context.Canceled)
	require.ErrorIs(t, CheckCaplinStateWithBlocks(ctx, stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, false, log.New()), context.Canceled)
}

func TestStateChecksLiteralDirectory(t *testing.T) {
	dirs := datadir.New(filepath.Join(t.TempDir(), "[staging]"))
	cfg := clparams.MainnetBeaconConfig
	name := snaptype.BlockRoot.FileName(version.ZeroVersion, 0, 1000)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapCaplin, name), nil, 0o644))
	snaps := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, false)
	require.ErrorContains(t, CheckCaplinStateWithBlocks(t.Context(), snaps, nil, &cfg, nil, nil, true, true, log.New()), name)
}

func TestCaplinTruncatedWordDiagnostic(t *testing.T) {
	for _, typ := range []snaptype.Type{snaptype.BeaconBlocks, snaptype.BlobSidecars} {
		t.Run(typ.Name(), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			if typ.Enum() == snaptype.BlobSidecars.Enum() {
				writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 8, func(uint64) []byte { return nil })
			}
			writeCaplinIntegritySegment(t, dirs, typ, 0, 8, slotWords{7: []byte{1, 2, 3, 4, 5, 6, 7, 8}}.at)
			path := filepath.Join(dirs.Snap, typ.FileName(version.ZeroVersion, 0, 8))
			stat, err := os.Stat(path)
			require.NoError(t, err)
			require.NoError(t, os.Truncate(path, stat.Size()-1))
			cfg := denebBlobIntegrityConfig()
			snaps := openReviewBeaconSnapshots(t, dirs, &cfg)
			if typ.Enum() == snaptype.BeaconBlocks.Enum() {
				err = CheckCaplinBlocks(t.Context(), snaps, &cfg, nil, true, true, log.New())
			} else {
				db := mdbxtest.NewTestDB(t, dbcfg.CaplinDB)
				err = CheckCaplinBlobSidecars(t.Context(), db, snaps, &cfg, 0, true, true, nil, log.New())
			}
			require.ErrorContains(t, err, "word 7 ends at offset 16 beyond data size 15")
		})
	}
}

func TestStateReportsFirstBadRootPerFile(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	words := stateWords(8, 32)
	words[1], words[5] = nil, nil
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, words)
	snaps := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, true)
	logger := log.New()
	require.ErrorContains(t, CheckCaplinStateWithBlocks(t.Context(), snaps, nil, &cfg, nil, nil, true, false, logger), "BlockRoot slot 1")
}

func TestStateRootsKeepsFilenameCompatibility(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	info := writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, 32))
	require.NoError(t, os.Rename(info.Path, filepath.Join(dirs.SnapCaplin, "archive-BlockRoot.seg")))
	require.NoError(t, CheckCaplinStateRoots(t.Context(), dirs, true, log.New()))
}

func TestCheckCaplinStateReportsMissingIndexBeforeVisibility(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	snaps := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot}, false)

	err := CheckCaplinStateWithBlocks(t.Context(), snaps, nil, &cfg, nil, nil, true, true, log.New())
	require.EqualError(t, err, "BlockRoot snapshot segment v1.1-000000000-000000008-BlockRoot.seg: index is missing")
}

func TestCheckCaplinStateRootsAfterSkippedSegment(t *testing.T) {
	for _, name := range []string{"empty", "block"} {
		t.Run(name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			dirs := datadir.New(t.TempDir())
			b0, genesis := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 0, common.Hash{})
			b1, previous := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 1, genesis)
			words := make([][]byte, 12)
			words[0], words[1] = encodeBeaconBlockSnapshot(t, b0), encodeBeaconBlockSnapshot(t, b1)
			b5, last := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 5, previous)
			words[5] = encodeBeaconBlockSnapshot(t, b5)
			words[5][0] ^= 0xff
			blockRoots := stateWords(12, 32)
			stateRoots := stateWords(12, 32)
			for slot := range blockRoots {
				root := genesis
				if slot >= 1 {
					root = previous
				}
				if slot >= 5 {
					root = last
				}
				copy(blockRoots[slot], root[:])
			}
			if name == "block" {
				b10, root := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 10, last)
				words[10] = encodeBeaconBlockSnapshot(t, b10)
				copy(blockRoots[10], root[:])
				copy(blockRoots[11], root[:])
				stateRoots[10][0] = 0xaa
			}
			for from := uint64(0); from < 12; from += 4 {
				writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, from, from+4, func(slot uint64) []byte { return words[slot] })
			}
			writeRootSeg(t, dirs, kv.BlockRoot, 0, 12, blockRoots)
			writeRootSeg(t, dirs, kv.StateRoot, 0, 12, stateRoots)
			s := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
			b := openReviewBeaconSnapshots(t, dirs, &cfg)
			logger, out := caplinTestLogger()
			require.ErrorContains(t, CheckCaplinBlocks(t.Context(), b, &cfg, &genesis, true, false, logger), "slot 5")
			out.Reset()
			err := CheckCaplinStateWithBlocks(t.Context(), s, b, &cfg, &genesis, nil, true, false, logger)
			t.Log(out.String())
			require.ErrorContains(t, err, "slot 5: read block header")
			if name == "block" {
				require.Contains(t, out.String(), "slot 10: expected state root")
			}
		})
	}
}

func TestCheckCaplinStateRootsWithLateTable(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	b0, genesis := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 0, common.Hash{})
	b5, last := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 5, genesis)
	words := make([][]byte, 8)
	words[0], words[5] = encodeBeaconBlockSnapshot(t, b0), encodeBeaconBlockSnapshot(t, b5)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 8, func(slot uint64) []byte { return words[slot] })
	blockRoots := stateWords(8, 32)
	for i := range blockRoots {
		root := genesis
		if i >= 5 {
			root = last
		}
		copy(blockRoots[i], root[:])
	}
	stateRoots := stateWords(4, 32)
	stateRoots[1][0] = 0xaa
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 4, 8, stateRoots)
	s := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	view := s.View()
	defer view.Close()
	_, ok := view.VisibleSegment(5, kv.StateRoot)
	require.True(t, ok)
	b := openReviewBeaconSnapshots(t, dirs, &cfg)
	logger, out := caplinTestLogger()
	err := CheckCaplinStateWithBlocks(t.Context(), s, b, &cfg, &genesis, nil, true, false, logger)
	require.ErrorContains(t, err, "starts at slot 4")
	require.Contains(t, out.String(), "slot 5: expected state root")
}

func TestCheckCaplinStateRootsLeadingMissWithoutGenesis(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	_, genesis := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 0, common.Hash{})
	b2, root := newCaplinIntegrityBlock(t, &cfg, clparams.Phase0Version, 2, genesis)
	word := encodeBeaconBlockSnapshot(t, b2)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 4, slotWords{2: word}.at)
	blockRoots := [][]byte{bytes.Clone(genesis[:]), genesis[:], root[:], root[:]}
	blockRoots[0][0] ^= 0xff
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 4, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 4, stateWords(4, 32))
	s := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	b := openReviewBeaconSnapshots(t, dirs, &cfg)
	err := CheckCaplinStateWithBlocks(t.Context(), s, b, &cfg, nil, nil, true, false, log.New())
	require.ErrorContains(t, err, "slot 0: expected block root")
}

func TestCheckCaplinStateRootsRejectsTruncatedWord(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	info := writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	stat, err := os.Stat(info.Path)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(info.Path, stat.Size()-1))
	err = CheckCaplinStateRoots(t.Context(), dirs, true, log.New())
	require.ErrorContains(t, err, filepath.Base(info.Path))
	require.ErrorContains(t, err, "slot 7")
}

func TestCheckPtcWindowEpochRejectsTruncatedWord(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	info := writeRootSeg(t, dirs, kv.PtcWindowEpochTable, 0, 8, stateWords(8, 1))
	stat, err := os.Stat(info.Path)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(info.Path, stat.Size()-1))
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 4
	cfg.GloasForkEpoch = 1
	err = CheckPtcWindowEpoch(t.Context(), dirs, &cfg)
	require.ErrorContains(t, err, filepath.Base(info.Path))
	require.ErrorContains(t, err, "slot 7")
}

func TestReadCaplinWordRejectsInvalidLength(t *testing.T) {
	data := binary.BigEndian.AppendUint64(nil, 1)
	data = binary.BigEndian.AppendUint64(data, 0)
	data = binary.BigEndian.AppendUint64(data, 0)
	positions := []byte{1, 0, 1, 1}
	data = binary.BigEndian.AppendUint64(data, uint64(len(positions)))
	data = append(data, positions...)
	data = append(data, 0)
	path := filepath.Join(t.TempDir(), "invalid-length.seg")
	require.NoError(t, os.WriteFile(path, data, 0o644))
	d, err := seg.NewDecompressor(path)
	require.NoError(t, err)
	t.Cleanup(d.Close)

	_, _, err = readCaplinWord(d.MakeGetter(), nil, 0, "invalid-length.seg", 0)
	require.ErrorContains(t, err, "word has an invalid length")
}

// caplinPreUpgradeFuluEpochData drives a real Electra state across the Fulu fork and
// captures the EpochData frame the antiquary's OnEpochBoundary hook serializes at the
// fork slot, where ProcessSlots has not yet run UpgradeToFulu.
func caplinPreUpgradeFuluEpochData(t *testing.T) ([]byte, uint64, clparams.BeaconChainConfig) {
	t.Helper()
	_, preState, _ := tests.GetElectraRandom()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = preState.Slot()/cfg.SlotsPerEpoch + 1
	cfg.GloasForkEpoch = math.MaxUint64

	encodedState, err := preState.EncodeSSZ(nil)
	require.NoError(t, err)
	st := state.New(&cfg)
	require.NoError(t, st.DecodeSSZ(encodedState, int(clparams.ElectraVersion)))

	var frames [][]byte
	st.SetEvents(raw.Events{OnEpochBoundary: func(uint64) error {
		require.Equal(t, clparams.ElectraVersion, st.Version(), "the boundary hook must run before the Fulu upgrade")
		epochData := state_accessors.EpochDataFromBeaconState(st)
		require.NotNil(t, epochData)
		var buf bytes.Buffer
		if err := epochData.Serialize(&buf); err != nil {
			return err
		}
		frames = append(frames, buf.Bytes())
		return nil
	}})
	forkSlot := cfg.FuluForkEpoch * cfg.SlotsPerEpoch
	require.NoError(t, transition.DefaultMachine.ProcessSlots(st, forkSlot))
	require.Equal(t, clparams.FuluVersion, st.Version())
	require.Len(t, frames, 1)
	return frames[0], forkSlot, cfg
}

func checkCaplinStateEpochDataFrame(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64, frame []byte) error {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	// Segment file names above 1000 words carry only the rounded thousands, so the
	// fixture has to end exactly on a multiple of 1000.
	to := (slot/1000 + 2) * 1000
	words := make([][]byte, to)
	words[slot] = frame
	writeRootSeg(t, dirs, kv.EpochData, 0, to, words)
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, cfg, []string{kv.EpochData}, true)
	return CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, cfg, nil, nil, true, true, log.New())
}

func TestCheckCaplinStateAcceptsFuluBoundaryEpochData(t *testing.T) {
	frame, forkSlot, cfg := caplinPreUpgradeFuluEpochData(t)
	require.NoError(t, state_accessors.ValidateEpochDataWord(frame, clparams.ElectraVersion, &cfg))
	require.Error(t, state_accessors.ValidateEpochDataWord(frame, clparams.FuluVersion, &cfg))

	t.Run("pre-upgrade frame", func(t *testing.T) {
		require.NoError(t, checkCaplinStateEpochDataFrame(t, &cfg, forkSlot, frame))
	})
	t.Run("configured Fulu frame", func(t *testing.T) {
		var buf bytes.Buffer
		require.NoError(t, (&state_accessors.EpochData{
			Version:           clparams.FuluVersion,
			BeaconConfig:      &cfg,
			JustificationBits: &cltypes.JustificationBits{},
			ProposerLookahead: solid.NewUint64VectorSSZ(int((1 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch)),
		}).Serialize(&buf))
		require.NoError(t, checkCaplinStateEpochDataFrame(t, &cfg, forkSlot, buf.Bytes()))
	})
}

func TestCheckCaplinStateRejectsPreUpgradeFuluEpochDataOutsideTheBoundary(t *testing.T) {
	frame, forkSlot, cfg := caplinPreUpgradeFuluEpochData(t)

	t.Run("one epoch later", func(t *testing.T) {
		err := checkCaplinStateEpochDataFrame(t, &cfg, forkSlot+cfg.SlotsPerEpoch, frame)
		require.ErrorContains(t, err, "epoch payload length")
	})
	t.Run("malformed boundary frame", func(t *testing.T) {
		malformed := bytes.Clone(frame)
		binary.LittleEndian.PutUint64(malformed[:8], uint64(len(malformed)))
		err := checkCaplinStateEpochDataFrame(t, &cfg, forkSlot, malformed)
		require.ErrorContains(t, err, "declared payload length")
	})
	t.Run("Fulu at genesis", func(t *testing.T) {
		genesisCfg := cfg
		genesisCfg.FuluForkEpoch = 0
		err := checkCaplinStateEpochDataFrame(t, &genesisCfg, 0, frame)
		require.ErrorContains(t, err, "epoch payload length")
	})
}

func caplinRootCoverageWords(t *testing.T, cfg *clparams.BeaconChainConfig, to uint64, blockSlots []uint64) (slotWords, [][]byte, [][]byte) {
	t.Helper()
	blockWords := make(slotWords)
	blockRoots := stateWords(int(to), length.Hash)
	stateRoots := stateWords(int(to), length.Hash)
	var lastRoot common.Hash
	for slot := range to {
		if slices.Contains(blockSlots, slot) {
			block, _ := newCaplinIntegrityBlock(t, cfg, clparams.Phase0Version, slot, lastRoot)
			block.Block.StateRoot[0] = byte(0x10 + slot)
			root, err := block.SignedBeaconBlockHeader().Header.HashSSZ()
			require.NoError(t, err)
			lastRoot = common.Hash(root)
			stateRoots[slot][0] = block.Block.StateRoot[0]
			blockWords[slot] = encodeBeaconBlockSnapshot(t, block)
		}
		copy(blockRoots[slot], lastRoot[:])
	}
	return blockWords, blockRoots, stateRoots
}

func TestCheckCaplinStateChecksRootTablesBeyondTheirOverlap(t *testing.T) {
	const to = uint64(12)
	const overlap = uint64(8)
	for _, tc := range []struct {
		name         string
		blockSlots   []uint64
		blockTo      uint64
		stateTo      uint64
		corruptState bool
		wantErr      string
		wantLog      string
	}{
		{
			name:       "block table longer",
			blockSlots: []uint64{0, 2, 5},
			blockTo:    to,
			stateTo:    overlap,
			wantErr:    "table BlockRoot ends at slot 12, expected StateRoot to end at slot 8",
			wantLog:    "slot 10: expected block root",
		},
		{
			name:         "state table longer",
			blockSlots:   []uint64{0, 2, 5, 10},
			blockTo:      overlap,
			stateTo:      to,
			corruptState: true,
			wantErr:      "table BlockRoot ends at slot 8, expected StateRoot to end at slot 12",
			wantLog:      "slot 10: expected state root",
		},
		{
			name:         "block table missing",
			blockSlots:   []uint64{0, 2, 5, 10},
			stateTo:      to,
			corruptState: true,
			wantErr:      "table BlockRoot is missing; expected it to end at slot 12",
			wantLog:      "slot 10: expected state root",
		},
		{
			name:       "state table missing",
			blockSlots: []uint64{0, 2, 5},
			blockTo:    to,
			wantErr:    "table StateRoot is missing; expected it to end at slot 12",
			wantLog:    "slot 10: expected block root",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			dirs := datadir.New(t.TempDir())
			blockWords, blockRoots, stateRoots := caplinRootCoverageWords(t, &cfg, to, tc.blockSlots)
			corrupted := blockRoots
			if tc.corruptState {
				corrupted = stateRoots
			}
			corrupted[10][0] ^= 0xff
			if tc.blockTo > 0 {
				writeRootSeg(t, dirs, kv.BlockRoot, 0, tc.blockTo, blockRoots[:tc.blockTo])
			}
			if tc.stateTo > 0 {
				writeRootSeg(t, dirs, kv.StateRoot, 0, tc.stateTo, stateRoots[:tc.stateTo])
			}
			writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, to, blockWords.at)
			stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
			beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
			logger, logs := caplinTestLogger()
			err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, false, logger)
			require.ErrorContains(t, err, tc.wantErr)
			require.Contains(t, logs.String(), tc.wantLog)
		})
	}
}

func TestCheckCaplinStateReportsRootFileOnceAcrossBeaconSegments(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	const limit = snaptype.CaplinMergeLimit
	blocks, blockRoots, stateRoots := caplinRootCoverageWords(t, &cfg, 2*limit, []uint64{0, limit + 1})
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, blocks.at)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, blocks.at)

	blockRoots[2][0] ^= 0xff
	blockRoots[limit][0] ^= 0xff
	stateRoots[limit+1][0] ^= 0xff
	blockFile := writeRootSeg(t, dirs, kv.BlockRoot, 0, 2*limit, blockRoots)
	writeRootSeg(t, dirs, kv.StateRoot, 0, 2*limit, stateRoots)
	stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
	beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	logger, logs := caplinTestLogger()
	err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, false, logger)

	require.ErrorContains(t, err, "slot 2: expected block root")
	require.Equal(t, 1, strings.Count(logs.String(), filepath.Base(blockFile.Path)+" slot "), logs.String())
	require.Contains(t, logs.String(), "slot 10001: expected state root")
}

func TestCheckCaplinStateCarriesLatePredecessorAcrossMissedSegment(t *testing.T) {
	const size = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	expected := common.Hash{0xbb}
	for _, tc := range []struct {
		name   string
		parent common.Hash
	}{
		{"matching parent", expected},
		{"wrong parent", common.Hash{0xcc}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			block, root := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 2*size, tc.parent)
			writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, size, 2*size, slotWords{}.at)
			writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 2*size, 3*size, slotWords{2 * size: encodeBeaconBlockSnapshot(t, block)}.at)
			blockRoots := stateWords(3*size, length.Hash)
			for slot := size - 1; slot < 2*size; slot++ {
				copy(blockRoots[slot], expected[:])
			}
			for slot := 2 * size; slot < 3*size; slot++ {
				copy(blockRoots[slot], root[:])
			}
			writeRootSeg(t, dirs, kv.BlockRoot, 0, 3*size, blockRoots)
			writeRootSeg(t, dirs, kv.StateRoot, 0, 3*size, stateWords(3*size, length.Hash))
			stateSnapshots := openCaplinStateSnapshotsWithNames(t, dirs, &cfg, []string{kv.BlockRoot, kv.StateRoot}, true)
			beaconSnapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

			err := CheckCaplinStateWithBlocks(t.Context(), stateSnapshots, beaconSnapshots, &cfg, nil, nil, true, true, log.New())
			if tc.parent == expected {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "slot 20000: expected parent root "+expected.Hex())
			}
		})
	}
}

func hezeAtSlot4Config() *clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 4
	cfg.HezeForkEpoch = 1
	return &cfg
}

func pqRow(kind byte, previousSlot uint64, payload []byte) []byte {
	_, enc := compress.EncodeZstdIfNeed(nil, payload, true)
	return append(base_encoding.AppendPQRegistrationsRowHeader(nil, kind, previousSlot), enc...)
}

func pqFull(previousSlot uint64) []byte {
	return pqRow(base_encoding.PQRegistrationsRowFull, previousSlot, []byte{8, 0, 0, 0, 8, 0, 0, 0})
}

func pqDiff(previousSlot uint64) []byte {
	return pqRow(base_encoding.PQRegistrationsRowDiff, previousSlot, make([]byte, 16))
}

var pqFullRow = pqFull(base_encoding.PQRegistrationsNoPreviousRow)

const pqFileEnd = 3000

func writePQRegistrationsSegment(t *testing.T, wordCount int, rows map[uint64][]byte) datadir.Dirs {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	words := make([][]byte, wordCount)
	for slot, row := range rows {
		words[slot] = row
	}
	writeRootSeg(t, dirs, kv.PQRegistrations, 0, pqFileEnd, words)
	return dirs
}

func TestCheckPQRegistrationsValidatesNonRequiredRows(t *testing.T) {
	run := func(row []byte) error {
		dumpPrevious := uint64(4)
		if row != nil {
			dumpPrevious = 10
		}
		dirs := writePQRegistrationsSegment(t, pqFileEnd, map[uint64][]byte{4: pqFullRow, clparams.SlotsPerDump: pqFull(dumpPrevious), 10: row})
		return CheckPQRegistrations(t.Context(), dirs, hezeAtSlot4Config())
	}
	require.NoError(t, run(pqDiff(4)), "valid diff row")
	require.NoError(t, run(nil), "empty row")
	require.ErrorContains(t, run(pqRow(base_encoding.PQRegistrationsRowDiff, 4, make([]byte, 7))), "slot 10")
}

func TestCheckPQRegistrations(t *testing.T) {
	const dump = clparams.SlotsPerDump
	validDiff := pqDiff(4)
	setupWithForkRow := func(t *testing.T, wordCount int, dumpRow, forkRow []byte) datadir.Dirs {
		t.Helper()
		return writePQRegistrationsSegment(t, wordCount, map[uint64][]byte{4: forkRow, dump: dumpRow})
	}
	setup := func(t *testing.T, wordCount int, dumpRow []byte) datadir.Dirs {
		t.Helper()
		return setupWithForkRow(t, wordCount, dumpRow, pqFullRow)
	}

	t.Run("complete", func(t *testing.T) {
		dirs := setup(t, pqFileEnd, pqFull(4))
		require.NoError(t, CheckPQRegistrations(t.Context(), dirs, hezeAtSlot4Config()))
	})

	t.Run("missing post-fork dump row", func(t *testing.T) {
		dirs := setup(t, pqFileEnd, nil)
		err := CheckPQRegistrations(t.Context(), dirs, hezeAtSlot4Config())
		require.ErrorContains(t, err, "missing readable full row at slot 1536")
	})

	t.Run("missing row at dump-aligned fork slot", func(t *testing.T) {
		dirs := setup(t, pqFileEnd, nil)
		cfg := hezeAtSlot4Config()
		cfg.HezeForkEpoch = dump / cfg.SlotsPerEpoch
		err := CheckPQRegistrations(t.Context(), dirs, cfg)
		require.ErrorContains(t, err, "missing readable full row at slot 1536")
	})

	t.Run("missing row at non-dump-aligned fork slot", func(t *testing.T) {
		dirs := setupWithForkRow(t, pqFileEnd, pqFull(4), nil)
		err := CheckPQRegistrations(t.Context(), dirs, hezeAtSlot4Config())
		require.ErrorContains(t, err, "missing readable full row at slot 4")
	})

	t.Run("diff row at dump slot", func(t *testing.T) {
		dirs := setup(t, pqFileEnd, validDiff)
		err := CheckPQRegistrations(t.Context(), dirs, hezeAtSlot4Config())
		require.ErrorContains(t, err, "slot 1536")
	})

	t.Run("diff row at fork slot", func(t *testing.T) {
		dirs := setupWithForkRow(t, pqFileEnd, pqFull(4), validDiff)
		err := CheckPQRegistrations(t.Context(), dirs, hezeAtSlot4Config())
		require.ErrorContains(t, err, "slot 4")
	})

	t.Run("truncated segment range", func(t *testing.T) {
		dirs := setup(t, pqFileEnd-1, pqFull(4))
		err := CheckPQRegistrations(t.Context(), dirs, hezeAtSlot4Config())
		require.ErrorContains(t, err, "word count 2999, expected 3000")
	})

	for name, row := range map[string][]byte{
		"full marker only":    {base_encoding.PQRegistrationsRowFull},
		"full marker garbage": append(base_encoding.AppendPQRegistrationsRowHeader(nil, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow), 1, 2, 3),
	} {
		t.Run(name, func(t *testing.T) {
			dirs := setupWithForkRow(t, pqFileEnd, pqFull(4), row)
			err := CheckPQRegistrations(t.Context(), dirs, hezeAtSlot4Config())
			require.ErrorContains(t, err, "slot 4")
		})
	}
}

func TestCheckCaplinStateAllowsMissingPQRegistrationsBeforeHeze(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 4, stateWords(4, length.Hash))
	cfg := hezeAtSlot4Config()
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, cfg, []string{kv.BlockRoot, kv.PQRegistrations}, true)

	require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, cfg, nil, nil, true, true, log.New()))
}

func TestCheckCaplinStateRejectsMissingPQRegistrationsAfterHeze(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, 8, stateWords(8, length.Hash))
	cfg := hezeAtSlot4Config()
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, cfg, []string{kv.BlockRoot, kv.PQRegistrations}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, cfg, nil, nil, true, true, log.New())
	require.EqualError(t, err, "CaplinState: table PQRegistrations is missing; expected it to end at slot 8 after Heze slot 4")
}

func TestCheckCaplinStateRejectsEmptyPQRegistrationsDumpWord(t *testing.T) {
	const end = 2000
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, end, stateWords(end, length.Hash))
	words := make([][]byte, end)
	words[4] = pqFullRow
	writeRootSeg(t, dirs, kv.PQRegistrations, 0, end, words)
	cfg := hezeAtSlot4Config()
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, cfg, []string{kv.BlockRoot, kv.PQRegistrations}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, kv.PQRegistrations)
	require.ErrorContains(t, err, "slot 1536")
}

func TestCheckCaplinStateRejectsEmptyPQRegistrationsForkWord(t *testing.T) {
	const end = 2000
	dirs := datadir.New(t.TempDir())
	writeRootSeg(t, dirs, kv.BlockRoot, 0, end, stateWords(end, length.Hash))
	words := make([][]byte, end)
	words[clparams.SlotsPerDump] = pqFullRow
	writeRootSeg(t, dirs, kv.PQRegistrations, 0, end, words)
	cfg := hezeAtSlot4Config()
	snapshots := openCaplinStateSnapshotsWithNames(t, dirs, cfg, []string{kv.BlockRoot, kv.PQRegistrations}, true)

	err := CheckCaplinStateWithBlocks(t.Context(), snapshots, nil, cfg, nil, nil, true, true, log.New())
	require.ErrorContains(t, err, kv.PQRegistrations)
	require.ErrorContains(t, err, "slot 4")
}

func TestCheckPQRegistrationsWordNilConfigChecksNothing(t *testing.T) {
	require.NoError(t, checkPQRegistrationsWord(nil, "file", 1, []byte{1, 2, 3}))
}

func pqListsOf(validators ...uint64) *solid.PQRegistrations {
	lists := solid.NewPQRegistrations(1<<20, 1<<20)
	for _, index := range validators {
		lists.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: index})
	}
	return lists
}

func pqFullRowOf(t *testing.T, previousSlot uint64, lists *solid.PQRegistrations) []byte {
	t.Helper()
	payload, err := lists.EncodeSSZ(nil)
	require.NoError(t, err)
	return pqRow(base_encoding.PQRegistrationsRowFull, previousSlot, payload)
}

func pqDiffRowOf(t *testing.T, previousSlot uint64, pre, post *solid.PQRegistrations) []byte {
	t.Helper()
	payload, err := base_encoding.EncodePQRegistrationsDiff(pre, post)
	require.NoError(t, err)
	return pqRow(base_encoding.PQRegistrationsRowDiff, previousSlot, payload)
}

func TestCheckPQRegistrationsReplaysRowsAcrossFiles(t *testing.T) {
	const dump, secondDump = clparams.SlotsPerDump, 2 * clparams.SlotsPerDump
	empty, one, two := pqListsOf(), pqListsOf(1), pqListsOf(1, 2)
	write := func(t *testing.T, first, second map[uint64][]byte) datadir.Dirs {
		t.Helper()
		dirs := datadir.New(t.TempDir())
		for _, file := range []struct {
			from, to uint64
			rows     map[uint64][]byte
		}{{0, pqFileEnd, first}, {pqFileEnd, 2 * pqFileEnd, second}} {
			words := make([][]byte, file.to-file.from)
			for slot, row := range file.rows {
				words[slot-file.from] = row
			}
			writeRootSeg(t, dirs, kv.PQRegistrations, file.from, file.to, words)
		}
		return dirs
	}
	firstFile := func() map[uint64][]byte {
		return map[uint64][]byte{4: pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty), dump: pqFullRowOf(t, 4, empty), 2_000: pqDiffRowOf(t, dump, empty, one)}
	}
	secondFile := func(fullPrevious uint64, diff []byte) map[uint64][]byte {
		return map[uint64][]byte{secondDump: pqFullRowOf(t, fullPrevious, one), 3_500: diff, 4_608: pqFullRowOf(t, 3_500, two)}
	}
	check := func(first, second map[uint64][]byte) error {
		return CheckPQRegistrations(t.Context(), write(t, first, second), hezeAtSlot4Config())
	}

	require.NoError(t, check(firstFile(), secondFile(2_000, pqDiffRowOf(t, secondDump, one, two))))

	err := check(firstFile(), secondFile(1_999, pqDiffRowOf(t, secondDump, one, two)))
	require.ErrorContains(t, err, "row at slot 3072 names slot 1999 as its previous row, the row before it is at slot 2000")

	lostLastDiff := firstFile()
	delete(lostLastDiff, 2_000)
	err = check(lostLastDiff, secondFile(2_000, pqDiffRowOf(t, secondDump, one, two)))
	require.ErrorContains(t, err, "row at slot 3072 names slot 2000 as its previous row, the row before it is at slot 1536")

	err = check(firstFile(), secondFile(2_000, pqDiffRowOf(t, secondDump, two, two)))
	require.ErrorContains(t, err, "diff row at slot 3500")

	misses := map[uint64][]byte{4: pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty), 10: pqDiffRowOf(t, 4, pqListsOf(5, 6), pqListsOf(5, 6, 7)), dump: pqFullRowOf(t, 10, one)}
	err = check(misses, nil)
	require.ErrorContains(t, err, "diff row at slot 10", "the diff is computed against a base with additions that the chain lacks")
}

func TestCheckPQRegistrationsReplaysFilesInSlotOrder(t *testing.T) {
	empty, one := pqListsOf(), pqListsOf(1)
	dirs := datadir.New(t.TempDir())
	first := make([][]byte, pqFileEnd)
	first[4] = pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty)
	first[clparams.SlotsPerDump] = pqFullRowOf(t, 4, empty)
	first[2_000] = pqDiffRowOf(t, clparams.SlotsPerDump, empty, one)
	second := make([][]byte, pqFileEnd)
	second[2*clparams.SlotsPerDump-pqFileEnd] = pqFullRowOf(t, 2_000, one)
	second[3*clparams.SlotsPerDump-pqFileEnd] = pqFullRowOf(t, 2*clparams.SlotsPerDump, one)
	firstInfo := writeRootSeg(t, dirs, kv.PQRegistrations, 0, pqFileEnd, first)
	writeRootSeg(t, dirs, kv.PQRegistrations, pqFileEnd, 2*pqFileEnd, second)
	_, rest, ok := strings.Cut(filepath.Base(firstInfo.Path), "-")
	require.True(t, ok)
	newerVersion := filepath.Join(filepath.Dir(firstInfo.Path), "v2.0-"+rest)
	require.NoError(t, os.Rename(firstInfo.Path, newerVersion))

	require.NoError(t, CheckPQRegistrations(t.Context(), dirs, hezeAtSlot4Config()), "files are replayed by slot, not by file name")
}
