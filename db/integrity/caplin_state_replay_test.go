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
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/ethconfig"
)

const (
	replayFixtureSlots     = uint64(1_000)
	replayCorruptSlot      = uint64(96)
	replayFirstBlockSlot   = uint64(65)
	replayLastBlockSlot    = uint64(160)
	replayFixtureValidator = 256
)

type caplinStateReplayFixture struct {
	cfg           *clparams.BeaconChainConfig
	dirs          datadir.Dirs
	db            kv.RwDB
	blocks        *tests.MockBlockReader
	genesis       *state.CachingBeaconState
	genesisRoot   common.Hash
	stateRoot     common.Hash
	blockStates   map[uint64]common.Hash
	finalizedSlot uint64
}

func newCaplinStateReplayFixture(t *testing.T) *caplinStateReplayFixture {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	blocks, preState, postState := tests.GetBellatrixRandom()
	require.Equal(t, replayFirstBlockSlot, blocks[0].Block.Slot)
	require.Equal(t, replayLastBlockSlot, blocks[len(blocks)-1].Block.Slot)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)
	syncedData := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, syncedData.OnHeadState(postState))
	dirs := datadir.New(t.TempDir())
	stateSn := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, dirs, snapshotsync.MakeCaplinStateSnapshotsTypes(db, &cfg), log.New())
	defer stateSn.Close()
	a := antiquary.NewAntiquary(t.Context(), nil, preState, state_accessors.NewStaticValidatorTable(), &cfg, dirs, nil, db, stateSn, nil, reader, syncedData, log.New(), true, true, true, false, nil)
	require.NoError(t, a.IncrementBeaconState(t.Context(), replayLastBlockSlot+33))

	genesisStateRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	genesisBlockRoot := blocks[0].Block.ParentRoot
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if padErr := tests.PadReplayRows(tx, blocks, replayFixtureSlots, cfg.SlotsPerEpoch, genesisStateRoot); padErr != nil {
			return padErr
		}
		active, getErr := tx.GetOne(kv.ActiveValidatorIndicies, base_encoding.Encode64ToBytes4(3*cfg.SlotsPerEpoch))
		if getErr != nil {
			return getErr
		}
		for epoch := range uint64(3) {
			key := base_encoding.Encode64ToBytes4(epoch * cfg.SlotsPerEpoch)
			v, getErr := tx.GetOne(kv.ActiveValidatorIndicies, key)
			if getErr != nil {
				return getErr
			}
			if len(v) != 0 {
				continue
			}
			if putErr := tx.Put(kv.ActiveValidatorIndicies, key, bytes.Clone(active)); putErr != nil {
				return putErr
			}
		}
		return nil
	}))
	require.NoError(t, stateSn.DumpCaplinState(t.Context(), replayFixtureSlots, replayFixtureSlots, 0, dirs, 1, log.LvlCrit, log.New()))

	words := make(map[uint64][]byte, len(blocks))
	blockStates := make(map[uint64]common.Hash, len(blocks))
	for _, block := range blocks {
		blockStates[block.Block.Slot] = block.Block.StateRoot
		words[block.Block.Slot] = encodeBeaconBlockSnapshot(t, block)
	}
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, replayFixtureSlots, func(slot uint64) []byte { return words[slot] })

	require.NoError(t, genesisdb.NewGenesisDB(&cfg, dirs.CaplinGenesis).Initialize(preState))

	f := &caplinStateReplayFixture{cfg: &cfg, dirs: dirs, db: db, blocks: reader, genesis: preState, genesisRoot: genesisBlockRoot, stateRoot: genesisStateRoot, blockStates: blockStates, finalizedSlot: postState.Slot()}
	f.writeFinalizedState(t, postState)
	return f
}

func (f *caplinStateReplayFixture) finalizedStatePath() string {
	return filepath.Join(f.dirs.CaplinLatest, clparams.LatestFinalizedStateFileName)
}

func (f *caplinStateReplayFixture) writeFinalizedState(t *testing.T, finalized *state.CachingBeaconState) {
	t.Helper()
	encoded, err := finalized.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(f.finalizedStatePath(), utils.CompressSnappy(encoded), 0o644))
}

func (f *caplinStateReplayFixture) corruptStateWord(t *testing.T, table snaptype.Type, slot uint64, change func(word []byte) []byte) {
	t.Helper()
	segments, err := caplinSnapshotFiles(f.dirs.SnapCaplin, table.Enum(), ".seg")
	require.NoError(t, err)
	require.Len(t, segments, 1)
	d, err := seg.NewDecompressor(segments[0])
	require.NoError(t, err)
	var words [][]byte
	for g := d.MakeGetter(); g.HasNext(); {
		word, _ := g.Next(nil)
		words = append(words, word)
	}
	d.Close()
	require.Len(t, words, int(replayFixtureSlots))
	require.NotEmpty(t, words[slot])
	changed := change(bytes.Clone(words[slot]))
	require.NotEqual(t, words[slot], changed)
	words[slot] = changed

	compressed := snapshotsync.MakeCaplinStateSnapshotsTypes(nil, f.cfg).Compression[table.Name()]
	c, err := seg.NewCompressor(t.Context(), "test", segments[0], f.dirs.Tmp, seg.DefaultCfg, log.LvlCrit, log.New())
	require.NoError(t, err)
	defer c.Close()
	for _, word := range words {
		if compressed {
			require.NoError(t, c.AddWord(word))
		} else {
			require.NoError(t, c.AddUncompressedWord(word))
		}
	}
	require.NoError(t, c.Compress())
	indexes, err := caplinSnapshotFiles(f.dirs.SnapCaplin, table.Enum(), ".idx")
	require.NoError(t, err)
	for _, index := range indexes {
		require.NoError(t, dir.RemoveFile(index))
	}
	openAllCaplinStateSnapshots(t, f.dirs, f.cfg, true).Close()
}

func addOneGweiToFirstBalance(t *testing.T) func([]byte) []byte {
	return func(word []byte) []byte {
		deltas, err := base_encoding.ApplyCompressedSerializedUint64ListDiff(nil, nil, word, false)
		require.NoError(t, err)
		require.Len(t, deltas, replayFixtureValidator*8)
		deltas[0]++
		var out bytes.Buffer
		require.NoError(t, base_encoding.ComputeCompressedSerializedUint64ListDiff(&out, make([]byte, len(deltas)), deltas))
		return out.Bytes()
	}
}

func (f *caplinStateReplayFixture) corruptBalanceDiff(t *testing.T) {
	t.Helper()
	f.corruptStateWord(t, snaptype.ValidatorBalance, replayCorruptSlot, addOneGweiToFirstBalance(t))
}

func (f *caplinStateReplayFixture) corruptValidatorEvent(t *testing.T) {
	t.Helper()
	f.corruptStateWord(t, snaptype.StateEvents, f.genesis.Slot(), func(word []byte) []byte {
		require.Zero(t, word[0])
		word[9]++
		return word
	})
}

func (f *caplinStateReplayFixture) addHistoricalRoot(t *testing.T, epochSlot uint64) {
	t.Helper()
	f.corruptStateWord(t, snaptype.EpochData, epochSlot, func(word []byte) []byte {
		data := &state_accessors.EpochData{BeaconConfig: f.cfg, Version: clparams.BellatrixVersion}
		require.NoError(t, data.Deserialize(bytes.NewReader(word)))
		data.HistoricalRootsLength = 1
		var out bytes.Buffer
		require.NoError(t, data.Serialize(&out))
		return out.Bytes()
	})
}

func (f *caplinStateReplayFixture) replay(ctx context.Context, t *testing.T, ratio float64, seed int64, failFast bool, blocks freezeblocks.BeaconSnapshotReader) ([]*log.Record, error) {
	t.Helper()
	records := make(chan *log.Record, 4096)
	logger := log.New()
	logger.SetHandler(log.ChannelHandler(records))
	states := openAllCaplinStateSnapshots(t, f.dirs, f.cfg, false)
	defer states.Close()
	err := CheckCaplinStateReplay(ctx, SamplerCfg{Seed: seed, SampleRatio: ratio}, f.dirs, f.db, states, blocks, f.cfg, failFast, logger)
	var out []*log.Record
	for len(records) > 0 {
		out = append(out, <-records)
	}
	return out, err
}

func reportedStateRootErrors(records []*log.Record) []string {
	var out []string
	for _, r := range records {
		if r.Lvl == log.LvlError && r.Msg == "[integrity] CaplinStateReplay" {
			out = append(out, fmt.Sprint(r.Ctx...))
		}
	}
	return out
}

func TestCheckCaplinStateReplayPassesGoodSegments(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	records, err := f.replay(t.Context(), t, 1, 1, false, f.blocks)
	require.NoError(t, err)
	require.Empty(t, reportedStateRootErrors(records))
	require.Equal(t, []any{"states", uint64(len(f.blockStates)), "lastSlot", replayFixtureSlots - 1, "sampledWithoutBlock", replayFixtureSlots - uint64(len(f.blockStates)), "withoutHistory", uint64(0), "withoutBody", uint64(0)}, comparedStates(records))
}

func TestCheckCaplinStateReplayFailsOnChangedWord(t *testing.T) {
	for _, tc := range []struct {
		name     string
		corrupt  func(*caplinStateReplayFixture, *testing.T)
		firstBad uint64
	}{
		{name: "balance diff", corrupt: (*caplinStateReplayFixture).corruptBalanceDiff, firstBad: replayCorruptSlot},
		{name: "validator event", corrupt: (*caplinStateReplayFixture).corruptValidatorEvent, firstBad: replayFirstBlockSlot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCaplinStateReplayFixture(t)
			tc.corrupt(f, t)

			states := openAllCaplinStateSnapshots(t, f.dirs, f.cfg, false)
			require.NoError(t, CheckCaplinStateWithBlocks(t.Context(), states, openReviewBeaconSnapshots(t, f.dirs, f.cfg), f.cfg, &f.genesisRoot, &f.stateRoot, false, log.New()))
			require.NoError(t, CheckCaplinStateRoots(t.Context(), f.dirs, false, log.New()))

			_, err := f.replay(t.Context(), t, 1, 1, true, f.blocks)
			require.ErrorContains(t, err, fmt.Sprintf("CaplinStateReplay: slot %d: expected state root %s, got 0x", tc.firstBad, f.blockStates[tc.firstBad].Hex()))

			records, err := f.replay(t.Context(), t, 1, 1, false, f.blocks)
			require.Error(t, err)
			require.Len(t, reportedStateRootErrors(records), int(replayLastBlockSlot-tc.firstBad+1))
		})
	}
}

func TestCheckCaplinStateReplayReportsTruncatedEvents(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	f.corruptStateWord(t, snaptype.StateEvents, f.genesis.Slot(), func(word []byte) []byte { return word[:5] })
	_, err := f.replay(t.Context(), t, 1, 1, true, f.blocks)
	require.ErrorContains(t, err, "panic while rebuilding state")
	require.ErrorContains(t, err, "validator_events.go:")
	require.NotErrorIs(t, err, ErrSkipped)
}

func TestCheckCaplinStateReplaySameSeedPicksSameSlots(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	f.corruptBalanceDiff(t)
	slotsOf := func(seed int64) []string {
		records, err := f.replay(t.Context(), t, 0.2, seed, false, f.blocks)
		require.Error(t, err)
		return reportedStateRootErrors(records)
	}
	first := slotsOf(1)
	require.NotEmpty(t, first)
	require.Less(t, len(first), int(replayLastBlockSlot-replayCorruptSlot+1))
	require.Equal(t, first, slotsOf(1))
	require.NotEqual(t, first, slotsOf(2))
}

type cancellingBeaconReader struct {
	freezeblocks.BeaconSnapshotReader
	cancelAt uint64
	cancel   context.CancelFunc
	highest  uint64
}

func (r *cancellingBeaconReader) ReadBeaconBlockBodyBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	r.highest = max(r.highest, slot)
	if slot == r.cancelAt {
		r.cancel()
	}
	return r.BeaconSnapshotReader.ReadBeaconBlockBodyBySlot(ctx, tx, slot)
}

func TestCheckCaplinStateReplayStopsOnCancelledContext(t *testing.T) {
	f := newCaplinStateReplayFixture(t)

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := f.replay(cancelled, t, 1, 1, false, f.blocks)
	require.ErrorIs(t, err, context.Canceled)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	blocks := &cancellingBeaconReader{BeaconSnapshotReader: f.blocks, cancelAt: replayCorruptSlot, cancel: cancel}
	records, err := f.replay(ctx, t, 1, 1, false, blocks)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, replayCorruptSlot, blocks.highest)
	require.Empty(t, reportedStateRootErrors(records))
}

func TestCheckCaplinStateReplaySkipsWithoutSegments(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	err := CheckCaplinStateReplay(t.Context(), SamplerCfg{Seed: 1, SampleRatio: 1}, dirs, mdbxtest.NewTestDB(t, dbcfg.ChainDB), openAllCaplinStateSnapshots(t, dirs, &cfg, false), nil, &cfg, false, log.New())
	require.ErrorIs(t, err, ErrSkipped)
}

func TestCheckCaplinStateReplayRunsWithoutAFinalizedState(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	records, err := f.replay(t.Context(), t, 1, 1, false, f.blocks)
	require.NoError(t, err)
	require.Equal(t, []any{"file", f.finalizedStatePath(), "slot", f.finalizedSlot}, loggedContext(records, "[integrity] CaplinStateReplay: loaded local finalized state"))

	require.NoError(t, dir.RemoveFile(f.finalizedStatePath()))
	records, err = f.replay(t.Context(), t, 1, 1, false, f.blocks)
	require.NoError(t, err)
	require.NotEmpty(t, loggedContext(records, "[integrity] CaplinStateReplay: no local finalized state loaded"))
	require.Equal(t, []any{"states", uint64(len(f.blockStates))}, comparedStates(records)[:2])

	require.NoError(t, os.WriteFile(f.finalizedStatePath(), []byte("not a state"), 0o644))
	records, err = f.replay(t.Context(), t, 1, 1, false, f.blocks)
	require.NoError(t, err)
	require.NotEmpty(t, loggedContext(records, "[integrity] CaplinStateReplay: no local finalized state loaded"))

	_, _, foreign := tests.GetBellatrixRandom()
	foreignRoot := foreign.GenesisValidatorsRoot()
	foreignRoot[0] ^= 1
	foreign.SetGenesisValidatorsRoot(foreignRoot)
	f.writeFinalizedState(t, foreign)
	records, err = f.replay(t.Context(), t, 1, 1, false, f.blocks)
	require.NoError(t, err)
	require.Empty(t, loggedContext(records, "[integrity] CaplinStateReplay: loaded local finalized state"))
	var mismatch *raw.GenesisValidatorsRootMismatchError
	require.ErrorAs(t, loggedContext(records, "[integrity] CaplinStateReplay: no local finalized state loaded")[3].(error), &mismatch)
	require.Equal(t, f.genesis.GenesisValidatorsRoot(), mismatch.Expected)
}

func TestCheckCaplinStateReplayNamesTheFinalizedStateThatLacksHistory(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	f.addHistoricalRoot(t, replayCorruptSlot)
	_, err := f.replay(t.Context(), t, 1, 1, true, f.blocks)
	require.ErrorContains(t, err, fmt.Sprintf("finalized state %s at slot %d: HistoricalRootElementAtIndex: index out of range", f.finalizedStatePath(), f.finalizedSlot))
	require.NotErrorIs(t, err, ErrSkipped)

	require.NoError(t, os.WriteFile(f.finalizedStatePath(), []byte("not a state"), 0o644))
	records, err := f.replay(t.Context(), t, 1, 1, false, f.blocks)
	require.ErrorContains(t, err, fmt.Sprintf("slot %d: rebuild state: failed to read historical root at index 0: no finalized state loaded from %s: local finalized state is corrupt", replayCorruptSlot, f.finalizedStatePath()))
	require.NotContains(t, err.Error(), synced_data.ErrNotSynced.Error())
	require.NotErrorIs(t, err, ErrSkipped)
	require.Len(t, reportedStateRootErrors(records), int(f.cfg.SlotsPerEpoch))
}

func TestCheckCaplinStateReplayDoesNotFailSlotsThatNeedAMissingFinalizedState(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	f.addHistoricalRoot(t, replayCorruptSlot)
	require.NoError(t, dir.RemoveFile(f.finalizedStatePath()))

	t.Run("other states are compared", func(t *testing.T) {
		records, err := f.replay(t.Context(), t, 1, 1, true, f.blocks)
		require.NoError(t, err)
		require.Empty(t, reportedStateRootErrors(records))
		require.Equal(t, []any{"states", uint64(len(f.blockStates)) - f.cfg.SlotsPerEpoch, "lastSlot", replayFixtureSlots - 1, "sampledWithoutBlock", replayFixtureSlots - uint64(len(f.blockStates)), "withoutHistory", f.cfg.SlotsPerEpoch, "withoutBody", uint64(0)}, comparedStates(records))
		warning := fmt.Sprint(loggedContext(records, "[integrity] CaplinStateReplay: states that need history were not checked")...)
		require.Contains(t, warning, fmt.Sprint("states", f.cfg.SlotsPerEpoch))
		require.Contains(t, warning, f.finalizedStatePath())
	})

	t.Run("no other state has a block", func(t *testing.T) {
		tx, err := f.db.BeginRo(t.Context())
		require.NoError(t, err)
		defer tx.Rollback()
		block, err := f.blocks.ReadBeaconBlockBodyBySlot(t.Context(), tx, replayCorruptSlot)
		require.NoError(t, err)
		blocks := &oneBlockReader{BeaconSnapshotReader: f.blocks, block: block}
		_, err = f.replay(t.Context(), t, 1, 1, true, blocks)
		require.ErrorIs(t, err, ErrSkipped)
		require.ErrorContains(t, err, f.finalizedStatePath())
		require.Equal(t, int(replayFixtureSlots), blocks.reads)
	})
}

type prunedExecutionBodies struct {
	snapshot_format.ExecutionBlockReaderByNumber
	blocks      map[common.Hash]*cltypes.SignedBeaconBlock
	prunedBelow uint64
	reads       int
}

func (p *prunedExecutionBodies) TransactionsAndWithdrawals(number uint64, hash common.Hash) (*solid.TransactionsSSZ, *solid.ListSSZ[*cltypes.Withdrawal], error) {
	p.reads++
	block := p.blocks[hash]
	if block.Block.Slot < p.prunedBelow {
		return nil, nil, fmt.Errorf("%w for block %d (%x)", snapshot_format.ErrExecutionBodyNotFound, number, hash)
	}
	payload := block.Block.Body.ExecutionPayload
	return payload.Transactions, payload.Withdrawals, nil
}

func (f *caplinStateReplayFixture) prunedBlocks(t *testing.T, prunedBelow uint64) (freezeblocks.BeaconSnapshotReader, *prunedExecutionBodies) {
	t.Helper()
	bodies := &prunedExecutionBodies{blocks: make(map[common.Hash]*cltypes.SignedBeaconBlock), prunedBelow: prunedBelow}
	for _, block := range f.blocks.U {
		hash := block.Block.Body.ExecutionPayload.BlockHash
		require.NotEqual(t, common.Hash{}, hash)
		bodies.blocks[hash] = block
	}
	require.Len(t, bodies.blocks, len(f.blocks.U))
	return freezeblocks.NewBeaconSnapshotReader(openReviewBeaconSnapshots(t, f.dirs, f.cfg), bodies, f.cfg), bodies
}

func TestCheckCaplinStateReplayDoesNotFailSlotsWithoutAnExecutionBody(t *testing.T) {
	f := newCaplinStateReplayFixture(t)

	t.Run("newer states are compared", func(t *testing.T) {
		blocks, _ := f.prunedBlocks(t, replayCorruptSlot)
		records, err := f.replay(t.Context(), t, 1, 1, true, blocks)
		require.NoError(t, err)
		require.Empty(t, reportedStateRootErrors(records))
		pruned := replayCorruptSlot - replayFirstBlockSlot
		require.Equal(t, []any{"states", uint64(len(f.blockStates)) - pruned, "lastSlot", replayFixtureSlots - 1, "sampledWithoutBlock", replayFixtureSlots - uint64(len(f.blockStates)), "withoutHistory", uint64(0), "withoutBody", pruned, "firstWithoutBody", replayFirstBlockSlot}, comparedStates(records))
	})

	t.Run("the draw has only pruned states", func(t *testing.T) {
		const ratio = 0.001
		isPruned := func(slot uint64) bool { return slot >= replayFirstBlockSlot && slot < replayCorruptSlot }
		isKept := func(slot uint64) bool { return slot >= replayCorruptSlot && slot <= replayLastBlockSlot }
		seed := seedDrawing(t, ratio, replayFixtureSlots, func(drawn []uint64) bool {
			return slices.ContainsFunc(drawn, isPruned) && !slices.ContainsFunc(drawn, isKept)
		})
		blocks, _ := f.prunedBlocks(t, replayCorruptSlot)
		records, err := f.replay(t.Context(), t, ratio, seed, true, blocks)
		require.NoError(t, err)
		require.Equal(t, []any{"states", uint64(1)}, comparedStates(records)[:2])
	})

	t.Run("no state has a body", func(t *testing.T) {
		for _, tc := range []struct {
			ratio float64
			first uint64
			reads int
		}{
			{ratio: 1, first: replayFirstBlockSlot, reads: len(f.blockStates) + 1},
			{ratio: 1e-12, first: replayLastBlockSlot, reads: 1},
		} {
			blocks, bodies := f.prunedBlocks(t, replayLastBlockSlot+1)
			_, err := f.replay(t.Context(), t, tc.ratio, 1, true, blocks)
			require.ErrorIs(t, err, ErrSkipped)
			require.ErrorIs(t, err, snapshot_format.ErrExecutionBodyNotFound)
			require.ErrorContains(t, err, fmt.Sprintf("slot %d:", tc.first))
			require.Equal(t, tc.reads, bodies.reads)
		}
	})
}

func TestCheckCaplinStateReplayFailsAWrongStateAfterSlotsWithoutAnExecutionBody(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	f.corruptBalanceDiff(t)
	blocks, _ := f.prunedBlocks(t, replayCorruptSlot)

	for _, failFast := range []bool{true, false} {
		t.Run(fmt.Sprintf("failFast=%t", failFast), func(t *testing.T) {
			_, err := f.replay(t.Context(), t, 1, 1, failFast, blocks)
			require.ErrorContains(t, err, fmt.Sprintf("slot %d: expected state root %s, got 0x", replayCorruptSlot, f.blockStates[replayCorruptSlot].Hex()))
		})
	}
}

type oneBlockReader struct {
	freezeblocks.BeaconSnapshotReader
	block *cltypes.SignedBeaconBlock
	reads int
}

func (r *oneBlockReader) ReadBeaconBlockBodyBySlot(_ context.Context, _ kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	r.reads++
	if slot != r.block.Block.Slot {
		return nil, nil
	}
	return r.block, nil
}

func TestCheckCaplinStateReplayTakesHistoricalRootsFromTheFinalizedState(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	historicalRoot := common.Hash{0x11}
	tx, err := f.db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	states := openAllCaplinStateSnapshots(t, f.dirs, f.cfg, false)
	reader, err := newCaplinStateReplayReader(t.Context(), f.dirs, states, f.blocks, f.cfg, log.New())
	require.NoError(t, err)
	rebuilt, err := reader.ReadHistoricalState(t.Context(), tx, replayCorruptSlot)
	require.NoError(t, err)
	rebuilt.AddHistoricalRoot(historicalRoot)
	want, err := rebuilt.HashSSZ()
	require.NoError(t, err)
	states.Close()

	f.addHistoricalRoot(t, replayCorruptSlot)
	_, _, finalized := tests.GetBellatrixRandom()
	finalized.AddHistoricalRoot(historicalRoot)
	f.writeFinalizedState(t, finalized)

	original, err := f.blocks.ReadBeaconBlockBodyBySlot(t.Context(), tx, replayCorruptSlot)
	require.NoError(t, err)
	body := *original.Block
	body.StateRoot = want
	block := *original
	block.Block = &body
	records, err := f.replay(t.Context(), t, 1, 1, false, &oneBlockReader{BeaconSnapshotReader: f.blocks, block: &block})
	require.NoError(t, err)
	require.Equal(t, []any{"states", uint64(1)}, comparedStates(records)[:2])
}

func TestCheckCaplinStateReplayKeepsTheSlotErrorWhenCancelled(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	f.corruptBalanceDiff(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	blocks := &cancellingBeaconReader{BeaconSnapshotReader: f.blocks, cancelAt: replayCorruptSlot, cancel: cancel}
	_, err := f.replay(ctx, t, 1, 1, false, blocks)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, fmt.Sprintf("slot %d: expected state root %s, got 0x", replayCorruptSlot, f.blockStates[replayCorruptSlot].Hex()))
}

func TestCheckCaplinStateReplayWarnsWhenATableEndsEarly(t *testing.T) {
	const warning = "[integrity] CaplinStateReplay: a state table ends early, later slots are not sampled"
	f := newCaplinStateReplayFixture(t)
	records, err := f.replay(t.Context(), t, 1, 1, false, f.blocks)
	require.NoError(t, err)
	require.Empty(t, loggedContext(records, warning))

	for _, ext := range []string{".seg", ".idx"} {
		files, listErr := caplinSnapshotFiles(f.dirs.SnapCaplin, snaptype.ValidatorBalance.Enum(), ext)
		require.NoError(t, listErr)
		require.Len(t, files, 1)
		content, readErr := os.ReadFile(files[0])
		require.NoError(t, readErr)
		later := strings.Replace(files[0], "-000000-000001-", "-000001-000002-", 1)
		require.NotEqual(t, files[0], later)
		require.NoError(t, os.WriteFile(later, content, 0o644))
	}
	records, err = f.replay(t.Context(), t, 1, 1, false, f.blocks)
	require.NoError(t, err)
	require.Equal(t, []any{"lastSlot", replayFixtureSlots - 1, "highestTableEnd", 2*replayFixtureSlots - 1}, loggedContext(records, warning))
}

func TestCheckCaplinStateReplayCountsOnlyComparedStates(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	f.addHistoricalRoot(t, replayCorruptSlot)
	records, err := f.replay(t.Context(), t, 1, 1, false, f.blocks)
	require.ErrorContains(t, err, fmt.Sprintf("slot %d: rebuild state: failed to read historical root at index 0", replayCorruptSlot))
	notRebuilt := len(reportedStateRootErrors(records))
	require.Equal(t, int(f.cfg.SlotsPerEpoch), notRebuilt)
	require.Equal(t, []any{"states", uint64(len(f.blockStates) - notRebuilt), "lastSlot", replayFixtureSlots - 1, "sampledWithoutBlock", replayFixtureSlots - uint64(len(f.blockStates)), "withoutHistory", uint64(0), "withoutBody", uint64(0)}, comparedStates(records))
}

func TestCheckCaplinStateReplayFailsWhenNoSlotCanBeCompared(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	for _, tc := range []struct {
		name  string
		ratio float64
	}{
		{name: "nothing drawn", ratio: 1e-12},
		{name: "every slot drawn", ratio: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.replay(t.Context(), t, tc.ratio, 1, false, tests.NewMockBlockReader())
			require.ErrorContains(t, err, "compared no state")
			require.NotErrorIs(t, err, ErrSkipped)
		})
	}
}

func loggedContext(records []*log.Record, msg string) []any {
	for _, r := range records {
		if r.Msg == msg {
			return r.Ctx
		}
	}
	return nil
}

func comparedStates(records []*log.Record) []any {
	return loggedContext(records, "[integrity] CaplinStateReplay: compared state roots")
}

func seedDrawing(t *testing.T, ratio float64, limit uint64, match func(drawn []uint64) bool) int64 {
	t.Helper()
	for seed := range int64(1_000_000) {
		if match(slices.Collect((SamplerCfg{Seed: seed, SampleRatio: ratio}).NewSampler().BlockNums(0, limit))) {
			return seed
		}
	}
	t.Fatal("no seed matches")
	return 0
}

func TestCheckCaplinStateReplayComparesOneSlotWhenTheDrawHasNoBlock(t *testing.T) {
	const ratio = 0.001
	hasBlock := func(slot uint64) bool { return slot >= replayFirstBlockSlot && slot <= replayLastBlockSlot }
	draws := []struct {
		name string
		seed int64
	}{
		{name: "nothing drawn", seed: seedDrawing(t, ratio, replayFixtureSlots, func(drawn []uint64) bool { return len(drawn) == 0 })},
		{name: "only slots without a block drawn", seed: seedDrawing(t, ratio, replayFixtureSlots, func(drawn []uint64) bool {
			return len(drawn) > 0 && !slices.ContainsFunc(drawn, hasBlock)
		})},
	}
	f := newCaplinStateReplayFixture(t)
	for _, draw := range draws {
		records, err := f.replay(t.Context(), t, ratio, draw.seed, false, f.blocks)
		require.NoError(t, err, draw.name)
		sampled := slices.Collect((SamplerCfg{Seed: draw.seed, SampleRatio: ratio}).NewSampler().BlockNums(0, replayFixtureSlots))
		require.Equal(t, []any{"states", uint64(1), "lastSlot", replayFixtureSlots - 1, "sampledWithoutBlock", uint64(len(sampled)), "withoutHistory", uint64(0), "withoutBody", uint64(0)}, comparedStates(records), draw.name)
	}

	f.corruptStateWord(t, snaptype.ValidatorBalance, replayLastBlockSlot, addOneGweiToFirstBalance(t))
	for _, draw := range draws {
		_, err := f.replay(t.Context(), t, ratio, draw.seed, false, f.blocks)
		require.ErrorContains(t, err, fmt.Sprintf("slot %d: expected state root %s, got 0x", replayLastBlockSlot, f.blockStates[replayLastBlockSlot].Hex()), draw.name)
	}
}

type cancelOnFirstDone struct {
	context.Context
	cancel context.CancelFunc
}

func (c cancelOnFirstDone) Done() <-chan struct{} {
	c.cancel()
	return c.Context.Done()
}

func TestCheckCaplinStateReplayCancelsTheValidatorTableScan(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := f.replay(cancelOnFirstDone{Context: ctx, cancel: cancel}, t, 1, 1, false, f.blocks)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "build the validator table from state events")
}

type panickingBeaconReader struct {
	freezeblocks.BeaconSnapshotReader
}

func (panickingBeaconReader) ReadBeaconBlockBodyBySlot(context.Context, kv.Tx, uint64) (*cltypes.SignedBeaconBlock, error) {
	panic("boom")
}

func TestCheckCaplinStateReplayReportsAPanicAtASlot(t *testing.T) {
	f := newCaplinStateReplayFixture(t)
	_, err := f.replay(t.Context(), t, 1, 1, true, panickingBeaconReader{f.blocks})
	require.ErrorContains(t, err, "CaplinStateReplay: slot 0: panic while rebuilding state: boom")
	require.ErrorContains(t, err, "caplin_state_replay_test.go:")
	require.NotErrorIs(t, err, ErrSkipped)
}
