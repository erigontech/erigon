// Copyright 2024 The Erigon Authors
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

package antiquary

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
)

func TestShouldBackoffTruncatedValidatorTable(t *testing.T) {
	table := state_accessors.NewStaticValidatorTable()
	table.SetSlot(96)
	_, err := table.CopyValidatorsAtSlot(96, 1, 10, false)
	require.Error(t, err)
	require.True(t, shouldBackoffHistoricalStateRead(err))
}

func TestShouldBackoffHistoricalStateRead(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "missing GLOAS data", err: historical_states_reader.ErrMissingGloasData, want: true},
		{name: "missing history vector", err: historical_states_reader.ErrMissingHistoryVectorData, want: true},
		{name: "missing randao mix", err: historical_states_reader.ErrRandaoMixUnavailable, want: true},
		{name: "missing active set", err: historical_states_reader.ErrActiveIndiciesUnavailable, want: true},
		{name: "corrupt queue diff", err: base_encoding.ErrCorruptQueueDiff, want: true},
		{name: "history rebuild required", err: state_accessors.ErrHistoryRebuildRequired, want: true},
		{name: "generic error", err: errors.New("read failed"), want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := fmt.Errorf("failed to read builders: %w", test.err)
			require.Equal(t, test.want, shouldBackoffHistoricalStateRead(err))
		})
	}
}

func runTest(t *testing.T, blocks []*cltypes.SignedBeaconBlock, preState, postState *state.CachingBeaconState) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)
	sn := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, sn.OnHeadState(postState))
	ctx := context.Background()
	vt := state_accessors.NewStaticValidatorTable()
	a := NewAntiquary(ctx, nil, preState, vt, &clparams.MainnetBeaconConfig, datadir.New(t.TempDir()), nil, db, nil, nil, reader, sn, log.New(), true, true, true, false, 0, nil, nil)
	require.NoError(t, a.IncrementBeaconState(ctx, blocks[len(blocks)-1].Block.Slot+33))
}

type cancelingBlockReader struct {
	freezeblocks.BeaconSnapshotReader
	cancel   context.CancelFunc
	cancelAt uint64
	reads    int
}

func (r *cancelingBlockReader) ReadBlockBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	r.reads++
	if slot < r.cancelAt {
		return r.BeaconSnapshotReader.ReadBlockBySlot(ctx, tx, slot)
	}
	r.cancel()
	return nil, nil
}

func TestIncrementBeaconStateStopsBetweenSlots(t *testing.T) {
	smallBuffers := etl.SmallSortableBuffers
	etl.SmallSortableBuffers = etl.NewAllocator(&sync.Pool{New: func() any { return etl.NewSortableBuffer(1) }})
	t.Cleanup(func() { etl.SmallSortableBuffers = smallBuffers })

	for _, tc := range []struct {
		name   string
		rotate bool
	}{
		{name: "first slot"},
		{name: "after a batch rotation", rotate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocks, preState, postState := tests.GetCapellaRandom()
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reader := &cancelingBlockReader{BeaconSnapshotReader: tests.LoadChain(blocks, db, t)}
			syncedData := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
			require.NoError(t, syncedData.OnHeadState(postState))
			dirs := datadir.New(t.TempDir())
			a := NewAntiquary(ctx, nil, preState, state_accessors.NewStaticValidatorTable(), &clparams.MainnetBeaconConfig, dirs, nil, db, nil, nil, reader, syncedData, log.New(), true, true, true, false, 0, nil, nil)

			firstSlot := preState.Slot() + 1
			cancelAt, wantProgress := firstSlot, uint64(0)
			if tc.rotate {
				cancelAt, wantProgress = blocks[1].Block.Slot+1, blocks[0].Block.Slot
				a.maxSlotsPerCommit = blocks[1].Block.Slot - firstSlot
			}
			reader.cancelAt = cancelAt
			spillPattern := filepath.Join(dirs.Tmp, "erigon-sortable-buf-*")
			var spilled []string
			var spillErr error
			reader.cancel = func() {
				spilled, spillErr = filepath.Glob(spillPattern)
				cancel()
			}

			err := a.IncrementBeaconState(ctx, cancelAt+2)
			require.Equal(t, int(cancelAt-firstSlot)+1, reader.reads)
			require.ErrorIs(t, err, context.Canceled)
			require.NoError(t, spillErr)
			require.NotEmpty(t, spilled)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				progress, err := state_accessors.GetStateProcessingProgress(tx)
				require.Equal(t, wantProgress, progress)
				return err
			}))
			files, err := filepath.Glob(spillPattern)
			require.NoError(t, err)
			require.Empty(t, files)
		})
	}
}

func TestStateAntiquaryElectra(t *testing.T) {
	blocks, preState, postState := tests.GetElectraRandom()
	runTest(t, blocks, preState, postState)
}

func TestStateAntiquaryCapella(t *testing.T) {
	blocks, preState, postState := tests.GetCapellaRandom()
	runTest(t, blocks, preState, postState)
}

func TestStateAntiquaryBellatrix(t *testing.T) {
	blocks, preState, postState := tests.GetBellatrixRandom()
	runTest(t, blocks, preState, postState)
}

func TestStateAntiquaryPhase0(t *testing.T) {
	blocks, preState, postState := tests.GetPhase0Random()
	runTest(t, blocks, preState, postState)
}

type finalityReadDB struct {
	kv.RwDB
	firstFinalityRead     chan struct{}
	firstFinalityReadOnce sync.Once
}

func (d *finalityReadDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	tx, err := d.RwDB.BeginRo(ctx) //nolint:gocritic
	if err != nil {
		return nil, err
	}
	return &finalityReadTx{Tx: tx, onRead: func() {
		d.firstFinalityReadOnce.Do(func() { close(d.firstFinalityRead) })
	}}, nil
}

type finalityReadTx struct {
	kv.Tx
	onRead func()
}

func (tx *finalityReadTx) GetOne(table string, key []byte) ([]byte, error) {
	value, err := tx.Tx.GetOne(table, key)
	if table == kv.HighestFinalized {
		tx.onRead()
	}
	return value, err
}

func TestLoopStatesReconstructsFinalizedSlot(t *testing.T) {
	blocks, preState, postState := tests.GetCapellaRandom()
	db := &finalityReadDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB), firstFinalityRead: make(chan struct{})}
	reader := tests.LoadChain(blocks, db, t)
	syncedData := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, syncedData.OnHeadState(postState))
	finalized := blocks[len(blocks)-1].Block.Slot
	require.Greater(t, finalized, uint64(0))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, finalized-1)
	}))

	a := NewAntiquary(t.Context(), nil, preState, state_accessors.NewStaticValidatorTable(), &clparams.MainnetBeaconConfig, datadir.New(t.TempDir()), nil, db, nil, nil, reader, syncedData, log.New(), true, true, true, false, 0, nil, nil)
	a.sn = &freezeblocks.CaplinSnapshots{}
	a.backfilled.Store(true)
	require.False(t, syncedData.Syncing())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		a.loopStates(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case <-db.firstFinalityRead:
	case <-done:
		t.Fatal("state loop stopped before its first finality read")
	case <-timer.C:
		t.Fatal("state loop did not perform its first finality read")
	}
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, finalized)
	}))

	var progress uint64
	var viewErr error
	require.Eventually(t, func() bool {
		viewErr = db.View(ctx, func(tx kv.Tx) error {
			var err error
			progress, err = state_accessors.GetStateProcessingProgress(tx)
			return err
		})
		return viewErr == nil && progress >= finalized
	}, 10*time.Second, 20*time.Millisecond)
	require.NoError(t, viewErr)
	require.Equal(t, finalized, progress)
}

type failingBeginRoDB struct {
	kv.RwDB
	reads  int
	failAt int
	err    error
}

func (d *failingBeginRoDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	d.reads++
	if d.reads == d.failAt {
		return nil, d.err
	}
	return d.RwDB.BeginRo(ctx)
}

func TestLoopStatesCancelDuringRetryDelay(t *testing.T) {
	_, _, postState := tests.GetCapellaRandom()
	db := &failingBeginRoDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB), failAt: 3, err: errors.New("injected state read failure")}
	syncedData := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, syncedData.OnHeadState(postState))
	a := NewAntiquary(t.Context(), nil, nil, nil, &clparams.MainnetBeaconConfig, datadir.New(t.TempDir()), nil, db, nil, nil, nil, syncedData, log.New(), true, true, true, false, 0, nil, nil)
	a.sn = &freezeblocks.CaplinSnapshots{}
	a.backfilled.Store(true)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		start := time.Now()
		done := make(chan struct{})
		go func() {
			a.loopStates(ctx)
			close(done)
		}()
		defer func() {
			cancel()
			<-done
		}()
		synctest.Wait()
		require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
			return beacon_indicies.WriteHighestFinalized(tx, 1)
		}))
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, db.failAt, db.reads)

		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("state loop did not exit during the retry delay")
		}
		require.Equal(t, 150*time.Millisecond, time.Since(start))
	})
}

func TestIncrementToFinalizedOverAMissedEpochStart(t *testing.T) {
	blocks, preState, postState := tests.GetElectraRandom()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)
	sn := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, sn.OnHeadState(postState))
	genesis, err := preState.Copy()
	require.NoError(t, err)
	a := NewAntiquary(context.Background(), nil, preState, state_accessors.NewStaticValidatorTable(), &clparams.MainnetBeaconConfig, datadir.New(t.TempDir()), nil, db, nil, nil, reader, sn, log.New(), true, true, true, false, 0, nil, nil)
	const missed = 8288
	require.Equal(t, uint64(8258), blocks[len(blocks)-2].Block.Slot)
	require.Equal(t, uint64(8290), blocks[len(blocks)-1].Block.Slot)
	ctx := context.Background()

	require.NoError(t, a.IncrementBeaconState(ctx, missed+1))
	require.NoError(t, a.IncrementBeaconState(ctx, missed+33))
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		validators := state_accessors.NewStaticValidatorTable()
		require.NoError(t, state_accessors.ReadValidatorsTable(tx, validators))
		historical := historical_states_reader.NewHistoricalStatesReader(&clparams.MainnetBeaconConfig, reader, validators, genesis, nil, sn)
		got, err := historical.ReadHistoricalState(ctx, tx, 8290)
		require.NoError(t, err)
		require.True(t, bytes.Equal(postState.RawBalances(nil), got.RawBalances(nil)), "historical balances at 8290 differ from the post-state")
		return nil
	}))
}

func TestIncrementToFinalizedOverAnEpochStartBlock(t *testing.T) {
	blocks, preState, postState := tests.GetCapellaRandom()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)
	sn := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, sn.OnHeadState(postState))
	genesis, err := preState.Copy()
	require.NoError(t, err)
	a := NewAntiquary(context.Background(), nil, preState, state_accessors.NewStaticValidatorTable(), &clparams.MainnetBeaconConfig, datadir.New(t.TempDir()), nil, db, nil, nil, reader, sn, log.New(), true, true, true, false, 0, nil, nil)
	require.Equal(t, uint64(8320), blocks[0].Block.Slot)
	last := blocks[len(blocks)-1].Block
	require.Equal(t, uint64(8383), last.Slot)
	ctx := context.Background()

	require.NoError(t, a.IncrementBeaconState(ctx, last.Slot+33))
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		validators := state_accessors.NewStaticValidatorTable()
		require.NoError(t, state_accessors.ReadValidatorsTable(tx, validators))
		historical := historical_states_reader.NewHistoricalStatesReader(&clparams.MainnetBeaconConfig, reader, validators, genesis, nil, sn)
		epochStart, err := historical.ReadHistoricalState(ctx, tx, blocks[0].Block.Slot)
		require.NoError(t, err)
		root, err := epochStart.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, blocks[0].Block.StateRoot, common.Hash(root))

		got, err := historical.ReadHistoricalState(ctx, tx, last.Slot)
		require.NoError(t, err)
		require.True(t, bytes.Equal(postState.RawBalances(nil), got.RawBalances(nil)), "historical balances differ from the post-state")
		require.True(t, bytes.Equal(postState.RawInactivityScores(nil), got.RawInactivityScores(nil)), "historical inactivity scores differ from the post-state")
		root, err = got.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, last.StateRoot, common.Hash(root))
		return nil
	}))
}

type commitCountingDB struct {
	kv.RwDB
	commits *atomic.Int64
}

func (d *commitCountingDB) BeginRw(ctx context.Context) (kv.RwTx, error) {
	tx, err := d.RwDB.BeginRw(ctx) //nolint:gocritic // wrapper returns the tx to the caller; it owns Rollback
	if err != nil {
		return nil, err
	}
	return &commitCountingTx{RwTx: tx, commits: d.commits}, nil
}

type commitCountingTx struct {
	kv.RwTx
	commits *atomic.Int64
}

func (t *commitCountingTx) Commit() error {
	t.commits.Add(1)
	return t.RwTx.Commit()
}

// A single antiquary run must reconstruct the same slots whether committed in
// one big transaction or in maxSlotsPerCommit-bounded batches, and the bounded
// run must flush more often — bounding the per-commit retired-page list is what
// keeps libmdbx's gc_fill_returned from overflowing on large DBs.
func TestStateAntiquaryCommitIsBounded(t *testing.T) {
	blocks, preState, postState := tests.GetCapellaRandom()
	to := blocks[len(blocks)-1].Block.Slot + 33

	run := func(maxSlotsPerCommit uint64) (commits int64, progress uint64) {
		db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
		reader := tests.LoadChain(blocks, db, t)
		sn := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
		require.NoError(t, sn.OnHeadState(postState))
		ctx := context.Background()
		vt := state_accessors.NewStaticValidatorTable()
		counter := &atomic.Int64{}
		countingDB := &commitCountingDB{RwDB: db, commits: counter}
		a := NewAntiquary(ctx, nil, preState, vt, &clparams.MainnetBeaconConfig, datadir.New(t.TempDir()), nil, countingDB, nil, nil, reader, sn, log.New(), true, true, true, false, 0, nil, nil)
		a.maxSlotsPerCommit = maxSlotsPerCommit
		require.NoError(t, a.IncrementBeaconState(ctx, to))
		require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
			var e error
			progress, e = state_accessors.GetStateProcessingProgress(tx)
			return e
		}))
		return counter.Load(), progress
	}

	singleCommits, singleProgress := run(1 << 62)
	boundedCommits, boundedProgress := run(8)

	require.Equal(t, singleProgress, boundedProgress)
	require.Greater(t, boundedCommits, singleCommits)
	require.GreaterOrEqual(t, boundedCommits, singleCommits+2)
}

func TestRecoveryBacksOffShortEffectiveBalanceDump(t *testing.T) {
	blocks, preState, postState := tests.GetBellatrixRandom()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 1
	cfg.BellatrixForkEpoch = 1
	cfg.InitializeForkSchedule()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)
	synced := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, synced.OnHeadState(postState))
	table := state_accessors.NewStaticValidatorTable()
	a := NewAntiquary(t.Context(), nil, preState, table, &cfg, datadir.New(t.TempDir()), nil, db, nil, nil, reader, synced, log.New(), true, true, false, false, 0, nil, nil)
	require.NoError(t, a.IncrementBeaconState(t.Context(), blocks[len(blocks)-1].Block.Slot+33))
	const candidate = uint64(clparams.SlotsPerDump)
	source := blocks[len(blocks)-1].Block.Slot
	reader.U[candidate] = blocks[len(blocks)-1]
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, row := range []struct {
			table string
			from  uint64
		}{{kv.SlotData, source}, {kv.EpochData, cfg.RoundSlotToEpoch(source)}, {kv.BalancesDump, 0}, {kv.IntraRandaoMixes, source}} {
			data, err := tx.GetOne(row.table, base_encoding.Encode64ToBytes4(row.from))
			if err != nil {
				return err
			}
			require.NotEmpty(t, data, row.table)
			if err := tx.Put(row.table, base_encoding.Encode64ToBytes4(candidate), data); err != nil {
				return err
			}
		}
		activeIndicies, err := tx.GetOne(kv.ActiveValidatorIndicies, base_encoding.Encode64ToBytes4(cfg.RoundSlotToEpoch(source)))
		if err != nil {
			return err
		}
		require.NotEmpty(t, activeIndicies, kv.ActiveValidatorIndicies)
		for _, slot := range []uint64{candidate - cfg.SlotsPerEpoch, candidate} {
			if err := tx.Put(kv.ActiveValidatorIndicies, base_encoding.Encode64ToBytes4(slot), activeIndicies); err != nil {
				return err
			}
		}
		encoder, err := zstd.NewWriter(nil)
		if err != nil {
			return err
		}
		short := encoder.EncodeAll(make([]byte, 8), nil)
		encoder.Close()
		if err := tx.Put(kv.EffectiveBalancesDump, base_encoding.Encode64ToBytes4(candidate), short); err != nil {
			return err
		}
		for _, name := range []string{kv.BlockRoot, kv.StateRoot} {
			if err := tx.Put(name, base_encoding.Encode64ToBytes4(candidate-1), make([]byte, 32)); err != nil {
				return err
			}
		}
		if err := beacon_indicies.MarkRootCanonical(tx, candidate, common.Hash{1}); err != nil {
			return err
		}
		return state_accessors.SetStateProcessingProgress(tx, 11*candidate)
	}))
	genesis, err := preState.Copy()
	require.NoError(t, err)
	require.NoError(t, genesis.SetSlot(candidate-1))
	recoveryTable := state_accessors.NewStaticValidatorTable()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error { return state_accessors.ReadValidatorsTable(tx, recoveryTable) }))
	historical := historical_states_reader.NewHistoricalStatesReader(&cfg, reader, recoveryTable, genesis, nil, synced)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		_, err := historical.ReadHistoricalState(t.Context(), tx, candidate)
		require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
		require.ErrorContains(t, err, kv.EffectiveBalancesDump)
		return nil
	}))
	recovery := NewAntiquary(t.Context(), nil, genesis, recoveryTable, &cfg, datadir.New(t.TempDir()), nil, db, nil, nil, reader, synced, log.New(), true, true, false, false, 0, nil, nil)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error { return recovery.initializeStateAntiquaryIfNeeded(t.Context(), tx) }))
	require.Equal(t, candidate-1, recovery.currentState.Slot())
}

func TestRestartRepairsStaticValidatorTableGap(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dropLast bool
	}{
		{name: "middle row"},
		{name: "last row", dropLast: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocks, preState, postState := tests.GetBellatrixRandom()
			cfg := clparams.MainnetBeaconConfig
			lastBlockSlot := blocks[len(blocks)-1].Block.Slot
			to := lastBlockSlot + 33
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			reader := tests.LoadChain(blocks, db, t)
			synced := synced_data.NewSyncedDataManager(&cfg, true)
			require.NoError(t, synced.OnHeadState(postState))
			dirs := datadir.New(t.TempDir())

			table := state_accessors.NewStaticValidatorTable()
			a := NewAntiquary(t.Context(), nil, preState, table, &cfg, dirs, nil, db, nil, nil, reader, synced, log.New(), true, true, false, false, 0, nil, nil)
			require.NoError(t, a.IncrementBeaconState(t.Context(), to))
			require.Equal(t, postState.ValidatorLength(), table.Length())
			wantRoot, err := postState.HashSSZ()
			require.NoError(t, err)
			require.Zero(t, lastBlockSlot%cfg.SlotsPerEpoch)
			progress := lastBlockSlot + 10*clparams.SlotsPerDump

			dropped := uint64(1)
			if tc.dropLast {
				dropped = uint64(postState.ValidatorLength() - 1)
			}
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				if err := tx.Delete(kv.StaticValidators, base_encoding.Encode64ToBytes4(dropped)); err != nil {
					return err
				}
				return state_accessors.SetStateProcessingProgress(tx, progress)
			}))
			restored := state_accessors.NewStaticValidatorTable()
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				return state_accessors.ReadValidatorsTable(tx, restored)
			}))
			require.Equal(t, int(dropped), restored.Length())
			require.Equal(t, progress, restored.Slot())
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				candidate, err := computeSlotToBeRequested(tx, &cfg, preState.Slot(), progress, 10)
				require.NoError(t, err)
				require.Equal(t, lastBlockSlot, candidate)
				_, err = historical_states_reader.NewHistoricalStatesReader(&cfg, reader, restored, preState, nil, synced).ReadHistoricalState(t.Context(), tx, candidate)
				require.ErrorIs(t, err, state_accessors.ErrValidatorTableTruncated)
				require.ErrorIs(t, err, state_accessors.ErrValidatorTableRepairPending)
				return nil
			}))

			// Restarting on the lost row backs off to genesis, replays, and refills
			// the table instead of answering from the truncated rows.
			recovery := NewAntiquary(t.Context(), nil, preState, restored, &cfg, dirs, nil, db, nil, nil, reader, synced, log.New(), true, true, false, false, 0, nil, nil)
			require.NoError(t, recovery.IncrementBeaconState(t.Context(), to))
			require.Equal(t, postState.ValidatorLength(), restored.Length())
			_, err = restored.CopyValidatorsAtSlot(restored.Slot(), uint64(restored.Length())+1, restored.Length()+1, false)
			require.ErrorIs(t, err, state_accessors.ErrValidatorTableTruncated)
			require.NotErrorIs(t, err, state_accessors.ErrValidatorTableRepairPending)

			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				repaired := state_accessors.NewStaticValidatorTable()
				require.NoError(t, state_accessors.ReadValidatorsTable(tx, repaired))
				require.Equal(t, postState.ValidatorLength(), repaired.Length())
				historical := historical_states_reader.NewHistoricalStatesReader(&cfg, reader, repaired, preState, nil, synced)
				got, err := historical.ReadHistoricalState(t.Context(), tx, lastBlockSlot)
				require.NoError(t, err)
				require.NotNil(t, got)
				gotRoot, err := got.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, wantRoot, gotRoot)
				return nil
			}))
		})
	}
}
