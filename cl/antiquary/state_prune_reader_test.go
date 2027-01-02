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

package antiquary

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/snapshotsynctest"
	"github.com/erigontech/erigon/node/ethconfig"
)

// Segment file names floor slot ranges to 1000-slot units, so every frozen
// range in these tests is a multiple of 1000.
const statePruneTestFileSlots = uint64(1_000)

type historicalReadEnv struct {
	db      kv.RwDB
	reader  *tests.MockBlockReader
	genesis *state.CachingBeaconState
	stateSn *snapshotsync.CaplinStateSnapshots
	sd      synced_data.SyncedData
}

func (e *historicalReadEnv) readRoot(t *testing.T, ctx context.Context, slot uint64) common.Hash {
	t.Helper()
	tx, err := e.db.BeginRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	vt := state_accessors.NewStaticValidatorTable()
	require.NoError(t, state_accessors.ReadValidatorsTable(tx, vt))
	hr := historical_states_reader.NewHistoricalStatesReader(&clparams.MainnetBeaconConfig, e.reader, vt, e.genesis, e.stateSn, e.sd)
	s, err := hr.ReadHistoricalState(ctx, tx, slot)
	require.NoError(t, err)
	require.NotNil(t, s)
	root, err := s.HashSSZ()
	require.NoError(t, err)
	return common.Hash(root)
}

func runStateAntiquaryWithSnapshots(t *testing.T, ctx context.Context, blocks []*cltypes.SignedBeaconBlock, preState, postState *state.CachingBeaconState) (*historicalReadEnv, datadir.Dirs) {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)
	sd := synced_data.NewSyncedDataManager(cfg, true)
	require.NoError(t, sd.OnHeadState(postState))
	vt := state_accessors.NewStaticValidatorTable()
	dirs := datadir.New(t.TempDir())
	stateSn := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{}, dirs, snapshotsync.MakeCaplinStateSnapshotsTypes(db, cfg), log.New())
	t.Cleanup(stateSn.Close)
	a := NewAntiquary(ctx, nil, preState, vt, cfg, dirs, nil, db, stateSn, nil, reader, sd, log.New(), true, true, true, false, 0, nil, nil)
	require.NoError(t, a.IncrementBeaconState(ctx, blocks[len(blocks)-1].Block.Slot+33))
	return &historicalReadEnv{db: db, reader: reader, genesis: preState, stateSn: stateSn, sd: sd}, dirs
}

func stateRootOf(t *testing.T, blocks []*cltypes.SignedBeaconBlock, slot uint64) common.Hash {
	t.Helper()
	for _, b := range blocks {
		if b.Block.Slot == slot {
			return b.Block.StateRoot
		}
	}
	t.Fatalf("no block at slot %d", slot)
	return common.Hash{}
}

// A historical state at a slot below the prune boundary must reconstruct from
// segments exactly as it did from the DB rows the prune deleted.
func TestPruneStateHistoricalReadsServedFromSegments(t *testing.T) {
	blocks, preState, postState := tests.GetBellatrixRandom()
	ctx := context.Background()
	env, dirs := runStateAntiquaryWithSnapshots(t, ctx, blocks, preState, postState)
	db, stateSn := env.db, env.stateSn

	boundary := statePruneTestFileSlots
	midSlot, headSlot := uint64(100), blocks[len(blocks)-1].Block.Slot

	midRootBefore := env.readRoot(t, ctx, midSlot)
	require.Equal(t, stateRootOf(t, blocks, headSlot), env.readRoot(t, ctx, headSlot))

	// The fixture chain starts past slot 0, so the dense root tables and the
	// epoch-start randao mix rows have no rows outside the transitioned window
	// and would refuse to freeze. Backfill synthetic rows (never read back:
	// history reads stay within the window) to make the whole [0, boundary)
	// range freezable, as it is in production.
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		for _, table := range []string{kv.BlockRoot, kv.StateRoot, kv.RandaoMixes} {
			for slot := range boundary {
				if table == kv.RandaoMixes && slot%clparams.MainnetBeaconConfig.SlotsPerEpoch != 0 {
					continue
				}
				key := base_encoding.Encode64ToBytes4(slot)
				v, err := tx.GetOne(table, key)
				if err != nil {
					return err
				}
				if len(v) != 0 {
					continue
				}
				pad := common.Hash{0xba, 0xdd, byte(slot), byte(slot >> 8)}
				if err := tx.Put(table, key, pad[:]); err != nil {
					return err
				}
			}
		}
		return nil
	}))

	require.NoError(t, stateSn.DumpCaplinState(ctx, boundary, statePruneTestFileSlots, 0, dirs, 1, log.LvlDebug, log.New()))
	require.NoError(t, stateSn.OpenFolder())
	for _, table := range []string{kv.SlotData, kv.BalancesDump, kv.BlockRoot, kv.RandaoMixes} {
		require.Equal(t, boundary, stateSn.ContiguousCoverageEnd(table))
	}

	next, err := pruneStateTables(ctx, db, stateSn.TypeNames(), stateSn.ContiguousCoverageEnd, 0, 1000, log.New())
	require.NoError(t, err)
	require.Equal(t, 0, next)

	// the whole chain sits below the boundary: every covered table must be
	// empty with its marker at the boundary, and uncovered tables untouched
	covered := 0
	for _, table := range stateSn.TypeNames() {
		end := stateSn.ContiguousCoverageEnd(table)
		if end == 0 {
			require.Zero(t, pruneMarker(t, db, table), "table %s", table)
			continue
		}
		covered++
		require.Equal(t, boundary, end, "table %s", table)
		require.Empty(t, tableSlots(t, db, table), "table %s", table)
		require.Equal(t, boundary, pruneMarker(t, db, table), "table %s", table)
	}
	require.GreaterOrEqual(t, covered, 5)

	require.Equal(t, midRootBefore, env.readRoot(t, ctx, midSlot))
	require.Equal(t, stateRootOf(t, blocks, headSlot), env.readRoot(t, ctx, headSlot))
}

// A historical state at a tail slot above coverage keeps reading its own rows
// from the DB while its below-boundary dependencies (the balance dumps rounded
// down to a pruned slot) are served from segments.
func TestPruneStateTailReadsAboveCoverage(t *testing.T) {
	blocks, preState, postState := tests.GetCapellaRandom()
	ctx := context.Background()
	env, dirs := runStateAntiquaryWithSnapshots(t, ctx, blocks, preState, postState)
	db, stateSn := env.db, env.stateSn

	boundary := uint64(8_000)
	dumpSlot := preState.Slot() - preState.Slot()%clparams.SlotsPerDump
	require.Less(t, dumpSlot, boundary)
	firstSlot, headSlot := blocks[0].Block.Slot, blocks[len(blocks)-1].Block.Slot

	firstRootBefore := env.readRoot(t, ctx, firstSlot)
	require.Equal(t, stateRootOf(t, blocks, headSlot), env.readRoot(t, ctx, headSlot))

	require.NoError(t, stateSn.DumpCaplinState(ctx, boundary, statePruneTestFileSlots, 0, dirs, 1, log.LvlDebug, log.New()))
	require.NoError(t, stateSn.OpenFolder())
	require.Equal(t, boundary, stateSn.ContiguousCoverageEnd(kv.BalancesDump))
	// dense root tables have no rows below the chain start, refuse to freeze,
	// and must stay unprunable
	require.Zero(t, stateSn.ContiguousCoverageEnd(kv.BlockRoot))

	next, err := pruneStateTables(ctx, db, stateSn.TypeNames(), stateSn.ContiguousCoverageEnd, 0, 1000, log.New())
	require.NoError(t, err)
	require.Equal(t, 0, next)

	// the genesis-rounded dumps were the only rows below the boundary: gone
	// from the DB, still visible through the segment
	require.NotContains(t, tableSlots(t, db, kv.BalancesDump), dumpSlot)
	require.NotContains(t, tableSlots(t, db, kv.EffectiveBalancesDump), dumpSlot)
	fromSeg, err := stateSn.Get(kv.BalancesDump, dumpSlot)
	require.NoError(t, err)
	require.NotEmpty(t, fromSeg)
	// tail rows above coverage are untouched
	require.Contains(t, tableSlots(t, db, kv.SlotData), headSlot)
	require.Contains(t, tableSlots(t, db, kv.BlockRoot), firstSlot)

	require.Equal(t, firstRootBefore, env.readRoot(t, ctx, firstSlot))
	require.Equal(t, stateRootOf(t, blocks, headSlot), env.readRoot(t, ctx, headSlot))
}

// Pins both balance-reconstruction paths against a pruned DB: the forward path
// must fetch its base dump from the segment once the DB row is pruned, and the
// reverse (next-dump) path must combine the above-boundary dump from the DB
// with below-boundary diffs from the segment. Each path's epoch-diff chain is
// seeded only for that path, so taking the wrong branch cannot pass.
func TestPruneStateBalancesForwardAndReverseDumpPaths(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	ctx := context.Background()
	const valCount = uint64(4)
	boundary := statePruneTestFileSlots
	const forwardSlot, reverseSlot = uint64(500), uint64(900)

	balancesAt := func(slot uint64) []byte {
		raw := make([]byte, valCount*8)
		for v := range valCount {
			binary.LittleEndian.PutUint64(raw[v*8:], 32_000_000_000+v*1_000+slot*13)
		}
		return raw
	}
	epochDiff := func(oldSlot, newSlot uint64) []byte {
		var b bytes.Buffer
		require.NoError(t, base_encoding.ComputeCompressedSerializedUint64ListDiff(&b, balancesAt(oldSlot), balancesAt(newSlot)))
		return bytes.Clone(b.Bytes())
	}
	compressor, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	defer compressor.Close()
	dump := func(slot uint64) []byte { return compressor.EncodeAll(balancesAt(slot), nil) }
	slotData := func() []byte {
		var b bytes.Buffer
		sdata := &state_accessors.SlotData{Version: clparams.BellatrixVersion, ValidatorLength: valCount, Eth1Data: &cltypes.Eth1Data{}, Fork: &cltypes.Fork{}}
		require.NoError(t, sdata.Serialize(&b))
		return bytes.Clone(b.Bytes())
	}

	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		put := func(table string, slot uint64, v []byte) {
			require.NoError(t, tx.Put(table, base_encoding.Encode64ToBytes4(slot), v))
		}
		put(kv.BalancesDump, 0, dump(0))
		put(kv.BalancesDump, clparams.SlotsPerDump, dump(clparams.SlotsPerDump))
		for i := cfg.SlotsPerEpoch; i <= cfg.RoundSlotToEpoch(forwardSlot); i += cfg.SlotsPerEpoch {
			put(kv.ValidatorBalance, i, epochDiff(i-cfg.SlotsPerEpoch, i))
		}
		put(kv.ValidatorBalance, forwardSlot, epochDiff(cfg.RoundSlotToEpoch(forwardSlot), forwardSlot))
		for i := cfg.RoundSlotToEpoch(reverseSlot) + cfg.SlotsPerEpoch; i <= clparams.SlotsPerDump; i += cfg.SlotsPerEpoch {
			put(kv.ValidatorBalance, i, epochDiff(i-cfg.SlotsPerEpoch, i))
		}
		put(kv.ValidatorBalance, reverseSlot, epochDiff(cfg.RoundSlotToEpoch(reverseSlot), reverseSlot))
		for _, slot := range []uint64{0, forwardSlot, reverseSlot, clparams.SlotsPerDump} {
			put(kv.SlotData, slot, slotData())
		}
		// progress past the next dump is what selects the reverse path for
		// slots deep in the dump window
		return state_accessors.SetStateProcessingProgress(tx, clparams.SlotsPerDump+forwardSlot)
	}))

	dirs := datadir.New(t.TempDir())
	stateSn := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{}, dirs, snapshotsync.MakeCaplinStateSnapshotsTypes(db, &clparams.MainnetBeaconConfig), log.New())
	t.Cleanup(stateSn.Close)
	require.NoError(t, stateSn.DumpCaplinState(ctx, boundary, statePruneTestFileSlots, 0, dirs, 1, log.LvlDebug, log.New()))
	require.NoError(t, stateSn.OpenFolder())
	require.Equal(t, boundary, stateSn.ContiguousCoverageEnd(kv.ValidatorBalance))
	require.Equal(t, boundary, stateSn.ContiguousCoverageEnd(kv.BalancesDump))

	next, err := pruneStateTables(ctx, db, stateSn.TypeNames(), stateSn.ContiguousCoverageEnd, 0, 1000, log.New())
	require.NoError(t, err)
	require.Equal(t, 0, next)

	require.Equal(t, []uint64{clparams.SlotsPerDump}, tableSlots(t, db, kv.BalancesDump))
	for _, s := range tableSlots(t, db, kv.ValidatorBalance) {
		require.GreaterOrEqual(t, s, boundary)
	}

	checkBalances := func(slot uint64) {
		tx, err := db.BeginRo(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		view := stateSn.View()
		defer view.Close()

		hr := historical_states_reader.NewHistoricalStatesReader(cfg, nil, nil, state.New(cfg), stateSn, nil)
		balances, err := hr.ReadValidatorsBalances(tx, state_accessors.GetValFnTxAndSnapshot(tx, view), slot)
		require.NoError(t, err)
		require.NotNil(t, balances)
		expected := balancesAt(slot)
		require.Equal(t, int(valCount), balances.Length())
		for v := range valCount {
			require.Equal(t, binary.LittleEndian.Uint64(expected[v*8:]), balances.Get(int(v)))
		}
	}
	checkBalances(forwardSlot)
	checkBalances(reverseSlot)
}

func TestPruneStateBuildersReplayAcrossSegmentAndDBBoundaries(t *testing.T) {
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	const snapshotBoundary = uint64(2_000)
	const lastSlot = uint64(2_100)
	targets := []uint64{1_200, 1_999, 2_050}
	compressor, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	defer compressor.Close()

	expected := make(map[uint64][]byte, len(targets))
	var slotDataRow bytes.Buffer
	require.NoError(t, (&state_accessors.SlotData{Version: clparams.BellatrixVersion, Eth1Data: &cltypes.Eth1Data{}, Fork: &cltypes.Fork{}}).Serialize(&slotDataRow))
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		previous := newBuildersList()
		current := []cltypes.Builder{{Balance: 1}, {Balance: 2}}
		for slot := uint64(0); slot <= lastSlot; slot++ {
			if slot > 0 && slot%257 == 0 {
				current[0].Balance = slot
			}
			if slot == 800 || slot == 1_700 {
				current = append(current, cltypes.Builder{Balance: slot + 10})
			}
			post := newBuildersList(slices.Clone(current)...)
			writer := new(state_accessors.BuildersDiffWriter)
			writer.Initialize(previous)
			var row bytes.Buffer
			if err := writer.WriteDiff(&row, post); err != nil {
				return err
			}
			key := base_encoding.Encode64ToBytes4(slot)
			if err := tx.Put(kv.Builders, key, row.Bytes()); err != nil {
				return err
			}
			if err := tx.Put(kv.SlotData, key, slotDataRow.Bytes()); err != nil {
				return err
			}
			if slot%clparams.MainnetBeaconConfig.SlotsPerEpoch == 0 {
				if err := tx.Put(kv.ValidatorEffectiveBalance, key, []byte{1}); err != nil {
					return err
				}
			}
			if slices.Contains(targets, slot) {
				encoded, err := post.EncodeSSZ(nil)
				if err != nil {
					return err
				}
				expected[slot] = encoded
			}
			if slot%clparams.SlotsPerDump == 0 {
				encoded, err := post.EncodeSSZ(nil)
				if err != nil {
					return err
				}
				if err := tx.Put(kv.BuildersDump, key, compressor.EncodeAll(encoded, nil)); err != nil {
					return err
				}
			}
			previous = newBuildersList(slices.Clone(current)...)
		}
		for slot := range snapshotBoundary {
			key := base_encoding.Encode64ToBytes4(slot)
			root := common.Hash{byte(slot), byte(slot >> 8)}
			if err := tx.Put(kv.BlockRoot, key, root[:]); err != nil {
				return err
			}
			if err := tx.Put(kv.StateRoot, key, root[:]); err != nil {
				return err
			}
		}
		return nil
	}))

	readBuilders := func(snapshot *snapshotsync.CaplinStateSnapshots, slot uint64) []byte {
		tx, err := db.BeginRo(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		var view *snapshotsync.CaplinStateView
		if snapshot != nil {
			view = snapshot.View()
			defer view.Close()
		}
		builders := newBuildersList()
		getter := state_accessors.GetValFnTxAndSnapshot(tx, view)
		require.NoError(t, historical_states_reader.ReadBuildersSSZ(getter, slot, 0, clparams.MainnetBeaconConfig.BuilderRegistryLimit, builders))
		encoded, err := builders.EncodeSSZ(nil)
		require.NoError(t, err)
		return encoded
	}

	for _, target := range targets {
		require.Equal(t, expected[target], readBuilders(nil, target), "slot %d", target)
	}

	dirs := datadir.New(t.TempDir())
	stateSn := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{}, dirs, snapshotsync.MakeCaplinStateSnapshotsTypes(db, &clparams.MainnetBeaconConfig), log.New())
	t.Cleanup(stateSn.Close)
	require.NoError(t, stateSn.DumpCaplinState(ctx, snapshotBoundary, statePruneTestFileSlots, 0, dirs, 1, log.LvlDebug, log.New()))
	require.NoError(t, stateSn.OpenFolder())
	require.Equal(t, snapshotBoundary, stateSn.ContiguousCoverageEnd(kv.Builders))
	require.Equal(t, snapshotBoundary, stateSn.ContiguousCoverageEnd(kv.BuildersDump))

	_, err = pruneStateTables(ctx, db, stateSn.TypeNames(), stateSn.ContiguousCoverageEnd, 0, 1000, log.New())
	require.NoError(t, err)
	require.NotContains(t, tableSlots(t, db, kv.Builders), uint64(1_999))
	require.Contains(t, tableSlots(t, db, kv.Builders), uint64(2_000))
	require.NotContains(t, tableSlots(t, db, kv.BuildersDump), uint64(clparams.SlotsPerDump))
	frozenDump, err := stateSn.Get(kv.BuildersDump, clparams.SlotsPerDump)
	require.NoError(t, err)
	require.NotEmpty(t, frozenDump)

	for _, target := range targets {
		require.Equal(t, expected[target], readBuilders(stateSn, target), "slot %d", target)
	}
}

func TestPrunePQRegistrationsReplayAcrossSegmentAndDBBoundaries(t *testing.T) {
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.HezeForkEpoch = 0
	const snapshotBoundary = uint64(2_000)
	dump := uint64(clparams.SlotsPerDump)
	targets := []uint64{dump, 1_700, 1_999, 2_050}
	compressor, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	defer compressor.Close()

	newLists := func() *solid.PQRegistrations {
		return solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	}
	encode := func(l *solid.PQRegistrations) []byte {
		encoded, err := l.EncodeSSZ(nil)
		require.NoError(t, err)
		return encoded
	}
	steps := []struct {
		slot uint64
		edit func(l *solid.PQRegistrations)
	}{
		{slot: 0},
		{1_000, func(l *solid.PQRegistrations) {
			l.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 7, PQData: common.Bytes80{1}})
		}},
		{slot: dump},
		{1_700, func(l *solid.PQRegistrations) {
			l.Validators.Set(0, &solid.ValidatorPQRegistration{ValidatorIndex: 1, PQData: common.Bytes80{2}})
			l.Builders.Append(&solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{3}})
		}},
		{2_050, func(l *solid.PQRegistrations) {
			l.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 9, PQData: common.Bytes80{4}})
		}},
	}
	expected := make(map[uint64][]byte, len(targets))
	previousRow := base_encoding.PQRegistrationsNoPreviousRow
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		cur := newLists()
		cur.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1, PQData: common.Bytes80{1}})
		for _, step := range steps {
			slot := step.slot
			prev := &solid.PQRegistrations{Validators: cur.Validators.ShallowCopy(), Builders: cur.Builders.ShallowCopy()}
			if step.edit != nil {
				step.edit(cur)
			}
			post := encode(cur)
			for _, target := range targets {
				if target >= slot {
					expected[target] = post
				}
			}
			var row []byte
			if slot == 0 || slot == dump {
				row = append(base_encoding.AppendPQRegistrationsRowHeader(nil, base_encoding.PQRegistrationsRowFull, previousRow), compressor.EncodeAll(post, nil)...)
			} else {
				diff, err := base_encoding.EncodePQRegistrationsDiff(prev, cur)
				require.NoError(t, err)
				row = append(base_encoding.AppendPQRegistrationsRowHeader(nil, base_encoding.PQRegistrationsRowDiff, previousRow), compressor.EncodeAll(diff, nil)...)
			}
			if err := tx.Put(kv.PQRegistrations, base_encoding.Encode64ToBytes4(slot), row); err != nil {
				return err
			}
			previousRow = slot
		}
		return nil
	}))

	readLists := func(snapshot *snapshotsync.CaplinStateSnapshots, slot uint64) []byte {
		tx, err := db.BeginRo(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		var view *snapshotsync.CaplinStateView
		if snapshot != nil {
			view = snapshot.View()
			defer view.Close()
		}
		lists := newLists()
		require.NoError(t, historical_states_reader.ReadPQRegistrations(state_accessors.GetValFnTxAndSnapshot(tx, view), slot, lists), "slot %d", slot)
		return encode(lists)
	}
	for _, target := range targets {
		require.Equal(t, expected[target], readLists(nil, target), "slot %d", target)
	}

	dirs := datadir.New(t.TempDir())
	stateSn := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{}, dirs, snapshotsync.MakeCaplinStateSnapshotsTypes(db, &cfg), log.New())
	t.Cleanup(stateSn.Close)
	require.NoError(t, stateSn.DumpCaplinState(ctx, snapshotBoundary, statePruneTestFileSlots, 0, dirs, 1, log.LvlDebug, log.New()))
	require.NoError(t, stateSn.OpenFolder())
	require.Equal(t, snapshotBoundary, stateSn.ContiguousCoverageEnd(kv.PQRegistrations))

	_, err = pruneStateTables(ctx, db, stateSn.TypeNames(), stateSn.ContiguousCoverageEnd, 0, 1000, log.New())
	require.NoError(t, err)
	require.Equal(t, []uint64{2_050}, tableSlots(t, db, kv.PQRegistrations))

	for _, target := range targets {
		require.Equal(t, expected[target], readLists(stateSn, target), "slot %d", target)
	}
	tx, err := db.BeginRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	view := stateSn.View()
	defer view.Close()
	getter := state_accessors.GetValFnTxAndSnapshot(tx, view)
	for slot, want := range map[uint64]uint64{1_999: 1_700, 2_049: 1_700, 2_050: 2_050, 2_060: 2_050, dump: dump} {
		got, err := lastPQRegistrationsRowSlot(getter, slot)
		require.NoError(t, err)
		require.Equal(t, want, got, "slot %d", slot)
	}
}

func TestSeedPQRegistrationsWithAMissingWord(t *testing.T) {
	fixture := tests.GetGloasFixture("empty_epoch_transition", false, 0)
	fixture.Config.HezeForkEpoch = 0
	genesisState := state.New(fixture.Config)
	genesisState.SetVersion(clparams.HezeVersion)
	a := &Antiquary{
		cfg: fixture.Config, genesisState: genesisState, currentState: genesisState,
		stateSn: snapshotsynctest.OpenShortStateSegment(t, kv.PQRegistrations, 0, func(uint64) []byte { return nil }),
	}
	collector := newBeaconStatesCollector(a.cfg, t.TempDir(), log.New())
	defer collector.close()
	collector.lastPQRowSlot = 1
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	seed := func(tx kv.Tx) error { return a.seedPQRegistrations(tx, collector) }

	a.stateScannedThrough = genesisState.Slot() + 1
	require.ErrorIs(t, db.View(t.Context(), seed), snapshotsync.ErrMissingWord, "after genesis")
	require.EqualValues(t, 1, collector.lastPQRowSlot)

	a.stateScannedThrough = 0
	require.NoError(t, db.View(t.Context(), seed), "at genesis")
	require.Equal(t, base_encoding.PQRegistrationsNoPreviousRow, collector.lastPQRowSlot)
}

func TestSeedPQRegistrationsFindsRowOnlyInSnapshot(t *testing.T) {
	ctx := context.Background()
	fixture := tests.GetGloasFixture("empty_epoch_transition", false, 0)
	fixture.Config.HezeForkEpoch = 0
	cfg := fixture.Config
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	dump := uint64(clparams.SlotsPerDump)
	const diffSlot, snapshotBoundary, scanned = uint64(1_700), uint64(2_000), uint64(2_010)
	compressor, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	defer compressor.Close()

	empty := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	full, err := empty.EncodeSSZ(nil)
	require.NoError(t, err)
	changed := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	changed.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 7, PQData: common.Bytes80{1}})
	diff, err := base_encoding.EncodePQRegistrationsDiff(empty, changed)
	require.NoError(t, err)
	row := func(kind byte, prev uint64, payload []byte) []byte {
		return append(base_encoding.AppendPQRegistrationsRowHeader(nil, kind, prev), compressor.EncodeAll(payload, nil)...)
	}
	rows := []struct {
		slot uint64
		row  []byte
	}{
		{0, row(base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow, full)},
		{dump, row(base_encoding.PQRegistrationsRowFull, 0, full)},
		{diffSlot, row(base_encoding.PQRegistrationsRowDiff, dump, diff)},
	}
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		for _, r := range rows {
			if err := tx.Put(kv.PQRegistrations, base_encoding.Encode64ToBytes4(r.slot), r.row); err != nil {
				return err
			}
		}
		return nil
	}))

	dirs := datadir.New(t.TempDir())
	stateSn := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{}, dirs, snapshotsync.MakeCaplinStateSnapshotsTypes(db, cfg), log.New())
	t.Cleanup(stateSn.Close)
	require.NoError(t, stateSn.DumpCaplinState(ctx, snapshotBoundary, statePruneTestFileSlots, 0, dirs, 1, log.LvlDebug, log.New()))
	require.NoError(t, stateSn.OpenFolder())
	require.Equal(t, snapshotBoundary, stateSn.ContiguousCoverageEnd(kv.PQRegistrations))
	_, err = pruneStateTables(ctx, db, stateSn.TypeNames(), stateSn.ContiguousCoverageEnd, 0, 1000, log.New())
	require.NoError(t, err)
	require.Empty(t, tableSlots(t, db, kv.PQRegistrations))

	a := NewAntiquary(ctx, nil, nil, nil, cfg, dirs, nil, db, stateSn, nil, nil, nil, log.New(), true, true, true, false, 0, nil, nil)
	a.currentState = fixture.PreState
	a.stateScannedThrough = scanned
	collector := newBeaconStatesCollector(cfg, dirs.Tmp, log.New())
	defer collector.close()
	tx, err := db.BeginRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, a.seedPQRegistrations(tx, collector))
	require.Equal(t, diffSlot, collector.lastPQRowSlot)
}
