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
	"runtime"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

func TestBeaconStatesCollectorPQRegistrationsRoundTrip(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	collector := newBeaconStatesCollector(cfg, t.TempDir(), log.New())
	defer collector.close()

	dump := uint64(clparams.SlotsPerDump)
	st := state.New(cfg)
	st.SetVersion(clparams.HezeVersion)
	for range 8 {
		require.NoError(t, st.AddValidator(solid.NewValidator(), 0))
	}

	validatorReg := func(index uint64, data byte) *solid.ValidatorPQRegistration {
		r := &solid.ValidatorPQRegistration{ValidatorIndex: index}
		r.PQData[0] = data
		return r
	}
	builderReg := func(pubkey, data byte) *solid.BuilderPQRegistration {
		r := &solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{pubkey}}
		r.PQData[0] = data
		return r
	}
	edits := map[uint64]func(){
		dump + 1: func() {
			st.GetValidatorPQRegistrations().Append(validatorReg(5, 1))
			st.GetBuilderPQRegistrations().Append(builderReg(9, 1))
		},
		dump + 3: func() { st.GetValidatorPQRegistrations().Set(0, validatorReg(5, 2)) },
		dump + 5: func() { st.GetValidatorPQRegistrations().Append(validatorReg(7, 3)) },
		dump + 6: func() { st.RemoveValidatorPQRegistration(5) },
	}
	hasBlock := map[uint64]bool{}
	for _, slot := range []uint64{dump, dump + 1, dump + 2, dump + 3, dump + 5, dump + 6, 2 * dump, 2*dump + 1} {
		hasBlock[slot] = true
	}
	type roots struct{ validators, builders common.Hash }
	live := func() roots {
		v, err := st.GetValidatorPQRegistrations().HashSSZ()
		require.NoError(t, err)
		b, err := st.GetBuilderPQRegistrations().HashSSZ()
		require.NoError(t, err)
		return roots{v, b}
	}
	want := map[uint64]roots{}
	for slot := dump; slot < 2*dump+8; slot++ {
		if hasBlock[slot] {
			if edit := edits[slot]; edit != nil {
				edit()
			}
			require.NoError(t, collector.collectPQRegistrations(slot, st, slot%clparams.SlotsPerDump == 0))
		}
		want[slot] = live()
	}
	require.NotEqual(t, want[dump].validators, want[dump+1].validators)
	require.NotEqual(t, want[dump+1].validators, want[dump+3].validators)
	require.NotEqual(t, want[dump+3].validators, want[dump+6].validators)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, collector.flush(context.Background(), tx))
	getter := state_accessors.GetValFnTxAndSnapshot(tx, nil)

	rows, err := tx.Count(kv.PQRegistrations)
	require.NoError(t, err)
	require.EqualValues(t, 6, rows, "rows at the dump slots and the slots where a list changed")

	for slot, expected := range want {
		got := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
		require.NoError(t, historical_states_reader.ReadPQRegistrations(getter, slot, got), "slot %d", slot)
		validators, err := got.Validators.HashSSZ()
		require.NoError(t, err)
		builders, err := got.Builders.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, expected, roots{validators, builders}, "slot %d", slot)
	}
}

func TestAntiquaryStoresPQRegistrationsAtDumpSlots(t *testing.T) {
	fixture := tests.GetGloasFixture("empty_epoch_transition", false, 0)
	fixture.Config.HezeForkEpoch = 0
	genesis, err := fixture.PreState.Copy()
	require.NoError(t, err)
	require.NoError(t, genesis.UpgradeToHeze())
	cfg := fixture.Config
	genesis.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: 3, PQData: common.Bytes80{1}})
	genesis.GetBuilderPQRegistrations().Append(&solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{2}, PQData: common.Bytes40{3}})
	fixture.PreState, fixture.Blocks = genesis, nil

	env := newGloasAntiquaryEnv(t, fixture)
	dump := uint64(clparams.SlotsPerDump)
	require.NoError(t, env.newAntiquary(nil).IncrementBeaconState(context.Background(), 2*dump+5))

	wantValidators, err := genesis.GetValidatorPQRegistrations().HashSSZ()
	require.NoError(t, err)
	wantBuilders, err := genesis.GetBuilderPQRegistrations().HashSSZ()
	require.NoError(t, err)
	require.NoError(t, env.db.View(context.Background(), func(tx kv.Tx) error {
		getter := state_accessors.GetValFnTxAndSnapshot(tx, nil)
		for _, slot := range []uint64{3, dump, dump + 3, 2 * dump, 2*dump + 3} {
			got := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
			require.NoError(t, historical_states_reader.ReadPQRegistrations(getter, slot, got), "slot %d", slot)
			validators, err := got.Validators.HashSSZ()
			require.NoError(t, err)
			builders, err := got.Builders.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, common.Hash(wantValidators), common.Hash(validators), "slot %d", slot)
			require.Equal(t, common.Hash(wantBuilders), common.Hash(builders), "slot %d", slot)
		}
		return nil
	}))
}

func TestAntiquaryStoresPQRegistrationsOnMissedSlotsBeforeUpgrade(t *testing.T) {
	fixture := tests.GetGloasFixture("empty_epoch_transition", false, 0)
	fixture.Config.HezeForkEpoch = 1
	fixture.Blocks = nil
	cfg := fixture.Config
	dump := uint64(clparams.SlotsPerDump)
	forkSlot := cfg.HezeForkEpoch * cfg.SlotsPerEpoch
	require.NotZero(t, forkSlot%dump)

	env := newGloasAntiquaryEnv(t, fixture)
	require.NoError(t, env.newAntiquary(nil).IncrementBeaconState(context.Background(), 2*dump+5))

	require.NoError(t, env.db.View(context.Background(), func(tx kv.Tx) error {
		getter := state_accessors.GetValFnTxAndSnapshot(tx, nil)
		for _, slot := range []uint64{forkSlot, forkSlot + 1, dump - 1, dump, 2 * dump} {
			got := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
			require.NoError(t, historical_states_reader.ReadPQRegistrations(getter, slot, got), "slot %d", slot)
			require.Zero(t, got.Validators.Len(), "slot %d", slot)
			require.Zero(t, got.Builders.Len(), "slot %d", slot)
		}
		row, err := tx.GetOne(kv.PQRegistrations, base_encoding.Encode64ToBytes4(forkSlot))
		require.NoError(t, err)
		require.NotEmpty(t, row)
		return nil
	}))
}

func TestAntiquaryStoresPQRegistrationsChangedByBlock(t *testing.T) {
	fixture := tests.GetGloasFixture("empty_epoch_transition", false, 0)
	fixture.Config.HezeForkEpoch = 0
	cfg := fixture.Config
	genesis, err := fixture.PreState.Copy()
	require.NoError(t, err)
	require.NoError(t, genesis.UpgradeToHeze())

	builder := genesis.GetBuilders().Get(0)
	request := &solid.BuilderPQRegistrationRequest{SourceAddress: builder.ExecutionAddress, BuilderPubkey: builder.Pubkey, PQData: common.Bytes40{7}}
	requests := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
	requests.BuilderPQRegistrations.Append(request)
	requestsRoot, err := requests.HashSSZ()
	require.NoError(t, err)
	parentBid := genesis.GetLatestExecutionPayloadBid()
	parentBid.ExecutionRequestsRoot = requestsRoot
	genesis.SetLatestExecutionPayloadBid(parentBid)

	header := genesis.LatestBlockHeader()
	genesisRoot, err := genesis.HashSSZ()
	require.NoError(t, err)
	header.Root = genesisRoot
	parentRoot, err := header.HashSSZ()
	require.NoError(t, err)

	block := fixture.Blocks[0]
	block.Block.ParentRoot = parentRoot
	block.Block.Body.Version = clparams.HezeVersion
	block.Block.Body.ParentExecutionRequests = requests
	bid := block.Block.Body.SignedExecutionPayloadBid.Message
	bid.ParentBlockHash = parentBid.BlockHash
	bid.BlockHash = common.Hash{9}
	bid.ParentBlockRoot = parentRoot

	live, err := genesis.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.TransitionStateForReplay(live, block, &eth2.BlockRewardsCollector{}))
	require.Equal(t, 1, live.GetBuilderPQRegistrations().Len(), "the block must change the registration list")
	liveRoot, err := live.HashSSZ()
	require.NoError(t, err)

	fixture.PreState, fixture.PostState = genesis, live
	env := newGloasAntiquaryEnv(t, fixture)
	require.NoError(t, env.newAntiquary(nil).IncrementBeaconState(context.Background(), block.Block.Slot+1))

	got, err := readGloasHistoricalState(t, env, nil, block.Block.Slot)
	require.NoError(t, err)
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.Hash(liveRoot), common.Hash(gotRoot))
}

func TestBeaconStatesCollectorPQRegistrationsWritesSmallDiffs(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	collector := newBeaconStatesCollector(cfg, t.TempDir(), log.New())
	defer collector.close()

	dump := uint64(clparams.SlotsPerDump)
	st := state.New(cfg)
	st.SetVersion(clparams.HezeVersion)
	for i := range uint64(1000) {
		r := &solid.ValidatorPQRegistration{ValidatorIndex: i}
		copy(r.PQData[:], crypto.Keccak256(binary.BigEndian.AppendUint64(nil, i)))
		st.GetValidatorPQRegistrations().Append(r)
	}
	require.NoError(t, collector.collectPQRegistrations(dump, st, true))
	changed := &solid.ValidatorPQRegistration{ValidatorIndex: 500}
	changed.PQData[0] = 2
	st.GetValidatorPQRegistrations().Set(500, changed)
	require.NoError(t, collector.collectPQRegistrations(dump+1, st, false))
	require.NoError(t, collector.collectPQRegistrations(dump+2, st, false))
	require.NoError(t, collector.collectPQRegistrations(2*dump, st, true))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, collector.flush(context.Background(), tx))

	row := func(slot uint64) []byte {
		v, err := tx.GetOne(kv.PQRegistrations, base_encoding.Encode64ToBytes4(slot))
		require.NoError(t, err)
		return v
	}
	full, diff := row(dump), row(dump+1)
	require.Equal(t, base_encoding.PQRegistrationsRowFull, full[0])
	require.Equal(t, base_encoding.PQRegistrationsRowDiff, diff[0])
	require.Less(t, len(diff)*100, len(full), "a one-entry diff must be far below 1% of the full row")
	require.Empty(t, row(dump+2), "no row when the lists did not change")
	require.Equal(t, base_encoding.PQRegistrationsRowFull, row(2 * dump)[0], "required slots always get a full row")
}

func TestBeaconStatesCollectorPQRegistrationsWritesDiffForSwapAndPopRemoval(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	collector := newBeaconStatesCollector(cfg, t.TempDir(), log.New())
	defer collector.close()

	dump := uint64(clparams.SlotsPerDump)
	st := state.New(cfg)
	st.SetVersion(clparams.HezeVersion)
	for i := range uint64(1000) {
		require.NoError(t, st.AddValidator(solid.NewValidator(), 0))
		r := &solid.ValidatorPQRegistration{ValidatorIndex: i}
		copy(r.PQData[:], crypto.Keccak256(binary.BigEndian.AppendUint64(nil, i)))
		st.GetValidatorPQRegistrations().Append(r)
	}
	require.NoError(t, collector.collectPQRegistrations(dump, st, true))
	st.RemoveValidatorPQRegistration(500)
	require.NoError(t, collector.collectPQRegistrations(dump+1, st, false))
	wantValidators, err := st.GetValidatorPQRegistrations().HashSSZ()
	require.NoError(t, err)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, collector.flush(context.Background(), tx))

	full, err := tx.GetOne(kv.PQRegistrations, base_encoding.Encode64ToBytes4(dump))
	require.NoError(t, err)
	row, err := tx.GetOne(kv.PQRegistrations, base_encoding.Encode64ToBytes4(dump+1))
	require.NoError(t, err)
	require.Equal(t, base_encoding.PQRegistrationsRowDiff, row[0])
	require.Less(t, len(row)*100, len(full))

	got := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	require.NoError(t, historical_states_reader.ReadPQRegistrations(state_accessors.GetValFnTxAndSnapshot(tx, nil), dump+1, got))
	require.Equal(t, 999, got.Validators.Len())
	gotValidators, err := got.Validators.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantValidators, gotValidators)
}

// unchangedPQRegistrationsFixture holds a Heze chain of two blocks, at slots 129 and 193, that leave one validator
// PQ registration unchanged.
func unchangedPQRegistrationsFixture(t *testing.T) tests.GloasFixture {
	fixture := tests.GetGloasFixture("builder_payment_after_missed_epochs", false, 0)
	fixture.Config.HezeForkEpoch = 0
	cfg := fixture.Config
	genesis, err := fixture.PreState.Copy()
	require.NoError(t, err)
	require.NoError(t, genesis.UpgradeToHeze())
	genesis.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: 3, PQData: common.Bytes80{1}})

	requests := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
	requestsRoot, err := requests.HashSSZ()
	require.NoError(t, err)
	parentBid := genesis.GetLatestExecutionPayloadBid()
	parentBid.ExecutionRequestsRoot = requestsRoot
	genesis.SetLatestExecutionPayloadBid(parentBid)

	live, err := genesis.Copy()
	require.NoError(t, err)
	for i, block := range fixture.Blocks {
		parentRoot, err := live.BlockRoot()
		require.NoError(t, err)
		block.Block.ParentRoot = parentRoot
		block.Block.Body.Version = clparams.HezeVersion
		block.Block.Body.ParentExecutionRequests = requests
		bid := block.Block.Body.SignedExecutionPayloadBid.Message
		bid.ParentBlockHash = live.GetLatestBlockHash()
		bid.BlockHash = common.Hash{byte(9 + i)}
		bid.ParentBlockRoot = parentRoot
		bid.ExecutionRequestsRoot = requestsRoot
		require.NoError(t, transition.TransitionStateForReplay(live, block, &eth2.BlockRewardsCollector{}))
	}
	require.Equal(t, 1, live.GetValidatorPQRegistrations().Len())
	fixture.PreState, fixture.PostState = genesis, live
	return fixture
}

func TestAntiquaryDoesNotRewriteUnchangedPQRegistrationsOnNextIncrement(t *testing.T) {
	fixture := unchangedPQRegistrationsFixture(t)
	first, second := fixture.Blocks[0].Block.Slot, fixture.Blocks[1].Block.Slot

	env := newGloasAntiquaryEnv(t, fixture)
	a := env.newAntiquary(nil)
	require.NoError(t, a.IncrementBeaconState(context.Background(), first+1))
	require.NoError(t, a.IncrementBeaconState(context.Background(), second+1))

	got, err := readGloasHistoricalState(t, env, nil, second)
	require.NoError(t, err)
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	liveRoot, err := fixture.PostState.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.Hash(liveRoot), common.Hash(gotRoot))

	require.Equal(t, []uint64{fixture.PreState.Slot()}, tableSlots(t, env.db, kv.PQRegistrations), "only the genesis row; no block changed the lists")
}

func TestAntiquaryDoesNotRewriteUnchangedPQRegistrationsAfterBatchCommit(t *testing.T) {
	fixture := unchangedPQRegistrationsFixture(t)
	env := newGloasAntiquaryEnv(t, fixture)
	a := env.newAntiquary(nil)
	a.maxSlotsPerCommit = 8
	require.NoError(t, a.IncrementBeaconState(context.Background(), fixture.Blocks[1].Block.Slot+1))

	kinds := map[uint64]byte{}
	require.NoError(t, env.db.View(context.Background(), func(tx kv.Tx) error {
		return tx.ForEach(kv.PQRegistrations, nil, func(k, v []byte) error {
			kinds[base_encoding.Decode64FromBytes4(k)] = v[0]
			return nil
		})
	}))
	require.Equal(t, map[uint64]byte{fixture.PreState.Slot(): base_encoding.PQRegistrationsRowFull}, kinds, "one full row at the genesis slot, none after the batch commits")
}

func TestSeededCollectorWritesDiffForChangeAfterRotation(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	dump := uint64(clparams.SlotsPerDump)
	st := state.New(cfg)
	st.SetVersion(clparams.HezeVersion)
	for i := range uint64(100) {
		st.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: i, PQData: common.Bytes80{byte(i)}})
	}

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	flush := func(collector *beaconStatesCollector) {
		t.Helper()
		require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
			return collector.flush(context.Background(), tx)
		}))
	}
	first := newBeaconStatesCollector(cfg, t.TempDir(), log.New())
	defer first.close()
	require.NoError(t, first.collectPQRegistrations(dump, st, true))
	flush(first)

	second := newBeaconStatesCollector(cfg, t.TempDir(), log.New())
	defer second.close()
	require.NoError(t, second.seedPQRegistrationsFromState(st, dump))
	require.NoError(t, second.collectPQRegistrations(dump+1, st, false))
	st.GetValidatorPQRegistrations().Set(50, &solid.ValidatorPQRegistration{ValidatorIndex: 50, PQData: common.Bytes80{0xff}})
	require.NoError(t, second.collectPQRegistrations(dump+2, st, false))
	flush(second)

	require.NoError(t, db.View(context.Background(), func(tx kv.Tx) error {
		row := func(slot uint64) []byte {
			v, err := tx.GetOne(kv.PQRegistrations, base_encoding.Encode64ToBytes4(slot))
			require.NoError(t, err)
			return v
		}
		require.Empty(t, row(dump+1), "unchanged lists after a rotation write no row")
		require.Equal(t, base_encoding.PQRegistrationsRowDiff, row(dump + 2)[0])
		_, firstPrevious, _, err := base_encoding.ParsePQRegistrationsRow(row(dump))
		require.NoError(t, err)
		require.Equal(t, base_encoding.PQRegistrationsNoPreviousRow, firstPrevious, "the first row has no previous row")
		_, reseededPrevious, _, err := base_encoding.ParsePQRegistrationsRow(row(dump + 2))
		require.NoError(t, err)
		require.Equal(t, dump, reseededPrevious, "the reseeded collector links to the last row of the first collector")

		getter := state_accessors.GetValFnTxAndSnapshot(tx, nil)
		wantRoot, err := st.GetValidatorPQRegistrations().HashSSZ()
		require.NoError(t, err)
		for _, slot := range []uint64{dump + 2, dump + 5} {
			got := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
			require.NoError(t, historical_states_reader.ReadPQRegistrations(getter, slot, got), "slot %d", slot)
			gotRoot, err := got.Validators.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, common.Hash(wantRoot), common.Hash(gotRoot), "slot %d", slot)
		}
		return nil
	}))
}

// builderChangeFixture returns a Heze fixture whose block at changeSlot changes a builder's PQ data, and the live
// state after the last block.
func builderChangeFixture(t *testing.T, changeSlot uint64) (tests.GloasFixture, *state.CachingBeaconState) {
	fixture := tests.GetGloasFixture("finality_no_updates_at_genesis", false, 0)
	fixture.Config.HezeForkEpoch = 0
	cfg := fixture.Config
	genesis, err := fixture.PreState.Copy()
	require.NoError(t, err)
	require.NoError(t, genesis.UpgradeToHeze())
	genesis.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: 3, PQData: common.Bytes80{1}})
	fixture.Blocks = fixture.Blocks[:changeSlot]

	empty := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
	emptyRoot, err := empty.HashSSZ()
	require.NoError(t, err)
	builder := genesis.GetBuilders().Get(0)
	requests := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
	requests.BuilderPQRegistrations.Append(&solid.BuilderPQRegistrationRequest{SourceAddress: builder.ExecutionAddress, BuilderPubkey: builder.Pubkey, PQData: common.Bytes40{7}})
	requestsRoot, err := requests.HashSSZ()
	require.NoError(t, err)
	parentBid := genesis.GetLatestExecutionPayloadBid()
	parentBid.ExecutionRequestsRoot = emptyRoot
	genesis.SetLatestExecutionPayloadBid(parentBid)

	live, err := genesis.Copy()
	require.NoError(t, err)
	for i, block := range fixture.Blocks {
		parentRoot, err := live.BlockRoot()
		require.NoError(t, err)
		block.Block.ParentRoot = parentRoot
		block.Block.Body.Version = clparams.HezeVersion
		bid := block.Block.Body.SignedExecutionPayloadBid.Message
		if block.Block.Slot == changeSlot {
			block.Block.Body.ParentExecutionRequests = requests
			bid.ParentBlockHash = live.GetLatestExecutionPayloadBid().BlockHash
		} else {
			block.Block.Body.ParentExecutionRequests = empty
			bid.ParentBlockHash = live.GetLatestBlockHash()
		}
		bid.BlockHash = common.Hash{byte(9 + i)}
		bid.ParentBlockRoot = parentRoot
		bid.ExecutionRequestsRoot = emptyRoot
		if block.Block.Slot == changeSlot-1 {
			bid.ExecutionRequestsRoot = requestsRoot
		}
		require.NoError(t, transition.TransitionStateForReplay(live, block, &eth2.BlockRewardsCollector{}))
		root, err := live.HashSSZ()
		require.NoError(t, err)
		block.Block.StateRoot = root
		live.SetPreviousStateRoot(root)
	}
	require.Equal(t, 1, live.GetBuilderPQRegistrations().Len())

	fixture.PreState, fixture.PostState = genesis, live
	return fixture, live
}

func TestAntiquaryLinksPQRegistrationsRowsAcrossBatchCommit(t *testing.T) {
	const changeSlot = 33
	fixture, live := builderChangeFixture(t, changeSlot)
	env := newGloasAntiquaryEnv(t, fixture)
	a := env.newAntiquary(nil)
	a.maxSlotsPerCommit = 8
	require.NoError(t, a.IncrementBeaconState(context.Background(), changeSlot+1))

	require.Equal(t, []uint64{fixture.PreState.Slot(), changeSlot}, tableSlots(t, env.db, kv.PQRegistrations))
	require.NoError(t, env.db.View(context.Background(), func(tx kv.Tx) error {
		row, err := tx.GetOne(kv.PQRegistrations, base_encoding.Encode64ToBytes4(changeSlot))
		require.NoError(t, err)
		_, previous, _, err := base_encoding.ParsePQRegistrationsRow(row)
		require.NoError(t, err)
		require.Equal(t, fixture.PreState.Slot(), previous)
		return nil
	}))
	got, err := readGloasHistoricalState(t, env, nil, changeSlot)
	require.NoError(t, err)
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	liveRoot, err := live.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.Hash(liveRoot), common.Hash(gotRoot))
}

func TestAntiquaryWritesPQRegistrationsDiffAfterFreshRestart(t *testing.T) {
	const restartSlot, changeSlot = 32, 33
	fixture, live := builderChangeFixture(t, changeSlot)
	env := newGloasAntiquaryEnv(t, fixture)
	require.NoError(t, env.newAntiquary(nil).IncrementBeaconState(context.Background(), changeSlot))
	// A replay from genesis rewrites the slot data at the marker slot; the restart read does not use this field.
	const markerSlot, markerDepositIndex = uint64(1), uint64(1 << 40)
	require.NoError(t, env.db.Update(context.Background(), func(tx kv.RwTx) error {
		sd, err := state_accessors.ReadSlotData(state_accessors.GetValFnTxAndSnapshot(tx, nil), markerSlot)
		require.NoError(t, err)
		require.NotNil(t, sd)
		sd.Eth1DepositIndex = markerDepositIndex
		var buf bytes.Buffer
		require.NoError(t, sd.Serialize(&buf))
		require.NoError(t, tx.Put(kv.SlotData, base_encoding.Encode64ToBytes4(markerSlot), buf.Bytes()))
		return state_accessors.SetStateProcessingProgress(tx, restartSlot+10*clparams.SlotsPerDump)
	}))

	restarted := env.newAntiquary(nil)
	require.NoError(t, env.db.View(context.Background(), func(tx kv.Tx) error {
		return state_accessors.ReadValidatorsTable(tx, restarted.validatorsTable)
	}))
	require.NoError(t, restarted.IncrementBeaconState(context.Background(), changeSlot+1))
	require.NoError(t, env.db.View(context.Background(), func(tx kv.Tx) error {
		sd, err := state_accessors.ReadSlotData(state_accessors.GetValFnTxAndSnapshot(tx, nil), markerSlot)
		require.NoError(t, err)
		require.Equal(t, markerDepositIndex, sd.Eth1DepositIndex, "the antiquary replayed from genesis instead of resuming")

		row, err := tx.GetOne(kv.PQRegistrations, base_encoding.Encode64ToBytes4(changeSlot))
		require.NoError(t, err)
		require.NotEmpty(t, row)
		require.Equal(t, base_encoding.PQRegistrationsRowDiff, row[0])
		return nil
	}))
	got, err := readGloasHistoricalState(t, env, nil, changeSlot)
	require.NoError(t, err)
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	liveRoot, err := live.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.Hash(liveRoot), common.Hash(gotRoot))
}

func TestBeaconStatesCollectorBaselineKeepsStateElementRootsPrivate(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	collector := newBeaconStatesCollector(cfg, t.TempDir(), log.New())
	defer collector.close()

	st := state.New(cfg)
	st.SetVersion(clparams.HezeVersion)
	const entries = 100_000
	for i := range uint64(entries) {
		st.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: i})
	}
	_, err := st.GetValidatorPQRegistrations().HashSSZ()
	require.NoError(t, err)
	require.NoError(t, collector.collectPQRegistrations(clparams.SlotsPerDump, st, true))

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	st.GetValidatorPQRegistrations().Set(0, &solid.ValidatorPQRegistration{ValidatorIndex: 1})
	runtime.ReadMemStats(&after)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(entries*32/2), "the state's element roots must not be cloned")

	require.NoError(t, collector.collectPQRegistrations(clparams.SlotsPerDump+1, st, false))
}

func missedForkSlotFixture(t *testing.T) (fixture tests.GloasFixture, forkSlot, firstSlot, secondSlot uint64) {
	fixture = tests.GetGloasFixture("builder_payment_after_missed_epochs", false, 0)
	cfg := fixture.Config
	live, err := fixture.PreState.Copy()
	require.NoError(t, err)
	cfg.HezeForkEpoch = 5
	forkSlot = cfg.HezeForkEpoch * cfg.SlotsPerEpoch
	first, second := fixture.Blocks[0].Block, fixture.Blocks[1].Block
	require.Less(t, first.Slot, forkSlot)
	require.Greater(t, second.Slot, forkSlot+1)

	requests := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
	requestsRoot, err := requests.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, transition.TransitionStateForReplay(live, fixture.Blocks[0], &eth2.BlockRewardsCollector{}))
	parentRoot, err := live.BlockRoot()
	require.NoError(t, err)
	second.ParentRoot = parentRoot
	second.Body.Version = clparams.HezeVersion
	second.Body.ParentExecutionRequests = requests
	bid := second.Body.SignedExecutionPayloadBid.Message
	bid.ParentBlockHash = live.GetLatestBlockHash()
	bid.BlockHash = common.Hash{9}
	bid.ParentBlockRoot = parentRoot
	bid.ExecutionRequestsRoot = requestsRoot
	require.NoError(t, transition.TransitionStateForReplay(live, fixture.Blocks[1], &eth2.BlockRewardsCollector{}))
	require.Zero(t, live.GetValidatorPQRegistrations().Len())
	fixture.PostState = live
	return fixture, forkSlot, first.Slot, second.Slot
}

func TestAntiquaryDoesNotRewriteUnchangedPQRegistrationsAfterMissedForkSlotBatch(t *testing.T) {
	fixture, forkSlot, first, second := missedForkSlotFixture(t)
	env := newGloasAntiquaryEnv(t, fixture)
	a := env.newAntiquary(nil)
	a.maxSlotsPerCommit = forkSlot + 1 - first
	require.NoError(t, a.IncrementBeaconState(context.Background(), second+1))

	require.Equal(t, []uint64{forkSlot}, tableSlots(t, env.db, kv.PQRegistrations), "the full row of the missed fork slot, none after the batch commit")
}

func TestAntiquaryDoesNotRewriteUnchangedPQRegistrationsAfterIncrementEndsAtMissedForkSlot(t *testing.T) {
	fixture, forkSlot, _, second := missedForkSlotFixture(t)
	env := newGloasAntiquaryEnv(t, fixture)
	a := env.newAntiquary(nil)
	require.NoError(t, a.IncrementBeaconState(context.Background(), forkSlot+1))
	require.NoError(t, a.IncrementBeaconState(context.Background(), second+1))

	require.Equal(t, []uint64{forkSlot}, tableSlots(t, env.db, kv.PQRegistrations), "the full row of the missed fork slot, none after the increment ends")
}

func TestAntiquarySeedsPQRegistrationsFromStateWithoutReadingTable(t *testing.T) {
	fixture := unchangedPQRegistrationsFixture(t)
	env := newGloasAntiquaryEnv(t, fixture)
	a := env.newAntiquary(nil)
	require.NoError(t, a.IncrementBeaconState(context.Background(), fixture.Blocks[0].Block.Slot+1))
	slots := tableSlots(t, env.db, kv.PQRegistrations)
	require.NotEmpty(t, slots)

	other := solid.NewPQRegistrations(a.cfg.ValidatorRegistryLimit, a.cfg.BuilderRegistryLimit)
	other.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 4})
	payload, err := other.EncodeSSZ(nil)
	require.NoError(t, err)
	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	otherRow := append(base_encoding.AppendPQRegistrationsRowHeader(nil, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow), enc.EncodeAll(payload, nil)...)
	require.NoError(t, env.db.Update(context.Background(), func(tx kv.RwTx) error {
		return tx.Put(kv.PQRegistrations, base_encoding.Encode64ToBytes4(slots[0]), otherRow)
	}))

	collector := newBeaconStatesCollector(a.cfg, t.TempDir(), log.New())
	defer collector.close()
	require.NoError(t, env.db.View(context.Background(), func(tx kv.Tx) error { return a.seedPQRegistrations(tx, collector) }))
	want, err := pqRegistrationsRoots(a.currentState)
	require.NoError(t, err)
	require.Equal(t, want, collector.lastPQRoots, "a state of the Heze lineage is the baseline, the table is not read")
	require.Equal(t, slots[len(slots)-1], collector.lastPQRowSlot, "the first new row links to the last row in the table")
}
