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

package historical_states_reader

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
)

func TestReadPreviousMatchingAttesters(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	const validators = 128

	activeIndicies := make([]uint64, validators)
	for i := range activeIndicies {
		activeIndicies[i] = uint64(i)
	}
	var encodedIndicies bytes.Buffer
	require.NoError(t, base_encoding.WriteRabbits(activeIndicies, &encodedIndicies))

	root := func(slot uint64) common.Hash { return common.Hash{byte(slot + 1)} }
	blockRoots := map[string][]byte{}
	for slot := range cfg.SlotsPerEpoch {
		r := root(slot)
		blockRoots[string(base_encoding.Encode64ToBytes4(slot))] = r[:]
	}
	stored := mockGetValFn(map[string]map[string][]byte{
		kv.BlockRoot:               blockRoots,
		kv.ActiveValidatorIndicies: {string(base_encoding.Encode64ToBytes4(0)): encodedIndicies.Bytes()},
	})
	reads := map[string]int{}
	getter := func(table string, key []byte) ([]byte, error) {
		reads[table+string(key)]++
		return stored(table, key)
	}

	attestation := func(slot uint64, targetRoot, headRoot common.Hash) *solid.Attestation {
		return &solid.Attestation{
			AggregationBits: solid.BitlistFromBytes([]byte{0b11111}, 2048),
			Data:            &solid.AttestationData{Slot: slot, BeaconBlockRoot: headRoot, Target: solid.Checkpoint{Root: targetRoot}},
		}
	}
	wrongTarget := attestation(1, root(9), root(1))
	wrongHead := attestation(2, root(0), root(9))
	correct := attestation(3, root(0), root(3))

	blockReader := tests.NewMockBlockReader()
	addBlock := func(slot uint64, attestations ...*solid.Attestation) {
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.Phase0Version)
		for _, a := range attestations {
			block.Block.Body.Attestations.Append(a)
		}
		blockReader.U[slot] = block
	}
	addBlock(4, wrongTarget, wrongHead, correct)
	addBlock(34, correct)

	genesis := state.New(cfg)
	mixes := cfg.EpochsPerHistoricalVector
	for i := mixes - 8; i < mixes; i++ {
		require.NoError(t, genesis.SetRandaoMixAt(int(i), common.Hash{byte(i)}))
	}
	reader := NewHistoricalStatesReader(cfg, blockReader, nil, genesis, nil, nil)
	matching, delays, err := reader.ReadPreviousMatchingAttesters(nil, getter, 40, validators)
	require.NoError(t, err)
	require.Equal(t, 1, reads[kv.BlockRoot+string(base_encoding.Encode64ToBytes4(3))], "two attestations of one slot need one read of its root")

	mix := genesis.GetRandaoMix(int(mixes - cfg.MinSeedLookahead - 1))
	oracle := NewHistoricalStatesReader(cfg, blockReader, nil, genesis, nil, nil)
	wantFlags := make([]byte, validators)
	wantDelays := make([]uint64, validators)
	source, target, head := byte(1)<<cfg.TimelySourceFlagIndex, byte(1)<<cfg.TimelyTargetFlagIndex, byte(1)<<cfg.TimelyHeadFlagIndex
	for _, tc := range []struct {
		slot  uint64
		flags byte
		delay uint64
	}{
		{slot: 1, flags: source, delay: 3},
		{slot: 2, flags: source | target, delay: 2},
		{slot: 3, flags: source | target | head, delay: 1},
	} {
		committee, err := oracle.ComputeCommittee(mix, activeIndicies, tc.slot, cfg.SlotsPerEpoch, tc.slot)
		require.NoError(t, err)
		require.Len(t, committee, int(validators/cfg.SlotsPerEpoch))
		for _, idx := range committee {
			wantFlags[idx] = tc.flags
			wantDelays[idx] = tc.delay
		}
	}
	for i := range validators {
		require.Equal(t, wantFlags[i], matching.Get(i), "validator %d flags", i)
	}
	require.Equal(t, wantDelays, delays)

	noIndices := mockGetValFn(map[string]map[string][]byte{kv.BlockRoot: blockRoots})
	_, _, err = reader.ReadPreviousMatchingAttesters(nil, noIndices, 40, validators)
	require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
}
