// Copyright 2025 The Erigon Authors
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

package forkchoice

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
)

func attesterSlashingWithIndices(n1, n2 int) *cltypes.AttesterSlashing {
	slashing := cltypes.NewAttesterSlashing(clparams.ElectraVersion)
	for i := range n1 {
		slashing.Attestation_1.AttestingIndices.Append(uint64(i))
	}
	for i := range n2 {
		slashing.Attestation_2.AttestingIndices.Append(uint64(i))
	}
	return slashing
}

func newAttesterSlashingLimitTestStore(t *testing.T, gloasEpoch uint64) *ForkChoiceStore {
	t.Helper()
	store, _, _ := newForkNodesTestStore(t)
	store.beaconCfg.GloasForkEpoch = gloasEpoch
	store.beaconCfg.InitializeForkSchedule()
	return store
}

func TestAttesterSlashingOversized(t *testing.T) {
	store := newAttesterSlashingLimitTestStore(t, 2)
	firstGloasSlot := 2 * store.beaconCfg.SlotsPerEpoch

	for _, test := range []struct {
		name     string
		n1, n2   int
		slot     uint64
		disabled bool
		want     bool
	}{
		{name: "one index each", n1: 1, n2: 1, slot: firstGloasSlot, want: false},
		{name: "attestation_1 with two indices", n1: 2, n2: 1, slot: firstGloasSlot, want: true},
		{name: "attestation_2 with two indices", n1: 1, n2: 2, slot: firstGloasSlot, want: true},
		{name: "both with two indices", n1: 2, n2: 2, slot: firstGloasSlot, want: true},
		{name: "before the activation epoch", n1: 2, n2: 2, slot: firstGloasSlot - 1, want: false},
		{name: "enforcement disabled", n1: 2, n2: 2, slot: firstGloasSlot, disabled: true, want: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			store.attesterSlashingLimitDisabled = test.disabled
			require.Equal(t, test.want, store.AttesterSlashingOversized(attesterSlashingWithIndices(test.n1, test.n2), test.slot))
		})
	}
}

func TestBlockAttesterSlashingsOversized(t *testing.T) {
	store := newAttesterSlashingLimitTestStore(t, 2)
	firstGloasSlot := 2 * store.beaconCfg.SlotsPerEpoch

	for _, test := range []struct {
		name     string
		n1, n2   int
		slot     uint64
		disabled bool
		want     bool
	}{
		{name: "one index each", n1: 1, n2: 1, slot: firstGloasSlot},
		{name: "oversized", n1: 2, n2: 1, slot: firstGloasSlot, want: true},
		{name: "before the activation epoch", n1: 2, n2: 2, slot: firstGloasSlot - 1},
		{name: "enforcement disabled", n1: 2, n2: 2, slot: firstGloasSlot, disabled: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			block := newAttesterSlashingBlock(store, clparams.GloasVersion, test.slot, test.n1, test.n2)
			require.Equal(t, test.want, BlockAttesterSlashingsOversized(store.beaconCfg, block.Block, test.disabled))
		})
	}
}

func newAttesterSlashingBlock(store *ForkChoiceStore, version clparams.StateVersion, slot uint64, n1, n2 int) *cltypes.SignedBeaconBlock {
	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, version)
	block.Block.Slot = slot
	block.Block.Body.AttesterSlashings.Append(attesterSlashingWithIndices(n1, n2))
	return block
}

func TestBlockAdmissionAttesterSlashingLimit(t *testing.T) {
	const blockSlot = 12 // above the finalized slot 0 and at the store slot
	for _, test := range []struct {
		name         string
		gloasEpoch   uint64
		version      clparams.StateVersion
		n1, n2       int
		disabled     bool
		oversized    bool
		storeAtGloas bool
	}{
		{name: "oversized Gloas block", version: clparams.GloasVersion, n1: 2, n2: 1, oversized: true},
		{name: "one index each", version: clparams.GloasVersion, n1: 1, n2: 1},
		{name: "oversized, enforcement disabled", version: clparams.GloasVersion, n1: 2, n2: 1, disabled: true},
		{name: "oversized pre-Gloas block", gloasEpoch: 1, version: clparams.FuluVersion, n1: 2, n2: 1, storeAtGloas: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newAttesterSlashingLimitTestStore(t, test.gloasEpoch)
			store.attesterSlashingLimitDisabled = test.disabled
			if test.storeAtGloas {
				store.timeMs.Store(slotStartTimeMs(store, test.gloasEpoch*store.beaconCfg.SlotsPerEpoch))
			}
			block := newAttesterSlashingBlock(store, test.version, blockSlot, test.n1, test.n2)

			store.mu.RLock()
			_, _, err := store.validateBlockAdmissionLocked(block, false, false)
			store.mu.RUnlock()

			if test.oversized {
				require.ErrorIs(t, err, ErrBlockInvalid)
				require.ErrorIs(t, err, ErrAttesterSlashingOversized)
				return
			}
			require.NotErrorIs(t, err, ErrAttesterSlashingOversized)
		})
	}
}

func TestOnBlockRejectsOversizedAttesterSlashing(t *testing.T) {
	store := newAttesterSlashingLimitTestStore(t, 0)
	block := newAttesterSlashingBlock(store, clparams.GloasVersion, 12, 2, 1)

	err := store.OnBlock(context.Background(), block, false, false, false)

	require.ErrorIs(t, err, ErrAttesterSlashingOversized)
}

func TestOversizedAttesterSlashingAtFinalizedHorizonIsNoOp(t *testing.T) {
	store := newAttesterSlashingLimitTestStore(t, 0)
	block := newAttesterSlashingBlock(store, clparams.GloasVersion, 0, 2, 1)

	store.mu.RLock()
	_, _, err := store.validateBlockAdmissionLocked(block, false, false)
	store.mu.RUnlock()
	require.ErrorIs(t, err, errBlockAtFinalizedHorizon)

	require.NoError(t, store.OnBlock(context.Background(), block, false, false, false))
}
