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

package forkchoice

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

func newTestAttesterSlashing() *cltypes.AttesterSlashing {
	slashing := cltypes.NewAttesterSlashing(clparams.ElectraVersion)
	slashing.Attestation_1.AttestingIndices.Append(1)
	slashing.Attestation_2.AttestingIndices.Append(1)
	return slashing
}

func newAttesterSlashingsDisabledTestStore(t *testing.T, gloasEpoch, disabledEpoch uint64) *ForkChoiceStore {
	t.Helper()
	store, _, _ := newForkNodesTestStore(t)
	store.beaconCfg.GloasForkEpoch = gloasEpoch
	store.beaconCfg.HezeForkEpoch = gloasEpoch + 2
	store.beaconCfg.IzarForkEpoch = gloasEpoch + 4
	store.beaconCfg.AttesterSlashingsDisabledEpoch = disabledEpoch
	store.beaconCfg.InitializeForkSchedule()
	return store
}

func newBlockWithAttesterSlashing(store *ForkChoiceStore, version clparams.StateVersion, slot uint64, slashings int) *cltypes.SignedBeaconBlock {
	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, version)
	block.Block.Slot = slot
	for range slashings {
		block.Block.Body.AttesterSlashings.Append(newTestAttesterSlashing())
	}
	return block
}

func TestRejectsAttesterSlashings(t *testing.T) {
	store := newAttesterSlashingsDisabledTestStore(t, 1, 2)
	slotsPerEpoch := store.beaconCfg.SlotsPerEpoch

	for _, test := range []struct {
		name   string
		slot   uint64
		accept bool
		want   bool
	}{
		{name: "Gloas slot before the epoch", slot: 2*slotsPerEpoch - 1},
		{name: "first slot of the epoch", slot: 2 * slotsPerEpoch, want: true},
		{name: "Heze slot", slot: 4 * slotsPerEpoch, want: true},
		{name: "last Heze slot", slot: 5*slotsPerEpoch - 1, want: true},
		{name: "first Izar slot", slot: 5 * slotsPerEpoch},
		{name: "enforcement off", slot: 2 * slotsPerEpoch, accept: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			store.acceptAttesterSlashings = test.accept
			require.Equal(t, test.want, store.RejectsAttesterSlashings(test.slot))
		})
	}
}

func setTestWallClockMs(store *ForkChoiceStore, nowMs uint64) {
	store.ethClock = eth_clock.NewEthereumClockWithNow(store.genesisTime, common.Hash{}, store.beaconCfg, func() time.Time {
		return time.UnixMilli(int64(nowMs))
	})
}

func TestRejectsStandaloneAttesterSlashingsWithGossipClockDisparity(t *testing.T) {
	// Gloas comes later, so the rule starts in a Fulu epoch.
	store := newAttesterSlashingsDisabledTestStore(t, 5, 2)
	firstSlot := 2 * store.beaconCfg.SlotsPerEpoch
	startMs := slotStartTimeMs(store, firstSlot)
	store.timeMs.Store(slotStartTimeMs(store, firstSlot-1))

	for _, test := range []struct {
		name   string
		nowMs  uint64
		accept bool
		want   bool
	}{
		{name: "before the disparity window", nowMs: startMs - 501},
		{name: "start of the disparity window", nowMs: startMs - 500, want: true},
		{name: "inside the disparity window", nowMs: startMs - 400, want: true},
		{name: "at the epoch start", nowMs: startMs, want: true},
		{name: "enforcement off", nowMs: startMs, accept: true},
		{name: "at the Izar fork", nowMs: slotStartTimeMs(store, 9*store.beaconCfg.SlotsPerEpoch)},
	} {
		t.Run(test.name, func(t *testing.T) {
			store.acceptAttesterSlashings = test.accept
			setTestWallClockMs(store, test.nowMs)
			require.Equal(t, test.want, store.RejectsStandaloneAttesterSlashings())
		})
	}

	t.Run("disabled from genesis", func(t *testing.T) {
		genesisStore := newAttesterSlashingsDisabledTestStore(t, 0, 0)
		genesisStore.genesisTime = 1_000_000
		genesisMs := genesisStore.genesisTime * 1000
		setTestWallClockMs(genesisStore, genesisMs-501)
		require.False(t, genesisStore.RejectsStandaloneAttesterSlashings())
		setTestWallClockMs(genesisStore, genesisMs-500)
		require.True(t, genesisStore.RejectsStandaloneAttesterSlashings())
	})
}

func TestBlockAdmissionAttesterSlashings(t *testing.T) {
	const blockSlot = 12 // above the finalized slot 0 and at the store slot
	for _, test := range []struct {
		name          string
		gloasEpoch    uint64
		disabledEpoch uint64
		version       clparams.StateVersion
		slashings     int
		accept        bool
		storeAtEpoch  bool
		izar          bool
		rejected      bool
	}{
		{name: "Gloas block with a slashing", version: clparams.GloasVersion, slashings: 1, rejected: true},
		{name: "Gloas block without slashings", version: clparams.GloasVersion},
		{name: "Gloas block with a slashing before the epoch", disabledEpoch: 1, version: clparams.GloasVersion, slashings: 1},
		{name: "Fulu block with a slashing from the epoch", gloasEpoch: 1, version: clparams.FuluVersion, slashings: 1, rejected: true},
		{name: "Fulu block with a slashing the epoch before", gloasEpoch: 1, disabledEpoch: 1, version: clparams.FuluVersion, slashings: 1},
		{name: "enforcement off", version: clparams.GloasVersion, slashings: 1, accept: true},
		{name: "block before the epoch while the store is past it", gloasEpoch: 1, disabledEpoch: 1, version: clparams.FuluVersion, slashings: 1, storeAtEpoch: true},
		{name: "Izar block with a slashing", version: clparams.IzarVersion, slashings: 1, izar: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newAttesterSlashingsDisabledTestStore(t, test.gloasEpoch, test.disabledEpoch)
			store.acceptAttesterSlashings = test.accept
			if test.izar {
				store.beaconCfg.HezeForkEpoch, store.beaconCfg.IzarForkEpoch = 0, 0
				store.beaconCfg.InitializeForkSchedule()
			}
			if test.storeAtEpoch {
				store.timeMs.Store(slotStartTimeMs(store, test.disabledEpoch*store.beaconCfg.SlotsPerEpoch))
			}
			block := newBlockWithAttesterSlashing(store, test.version, blockSlot, test.slashings)

			store.mu.RLock()
			_, _, err := store.validateBlockAdmissionLocked(block, false, false)
			store.mu.RUnlock()

			if test.rejected {
				require.ErrorIs(t, err, ErrBlockInvalid)
				require.ErrorIs(t, err, ErrAttesterSlashingsDisabled)
				require.ErrorIs(t, store.OnBlock(t.Context(), block, false, false, false), ErrAttesterSlashingsDisabled)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestAttesterSlashingsAtFinalizedHorizonIsNoOp(t *testing.T) {
	store := newAttesterSlashingsDisabledTestStore(t, 0, 0)
	block := newBlockWithAttesterSlashing(store, clparams.GloasVersion, 0, 1)

	store.mu.RLock()
	_, _, err := store.validateBlockAdmissionLocked(block, false, false)
	store.mu.RUnlock()
	require.ErrorIs(t, err, errBlockAtFinalizedHorizon)

	require.NoError(t, store.OnBlock(t.Context(), block, false, false, false))
}

func TestAttesterSlashingRechecksCutoffBeforeStoring(t *testing.T) {
	for _, tc := range []struct {
		name      string
		fromBlock bool
		want      error
	}{
		{name: "standalone slashing", want: ErrAttesterSlashingsDisabled},
		{name: "slashing of an imported block before the epoch", fromBlock: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, s, slashing := signedAttesterSlashingFixture(t)
			cfg := *store.beaconCfg
			cfg.AttesterSlashingsDisabledEpoch = 1
			store.beaconCfg = &cfg
			require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))
			store.timeMs.Store(slotStartTimeMs(store, cfg.SlotsPerEpoch-1))
			setTestWallClockMs(store, slotStartTimeMs(store, cfg.SlotsPerEpoch-1))
			intersection, err := attesterSlashingIntersection(slashing)
			require.NoError(t, err)
			require.False(t, store.RejectsStandaloneAttesterSlashings())
			inputs, _, err := store.prepareAttesterSlashing(slashing, intersection, false, false, tc.fromBlock)
			require.NoError(t, err)

			setTestWallClockMs(store, slotStartTimeMs(store, cfg.SlotsPerEpoch)-400)
			err = store.finishAttesterSlashing(slashing, intersection, inputs, false, tc.fromBlock)

			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.fromBlock, store.isUnequivocating(1))
			require.Equal(t, tc.fromBlock, store.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
		})
	}
}
