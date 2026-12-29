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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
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
		{name: "later slot", slot: 4 * slotsPerEpoch, want: true},
		{name: "enforcement off", slot: 2 * slotsPerEpoch, accept: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			store.acceptAttesterSlashings = test.accept
			require.Equal(t, test.want, store.RejectsAttesterSlashings(test.slot))
		})
	}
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
		rejected      bool
	}{
		{name: "Gloas block with a slashing", version: clparams.GloasVersion, slashings: 1, rejected: true},
		{name: "Gloas block without slashings", version: clparams.GloasVersion},
		{name: "Gloas block with a slashing before the epoch", disabledEpoch: 1, version: clparams.GloasVersion, slashings: 1},
		{name: "Fulu block with a slashing from the epoch", gloasEpoch: 1, version: clparams.FuluVersion, slashings: 1, rejected: true},
		{name: "Fulu block with a slashing the epoch before", gloasEpoch: 1, disabledEpoch: 1, version: clparams.FuluVersion, slashings: 1},
		{name: "enforcement off", version: clparams.GloasVersion, slashings: 1, accept: true},
		{name: "block before the epoch while the store is past it", gloasEpoch: 1, disabledEpoch: 1, version: clparams.FuluVersion, slashings: 1, storeAtEpoch: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newAttesterSlashingsDisabledTestStore(t, test.gloasEpoch, test.disabledEpoch)
			store.acceptAttesterSlashings = test.accept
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

func TestAttesterSlashingWhenStoreReachesDisabledEpoch(t *testing.T) {
	for _, tc := range []struct {
		name      string
		fromBlock bool
		fromAPI   bool
		want      error
	}{
		{name: "standalone slashing", want: ErrAttesterSlashingsDisabled},
		{name: "API slashing", fromAPI: true, want: ErrAttesterSlashingsDisabled},
		{name: "slashing of an imported block before the epoch", fromBlock: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.AttesterSlashingsDisabledEpoch = 1
			root := common.Hash{1}
			anchor := state.New(&cfg)
			key, err := bls.GenerateKey()
			require.NoError(t, err)
			validator := solid.NewValidatorFromParameters([48]byte(bls.CompressPublicKey(key.PublicKey())), common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
			for range 2 {
				require.NoError(t, anchor.AddValidator(validator, cfg.MaxEffectiveBalance))
			}
			graph := &getFinalizedExecutionHashForkGraph{
				states:          map[common.Hash]*state.CachingBeaconState{root: anchor},
				getStateStarted: make(chan common.Hash, 1),
				getStateRelease: make(chan struct{}),
			}
			store := &ForkChoiceStore{
				beaconCfg:         &cfg,
				forkGraph:         graph,
				operationsPool:    pool.NewOperationsPool(&cfg),
				emitters:          beaconevents.NewEventEmitter(),
				syncedDataManager: synced_data.NewSyncedDataManager(&cfg, true),
			}
			store.justifiedCheckpoint.Store(solid.Checkpoint{Root: root})
			require.False(t, store.RejectsAttesterSlashings(store.Slot()))
			slashing := newTestAttesterSlashing()
			slashing.Attestation_1.Data.Slot = 1
			slashing.Attestation_2.Data.Slot = 2
			for _, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
				domain, err := anchor.GetDomain(cfg.DomainBeaconAttester, att.Data.Target.Epoch)
				require.NoError(t, err)
				signingRoot, err := fork.ComputeSigningRoot(att.Data, domain)
				require.NoError(t, err)
				copy(att.Signature[:], key.Sign(signingRoot[:]).Bytes())
			}

			result := make(chan error, 1)
			go func() {
				switch {
				case tc.fromBlock:
					store.mu.Lock()
					result <- store.onBlockAttesterSlashingLocked(slashing, clparams.FuluVersion, 0)
					store.mu.Unlock()
				case tc.fromAPI:
					result <- store.OnAttesterSlashingFromAPI(slashing)
				default:
					result <- store.OnAttesterSlashing(slashing, false)
				}
			}()
			require.Equal(t, root, waitForStateLoad(t, graph.getStateStarted))
			store.timeMs.Store(utils.SecondsToMilliseconds(cfg.AttesterSlashingsDisabledEpoch * cfg.SlotsPerEpoch * cfg.SecondsPerSlot))
			require.True(t, store.RejectsAttesterSlashings(store.Slot()))
			close(graph.getStateRelease)
			err = <-result

			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.fromBlock, store.isUnequivocating(1))
			require.Equal(t, tc.fromBlock, store.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
		})
	}
}

func TestKnownAttesterSlashingFromDisabledEpochIsDisabled(t *testing.T) {
	store := newAttesterSlashingsDisabledTestStore(t, 1, 0)
	store.operationsPool = pool.NewOperationsPool(store.beaconCfg)
	slashing := newTestAttesterSlashing()
	store.operationsPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(slashing), slashing)

	require.ErrorIs(t, store.OnAttesterSlashing(slashing, false), ErrAttesterSlashingsDisabled)
	store.markAttesterSlashingIndicesSeen([]uint64{1})
	store.mu.Lock()
	err := store.onBlockAttesterSlashingLocked(slashing, clparams.FuluVersion, 0)
	store.mu.Unlock()
	require.NoError(t, err)
}
