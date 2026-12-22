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

package pool

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/require"
)

func bytes96(i int) common.Bytes96 {
	var k common.Bytes96
	binary.LittleEndian.PutUint64(k[:], uint64(i))
	return k
}

// PQ slashings carry no BLS signatures, so their keys must come from their XMSS signatures and proofs.
func TestSlashingKeysPQ(t *testing.T) {
	attesterSlashing := func(proof byte) *cltypes.AttesterSlashing {
		s := cltypes.NewAttesterSlashing(clparams.IzarVersion)
		require.NoError(t, s.Attestation_1.Proof.SetBytes([]byte{proof}))
		require.NoError(t, s.Attestation_2.Proof.SetBytes([]byte{2}))
		return s
	}
	require.NotEqual(t, ComputeKeyForAttesterSlashing(attesterSlashing(0)), ComputeKeyForAttesterSlashing(attesterSlashing(1)))

	header := func(sig byte) *cltypes.SignedBeaconBlockHeader {
		return &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}, XMSSSignature: []byte{sig}}
	}
	proposerSlashing := func(sig byte) *cltypes.ProposerSlashing {
		return &cltypes.ProposerSlashing{Header1: header(sig), Header2: header(2)}
	}
	require.NotEqual(t, ComputeKeyForProposerSlashing(proposerSlashing(0)), ComputeKeyForProposerSlashing(proposerSlashing(1)))
}

// Capacity is a retention window, not a per-block bound: filling a pool past its
// capacity must evict, and the surviving count is what a proposer gets to pack from.
func TestOperationsPoolCapacity(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	pools := NewOperationsPool(&cfg)

	t.Run("attestations hold the retention window", func(t *testing.T) {
		want := attestationRetentionSlots * int(cfg.MaxCommitteesPerSlot*cfg.TargetAggregatorsPerCommittee)
		for i := 0; i <= want; i++ {
			pools.AttestationsPool.Insert(bytes96(i), &solid.Attestation{})
		}
		require.Equal(t, want, len(pools.AttestationsPool.Raw()))
	})

	t.Run("attester slashings", func(t *testing.T) {
		for i := 0; i <= attesterSlashingsCapacity; i++ {
			pools.AttesterSlashingsPool.Insert(bytes96(i), &cltypes.AttesterSlashing{})
		}
		require.Equal(t, attesterSlashingsCapacity, len(pools.AttesterSlashingsPool.Raw()))
	})

	t.Run("proposer slashings", func(t *testing.T) {
		for i := 0; i <= proposerSlashingsCapacity; i++ {
			pools.ProposerSlashingsPool.Insert(bytes96(i), &cltypes.ProposerSlashing{})
		}
		require.Equal(t, proposerSlashingsCapacity, len(pools.ProposerSlashingsPool.Raw()))
	})

	t.Run("bls to execution changes", func(t *testing.T) {
		for i := 0; i <= blsToExecutionChangesCapacity; i++ {
			pools.BLSToExecutionChangesPool.Insert(bytes96(i), &cltypes.SignedBLSToExecutionChange{})
		}
		require.Equal(t, blsToExecutionChangesCapacity, len(pools.BLSToExecutionChangesPool.Raw()))
	})

	t.Run("voluntary exits", func(t *testing.T) {
		for i := 0; i <= voluntaryExitsCapacity; i++ {
			pools.VoluntaryExitsPool.Insert(uint64(i), &cltypes.SignedVoluntaryExit{})
		}
		require.Equal(t, voluntaryExitsCapacity, len(pools.VoluntaryExitsPool.Raw()))
	})
}

// The attestation pool tracks the committee layout of the network it runs on, so a
// smaller preset must not reserve the mainnet window.
func TestAttestationsPoolCapacityFollowsPreset(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	pools := NewOperationsPool(&cfg)

	want := attestationRetentionSlots * int(cfg.MaxCommitteesPerSlot*cfg.TargetAggregatorsPerCommittee)
	require.Less(t, want, attestationsCapacity(&clparams.MainnetBeaconConfig))

	for i := 0; i <= want; i++ {
		pools.AttestationsPool.Insert(bytes96(i), &solid.Attestation{})
	}
	require.Equal(t, want, len(pools.AttestationsPool.Raw()))
}

func TestOperationsPool(t *testing.T) {
	pools := NewOperationsPool(&clparams.MainnetBeaconConfig)

	// AttestationsPool
	pools.AttestationsPool.Insert([96]byte{}, &solid.Attestation{})
	pools.AttestationsPool.Insert([96]byte{1}, &solid.Attestation{})
	require.Len(t, pools.AttestationsPool.Raw(), 2)
	require.True(t, pools.AttestationsPool.DeleteIfExist([96]byte{}))
	require.Len(t, pools.AttestationsPool.Raw(), 1)
	// ProposerSlashingsPool
	slashing1 := &cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{
			Signature: [96]byte{1},
		},
		Header2: &cltypes.SignedBeaconBlockHeader{
			Signature: [96]byte{2},
		},
	}
	slashing2 := &cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{
			Signature: [96]byte{3},
		},
		Header2: &cltypes.SignedBeaconBlockHeader{
			Signature: [96]byte{4},
		},
	}
	pools.ProposerSlashingsPool.Insert(ComputeKeyForProposerSlashing(slashing1), slashing1)
	pools.ProposerSlashingsPool.Insert(ComputeKeyForProposerSlashing(slashing2), slashing2)
	require.True(t, pools.ProposerSlashingsPool.DeleteIfExist(ComputeKeyForProposerSlashing(slashing2)))
	// AttesterSlashingsPool
	attesterSlashing1 := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			Signature: [96]byte{1},
		},
		Attestation_2: &cltypes.IndexedAttestation{
			Signature: [96]byte{2},
		},
	}
	attesterSlashing2 := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			Signature: [96]byte{3},
		},
		Attestation_2: &cltypes.IndexedAttestation{
			Signature: [96]byte{4},
		},
	}
	pools.AttesterSlashingsPool.Insert(ComputeKeyForAttesterSlashing(attesterSlashing1), attesterSlashing1)
	pools.AttesterSlashingsPool.Insert(ComputeKeyForAttesterSlashing(attesterSlashing2), attesterSlashing2)
	require.True(t, pools.AttesterSlashingsPool.DeleteIfExist(ComputeKeyForAttesterSlashing(attesterSlashing2)))
	require.Len(t, pools.AttesterSlashingsPool.Raw(), 1)

	// BLSToExecutionChangesPool
	pools.BLSToExecutionChangesPool.Insert([96]byte{}, &cltypes.SignedBLSToExecutionChange{})
	pools.BLSToExecutionChangesPool.Insert([96]byte{1}, &cltypes.SignedBLSToExecutionChange{})
	require.Len(t, pools.BLSToExecutionChangesPool.Raw(), 2)
	require.True(t, pools.BLSToExecutionChangesPool.DeleteIfExist([96]byte{}))
	require.Len(t, pools.BLSToExecutionChangesPool.Raw(), 1)

	require.Len(t, pools.ProposerSlashingsPool.Raw(), 1)
}

func TestOperationsPoolPruneFinalized(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	finalizedState := state.New(&cfg)
	require.NoError(t, finalizedState.SetSlot(3*cfg.SlotsPerEpoch))
	for i := range 3 {
		require.NoError(t, finalizedState.AddValidator(solid.NewValidatorFromParameters(
			common.Bytes48{byte(i)},
			common.Hash{},
			cfg.MaxEffectiveBalance,
			false,
			0,
			0,
			cfg.FarFutureEpoch,
			cfg.FarFutureEpoch,
		), cfg.MaxEffectiveBalance))
	}

	t.Run("proposer slashings", func(t *testing.T) {
		pools := NewOperationsPool(&cfg)
		keep := proposerSlashing(0, 1)
		removeSlashed := proposerSlashing(1, 3)
		removeWithdrawable := proposerSlashing(2, 5)
		missing := proposerSlashing(10, 7)
		pools.ProposerSlashingsPool.Insert(ComputeKeyForProposerSlashing(keep), keep)
		pools.ProposerSlashingsPool.Insert(ComputeKeyForProposerSlashing(removeSlashed), removeSlashed)
		pools.ProposerSlashingsPool.Insert(ComputeKeyForProposerSlashing(removeWithdrawable), removeWithdrawable)
		pools.ProposerSlashingsPool.Insert(ComputeKeyForProposerSlashing(missing), missing)
		require.NoError(t, finalizedState.SetValidatorSlashed(1, true))
		require.NoError(t, finalizedState.SetWithdrawableEpochForValidatorAtIndex(2, 3))

		pools.PruneFinalized(finalizedState, 3)

		require.True(t, pools.ProposerSlashingsPool.Has(ComputeKeyForProposerSlashing(keep)))
		require.False(t, pools.ProposerSlashingsPool.Has(ComputeKeyForProposerSlashing(removeSlashed)))
		require.False(t, pools.ProposerSlashingsPool.Has(ComputeKeyForProposerSlashing(removeWithdrawable)))
		require.True(t, pools.ProposerSlashingsPool.Has(ComputeKeyForProposerSlashing(missing)))
	})

	t.Run("attester slashings retain a slashable intersection member", func(t *testing.T) {
		pools := NewOperationsPool(&cfg)
		partial := attesterSlashing([]uint64{0, 1}, []uint64{0, 1}, 4)
		terminal := attesterSlashing([]uint64{1}, []uint64{1}, 5)
		pools.AttesterSlashingsPool.Insert(ComputeKeyForAttesterSlashing(partial), partial)
		pools.AttesterSlashingsPool.Insert(ComputeKeyForAttesterSlashing(terminal), terminal)

		pools.PruneFinalized(finalizedState, 3)

		require.True(t, pools.AttesterSlashingsPool.Has(ComputeKeyForAttesterSlashing(partial)))
		require.False(t, pools.AttesterSlashingsPool.Has(ComputeKeyForAttesterSlashing(terminal)))
	})

	t.Run("voluntary exits", func(t *testing.T) {
		pools := NewOperationsPool(&cfg)
		pools.VoluntaryExitsPool.Insert(0, voluntaryExit(0))
		pools.VoluntaryExitsPool.Insert(2, voluntaryExit(2))
		pools.VoluntaryExitsPool.Insert(10, voluntaryExit(10))
		require.NoError(t, finalizedState.SetExitEpochForValidatorAtIndex(2, 4))

		pools.PruneFinalized(finalizedState, 3)

		require.True(t, pools.VoluntaryExitsPool.Has(0))
		require.False(t, pools.VoluntaryExitsPool.Has(2))
		require.True(t, pools.VoluntaryExitsPool.Has(10))
	})

	t.Run("bls to execution changes", func(t *testing.T) {
		pools := NewOperationsPool(&cfg)
		keep := blsChange(0, 6)
		remove := blsChange(2, 7)
		missing := blsChange(10, 8)
		pools.BLSToExecutionChangesPool.Insert(keep.Signature, keep)
		pools.BLSToExecutionChangesPool.Insert(remove.Signature, remove)
		pools.BLSToExecutionChangesPool.Insert(missing.Signature, missing)
		credentials := common.Hash{byte(cfg.ETH1AddressWithdrawalPrefixByte)}
		require.NoError(t, finalizedState.SetWithdrawalCredentialForValidatorAtIndex(2, credentials))

		pools.PruneFinalized(finalizedState, 3)

		require.True(t, pools.BLSToExecutionChangesPool.Has(keep.Signature))
		require.False(t, pools.BLSToExecutionChangesPool.Has(remove.Signature))
		require.True(t, pools.BLSToExecutionChangesPool.Has(missing.Signature))
	})

	t.Run("gloas builder exits are retained across reusable indices", func(t *testing.T) {
		gloasState := state.New(&cfg)
		gloasState.SetVersion(clparams.GloasVersion)
		builders := solid.NewStaticListSSZ[*cltypes.Builder](
			int(cfg.BuilderRegistryLimit),
			new(cltypes.Builder).EncodingSizeSSZ(),
		)
		builders.Append(&cltypes.Builder{WithdrawableEpoch: cfg.FarFutureEpoch})
		builders.Append(&cltypes.Builder{WithdrawableEpoch: 4})
		gloasState.SetBuilders(builders)
		keepIndex := state.ConvertBuilderIndexToValidatorIndex(0)
		removeIndex := state.ConvertBuilderIndexToValidatorIndex(1)
		pools := NewOperationsPool(&cfg)
		pools.VoluntaryExitsPool.Insert(keepIndex, voluntaryExit(keepIndex))
		pools.VoluntaryExitsPool.Insert(removeIndex, voluntaryExit(removeIndex))

		pools.PruneFinalized(gloasState, 0)

		require.True(t, pools.VoluntaryExitsPool.Has(keepIndex))
		require.True(t, pools.VoluntaryExitsPool.Has(removeIndex))
	})

	t.Run("attestations are not finalized-state pruned", func(t *testing.T) {
		pools := NewOperationsPool(&cfg)
		key := common.Bytes96{1}
		pools.AttestationsPool.Insert(key, &solid.Attestation{})

		pools.PruneFinalized(finalizedState, 3)

		require.True(t, pools.AttestationsPool.Has(key))
	})
}

func TestOperationsPoolPruneFinalizedIgnoresIncompleteEntries(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	finalizedState := state.New(&cfg)
	validator := solid.NewValidator()
	validator.SetSlashed(true)
	require.NoError(t, finalizedState.AddValidator(validator, 0))
	pools := NewOperationsPool(&cfg)
	pools.ProposerSlashingsPool.Insert(common.Bytes96{1}, nil)
	pools.ProposerSlashingsPool.Insert(common.Bytes96{4}, &cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{
			Header: &cltypes.BeaconBlockHeader{ProposerIndex: 0},
		},
	})
	pools.AttesterSlashingsPool.Insert(common.Bytes96{2}, nil)
	pools.VoluntaryExitsPool.Insert(0, nil)
	pools.BLSToExecutionChangesPool.Insert(common.Bytes96{3}, nil)

	require.NotPanics(t, func() {
		pools.PruneFinalized(finalizedState, 0)
	})
	require.Len(t, pools.ProposerSlashingsPool.Raw(), 2)
	require.Len(t, pools.AttesterSlashingsPool.Raw(), 1)
	require.Len(t, pools.VoluntaryExitsPool.Raw(), 1)
	require.Len(t, pools.BLSToExecutionChangesPool.Raw(), 1)
}

func TestOperationsPoolPruneFinalizedUsesCheckpointEpoch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	finalizedState := state.New(&cfg)
	require.NoError(t, finalizedState.SetSlot(2*cfg.SlotsPerEpoch))
	validator := solid.NewValidatorFromParameters(
		common.Bytes48{},
		common.Hash{},
		cfg.MaxEffectiveBalance,
		false,
		0,
		0,
		cfg.FarFutureEpoch,
		3,
	)
	require.NoError(t, finalizedState.AddValidator(validator, cfg.MaxEffectiveBalance))
	slashing := proposerSlashing(0, 1)

	t.Run("before boundary", func(t *testing.T) {
		pools := NewOperationsPool(&cfg)
		pools.ProposerSlashingsPool.Insert(ComputeKeyForProposerSlashing(slashing), slashing)

		pools.PruneFinalized(finalizedState, 2)

		require.True(t, pools.ProposerSlashingsPool.Has(ComputeKeyForProposerSlashing(slashing)))
	})

	t.Run("at skipped-slot checkpoint boundary", func(t *testing.T) {
		pools := NewOperationsPool(&cfg)
		pools.ProposerSlashingsPool.Insert(ComputeKeyForProposerSlashing(slashing), slashing)

		pools.PruneFinalized(finalizedState, 3)

		require.False(t, pools.ProposerSlashingsPool.Has(ComputeKeyForProposerSlashing(slashing)))
	})
}

func TestOperationsPoolPruneFinalizedConcurrentInsert(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	finalizedState := state.New(&cfg)
	validator := solid.NewValidator()
	validator.SetExitEpoch(1)
	require.NoError(t, finalizedState.AddValidator(validator, 0))
	pools := NewOperationsPool(&cfg)
	pools.VoluntaryExitsPool.Insert(0, voluntaryExit(0))

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 100 {
			pools.PruneFinalized(finalizedState, 1)
		}
	}()
	go func() {
		defer wg.Done()
		for i := uint64(1); i <= 100; i++ {
			pools.VoluntaryExitsPool.Insert(i, voluntaryExit(i))
		}
	}()
	wg.Wait()

	require.False(t, pools.VoluntaryExitsPool.Has(0))
}

func TestOperationPoolInsertOfKnownKeyDoesNotAllocate(t *testing.T) {
	pool := NewOperationPool[common.Bytes96, *cltypes.SignedBLSToExecutionChange](8, "test")
	change := blsChange(1, 1)
	require.True(t, pool.Insert(change.Signature, change))

	require.Zero(t, testing.AllocsPerRun(100, func() { pool.Insert(change.Signature, change) }))
}

func TestOperationPoolPruneTimeKeepsMonotonicReading(t *testing.T) {
	pool := NewOperationPool[uint64, *cltypes.SignedBLSToExecutionChange](8, "test")
	pool.Insert(1, blsChange(1, 0))

	last := pool.lastPruned
	require.NotZero(t, last)
	// Round(0) strips the monotonic reading, without which a wall-clock step back would stop pruning.
	require.NotEqual(t, last.Round(0), last)
}

func TestOperationPoolConcurrentInsertOfOneKeyStoresOnce(t *testing.T) {
	const keys = 1000
	pool := NewOperationPool[uint64, *cltypes.SignedBLSToExecutionChange](keys, "test")
	start := make(chan struct{})
	var stored [keys]atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			<-start
			for key := range uint64(keys) {
				if pool.Insert(key, blsChange(key, 0)) {
					stored[key].Add(1)
				}
			}
		})
	}
	close(start)
	wg.Wait()

	for key := range stored {
		require.Equal(t, int32(1), stored[key].Load(), "key %d", key)
	}
}

func TestOperationPoolConcurrentInsertAndInsertAfterEvictionStoresOnce(t *testing.T) {
	const rounds = 1000
	operationPool := NewOperationPool[uint64, *cltypes.SignedBLSToExecutionChange](1, "test")
	for key := range uint64(rounds) {
		start := make(chan struct{})
		var stored atomic.Int32
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				<-start
				if operationPool.Insert(key, blsChange(key, 0)) {
					stored.Add(1)
				}
			})
			wg.Go(func() {
				<-start
				if operationPool.InsertAfterEviction(key, blsChange(key, 1)) {
					stored.Add(1)
				}
			})
		}
		close(start)
		wg.Wait()
		require.Equal(t, int32(1), stored.Load())
	}
}

func proposerSlashing(validatorIndex uint64, signatureByte byte) *cltypes.ProposerSlashing {
	return &cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{
			Header:    &cltypes.BeaconBlockHeader{ProposerIndex: validatorIndex},
			Signature: common.Bytes96{signatureByte},
		},
		Header2: &cltypes.SignedBeaconBlockHeader{
			Header:    &cltypes.BeaconBlockHeader{ProposerIndex: validatorIndex},
			Signature: common.Bytes96{signatureByte + 1},
		},
	}
}

func attesterSlashing(one, two []uint64, signatureByte byte) *cltypes.AttesterSlashing {
	return &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, one),
			Signature:        common.Bytes96{signatureByte},
		},
		Attestation_2: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, two),
			Signature:        common.Bytes96{signatureByte + 1},
		},
	}
}

func voluntaryExit(validatorIndex uint64) *cltypes.SignedVoluntaryExit {
	return &cltypes.SignedVoluntaryExit{
		VoluntaryExit: &cltypes.VoluntaryExit{ValidatorIndex: validatorIndex},
	}
}

func blsChange(validatorIndex uint64, signatureByte byte) *cltypes.SignedBLSToExecutionChange {
	return &cltypes.SignedBLSToExecutionChange{
		Message:   &cltypes.BLSToExecutionChange{ValidatorIndex: validatorIndex},
		Signature: common.Bytes96{signatureByte},
	}
}

func TestEpbsPoolGetPreferenceExactLookup(t *testing.T) {
	p := NewEpbsPool()
	slot := uint64(10)
	root := common.Hash{0x01}
	otherRoot := common.Hash{0x02}
	want := &cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{ProposalSlot: slot, DependentRoot: root}}
	p.ProposerPreferences.Add(ProposerPreferencesKey{Slot: slot, DependentRoot: root}, want)

	got, ok := p.GetPreference(slot, root)
	require.True(t, ok)
	require.Equal(t, want, got)

	_, ok = p.GetPreference(slot, otherRoot)
	require.False(t, ok)
}

func TestRemoveHighestBidOnlyRemovesMatchingBid(t *testing.T) {
	pool := NewEpbsPool()
	key := HighestBidKey{Slot: 1}
	rejected := &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{Value: 1}}
	replacement := &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{Value: 2}}

	pool.StoreHighestBid(key, rejected)
	require.False(t, pool.RemoveHighestBid(key, replacement))
	stored, found := pool.GetHighestBid(key)
	require.True(t, found)
	require.Same(t, rejected, stored)

	pool.StoreHighestBid(key, replacement)
	require.False(t, pool.RemoveHighestBid(key, rejected))
	stored, found = pool.GetHighestBid(key)
	require.True(t, found)
	require.Same(t, replacement, stored)

	require.True(t, pool.RemoveHighestBid(key, replacement))
	_, found = pool.GetHighestBid(key)
	require.False(t, found)
}

func TestEpbsPoolRetainsLiveEntriesBeyondFormerCapacity(t *testing.T) {
	p := NewEpbsPool()
	for i := range uint64(256) {
		root := common.Hash{byte(i), byte(i >> 8)}
		p.ProposerPreferences.Add(ProposerPreferencesKey{Slot: 100, DependentRoot: root}, &cltypes.SignedProposerPreferences{})
		p.HighestBids.Add(HighestBidKey{Slot: 100, ParentBlockRoot: root}, &cltypes.SignedExecutionPayloadBid{})
	}

	_, preferencesFound := p.ProposerPreferences.Get(ProposerPreferencesKey{Slot: 100})
	_, bidFound := p.HighestBids.Get(HighestBidKey{Slot: 100})
	require.True(t, preferencesFound)
	require.True(t, bidFound)
}

func TestEpbsPoolRemoveHighestBidRemovesSlotIndexEntry(t *testing.T) {
	pool := NewEpbsPool()
	key := HighestBidKey{Slot: 100, ParentBlockRoot: common.Hash{1}}
	bid := &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{}}
	pool.StoreHighestBid(key, bid)

	require.True(t, pool.RemoveHighestBid(key, bid))
	require.Empty(t, pool.HighestBids.ValuesForSlot(key.Slot))
}

func TestEpbsPoolPrunesEntriesBeforeSlot(t *testing.T) {
	p := NewEpbsPool()
	p.ProposerPreferences.Add(ProposerPreferencesKey{Slot: 99}, &cltypes.SignedProposerPreferences{})
	p.ProposerPreferences.Add(ProposerPreferencesKey{Slot: 100}, &cltypes.SignedProposerPreferences{})
	p.HighestBids.Add(HighestBidKey{Slot: 99}, &cltypes.SignedExecutionPayloadBid{})
	p.HighestBids.Add(HighestBidKey{Slot: 100}, &cltypes.SignedExecutionPayloadBid{})

	p.ProposerPreferences.PruneSlots(func(slot uint64) bool { return slot < 100 })
	p.HighestBids.PruneSlots(func(slot uint64) bool { return slot < 100 })

	_, oldPreferencesFound := p.ProposerPreferences.Get(ProposerPreferencesKey{Slot: 99})
	_, livePreferencesFound := p.ProposerPreferences.Get(ProposerPreferencesKey{Slot: 100})
	_, oldBidFound := p.HighestBids.Get(HighestBidKey{Slot: 99})
	_, liveBidFound := p.HighestBids.Get(HighestBidKey{Slot: 100})
	require.False(t, oldPreferencesFound)
	require.True(t, livePreferencesFound)
	require.False(t, oldBidFound)
	require.True(t, liveBidFound)
}

func TestSlotMapPrunesSlotBucketsInsteadOfEntries(t *testing.T) {
	const slot = uint64(100)
	m := newSlotMap[ProposerPreferencesKey, int](func(key ProposerPreferencesKey) uint64 { return key.Slot })
	for i := range 2048 {
		m.Add(ProposerPreferencesKey{Slot: slot, DependentRoot: common.Hash{byte(i), byte(i >> 8)}}, i)
	}
	require.Len(t, m.ValuesForSlot(slot), 2048)

	visited := 0
	m.PruneSlots(func(entrySlot uint64) bool {
		visited++
		return entrySlot < slot
	})
	require.Equal(t, 1, visited)
	require.Len(t, m.ValuesForSlot(slot), 2048)
}
