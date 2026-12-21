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
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/utils/pqcrypto"
	"github.com/erigontech/erigon/common"
)

func pqTestConfig() *clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.PQForkEpoch = 0, 0, 0, 0, 0
	return &cfg
}

func TestCheckpointStateCommitteeCountPQCap(t *testing.T) {
	pqCfg := pqTestConfig()
	preCfg := *pqCfg
	preCfg.PQForkEpoch = clparams.MainnetBeaconConfig.FarFutureEpoch
	activeValidators := pqCfg.MaxCommitteesPerSlot * pqCfg.SlotsPerEpoch * pqCfg.TargetCommitteeSize

	pre := &checkpointState{beaconConfig: &preCfg, epoch: 1}
	pq := &checkpointState{beaconConfig: pqCfg, epoch: 1}

	require.Equal(t, pqCfg.MaxCommitteesPerSlot, pre.committeeCount(activeValidators))
	require.Equal(t, pqCfg.XMaxCommitteeCountPerSlot, pq.committeeCount(activeValidators))
}

func TestCheckpointStateCommitteeCountPQRotation(t *testing.T) {
	cfg := pqTestConfig()
	cfg.XCommitteeCounts = []uint64{1, 16}
	activeValidators := cfg.MaxCommitteesPerSlot * cfg.SlotsPerEpoch * cfg.TargetCommitteeSize

	for _, tc := range []struct{ epoch, want uint64 }{{1, 1}, {8, 16}, {16, 1}} {
		c := &checkpointState{beaconConfig: cfg, epoch: tc.epoch}
		require.Equal(t, tc.want, c.committeeCount(activeValidators), "epoch %d", tc.epoch)
	}
}

// newPQAttestationTestStore returns a syncing store, so attestations use the checkpoint state of target, whose
// shuffled set is the validator indices 0..63 in order.
func newPQAttestationTestStore(t *testing.T, target solid.Checkpoint) *ForkChoiceStore {
	t.Helper()
	cfg := pqTestConfig()
	shuffled := make([]uint32, 64)
	for i := range shuffled {
		shuffled[i] = uint32(i)
	}
	store := &ForkChoiceStore{
		forkGraph: &getFinalizedExecutionHashForkGraph{headers: map[common.Hash]*cltypes.BeaconBlockHeader{
			target.Root: {Slot: target.Epoch * cfg.SlotsPerEpoch},
		}},
		beaconCfg:          cfg,
		syncedDataManager:  synced_data.NewSyncedDataManager(cfg, true),
		publicKeysRegistry: public_keys_registry.NewInMemoryPublicKeysRegistry(),
		latestMessages:     newLatestMessagesStore(len(shuffled)),
	}
	store.justifiedCheckpoint.Store(solid.Checkpoint{})
	store.gloasWeightTree = newGloasWeightTree(store)
	store.checkpointStates.Store(target, &checkpointState{beaconConfig: cfg, shuffledSet: shuffled, epoch: target.Epoch})
	store.timeMs.Store((target.Epoch*cfg.SlotsPerEpoch + 2) * cfg.SecondsPerSlot * 1000)
	store.slotStartsRunThrough = target.Epoch*cfg.SlotsPerEpoch + 2
	store.SetSynced(true)
	return store
}

func TestOnAttestationPQ(t *testing.T) {
	target := solid.Checkpoint{Epoch: 1, Root: common.Hash{0xa1}}
	// With 64 validators there is one committee per slot and two validators per committee; slot 33 has 2 and 3.
	newAttestation := func(attesters ...int) *solid.Attestation {
		committeeBits := solid.NewBitVector(int(clparams.MainnetBeaconConfig.MaxCommitteesPerSlotPQ))
		require.NoError(t, committeeBits.SetBitAt(0, true))
		return &solid.Attestation{
			AggregationBits: aggregationBits(2, int(clparams.MainnetBeaconConfig.MaxValidatorsPerCommittee), attesters...),
			CommitteeBits:   committeeBits,
			Data: &solid.AttestationData{
				Slot:            33,
				BeaconBlockRoot: target.Root,
				Target:          target,
			},
		}
	}

	t.Run("wire attestation needs no signature", func(t *testing.T) {
		store := newPQAttestationTestStore(t, target)

		require.NoError(t, store.OnAttestation(newAttestation(1), false, false))

		message, ok := store.getLatestMessage(3)
		require.True(t, ok)
		require.Equal(t, target.Root, message.Root)
		_, ok = store.getLatestMessage(2)
		require.False(t, ok)
	})
	t.Run("attestation without attesters", func(t *testing.T) {
		for _, fromBlock := range []bool{false, true} {
			store := newPQAttestationTestStore(t, target)

			require.ErrorIs(t, store.OnAttestation(newAttestation(), fromBlock, false), errNoAttesters)
		}
	})
}

// newXMSSTestKey returns a seeded XMSS key and its public key in the padded 48-byte state form.
func newXMSSTestKey(t *testing.T) (*leanpq.XmssSecretKey, common.Bytes48) {
	t.Helper()
	key, err := leanpq.XmssSecretKeyFromSeed([32]byte{1})
	require.NoError(t, err)
	t.Cleanup(key.Close)
	pubkey, err := key.PublicKey()
	require.NoError(t, err)
	var padded common.Bytes48
	copy(padded[16:], pubkey[:])
	return key, padded
}

func TestVerifyEnvelopeSignaturePQ(t *testing.T) {
	const slot = 3
	key, pubkey := newXMSSTestKey(t)
	envelope := cltypes.NewExecutionPayloadEnvelopeWithVersion(pqTestConfig(), clparams.PQVersion)
	envelope.Payload.SlotNumber = slot
	domain := common.Hash{0xd2}
	signingRoot, err := fork.ComputeSigningRoot(envelope, domain[:])
	require.NoError(t, err)
	sig, err := key.Sign(signingRoot, uint32(pqcrypto.SlotLeafIndex(slot, pqcrypto.LeafOffsetExecutionPayloadEnvelope)))
	require.NoError(t, err)
	signed := &cltypes.SignedExecutionPayloadEnvelope{Message: envelope, XMSSSignature: sig[:]}

	require.NoError(t, VerifyEnvelopeSignature(signed, domain[:], pubkey))

	signed.XMSSSignature = append([]byte(nil), sig[:]...)
	signed.XMSSSignature[100] ^= 1
	require.ErrorIs(t, VerifyEnvelopeSignature(signed, domain[:], pubkey), pqcrypto.ErrInvalidSignature)
}

func TestPayloadAttestationPQVerifiesXMSSSignature(t *testing.T) {
	const slot, validatorIndex = 3, 7
	key, padded := newXMSSTestKey(t)
	validationContext := &payloadAttestationValidationContext{
		slot:       slot,
		domain:     common.Hash{0xd1},
		publicKeys: map[uint64]common.Bytes48{validatorIndex: padded},
		pq:         true,
	}
	data := &cltypes.PayloadAttestationData{BeaconBlockRoot: common.Hash{0xb1}, Slot: slot, PayloadPresent: true}
	signingRoot, err := fork.ComputeSigningRoot(data, validationContext.domain[:])
	require.NoError(t, err)
	sig, err := key.Sign(signingRoot, uint32(pqcrypto.SlotLeafIndex(slot, pqcrypto.LeafOffsetPtcAttester)))
	require.NoError(t, err)
	blsVerifier := func(context.Context, []byte, []byte, []byte) error { return errors.New("BLS verifier called") }

	msg := &cltypes.PayloadAttestationMessage{ValidatorIndex: validatorIndex, Data: data, XMSSSignature: sig[:]}
	require.NoError(t, validationContext.validateSignature(t.Context(), msg, nil))
	require.NoError(t, validationContext.validateSignature(t.Context(), msg, blsVerifier))

	flipped := append([]byte(nil), sig[:]...)
	flipped[100] ^= 1
	msg.XMSSSignature = flipped
	require.ErrorIs(t, validationContext.validateSignature(t.Context(), msg, nil), pqcrypto.ErrInvalidSignature)
}

func TestTargetAggregationCommitteeUsesCheckpointState(t *testing.T) {
	cfg := pqTestConfig()
	target := solid.Checkpoint{Epoch: 3, Root: common.Hash{0xa1}}
	store := newPQAttestationTestStore(t, solid.Checkpoint{Epoch: 1, Root: common.Hash{0xb1}})
	baseState := state.New(cfg)
	baseState.SetVersion(clparams.PQVersion)
	require.NoError(t, baseState.SetSlot(target.Epoch*cfg.SlotsPerEpoch))
	window := solid.NewAggregationCommitteeWindow(int((2 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch))
	for i := range window.Length() {
		window.Set(i, &solid.AggregationCommittees{Committees: [][]uint64{{uint64(i)}}})
	}
	baseState.SetAggregationCommitteeWindow(window)
	_, err := store.buildCheckpointState(target, baseState)
	require.NoError(t, err)

	slot := target.Epoch*cfg.SlotsPerEpoch + 5
	aggregators, err := store.TargetAggregationCommittee(target, slot, 0)
	require.NoError(t, err)
	require.Equal(t, []uint64{cfg.SlotsPerEpoch + 5}, aggregators)
	_, err = store.TargetAggregationCommittee(target, slot, 1)
	require.Error(t, err)
}
