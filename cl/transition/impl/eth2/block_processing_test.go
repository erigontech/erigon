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

package eth2_test

import (
	_ "embed"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/machine"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

//go:embed statechange/test_data/block_processing/capella_block.ssz_snappy
var capellaBlock []byte

//go:embed statechange/test_data/block_processing/capella_state.ssz_snappy
var capellaState []byte

func loadCapellaFixture(t *testing.T) (*state.CachingBeaconState, *cltypes.SignedBeaconBlock) {
	t.Helper()
	s := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(s, capellaState, int(clparams.CapellaVersion)))
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.CapellaVersion)
	require.NoError(t, utils.DecodeSSZSnappy(block, capellaBlock, int(clparams.CapellaVersion)))
	return s, block
}

func TestBlockProcessing(t *testing.T) {
	s, block := loadCapellaFixture(t)
	require.NoError(t, transition.TransitionState(s, block, nil, true)) // All checks already made in transition state
}

func TestProcessBlockRejectsUnexpectedPayloadWithdrawal(t *testing.T) {
	s, block := loadCapellaFixture(t)
	block.Block.Body.ExecutionPayload.Withdrawals.Append(&cltypes.Withdrawal{Amount: 1})

	require.NoError(t, transition.ValidatingMachine.ProcessSlots(s, block.Block.Slot))
	require.ErrorContains(t, machine.ProcessBlock(transition.ValidatingMachine, s, block.Block), "withdrawals root mismatch")
}

func TestProcessBlockRejectsUnexpectedBlindedWithdrawalsRoot(t *testing.T) {
	s, block := loadCapellaFixture(t)
	blinded, err := block.Block.Blinded()
	require.NoError(t, err)
	blinded.Body.ExecutionPayload.WithdrawalsRoot = common.Hash{1}

	require.NoError(t, transition.ValidatingMachine.ProcessSlots(s, block.Block.Slot))
	require.ErrorContains(t, machine.ProcessBlock(transition.ValidatingMachine, s, blinded), "withdrawals root mismatch")
}

func TestProcessSyncAggregateRejectsUnresolvableDomain(t *testing.T) {
	s, block := loadCapellaFixture(t)
	require.NoError(t, transition.ValidatingMachine.ProcessSlots(s, block.Block.Slot))
	s.SetFork(nil)
	require.ErrorContains(t, transition.ValidatingMachine.ProcessSyncAggregate(s, block.Block.Body.SyncAggregate), "nil fork")
}

type syncAggregateRecorder struct {
	machine.BlockProcessor
	called bool
}

func (p *syncAggregateRecorder) ProcessSyncAggregate(abstract.BeaconState, *cltypes.SyncAggregate) error {
	p.called = true
	return nil
}

func TestProcessSyncAggregateIgnoredBeforeAltair(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	s := state.New(cfg)
	var publicKey [48]byte
	var withdrawalCredentials [32]byte
	validator := solid.NewValidatorFromParameters(
		publicKey,
		withdrawalCredentials,
		cfg.MaxEffectiveBalance,
		false,
		0,
		0,
		cfg.FarFutureEpoch,
		cfg.FarFutureEpoch,
	)
	require.NoError(t, s.AddValidator(validator, cfg.MaxEffectiveBalance))
	require.NoError(t, s.SetSlot(1))

	block := cltypes.NewBeaconBlock(cfg, clparams.Phase0Version)
	block.Slot = s.Slot()
	block.ProposerIndex = 0
	latestHeader := s.LatestBlockHeader()
	parentRoot, err := (&latestHeader).HashSSZ()
	require.NoError(t, err)
	block.ParentRoot = parentRoot
	processor := &syncAggregateRecorder{BlockProcessor: transition.DefaultMachine}

	require.NoError(t, machine.ProcessBlockWithSignatureValidation(processor, s, block, false))
	require.False(t, processor.called)
}

func TestProcessAttestationsRequiresAnAttesterPerCommittee(t *testing.T) {
	for _, tc := range []struct {
		name          string
		setLastMember bool
		wantErr       string
	}{
		{"no attester", false, "no attesters in committee"},
		{"only the last member attests", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			s := state.New(cfg)
			s.SetVersion(clparams.ElectraVersion)
			for i := range 64 {
				var pk [48]byte
				binary.BigEndian.PutUint64(pk[:], uint64(i))
				v := solid.NewValidatorFromParameters(pk, common.Hash{}, cfg.MinActivationBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
				require.NoError(t, s.AddValidator(v, cfg.MinActivationBalance))
				s.AddCurrentEpochParticipationFlags(0)
				s.AddPreviousEpochParticipationFlags(0)
			}
			require.NoError(t, s.SetSlot(1))

			committee, err := s.GetBeaconCommitee(0, 0)
			require.NoError(t, err)
			require.Greater(t, len(committee), 1)
			n := len(committee)
			bits := make([]byte, n/8+1)
			bits[n/8] |= 1 << (n % 8)
			if tc.setLastMember {
				bits[(n-1)/8] |= 1 << ((n - 1) % 8)
			}
			committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
			require.NoError(t, committeeBits.SetBitAt(0, true))
			attestations := solid.NewDynamicListSSZ[*solid.Attestation](int(cfg.MaxAttestationsElectra))
			attestations.Append(&solid.Attestation{
				AggregationBits: solid.BitlistFromBytes(bits, int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot)),
				CommitteeBits:   committeeBits,
				Data:            &solid.AttestationData{Source: s.CurrentJustifiedCheckpoint()},
			})

			err = transition.DefaultMachine.ProcessAttestations(s, attestations, 0)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}
