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

package consensus_tests

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/transition/machine"
)

type TransitionCore struct{}

func readTransitionPostState(root fs.FS, version clparams.StateVersion) (*state.CachingBeaconState, bool, error) {
	postState, err := spectest.ReadBeaconState(root, version, spectest.PostSsz)
	if os.IsNotExist(err) {
		return nil, true, nil
	}
	return postState, false, err
}

func transitionStateWithPrecomputedCheck(t *testing.T, impl machine.Interface, beaconState *state.CachingBeaconState, block *cltypes.SignedBeaconBlock) error {
	t.Helper()
	cfg := beaconState.BeaconConfig()
	if cfg.RoundSlotToEpoch(block.Block.Slot) <= cfg.RoundSlotToEpoch(beaconState.Slot()) {
		return machine.TransitionState(impl, beaconState, block)
	}

	precomputedState, err := beaconState.Copy()
	require.NoError(t, err)
	require.NoError(t, impl.ProcessSlots(precomputedState, cfg.RoundSlotToEpoch(block.Block.Slot)))
	_, err = precomputedState.HashSSZ()
	require.NoError(t, err)
	advancedErr := machine.TransitionStateFromPrecomputedEpochState(impl, precomputedState, block)
	var advancedState []byte
	if advancedErr == nil {
		advancedState, err = precomputedState.EncodeSSZ(nil)
		require.NoError(t, err)
	}

	transitionErr := machine.TransitionState(impl, beaconState, block)
	require.Equalf(t, transitionErr != nil, advancedErr != nil, "normal transition error: %v; precomputed transition error: %v", transitionErr, advancedErr)
	if transitionErr == nil {
		normalState, err := beaconState.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, normalState, advancedState)
	}
	return transitionErr
}

const blsSettingIgnored = 2

type unsignedMachine struct{ eth2.Impl }

func (*unsignedMachine) VerifyBlockSignature(abstract.BeaconState, *cltypes.SignedBeaconBlock) error {
	return nil
}

func (*unsignedMachine) ProcessAttestations(s abstract.BeaconState, attestations *solid.ListSSZ[*solid.Attestation], parentSlot uint64) error {
	if err := new(eth2.Impl).ProcessAttestations(s, attestations, parentSlot); err != nil {
		return err
	}
	return solid.RangeErr(attestations, func(_ int, att *solid.Attestation, _ int) error {
		indices, err := s.GetAttestingIndicies(att, true)
		if err != nil {
			return err
		}
		return state.ValidateIndexedAttestation(s, state.GetIndexedAttestation(att, indices))
	})
}

func (*unsignedMachine) ProcessSyncAggregate(s abstract.BeaconState, sync *cltypes.SyncAggregate) error {
	return new(eth2.Impl).ProcessSyncAggregate(s, sync)
}

func (*unsignedMachine) ProcessBlsToExecutionChange(s abstract.BeaconState, change *cltypes.SignedBLSToExecutionChange) error {
	return new(eth2.Impl).ProcessBlsToExecutionChange(s, change)
}

func (m *unsignedMachine) ProcessAttesterSlashing(s abstract.BeaconState, slashing *cltypes.AttesterSlashing) error {
	if !cltypes.IsSlashableAttestationData(slashing.Attestation_1.Data, slashing.Attestation_2.Data) {
		return errors.New("attestation data not slashable")
	}
	for _, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		if err := state.ValidateIndexedAttestation(s, att); err != nil {
			return err
		}
	}
	return m.SlashAttesters(s, slashing)
}

var unsignedValidatingMachine = &unsignedMachine{eth2.Impl{FullValidation: true}}

func machineForCase(root fs.FS, c spectest.TestCase) (machine.Interface, error) {
	var meta struct {
		BlsSetting int `yaml:"bls_setting"`
	}
	if err := spectest.ReadMeta(root, "meta.yaml", &meta); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if meta.BlsSetting == blsSettingIgnored {
		return unsignedValidatingMachine, nil
	}
	return c.Machine, nil
}

func transitionStateForBlsSetting(t *testing.T, impl machine.Interface, beaconState *state.CachingBeaconState, block *cltypes.SignedBeaconBlock, blsSetting int) error {
	t.Helper()
	if blsSetting == blsSettingIgnored {
		return machine.TransitionStateForReplay(unsignedValidatingMachine, beaconState, block)
	}
	return transitionStateWithPrecomputedCheck(t, impl, beaconState, block)
}

func (b *TransitionCore) Run(t *testing.T, root fs.FS, c spectest.TestCase) (err error) {
	var meta struct {
		PostFork   string `yaml:"post_fork"`
		ForkEpoch  uint64 `yaml:"fork_epoch"`
		BlockCount uint64 `yaml:"blocks_count"`
		BlsSetting int    `yaml:"bls_setting"`

		ForkBlock *uint64 `yaml:"fork_block,omitempty"`
	}
	if err := spectest.ReadMeta(root, "meta.yaml", &meta); err != nil {
		return err
	}
	startState, err := spectest.ReadBeaconState(root, c.Version()-1, spectest.PreSsz)
	require.NoError(t, err)
	stopState, expectedError, err := readTransitionPostState(root, c.Version())
	require.NoError(t, err)
	switch c.Version() {
	case clparams.AltairVersion:
		startState.BeaconConfig().AltairForkEpoch = meta.ForkEpoch
	case clparams.BellatrixVersion:
		startState.BeaconConfig().BellatrixForkEpoch = meta.ForkEpoch
	case clparams.CapellaVersion:
		startState.BeaconConfig().CapellaForkEpoch = meta.ForkEpoch
	case clparams.DenebVersion:
		startState.BeaconConfig().DenebForkEpoch = meta.ForkEpoch
	case clparams.ElectraVersion:
		startState.BeaconConfig().ElectraForkEpoch = meta.ForkEpoch
	case clparams.FuluVersion:
		startState.BeaconConfig().FuluForkEpoch = meta.ForkEpoch
	case clparams.GloasVersion:
		startState.BeaconConfig().GloasForkEpoch = meta.ForkEpoch
	case clparams.HezeVersion:
		startState.BeaconConfig().HezeForkEpoch = meta.ForkEpoch
	case clparams.IzarVersion:
		startState.BeaconConfig().IzarForkEpoch = meta.ForkEpoch
	}
	startSlot := startState.Slot()
	blockIndex := 0
	var transitionErr error
	for {
		testSlot, err := spectest.ReadBlockSlot(root, blockIndex)
		require.NoError(t, err)
		var block *cltypes.SignedBeaconBlock
		if testSlot/clparams.MainnetBeaconConfig.SlotsPerEpoch >= meta.ForkEpoch {
			block, err = spectest.ReadBlock(root, c.Version(), blockIndex)
			require.NoError(t, err)
		} else {
			block, err = spectest.ReadBlock(root, c.Version()-1, blockIndex)
			require.NoError(t, err)
		}

		if block == nil {
			break
		}
		blockIndex++
		transitionErr = transitionStateForBlsSetting(t, c.Machine, startState, block, meta.BlsSetting)
		if transitionErr != nil {
			if !expectedError {
				return fmt.Errorf("cannot transition state: %w. slot=%d. start_slot=%d", transitionErr, block.Block.Slot, startSlot)
			}
			break
		}
	}
	if expectedError {
		require.Error(t, transitionErr)
		require.EqualValues(t, meta.BlockCount, blockIndex, "only the final block may be invalid")
		return nil
	}
	expectedRoot, err := stopState.HashSSZ()
	require.NoError(t, err)
	haveRoot, err := startState.HashSSZ()
	require.NoError(t, err)
	assert.EqualValues(t, expectedRoot, haveRoot, "state root")
	return nil
}
