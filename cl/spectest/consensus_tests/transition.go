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
	"fmt"
	"io/fs"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/transition"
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

func transitionStateWithPrecomputedCheck(t *testing.T, impl machine.Interface, beaconState *state.CachingBeaconState, block *cltypes.SignedBeaconBlock) (transitionErr error) {
	t.Helper()
	// From Gloas the block import checks signatures beside the transition, which impl does not.
	if block.Version() >= clparams.GloasVersion {
		imported, err := beaconState.Copy()
		require.NoError(t, err)
		importErr := transition.TransitionState(imported, block, nil, true)
		defer func() {
			require.Equalf(t, transitionErr != nil, importErr != nil, "transition error: %v; import transition error: %v", transitionErr, importErr)
			if transitionErr == nil {
				want, err := beaconState.HashSSZ()
				require.NoError(t, err)
				have, err := imported.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, want, have)
			}
		}()
	}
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

	transitionErr = machine.TransitionState(impl, beaconState, block)
	require.Equalf(t, transitionErr != nil, advancedErr != nil, "normal transition error: %v; precomputed transition error: %v", transitionErr, advancedErr)
	if transitionErr == nil {
		normalState, err := beaconState.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, normalState, advancedState)
	}
	return transitionErr
}

func (b *TransitionCore) Run(t *testing.T, root fs.FS, c spectest.TestCase) (err error) {
	var meta struct {
		PostFork   string `yaml:"post_fork"`
		ForkEpoch  uint64 `yaml:"fork_epoch"`
		BlockCount uint64 `yaml:"blocks_count"`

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
		transitionErr = transitionStateWithPrecomputedCheck(t, c.Machine, startState, block)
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
