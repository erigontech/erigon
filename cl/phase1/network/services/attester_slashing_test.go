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

package services

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

// newTestAttesterSlashingService returns the service of a synced store with the given head, and the store's pool.
func newTestAttesterSlashingService(t *testing.T, head *state.CachingBeaconState) (AttesterSlashingService, pool.OperationsPool) {
	t.Helper()
	synced := synced_data.NewSyncedDataManager(head.BeaconConfig(), true)
	opPool := pool.NewOperationsPool(head.BeaconConfig())
	store, err := forkchoice.NewForkChoiceStore(eth_clock.NewEthereumClock(head.GenesisTime(), common.Hash{}, head.BeaconConfig()), head, nil, opPool, nil, nil, synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	root, err := head.BlockRoot()
	require.NoError(t, err)
	require.NoError(t, synced.OnHeadStateWithBlockRoot(head, root))
	return NewAttesterSlashingService(store), opPool
}

func TestAttesterSlashingServiceIgnoresDisjointIndices(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.ElectraVersion} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			anchor := state.New(&cfg)
			anchor.SetVersion(version)
			service, opPool := newTestAttesterSlashingService(t, anchor)
			slashing := cltypes.NewAttesterSlashing(version)
			slashing.Attestation_1.AttestingIndices.Append(1)
			slashing.Attestation_2.AttestingIndices.Append(2)
			slashing.Attestation_1.Data.BeaconBlockRoot = common.Hash{1}
			slashing.Attestation_2.Data.BeaconBlockRoot = common.Hash{2}

			err := service.ProcessMessage(t.Context(), nil, slashing)

			require.ErrorIs(t, err, ErrIgnore)
			require.Empty(t, opPool.AttesterSlashingsPool.Raw())
		})
	}
}

// The head has slashed the whole intersection, and no index of it is seen.
func TestAttesterSlashingServiceRejectsSlashingOfSlashedValidators(t *testing.T) {
	blocks, _, post := tests.GetPhase0Random()
	service, opPool := newTestAttesterSlashingService(t, post)
	slashing := blocks[0].Block.Body.AttesterSlashings.Get(0)

	for range 2 {
		err := service.ProcessMessage(t.Context(), nil, slashing)

		require.EqualError(t, err, "no slashable validators in intersection")
		require.NotErrorIs(t, err, ErrIgnore)
	}
	require.Empty(t, opPool.AttesterSlashingsPool.Raw())
}

func TestAttesterSlashingServiceIgnoresSlashingFromDisabledEpoch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, cfg.FarFutureEpoch
	cfg.AttesterSlashingsDisabledEpoch = 0
	cfg.InitializeForkSchedule()
	key, err := bls.GenerateKey()
	require.NoError(t, err)
	anchor := state.New(&cfg)
	anchor.SetVersion(clparams.ElectraVersion)
	validator := solid.NewValidatorFromParameters([48]byte(bls.CompressPublicKey(key.PublicKey())), common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
	require.NoError(t, anchor.AddValidator(validator, cfg.MaxEffectiveBalance))
	synced := synced_data.NewSyncedDataManager(&cfg, true)
	opPool := pool.NewOperationsPool(&cfg)
	store, err := forkchoice.NewForkChoiceStore(eth_clock.NewEthereumClock(anchor.GenesisTime(), common.Hash{}, &cfg), anchor, nil, opPool, nil, beaconevents.NewEventEmitter(), synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	require.NoError(t, synced.OnHeadState(anchor))
	slashing := newTestAttesterSlashing()
	slashing.Attestation_1.AttestingIndices.Set(0, 0)
	slashing.Attestation_2.AttestingIndices.Set(0, 0)
	slashing.Attestation_1.Data.BeaconBlockRoot = common.Hash{1}
	slashing.Attestation_2.Data.BeaconBlockRoot = common.Hash{2}
	for _, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		domain, err := anchor.GetDomain(cfg.DomainBeaconAttester, att.Data.Target.Epoch)
		require.NoError(t, err)
		signingRoot, err := fork.ComputeSigningRoot(att.Data, domain)
		require.NoError(t, err)
		copy(att.Signature[:], key.Sign(signingRoot[:]).Bytes())
	}

	err = NewAttesterSlashingService(store).ProcessMessage(t.Context(), nil, slashing)

	require.ErrorIs(t, err, ErrIgnore)
	require.Empty(t, opPool.AttesterSlashingsPool.Raw())
}

// The spec rejects a slashing that fails process_attester_slashing. Only a late copy, whose validators are all slashed,
// is not the fault of the peer.
func TestAttesterSlashingServiceRejectsSlashingOfWithdrawnValidators(t *testing.T) {
	blocks, pre, _ := tests.GetPhase0Random()
	slashing := blocks[0].Block.Body.AttesterSlashings.Get(0)
	for i := range slashing.Attestation_1.AttestingIndices.Length() {
		require.NoError(t, pre.SetWithdrawableEpochForValidatorAtIndex(int(slashing.Attestation_1.AttestingIndices.Get(i)), 0))
	}
	service, opPool := newTestAttesterSlashingService(t, pre)

	for range 2 {
		err := service.ProcessMessage(t.Context(), nil, slashing)

		require.EqualError(t, err, "no slashable validators in intersection")
		require.NotErrorIs(t, err, ErrIgnore)
	}
	require.Empty(t, opPool.AttesterSlashingsPool.Raw())
}
