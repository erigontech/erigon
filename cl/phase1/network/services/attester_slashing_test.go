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

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

func TestAttesterSlashingServiceIgnoresDisjointIndices(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.ElectraVersion} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			anchor := state.New(&cfg)
			anchor.SetVersion(version)
			synced := synced_data.NewSyncedDataManager(&cfg, true)
			opPool := pool.NewOperationsPool(&cfg)
			store, err := forkchoice.NewForkChoiceStore(eth_clock.NewEthereumClock(anchor.GenesisTime(), common.Hash{}, &cfg), anchor, nil, opPool, nil, nil, synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
			require.NoError(t, err)
			root, err := anchor.BlockRoot()
			require.NoError(t, err)
			require.NoError(t, synced.OnHeadStateWithBlockRoot(anchor, root))
			slashing := cltypes.NewAttesterSlashing(version)
			slashing.Attestation_1.AttestingIndices.Append(1)
			slashing.Attestation_2.AttestingIndices.Append(2)
			slashing.Attestation_1.Data.BeaconBlockRoot = common.Hash{1}
			slashing.Attestation_2.Data.BeaconBlockRoot = common.Hash{2}

			service := NewAttesterSlashingService(store, &cfg)
			err = service.ProcessMessage(t.Context(), nil, slashing)

			require.ErrorIs(t, err, ErrIgnore)
			require.Empty(t, opPool.AttesterSlashingsPool.Raw())
		})
	}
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

	service := NewAttesterSlashingService(store, &cfg)
	err = service.ProcessMessage(t.Context(), nil, slashing)

	require.ErrorIs(t, err, ErrIgnore)
	require.Empty(t, opPool.AttesterSlashingsPool.Raw())

	slashing.Attestation_2.Data.BeaconBlockRoot = slashing.Attestation_1.Data.BeaconBlockRoot
	err = service.ProcessMessage(t.Context(), nil, slashing)

	require.ErrorIs(t, err, ErrIgnore, "a disabled slashing is ignored before it is validated")
}

func TestAttesterSlashingServiceIzar(t *testing.T) {
	f := newPQGossipFixture(t)
	newStoreAt := func(t *testing.T, justified *state.CachingBeaconState) (*forkchoice.ForkChoiceStore, pool.OperationsPool) {
		t.Helper()
		opPool := pool.NewOperationsPool(f.cfg)
		anchor, err := justified.Copy()
		require.NoError(t, err)
		graph, err := fork_graph.NewForkGraphDisk(anchor, f.syncedData, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
		require.NoError(t, err)
		store, err := forkchoice.NewForkChoiceStore(f.clock, anchor, nil, opPool, graph, beaconevents.NewEventEmitter(), f.syncedData, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
		require.NoError(t, err)
		return store, opPool
	}
	newStore := func(t *testing.T) (*forkchoice.ForkChoiceStore, pool.OperationsPool) {
		t.Helper()
		return newStoreAt(t, f.headState)
	}
	newSlashing := func(signer uint64) *cltypes.AttesterSlashing {
		slashing := cltypes.NewAttesterSlashing(clparams.IzarVersion)
		for i, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
			att.AttestingIndices.Append(f.committee[0])
			att.Data.BeaconBlockRoot = common.Hash{byte(i + 1)}
			var sig solid.XMSSSignature
			signed := f.sign(t, signer, f.signingRoot(t, att.Data, f.cfg.DomainBeaconAttester))
			copy(sig[:], signed[:])
			att.XMSSSignatures.Append(&sig)
		}
		return slashing
	}

	t.Run("valid xmss slashing accepted", func(t *testing.T) {
		store, opPool := newStore(t)
		require.NoError(t, NewAttesterSlashingService(store, f.cfg).ProcessMessage(t.Context(), nil, newSlashing(f.committee[0])))
		require.Len(t, opPool.AttesterSlashingsPool.Raw(), 1)
	})

	t.Run("validator active in the head state only is accepted", func(t *testing.T) {
		justified, err := f.headState.Copy()
		require.NoError(t, err)
		require.NoError(t, justified.SetActivationEpochForValidatorAtIndex(int(f.committee[0]), f.cfg.FarFutureEpoch))
		store, opPool := newStoreAt(t, justified)
		require.NoError(t, NewAttesterSlashingService(store, f.cfg).ProcessMessage(t.Context(), nil, newSlashing(f.committee[0])))
		require.Len(t, opPool.AttesterSlashingsPool.Raw(), 1)
	})

	t.Run("validator slashed in the head state only is rejected", func(t *testing.T) {
		store, opPool := newStore(t)
		head, err := f.headState.Copy()
		require.NoError(t, err)
		require.NoError(t, head.SetValidatorSlashed(int(f.committee[0]), true))
		require.NoError(t, f.syncedData.OnHeadState(head))
		t.Cleanup(func() { require.NoError(t, f.syncedData.OnHeadState(f.headState)) })

		err = NewAttesterSlashingService(store, f.cfg).ProcessMessage(t.Context(), nil, newSlashing(f.committee[0]))
		require.ErrorIs(t, err, forkchoice.ErrNoSlashableValidators)
		require.NotErrorIs(t, err, ErrIgnore)
		require.Empty(t, opPool.AttesterSlashingsPool.Raw())
	})

	t.Run("invalid xmss signature rejected", func(t *testing.T) {
		store, opPool := newStore(t)
		err := NewAttesterSlashingService(store, f.cfg).ProcessMessage(t.Context(), nil, newSlashing(f.committee[1]))
		require.ErrorIs(t, err, pq.ErrInvalidSignature)
		require.NotErrorIs(t, err, ErrIgnore)
		require.Empty(t, opPool.AttesterSlashingsPool.Raw())
	})

	t.Run("too many signatures rejected before empty intersection ignore", func(t *testing.T) {
		store, opPool := newStore(t)
		slashing := cltypes.NewAttesterSlashing(clparams.IzarVersion)
		for i := range f.cfg.MaxAttesterSlashingSignaturesPerBlock {
			slashing.Attestation_1.AttestingIndices.Append(i)
		}
		slashing.Attestation_2.AttestingIndices.Append(f.cfg.MaxAttesterSlashingSignaturesPerBlock)
		err := NewAttesterSlashingService(store, f.cfg).ProcessMessage(t.Context(), nil, slashing)
		require.ErrorContains(t, err, "too many attester slashing signatures")
		require.NotErrorIs(t, err, ErrIgnore)
		require.Empty(t, opPool.AttesterSlashingsPool.Raw())
	})

	t.Run("signature limit applies to gossip, not to fork choice", func(t *testing.T) {
		limit := f.cfg.MaxAttesterSlashingSignaturesPerBlock
		t.Cleanup(func() { f.cfg.MaxAttesterSlashingSignaturesPerBlock = limit })
		f.cfg.MaxAttesterSlashingSignaturesPerBlock = 1
		store, opPool := newStore(t)
		slashing := newSlashing(f.committee[0])

		err := NewAttesterSlashingService(store, f.cfg).ProcessMessage(t.Context(), nil, slashing)
		require.ErrorContains(t, err, "too many attester slashing signatures: 2 > 1")
		require.Empty(t, opPool.AttesterSlashingsPool.Raw())

		require.NoError(t, store.OnAttesterSlashing(slashing, false, true))
		require.Len(t, opPool.AttesterSlashingsPool.Raw(), 1)
	})
}
