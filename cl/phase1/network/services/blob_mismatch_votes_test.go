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

package services

import (
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
)

func TestVotesForBlockWithMismatchedBlobHashesAreRejected(t *testing.T) {
	blocks, anchor, _ := tests.GetElectraRandom()
	block := blocks[0]
	block.Block.Body.ExecutionPayload.Transactions = &solid.TransactionsSSZ{}
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	slot := block.Block.Slot

	cfg := *anchor.BeaconConfig()
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	cfg.FuluForkEpoch, cfg.GloasForkEpoch = cfg.FarFutureEpoch, cfg.FarFutureEpoch
	synced := synced_data.NewSyncedDataManager(&cfg, true)
	graph, err := fork_graph.NewForkGraphDisk(anchor, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(
		eth_clock.NewEthereumClock(anchor.GenesisTime(), anchor.GenesisValidatorsRoot(), &cfg),
		anchor,
		execution_client.NewMockExecutionEngine(gomock.NewController(t)),
		pool.NewOperationsPool(&cfg),
		graph,
		beaconevents.NewEventEmitter(),
		synced,
		nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(),
		validator_params.NewValidatorParams(),
		false,
		nil,
	)
	require.NoError(t, err)
	require.NoError(t, synced.OnHeadStateWithBlockRoot(anchor, graph.AnchorRoot()))
	store.OnTick((anchor.GenesisTime() + slot*cfg.SecondsPerSlot) * 1000)

	clock := clockAtSlot(&cfg, slot, 0)
	verifier := NewBatchSignatureVerifier(t.Context(), nil)
	attestations := NewAttestationService(t.Context(), store, nil, clock, synced, &cfg, aggregateTestNetworkConfig, beaconevents.NewEventEmitter(), verifier, false)
	aggregates := NewAggregateAndProofService(t.Context(), synced, store, clock, &cfg, aggregateTestNetworkConfig, pool.NewOperationsPool(&cfg), true, verifier, false)

	attestation := &solid.SingleAttestation{Data: &solid.AttestationData{
		Slot:            slot,
		BeaconBlockRoot: root,
		Target:          solid.Checkpoint{Epoch: slot / cfg.SlotsPerEpoch, Root: root},
	}}
	aggregate, err := attestation.ToAttestation(0, 1, int(cfg.MaxCommitteesPerSlot), &cfg)
	require.NoError(t, err)
	votes := map[string]func() error{
		"attestation": func() error {
			subnet := uint64(0)
			return attestations.ProcessMessage(t.Context(), &subnet, &AttestationForGossip{SingleAttestation: attestation, ImmediateProcess: true})
		},
		"aggregate": func() error {
			return aggregates.ProcessMessage(t.Context(), nil, &SignedAggregateAndProofForGossip{
				SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{Message: &cltypes.AggregateAndProof{
					Aggregate:      aggregate,
					SelectionProof: common.Bytes96{1},
				}},
				ImmediateProcess: true,
			})
		},
	}
	for name, vote := range votes {
		require.ErrorIs(t, vote(), ErrIgnore, name)
	}
	require.ErrorIs(t, store.OnBlock(t.Context(), block, true, true, true), forkchoice.ErrBlockInvalid)
	for name, vote := range votes {
		err := vote()
		require.ErrorContains(t, err, "failed validation", name)
		require.False(t, serviceinterface.IsIgnore(err), name)
	}
}
