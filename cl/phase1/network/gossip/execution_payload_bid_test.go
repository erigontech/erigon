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

package gossip_test

import (
	"testing"
	"testing/synctest"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	forkchoice_mock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/gossip"
	"github.com/erigontech/erigon/cl/phase1/network/registry"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	service_mock "github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
)

func TestExecutionPayloadBidPeerLimitOnLocalProposer(t *testing.T) {
	const slot, proposer, gasLimit = 100, 7, 30_000_000
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	cfg.BlobSchedule, cfg.GasLimitSchedule = nil, nil
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClockWithNow(0, common.Hash{}, &cfg, func() time.Time {
		return time.Unix(int64(slot*cfg.SecondsPerSlot), 0)
	})

	builderKey, err := bls.GenerateKey()
	require.NoError(t, err)
	parentRoot, parentHash, dependentRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}
	parent := state.New(&cfg)
	parent.SetVersion(clparams.GloasVersion)
	parent.SetFork(&cltypes.Fork{CurrentVersion: utils.Uint32ToBytes4(uint32(cfg.GloasForkVersion))})
	require.NoError(t, parent.SetSlot(slot-1))
	parent.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 2})
	parent.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{ParentBlockHash: parentHash, BlockHash: common.Hash{4}})
	// This balance lets the builder forward one bid and cover each of the higher bids.
	parent.GetBuilders().Append(&cltypes.Builder{
		Pubkey:            common.Bytes48(bls.CompressPublicKey(builderKey.PublicKey())),
		Version:           cfg.PayloadBuilderVersion,
		Balance:           cfg.MinDepositAmount + 100,
		WithdrawableEpoch: cfg.FarFutureEpoch,
	})
	fc := forkchoice_mock.NewForkChoiceStorageMock(t)
	fc.HeadVal, fc.HighestSeenVal = parentRoot, slot-1
	fc.Headers[parentRoot] = &cltypes.BeaconBlockHeader{Slot: slot - 1}
	fc.StateAtBlockRootVal[parentRoot] = parent
	fc.ShouldBuildOnFullVal = new(false)
	fc.Ancestors[2*cfg.SlotsPerEpoch-1] = forkchoice.ForkChoiceNode{Root: dependentRoot}
	fc.ExecutionPayloadStatusMap[parentHash] = execution_client.PayloadStatusValidated
	fc.ExecutionPayloadGasLimitMap[parentHash] = gasLimit
	bids := pool.NewEpbsPool()
	bids.ProposerPreferences.Add(pool.ProposerPreferencesKey{Slot: slot, DependentRoot: dependentRoot},
		&cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{
			ProposalSlot: slot, ValidatorIndex: proposer, DependentRoot: dependentRoot, TargetGasLimit: gasLimit,
		}})
	validators := validator_params.NewValidatorParams()
	validators.AddAttachedValidator(proposer)
	service := services.NewExecutionPayloadBidService(t.Context(), nil, fc, clock, &cfg, bids, beaconevents.NewEventEmitter(), validators)
	ctrl := gomock.NewController(t)
	gm := gossip.NewScoredGossipManagerForTest(t, ctrl, clock, &cfg)
	observed := &countingBidDecoder{ExecutionPayloadBidService: service}
	registerBidTopic(ctrl, gm, fc, clock, &cfg, observed)
	receive := gm.TopicReceiverForTest(t, clgossip.TopicNameExecutionPayloadBid)

	domain, err := parent.GetDomain(cfg.DomainBeaconBuilder, state.Epoch(parent))
	require.NoError(t, err)
	sendBid := func(t *testing.T, from peer.ID, value uint64) pubsub.ValidationResult {
		t.Helper()
		bid := &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
			ParentBlockRoot: parentRoot, ParentBlockHash: parentHash, BlockHash: common.Hash{5},
			Slot: slot, Value: value, GasLimit: gasLimit,
			BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
		}}
		root, err := fork.ComputeSigningRoot(bid.Message, domain)
		require.NoError(t, err)
		bid.Signature = common.Bytes96(builderKey.Sign(root[:]).Bytes())
		data, err := bid.EncodeSSZ(nil)
		require.NoError(t, err)
		return receive(from, data)
	}
	key := pool.HighestBidKey{Slot: slot, ParentBlockRoot: parentRoot, ParentBlockHash: parentHash}
	requireBest := func(t *testing.T, value uint64) {
		t.Helper()
		best, ok := bids.GetHighestBid(key)
		require.True(t, ok)
		require.Equal(t, value, best.Message.Value)
	}

	// Keep the token bucket from refilling between deliveries, even on a slow machine.
	synctest.Test(t, func(t *testing.T) {
		const burst = 16
		require.Equal(t, pubsub.ValidationAccept, sendBid(t, "peer A", 1))
		for value := uint64(2); value <= burst; value++ {
			require.Equal(t, pubsub.ValidationIgnore, sendBid(t, "peer A", value))
		}
		requireBest(t, burst)
		require.Equal(t, burst, observed.decoded)

		require.Equal(t, pubsub.ValidationIgnore, sendBid(t, "peer A", burst+1))
		require.Equal(t, burst, observed.decoded, "an exhausted peer must be stopped before decoding and signature verification")
		requireBest(t, burst)

		require.Equal(t, pubsub.ValidationIgnore, sendBid(t, "peer B", burst+2))
		requireBest(t, burst+2)
		forwarded, ok := bids.ForwardedBidValues.Get(key)
		require.True(t, ok)
		require.Equal(t, uint64(1), forwarded)
	})
}

type countingBidDecoder struct {
	services.ExecutionPayloadBidService
	decoded int
}

func (s *countingBidDecoder) DecodeGossipMessage(from peer.ID, data []byte, version clparams.StateVersion) (*cltypes.SignedExecutionPayloadBid, error) {
	s.decoded++
	return s.ExecutionPayloadBidService.DecodeGossipMessage(from, data, version)
}

func registerBidTopic(ctrl *gomock.Controller, gm *gossip.GossipManager, fc forkchoice.ForkChoiceStorageReader, clock eth_clock.EthereumClock, cfg *clparams.BeaconChainConfig, bids services.ExecutionPayloadBidService) {
	blocks := service_mock.NewMockBlockService(ctrl)
	attesterSlashings := service_mock.NewMockAttesterSlashingService(ctrl)
	blobs := service_mock.NewMockBlobSidecarsService(ctrl)
	columns := service_mock.NewMockDataColumnSidecarService(ctrl)
	syncMessages := service_mock.NewMockSyncCommitteeMessagesService(ctrl)
	contributions := service_mock.NewMockSyncContributionService(ctrl)
	aggregates := service_mock.NewMockAggregateAndProofService(ctrl)
	attestations := service_mock.NewMockAttestationService(ctrl)
	exits := service_mock.NewMockVoluntaryExitService(ctrl)
	changes := service_mock.NewMockBLSToExecutionChangeService(ctrl)
	proposerSlashings := service_mock.NewMockProposerSlashingService(ctrl)
	payloads := service_mock.NewMockExecutionPayloadService(ctrl)
	payloadAttestations := service_mock.NewMockPayloadAttestationService(ctrl)
	preferences := service_mock.NewMockProposerPreferencesService(ctrl)
	blocks.EXPECT().Names().Return(nil)
	attesterSlashings.EXPECT().Names().Return(nil)
	blobs.EXPECT().Names().Return(nil)
	columns.EXPECT().Names().Return(nil)
	syncMessages.EXPECT().Names().Return(nil)
	contributions.EXPECT().Names().Return(nil)
	aggregates.EXPECT().Names().Return(nil)
	attestations.EXPECT().Names().Return(nil)
	exits.EXPECT().Names().Return(nil)
	changes.EXPECT().Names().Return(nil)
	proposerSlashings.EXPECT().Names().Return(nil)
	payloads.EXPECT().Names().Return(nil)
	payloadAttestations.EXPECT().Names().Return(nil)
	preferences.EXPECT().Names().Return(nil)
	registry.RegisterGossipServices(gm, fc, func(selectedRoot func() (common.Hash, bool)) bool {
		_, ok := selectedRoot()
		return ok
	}, clock, cfg, func() uint64 { return 0 }, blocks, attesterSlashings, blobs, columns,
		syncMessages, contributions, aggregates, attestations, exits, changes, proposerSlashings, payloads, payloadAttestations, preferences, bids)
}
