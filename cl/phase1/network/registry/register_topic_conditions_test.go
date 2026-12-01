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

package registry

import (
	"context"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/metrics"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	p2p_mock "github.com/erigontech/erigon/cl/p2p/mock_services"
	forkchoice_mock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/gossip"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	service_mock "github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func TestRegisteredAttestationAndAggregateUseStallReadiness(t *testing.T) {
	ctrl := gomock.NewController(t)
	host, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, host.Close()) })
	ps, err := pubsub.NewGossipSub(t.Context(), host)
	require.NoError(t, err)

	beaconCfg := clparams.BeaconConfigs[chainspec.MainnetChainID]
	networkCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
	digest := common.Bytes4{1, 2, 3, 4}
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().CurrentForkDigest().Return(digest, nil).AnyTimes()
	clock.EXPECT().StateVersionByForkDigest(digest).Return(clparams.FuluVersion, nil).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(uint64(9)).AnyTimes()
	clock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(uint64(0)).AnyTimes()
	clock.EXPECT().ComputeForkDigest(gomock.Any()).Return(digest, nil).AnyTimes()

	p2pManager := p2p_mock.NewMockP2PManager(ctrl)
	p2pManager.EXPECT().Pubsub().Return(ps).AnyTimes()
	p2pManager.EXPECT().Host().Return(nil).AnyTimes()
	p2pManager.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()
	p2pManager.EXPECT().MarkPeerUseful(gomock.Any()).AnyTimes()
	p2pManager.EXPECT().UpdateENRSyncNets(gomock.Any(), gomock.Any()).AnyTimes()
	gm := gossip.NewGossipManager(t.Context(), p2pManager, &beaconCfg, &networkCfg, clock, false, 0, datasize.MB, datasize.MB, false)
	t.Cleanup(func() { require.NoError(t, gm.Close()) })

	blockService := service_mock.NewMockBlockService(ctrl)
	syncContributionService := service_mock.NewMockSyncContributionService(ctrl)
	aggregateAndProofService := service_mock.NewMockAggregateAndProofService(ctrl)
	syncCommitteeMessagesService := service_mock.NewMockSyncCommitteeMessagesService(ctrl)
	attesterSlashingService := service_mock.NewMockAttesterSlashingService(ctrl)
	voluntaryExitService := service_mock.NewMockVoluntaryExitService(ctrl)
	blsToExecutionChangeService := service_mock.NewMockBLSToExecutionChangeService(ctrl)
	proposerSlashingService := service_mock.NewMockProposerSlashingService(ctrl)
	attestationService := service_mock.NewMockAttestationService(ctrl)
	blobService := service_mock.NewMockBlobSidecarsService(ctrl)
	dataColumnSidecarService := service_mock.NewMockDataColumnSidecarService(ctrl)
	executionPayloadService := service_mock.NewMockExecutionPayloadService(ctrl)
	payloadAttestationService := service_mock.NewMockPayloadAttestationService(ctrl)
	proposerPreferencesService := service_mock.NewMockProposerPreferencesService(ctrl)
	executionPayloadBidService := service_mock.NewMockExecutionPayloadBidService(ctrl)

	blockService.EXPECT().Names().Return(nil).AnyTimes()
	syncContributionService.EXPECT().Names().Return(nil).AnyTimes()
	syncCommitteeMessagesService.EXPECT().Names().Return(nil).AnyTimes()
	attesterSlashingService.EXPECT().Names().Return(nil).AnyTimes()
	voluntaryExitService.EXPECT().Names().Return(nil).AnyTimes()
	blsToExecutionChangeService.EXPECT().Names().Return(nil).AnyTimes()
	proposerSlashingService.EXPECT().Names().Return(nil).AnyTimes()
	blobService.EXPECT().Names().Return(nil).AnyTimes()
	dataColumnSidecarService.EXPECT().Names().Return(nil).AnyTimes()
	executionPayloadService.EXPECT().Names().Return(nil).AnyTimes()
	payloadAttestationService.EXPECT().Names().Return(nil).AnyTimes()
	proposerPreferencesService.EXPECT().Names().Return(nil).AnyTimes()
	executionPayloadBidService.EXPECT().Names().Return(nil).AnyTimes()
	attestationTopic := clgossip.TopicNameBeaconAttestation(0)
	aggregateTopic := clgossip.TopicNameBeaconAggregateAndProof
	attestationService.EXPECT().Names().Return([]string{attestationTopic}).AnyTimes()
	aggregateAndProofService.EXPECT().Names().Return([]string{aggregateTopic}).AnyTimes()
	attestationService.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(new(services.AttestationForGossip), nil).Times(1)
	aggregateAndProofService.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(new(services.SignedAggregateAndProofForGossip), nil).Times(1)
	attestationService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	aggregateAndProofService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	forkChoice := forkchoice_mock.NewForkChoiceStorageMock(t)
	forkChoice.StallObservedVal = true
	RegisterGossipServices(
		gm, forkChoice, func() uint64 { return 0 }, clock, &beaconCfg, func() uint64 { return 0 }, blockService,
		attesterSlashingService, blobService, dataColumnSidecarService, syncCommitteeMessagesService,
		syncContributionService, aggregateAndProofService, attestationService, voluntaryExitService,
		blsToExecutionChangeService, proposerSlashingService, executionPayloadService,
		payloadAttestationService, proposerPreferencesService, executionPayloadBidService,
	)

	for _, topic := range []string{attestationTopic, aggregateTopic} {
		require.NoError(t, gm.SubscribeWithExpiry(topic, time.Now().Add(time.Minute)))
		require.NoError(t, gm.Publish(context.Background(), topic, []byte(topic)))
	}
	forkChoice.StallObservedVal = false
	for _, topic := range []string{attestationTopic, aggregateTopic} {
		require.EqualError(t, gm.Publish(context.Background(), topic, []byte("closed-"+topic)), pubsub.RejectValidationIgnored)
	}
}
