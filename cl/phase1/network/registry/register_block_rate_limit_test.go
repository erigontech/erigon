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
	"fmt"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/metrics"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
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

// Blocks that the block service ignores must not stop a later block from the same peer.
func TestBeaconBlockAfterIgnoredBlocksFromThePeerIsProcessed(t *testing.T) {
	ctrl := gomock.NewController(t)
	digest := common.Bytes4{0x11, 0x22, 0x33, 0x44}
	beaconConfig := clparams.BeaconConfigs[chainspec.MainnetChainID]
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]

	h, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	// The block topic has score parameters, so the router needs peer scoring.
	ps, err := pubsub.NewGossipSub(t.Context(), h, pubsub.WithPeerScore(
		&pubsub.PeerScoreParams{
			Topics:            map[string]*pubsub.TopicScoreParams{},
			AppSpecificScore:  func(peer.ID) float64 { return 0 },
			AppSpecificWeight: 1,
			DecayInterval:     time.Second,
			DecayToZero:       0.01,
			RetainScore:       time.Minute,
		},
		&pubsub.PeerScoreThresholds{},
	))
	require.NoError(t, err)

	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().CurrentForkDigest().Return(digest, nil).AnyTimes()
	clock.EXPECT().StateVersionByForkDigest(digest).Return(clparams.Phase0Version, nil).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(uint64(0)).AnyTimes()
	clock.EXPECT().ComputeForkDigest(gomock.Any()).Return(digest, nil).AnyTimes()

	p2pManager := p2p_mock.NewMockP2PManager(ctrl)
	p2pManager.EXPECT().Pubsub().Return(ps).AnyTimes()
	// A nil host makes local publishes run the validator like a peer's message.
	p2pManager.EXPECT().Host().Return(nil).AnyTimes()
	p2pManager.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()
	p2pManager.EXPECT().MarkPeerUseful(gomock.Any()).AnyTimes()

	gm := gossip.NewGossipManager(t.Context(), p2pManager, &beaconConfig, &networkConfig, clock, false, 0, datasize.MB, datasize.MB, false)
	t.Cleanup(func() { require.NoError(t, gm.Close()) })

	blockService := service_mock.NewMockBlockService(ctrl)
	blockService.EXPECT().Names().Return([]string{clgossip.TopicNameBeaconBlock})
	blocks := map[string]*cltypes.SignedBeaconBlock{}
	blockService.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ peer.ID, data []byte, _ clparams.StateVersion) (*cltypes.SignedBeaconBlock, error) {
			block := new(cltypes.SignedBeaconBlock)
			blocks[string(data)] = block
			return block, nil
		}).AnyTimes()
	var processed bool
	blockService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ *uint64, block *cltypes.SignedBeaconBlock) error {
			if block != blocks["block"] {
				return services.ErrIgnore
			}
			processed = true
			return nil
		}).AnyTimes()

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
	syncContributionService.EXPECT().Names().Return(nil)
	aggregateAndProofService.EXPECT().Names().Return(nil)
	syncCommitteeMessagesService.EXPECT().Names().Return(nil)
	attesterSlashingService.EXPECT().Names().Return(nil)
	voluntaryExitService.EXPECT().Names().Return(nil)
	blsToExecutionChangeService.EXPECT().Names().Return(nil)
	proposerSlashingService.EXPECT().Names().Return(nil)
	attestationService.EXPECT().Names().Return(nil)
	blobService.EXPECT().Names().Return(nil)
	dataColumnSidecarService.EXPECT().Names().Return(nil)
	executionPayloadService.EXPECT().Names().Return(nil)
	payloadAttestationService.EXPECT().Names().Return(nil)
	proposerPreferencesService.EXPECT().Names().Return(nil)
	executionPayloadBidService.EXPECT().Names().Return(nil)

	RegisterGossipServices(
		gm, forkchoice_mock.NewForkChoiceStorageMock(t), func() uint64 { return 0 }, clock, &beaconConfig, func() uint64 { return 0 }, blockService,
		attesterSlashingService, blobService, dataColumnSidecarService, syncCommitteeMessagesService,
		syncContributionService, aggregateAndProofService, attestationService, voluntaryExitService,
		blsToExecutionChangeService, proposerSlashingService, executionPayloadService,
		payloadAttestationService, proposerPreferencesService, executionPayloadBidService,
	)

	// More ignored blocks than any plausible burst.
	for i := range 32 {
		require.EqualError(t, gm.Publish(t.Context(), clgossip.TopicNameBeaconBlock, fmt.Appendf(nil, "ignored-%d", i)), pubsub.RejectValidationIgnored)
	}
	require.NoError(t, gm.Publish(t.Context(), clgossip.TopicNameBeaconBlock, []byte("block")))
	require.True(t, processed)
}
