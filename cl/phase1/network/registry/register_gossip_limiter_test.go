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

// ignoredBeforeRealMessage is more ignored messages than any plausible per-peer burst.
const ignoredBeforeRealMessage = 128

func decodeNew[T any](peer.ID, []byte, clparams.StateVersion) (*T, error) { return new(T), nil }

// ignoreUntilReal ignores the first ignoredBeforeRealMessage messages and processes the next one.
func ignoreUntilReal[T any](processed *int) func(context.Context, *uint64, *T) error {
	calls := 0
	return func(context.Context, *uint64, *T) error {
		calls++
		if calls <= ignoredBeforeRealMessage {
			return services.ErrIgnore
		}
		*processed++
		return nil
	}
}

type registryServiceMocks struct {
	block                *service_mock.MockBlockService
	syncContribution     *service_mock.MockSyncContributionService
	aggregateAndProof    *service_mock.MockAggregateAndProofService
	syncCommitteeMessage *service_mock.MockSyncCommitteeMessagesService
	attesterSlashing     *service_mock.MockAttesterSlashingService
	voluntaryExit        *service_mock.MockVoluntaryExitService
	blsToExecutionChange *service_mock.MockBLSToExecutionChangeService
	proposerSlashing     *service_mock.MockProposerSlashingService
	attestation          *service_mock.MockAttestationService
	blob                 *service_mock.MockBlobSidecarsService
	dataColumnSidecar    *service_mock.MockDataColumnSidecarService
	executionPayload     *service_mock.MockExecutionPayloadService
	payloadAttestation   *service_mock.MockPayloadAttestationService
	proposerPreferences  *service_mock.MockProposerPreferencesService
	executionPayloadBid  *service_mock.MockExecutionPayloadBidService
}

func newRegistryServiceMocks(ctrl *gomock.Controller) *registryServiceMocks {
	return &registryServiceMocks{
		block:                service_mock.NewMockBlockService(ctrl),
		syncContribution:     service_mock.NewMockSyncContributionService(ctrl),
		aggregateAndProof:    service_mock.NewMockAggregateAndProofService(ctrl),
		syncCommitteeMessage: service_mock.NewMockSyncCommitteeMessagesService(ctrl),
		attesterSlashing:     service_mock.NewMockAttesterSlashingService(ctrl),
		voluntaryExit:        service_mock.NewMockVoluntaryExitService(ctrl),
		blsToExecutionChange: service_mock.NewMockBLSToExecutionChangeService(ctrl),
		proposerSlashing:     service_mock.NewMockProposerSlashingService(ctrl),
		attestation:          service_mock.NewMockAttestationService(ctrl),
		blob:                 service_mock.NewMockBlobSidecarsService(ctrl),
		dataColumnSidecar:    service_mock.NewMockDataColumnSidecarService(ctrl),
		executionPayload:     service_mock.NewMockExecutionPayloadService(ctrl),
		payloadAttestation:   service_mock.NewMockPayloadAttestationService(ctrl),
		proposerPreferences:  service_mock.NewMockProposerPreferencesService(ctrl),
		executionPayloadBid:  service_mock.NewMockExecutionPayloadBidService(ctrl),
	}
}

// A message that the service ignores also uses up a per-peer limiter, and gossipsub keeps it seen, so a limiter
// would let a peer suppress the real message: copies from other peers are dropped as duplicates. Topics where one
// peer can relay any number of distinct valid messages must not have one.
func TestMessageAfterIgnoredMessagesFromThePeerIsProcessed(t *testing.T) {
	for _, tc := range []struct {
		topic  string
		expect func(m *registryServiceMocks, processed *int)
	}{
		{clgossip.TopicNameBeaconBlock, func(m *registryServiceMocks, processed *int) {
			m.block.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(decodeNew[cltypes.SignedBeaconBlock]).AnyTimes()
			m.block.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(ignoreUntilReal[cltypes.SignedBeaconBlock](processed)).AnyTimes()
		}},
		{clgossip.TopicNameSyncCommitteeContributionAndProof, func(m *registryServiceMocks, processed *int) {
			m.syncContribution.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(decodeNew[services.SignedContributionAndProofForGossip]).AnyTimes()
			m.syncContribution.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(ignoreUntilReal[services.SignedContributionAndProofForGossip](processed)).AnyTimes()
		}},
		{clgossip.TopicNameAttesterSlashing, func(m *registryServiceMocks, processed *int) {
			m.attesterSlashing.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(decodeNew[cltypes.AttesterSlashing]).AnyTimes()
			m.attesterSlashing.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(ignoreUntilReal[cltypes.AttesterSlashing](processed)).AnyTimes()
		}},
		{clgossip.TopicNameProposerSlashing, func(m *registryServiceMocks, processed *int) {
			m.proposerSlashing.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(decodeNew[cltypes.ProposerSlashing]).AnyTimes()
			m.proposerSlashing.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(ignoreUntilReal[cltypes.ProposerSlashing](processed)).AnyTimes()
		}},
		{clgossip.TopicNameVoluntaryExit, func(m *registryServiceMocks, processed *int) {
			m.voluntaryExit.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(decodeNew[services.SignedVoluntaryExitForGossip]).AnyTimes()
			m.voluntaryExit.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(ignoreUntilReal[services.SignedVoluntaryExitForGossip](processed)).AnyTimes()
		}},
		{clgossip.TopicNameBlsToExecutionChange, func(m *registryServiceMocks, processed *int) {
			m.blsToExecutionChange.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(decodeNew[services.SignedBLSToExecutionChangeForGossip]).AnyTimes()
			m.blsToExecutionChange.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(ignoreUntilReal[services.SignedBLSToExecutionChangeForGossip](processed)).AnyTimes()
		}},
		{clgossip.TopicNameDataColumnSidecar(0), func(m *registryServiceMocks, processed *int) {
			m.dataColumnSidecar.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(decodeNew[cltypes.DataColumnSidecar]).AnyTimes()
			m.dataColumnSidecar.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(ignoreUntilReal[cltypes.DataColumnSidecar](processed)).AnyTimes()
		}},
		{clgossip.TopicNameExecutionPayloadBid, func(m *registryServiceMocks, processed *int) {
			m.executionPayloadBid.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(decodeNew[cltypes.SignedExecutionPayloadBid]).AnyTimes()
			m.executionPayloadBid.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(ignoreUntilReal[cltypes.SignedExecutionPayloadBid](processed)).AnyTimes()
		}},
	} {
		t.Run(tc.topic, func(t *testing.T) {
			gm, m := newGossipManagerWithOneService(t, tc.topic)
			processed := 0
			tc.expect(m, &processed)
			registerMockServices(t, gm, m)

			for i := range ignoredBeforeRealMessage {
				require.EqualError(t, gm.Publish(t.Context(), tc.topic, fmt.Appendf(nil, "ignored-%d", i)), pubsub.RejectValidationIgnored)
			}
			require.NoError(t, gm.Publish(t.Context(), tc.topic, []byte("real")))
			require.Equal(t, 1, processed)
		})
	}
}

// newGossipManagerWithOneService returns a gossip manager whose local publishes run the validator, on a config with
// every fork at epoch 0, and service mocks of which only the one for topic serves a topic.
func newGossipManagerWithOneService(t *testing.T, topic string) (*gossip.GossipManager, *registryServiceMocks) {
	t.Helper()
	ctrl := gomock.NewController(t)
	digest := common.Bytes4{0x11, 0x22, 0x33, 0x44}
	beaconConfig := clparams.BeaconConfigs[chainspec.MainnetChainID]
	beaconConfig.AltairForkEpoch, beaconConfig.BellatrixForkEpoch, beaconConfig.CapellaForkEpoch = 0, 0, 0
	beaconConfig.DenebForkEpoch, beaconConfig.ElectraForkEpoch, beaconConfig.FuluForkEpoch, beaconConfig.GloasForkEpoch = 0, 0, 0, 0
	beaconConfig.InitializeForkSchedule()
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]

	h, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	// Some topics have score parameters, so the router needs peer scoring.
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
	clock.EXPECT().StateVersionByForkDigest(digest).Return(clparams.GloasVersion, nil).AnyTimes()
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

	m := newRegistryServiceMocks(ctrl)
	names := func(served string) []string {
		if served == topic {
			return []string{topic}
		}
		return nil
	}
	m.block.EXPECT().Names().Return(names(clgossip.TopicNameBeaconBlock))
	m.syncContribution.EXPECT().Names().Return(names(clgossip.TopicNameSyncCommitteeContributionAndProof))
	m.aggregateAndProof.EXPECT().Names().Return(nil)
	m.syncCommitteeMessage.EXPECT().Names().Return(nil)
	m.attesterSlashing.EXPECT().Names().Return(names(clgossip.TopicNameAttesterSlashing))
	m.voluntaryExit.EXPECT().Names().Return(names(clgossip.TopicNameVoluntaryExit))
	m.blsToExecutionChange.EXPECT().Names().Return(names(clgossip.TopicNameBlsToExecutionChange))
	m.proposerSlashing.EXPECT().Names().Return(names(clgossip.TopicNameProposerSlashing))
	m.attestation.EXPECT().Names().Return(nil)
	m.blob.EXPECT().Names().Return(nil)
	m.dataColumnSidecar.EXPECT().Names().Return(names(clgossip.TopicNameDataColumnSidecar(0)))
	m.executionPayload.EXPECT().Names().Return(nil)
	m.payloadAttestation.EXPECT().Names().Return(nil)
	m.proposerPreferences.EXPECT().Names().Return(nil)
	m.executionPayloadBid.EXPECT().Names().Return(names(clgossip.TopicNameExecutionPayloadBid))
	return gm, m
}

func registerMockServices(t *testing.T, gm *gossip.GossipManager, m *registryServiceMocks) {
	t.Helper()
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().Return(uint64(0)).AnyTimes()
	beaconConfig := clparams.BeaconConfigs[chainspec.MainnetChainID]
	RegisterGossipServices(
		gm, forkchoice_mock.NewForkChoiceStorageMock(t), clock, &beaconConfig, func() uint64 { return 0 }, m.block,
		m.attesterSlashing, m.blob, m.dataColumnSidecar, m.syncCommitteeMessage, m.syncContribution,
		m.aggregateAndProof, m.attestation, m.voluntaryExit, m.blsToExecutionChange, m.proposerSlashing,
		m.executionPayload, m.payloadAttestation, m.proposerPreferences, m.executionPayloadBid,
	)
}
