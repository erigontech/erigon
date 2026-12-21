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
	"errors"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	forkchoice_mock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/gossip"
	service_mock "github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func TestAttesterSlashingTopicIgnoresSubjectSlotBeforeDecoding(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 2
	subjectSlot := 2 * cfg.SlotsPerEpoch
	for _, tc := range []struct {
		name        string
		storeSlot   uint64
		enforce     bool
		undecodable bool
		ignored     bool
	}{
		{name: "subject slot, valid message", storeSlot: subjectSlot, enforce: true, ignored: true},
		{name: "subject slot, undecodable message", storeSlot: subjectSlot, enforce: true, undecodable: true, ignored: true},
		{name: "before Gloas, undecodable message", storeSlot: subjectSlot - 1, enforce: true, undecodable: true},
		{name: "before Gloas, valid message", storeSlot: subjectSlot - 1, enforce: true},
		{name: "enforcement off, valid message", storeSlot: subjectSlot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			forkChoice := forkchoice_mock.NewForkChoiceStorageMock(t)
			forkChoice.SlotVal = tc.storeSlot
			forkChoice.RejectsAttesterSlashingsFn = func(slot uint64) bool { return tc.enforce && cfg.AttesterSlashingsDisabled(slot) }
			gm, attesterSlashing := newGossipManagerWithAttesterSlashingService(t, forkChoice)
			if !tc.ignored {
				if tc.undecodable {
					attesterSlashing.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errors.New("bad ssz"))
				} else {
					attesterSlashing.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(new(cltypes.AttesterSlashing), nil)
					attesterSlashing.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
				}
			}

			err := gm.Publish(t.Context(), clgossip.TopicNameAttesterSlashing, []byte("slashing"))

			switch {
			case tc.ignored:
				require.EqualError(t, err, pubsub.RejectValidationIgnored)
			case tc.undecodable:
				require.EqualError(t, err, pubsub.RejectValidationFailed)
			default:
				require.NoError(t, err)
			}
		})
	}
}

// newGossipManagerWithAttesterSlashingService returns a gossip manager whose local publishes run the validator, with only
// the attester slashing topic registered.
func newGossipManagerWithAttesterSlashingService(t *testing.T, forkChoice *forkchoice_mock.ForkChoiceStorageMock) (*gossip.GossipManager, *service_mock.MockAttesterSlashingService) {
	t.Helper()
	ctrl := gomock.NewController(t)
	beaconConfig := clparams.BeaconConfigs[chainspec.MainnetChainID]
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
	gm, clock := newTestGossipManager(t, ctrl, ps, &beaconConfig, &networkConfig, common.Bytes4{0x11, 0x22, 0x33, 0x44})

	block := service_mock.NewMockBlockService(ctrl)
	attesterSlashing := service_mock.NewMockAttesterSlashingService(ctrl)
	blob := service_mock.NewMockBlobSidecarsService(ctrl)
	dataColumnSidecar := service_mock.NewMockDataColumnSidecarService(ctrl)
	syncCommitteeMessages := service_mock.NewMockSyncCommitteeMessagesService(ctrl)
	syncContribution := service_mock.NewMockSyncContributionService(ctrl)
	aggregateAndProof := service_mock.NewMockAggregateAndProofService(ctrl)
	attestation := service_mock.NewMockAttestationService(ctrl)
	voluntaryExit := service_mock.NewMockVoluntaryExitService(ctrl)
	blsToExecutionChange := service_mock.NewMockBLSToExecutionChangeService(ctrl)
	proposerSlashing := service_mock.NewMockProposerSlashingService(ctrl)
	executionPayload := service_mock.NewMockExecutionPayloadService(ctrl)
	payloadAttestation := service_mock.NewMockPayloadAttestationService(ctrl)
	proposerPreferences := service_mock.NewMockProposerPreferencesService(ctrl)
	executionPayloadBid := service_mock.NewMockExecutionPayloadBidService(ctrl)
	block.EXPECT().Names().Return(nil)
	attesterSlashing.EXPECT().Names().Return([]string{clgossip.TopicNameAttesterSlashing})
	blob.EXPECT().Names().Return(nil)
	dataColumnSidecar.EXPECT().Names().Return(nil)
	syncCommitteeMessages.EXPECT().Names().Return(nil)
	syncContribution.EXPECT().Names().Return(nil)
	aggregateAndProof.EXPECT().Names().Return(nil)
	attestation.EXPECT().Names().Return(nil)
	voluntaryExit.EXPECT().Names().Return(nil)
	blsToExecutionChange.EXPECT().Names().Return(nil)
	proposerSlashing.EXPECT().Names().Return(nil)
	executionPayload.EXPECT().Names().Return(nil)
	payloadAttestation.EXPECT().Names().Return(nil)
	proposerPreferences.EXPECT().Names().Return(nil)
	executionPayloadBid.EXPECT().Names().Return(nil)
	RegisterGossipServices(
		gm, forkChoice, clock, &beaconConfig, func() uint64 { return 0 }, block, attesterSlashing, blob, dataColumnSidecar,
		syncCommitteeMessages, syncContribution, aggregateAndProof, attestation, voluntaryExit, blsToExecutionChange,
		proposerSlashing, executionPayload, payloadAttestation, proposerPreferences, executionPayloadBid,
	)
	return gm, attesterSlashing
}
