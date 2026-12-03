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
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	forkchoice_mock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func TestHeadSlotReadyOrStall(t *testing.T) {
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	var currentSlot atomic.Uint64
	currentSlot.Store(9)
	clock.EXPECT().GetCurrentSlot().DoAndReturn(currentSlot.Load).AnyTimes()

	forkChoice := forkchoice_mock.NewForkChoiceStorageMock(t)
	forkChoice.HighestSeenVal = 0
	forkChoice.StallObservedVal = true
	condition := withHeadSlotReadyOrStall(forkChoice, clock, func() uint64 { return 0 })

	require.True(t, condition(peer.ID("stall-peer"), nil, clparams.Phase0Version))
	forkChoice.StallObservedVal = false
	require.False(t, condition(peer.ID("stall-peer"), nil, clparams.Phase0Version))
	currentSlot.Store(8)
	require.True(t, condition(peer.ID("stall-peer"), nil, clparams.Phase0Version))

	currentSlot.Store(9)
	importing := withHeadSlotReadyOrStall(importDuringStallRead{forkChoice}, clock, func() uint64 { return 0 })
	require.False(t, importing(peer.ID("stall-peer"), nil, clparams.Phase0Version), "block imported past the published head")
}

type importDuringStallRead struct {
	*forkchoice_mock.ForkChoiceStorageMock
}

func (r importDuringStallRead) StallObserved(uint64) bool {
	r.HighestSeenVal++
	return true
}

// PTC votes are due at one point in the slot, so a single peer can forward the
// whole committee's votes in one burst.
func TestPayloadAttestationRateLimiterAdmitsFullCommitteeBurstFromOnePeer(t *testing.T) {
	condition := withPayloadAttestationRateLimiter()
	pid := peer.ID("ptc-peer")
	for i := range int(clparams.MaxPtcSize) {
		require.True(t, condition(pid, nil, clparams.GloasVersion), "vote %d", i)
	}
}

func TestProposerPreferencesRateLimiterAdmitsLookaheadWindowFromOnePeer(t *testing.T) {
	minimal := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&minimal)
	longLookahead := clparams.MainnetBeaconConfig
	longLookahead.MinSeedLookahead = 2
	for _, test := range []struct {
		name   string
		cfg    clparams.BeaconChainConfig
		window int
	}{
		{name: "mainnet", cfg: clparams.MainnetBeaconConfig, window: 64},
		{name: "minimal", cfg: minimal, window: 16},
		{name: "long lookahead", cfg: longLookahead, window: 96},
	} {
		t.Run(test.name, func(t *testing.T) {
			condition := withProposerPreferencesRateLimiter(&test.cfg)
			pid := peer.ID("relaying-peer")
			for i := range test.window {
				require.True(t, condition(pid, nil, clparams.GloasVersion), "preference %d", i)
			}
			require.False(t, condition(pid, nil, clparams.GloasVersion))
		})
	}
}

// Aggregates for a slot are published at one point in the slot, so a single peer can forward
// every committee's aggregators in one burst.
func TestAggregateAndProofRateLimiterAdmitsSlotBurstFromOnePeer(t *testing.T) {
	minimal := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&minimal)
	for _, test := range []struct {
		name  string
		cfg   clparams.BeaconChainConfig
		burst int
	}{
		{name: "mainnet", cfg: clparams.MainnetBeaconConfig, burst: 1024},
		{name: "minimal", cfg: minimal, burst: 64},
	} {
		t.Run(test.name, func(t *testing.T) {
			condition := withAggregateAndProofRateLimiter(&test.cfg)
			pid := peer.ID("aggregate-peer")
			for i := range test.burst {
				require.True(t, condition(pid, nil, clparams.FuluVersion), "aggregate %d", i)
			}
		})
	}
}

func syncCommitteeGossipMessage(subnet uint64) *pubsub.Message {
	topic := fmt.Sprintf("/eth2/00000000/sync_committee_%d/ssz_snappy", subnet)
	return &pubsub.Message{Message: &pb.Message{Topic: &topic}}
}

// A peer may relay every message of each subnet it serves in one burst, but no more than a subnet carries in a slot.
func TestSyncCommitteeMessageRateLimiterAdmitsEachSubnetsSlotFromOnePeer(t *testing.T) {
	minimal := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&minimal)
	for _, test := range []struct {
		name      string
		cfg       clparams.BeaconChainConfig
		perSubnet int
	}{
		{name: "mainnet", cfg: clparams.MainnetBeaconConfig, perSubnet: 128},
		{name: "minimal", cfg: minimal, perSubnet: 8},
	} {
		t.Run(test.name, func(t *testing.T) {
			limiter := newSyncCommitteeMessageRateLimiter(&test.cfg)
			now := time.Unix(1_700_000_000, 0)
			limiter.now = func() time.Time { return now }
			condition := syncCommitteeMessageCondition(limiter)
			pid := peer.ID("sync-committee-peer")
			for subnet := range test.cfg.SyncCommitteeSubnetCount {
				for i := range test.perSubnet {
					require.True(t, condition(pid, syncCommitteeGossipMessage(subnet), clparams.FuluVersion), "subnet %d message %d", subnet, i)
				}
			}
			require.False(t, condition(pid, syncCommitteeGossipMessage(0), clparams.FuluVersion), "a subnet's next message in the same slot")
		})
	}
}

// A subnet's bucket refills one message per (slot / messages per subnet slot): its next message is rejected until then
// and admitted after.
func TestSyncCommitteeMessageRateLimiterRefillsOneMessageAtATime(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	perSubnet := cfg.SyncCommitteeSize / cfg.SyncCommitteeSubnetCount
	refill := time.Duration(cfg.SecondsPerSlot) * time.Second / time.Duration(perSubnet)
	limiter := newSyncCommitteeMessageRateLimiter(&cfg)
	now := time.Unix(1_700_000_000, 0)
	limiter.now = func() time.Time { return now }
	condition := syncCommitteeMessageCondition(limiter)
	pid := peer.ID("sync-committee-peer")
	for range perSubnet {
		require.True(t, condition(pid, syncCommitteeGossipMessage(0), clparams.FuluVersion))
	}

	now = now.Add(refill - time.Millisecond)
	require.False(t, condition(pid, syncCommitteeGossipMessage(0), clparams.FuluVersion), "a message admitted before a token refilled")
	now = now.Add(time.Millisecond)
	require.True(t, condition(pid, syncCommitteeGossipMessage(0), clparams.FuluVersion), "a refilled token was not admitted")
	require.False(t, condition(pid, syncCommitteeGossipMessage(0), clparams.FuluVersion))
}

func TestStallReadinessOnAttestationAndAggregateTopics(t *testing.T) {
	for _, topic := range []string{clgossip.TopicNameBeaconAttestation(0), clgossip.TopicNameBeaconAggregateAndProof} {
		t.Run(topic, func(t *testing.T) {
			gm, m := newGossipManagerWithOneService(t, topic)
			m.attestation.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(new(services.AttestationForGossip), nil).AnyTimes()
			m.attestation.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			m.aggregateAndProof.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(new(services.SignedAggregateAndProofForGossip), nil).AnyTimes()
			m.aggregateAndProof.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentSlot().Return(uint64(9)).AnyTimes()
			forkChoice := forkchoice_mock.NewForkChoiceStorageMock(t)
			forkChoice.StallObservedVal = true
			beaconConfig := clparams.BeaconConfigs[chainspec.MainnetChainID]
			RegisterGossipServices(
				gm, forkChoice, func() uint64 { return 0 }, clock, &beaconConfig, func() uint64 { return 0 }, m.block,
				m.attesterSlashing, m.blob, m.dataColumnSidecar, m.syncCommitteeMessage, m.syncContribution,
				m.aggregateAndProof, m.attestation, m.voluntaryExit, m.blsToExecutionChange, m.proposerSlashing,
				m.executionPayload, m.payloadAttestation, m.proposerPreferences, m.executionPayloadBid,
			)
			require.NoError(t, gm.SubscribeWithExpiry(topic, time.Now().Add(time.Minute)))
			require.NoError(t, gm.Publish(t.Context(), topic, []byte("stalled")))
			forkChoice.StallObservedVal = false
			require.EqualError(t, gm.Publish(t.Context(), topic, []byte("not stalled")), pubsub.RejectValidationIgnored)
		})
	}
}
