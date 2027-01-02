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
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	forkchoice_mock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

func anyPublishedHead() bool { return true }

func TestStallGateUsesPublishedSelectionWhenHeadIsBehind(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	anchor := state.New(cfg)
	require.NoError(t, anchor.SetSlot(48))
	manager := synced_data.NewSyncedDataManager(cfg, true)
	store, err := forkchoice.NewForkChoiceStore(nil, anchor, nil, pool.NewOperationsPool(cfg), nil, nil, manager, nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	currentSlot := uint64(56)
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().DoAndReturn(func() uint64 { return currentSlot }).AnyTimes()
	ready := withHeadSlotReadyOrStall(store, clock, manager.SelectedHeadMatchesPublished)
	require.True(t, ready("", nil, clparams.Phase0Version))

	currentSlot++
	require.False(t, ready("", nil, clparams.Phase0Version))
	store.MarkStallObserved(currentSlot, store.HighestSeen())
	manager.OnSelectedHead(common.Hash{}, anchor.Slot())
	require.False(t, ready("", nil, clparams.Phase0Version))
	require.NoError(t, manager.OnHeadState(anchor))
	require.False(t, ready("", nil, clparams.Phase0Version))
	manager.OnSelectedHead(manager.HeadRoot(), anchor.Slot())
	require.True(t, ready("", nil, clparams.Phase0Version))
	currentSlot += cfg.SlotsPerEpoch
	require.False(t, ready("", nil, clparams.Phase0Version))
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
			require.True(t, condition("other-peer", nil, clparams.GloasVersion))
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
			freezePeerLimiterClock(t)
			condition := withSyncCommitteeMessageRateLimiter(&test.cfg)
			pid := peer.ID("sync-committee-peer")
			for subnet := range test.cfg.SyncCommitteeSubnetCount {
				for i := range test.perSubnet {
					require.True(t, condition(pid, syncCommitteeGossipMessage(subnet), clparams.FuluVersion), "subnet %d message %d", subnet, i)
				}
			}
			require.False(t, condition(pid, syncCommitteeGossipMessage(0), clparams.FuluVersion), "a subnet's next message in the same slot")
			require.True(t, condition("other-peer", syncCommitteeGossipMessage(0), clparams.FuluVersion))
		})
	}
}

// A subnet's bucket refills one message per (slot / messages per subnet slot): its next message is rejected until then
// and admitted after.
func TestSyncCommitteeMessageRateLimiterRefillsOneMessageAtATime(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	perSubnet := cfg.SyncCommitteeSize / cfg.SyncCommitteeSubnetCount
	refill := time.Duration(cfg.SecondsPerSlot) * time.Second / time.Duration(perSubnet)
	now := time.Unix(1_700_000_000, 0)
	peerLimiterNow = func() time.Time { return now }
	t.Cleanup(func() { peerLimiterNow = time.Now })
	condition := withSyncCommitteeMessageRateLimiter(&cfg)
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
			forkChoice := forkchoice_mock.NewForkChoiceStorageMock(t)
			forkChoice.StallObservedVal = true
			matches := true
			gm, m := newGossipManagerWithOneService(t, topic, forkChoice, func() bool {
				return matches
			}, 83)
			m.attestation.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(new(services.AttestationForGossip), nil).AnyTimes()
			m.attestation.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			m.aggregateAndProof.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(new(services.SignedAggregateAndProofForGossip), nil).AnyTimes()
			m.aggregateAndProof.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			require.NoError(t, gm.SubscribeWithExpiry(topic, time.Now().Add(time.Minute)))
			t.Run("matches=true/initial", func(t *testing.T) {
				require.NoError(t, gm.Publish(t.Context(), topic, []byte("stalled")))
			})
			t.Run("matches=false/unpublished_sibling", func(t *testing.T) {
				matches = false
				require.EqualError(t, gm.Publish(t.Context(), topic, []byte("unpublished sibling")), pubsub.RejectValidationIgnored)
			})
			t.Run("matches=true/published_sibling", func(t *testing.T) {
				matches = true
				require.NoError(t, gm.Publish(t.Context(), topic, []byte("published sibling")))
			})
			t.Run("matches=true/not_stalled", func(t *testing.T) {
				forkChoice.StallObservedVal = false
				require.EqualError(t, gm.Publish(t.Context(), topic, []byte("not stalled")), pubsub.RejectValidationIgnored)
			})
		})
	}
}

func TestStallReadinessKeepsOtherHeadGatedTopicsClosed(t *testing.T) {
	forkChoice := forkchoice_mock.NewForkChoiceStorageMock(t)
	forkChoice.StallObservedVal = true
	topic := clgossip.TopicNameVoluntaryExit
	gm, _ := newGossipManagerWithOneService(t, topic, forkChoice, func() bool { return true }, 83)
	require.NoError(t, gm.SubscribeWithExpiry(topic, time.Now().Add(time.Minute)))
	require.EqualError(t, gm.Publish(t.Context(), topic, []byte("stalled")), pubsub.RejectValidationIgnored)
}
