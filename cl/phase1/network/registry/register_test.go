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

	"github.com/erigontech/erigon/cl/clparams"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	forkchoice_mock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/gossip"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

type publishedGossipHead struct {
	root  common.Hash
	known bool
}

// matches mirrors the manager: the published state must carry the selected head's root, and both
// must be known.
func (h *publishedGossipHead) matches(selectedRoot common.Hash, selectedKnown bool) bool {
	return h.known && selectedKnown && h.root == selectedRoot
}

// anyPublishedHead stands in for a manager whose selected head is published.
func anyPublishedHead() bool { return true }

type stallGateFixture struct {
	*forkchoice_mock.ForkChoiceStorageMock
	published     publishedGossipHead
	currentSlot   uint64
	observedAt    uint64
	selectedKnown bool
	// headAvailable is what TryGetHeadNode reports: false while another goroutine holds the
	// fork-choice lock. The gate must not depend on it.
	headAvailable bool
	condition     gossip.ConditionFunc
}

func (f *stallGateFixture) StallObserved(slot uint64) bool {
	return slot == f.observedAt && f.ForkChoiceStorageMock.StallObserved(slot)
}

func (f *stallGateFixture) publishedHeadMatches() bool {
	return f.published.matches(f.HeadVal, f.selectedKnown)
}

func newStallGateFixture(t *testing.T, highest, headSlot uint64) *stallGateFixture {
	t.Helper()
	root := common.Hash{0: 0x5e, 15: byte(headSlot), 31: 0xa9}
	f := &stallGateFixture{
		ForkChoiceStorageMock: forkchoice_mock.NewForkChoiceStorageMock(t),
		published:             publishedGossipHead{root: root, known: true},
		currentSlot:           highest + 9,
		observedAt:            highest + 9,
		selectedKnown:         true,
		headAvailable:         true,
	}
	f.HighestSeenVal, f.HeadSlotVal, f.HeadVal = highest, headSlot, root
	f.StallObservedVal = true
	f.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
		return forkchoice.ForkChoiceNode{Root: f.HeadVal}, f.headAvailable
	}
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().DoAndReturn(func() uint64 { return f.currentSlot }).AnyTimes()
	f.condition = withHeadSlotReadyOrStall(f, clock, f.publishedHeadMatches)
	return f
}

func (f *stallGateFixture) requireReady(t *testing.T, want bool) {
	t.Helper()
	require.Equal(t, want, f.condition(peer.ID("stall-peer"), nil, clparams.Phase0Version))
}

func TestHeadSlotReadyOpensGateWithinEightSlots(t *testing.T) {
	for _, highest := range []uint64{0, 173} {
		t.Run(fmt.Sprint(highest), func(t *testing.T) {
			f := newStallGateFixture(t, highest, highest/2)
			f.StallObservedVal, f.published.known, f.headAvailable = false, false, false
			f.published.root[3] ^= 1
			for _, offset := range []uint64{0, 7, 8} {
				f.currentSlot = highest + offset
				f.requireReady(t, true)
			}
			f.currentSlot = highest + 9
			f.requireReady(t, false)
			f.StallObservedVal = true
			f.currentSlot = highest + 8
			f.observedAt = f.currentSlot
			f.requireReady(t, true)
		})
	}
}

func TestStallGateOpensForPublishedForkChoiceHeadBelowHighestSeen(t *testing.T) {
	for _, tc := range []struct{ head, highest uint64 }{{63, 64}, {257, 280}} {
		t.Run(fmt.Sprint(tc.highest), func(t *testing.T) {
			f := newStallGateFixture(t, tc.highest, tc.head)
			published := f.published
			f.published.root[31] ^= 1
			f.requireReady(t, false)
			f.published = published
			f.requireReady(t, true)
		})
	}
}

func TestStallGateWaitsForNewForkChoiceHeadToBePublished(t *testing.T) {
	for _, tc := range []struct {
		name                string
		head, next, highest uint64
		rootByte            int
	}{
		{"higher head with highest seen unchanged", 76, 79, 84, 31},
		{"sibling at the highest seen slot", 133, 133, 133, 15},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newStallGateFixture(t, tc.highest, tc.head)
			f.requireReady(t, true)
			f.HeadVal[tc.rootByte] ^= 1
			f.HeadSlotVal = tc.next
			f.requireReady(t, false)
			f.published.root = f.HeadVal
			f.requireReady(t, true)
		})
	}
}

func TestStallGateRequiresBothHeadsToBeKnown(t *testing.T) {
	t.Run("selected head unknown", func(t *testing.T) {
		f := newStallGateFixture(t, 32, 32)
		f.requireReady(t, true)
		f.selectedKnown = false
		f.requireReady(t, false)
		f.HeadVal = common.Hash{}
		f.selectedKnown = true
		f.requireReady(t, false)
		f.HeadVal = f.published.root
		f.requireReady(t, true)
	})
	t.Run("publication unknown", func(t *testing.T) {
		f := newStallGateFixture(t, 193, 193)
		published := f.published
		f.requireReady(t, true)
		f.published.known = false
		f.requireReady(t, false)
		f.published = publishedGossipHead{}
		f.requireReady(t, false)
		f.published = published
		f.requireReady(t, true)
	})
}

// Gossip admission runs on the message path, so it must not read the head under the fork-choice
// lock: a goroutine applying votes holds that lock, and the gate would drop every vote meanwhile.
func TestStallGateStaysOpenWhileTheForkChoiceLockIsHeld(t *testing.T) {
	f := newStallGateFixture(t, 64, 64)
	f.headAvailable = false
	for range 20_000 {
		f.requireReady(t, true)
	}
}

func TestStallGateRequiresAnObservationAtTheCurrentSlot(t *testing.T) {
	for _, highest := range []uint64{24, 209} {
		t.Run(fmt.Sprint(highest), func(t *testing.T) {
			f := newStallGateFixture(t, highest, highest)
			f.StallObservedVal = false
			f.requireReady(t, false)
			f.StallObservedVal = true
			f.requireReady(t, true)
			f.currentSlot++
			f.requireReady(t, false)
			f.observedAt = f.currentSlot
			f.requireReady(t, true)
		})
	}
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
			forkChoice := forkchoice_mock.NewForkChoiceStorageMock(t)
			forkChoice.HighestSeenVal, forkChoice.HeadSlotVal = 71, 68
			forkChoice.HeadVal = common.Hash{6: 0x51, 31: 0xce}
			forkChoice.StallObservedVal = true
			published := publishedGossipHead{root: forkChoice.HeadVal, known: true}
			gm, m := newGossipManagerWithOneService(t, topic, forkChoice, func() bool {
				return published.matches(forkChoice.HeadVal, true)
			}, 83)
			m.attestation.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(new(services.AttestationForGossip), nil).AnyTimes()
			m.attestation.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			m.aggregateAndProof.EXPECT().DecodeGossipMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(new(services.SignedAggregateAndProofForGossip), nil).AnyTimes()
			m.aggregateAndProof.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			require.NoError(t, gm.SubscribeWithExpiry(topic, time.Now().Add(time.Minute)))
			require.NoError(t, gm.Publish(t.Context(), topic, []byte("stalled")))
			forkChoice.HeadVal[31] ^= 1
			require.EqualError(t, gm.Publish(t.Context(), topic, []byte("unpublished sibling")), pubsub.RejectValidationIgnored)
			published.root = forkChoice.HeadVal
			require.NoError(t, gm.Publish(t.Context(), topic, []byte("published sibling")))
			forkChoice.StallObservedVal = false
			require.EqualError(t, gm.Publish(t.Context(), topic, []byte("not stalled")), pubsub.RejectValidationIgnored)
		})
	}
}

// The stage resolves and publishes in separate steps: a head that was selected
// when probed can be published after the selection has moved on, so the gate
// only opens when one publication generation stays published across the probe.
func TestStallGateRejectsHeadPublishedAfterTheProbe(t *testing.T) {
	const slot = 320
	rootA, rootB, rootC := common.Hash{0xa}, common.Hash{0xb}, common.Hash{0xc}
	f := newStallGateFixture(t, slot+1, slot)
	f.published.root = rootA
	f.HeadVal = rootB
	f.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
		f.HeadVal = rootC
		f.published.root = rootB
		return forkchoice.ForkChoiceNode{Root: rootB}, true
	}
	ready := f.condition("", nil, clparams.GloasVersion)
	require.Falsef(t, ready, "ready=%t for successive (published, selected) roots (A,B), (A,C), (B,C)", ready)
}

func TestStallGateRejectsHeadsThatNeverMatched(t *testing.T) {
	const slot = 150
	rootA, rootB, rootC := common.Hash{0xa}, common.Hash{0xb}, common.Hash{0xc}
	f := newStallGateFixture(t, slot+1, slot)
	f.published.root = rootA
	f.HeadVal = rootC
	f.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
		f.published.root = rootB
		f.HeadVal = rootA
		return forkchoice.ForkChoiceNode{Root: f.HeadVal}, true
	}
	ready := f.condition("", nil, clparams.GloasVersion)
	require.Falsef(t, ready, "ready=%t for successive (published, selected) roots (A,C), (B,C), (B,A)", ready)
}
