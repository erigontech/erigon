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
	"slices"
	"strings"
	"sync/atomic"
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
	clgossip "github.com/erigontech/erigon/cl/gossip"
	p2p_mock "github.com/erigontech/erigon/cl/p2p/mock_services"
	forkchoice_mock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/gossip"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

const (
	topicTestFuluEpoch  = uint64(10)
	topicTestGloasEpoch = uint64(20)
	topicTestSlots      = uint64(32)
	// lighthouseMaxSubscriptionsPerRPC is the number of subscriptions after which Lighthouse
	// drops the whole hello RPC of a new stream.
	lighthouseMaxSubscriptionsPerRPC = 420
)

var (
	topicTestElectraDigest = common.Bytes4{0x01, 0x01, 0x01, 0x01}
	topicTestFuluDigest    = common.Bytes4{0x02, 0x02, 0x02, 0x02}
	topicTestGloasDigest   = common.Bytes4{0x03, 0x03, 0x03, 0x03}
)

type forkTopicsHarness struct {
	ps       *pubsub.PubSub
	gm       *gossip.GossipManager
	slot     *atomic.Uint64
	services *registryServiceMocks
}

func topicTestDigestAt(epoch uint64) common.Bytes4 {
	switch {
	case epoch >= topicTestGloasEpoch:
		return topicTestGloasDigest
	case epoch >= topicTestFuluEpoch:
		return topicTestFuluDigest
	default:
		return topicTestElectraDigest
	}
}

// newForkTopicsHarness maps the digest before the Fulu epoch to firstVersion.
func newForkTopicsHarness(t *testing.T, firstVersion clparams.StateVersion, startSlot uint64, subscribeAll bool) *forkTopicsHarness {
	t.Helper()
	ctrl := gomock.NewController(t)
	cfg := clparams.MainnetBeaconConfig
	cfg.SecondsPerSlot = 1
	var slot atomic.Uint64
	slot.Store(startSlot)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().DoAndReturn(slot.Load).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().DoAndReturn(func() uint64 { return slot.Load() / topicTestSlots }).AnyTimes()
	clock.EXPECT().GetEpochAtSlot(gomock.Any()).DoAndReturn(func(s uint64) uint64 { return s / topicTestSlots }).AnyTimes()
	clock.EXPECT().ComputeForkDigest(gomock.Any()).DoAndReturn(func(epoch uint64) (common.Bytes4, error) {
		return topicTestDigestAt(epoch), nil
	}).AnyTimes()
	clock.EXPECT().CurrentForkDigest().DoAndReturn(func() (common.Bytes4, error) {
		return topicTestDigestAt(slot.Load() / topicTestSlots), nil
	}).AnyTimes()
	clock.EXPECT().StateVersionByForkDigest(topicTestElectraDigest).Return(firstVersion, nil).AnyTimes()
	clock.EXPECT().StateVersionByForkDigest(topicTestFuluDigest).Return(clparams.FuluVersion, nil).AnyTimes()
	clock.EXPECT().StateVersionByForkDigest(topicTestGloasDigest).Return(clparams.GloasVersion, nil).AnyTimes()
	h := startForkTopics(t, &cfg, clock, subscribeAll)
	h.slot = &slot
	return h
}

func startForkTopics(t *testing.T, cfg *clparams.BeaconChainConfig, clock eth_clock.EthereumClock, subscribeAll bool) *forkTopicsHarness {
	t.Helper()
	ctrl := gomock.NewController(t)
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]

	h, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	ps, err := pubsub.NewGossipSub(t.Context(), h, pubsub.WithPeerScore(
		&pubsub.PeerScoreParams{
			Topics:            make(map[string]*pubsub.TopicScoreParams),
			AppSpecificScore:  func(peer.ID) float64 { return 0 },
			AppSpecificWeight: 1,
			DecayInterval:     time.Second,
			DecayToZero:       0.01,
			RetainScore:       time.Minute,
		},
		&pubsub.PeerScoreThresholds{},
	))
	require.NoError(t, err)

	p2pManager := p2p_mock.NewMockP2PManager(ctrl)
	p2pManager.EXPECT().Pubsub().Return(ps).AnyTimes()
	p2pManager.EXPECT().Host().Return(nil).AnyTimes()
	p2pManager.EXPECT().MarkPeerUseful(gomock.Any()).AnyTimes()
	p2pManager.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()
	p2pManager.EXPECT().UpdateENRSyncNets(gomock.Any(), gomock.Any()).AnyTimes()
	gm := gossip.NewGossipManager(
		t.Context(), p2pManager, cfg, &networkConfig, clock, subscribeAll, 0,
		datasize.MB, datasize.MB, false,
	)
	t.Cleanup(func() { require.NoError(t, gm.Close()) })

	names := func(fn func(i uint64) string, n uint64) []string {
		out := make([]string, n)
		for i := range n {
			out[i] = fn(i)
		}
		return out
	}
	one := func(name string) []string { return []string{name} }
	m := newRegistryServiceMocks(ctrl)
	m.block.EXPECT().Names().Return(one(clgossip.TopicNameBeaconBlock))
	m.syncContribution.EXPECT().Names().Return(one(clgossip.TopicNameSyncCommitteeContributionAndProof))
	m.aggregateAndProof.EXPECT().Names().Return(one(clgossip.TopicNameBeaconAggregateAndProof))
	m.syncCommitteeMessage.EXPECT().Names().Return(names(func(i uint64) string { return clgossip.TopicNameSyncCommittee(int(i)) }, cfg.SyncCommitteeSubnetCount))
	m.attesterSlashing.EXPECT().Names().Return(one(clgossip.TopicNameAttesterSlashing))
	m.voluntaryExit.EXPECT().Names().Return(one(clgossip.TopicNameVoluntaryExit))
	m.blsToExecutionChange.EXPECT().Names().Return(one(clgossip.TopicNameBlsToExecutionChange))
	m.proposerSlashing.EXPECT().Names().Return(one(clgossip.TopicNameProposerSlashing))
	m.attestation.EXPECT().Names().Return(names(clgossip.TopicNameBeaconAttestation, networkConfig.AttestationSubnetCount))
	m.blob.EXPECT().Names().Return(names(clgossip.TopicNameBlobSidecar, cfg.BlobSidecarSubnetCountElectra))
	m.dataColumnSidecar.EXPECT().Names().Return(names(clgossip.TopicNameDataColumnSidecar, cfg.DataColumnSidecarSubnetCount))
	m.executionPayload.EXPECT().Names().Return(one(clgossip.TopicNameExecutionPayload))
	m.payloadAttestation.EXPECT().Names().Return(one(clgossip.TopicNamePayloadAttestation))
	m.proposerPreferences.EXPECT().Names().Return(one(clgossip.TopicNameProposerPreferences))
	m.executionPayloadBid.EXPECT().Names().Return(one(clgossip.TopicNameExecutionPayloadBid))
	forkChoice := forkchoice_mock.NewForkChoiceStorageMock(t)
	forkChoice.HighestSeenVal = clock.GetCurrentSlot()
	RegisterGossipServices(
		gm, forkChoice, anyPublishedHead, clock, cfg, func() uint64 { return 0 }, m.block,
		m.attesterSlashing, m.blob, m.dataColumnSidecar, m.syncCommitteeMessage, m.syncContribution,
		m.aggregateAndProof, m.attestation, m.voluntaryExit, m.blsToExecutionChange, m.proposerSlashing,
		m.executionPayload, m.payloadAttestation, m.proposerPreferences, m.executionPayloadBid,
	)
	return &forkTopicsHarness{ps: ps, gm: gm, services: m}
}

func (h *forkTopicsHarness) topicNames(digest common.Bytes4) []string {
	prefix := fmt.Sprintf("/eth2/%x/", digest)
	var names []string
	for _, topic := range h.ps.GetTopics() {
		if strings.HasPrefix(topic, prefix) {
			names = append(names, clgossip.ExtractTopicName(topic))
		}
	}
	return names
}

func countPrefix(names []string, prefix string) int {
	n := 0
	for _, name := range names {
		if strings.HasPrefix(name, prefix) {
			n++
		}
	}
	return n
}

// gloasTopicNames leaves out proposer_preferences, which is subscribed on every digest: peers publish the first Gloas
// epoch's preferences on the Fulu digest.
var gloasTopicNames = []string{
	clgossip.TopicNameExecutionPayload,
	clgossip.TopicNamePayloadAttestation,
	clgossip.TopicNameExecutionPayloadBid,
}

func requireNoGloasTopics(t *testing.T, names []string) {
	t.Helper()
	for _, gloasName := range gloasTopicNames {
		require.NotContains(t, names, gloasName)
	}
}

func requireAllGloasTopics(t *testing.T, names []string) {
	t.Helper()
	for _, gloasName := range gloasTopicNames {
		require.Contains(t, names, gloasName)
	}
	require.Contains(t, names, clgossip.TopicNameProposerPreferences)
}

func TestForkDigestsSubscribeOnlyTheirForkTopics(t *testing.T) {
	t.Run("Fulu to Gloas", func(t *testing.T) {
		h := newForkTopicsHarness(t, clparams.ElectraVersion, topicTestFuluEpoch*topicTestSlots, true)
		fulu := h.topicNames(topicTestFuluDigest)
		require.Zero(t, countPrefix(fulu, "blob_sidecar_"))
		requireNoGloasTopics(t, fulu)
		require.Contains(t, fulu, clgossip.TopicNameProposerPreferences)
		require.Len(t, fulu, 204)

		h.slot.Store(topicTestGloasEpoch*topicTestSlots - 8)
		require.Eventually(t, func() bool { return len(h.topicNames(topicTestGloasDigest)) == 207 }, 10*time.Second, 50*time.Millisecond)
		gloas := h.topicNames(topicTestGloasDigest)
		require.Zero(t, countPrefix(gloas, "blob_sidecar_"))
		requireAllGloasTopics(t, gloas)
		require.Equal(t, 128, countPrefix(gloas, "data_column_sidecar_"))
		require.Len(t, gloas, 207)
		fulu = h.topicNames(topicTestFuluDigest)
		requireNoGloasTopics(t, fulu)
		require.Zero(t, countPrefix(fulu, "blob_sidecar_"))

		require.Len(t, h.ps.GetTopics(), 204+207)
		require.LessOrEqual(t, len(h.ps.GetTopics()), lighthouseMaxSubscriptionsPerRPC)
	})

	t.Run("Electra to Fulu", func(t *testing.T) {
		h := newForkTopicsHarness(t, clparams.ElectraVersion, (topicTestFuluEpoch-5)*topicTestSlots, true)
		electra := h.topicNames(topicTestElectraDigest)
		require.Equal(t, 9, countPrefix(electra, "blob_sidecar_"))
		require.Zero(t, countPrefix(electra, "data_column_sidecar_"))
		requireNoGloasTopics(t, electra)

		h.slot.Store(topicTestFuluEpoch*topicTestSlots - 8)
		require.Eventually(t, func() bool { return len(h.topicNames(topicTestFuluDigest)) == 204 }, 10*time.Second, 50*time.Millisecond)
		fulu := h.topicNames(topicTestFuluDigest)
		require.Equal(t, 128, countPrefix(fulu, "data_column_sidecar_"))
		require.Zero(t, countPrefix(fulu, "blob_sidecar_"))
		requireNoGloasTopics(t, fulu)
		electra = h.topicNames(topicTestElectraDigest)
		require.Equal(t, 9, countPrefix(electra, "blob_sidecar_"))
		require.Zero(t, countPrefix(electra, "data_column_sidecar_"))
	})
}

func TestPreDenebDigestsSubscribeOnlyTheirForkTopics(t *testing.T) {
	for _, tc := range []struct {
		version                  clparams.StateVersion
		syncCommittee, blsChange bool
		blobSubnets              int
	}{
		{clparams.Phase0Version, false, false, 0},
		{clparams.AltairVersion, true, false, 0},
		{clparams.BellatrixVersion, true, false, 0},
		{clparams.CapellaVersion, true, true, 0},
		{clparams.DenebVersion, true, true, 6},
		{clparams.ElectraVersion, true, true, 9},
	} {
		t.Run(tc.version.String(), func(t *testing.T) {
			h := newForkTopicsHarness(t, tc.version, (topicTestFuluEpoch-5)*topicTestSlots, true)
			names := h.topicNames(topicTestElectraDigest)
			require.Equal(t, tc.syncCommittee, slices.Contains(names, clgossip.TopicNameSyncCommitteeContributionAndProof))
			require.Equal(t, tc.syncCommittee, slices.Contains(names, clgossip.TopicNameSyncCommittee(0)))
			require.Equal(t, tc.blsChange, slices.Contains(names, clgossip.TopicNameBlsToExecutionChange))
			require.Equal(t, tc.blobSubnets, countPrefix(names, "blob_sidecar_"))
			require.Contains(t, names, clgossip.TopicNameBeaconBlock)
		})
	}
}

func TestIzarDigestSubscribesOnlyIzarTopics(t *testing.T) {
	h := newForkTopicsHarness(t, clparams.IzarVersion, (topicTestFuluEpoch-5)*topicTestSlots, true)
	names := h.topicNames(topicTestElectraDigest)
	for _, removed := range []string{
		clgossip.TopicNameVoluntaryExit,
		clgossip.TopicNameBlsToExecutionChange,
		clgossip.TopicNameSyncCommitteeContributionAndProof,
		clgossip.TopicNameSyncCommittee(0),
		clgossip.TopicNameBeaconAggregateAndProof,
	} {
		require.NotContains(t, names, removed)
	}
	require.Equal(t, 1, countPrefix(names, "beacon_attestation_"))
	require.Contains(t, names, clgossip.TopicNameBeaconAttestation(0))
	require.NotContains(t, names, clgossip.TopicNameBeaconAttestation(1))
	require.Contains(t, names, clgossip.TopicNameBeaconBlock)
}

func TestIzarDigestKeepsAggregatesOnHezeDigest(t *testing.T) {
	for _, preset := range []string{"mainnet", "minimal"} {
		t.Run(preset, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			if preset == "minimal" {
				clparams.ApplyMinimalPreset(&cfg)
			}
			cfg.SecondsPerSlot = 1
			cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
			cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0
			cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = 0, 1, 5
			cfg.BlobSchedule, cfg.GasLimitSchedule = nil, nil
			cfg.InitializeForkSchedule()

			var slot atomic.Uint64
			clock := eth_clock.NewEthereumClockWithNow(0, common.Hash{}, &cfg, func() time.Time {
				return time.Unix(int64(slot.Load()), 0)
			})
			heze, err := clock.ComputeForkDigest(cfg.HezeForkEpoch)
			require.NoError(t, err)
			izar, err := clock.ComputeForkDigest(cfg.IzarForkEpoch)
			require.NoError(t, err)
			forkSlot := cfg.IzarForkEpoch * cfg.SlotsPerEpoch
			const aggregate = clgossip.TopicNameBeaconAggregateAndProof

			t.Run("startup", func(t *testing.T) {
				slot.Store(forkSlot)
				h := startForkTopics(t, &cfg, clock, true)
				requireIzarTopics(t, h, izar)
			})

			t.Run("transition", func(t *testing.T) {
				slot.Store(forkSlot - 8)
				h := startForkTopics(t, &cfg, clock, true)
				before := h.topicNames(heze)
				require.Contains(t, before, aggregate)
				require.Equal(t, 64, countPrefix(before, "beacon_attestation_"))
				publishHeze := func(data string) {
					t.Helper()
					msg := new(services.SignedAggregateAndProofForGossip)
					h.services.aggregateAndProof.EXPECT().DecodeGossipMessage(gomock.Any(), []byte(data), clparams.HezeVersion).Return(msg, nil)
					h.services.aggregateAndProof.EXPECT().ProcessMessage(gomock.Any(), gomock.Nil(), msg).Return(nil)
					require.NoError(t, h.gm.PublishToForkDigest(t.Context(), heze, aggregate, []byte(data)))
					require.Equal(t, &heze, msg.TopicForkDigest)
				}
				publishHeze("before")
				require.Eventually(t, func() bool {
					return slices.Contains(h.topicNames(izar), clgossip.TopicNameExecutionPayloadBid)
				}, 10*time.Second, 50*time.Millisecond)
				requireIzarTopics(t, h, izar)

				slot.Store(forkSlot)
				require.ErrorContains(t, h.gm.Publish(t.Context(), aggregate, []byte("current")), "topic not found")
				require.ElementsMatch(t, before, h.topicNames(heze))
				// From the fork on, the head state can hold Izar keys, so a Heze aggregate is ignored, not rejected.
				require.Error(t, h.gm.PublishToForkDigest(t.Context(), heze, aggregate, []byte("overlap")))
				requireIzarTopics(t, h, izar)
			})
		})
	}
}

func requireIzarTopics(t *testing.T, h *forkTopicsHarness, digest common.Bytes4) {
	t.Helper()
	want := []string{
		clgossip.TopicNameBeaconBlock,
		clgossip.TopicNameAttesterSlashing,
		clgossip.TopicNameProposerSlashing,
		clgossip.TopicNameProposerPreferences,
	}
	want = append(want, gloasTopicNames...)
	want = append(want, clgossip.TopicNameBeaconAttestation(0))
	for i := range uint64(128) {
		want = append(want, clgossip.TopicNameDataColumnSidecar(i))
	}
	require.ElementsMatch(t, want, h.topicNames(digest))
	const aggregate = clgossip.TopicNameBeaconAggregateAndProof
	err := h.gm.PublishToForkDigest(t.Context(), digest, aggregate, []byte("aggregate"))
	require.EqualError(t, err, "topic not found: "+clgossip.Topic(digest, aggregate))
}

func TestNewForkTopicsKeepRequestedExpiry(t *testing.T) {
	farExpiry := func() time.Time { return time.Now().Add(time.Hour) }
	column := clgossip.TopicNameDataColumnSidecar

	t.Run("requested before the window", func(t *testing.T) {
		h := newForkTopicsHarness(t, clparams.ElectraVersion, (topicTestFuluEpoch-5)*topicTestSlots, false)
		require.NoError(t, h.gm.SubscribeWithExpiry(column(5), farExpiry()))
		require.NotContains(t, h.topicNames(topicTestElectraDigest), column(5))

		h.slot.Store(topicTestFuluEpoch*topicTestSlots - 8)
		require.Eventually(t, func() bool {
			return slices.Contains(h.topicNames(topicTestFuluDigest), column(5))
		}, 10*time.Second, 50*time.Millisecond)
		require.NotContains(t, h.topicNames(topicTestFuluDigest), column(6))
	})

	t.Run("requested inside the window", func(t *testing.T) {
		h := newForkTopicsHarness(t, clparams.ElectraVersion, (topicTestFuluEpoch-5)*topicTestSlots, false)
		h.slot.Store(topicTestFuluEpoch*topicTestSlots - 8)
		require.Eventually(t, func() bool {
			return slices.Contains(h.topicNames(topicTestFuluDigest), clgossip.TopicNameBeaconBlock)
		}, 10*time.Second, 50*time.Millisecond)

		require.NoError(t, h.gm.SubscribeWithExpiry(column(7), farExpiry()))
		require.Eventually(t, func() bool {
			return slices.Contains(h.topicNames(topicTestFuluDigest), column(7))
		}, 10*time.Second, 50*time.Millisecond)
	})
}
