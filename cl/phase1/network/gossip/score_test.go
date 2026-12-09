package gossip

import (
	"testing"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	gossipnames "github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
)

func TestTopicScoreParamsExactTopicMatching(t *testing.T) {
	g := &GossipManager{
		beaconConfig: &clparams.BeaconChainConfig{
			SlotsPerEpoch:  32,
			SecondsPerSlot: 12,
		},
	}

	require.Equal(t, executionPayloadWeight, g.topicScoreParams(gossipnames.TopicNameExecutionPayload).TopicWeight)
	require.Equal(t, executionPayloadBidWeight, g.topicScoreParams(gossipnames.TopicNameExecutionPayloadBid).TopicWeight)
	require.Nil(t, g.topicScoreParams(gossipnames.TopicNameExecutionPayload+"_extra"))
	require.Nil(t, g.topicScoreParams(gossipnames.TopicNameBeaconBlock+"_extra"))
}

func TestAttestationSubnetScoringWithFewValidatorsPerMeshPeer(t *testing.T) {
	networkConfig, beaconConfig := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	newManager := func(activeValidators uint64) *GossipManager {
		return &GossipManager{beaconConfig: beaconConfig, networkConfig: networkConfig, ethClock: newTestClock(beaconConfig), activeIndicies: activeValidators}
	}
	require.Nil(t, newManager(2047).defaultAggregateSubnetTopicParams())
	topic := newScoredTopicForTest(t)
	for _, tc := range []struct {
		activeValidators uint64
		rate             float64
	}{{2048, 0.25}, {4096, 0.5}, {6144, 0.75}, {8191, 0.75}, {8192, 1}} {
		requireAcceptedTopicScoreParams(t, topic, newManager(tc.activeValidators).defaultAggregateSubnetTopicParams(), tc.activeValidators, tc.rate)
	}
}

func TestAttestationSubnetScoringUsesPQSubnetCount(t *testing.T) {
	networkConfig, mainnet := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	cfg := *mainnet
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.PQForkEpoch = 0, 0, 0, 0
	g := &GossipManager{beaconConfig: &cfg, networkConfig: networkConfig, ethClock: newTestClock(&cfg), activeIndicies: 65536}
	params := g.defaultAggregateSubnetTopicParams()
	require.NotNil(t, params)
	require.Equal(t, float64(attestationTotalWeight)/16, params.TopicWeight)
}

func newTestClock(cfg *clparams.BeaconChainConfig) eth_clock.EthereumClock {
	return eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, cfg)
}

func TestSyncSubnetScoringWithFewValidatorsPerMeshPeer(t *testing.T) {
	networkConfig, beaconConfig := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	g := &GossipManager{beaconConfig: beaconConfig, networkConfig: networkConfig}
	require.Nil(t, g.defaultSyncSubnetTopicParams(3))
	topic := newScoredTopicForTest(t)
	for _, tc := range []struct {
		activeValidators uint64
		rate             float64
	}{{4, 0.25}, {8, 0.5}, {15, 0.75}, {16, 1}} {
		requireAcceptedTopicScoreParams(t, topic, g.defaultSyncSubnetTopicParams(tc.activeValidators), tc.activeValidators, tc.rate)
	}
}

func newScoredTopicForTest(t *testing.T) *pubsub.Topic {
	t.Helper()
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
	topic, err := ps.Join("topic")
	require.NoError(t, err)
	return topic
}

func requireAcceptedTopicScoreParams(t *testing.T, topic *pubsub.Topic, params *pubsub.TopicScoreParams, activeValidators uint64, rate float64) {
	t.Helper()
	require.NotNil(t, params, "active validators %d", activeValidators)
	require.NoError(t, topic.SetScoreParams(params), "active validators %d", activeValidators)
	require.InDelta(t, rate, params.FirstMessageDeliveriesCap*(1-params.FirstMessageDeliveriesDecay), 1e-9, "active validators %d", activeValidators)
}

// A topic without a per-peer limiter relies on the invalid-message penalty of gossipsub scoring, so each such topic
// needs score parameters with a negative invalid-message weight that pubsub accepts.
func TestTopicsWithoutAPeerLimiterPenalizeInvalidMessages(t *testing.T) {
	networkConfig, beaconConfig := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	g := &GossipManager{beaconConfig: beaconConfig, networkConfig: networkConfig}
	topic := newScoredTopicForTest(t)
	for _, name := range []string{
		gossipnames.TopicNameBeaconBlock,
		gossipnames.TopicNameSyncCommitteeContributionAndProof,
		gossipnames.TopicNameAttesterSlashing,
		gossipnames.TopicNameProposerSlashing,
		gossipnames.TopicNameVoluntaryExit,
		gossipnames.TopicNameBlsToExecutionChange,
		gossipnames.TopicNameDataColumnSidecar(0),
	} {
		params := g.topicScoreParams(name)
		require.NotNil(t, params, name)
		require.Positive(t, params.TopicWeight, name)
		require.Negative(t, params.InvalidMessageDeliveriesWeight, name)
		require.NoError(t, topic.SetScoreParams(params), name)
	}
}
