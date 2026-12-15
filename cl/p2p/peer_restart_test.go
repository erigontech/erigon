package p2p

import (
	"context"
	"crypto/rand"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-msgio"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

func newTCPHost(t *testing.T, key crypto.PrivKey) host.Host {
	h, err := libp2p.New(libp2p.Identity(key), libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = h.Close() })
	return h
}

// A peer that restarts with the same identity reconnects before Caplin has noticed that the old connection is dead.
// When the old connection then closes, Caplin must still know the topics the restarted peer subscribed to on the new
// connection, because the peer does not announce them again.
func TestPubsubKeepsSubscriptionsOfPeerThatReconnectsBeforeOldConnectionCloses(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	manager := &p2pManager{cfg: &P2PConfig{NetworkConfig: networkConfig, BeaconConfig: beaconConfig}, ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)}
	digests, err := manager.scheduledForkDigests(beaconConfig)
	require.NoError(t, err)
	topic := "/eth2/" + digests[0] + "/" + gossip.TopicNameBeaconBlock + "/" + gossip.SSZSnappyCodec

	caplinKey, _, err := crypto.GenerateSecp256k1Key(rand.Reader)
	require.NoError(t, err)
	caplin := newTCPHost(t, caplinKey)
	psOpts, err := manager.pubsubOptions(beaconConfig)
	require.NoError(t, err)
	caplinPS, err := pubsub.NewGossipSub(ctx, caplin, psOpts...)
	require.NoError(t, err)
	caplinTopic, err := caplinPS.Join(topic)
	require.NoError(t, err)
	_, err = caplinTopic.Subscribe()
	require.NoError(t, err)

	// The remote before its restart: it subscribed to the topic, then its process stopped answering while its
	// connection stays open on Caplin's side.
	remoteKey, _, err := crypto.GenerateSecp256k1Key(rand.Reader)
	require.NoError(t, err)
	remoteID, err := peer.IDFromPrivateKey(remoteKey)
	require.NoError(t, err)
	oldRemote := newTCPHost(t, remoteKey)
	oldRemote.SetStreamHandler(pubsub.GossipSubID_v12, func(s network.Stream) { _, _ = io.Copy(io.Discard, s) })
	require.NoError(t, oldRemote.Connect(ctx, peer.AddrInfo{ID: caplin.ID(), Addrs: caplin.Addrs()}))
	s, err := oldRemote.NewStream(ctx, caplin.ID(), pubsub.GossipSubID_v12)
	require.NoError(t, err)
	subscribe := true
	hello, err := proto.Marshal(&pb.RPC{Subscriptions: []*pb.RPC_SubOpts{{Subscribe: &subscribe, Topicid: &topic}}})
	require.NoError(t, err)
	require.NoError(t, msgio.NewVarintWriter(s).WriteMsg(hello))
	require.Eventually(t, func() bool { return slices.Contains(caplinTopic.ListPeers(), remoteID) }, 5*time.Second, 10*time.Millisecond)

	// The restarted remote: same identity, a new connection, and it announces its subscription once.
	newRemote := newTCPHost(t, remoteKey)
	newRemotePS, err := pubsub.NewGossipSub(ctx, newRemote, pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign),
		pubsub.WithNoAuthor(), pubsub.WithMessageIdFn(manager.msgId))
	require.NoError(t, err)
	newRemoteTopic, err := newRemotePS.Join(topic)
	require.NoError(t, err)
	sub, err := newRemoteTopic.Subscribe()
	require.NoError(t, err)
	require.NoError(t, newRemote.Connect(ctx, peer.AddrInfo{ID: caplin.ID(), Addrs: caplin.Addrs()}))
	require.Eventually(t, func() bool { return len(caplin.Network().ConnsToPeer(remoteID)) == 2 }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(time.Second) // the new remote's hello is processed by Caplin

	// Caplin notices that the old connection is dead.
	require.NoError(t, oldRemote.Close())
	require.Eventually(t, func() bool { return len(caplin.Network().ConnsToPeer(remoteID)) == 1 }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(3 * time.Second) // a few heartbeats

	require.Contains(t, caplinTopic.ListPeers(), remoteID, "Caplin forgot the subscription the restarted peer sent on its new connection")
	require.NoError(t, caplinTopic.Publish(ctx, []byte("block")))
	recvCtx, recvCancel := context.WithTimeout(ctx, 5*time.Second)
	defer recvCancel()
	msg, err := sub.Next(recvCtx)
	require.NoError(t, err, "the restarted peer received nothing that Caplin published")
	require.Equal(t, []byte("block"), msg.Data)
}

// A peer that leaves its topics on shutdown sends PRUNE with a backoff. If it restarts with the same identity before
// that backoff ends, it has forgotten it and GRAFTs again on every topic. Caplin must still send it gossip.
func TestPubsubGossipsToPeerThatRestartsWithinItsPruneBackoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	manager := &p2pManager{cfg: &P2PConfig{NetworkConfig: networkConfig, BeaconConfig: beaconConfig}, ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)}
	digests, err := manager.scheduledForkDigests(beaconConfig)
	require.NoError(t, err)
	topics := make([]string, networkConfig.AttestationSubnetCount)
	for i := range topics {
		topics[i] = "/eth2/" + digests[0] + "/" + gossip.TopicNameBeaconAttestation(uint64(i)) + "/" + gossip.SSZSnappyCodec
	}

	caplinKey, _, err := crypto.GenerateSecp256k1Key(rand.Reader)
	require.NoError(t, err)
	caplin := newTCPHost(t, caplinKey)
	psOpts, err := manager.pubsubOptions(beaconConfig)
	require.NoError(t, err)
	var scoreMu sync.Mutex
	var remoteScore *pubsub.PeerScoreSnapshot
	psOpts = append(psOpts, pubsub.WithPeerScoreInspect(pubsub.ExtendedPeerScoreInspectFn(func(scores map[peer.ID]*pubsub.PeerScoreSnapshot) {
		scoreMu.Lock()
		defer scoreMu.Unlock()
		for id, score := range scores {
			if id != caplin.ID() {
				remoteScore = score
			}
		}
	}), 100*time.Millisecond))
	caplinPS, err := pubsub.NewGossipSub(ctx, caplin, psOpts...)
	require.NoError(t, err)
	caplinTopics := make([]*pubsub.Topic, len(topics))
	for i, topic := range topics {
		caplinTopics[i], err = caplinPS.Join(topic)
		require.NoError(t, err)
		_, err = caplinTopics[i].Subscribe()
		require.NoError(t, err)
	}

	remoteKey, _, err := crypto.GenerateSecp256k1Key(rand.Reader)
	require.NoError(t, err)
	remoteID, err := peer.IDFromPrivateKey(remoteKey)
	require.NoError(t, err)
	startRemote := func() (host.Host, []*pubsub.Topic, []*pubsub.Subscription) {
		h := newTCPHost(t, remoteKey)
		ps, err := pubsub.NewGossipSub(ctx, h, pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign),
			pubsub.WithNoAuthor(), pubsub.WithMessageIdFn(manager.msgId))
		require.NoError(t, err)
		joined := make([]*pubsub.Topic, len(topics))
		subs := make([]*pubsub.Subscription, len(topics))
		for i, topic := range topics {
			joined[i], err = ps.Join(topic)
			require.NoError(t, err)
			subs[i], err = joined[i].Subscribe()
			require.NoError(t, err)
		}
		require.NoError(t, h.Connect(ctx, peer.AddrInfo{ID: caplin.ID(), Addrs: caplin.Addrs()}))
		return h, joined, subs
	}

	oldRemote, _, oldSubs := startRemote()
	require.Eventually(t, func() bool { return slices.Contains(caplinTopics[0].ListPeers(), remoteID) }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(3 * time.Second) // both sides GRAFT each other

	// Shutdown: leave every topic (PRUNE with a backoff), then close.
	for _, sub := range oldSubs {
		sub.Cancel()
	}
	time.Sleep(time.Second)
	require.NoError(t, oldRemote.Close())
	require.Eventually(t, func() bool { return len(caplin.Network().ConnsToPeer(remoteID)) == 0 }, 5*time.Second, 10*time.Millisecond)

	_, _, newSubs := startRemote()
	require.Eventually(t, func() bool { return slices.Contains(caplinTopics[0].ListPeers(), remoteID) }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(3 * time.Second) // the restarted remote GRAFTs Caplin on every topic

	require.NoError(t, caplinTopics[0].Publish(ctx, []byte("attestation")))
	recvCtx, recvCancel := context.WithTimeout(ctx, 5*time.Second)
	defer recvCancel()
	msg, err := newSubs[0].Next(recvCtx)
	scoreMu.Lock()
	defer scoreMu.Unlock()
	require.NoError(t, err, "the restarted peer received nothing that Caplin published; Caplin's score of it: %+v", remoteScore)
	require.Equal(t, []byte("attestation"), msg.Data)
}
