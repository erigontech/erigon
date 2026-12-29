package p2p

import (
	"context"
	"crypto/rand"
	"encoding/hex"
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

	"github.com/erigontech/erigon/cl/gossip"
)

func newTCPHost(t *testing.T, key crypto.PrivKey) host.Host {
	h, err := libp2p.New(libp2p.Identity(key), libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = h.Close() })
	return h
}

type traceEvents struct {
	mu     sync.Mutex
	events []*pb.TraceEvent
}

func (e *traceEvents) Trace(evt *pb.TraceEvent) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = append(e.events, evt)
}

func (e *traceEvents) len() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.events)
}

func (e *traceEvents) count(from int, match func(*pb.TraceEvent) bool) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, evt := range e.events[from:] {
		if match(evt) {
			n++
		}
	}
	return n
}

func (e *traceEvents) first(match func(*pb.TraceEvent) bool) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.IndexFunc(e.events, match)
}

func (e *traceEvents) topics(from int, match func(*pb.TraceEvent) []string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	seen := map[string]struct{}{}
	for _, evt := range e.events[from:] {
		for _, topic := range match(evt) {
			seen[topic] = struct{}{}
		}
	}
	return len(seen)
}

func grafts(p peer.ID) func(*pb.TraceEvent) []string {
	return func(evt *pb.TraceEvent) []string {
		if evt.GetType() == pb.TraceEvent_GRAFT && peer.ID(evt.GetGraft().GetPeerID()) == p {
			return []string{evt.GetGraft().GetTopic()}
		}
		return nil
	}
}

func controlTopics[T interface{ GetTopic() string }](p peer.ID, get func(*pb.TraceEvent_ControlMeta) []T) func(*pb.TraceEvent) []string {
	return func(evt *pb.TraceEvent) []string {
		if evt.GetType() != pb.TraceEvent_RECV_RPC || peer.ID(evt.GetRecvRPC().GetReceivedFrom()) != p {
			return nil
		}
		var topics []string
		for _, c := range get(evt.GetRecvRPC().GetMeta().GetControl()) {
			topics = append(topics, c.GetTopic())
		}
		return topics
	}
}

func remoteOpts(manager *p2pManager) []pubsub.Option {
	return []pubsub.Option{pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign), pubsub.WithNoAuthor(), pubsub.WithMessageIdFn(manager.msgId)}
}

// A peer that restarts with the same identity reconnects before Caplin has noticed that the old connection is dead.
// When the old connection then closes, Caplin must still know the topics the restarted peer subscribed to on the new
// connection, because the peer does not announce them again.
func TestPubsubKeepsSubscriptionsOfPeerThatReconnectsBeforeOldConnectionCloses(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	manager := newTestManager(t, "mainnet")
	beaconConfig := manager.cfg.BeaconConfig
	digest, err := manager.ethClock.ComputeForkDigest(0)
	require.NoError(t, err)
	topic := "/eth2/" + hex.EncodeToString(digest[:]) + "/" + gossip.TopicNameBeaconBlock + "/" + gossip.SSZSnappyCodec

	caplinKey, _, err := crypto.GenerateSecp256k1Key(rand.Reader)
	require.NoError(t, err)
	caplin := newTCPHost(t, caplinKey)
	psOpts, err := manager.pubsubOptions(beaconConfig)
	require.NoError(t, err)
	events := &traceEvents{}
	caplinPS, err := pubsub.NewGossipSub(ctx, caplin, append(psOpts, pubsub.WithEventTracer(events))...)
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
	subscriptionRPCs := func() int {
		return events.count(0, func(evt *pb.TraceEvent) bool {
			return evt.GetType() == pb.TraceEvent_RECV_RPC && peer.ID(evt.GetRecvRPC().GetReceivedFrom()) == remoteID &&
				len(evt.GetRecvRPC().GetMeta().GetSubscription()) > 0
		})
	}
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

	outboundOpened := func(evt *pb.TraceEvent) bool {
		return evt.GetType() == pb.TraceEvent_ON_NEW_OUTBOUND_STREAM && peer.ID(evt.GetOnNewOutboundStream().GetPeerID()) == remoteID
	}
	require.Eventually(t, func() bool { return events.first(outboundOpened) >= 0 }, 5*time.Second, 10*time.Millisecond, "Caplin did not open its outbound stream to the old remote")

	// The restarted remote: same identity, a new connection, and it announces its subscription once.
	newRemote := newTCPHost(t, remoteKey)
	newRemotePS, err := pubsub.NewGossipSub(ctx, newRemote, remoteOpts(manager)...)
	require.NoError(t, err)
	newRemoteTopic, err := newRemotePS.Join(topic)
	require.NoError(t, err)
	sub, err := newRemoteTopic.Subscribe()
	require.NoError(t, err)
	require.NoError(t, newRemote.Connect(ctx, peer.AddrInfo{ID: caplin.ID(), Addrs: caplin.Addrs()}))
	require.Eventually(t, func() bool { return subscriptionRPCs() == 2 }, 5*time.Second, 10*time.Millisecond, "Caplin did not process the new remote's hello")

	// Caplin's outbound stream to the remote runs on the old connection, so it dies with it.
	require.NoError(t, oldRemote.Close())
	outboundClosed := func(evt *pb.TraceEvent) bool {
		return evt.GetType() == pb.TraceEvent_ON_CLOSED_OUTBOUND_STREAM && peer.ID(evt.GetOnClosedOutboundStream().GetPeerID()) == remoteID
	}
	require.Eventually(t, func() bool { return events.first(outboundClosed) >= 0 }, 5*time.Second, 10*time.Millisecond, "Caplin did not notice that its outbound stream died")

	require.Contains(t, caplinTopic.ListPeers(), remoteID, "Caplin forgot the subscription the restarted peer sent on its new connection")
	// Closing the outbound stream removed the peer from the mesh.
	require.Eventually(t, func() bool { return events.topics(events.first(outboundClosed), grafts(remoteID)) == 1 }, 5*time.Second, 10*time.Millisecond, "Caplin did not add the restarted peer to its mesh again")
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

	manager := newTestManager(t, "mainnet")
	networkConfig, beaconConfig := manager.cfg.NetworkConfig, manager.cfg.BeaconConfig
	digest, err := manager.ethClock.ComputeForkDigest(0)
	require.NoError(t, err)
	topics := make([]string, networkConfig.AttestationSubnetCount)
	for i := range topics {
		topics[i] = "/eth2/" + hex.EncodeToString(digest[:]) + "/" + gossip.TopicNameBeaconAttestation(uint64(i)) + "/" + gossip.SSZSnappyCodec
	}

	caplinKey, _, err := crypto.GenerateSecp256k1Key(rand.Reader)
	require.NoError(t, err)
	caplin := newTCPHost(t, caplinKey)
	psOpts, err := manager.pubsubOptions(beaconConfig)
	require.NoError(t, err)
	events := &traceEvents{}
	psOpts = append(psOpts, pubsub.WithEventTracer(events))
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
	startRemote := func() (host.Host, *traceEvents, []*pubsub.Subscription) {
		h := newTCPHost(t, remoteKey)
		remoteEvents := &traceEvents{}
		ps, err := pubsub.NewGossipSub(ctx, h, append(remoteOpts(manager), pubsub.WithEventTracer(remoteEvents),
			// Leaving every topic sends a burst of RPCs that overflows the default queue.
			pubsub.WithPeerOutboundQueueSize(4*len(topics)))...)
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
		return h, remoteEvents, subs
	}

	oldRemote, oldRemoteEvents, oldSubs := startRemote()
	require.Eventually(t, func() bool { return oldRemoteEvents.topics(0, grafts(caplin.ID())) == len(topics) }, 10*time.Second, 10*time.Millisecond, "the remote did not add Caplin to its mesh on every topic")

	// Shutdown: leave every topic (PRUNE with a backoff), then close.
	for _, sub := range oldSubs {
		sub.Cancel()
	}
	require.Eventually(t, func() bool {
		return events.topics(0, controlTopics(remoteID, (*pb.TraceEvent_ControlMeta).GetPrune)) == len(topics)
	}, 10*time.Second, 10*time.Millisecond, "Caplin did not receive the remote's PRUNE on every topic")
	require.NoError(t, oldRemote.Close())
	require.Eventually(t, func() bool { return len(caplin.Network().ConnsToPeer(remoteID)) == 0 }, 5*time.Second, 10*time.Millisecond)

	restart := events.len()
	_, _, newSubs := startRemote()
	require.Eventually(t, func() bool {
		return events.topics(restart, controlTopics(remoteID, (*pb.TraceEvent_ControlMeta).GetGraft)) == len(topics)
	}, 10*time.Second, 10*time.Millisecond, "the restarted remote did not GRAFT Caplin on every topic")

	require.NoError(t, caplinTopics[0].Publish(ctx, []byte("attestation")))
	recvCtx, recvCancel := context.WithTimeout(ctx, 5*time.Second)
	defer recvCancel()
	msg, err := newSubs[0].Next(recvCtx)
	require.NoError(t, err, "the restarted peer received nothing that Caplin published")
	require.Equal(t, []byte("attestation"), msg.Data)
}
