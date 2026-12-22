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

package p2p

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"math"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/p2p/net/mock"
	"github.com/libp2p/go-msgio"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/libp2p/go-libp2p/core/peer"
)

type rpcReceiveTracer struct {
	received chan struct{}
}

func (tracer *rpcReceiveTracer) Trace(event *pb.TraceEvent) {
	if event.GetType() == pb.TraceEvent_RECV_RPC {
		select {
		case tracer.received <- struct{}{}:
		default:
		}
	}
}

// sendRawRPC writes rpc to a Caplin gossipsub peer and reports whether the peer passed
// it to the pubsub event loop (true) or reset the stream (false).
func sendRawRPC(t *testing.T, rpc []byte) bool {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mn := mocknet.New()
	t.Cleanup(func() { require.NoError(t, mn.Close()) })
	target, err := mn.GenPeer()
	require.NoError(t, err)
	sender, err := mn.GenPeer()
	require.NoError(t, err)
	sender.SetStreamHandler(pubsub.GossipSubID_v11, func(s network.Stream) {
		defer s.Close()
		_, _ = io.Copy(io.Discard, s)
	})

	manager := newTestManager(t, "mainnet")
	beaconConfig := manager.cfg.BeaconConfig
	tracer := &rpcReceiveTracer{received: make(chan struct{}, 1)}
	opts, err := manager.pubsubOptions(beaconConfig)
	require.NoError(t, err)
	opts = append(opts, pubsub.WithEventTracer(tracer))
	_, err = pubsub.NewGossipSub(ctx, target, opts...)
	require.NoError(t, err)
	require.NoError(t, mn.LinkAll())
	require.NoError(t, mn.ConnectAllButSelf())

	s, err := sender.NewStream(ctx, target.ID(), pubsub.GossipSubID_v11)
	require.NoError(t, err)
	defer s.Close()
	if err := msgio.NewVarintWriter(s).WriteMsg(rpc); err != nil {
		require.ErrorIs(t, err, network.ErrReset)
		return false
	}
	reset := make(chan error, 1)
	go func() {
		_, err := s.Read(make([]byte, 1))
		reset <- err
	}()

	select {
	case err := <-reset:
		require.ErrorIs(t, err, network.ErrReset)
		return false
	case <-tracer.received:
		return true
	case <-ctx.Done():
		t.Fatal("the RPC was neither delivered nor rejected")
		return false
	}
}

// TestPubsubRejectsOversizedIHave pins Caplin's control-message bound: an IHAVE
// frame under the message-size cap but over the default control-message budget is
// rejected (stream reset) instead of being delivered to the pubsub event loop.
func TestPubsubRejectsOversizedIHave(t *testing.T) {
	ids := bytes.Repeat([]byte{0x12, 0x00}, (512<<10)/2+1)
	control := protowire.AppendTag(nil, 1, protowire.BytesType)
	control = protowire.AppendBytes(control, ids)
	rpc := protowire.AppendTag(nil, 3, protowire.BytesType)
	rpc = protowire.AppendBytes(rpc, control)
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]
	require.Less(t, uint64(len(rpc)), networkConfig.MaxGossipMessageSize())

	require.False(t, sendRawRPC(t, rpc), "oversized IHAVE was decoded and passed to the pubsub event loop")
}

func TestPubsubFrameLimitFollowsMaxGossipMessageSize(t *testing.T) {
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]
	limit := int(networkConfig.MaxGossipMessageSize())
	const topic = "/eth2/00000000/beacon_block/ssz_snappy"
	publishRPC := func(size int) []byte {
		msgLen := func(data int) int {
			return protowire.SizeTag(4) + protowire.SizeBytes(len(topic)) + protowire.SizeTag(2) + protowire.SizeBytes(data)
		}
		data := size
		for protowire.SizeTag(2)+protowire.SizeBytes(msgLen(data)) != size {
			data--
		}
		msg := protowire.AppendTag(nil, 4, protowire.BytesType)
		msg = protowire.AppendString(msg, topic)
		msg = protowire.AppendTag(msg, 2, protowire.BytesType)
		msg = protowire.AppendBytes(msg, make([]byte, data))
		rpc := protowire.AppendTag(nil, 2, protowire.BytesType)
		rpc = protowire.AppendBytes(rpc, msg)
		require.Len(t, rpc, size)
		return rpc
	}

	require.True(t, sendRawRPC(t, publishRPC(limit)), "an RPC at max_message_size must be accepted")
	require.False(t, sendRawRPC(t, publishRPC(limit+1)), "an RPC above max_message_size must reset the stream")
}

func TestGossipSubscriptionFilter(t *testing.T) {
	t.Parallel()
	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	filter := gossipSubscriptionFilter(map[string]clparams.StateVersion{"4a26c58b": clparams.FuluVersion}, networkConfig, beaconConfig)
	require.True(t, filter.CanSubscribe("/eth2/4a26c58b/beacon_block/ssz_snappy"))
	require.True(t, filter.CanSubscribe("/eth2/4a26c58b/data_column_sidecar_127/ssz_snappy"))
	require.True(t, filter.CanSubscribe("/eth2/4a26c58b/beacon_attestation_63/ssz_snappy"))
	require.True(t, filter.CanSubscribe("/eth2/4a26c58b/sync_committee_contribution_and_proof/ssz_snappy"))
	require.True(t, filter.CanSubscribe("/eth2/4a26c58b/proposer_preferences/ssz_snappy"))
	require.False(t, filter.CanSubscribe("/eth2/deadbeef/beacon_block/ssz_snappy"), "a digest outside the schedule")
	require.False(t, filter.CanSubscribe("/eth2/4a26c58b/made_up_topic/ssz_snappy"), "a name that is not a gossip topic")
	require.False(t, filter.CanSubscribe("/eth2/4a26c58b/beacon_attestation_64/ssz_snappy"), "a subnet past the count")
	require.False(t, filter.CanSubscribe("/eth2/4a26c58b/beacon_attestation_007/ssz_snappy"), "a zero-padded subnet")
	require.False(t, filter.CanSubscribe("/eth2/4a26c58b/beacon_block/ssz"))
	require.False(t, filter.CanSubscribe("/junk/topic"))

	subscribe, topic := true, "/eth2/4a26c58b/beacon_block/ssz_snappy"
	subs := make([]*pb.RPC_SubOpts, maxSubscriptionsPerRPC+1)
	for i := range subs {
		subs[i] = &pb.RPC_SubOpts{Subscribe: &subscribe, Topicid: &topic}
	}
	_, err = filter.FilterIncomingSubscriptions(peer.ID("p"), subs)
	require.ErrorIs(t, err, pubsub.ErrTooManySubscriptions)
}

func TestGossipSubscriptionFilterPQ(t *testing.T) {
	t.Parallel()
	network, cfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.PQForkEpoch = 0, 0, 0, 1, 5
	cfg.GasLimitSchedule = nil
	cfg.BlobSchedule = []clparams.BlobParameters{
		{Epoch: 3, MaxBlobsPerBlock: 15},
		{Epoch: 5, MaxBlobsPerBlock: 18},
		{Epoch: 6, MaxBlobsPerBlock: 21},
		{Epoch: math.MaxUint64, MaxBlobsPerBlock: 24},
	}
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	manager := &p2pManager{cfg: &P2PConfig{NetworkConfig: network, BeaconConfig: cfg}, ethClock: clock}
	digests, err := manager.scheduledForkDigests(cfg)
	require.NoError(t, err)
	filter := gossipSubscriptionFilter(digests, network, cfg)
	for _, epoch := range []uint64{0, 1, 3, 5, 6} {
		digest, err := clock.ComputeForkDigest(epoch)
		require.NoError(t, err)
		check := func(name string, want bool) {
			t.Helper()
			topic := gossip.Topic(digest, name)
			if got := filter.CanSubscribe(topic); got != want {
				t.Errorf("epoch %d CanSubscribe(%s) = %t, want %t", epoch, topic, got, want)
			}
		}
		for _, name := range []string{
			gossip.TopicNameBeaconBlock, gossip.TopicNameProposerSlashing, gossip.TopicNameAttesterSlashing,
			gossip.TopicNameExecutionPayload, gossip.TopicNameExecutionPayloadBid, gossip.TopicNamePayloadAttestation,
			gossip.TopicNameProposerPreferences, gossip.TopicNameDataColumnSidecar(127),
		} {
			check(name, true)
		}
		for _, name := range []string{
			gossip.TopicNameBeaconAggregateAndProof, gossip.TopicNameVoluntaryExit, gossip.TopicNameBlsToExecutionChange,
			gossip.TopicNameSyncCommitteeContributionAndProof, gossip.TopicNameLightClientFinalityUpdate, gossip.TopicNameLightClientOptimisticUpdate,
		} {
			check(name, epoch < 5)
		}
		for i := range 4 {
			check(gossip.TopicNameSyncCommittee(i), epoch < 5)
		}
		for i := range uint64(64) {
			check(gossip.TopicNameBeaconAttestation(i), epoch < 5 || i < 16)
		}
	}

	ps := newTestGossipSubForManager(t, manager)
	active, err := clock.ComputeForkDigest(6)
	require.NoError(t, err)
	disabled, err := clock.ComputeForkDigest(math.MaxUint64)
	require.NoError(t, err)
	require.NotEqual(t, active, disabled)
	_, err = ps.Join(gossip.Topic(active, gossip.TopicNameExecutionPayload))
	require.NoError(t, err)
	_, err = ps.Join(gossip.Topic(disabled, gossip.TopicNameExecutionPayload))
	require.ErrorContains(t, err, "subscription filter")
}

func TestGossipSubscriptionFilterPQSubnetCount(t *testing.T) {
	t.Parallel()
	network, cfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.PQForkEpoch = cfg.FuluForkEpoch+1, cfg.FuluForkEpoch+2, cfg.FuluForkEpoch+3
	cfg.GasLimitSchedule = nil
	cfg.BlobSchedule = nil
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	manager := &p2pManager{cfg: &P2PConfig{NetworkConfig: network, BeaconConfig: cfg}, ethClock: clock}
	for _, count := range []uint64{0, network.AttestationSubnetCount + 1, 1 << 63} {
		t.Run(strconv.FormatUint(count, 10), func(t *testing.T) {
			cfg.AttestationSubnetCountPQ = count
			_, err := manager.pubsubOptions(cfg)
			require.ErrorContains(t, err, "ATTESTATION_SUBNET_COUNT_PQ")
		})
	}

	cfg.AttestationSubnetCountPQ = 8
	ps := newTestGossipSubForManager(t, manager)
	heze, err := clock.ComputeForkDigest(cfg.HezeForkEpoch)
	require.NoError(t, err)
	pq, err := clock.ComputeForkDigest(cfg.PQForkEpoch)
	require.NoError(t, err)
	_, err = ps.Join(gossip.Topic(heze, gossip.TopicNameBeaconAttestation(8)))
	require.NoError(t, err)
	_, err = ps.Join(gossip.Topic(pq, gossip.TopicNameBeaconAttestation(7)))
	require.NoError(t, err)
	_, err = ps.Join(gossip.Topic(pq, gossip.TopicNameBeaconAttestation(8)))
	require.ErrorContains(t, err, "subscription filter")
}

func TestScheduledForkDigestsExcludeMaxUint64(t *testing.T) {
	t.Parallel()
	network, cfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	cfg.FarFutureEpoch = cfg.FuluForkEpoch
	cfg.AttestationSubnetCountPQ = 0
	cfg.GasLimitSchedule = nil
	cfg.BlobSchedule = []clparams.BlobParameters{{Epoch: math.MaxUint64, MaxBlobsPerBlock: 15}}
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	manager := &p2pManager{cfg: &P2PConfig{NetworkConfig: network, BeaconConfig: cfg}, ethClock: clock}
	_, err := manager.pubsubOptions(cfg)
	require.NoError(t, err)
	digests, err := manager.scheduledForkDigests(cfg)
	require.NoError(t, err)
	filter := gossipSubscriptionFilter(digests, network, cfg)
	active, err := clock.ComputeForkDigest(cfg.FuluForkEpoch)
	require.NoError(t, err)
	disabled, err := clock.ComputeForkDigest(math.MaxUint64)
	require.NoError(t, err)
	require.NotEqual(t, active, disabled)
	require.True(t, filter.CanSubscribe(gossip.Topic(active, gossip.TopicNameBeaconBlock)))
	require.False(t, filter.CanSubscribe(gossip.Topic(disabled, gossip.TopicNameBeaconBlock)))
}

func TestScheduledForkDigestsKeepSharedBlobDigest(t *testing.T) {
	t.Parallel()
	network, cfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	cfg.GloasForkEpoch, cfg.HezeForkEpoch = cfg.FuluForkEpoch+1, cfg.FuluForkEpoch+2
	cfg.PQForkVersion = cfg.HezeForkVersion
	cfg.FarFutureEpoch = cfg.HezeForkEpoch
	cfg.GasLimitSchedule = nil
	cfg.BlobSchedule = []clparams.BlobParameters{{Epoch: cfg.HezeForkEpoch + 1, MaxBlobsPerBlock: 15}}
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	manager := &p2pManager{ethClock: clock}
	digests, err := manager.scheduledForkDigests(cfg)
	require.NoError(t, err)
	active, err := clock.ComputeForkDigest(cfg.HezeForkEpoch + 1)
	require.NoError(t, err)
	disabled, err := clock.ComputeForkDigest(math.MaxUint64)
	require.NoError(t, err)
	require.Equal(t, active, disabled)
	filter := gossipSubscriptionFilter(digests, network, cfg)
	require.True(t, filter.CanSubscribe(gossip.Topic(active, gossip.TopicNameBeaconAggregateAndProof)))
	heze, err := clock.ComputeForkDigest(cfg.HezeForkEpoch)
	require.NoError(t, err)
	require.NotEqual(t, active, heze)
	require.True(t, filter.CanSubscribe(gossip.Topic(heze, gossip.TopicNameBeaconAggregateAndProof)))
}

func newTestManager(t *testing.T, network string) *p2pManager {
	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName(network)
	require.NoError(t, err)
	return &p2pManager{cfg: &P2PConfig{NetworkConfig: networkConfig, BeaconConfig: beaconConfig}, ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)}
}

func newTestGossipSub(t *testing.T, network string) *pubsub.PubSub {
	return newTestGossipSubForManager(t, newTestManager(t, network))
}

func newTestGossipSubForManager(t *testing.T, manager *p2pManager) *pubsub.PubSub {
	mn := mocknet.New()
	t.Cleanup(func() { require.NoError(t, mn.Close()) })
	host, err := mn.GenPeer()
	require.NoError(t, err)
	beaconConfig := manager.cfg.BeaconConfig
	psOpts, err := manager.pubsubOptions(beaconConfig)
	require.NoError(t, err)
	ps, err := pubsub.NewGossipSub(t.Context(), host, psOpts...)
	require.NoError(t, err)
	return ps
}

func TestPubsubOptionsRefuseNonGossipTopics(t *testing.T) {
	t.Parallel()
	_, err := newTestGossipSub(t, "mainnet").Join("/junk/topic")
	require.ErrorContains(t, err, "subscription filter")
}

type joinTracer struct {
	pubsub.RawTracer
	joined []string
}

func (j *joinTracer) Join(topic string) { j.joined = append(j.joined, topic) }

func TestPubsubOptionsInstallTheTracer(t *testing.T) {
	t.Parallel()
	mn := mocknet.New()
	t.Cleanup(func() { require.NoError(t, mn.Close()) })
	host, err := mn.GenPeer()
	require.NoError(t, err)
	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	tracer := &joinTracer{}
	manager := &p2pManager{cfg: &P2PConfig{NetworkConfig: networkConfig, BeaconConfig: beaconConfig, PubsubTracer: tracer}, ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)}
	digests, err := manager.scheduledForkDigests(beaconConfig)
	require.NoError(t, err)
	psOpts, err := manager.pubsubOptions(beaconConfig)
	require.NoError(t, err)
	ps, err := pubsub.NewGossipSub(t.Context(), host, psOpts...)
	require.NoError(t, err)

	var digest string
	for d := range digests {
		digest = d
		break
	}
	topic := "/eth2/" + digest + "/" + gossip.TopicNameBeaconAggregateAndProof + "/" + gossip.SSZSnappyCodec
	handle, err := ps.Join(topic)
	require.NoError(t, err)
	_, err = handle.Subscribe()
	require.NoError(t, err)
	require.Equal(t, []string{topic}, tracer.joined)
}

func TestPubsubSyncAndLightClientTopics(t *testing.T) {
	ps := newTestGossipSub(t, "mainnet")
	_, cfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	for _, epoch := range []uint64{0, cfg.AltairForkEpoch} {
		digest, err := clock.ComputeForkDigest(epoch)
		require.NoError(t, err)
		for _, name := range []string{
			gossip.TopicNameSyncCommittee(0),
			gossip.TopicNameSyncCommitteeContributionAndProof,
			gossip.TopicNameLightClientFinalityUpdate,
			gossip.TopicNameLightClientOptimisticUpdate,
		} {
			t.Run(cfg.GetCurrentStateVersion(epoch).String()+"/"+name, func(t *testing.T) {
				_, err := ps.Join("/eth2/" + hex.EncodeToString(digest[:]) + "/" + name + "/" + gossip.SSZSnappyCodec)
				if epoch == 0 {
					require.ErrorContains(t, err, "subscription filter")
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

func TestGossipMessageHasPriority(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		priority bool
	}{
		{gossip.TopicNameDataColumnSidecar(0), false},
		{gossip.TopicNameDataColumnSidecar(127), false},
		{gossip.TopicNameBlobSidecar(0), false},
		{gossip.TopicNameBlobSidecar(8), false},
		{gossip.TopicNameBeaconBlock, true},
		{gossip.TopicNameBeaconAttestation(0), true},
		{gossip.TopicNameBeaconAttestation(63), true},
		{gossip.TopicNamePayloadAttestation, true},
		{gossip.TopicNameExecutionPayload, true},
		{gossip.TopicNameExecutionPayloadBid, true},
		{gossip.TopicNameBeaconAggregateAndProof, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := "/eth2/4a26c58b/" + tc.name + "/" + gossip.SSZSnappyCodec
			msg := &pubsub.Message{Message: &pb.Message{Topic: &topic}}
			require.Equal(t, tc.priority, gossipMessageHasPriority(msg))
		})
	}
}

type traceFunc func(*pb.TraceEvent)

func (f traceFunc) Trace(event *pb.TraceEvent) { f(event) }

func TestPubsubOptionsSendAttestationAheadOfQueuedColumns(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	mn := mocknet.New()
	t.Cleanup(func() { require.NoError(t, mn.Close()) })
	caplin, err := mn.GenPeer()
	require.NoError(t, err)
	remote, err := mn.GenPeer()
	require.NoError(t, err)
	inbound := make(chan network.Stream, 1)
	remote.SetStreamHandler(pubsub.GossipSubID_v11, func(s network.Stream) { inbound <- s })

	manager := newTestManager(t, "mainnet")
	networkConfig, beaconConfig := manager.cfg.NetworkConfig, manager.cfg.BeaconConfig
	digest, err := manager.ethClock.ComputeForkDigest(beaconConfig.FuluForkEpoch)
	require.NoError(t, err)
	prefix := "/eth2/" + hex.EncodeToString(digest[:]) + "/"
	columnTopic := prefix + gossip.TopicNameDataColumnSidecar(0) + "/" + gossip.SSZSnappyCodec
	attestationTopic := prefix + gossip.TopicNameBeaconAttestation(0) + "/" + gossip.SSZSnappyCodec
	attestationQueued := make(chan struct{}, 1)
	psOpts, err := manager.pubsubOptions(beaconConfig)
	require.NoError(t, err)
	psOpts = append(psOpts, pubsub.WithEventTracer(traceFunc(func(event *pb.TraceEvent) {
		for _, msg := range event.GetSendRPC().GetMeta().GetMessages() {
			if msg.GetTopic() == attestationTopic {
				select {
				case attestationQueued <- struct{}{}:
				default:
				}
			}
		}
	})))
	ps, err := pubsub.NewGossipSub(ctx, caplin, psOpts...)
	require.NoError(t, err)
	require.NoError(t, mn.LinkAll())
	require.NoError(t, mn.ConnectAllButSelf())

	columns, err := ps.Join(columnTopic)
	require.NoError(t, err)
	attestations, err := ps.Join(attestationTopic)
	require.NoError(t, err)

	s, err := remote.NewStream(ctx, caplin.ID(), pubsub.GossipSubID_v11)
	require.NoError(t, err)
	defer s.Close()
	subscribe := true
	subscriptions, err := proto.Marshal(&pb.RPC{Subscriptions: []*pb.RPC_SubOpts{
		{Subscribe: &subscribe, Topicid: &columnTopic},
		{Subscribe: &subscribe, Topicid: &attestationTopic},
	}})
	require.NoError(t, err)
	require.NoError(t, msgio.NewVarintWriter(s).WriteMsg(subscriptions))
	require.Eventually(t, func() bool {
		return len(columns.ListPeers()) == 1 && len(attestations.ListPeers()) == 1
	}, 5*time.Second, 10*time.Millisecond)

	var out network.Stream
	select {
	case out = <-inbound:
	case <-ctx.Done():
		t.Fatal("no gossipsub stream from Caplin")
	}
	context.AfterFunc(ctx, func() { _ = out.Reset() })

	// The remote does not read yet, so Caplin's writer stalls and later RPCs wait in its queue. Each column is
	// larger than the 256-byte write buffer of a mocknet stream, so the columns cannot collect in that buffer.
	const columnCount = 4
	for i := range columnCount {
		require.NoError(t, columns.Publish(ctx, bytes.Repeat([]byte{byte(i)}, 1024)))
	}
	require.NoError(t, attestations.Publish(ctx, []byte("attestation")))
	select {
	case <-attestationQueued:
	case <-ctx.Done():
		t.Fatal("the attestation was not queued")
	}

	reader := msgio.NewVarintReaderSize(out, int(networkConfig.MaxGossipMessageSize()))
	var received []string
	for len(received) < columnCount+1 {
		frame, err := reader.ReadMsg()
		require.NoError(t, err)
		var rpc pb.RPC
		require.NoError(t, proto.Unmarshal(frame, &rpc))
		for _, msg := range rpc.Publish {
			received = append(received, msg.GetTopic())
		}
	}
	require.NotEqual(t, attestationTopic, received[len(received)-1], "the attestation waited behind every queued column: %v", received)
}

func TestScheduledForkDigestsFollowForksAndBlobParameters(t *testing.T) {
	t.Parallel()
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)
	manager := &p2pManager{ethClock: clock}

	digests, err := manager.scheduledForkDigests(beaconConfig)
	require.NoError(t, err)

	epochs := []uint64{0, beaconConfig.AltairForkEpoch, beaconConfig.ElectraForkEpoch, beaconConfig.FuluForkEpoch}
	for _, blobParameters := range beaconConfig.BlobSchedule {
		epochs = append(epochs, blobParameters.Epoch)
	}
	for _, epoch := range epochs {
		digest, err := clock.ComputeForkDigest(epoch)
		require.NoError(t, err)
		require.Contains(t, digests, hex.EncodeToString(digest[:]), "epoch %d", epoch)
	}
}

func TestSeenMessagesTTLIsTwoEpochs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		network string
		ttl     time.Duration
	}{
		{"mainnet", 768 * time.Second},
		{"sepolia", 768 * time.Second},
		{"hoodi", 768 * time.Second},
		{"gnosis", 160 * time.Second},
		{"chiado", 160 * time.Second},
	} {
		t.Run(tc.network, func(t *testing.T) {
			t.Parallel()
			// go-libp2p-pubsub has no getter for either TTL.
			ps := reflect.ValueOf(newTestGossipSub(t, tc.network)).Elem()
			require.Equal(t, tc.ttl, time.Duration(ps.FieldByName("seenMsgTTL").Int()), "seen messages cache")
			deliveries := ps.FieldByName("rt").Elem().Elem().FieldByName("score").Elem().FieldByName("deliveries").Elem()
			require.Equal(t, tc.ttl, time.Duration(deliveries.FieldByName("seenMsgTTL").Int()), "peer score deliveries")
		})
	}
}

func TestPubsubHelloSubscriptionsFitPeerLimits(t *testing.T) {
	t.Parallel()
	manager := newTestManager(t, "mainnet")
	networkConfig, beaconConfig := manager.cfg.NetworkConfig, manager.cfg.BeaconConfig
	var topics []string
	for _, epoch := range []uint64{beaconConfig.ElectraForkEpoch, beaconConfig.FuluForkEpoch} {
		digest, err := manager.ethClock.ComputeForkDigest(epoch)
		require.NoError(t, err)
		for _, name := range gossipTopicNames(networkConfig, beaconConfig, beaconConfig.GetCurrentStateVersion(epoch)) {
			topics = append(topics, "/eth2/"+hex.EncodeToString(digest[:])+"/"+name+"/"+gossip.SSZSnappyCodec)
		}
	}
	require.Len(t, topics, 436)

	for _, limit := range []int{200, 154} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			t.Parallel()
			mn := mocknet.New()
			t.Cleanup(func() { require.NoError(t, mn.Close()) })
			senderHost, err := mn.GenPeer()
			require.NoError(t, err)
			receiverHost, err := mn.GenPeer()
			require.NoError(t, err)

			senderOpts, err := manager.pubsubOptions(beaconConfig)
			require.NoError(t, err)
			sender, err := pubsub.NewGossipSub(t.Context(), senderHost, senderOpts...)
			require.NoError(t, err)
			receiver, err := pubsub.NewGossipSub(t.Context(), receiverHost,
				pubsub.WithSubscriptionFilter(pubsub.WrapLimitSubscriptionFilter(pubsub.NewAllowlistSubscriptionFilter(topics...), limit)))
			require.NoError(t, err)

			for _, name := range topics {
				topic, err := sender.Join(name)
				require.NoError(t, err)
				_, err = topic.Subscribe()
				require.NoError(t, err)
			}
			require.NoError(t, mn.LinkAll())
			_, err = mn.ConnectPeers(senderHost.ID(), receiverHost.ID())
			require.NoError(t, err)

			require.Eventually(t, func() bool {
				for _, name := range topics {
					if !slices.Contains(receiver.ListPeers(name), senderHost.ID()) {
						return false
					}
				}
				return true
			}, 10*time.Second, 50*time.Millisecond)
		})
	}
}
