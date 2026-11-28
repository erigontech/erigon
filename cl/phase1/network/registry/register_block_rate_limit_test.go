package registry

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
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
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

const acceptedBlockSlot = 100

type blockRateLimitService struct {
	beaconConfig *clparams.BeaconChainConfig
	decoded      atomic.Int64
	ignored      atomic.Int64
	accepted     atomic.Int64
}

func (s *blockRateLimitService) Names() []string {
	return []string{clgossip.TopicNameBeaconBlock}
}

func (s *blockRateLimitService) DecodeGossipMessage(_ peer.ID, data []byte, version clparams.StateVersion) (*cltypes.SignedBeaconBlock, error) {
	s.decoded.Add(1)
	block := cltypes.NewSignedBeaconBlock(s.beaconConfig, version)
	if err := block.DecodeSSZStrict(data, int(version)); err != nil {
		return nil, err
	}
	return block, nil
}

func (s *blockRateLimitService) ProcessMessage(_ context.Context, _ *uint64, block *cltypes.SignedBeaconBlock) error {
	if block.Block.Slot < acceptedBlockSlot {
		s.ignored.Add(1)
		return fmt.Errorf("%w: block slot %d is finalized", services.ErrIgnore, block.Block.Slot)
	}
	s.accepted.Add(1)
	return nil
}

func (*blockRateLimitService) ValidateGossip(context.Context, *cltypes.SignedBeaconBlock) error {
	return nil
}

func (*blockRateLimitService) CommitGossipReservation(*cltypes.SignedBeaconBlock) {}

func (*blockRateLimitService) ReleaseGossipReservation(*cltypes.SignedBeaconBlock) {}

func (*blockRateLimitService) ScheduleBlockForLaterProcessing(*cltypes.SignedBeaconBlock) {}

func (*blockRateLimitService) SchedulePublishedBlockForLaterProcessing(*cltypes.SignedBeaconBlock, func(context.Context) error) services.PublishedBlockJob {
	return nil
}

type emptyGossipService[T any] struct{}

func (emptyGossipService[T]) Names() []string {
	return nil
}

func (emptyGossipService[T]) DecodeGossipMessage(peer.ID, []byte, clparams.StateVersion) (T, error) {
	var value T
	return value, nil
}

func (emptyGossipService[T]) ProcessMessage(context.Context, *uint64, T) error {
	return nil
}

type emptySyncCommitteeService struct {
	emptyGossipService[*services.SyncCommitteeMessageForGossip]
}

func (emptySyncCommitteeService) MarkPublished(uint64, uint64, uint64, common.Hash, common.Bytes96) {}

type emptyDataColumnSidecarService struct {
	emptyGossipService[*cltypes.DataColumnSidecar]
}

func (emptyDataColumnSidecarService) PublishColumns(context.Context, []*cltypes.DataColumnSidecar) {}

func (emptyDataColumnSidecarService) ClaimColumns([]*cltypes.DataColumnSidecar) func(context.Context) {
	return nil
}

type emptyPayloadAttestationService struct {
	emptyGossipService[*cltypes.PayloadAttestationMessage]
}

func (emptyPayloadAttestationService) ProcessRESTMessage(context.Context, *cltypes.PayloadAttestationMessage, func() error) error {
	return nil
}

type blockTrace struct {
	events chan blockTraceEvent
}

type blockTraceEvent struct {
	kind   pubsubpb.TraceEvent_Type
	id     string
	from   peer.ID
	reason string
}

func (trace *blockTrace) Trace(event *pubsubpb.TraceEvent) {
	record := blockTraceEvent{kind: event.GetType()}
	switch event.GetType() {
	case pubsubpb.TraceEvent_REJECT_MESSAGE:
		record.id = string(event.GetRejectMessage().GetMessageID())
		record.from = peer.ID(event.GetRejectMessage().GetReceivedFrom())
		record.reason = event.GetRejectMessage().GetReason()
	case pubsubpb.TraceEvent_DUPLICATE_MESSAGE:
		record.id = string(event.GetDuplicateMessage().GetMessageID())
		record.from = peer.ID(event.GetDuplicateMessage().GetReceivedFrom())
	case pubsubpb.TraceEvent_DELIVER_MESSAGE:
		record.id = string(event.GetDeliverMessage().GetMessageID())
		record.from = peer.ID(event.GetDeliverMessage().GetReceivedFrom())
	default:
		return
	}
	select {
	case trace.events <- record:
	default:
	}
}

func (trace *blockTrace) waitFor(t *testing.T, id string, from peer.ID, eventTypes ...pubsubpb.TraceEvent_Type) blockTraceEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		select {
		case event := <-trace.events:
			if event.id == id && event.from == from && slices.Contains(eventTypes, event.kind) {
				return event
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for message %x from %s with event type in %v", []byte(id), from, eventTypes)
		}
	}
}

// graftTrace reports when the peer adds the victim to its mesh, so a publish reaches the victim.
type graftTrace struct {
	grafted chan struct{}
}

func (trace *graftTrace) Trace(event *pubsubpb.TraceEvent) {
	if event.GetType() == pubsubpb.TraceEvent_GRAFT {
		select {
		case trace.grafted <- struct{}{}:
		default:
		}
	}
}

type blockGossipNetwork struct {
	beaconConfig *clparams.BeaconChainConfig
	topic        string
	messageID    pubsub.MsgIdFunction
	trace        *blockTrace
	service      *blockRateLimitService
	senderA      peer.ID
	honestB      peer.ID
	topicA       *pubsub.Topic
	topicB       *pubsub.Topic
}

func newBlockGossipNetwork(t *testing.T) *blockGossipNetwork {
	t.Helper()
	ctrl := gomock.NewController(t)
	beaconConfig := clparams.BeaconConfigs[chainspec.MainnetChainID]
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]
	genesisTime := time.Unix(1_700_000_000, 0)
	clock := eth_clock.NewEthereumClockWithNow(uint64(genesisTime.Unix()), common.Hash{}, &beaconConfig, func() time.Time { return genesisTime })
	digest, err := clock.CurrentForkDigest()
	require.NoError(t, err)
	version, err := clock.StateVersionByForkDigest(digest)
	require.NoError(t, err)
	require.Equal(t, clparams.Phase0Version, version)
	topic := fmt.Sprintf("/eth2/%x/%s/%s", digest, clgossip.TopicNameBeaconBlock, clgossip.SSZSnappyCodec)
	messageID := beaconBlockMessageID(&beaconConfig, &networkConfig)
	trace := &blockTrace{events: make(chan blockTraceEvent, 64)}
	params := pubsub.DefaultGossipSubParams()
	params.HeartbeatInitialDelay = 10 * time.Millisecond
	params.HeartbeatInterval = 50 * time.Millisecond
	pubsubOptions := []pubsub.Option{
		pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign),
		pubsub.WithNoAuthor(),
		pubsub.WithMessageIdFn(messageID),
		pubsub.WithGossipSubParams(params),
		pubsub.WithPeerScore(
			&pubsub.PeerScoreParams{
				Topics:            make(map[string]*pubsub.TopicScoreParams),
				AppSpecificScore:  func(peer.ID) float64 { return 0 },
				AppSpecificWeight: 1,
				DecayInterval:     time.Second,
				DecayToZero:       0.01,
				RetainScore:       time.Minute,
			},
			&pubsub.PeerScoreThresholds{},
		),
	}

	victim, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	victimPubsub, err := pubsub.NewGossipSub(t.Context(), victim, append(pubsubOptions, pubsub.WithEventTracer(trace))...)
	require.NoError(t, err)
	senderA, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	graftedA := &graftTrace{grafted: make(chan struct{}, 1)}
	senderAPubsub, err := pubsub.NewGossipSub(t.Context(), senderA, append(pubsubOptions, pubsub.WithEventTracer(graftedA))...)
	require.NoError(t, err)
	honestB, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	graftedB := &graftTrace{grafted: make(chan struct{}, 1)}
	honestBPubsub, err := pubsub.NewGossipSub(t.Context(), honestB, append(pubsubOptions, pubsub.WithEventTracer(graftedB))...)
	require.NoError(t, err)

	p2pManager := p2p_mock.NewMockP2PManager(ctrl)
	p2pManager.EXPECT().Pubsub().Return(victimPubsub).AnyTimes()
	p2pManager.EXPECT().Host().Return(victim).AnyTimes()
	p2pManager.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()
	p2pManager.EXPECT().MarkPeerUseful(gomock.Any()).AnyTimes()
	manager := gossip.NewGossipManager(
		t.Context(), p2pManager, &beaconConfig, &networkConfig, clock, false, 0,
		datasize.MB, datasize.MB, false,
	)
	service := &blockRateLimitService{beaconConfig: &beaconConfig}
	RegisterGossipServices(
		manager,
		forkchoice_mock.NewForkChoiceStorageMock(t),
		clock,
		&beaconConfig,
		func() uint64 { return 0 },
		service,
		emptyGossipService[*cltypes.AttesterSlashing]{},
		emptyGossipService[*cltypes.BlobSidecar]{},
		emptyDataColumnSidecarService{},
		emptySyncCommitteeService{},
		emptyGossipService[*services.SignedContributionAndProofForGossip]{},
		emptyGossipService[*services.SignedAggregateAndProofForGossip]{},
		emptyGossipService[*services.AttestationForGossip]{},
		emptyGossipService[*services.SignedVoluntaryExitForGossip]{},
		emptyGossipService[*services.SignedBLSToExecutionChangeForGossip]{},
		emptyGossipService[*cltypes.ProposerSlashing]{},
		emptyGossipService[*cltypes.SignedExecutionPayloadEnvelope]{},
		emptyPayloadAttestationService{},
		emptyGossipService[*cltypes.SignedProposerPreferences]{},
		emptyGossipService[*cltypes.SignedExecutionPayloadBid]{},
	)

	topicA, err := senderAPubsub.Join(topic)
	require.NoError(t, err)
	subscriptionA, err := topicA.Subscribe()
	require.NoError(t, err)
	topicB, err := honestBPubsub.Join(topic)
	require.NoError(t, err)
	subscriptionB, err := topicB.Subscribe()
	require.NoError(t, err)
	require.NoError(t, senderA.Connect(t.Context(), peer.AddrInfo{ID: victim.ID(), Addrs: victim.Addrs()}))
	require.NoError(t, honestB.Connect(t.Context(), peer.AddrInfo{ID: victim.ID(), Addrs: victim.Addrs()}))
	require.Eventually(t, func() bool {
		return len(victimPubsub.ListPeers(topic)) == 2 && len(senderAPubsub.ListPeers(topic)) == 1 && len(honestBPubsub.ListPeers(topic)) == 1
	}, 5*time.Second, 10*time.Millisecond)
	for _, trace := range []*graftTrace{graftedA, graftedB} {
		select {
		case <-trace.grafted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the mesh")
		}
	}

	t.Cleanup(func() {
		subscriptionB.Cancel()
		subscriptionA.Cancel()
		_ = topicB.Close()
		_ = topicA.Close()
		_ = manager.Close()
		_ = honestB.Close()
		_ = senderA.Close()
		_ = victim.Close()
	})
	return &blockGossipNetwork{
		beaconConfig: &beaconConfig,
		topic:        topic,
		messageID:    messageID,
		trace:        trace,
		service:      service,
		senderA:      senderA.ID(),
		honestB:      honestB.ID(),
		topicA:       topicA,
		topicB:       topicB,
	}
}

func beaconBlockMessageID(beaconConfig *clparams.BeaconChainConfig, networkConfig *clparams.NetworkConfig) pubsub.MsgIdFunction {
	return func(message *pubsubpb.Message) string {
		topic := message.GetTopic()
		domain := networkConfig.MessageDomainValidSnappy
		payload := message.GetData()
		if decoded, err := clgossip.DecompressMessage(clgossip.ExtractTopicName(topic), payload, beaconConfig, networkConfig); err != nil {
			domain = networkConfig.MessageDomainInvalidSnappy
		} else {
			payload = decoded
		}
		hash := sha256.New()
		hash.Write(domain[:])
		hash.Write(utils.Uint64ToLE(uint64(len(topic))))
		hash.Write([]byte(topic))
		hash.Write(payload)
		return string(hash.Sum(nil)[:20])
	}
}

func (network *blockGossipNetwork) encodeBlock(t *testing.T, slot uint64) []byte {
	t.Helper()
	block := cltypes.NewSignedBeaconBlock(network.beaconConfig, clparams.Phase0Version)
	block.Block.Slot = slot
	block.Block.ProposerIndex = slot
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	return utils.CompressSnappy(encoded)
}

func (network *blockGossipNetwork) id(data []byte) string {
	topic := network.topic
	return network.messageID(&pubsubpb.Message{Topic: &topic, Data: data})
}

func TestBeaconBlockIgnoreCannotSuppressHonestDuplicate(t *testing.T) {
	network := newBlockGossipNetwork(t)
	for _, slot := range []uint64{1, 2} {
		burn := network.encodeBlock(t, slot)
		require.NoError(t, network.topicA.Publish(t.Context(), burn))
		outcome := network.trace.waitFor(t, network.id(burn), network.senderA, pubsubpb.TraceEvent_REJECT_MESSAGE)
		t.Logf("burn slot=%d outcome=%s reason=%q decoded=%d ignored=%d", slot, outcome.kind, outcome.reason, network.service.decoded.Load(), network.service.ignored.Load())
	}

	block := network.encodeBlock(t, acceptedBlockSlot)
	require.NoError(t, network.topicA.Publish(t.Context(), block))
	outcome := network.trace.waitFor(
		t,
		network.id(block),
		network.senderA,
		pubsubpb.TraceEvent_DELIVER_MESSAGE,
		pubsubpb.TraceEvent_REJECT_MESSAGE,
	)
	require.NoError(t, network.topicB.Publish(t.Context(), block))
	if outcome.kind == pubsubpb.TraceEvent_REJECT_MESSAGE {
		duplicate := network.trace.waitFor(t, network.id(block), network.honestB, pubsubpb.TraceEvent_DUPLICATE_MESSAGE)
		t.Logf("sender A block outcome=%s reason=%q; honest B outcome=%s; processed=%d", outcome.kind, outcome.reason, duplicate.kind, network.service.accepted.Load())
	}
	require.Equal(t, int64(1), network.service.accepted.Load())
}

func TestBeaconBlockWithoutBurnMessagesIsDelivered(t *testing.T) {
	network := newBlockGossipNetwork(t)
	block := network.encodeBlock(t, acceptedBlockSlot)
	require.NoError(t, network.topicA.Publish(t.Context(), block))
	network.trace.waitFor(t, network.id(block), network.senderA, pubsubpb.TraceEvent_DELIVER_MESSAGE)
	require.Equal(t, int64(1), network.service.accepted.Load())
}

func TestBeaconBlockHonestVolumeIsDelivered(t *testing.T) {
	network := newBlockGossipNetwork(t)
	for slot := uint64(acceptedBlockSlot); slot < acceptedBlockSlot+3; slot++ {
		block := network.encodeBlock(t, slot)
		require.NoError(t, network.topicA.Publish(t.Context(), block))
		network.trace.waitFor(t, network.id(block), network.senderA, pubsubpb.TraceEvent_DELIVER_MESSAGE)
		if slot+1 < acceptedBlockSlot+3 {
			timer := time.NewTimer(1100 * time.Millisecond)
			select {
			case <-timer.C:
			case <-t.Context().Done():
				timer.Stop()
				t.Fatal(t.Context().Err())
			}
		}
	}
	require.Equal(t, int64(3), network.service.accepted.Load())
}
