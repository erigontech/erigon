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

package gossip

import (
	"context"
	"encoding/hex"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	gossipnames "github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/p2p/mock_services"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

type outcomeExporter struct {
	mu       sync.Mutex
	outcomes []string
}

func (o *outcomeExporter) Export(_ context.Context, records []sdklog.Record) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i := range records {
		if records[i].EventName() != "eth.cl.object_processed" {
			continue
		}
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			if kv.Key == "eth.cl.outcome" {
				o.outcomes = append(o.outcomes, kv.Value.AsString())
			}
			return true
		})
	}
	return nil
}

func (*outcomeExporter) Shutdown(context.Context) error   { return nil }
func (*outcomeExporter) ForceFlush(context.Context) error { return nil }

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidatorRecordsTelemetry() {
	for _, name := range []string{"PROTOCOL", "ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
		s.T().Setenv("OTEL_EXPORTER_OTLP_LOGS_"+name, "")
		s.T().Setenv("OTEL_EXPORTER_OTLP_"+name, "")
	}
	s.T().Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	exporter := &outcomeExporter{}
	em, err := telemetry.New(context.Background(), telemetry.Config{Events: telemetry.FamilyCL, Exporter: exporter})
	s.Require().NoError(err)
	defer func() { _ = em.Shutdown(context.Background()) }()
	s.gm.SetTelemetry(telemetry.NewCL(em, telemetry.Chain{SlotDuration: 12 * time.Second}))

	process := func(_ context.Context, _ *uint64, msg any) error {
		switch msg {
		case "invalid":
			return errors.New("invalid block")
		case "panic":
			panic("bug")
		}
		return nil
	}
	decode := func(_ peer.ID, data []byte, _ clparams.StateVersion) (any, error) {
		if string(data) == "bad ssz" {
			return nil, errors.New("bad ssz")
		}
		return string(data), nil
	}
	validator := s.gm.newPubsubValidator(&mockService{decodeFunc: decode, processFunc: process})
	topics := []string{"/eth2/abcd1234/beacon_block/ssz_snappy", "/eth2/abcd1234/execution_payload/ssz_snappy"}
	for i, payload := range []string{"good", "invalid", "panic", "bad ssz"} {
		msg := createMockMessage(topics[i%2], utils.CompressSnappy([]byte(payload)))
		msg.ID = payload
		validator(context.Background(), peer.ID("peer"), msg)
	}
	// Not a block or an envelope.
	s.Equal(pubsub.ValidationAccept, validator(context.Background(), peer.ID("peer"),
		createMockMessage("/eth2/abcd1234/voluntary_exit/ssz_snappy", utils.CompressSnappy([]byte("good")))))

	s.Require().NoError(em.Flush(context.Background()))
	s.Equal([]string{"accepted", "rejected", "rejected", "decode_error"}, exporter.outcomes)
}

type aggregateExporter struct {
	mu sync.Mutex
	// outcome/metadata_status of each pq.aggregate_processed record
	results []string
}

func (a *aggregateExporter) Export(_ context.Context, records []sdklog.Record) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := range records {
		if records[i].EventName() != "pq.aggregate_processed" {
			continue
		}
		var outcome, status string
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			switch kv.Key {
			case "pq.outcome":
				outcome = kv.Value.AsString()
			case "pq.metadata_status":
				status = kv.Value.AsString()
			}
			return true
		})
		a.results = append(a.results, outcome+"/"+status)
	}
	return nil
}

func (*aggregateExporter) Shutdown(context.Context) error   { return nil }
func (*aggregateExporter) ForceFlush(context.Context) error { return nil }

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidatorRecordsSampledAttestations() {
	for _, name := range []string{"PROTOCOL", "ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
		s.T().Setenv("OTEL_EXPORTER_OTLP_LOGS_"+name, "")
		s.T().Setenv("OTEL_EXPORTER_OTLP_"+name, "")
	}
	s.T().Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	exporter := &attReceivedExporter{}
	em, err := telemetry.New(context.Background(), telemetry.Config{Events: telemetry.FamilyCLAttestation, Exporter: exporter})
	s.Require().NoError(err)
	defer func() { _ = em.Shutdown(context.Background()) }()
	s.gm.SetAttestationTelemetry(telemetry.NewCLAttestation(em, telemetry.CLAttestationConfig{
		Chain:         telemetry.Chain{SlotDuration: 12 * time.Second},
		SlotsPerEpoch: 32,
		SlotPositions: []uint64{4},
	}))

	decode := func(_ peer.ID, data []byte, _ clparams.StateVersion) (any, error) {
		slot := uint64(4)
		if string(data) == "unsampled" {
			slot = 5
		}
		return testSingleAttMsg{single: &solid.SingleAttestation{
			CommitteeIndex: 1,
			AttesterIndex:  7,
			Data:           &solid.AttestationData{Slot: slot},
		}}, nil
	}
	validator := s.gm.newPubsubValidator(&mockService{decodeFunc: decode, processFunc: func(context.Context, *uint64, any) error { return nil }})
	for _, payload := range []string{"sampled", "unsampled"} {
		msg := createMockMessage("/eth2/abcd1234/beacon_attestation_0/ssz_snappy", utils.CompressSnappy([]byte(payload)))
		msg.ID = payload
		s.Equal(pubsub.ValidationAccept, validator(context.Background(), peer.ID("peer"), msg))
	}
	s.Require().NoError(em.Flush(context.Background()))
	s.Equal([]uint64{4}, exporter.slots)
}

type testSingleAttMsg struct{ single *solid.SingleAttestation }

func (m testSingleAttMsg) GetSingleAttestation() *solid.SingleAttestation { return m.single }

type attReceivedExporter struct {
	mu    sync.Mutex
	slots []uint64
}

func (a *attReceivedExporter) Export(_ context.Context, records []sdklog.Record) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := range records {
		if records[i].EventName() != "eth.cl.object_received" {
			continue
		}
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			if kv.Key == "eth.cl.object" {
				for _, field := range kv.Value.AsMap() {
					if field.Key == "slot" {
						a.slots = append(a.slots, uint64(field.Value.AsInt64()))
					}
				}
			}
			return true
		})
	}
	return nil
}

func (*attReceivedExporter) Shutdown(context.Context) error   { return nil }
func (*attReceivedExporter) ForceFlush(context.Context) error { return nil }

type attemptExporter struct {
	mu sync.Mutex
	// The attempt of each processed record and the related attempt of each stage record, by event name.
	attempts map[string][]string
}

func (a *attemptExporter) Export(_ context.Context, records []sdklog.Record) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := range records {
		event := records[i].EventName()
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			if kv.Key == "eth.cl.attempt" || kv.Key == "eth.cl.related_attempt" {
				a.attempts[event] = append(a.attempts[event], kv.Value.String())
			}
			return true
		})
	}
	return nil
}

func (*attemptExporter) Shutdown(context.Context) error   { return nil }
func (*attemptExporter) ForceFlush(context.Context) error { return nil }

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidatorGivesTheAttemptToTheService() {
	for _, name := range []string{"PROTOCOL", "ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
		s.T().Setenv("OTEL_EXPORTER_OTLP_LOGS_"+name, "")
		s.T().Setenv("OTEL_EXPORTER_OTLP_"+name, "")
	}
	s.T().Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	exporter := &attemptExporter{attempts: map[string][]string{}}
	em, err := telemetry.New(context.Background(), telemetry.Config{Events: telemetry.FamilyCL, Exporter: exporter})
	s.Require().NoError(err)
	defer func() { _ = em.Shutdown(context.Background()) }()
	cl := telemetry.NewCL(em, telemetry.Chain{SlotDuration: 12 * time.Second})
	s.gm.SetTelemetry(cl)

	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	process := func(ctx context.Context, _ *uint64, _ any) error {
		cl.BlockImported(ctx, block.Block, common.Hash{1}, "success", "none")
		return nil
	}
	decode := func(_ peer.ID, data []byte, _ clparams.StateVersion) (any, error) { return string(data), nil }
	validator := s.gm.newPubsubValidator(&mockService{decodeFunc: decode, processFunc: process})
	msg := createMockMessage("/eth2/abcd1234/beacon_block/ssz_snappy", utils.CompressSnappy([]byte("good")))
	msg.ID = "id"
	s.Equal(pubsub.ValidationAccept, validator(context.Background(), peer.ID("peer"), msg))

	s.Require().NoError(em.Flush(context.Background()))
	s.Len(exporter.attempts["eth.cl.object_processed"], 1)
	s.Equal(exporter.attempts["eth.cl.object_processed"], exporter.attempts["eth.cl.object_stage"])
}

type publicationExporter struct {
	mu sync.Mutex
	// The result outcome and the message fields of each publication record of both families.
	outcomes []string
	messages []string
}

func (p *publicationExporter) Export(_ context.Context, records []sdklog.Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range records {
		if records[i].EventName() != "eth.cl.object_publication" {
			continue
		}
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			for _, field := range kv.Value.AsMap() {
				switch {
				case kv.Key == "eth.cl.result" && field.Key == "outcome":
					p.outcomes = append(p.outcomes, field.Value.AsString())
				case kv.Key == "eth.cl.message":
					p.messages = append(p.messages, string(field.Key)+"="+field.Value.AsString())
				}
			}
			return true
		})
	}
	return nil
}

func (*publicationExporter) Shutdown(context.Context) error   { return nil }
func (*publicationExporter) ForceFlush(context.Context) error { return nil }

func (p *publicationExporter) take(t *testing.T, em *telemetry.Emitter) (outcomes, messages []string) {
	t.Helper()
	require.NoError(t, em.Flush(context.Background()))
	p.mu.Lock()
	defer p.mu.Unlock()
	outcomes, messages = p.outcomes, p.messages
	p.outcomes, p.messages = nil, nil
	return outcomes, messages
}

func TestPublishRecordsThePublication(t *testing.T) {
	for _, name := range []string{"PROTOCOL", "ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
		t.Setenv("OTEL_EXPORTER_OTLP_LOGS_"+name, "")
		t.Setenv("OTEL_EXPORTER_OTLP_"+name, "")
	}
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	exporter := &publicationExporter{}
	em, err := telemetry.New(context.Background(), telemetry.Config{Events: telemetry.FamilyCL + "," + telemetry.FamilyCLAttestation, Exporter: exporter})
	require.NoError(t, err)
	defer func() { _ = em.Shutdown(context.Background()) }()
	chain := telemetry.Chain{SlotDuration: 12 * time.Second}
	cl := telemetry.NewCL(em, chain)
	att := telemetry.NewCLAttestation(em, telemetry.CLAttestationConfig{Chain: chain, SlotsPerEpoch: 32, SlotPositions: []uint64{4}})

	mainnet := clparams.NetworkConfigs[chainspec.MainnetChainID]
	h, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	ps, err := pubsub.NewGossipSub(t.Context(), h, pubsub.WithMessageIdFn(func(m *pb.Message) string {
		data, err := utils.DecompressSnappy(m.Data, false)
		require.NoError(t, err)
		return gossipnames.MessageID(mainnet.MessageDomainValidSnappy, m.GetTopic(), data)
	}))
	require.NoError(t, err)
	ctrl := gomock.NewController(t)
	p2p := mock_services.NewMockP2PManager(ctrl)
	p2p.EXPECT().Host().Return(h).AnyTimes()
	p2p.EXPECT().Pubsub().Return(ps).AnyTimes()
	p2p.EXPECT().BandwidthCounter().Return(nil).AnyTimes()
	digest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().CurrentForkDigest().Return(digest, nil).AnyTimes()
	gm := NewGossipManager(t.Context(), p2p, &clparams.BeaconChainConfig{SlotsPerEpoch: 32, SecondsPerSlot: 12}, &mainnet,
		clock, false, 0, datasize.MB, datasize.MB, false)
	defer gm.Close()
	gm.SetTelemetry(cl)
	gm.SetAttestationTelemetry(att)
	join := func(name string) string {
		topic := composeTopic(digest, name)
		handle, err := ps.Join(topic)
		require.NoError(t, err)
		validator := gm.newPubsubValidator(&mockService{})
		require.NoError(t, ps.RegisterTopicValidator(topic, validator))
		require.NoError(t, gm.subscriptions.Add(topic, handle, validator))
		return topic
	}

	topic := join(gossipnames.TopicNameBeaconBlock)
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion).Block
	publish := func(digest common.Bytes4) error {
		ctx, publication := cl.SubmitBlock(t.Context(), block, common.Hash{1})
		defer publication.Abandon()
		return gm.PublishToForkDigest(ctx, digest, gossipnames.TopicNameBeaconBlock, []byte("block"))
	}
	require.NoError(t, publish(digest))
	outcomes, messages := exporter.take(t, em)
	require.Equal(t, []string{"accepted"}, outcomes)
	id := "0x" + hex.EncodeToString([]byte(gossipnames.MessageID(mainnet.MessageDomainValidSnappy, topic, []byte("block"))))
	require.ElementsMatch(t, []string{"topic=" + topic, "gossip_id=" + id}, messages)

	// Gossipsub marks the message delivered in its event loop, after the first call returned.
	require.Eventually(t, func() bool {
		require.NoError(t, publish(digest))
		outcomes, messages := exporter.take(t, em)
		require.Len(t, outcomes, 1)
		if outcomes[0] != "duplicate_suppressed" {
			return false
		}
		require.ElementsMatch(t, []string{"topic=" + topic, "gossip_id=" + id}, messages, "the ID of a suppressed duplicate is the one gossipsub gave")
		return true
	}, 5*time.Second, 10*time.Millisecond)

	// A topic that is not joined fails before the publish call.
	require.Error(t, publish(common.Bytes4{1}))
	outcomes, messages = exporter.take(t, em)
	require.Equal(t, []string{"failed"}, outcomes)
	require.Equal(t, []string{"missing=not_applicable"}, messages)

	topic = join(gossipnames.TopicNameBeaconAttestation(0))
	single := &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: 3, Data: &solid.AttestationData{Slot: 4}}
	ctx, publication := att.Submit(t.Context(), digest, 0, single)
	require.NoError(t, gm.PublishToForkDigest(ctx, digest, gossipnames.TopicNameBeaconAttestation(0), []byte("attestation")))
	publication.Abandon()
	outcomes, messages = exporter.take(t, em)
	require.Equal(t, []string{"accepted"}, outcomes)
	id = "0x" + hex.EncodeToString([]byte(gossipnames.MessageID(mainnet.MessageDomainValidSnappy, topic, []byte("attestation"))))
	require.ElementsMatch(t, []string{"topic=" + topic, "gossip_id=" + id}, messages)
}

type subEventRecord struct {
	forkDigest string
	seq        int64
	op         string
	subnets    []int64
	observedNs int64
}

type subEventExporter struct {
	mu      sync.Mutex
	records []subEventRecord
}

func (e *subEventExporter) Export(_ context.Context, records []sdklog.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i := range records {
		if records[i].EventName() != "eth.cl.attestation_subscription" {
			continue
		}
		var rec subEventRecord
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			switch kv.Key {
			case "eth.cl.fork_digest":
				rec.forkDigest = kv.Value.AsString()
			case "eth.cl.subscription_seq":
				rec.seq = kv.Value.AsInt64()
			case "eth.cl.operation":
				rec.op = kv.Value.AsString()
			case "eth.cl.subnets":
				for _, v := range kv.Value.AsSlice() {
					rec.subnets = append(rec.subnets, v.AsInt64())
				}
			case "eth.cl.observed":
				for _, f := range kv.Value.AsMap() {
					if f.Key == "mono_ns" {
						var n int64
						for _, ch := range f.Value.AsString() {
							n = n*10 + int64(ch-'0')
						}
						rec.observedNs = n
					}
				}
			}
			return true
		})
		e.records = append(e.records, rec)
	}
	return nil
}

func (*subEventExporter) Shutdown(context.Context) error   { return nil }
func (*subEventExporter) ForceFlush(context.Context) error { return nil }

func TestTopicSubscriptionsPreMutationSnapshotAndOrdering(t *testing.T) {
	for _, name := range []string{"PROTOCOL", "ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
		t.Setenv("OTEL_EXPORTER_OTLP_LOGS_"+name, "")
		t.Setenv("OTEL_EXPORTER_OTLP_"+name, "")
	}
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-sub")
	exporter := &subEventExporter{}
	em, err := telemetry.New(context.Background(), telemetry.Config{Events: telemetry.FamilyCLAttestation, Exporter: exporter})
	require.NoError(t, err)
	defer func() { _ = em.Shutdown(context.Background()) }()
	att := telemetry.NewCLAttestation(em, telemetry.CLAttestationConfig{
		Chain:         telemetry.Chain{SlotDuration: 12 * time.Second},
		SlotsPerEpoch: 32,
	})

	subscriptions, ps, _ := newStrictTopicSubscriptions(t)
	topicA := "/eth2/abcd1234/beacon_attestation_3/ssz_snappy"
	handleA, err := ps.Join(topicA)
	require.NoError(t, err)
	require.NoError(t, subscriptions.Add(topicA, handleA, nil))

	topicB := "/eth2/deadbeef/beacon_attestation_5/ssz_snappy"
	handleB, err := ps.Join(topicB)
	require.NoError(t, err)
	subB, err := handleB.Subscribe()
	require.NoError(t, err)
	subscriptions.subs[topicB] = &TopicSubscription{
		topic:  handleB,
		sub:    subB,
		expiry: time.Now().Add(time.Hour),
	}

	subscriptions.SetAttestationTelemetry(att)

	// First subscribe on digest abcd1234 must snapshot [] then subscribe [3].
	require.NoError(t, subscriptions.SubscribeWithExpiry(topicA, time.Now().Add(time.Hour)))
	// First unsubscribe on digest deadbeef must snapshot [5] then unsubscribe [5].
	require.NoError(t, subscriptions.Unsubscribe(topicB))

	// Concurrent subscribe/unsubscribe toggles on topicA must emit strictly ordered seq and observed times.
	const iterations = 40
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range iterations {
			_ = subscriptions.SubscribeWithExpiry(topicA, time.Now().Add(time.Hour))
		}
	}()
	go func() {
		defer wg.Done()
		for range iterations {
			_ = subscriptions.Unsubscribe(topicA)
		}
	}()
	wg.Wait()

	require.NoError(t, em.Flush(context.Background()))
	exporter.mu.Lock()
	recs := append([]subEventRecord(nil), exporter.records...)
	exporter.mu.Unlock()

	var recsA, recsB []subEventRecord
	for _, r := range recs {
		switch r.forkDigest {
		case "0xabcd1234":
			recsA = append(recsA, r)
		case "0xdeadbeef":
			recsB = append(recsB, r)
		}
	}

	require.GreaterOrEqual(t, len(recsA), 2)
	require.Equal(t, "snapshot", recsA[0].op)
	require.Empty(t, recsA[0].subnets, "initial snapshot before first subscribe must be empty")
	require.Equal(t, "subscribe", recsA[1].op)
	require.Equal(t, []int64{3}, recsA[1].subnets)

	require.Len(t, recsB, 2)
	require.Equal(t, "snapshot", recsB[0].op)
	require.Equal(t, []int64{5}, recsB[0].subnets, "initial snapshot before first unsubscribe must contain subnet 5")
	require.Equal(t, "unsubscribe", recsB[1].op)
	require.Equal(t, []int64{5}, recsB[1].subnets)

	var subscribed bool
	for i, r := range recsA {
		require.Equal(t, int64(i), r.seq, "seq must be contiguous")
		if i > 0 {
			require.GreaterOrEqual(t, r.observedNs, recsA[i-1].observedNs, "observed must be non-decreasing")
		}
		switch r.op {
		case "snapshot":
			subscribed = len(r.subnets) > 0
		case "subscribe":
			require.False(t, subscribed, "duplicate subscribe at seq %d", r.seq)
			subscribed = true
		case "unsubscribe":
			require.True(t, subscribed, "duplicate unsubscribe at seq %d", r.seq)
			subscribed = false
		}
	}
	require.Equal(t, subscriptions.Get(topicA).sub != nil, subscribed)
}
