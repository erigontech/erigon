package gossip

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"

	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

var ErrExpiryInThePast = errors.New("expiry is in the past")

type TopicSubscription struct {
	topic     *pubsub.Topic
	sub       *pubsub.Subscription
	expiry    time.Time
	validator pubsub.ValidatorEx
}

type TopicSubscriptions struct {
	p2p          p2p.P2PManager
	subs         map[string]*TopicSubscription
	attTelemetry *telemetry.CLAttestation
	mutex        sync.RWMutex
}

func (t *TopicSubscriptions) SetAttestationTelemetry(att *telemetry.CLAttestation) {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	t.attTelemetry = att
}

func attestationTopicIdentity(topic string) (common.Bytes4, uint64, bool) {
	parts := strings.Split(topic, "/")
	if len(parts) < 4 {
		return common.Bytes4{}, 0, false
	}
	name := gossip.ExtractTopicName(topic)
	if !gossip.IsTopicBeaconAttestation(name) {
		return common.Bytes4{}, 0, false
	}
	subnet := extractSubnetIndexByGossipTopic(name)
	if subnet < 0 {
		return common.Bytes4{}, 0, false
	}
	digestBytes, err := hex.DecodeString(parts[2])
	if err != nil || len(digestBytes) != 4 {
		return common.Bytes4{}, 0, false
	}
	var digest common.Bytes4
	copy(digest[:], digestBytes)
	return digest, uint64(subnet), true
}

func (t *TopicSubscriptions) attestationSnapshotLocked(digest common.Bytes4) []uint64 {
	prefix := fmt.Sprintf("/eth2/%x/", digest)
	var subnets []uint64
	for topic, subscription := range t.subs {
		if subscription.sub == nil || !strings.HasPrefix(topic, prefix) {
			continue
		}
		name := gossip.ExtractTopicName(topic)
		if !gossip.IsTopicBeaconAttestation(name) {
			continue
		}
		if subnet := extractSubnetIndexByGossipTopic(name); subnet >= 0 {
			subnets = append(subnets, uint64(subnet))
		}
	}
	return subnets
}

func (t *TopicSubscriptions) takeAttestationSubLocked(topic string, subscribed bool) func() {
	if t.attTelemetry == nil {
		return nil
	}
	digest, subnet, ok := attestationTopicIdentity(topic)
	if !ok {
		return nil
	}
	att := t.attTelemetry
	snapshot := t.attestationSnapshotLocked(digest)
	return func() {
		att.ObserveSubscriptionChange(digest, subnet, subscribed, snapshot)
	}
}

func NewTopicSubscriptions(ctx context.Context, p2p p2p.P2PManager) *TopicSubscriptions {
	s := &TopicSubscriptions{
		p2p:   p2p,
		subs:  make(map[string]*TopicSubscription),
		mutex: sync.RWMutex{},
	}
	go s.expireCheck(ctx)
	return s
}

func (t *TopicSubscriptions) AllTopics() []string {
	t.mutex.RLock()
	defer t.mutex.RUnlock()
	topics := make([]string, 0, len(t.subs))
	for topic := range t.subs {
		topics = append(topics, topic)
	}
	return topics
}

func (t *TopicSubscriptions) subscribedAttestationSubnetCount() uint64 {
	return t.subscribedAttestationSubnetCountForPrefix("")
}

func (t *TopicSubscriptions) subscribedAttestationSubnetCountForDigest(digest common.Bytes4) uint64 {
	return t.subscribedAttestationSubnetCountForPrefix(fmt.Sprintf("/eth2/%x/", digest))
}

func (t *TopicSubscriptions) subscribedAttestationSubnetCountForPrefix(prefix string) uint64 {
	t.mutex.RLock()
	defer t.mutex.RUnlock()

	subnets := make(map[int]struct{})
	for topic, subscription := range t.subs {
		if subscription.sub == nil || (prefix != "" && !strings.HasPrefix(topic, prefix)) {
			continue
		}
		name := gossip.ExtractTopicName(topic)
		if !gossip.IsTopicBeaconAttestation(name) {
			continue
		}
		subnet := extractSubnetIndexByGossipTopic(name)
		if subnet >= 0 {
			subnets[subnet] = struct{}{}
		}
	}
	return uint64(len(subnets))
}

func (t *TopicSubscriptions) Get(topic string) *TopicSubscription {
	t.mutex.RLock()
	defer t.mutex.RUnlock()
	sub := t.subs[topic]
	if sub == nil {
		return nil
	}
	result := *sub
	return &result
}

func (t *TopicSubscriptions) GetTopic(topic string) *pubsub.Topic {
	t.mutex.RLock()
	defer t.mutex.RUnlock()
	sub := t.subs[topic]
	if sub == nil {
		return nil
	}
	return sub.topic
}

func (t *TopicSubscriptions) Add(topic string, topicHandle *pubsub.Topic, validator pubsub.ValidatorEx) error {
	t.mutex.Lock()
	defer t.mutex.Unlock()

	if _, ok := t.subs[topic]; ok {
		return errors.New("topic already exists")
	}
	t.subs[topic] = &TopicSubscription{
		topic:     topicHandle,
		sub:       nil,
		validator: validator,
		expiry:    time.Unix(0, 0),
	}
	return nil
}

func (t *TopicSubscriptions) Remove(topic string) error {
	t.mutex.Lock()
	sub, ok := t.subs[topic]
	if !ok {
		t.mutex.Unlock()
		return errors.New("topic not found")
	}
	var notify func()
	if sub.sub != nil {
		sub.sub.Cancel()
		sub.sub = nil
		t.clearENRSyncNetsIfUnused(topic)
		notify = t.takeAttestationSubLocked(topic, false)
	}
	sub.topic.Close()
	sub.topic = nil
	_ = t.p2p.Pubsub().UnregisterTopicValidator(topic)
	delete(t.subs, topic)
	t.mutex.Unlock()
	if notify != nil {
		notify()
	}
	return nil
}

func (t *TopicSubscriptions) Unsubscribe(topic string) error {
	t.mutex.Lock()
	sub, ok := t.subs[topic]
	if !ok {
		t.mutex.Unlock()
		return errors.New("topic not found")
	}
	var notify func()
	if sub.sub != nil {
		sub.sub.Cancel()
		sub.sub = nil
		t.clearENRSyncNetsIfUnused(topic)
		notify = t.takeAttestationSubLocked(topic, false)
	}
	sub.expiry = time.Unix(0, 0) // reset
	t.mutex.Unlock()
	if notify != nil {
		notify()
	}
	return nil
}

func (t *TopicSubscriptions) SubscribeWithExpiry(topic string, expiry time.Time) error {
	t.mutex.Lock()
	sub, ok := t.subs[topic]
	if !ok {
		t.mutex.Unlock()
		return errors.New("topic not found")
	}

	if time.Now().After(expiry) {
		t.mutex.Unlock()
		return ErrExpiryInThePast
	}

	var notify func()
	if sub.sub == nil {
		// subscribe the topic
		s, err := sub.topic.Subscribe()
		if err != nil {
			t.mutex.Unlock()
			return err
		}
		log.Debug("[GossipManager] Subscribed to topic", "topic", topic, "expiration", expiry)
		sub.sub = s

		name := gossip.ExtractTopicName(topic)
		if gossip.IsTopicSyncCommittee(name) {
			t.p2p.UpdateENRSyncNets(extractSubnetIndexByGossipTopic(name), true)
		}
		notify = t.takeAttestationSubLocked(topic, true)
	}
	if expiry.After(sub.expiry) {
		sub.expiry = expiry
	}
	t.mutex.Unlock()
	if notify != nil {
		notify()
	}
	return nil
}

func (t *TopicSubscriptions) expireCheck(ctx context.Context) {
	ticker := time.NewTicker(12 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			t.checkExpiredSubscriptions()
		}
	}
}

func (t *TopicSubscriptions) checkExpiredSubscriptions() {
	t.mutex.Lock()
	now := time.Now()
	var notifies []func()
	for _, sub := range t.subs {
		if now.After(sub.expiry) && sub.sub != nil {
			sub.sub.Cancel()
			sub.sub = nil
			topic := sub.topic.String()
			t.clearENRSyncNetsIfUnused(topic)
			if notify := t.takeAttestationSubLocked(topic, false); notify != nil {
				notifies = append(notifies, notify)
			}
		}
	}
	t.mutex.Unlock()
	for _, notify := range notifies {
		notify()
	}
}

func (t *TopicSubscriptions) clearENRSyncNetsIfUnused(topic string) {
	name := gossip.ExtractTopicName(topic)
	if !gossip.IsTopicSyncCommittee(name) {
		return
	}
	for registeredTopic, subscription := range t.subs {
		if subscription.sub != nil && gossip.ExtractTopicName(registeredTopic) == name {
			return
		}
	}
	t.p2p.UpdateENRSyncNets(extractSubnetIndexByGossipTopic(name), false)
}
