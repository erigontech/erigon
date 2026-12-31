package gossip

import (
	"context"
	"errors"
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"

	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/common/log/v3"
)

var ErrExpiryInThePast = errors.New("expiry is in the past")

type TopicSubscription struct {
	topic     *pubsub.Topic
	sub       *pubsub.Subscription
	expiry    time.Time
	validator pubsub.ValidatorEx
	partial   bool // the topic handle requests partial messages
}

type TopicSubscriptions struct {
	p2p   p2p.P2PManager
	subs  map[string]*TopicSubscription
	mutex sync.RWMutex
	// wantsPartial, when set, reports whether a topic that is about to be subscribed should request partial messages.
	wantsPartial func(topic string) bool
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
	t.mutex.RLock()
	defer t.mutex.RUnlock()

	subnets := make(map[int]struct{})
	for topic, subscription := range t.subs {
		if subscription.sub == nil {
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
	defer t.mutex.Unlock()
	sub, ok := t.subs[topic]
	if !ok {
		return errors.New("topic not found")
	}
	if sub.sub != nil {
		sub.sub.Cancel()
		sub.sub = nil
		t.clearENRSyncNetsIfUnused(topic)
	}
	sub.topic.Close()
	sub.topic = nil
	_ = t.p2p.Pubsub().UnregisterTopicValidator(topic)
	delete(t.subs, topic)
	return nil
}

func (t *TopicSubscriptions) Unsubscribe(topic string) error {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	sub, ok := t.subs[topic]
	if !ok {
		return errors.New("topic not found")
	}
	if sub.sub != nil {
		sub.sub.Cancel()
		sub.sub = nil
		t.clearENRSyncNetsIfUnused(topic)
	}
	sub.expiry = time.Unix(0, 0) // reset
	return nil
}

func (t *TopicSubscriptions) SubscribeWithExpiry(topic string, expiry time.Time) error {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	sub, ok := t.subs[topic]
	if !ok {
		return errors.New("topic not found")
	}

	if time.Now().After(expiry) {
		return ErrExpiryInThePast
	}

	if sub.sub == nil {
		if !sub.partial && t.wantsPartial != nil && t.wantsPartial(topic) {
			if err := t.rejoinPartial(topic, sub); err != nil {
				return err
			}
		}
		// Messages are handled in the topic validator and the subscription is never read.
		s, err := sub.topic.Subscribe(pubsub.WithMessageFilter(func(*pubsub.Message) bool { return false }))
		if err != nil {
			return err
		}
		log.Debug("[GossipManager] Subscribed to topic", "topic", topic, "expiration", expiry)
		sub.sub = s

		name := gossip.ExtractTopicName(topic)
		if gossip.IsTopicSyncCommittee(name) {
			t.p2p.UpdateENRSyncNets(extractSubnetIndexByGossipTopic(name), true)
		}
	}
	if expiry.After(sub.expiry) {
		sub.expiry = expiry
	}
	return nil
}

// rejoinPartial replaces the handle of a topic without a subscription. Pubsub takes the option only when it joins a topic.
func (t *TopicSubscriptions) rejoinPartial(topic string, sub *TopicSubscription) error {
	if err := sub.topic.Close(); err != nil {
		return err
	}
	handle, err := t.p2p.Pubsub().Join(topic, pubsub.RequestPartialMessages())
	if err != nil {
		return err // the next subscription tries again
	}
	sub.topic, sub.partial = handle, true
	return nil
}

// publish takes a handle from GetTopic. If rejoinPartial replaced the handle meanwhile, it uses the new one.
func (t *TopicSubscriptions) publish(ctx context.Context, handle *pubsub.Topic, data []byte) error {
	err := handle.Publish(ctx, data)
	if errors.Is(err, pubsub.ErrTopicClosed) {
		if replaced := t.GetTopic(handle.String()); replaced != nil {
			return replaced.Publish(ctx, data)
		}
	}
	return err
}

func (t *TopicSubscriptions) setWantsPartial(wantsPartial func(topic string) bool) {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	t.wantsPartial = wantsPartial
}

func (t *TopicSubscriptions) isPartial(topic string) bool {
	t.mutex.RLock()
	defer t.mutex.RUnlock()
	sub := t.subs[topic]
	return sub != nil && sub.partial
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
	defer t.mutex.Unlock()

	now := time.Now()
	for _, sub := range t.subs {
		if now.After(sub.expiry) && sub.sub != nil {
			sub.sub.Cancel()
			sub.sub = nil
			topic := sub.topic.String()
			t.clearENRSyncNetsIfUnused(topic)
		}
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
