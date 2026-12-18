package gossip

import (
	"context"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	serviceintf "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

func RegisterGossipService[T any](gm *GossipManager, service serviceintf.Service[T], opts ...ServiceOption) (subscribed, expired int) {
	gossipSrv := GossipService{Service: wrapService(service)}
	for _, opt := range opts {
		opt.apply(&gossipSrv)
	}
	subscribed, expired, err := gm.register(gossipSrv)
	if err != nil {
		panic(err)
	}
	return
}

type ConditionFunc func(peer.ID, *pubsub.Message, clparams.StateVersion) bool

// ServiceOption configures a registered GossipService.
type ServiceOption interface {
	apply(*GossipService)
}

func (c ConditionFunc) apply(s *GossipService) {
	s.conditions = append(s.conditions, c)
}

// topicFilter reports whether the service has the topic name at the fork version.
type topicFilter func(name string, version clparams.StateVersion) bool

func (f topicFilter) apply(s *GossipService) {
	s.topicFilters = append(s.topicFilters, f)
}

// WithBeginVersion limits the service to forks from begin on.
func WithBeginVersion(begin clparams.StateVersion) ServiceOption {
	return topicFilter(func(_ string, version clparams.StateVersion) bool { return version >= begin })
}

// WithEndVersion limits the service to forks before end.
func WithEndVersion(end clparams.StateVersion) ServiceOption {
	return topicFilter(func(_ string, version clparams.StateVersion) bool { return version < end })
}

// WithTopicFilter limits the topic names of the service per fork.
func WithTopicFilter(filter func(name string, version clparams.StateVersion) bool) ServiceOption {
	return topicFilter(filter)
}

type GossipService struct {
	Service      serviceintf.Service[any]
	conditions   []ConditionFunc
	topicFilters []topicFilter
	names        []string
	validator    pubsub.ValidatorEx
}

func (s *GossipService) hasTopic(name string, version clparams.StateVersion) bool {
	for _, filter := range s.topicFilters {
		if !filter(name, version) {
			return false
		}
	}
	return true
}

func (s *GossipService) SatisfiesConditions(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
	for _, condition := range s.conditions {
		if !condition(pid, msg, curVersion) {
			return false
		}
	}
	return true
}

// wrapService wraps a service to return an any type service
func wrapService[T any](service serviceintf.Service[T]) serviceintf.Service[any] {
	return &serviceWrapper[T]{service: service}
}

type serviceWrapper[T any] struct {
	service serviceintf.Service[T]
}

func (w *serviceWrapper[T]) Names() []string {
	return w.service.Names()
}

func (w *serviceWrapper[T]) DecodeGossipMessage(pid peer.ID, data []byte, version clparams.StateVersion) (any, error) {
	return w.service.DecodeGossipMessage(pid, data, version)
}

func (w *serviceWrapper[T]) ProcessMessage(ctx context.Context, subnet *uint64, msg any) error {
	if typedMsg, ok := msg.(T); ok {
		return w.service.ProcessMessage(ctx, subnet, typedMsg)
	}
	return fmt.Errorf("unexpected message type: %T", msg)
}
