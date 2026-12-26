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

type versionBound struct {
	begin, end clparams.StateVersion
}

func (b versionBound) apply(s *GossipService) {
	if b.begin != 0 {
		s.beginVersion = b.begin
	}
	if b.end != 0 {
		s.endVersion = b.end
	}
}

// WithBeginVersion limits the service to the fork digests from begin on.
func WithBeginVersion(begin clparams.StateVersion) ServiceOption {
	return versionBound{begin: begin}
}

// WithEndVersion limits the service to forks before end: both its messages and its subscriptions.
func WithEndVersion(end clparams.StateVersion) ServiceOption {
	return versionBound{end: end}
}

type topicFilter func(name string, version clparams.StateVersion) bool

func (f topicFilter) apply(s *GossipService) {
	s.topicFilter = f
}

// WithTopicFilter limits which topic names of the service are joined at each fork.
func WithTopicFilter(filter func(name string, version clparams.StateVersion) bool) ServiceOption {
	return topicFilter(filter)
}

type GossipService struct {
	Service    serviceintf.Service[any]
	conditions []ConditionFunc
	names      []string
	validator  pubsub.ValidatorEx
	// beginVersion only limits which fork digests are joined: a message on a joined digest that arrives just
	// before its fork must reach the service, which applies the clock disparity allowance.
	beginVersion clparams.StateVersion
	// endVersion is zero when the service has no end.
	endVersion clparams.StateVersion
	// topicFilter, like beginVersion, only limits which topics are joined.
	topicFilter topicFilter
}

func (s *GossipService) hasTopic(name string, version clparams.StateVersion) bool {
	return s.topicFilter == nil || s.topicFilter(name, version)
}

func (s *GossipService) inVersionRange(version clparams.StateVersion) bool {
	return version >= s.beginVersion && (s.endVersion == 0 || version < s.endVersion)
}

func (s *GossipService) SatisfiesConditions(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
	if s.endVersion != 0 && curVersion >= s.endVersion {
		return false
	}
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
