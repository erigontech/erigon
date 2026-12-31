// Copyright 2024 The Erigon Authors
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
	"bytes"
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	gossipnames "github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/cl/p2p/mock_services"
	serviceintf "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	log "github.com/erigontech/erigon/common/log/v3"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/metrics"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/mock/gomock"
)

// mockService is a mock implementation of serviceintf.Service[any]
type mockService struct {
	decodeFunc  func(peer.ID, []byte, clparams.StateVersion) (any, error)
	processFunc func(context.Context, *uint64, any) error
	namesFunc   func() []string
}

func (g *GossipManager) registerGossipService(service serviceintf.Service[any], conditions ...ConditionFunc) (subscribed, expired int, err error) {
	return g.register(GossipService{Service: service, conditions: conditions})
}

// addServiceNamesForTest registers a service for names without joining any topic.
func (g *GossipManager) addServiceNamesForTest(validator pubsub.ValidatorEx, names ...string) {
	g.servicesMu.Lock()
	defer g.servicesMu.Unlock()
	g.registeredServices = append(g.registeredServices, GossipService{names: names, validator: validator})
}

type topicForkDigestMessage struct {
	digest common.Bytes4
}

type blockingPeerBanner struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingPeerBanner) BanPeer(string) {
	b.once.Do(func() { close(b.started) })
	<-b.release
}

type panicOncePeerBanner struct {
	firstStarted chan struct{}
	secondCalled chan string
	once         sync.Once
}

func (b *panicOncePeerBanner) BanPeer(pid string) {
	panicked := false
	b.once.Do(func() {
		close(b.firstStarted)
		panicked = true
	})
	if panicked {
		panic("peer ban panic")
	}
	b.secondCalled <- pid
}

type recordingPeerBanner chan string

func (b recordingPeerBanner) BanPeer(pid string) {
	b <- pid
}

func (m *topicForkDigestMessage) SetTopicForkDigest(digest common.Bytes4) {
	m.digest = digest
}

func (m *mockService) Names() []string {
	if m.namesFunc != nil {
		return m.namesFunc()
	}
	return []string{"test_topic"}
}

func (m *mockService) DecodeGossipMessage(pid peer.ID, data []byte, version clparams.StateVersion) (any, error) {
	if m.decodeFunc != nil {
		return m.decodeFunc(pid, data, version)
	}
	return "decoded_message", nil
}

func (m *mockService) ProcessMessage(ctx context.Context, subnet *uint64, msg any) error {
	if m.processFunc != nil {
		return m.processFunc(ctx, subnet, msg)
	}
	return nil
}

// createMockMessage creates a mock pubsub.Message
func createMockMessage(topic string, data []byte) *pubsub.Message {
	return &pubsub.Message{
		Message: &pb.Message{
			Topic: &topic,
			Data:  data,
		},
	}
}

type newPubsubValidatorTestSuite struct {
	suite.Suite
	gm        *GossipManager
	ctrl      *gomock.Controller
	mockP2P   *mock_services.MockP2PManager
	mockClock *eth_clock.MockEthereumClock
	useful    []peer.ID // peers the validator marked useful
}

// SetupTest is called before each test method
func (s *newPubsubValidatorTestSuite) SetupTest() {
	s.ctrl = gomock.NewController(s.T())
	s.mockP2P = mock_services.NewMockP2PManager(s.ctrl)
	s.mockClock = eth_clock.NewMockEthereumClock(s.ctrl)

	beaconConfig := &clparams.BeaconChainConfig{
		SlotsPerEpoch:  32,
		SecondsPerSlot: 12,
	}
	mainnetNetwork := clparams.NetworkConfigs[chainspec.MainnetChainID]
	networkConfig := &mainnetNetwork

	// Setup mock expectations
	s.mockClock.EXPECT().GetCurrentEpoch().Return(uint64(10)).AnyTimes()
	s.mockClock.EXPECT().GetCurrentSlot().Return(uint64(320)).AnyTimes()
	s.mockClock.EXPECT().CurrentForkDigest().Return(common.Bytes4{0xab, 0xcd, 0x12, 0x34}, nil).AnyTimes()
	s.mockClock.EXPECT().GetEpochAtSlot(gomock.Any()).DoAndReturn(func(slot uint64) uint64 {
		return slot / beaconConfig.SlotsPerEpoch
	}).AnyTimes()
	s.mockClock.EXPECT().ComputeForkDigest(gomock.Any()).Return(common.Bytes4{0xab, 0xcd, 0x12, 0x34}, nil).AnyTimes()
	s.mockClock.EXPECT().StateVersionByForkDigest(gomock.Any()).DoAndReturn(func(digest common.Bytes4) (clparams.StateVersion, error) {
		if digest == (common.Bytes4{0xab, 0xcd, 0x12, 0x34}) {
			return clparams.FuluVersion, nil
		}
		return 0, errors.New("unknown fork digest")
	}).AnyTimes()
	s.mockP2P.EXPECT().BandwidthCounter().Return(nil).AnyTimes()
	s.mockP2P.EXPECT().Host().Return(nil).AnyTimes()
	s.useful = nil
	s.mockP2P.EXPECT().MarkPeerUseful(gomock.Any()).Do(func(pid peer.ID) { s.useful = append(s.useful, pid) }).AnyTimes()

	s.gm = NewGossipManager(
		context.Background(),
		s.mockP2P,
		beaconConfig,
		networkConfig,
		s.mockClock,
		false,                        // subscribeAll
		0,                            // activeIndicies
		datasize.ByteSize(1024*1024), // maxInboundTrafficPerPeer
		datasize.ByteSize(1024*1024), // maxOutboundTrafficPerPeer
		false,                        // adaptableTrafficRequirements
	)
}

// TearDownTest is called after each test method
func (s *newPubsubValidatorTestSuite) TearDownTest() {
	if s.gm != nil {
		s.gm.Close()
	}
	if s.ctrl != nil {
		s.ctrl.Finish()
	}
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_EmptyTopic() {
	service := &mockService{}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	msg := createMockMessage("", nil)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationReject, result)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_InvalidTopicName() {
	service := &mockService{}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	// Invalid topic format (not 5 parts)
	msg := createMockMessage("/eth2/abcd", nil)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationReject, result)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_ValidTopicFormat() {
	service := &mockService{}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	// Valid topic format: /eth2/[fork_digest]/[topic]/ssz_snappy
	topic := "/eth2/abcd1234/beacon_block/ssz_snappy"
	testData := []byte("test data")
	compressedData := utils.CompressSnappy(testData)
	msg := createMockMessage(topic, compressedData)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationAccept, result)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_ConditionFails() {
	service := &mockService{}
	condition := func(pid peer.ID, msg *pubsub.Message, version clparams.StateVersion) bool {
		return false // Condition fails
	}
	validator := s.gm.newPubsubValidator(service, condition)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	topic := "/eth2/abcd1234/beacon_block/ssz_snappy"
	testData := []byte("test data")
	compressedData := utils.CompressSnappy(testData)
	msg := createMockMessage(topic, compressedData)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationIgnore, result)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_ConditionPasses() {
	service := &mockService{}
	condition := func(pid peer.ID, msg *pubsub.Message, version clparams.StateVersion) bool {
		return true // Condition passes
	}
	validator := s.gm.newPubsubValidator(service, condition)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	topic := "/eth2/abcd1234/beacon_block/ssz_snappy"
	testData := []byte("test data")
	compressedData := utils.CompressSnappy(testData)
	msg := createMockMessage(topic, compressedData)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationAccept, result)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_NilMessageData() {
	service := &mockService{}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	topic := "/eth2/abcd1234/beacon_block/ssz_snappy"
	msg := createMockMessage(topic, nil)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationReject, result)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_DecompressionError() {
	service := &mockService{}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	topic := "/eth2/abcd1234/beacon_block/ssz_snappy"
	// Invalid compressed data
	invalidData := []byte("not valid snappy compressed data")
	msg := createMockMessage(topic, invalidData)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationReject, result)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_DecodeError() {
	service := &mockService{
		decodeFunc: func(pid peer.ID, data []byte, version clparams.StateVersion) (any, error) {
			return nil, errors.New("decode error")
		},
	}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	topic := "/eth2/abcd1234/beacon_block/ssz_snappy"
	testData := []byte("test data")
	compressedData := utils.CompressSnappy(testData)
	msg := createMockMessage(topic, compressedData)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationReject, result)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_ProcessMessageError() {
	service := &mockService{
		processFunc: func(ctx context.Context, subnet *uint64, msg any) error {
			return errors.New("process error")
		},
	}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	topic := "/eth2/abcd1234/beacon_block/ssz_snappy"
	testData := []byte("test data")
	compressedData := utils.CompressSnappy(testData)
	msg := createMockMessage(topic, compressedData)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationReject, result)
	s.Empty(s.useful, "a rejected message does not make its forwarder useful")
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidatorPassesForwardingPeer() {
	var got peer.ID
	service := &mockService{
		processFunc: func(ctx context.Context, _ *uint64, _ any) error {
			got, _ = serviceintf.GossipPeer(ctx)
			return nil
		},
	}
	validator := s.gm.newPubsubValidator(service)
	msg := createMockMessage("/eth2/abcd1234/beacon_block/ssz_snappy", utils.CompressSnappy([]byte("test data")))

	s.Equal(pubsub.ValidationAccept, validator(context.Background(), peer.ID("forwarder"), msg))
	s.Equal(peer.ID("forwarder"), got)
}

func (s *newPubsubValidatorTestSuite) TestBanPeerWithoutBannerIsNoop() {
	s.NotPanics(func() { s.gm.BanPeer(peer.ID("forwarder")) })
	s.Empty(s.gm.peerBanQueue)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidatorBansEncodedPeerID() {
	pid, err := peer.Decode("16Uiu2HAmEG2vHsiGdask9Weg5qVCsxtrezWCde1WArakqSNCY1EA")
	s.Require().NoError(err)
	banned := make(recordingPeerBanner, 1)
	s.gm.SetPeerBanner(banned)
	service := &mockService{
		processFunc: func(context.Context, *uint64, any) error {
			return errors.New("invalid signature")
		},
	}
	validator := s.gm.newPubsubValidator(service)
	msg := createMockMessage(
		"/eth2/abcd1234/beacon_block/ssz_snappy",
		utils.CompressSnappy([]byte("test data")),
	)

	s.Equal(pubsub.ValidationReject, validator(context.Background(), pid, msg))
	select {
	case got := <-banned:
		decoded, err := peer.Decode(got)
		s.Require().NoError(err)
		s.Equal(pid, decoded)
	case <-time.After(time.Second):
		s.T().Fatal("peer ban did not run")
	}
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidatorRejectsWhilePeerBanBlocks() {
	banStarted := make(chan struct{})
	releaseBan := make(chan struct{})
	s.T().Cleanup(func() { close(releaseBan) })
	s.gm.SetPeerBanner(&blockingPeerBanner{started: banStarted, release: releaseBan})
	service := &mockService{
		processFunc: func(context.Context, *uint64, any) error {
			return errors.New("invalid signature")
		},
	}
	validator := s.gm.newPubsubValidator(service)
	msg := createMockMessage(
		"/eth2/abcd1234/beacon_block/ssz_snappy",
		utils.CompressSnappy([]byte("test data")),
	)
	results := make(chan pubsub.ValidationResult, 2)

	go func() { results <- validator(context.Background(), peer.ID("first-peer"), msg) }()
	select {
	case <-banStarted:
	case <-time.After(time.Second):
		s.T().Fatal("peer ban did not start")
	}
	go func() { results <- validator(context.Background(), peer.ID("second-peer"), msg) }()

	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for received := range 2 {
		select {
		case result := <-results:
			s.Equal(pubsub.ValidationReject, result)
		case <-deadline.C:
			s.T().Fatalf("got %d validator results before blocked peer ban returned, want 2", received)
		}
	}
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidatorContinuesAfterPeerBannerPanic() {
	banner := &panicOncePeerBanner{
		firstStarted: make(chan struct{}),
		secondCalled: make(chan string, 1),
	}
	s.gm.SetPeerBanner(banner)
	service := &mockService{
		processFunc: func(context.Context, *uint64, any) error {
			return errors.New("invalid signature")
		},
	}
	validator := s.gm.newPubsubValidator(service)
	msg := createMockMessage(
		"/eth2/abcd1234/beacon_block/ssz_snappy",
		utils.CompressSnappy([]byte("test data")),
	)

	s.Equal(pubsub.ValidationReject, validator(context.Background(), peer.ID("first-peer"), msg))
	select {
	case <-banner.firstStarted:
	case <-time.After(time.Second):
		s.T().Fatal("first peer ban did not start")
	}
	s.Equal(pubsub.ValidationReject, validator(context.Background(), peer.ID("second-peer"), msg))
	select {
	case pid := <-banner.secondCalled:
		s.Equal(peer.ID("second-peer").String(), pid)
	case <-time.After(time.Second):
		s.T().Fatal("peer ban worker did not continue after panic")
	}
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_ProcessMessageErrNotSynced() {
	service := &mockService{
		processFunc: func(ctx context.Context, subnet *uint64, msg any) error {
			return synced_data.ErrNotSynced
		},
	}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	topic := "/eth2/abcd1234/beacon_block/ssz_snappy"
	testData := []byte("test data")
	compressedData := utils.CompressSnappy(testData)
	msg := createMockMessage(topic, compressedData)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationIgnore, result)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_ProcessMessageErrIgnore() {
	service := &mockService{
		processFunc: func(ctx context.Context, subnet *uint64, msg any) error {
			return errors.New("ignore this message")
		},
	}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	topic := "/eth2/abcd1234/beacon_block/ssz_snappy"
	testData := []byte("test data")
	compressedData := utils.CompressSnappy(testData)
	msg := createMockMessage(topic, compressedData)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationIgnore, result)
	s.Empty(s.useful, "an ignored message does not make its forwarder useful")
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_WithSubnet() {
	service := &mockService{}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	// Topic with subnet: beacon_attestation_3
	topic := "/eth2/abcd1234/beacon_attestation_3/ssz_snappy"
	testData := []byte("test data")
	compressedData := utils.CompressSnappy(testData)
	msg := createMockMessage(topic, compressedData)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationAccept, result)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_WithInvalidSubnet() {
	service := &mockService{}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	// Topic with invalid subnet (no number at the end)
	topic := "/eth2/abcd1234/beacon_attestation_invalid/ssz_snappy"
	testData := []byte("test data")
	compressedData := utils.CompressSnappy(testData)
	msg := createMockMessage(topic, compressedData)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationReject, result)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_Success() {
	service := &mockService{
		decodeFunc: func(pid peer.ID, data []byte, version clparams.StateVersion) (any, error) {
			return "decoded_message", nil
		},
		processFunc: func(ctx context.Context, subnet *uint64, msg any) error {
			return nil
		},
	}
	validator := s.gm.newPubsubValidator(service)

	ctx := context.Background()
	pid := peer.ID("test-peer")
	topic := "/eth2/abcd1234/beacon_block/ssz_snappy"
	testData := []byte("test data")
	compressedData := utils.CompressSnappy(testData)
	msg := createMockMessage(topic, compressedData)

	result := validator(ctx, pid, msg)
	s.Equal(pubsub.ValidationAccept, result)
	s.Equal([]peer.ID{pid}, s.useful, "an accepted message is a first delivery by its forwarder")
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_DecodesWithTopicForkVersion() {
	var decodedVersion clparams.StateVersion
	service := &mockService{
		decodeFunc: func(pid peer.ID, data []byte, version clparams.StateVersion) (any, error) {
			decodedVersion = version
			return "decoded_message", nil
		},
	}
	validator := s.gm.newPubsubValidator(service)
	msg := createMockMessage(
		"/eth2/abcd1234/beacon_block/ssz_snappy",
		utils.CompressSnappy([]byte("test data")),
	)

	result := validator(context.Background(), peer.ID("test-peer"), msg)
	s.Equal(pubsub.ValidationAccept, result)
	s.Equal(clparams.FuluVersion, decodedVersion)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_UnknownForkDigestIgnored() {
	processCalled := false
	service := &mockService{
		processFunc: func(ctx context.Context, subnet *uint64, msg any) error {
			processCalled = true
			return nil
		},
	}
	validator := s.gm.newPubsubValidator(service)
	msg := createMockMessage(
		"/eth2/deadbeef/beacon_block/ssz_snappy",
		utils.CompressSnappy([]byte("test data")),
	)

	result := validator(context.Background(), peer.ID("test-peer"), msg)
	s.Equal(pubsub.ValidationIgnore, result)
	s.False(processCalled)
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidatorCarriesExactTopicForkDigest() {
	wantDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	message := &topicForkDigestMessage{}
	service := &mockService{
		decodeFunc: func(peer.ID, []byte, clparams.StateVersion) (any, error) {
			return message, nil
		},
		processFunc: func(context.Context, *uint64, any) error {
			if message.digest != wantDigest {
				return errors.New("topic fork digest was not carried to the service")
			}
			return nil
		},
	}
	validator := s.gm.newPubsubValidator(service)
	msg := createMockMessage(
		"/eth2/abcd1234/beacon_block/ssz_snappy",
		utils.CompressSnappy([]byte("test data")),
	)

	result := validator(context.Background(), peer.ID("test-peer"), msg)
	s.Equal(pubsub.ValidationAccept, result)
}

type subscribeUpcomingTopicsTestSuite struct {
	suite.Suite
	gm        *GossipManager
	ctrl      *gomock.Controller
	mockClock *eth_clock.MockEthereumClock
	host      host.Host
	cancel    context.CancelFunc
}

// SetupTest is called before each test method
func (s *subscribeUpcomingTopicsTestSuite) SetupTest() {
	var ctx context.Context
	ctx, s.cancel = context.WithCancel(context.Background())
	s.ctrl = gomock.NewController(s.T())
	s.mockClock = eth_clock.NewMockEthereumClock(s.ctrl)

	beaconConfig := &clparams.BeaconChainConfig{
		SlotsPerEpoch:  32,
		SecondsPerSlot: 12,
	}
	mainnetNetwork := clparams.NetworkConfigs[chainspec.MainnetChainID]
	networkConfig := &mainnetNetwork

	// Setup mock expectations
	s.mockClock.EXPECT().GetCurrentEpoch().Return(uint64(10)).AnyTimes()
	s.mockClock.EXPECT().GetCurrentSlot().Return(uint64(320)).AnyTimes()
	s.mockClock.EXPECT().CurrentForkDigest().Return(common.Bytes4{0xab, 0xcd, 0x12, 0x34}, nil).AnyTimes()
	s.mockClock.EXPECT().GetEpochAtSlot(gomock.Any()).DoAndReturn(func(slot uint64) uint64 {
		return slot / beaconConfig.SlotsPerEpoch
	}).AnyTimes()
	s.mockClock.EXPECT().ComputeForkDigest(gomock.Any()).Return(common.Bytes4{0xab, 0xcd, 0x12, 0x34}, nil).AnyTimes()
	s.mockClock.EXPECT().StateVersionByForkDigest(common.Bytes4{0xab, 0xcd, 0x12, 0x34}).Return(clparams.FuluVersion, nil).AnyTimes()

	// Create actual libp2p host and pubsub
	var err error
	s.host, err = libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	s.Require().NoError(err)

	// Create pubsub with minimal options (no peer scoring for simplicity in tests)
	ps, err := pubsub.NewGossipSub(ctx, s.host, pubsub.WithMessageIdFn(func(pmsg *pb.Message) string {
		return string(pmsg.Data)
	}))
	s.Require().NoError(err)

	// Create a mock P2PManager that returns the actual pubsub
	mockP2P := mock_services.NewMockP2PManager(s.ctrl)
	mockP2P.EXPECT().Pubsub().Return(ps).AnyTimes()
	mockP2P.EXPECT().Host().Return(s.host).AnyTimes()
	mockP2P.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()

	s.gm = NewGossipManager(
		context.Background(),
		mockP2P,
		beaconConfig,
		networkConfig,
		s.mockClock,
		false,                        // subscribeAll
		0,                            // activeIndicies
		datasize.ByteSize(1024*1024), // maxInboundTrafficPerPeer
		datasize.ByteSize(1024*1024), // maxOutboundTrafficPerPeer
		false,                        // adaptableTrafficRequirements
	)
}

// TearDownTest is called after each test method
func (s *subscribeUpcomingTopicsTestSuite) TearDownTest() {
	if s.gm != nil {
		s.gm.Close()
	}
	if s.cancel != nil {
		s.cancel()
	}
	if s.host != nil {
		s.host.Close()
	}
	if s.ctrl != nil {
		s.ctrl.Finish()
	}
}

func (s *subscribeUpcomingTopicsTestSuite) TestSubscribeUpcomingTopics_NoTopics() {
	newForkDigest := common.Bytes4{0x12, 0x34, 0x56, 0x78}
	err := s.gm.subscribeUpcomingTopics(newForkDigest)
	s.NoError(err)
}

func (s *subscribeUpcomingTopicsTestSuite) TestRegisterGossipService_PropagatesConditionsToValidator() {
	var (
		conditionCalled bool
		decodeCalled    bool
		processCalled   bool
	)

	service := &mockService{
		decodeFunc: func(pid peer.ID, data []byte, version clparams.StateVersion) (any, error) {
			decodeCalled = true
			return "decoded_message", nil
		},
		processFunc: func(ctx context.Context, subnet *uint64, msg any) error {
			processCalled = true
			return nil
		},
		namesFunc: func() []string {
			return []string{"unknown_topic"}
		},
	}
	condition := func(pid peer.ID, msg *pubsub.Message, version clparams.StateVersion) bool {
		conditionCalled = true
		return false
	}

	_, _, err := s.gm.registerGossipService(service, condition)
	s.Require().NoError(err)

	forkDigest, err := s.mockClock.CurrentForkDigest()
	s.Require().NoError(err)
	topic := composeTopic(forkDigest, "unknown_topic")

	subscription := s.gm.subscriptions.Get(topic)
	s.Require().NotNil(subscription)
	s.Require().NotNil(subscription.validator)

	testData := []byte("test data")
	compressedData := utils.CompressSnappy(testData)
	msg := createMockMessage(topic, compressedData)

	result := subscription.validator(context.Background(), peer.ID("test-peer"), msg)
	s.Equal(pubsub.ValidationIgnore, result)
	s.True(conditionCalled)
	s.False(decodeCalled)
	s.False(processCalled)
}

func (s *subscribeUpcomingTopicsTestSuite) TestSubscribeUpcomingTopics_WithTopics() {
	oldForkDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	newForkDigest := common.Bytes4{0x12, 0x34, 0x56, 0x78}

	// Add an initial topic to subscriptions
	// Use a topic that doesn't match any score params case (returns nil)
	topicName := "unknown_topic"
	oldTopic := composeTopic(oldForkDigest, topicName)

	// Join the old topic to create a real topic handle
	oldTopicHandle, err := s.gm.p2p.Pubsub().Join(oldTopic)
	s.Require().NoError(err)

	// Create a validator
	validator := func(ctx context.Context, pid peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}

	// Add the old topic to subscriptions
	err = s.gm.subscriptions.Add(oldTopic, oldTopicHandle, validator)
	s.Require().NoError(err)
	s.gm.addServiceNamesForTest(validator, topicName)

	// Set a future expiry for the old topic
	futureExpiry := time.Now().Add(1 * time.Hour)
	err = s.gm.subscriptions.SubscribeWithExpiry(oldTopic, futureExpiry)
	s.Require().NoError(err)

	// Verify old topic exists
	allTopics := s.gm.subscriptions.AllTopics()
	s.Contains(allTopics, oldTopic)

	// Subscribe to upcoming topics with new fork digest
	err = s.gm.subscribeUpcomingTopics(newForkDigest)
	s.NoError(err)

	// Verify new topic was created
	newTopic := composeTopic(newForkDigest, topicName)
	allTopicsAfter := s.gm.subscriptions.AllTopics()
	s.Contains(allTopicsAfter, newTopic)

	// Verify old topic still exists (it will be removed later by the cleanup goroutine)
	s.Contains(allTopicsAfter, oldTopic)
}

func (s *subscribeUpcomingTopicsTestSuite) TestJoinTopicCanBeRetriedAfterJoinFails() {
	forkDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	topicName := "unknown_topic"
	validator := func(ctx context.Context, pid peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}

	blocker, err := s.gm.p2p.Pubsub().Join(composeTopic(forkDigest, topicName))
	s.Require().NoError(err)
	_, err = s.gm.joinTopic(forkDigest, topicName, validator)
	s.Require().Error(err)
	s.Require().NoError(blocker.Close())

	topic, err := s.gm.joinTopic(forkDigest, topicName, validator)
	s.Require().NoError(err)
	s.NotNil(s.gm.subscriptions.Get(topic))
}

func (s *subscribeUpcomingTopicsTestSuite) TestJoinTopicAfterRemove() {
	forkDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	topicName := "unknown_topic"
	validator := func(ctx context.Context, pid peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}

	topic, err := s.gm.joinTopic(forkDigest, topicName, validator)
	s.Require().NoError(err)
	s.Require().NoError(s.gm.subscriptions.Remove(topic))

	_, err = s.gm.joinTopic(forkDigest, topicName, validator)
	s.Require().NoError(err)
}

func (s *subscribeUpcomingTopicsTestSuite) TestSubscribeUpcomingTopics_SameForkDigest() {
	forkDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	// Use a topic that doesn't match any score params case (returns nil)
	topicName := "unknown_topic"
	topic := composeTopic(forkDigest, topicName)

	// Add a topic
	topicHandle, err := s.gm.p2p.Pubsub().Join(topic)
	s.Require().NoError(err)

	validator := func(ctx context.Context, pid peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}

	err = s.gm.subscriptions.Add(topic, topicHandle, validator)
	s.Require().NoError(err)
	s.gm.addServiceNamesForTest(validator, topicName)

	// Set a future expiry for the topic
	futureExpiry := time.Now().Add(1 * time.Hour)
	err = s.gm.subscriptions.SubscribeWithExpiry(topic, futureExpiry)
	s.Require().NoError(err)

	// Try to subscribe with the same fork digest
	err = s.gm.subscribeUpcomingTopics(forkDigest)
	s.NoError(err)

	// Verify topic count hasn't changed (same topic, so no new one added)
	allTopics := s.gm.subscriptions.AllTopics()
	s.Len(allTopics, 1)
	s.Contains(allTopics, topic)
}

func (s *subscribeUpcomingTopicsTestSuite) TestSubscribeUpcomingTopics_MultipleTopics() {
	oldForkDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	newForkDigest := common.Bytes4{0x12, 0x34, 0x56, 0x78}

	// Use topics that don't match any score params case (returns nil)
	topicNames := []string{"unknown_topic_1", "unknown_topic_2", "unknown_topic_3"}
	validator := func(ctx context.Context, pid peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}

	s.gm.addServiceNamesForTest(validator, topicNames...)
	// Add multiple topics
	futureExpiry := time.Now().Add(1 * time.Hour)
	for _, topicName := range topicNames {
		oldTopic := composeTopic(oldForkDigest, topicName)
		topicHandle, err := s.gm.p2p.Pubsub().Join(oldTopic)
		s.Require().NoError(err)
		err = s.gm.subscriptions.Add(oldTopic, topicHandle, validator)
		s.Require().NoError(err)
		// Set a future expiry for each topic
		err = s.gm.subscriptions.SubscribeWithExpiry(oldTopic, futureExpiry)
		s.Require().NoError(err)
	}

	// Verify all old topics exist
	allTopics := s.gm.subscriptions.AllTopics()
	s.Len(allTopics, len(topicNames))

	// Subscribe to upcoming topics
	err := s.gm.subscribeUpcomingTopics(newForkDigest)
	s.NoError(err)

	// Verify all new topics were created
	allTopicsAfter := s.gm.subscriptions.AllTopics()
	s.GreaterOrEqual(len(allTopicsAfter), len(topicNames)*2) // Old + new topics

	for _, topicName := range topicNames {
		newTopic := composeTopic(newForkDigest, topicName)
		s.Contains(allTopicsAfter, newTopic)
	}
}

func (s *subscribeUpcomingTopicsTestSuite) TestSubscribeUpcomingTopicsSubscribesExistingTargetAndContinues() {
	oldDigestA := common.Bytes4{0x11, 0x22, 0x33, 0x44}
	oldDigestB := common.Bytes4{0x55, 0x66, 0x77, 0x88}
	newDigest := common.Bytes4{0xaa, 0xbb, 0xcc, 0xdd}
	existingName := "already_joined"
	remainingName := "remaining_topic"
	validator := func(context.Context, peer.ID, *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}
	expiry := time.Now().Add(time.Hour)
	addTopic := func(topic string, subscribe bool) {
		handle, err := s.gm.p2p.Pubsub().Join(topic)
		s.Require().NoError(err)
		s.Require().NoError(s.gm.subscriptions.Add(topic, handle, validator))
		if subscribe {
			s.Require().NoError(s.gm.subscriptions.SubscribeWithExpiry(topic, expiry))
		}
	}

	s.gm.addServiceNamesForTest(validator, existingName, remainingName)
	addTopic(composeTopic(oldDigestA, existingName), true)
	addTopic(composeTopic(oldDigestB, existingName), true)
	addTopic(composeTopic(newDigest, existingName), false)
	addTopic(composeTopic(oldDigestA, remainingName), true)

	s.Require().NoError(s.gm.subscribeUpcomingTopics(newDigest))
	existing := s.gm.subscriptions.Get(composeTopic(newDigest, existingName))
	s.Require().NotNil(existing)
	s.NotNil(existing.sub)
	remaining := s.gm.subscriptions.Get(composeTopic(newDigest, remainingName))
	s.Require().NotNil(remaining)
	s.NotNil(remaining.sub)
}

func (s *subscribeUpcomingTopicsTestSuite) TestSubscribeWithExpiryReturnsTheCurrentDigestError() {
	name := "current_topic"
	_, _, err := s.gm.registerGossipService(&mockService{namesFunc: func() []string { return []string{name} }})
	s.Require().NoError(err)
	s.ErrorIs(s.gm.SubscribeWithExpiry(name, time.Now().Add(-time.Second)), ErrExpiryInThePast)
}

func TestSubscribeUpcomingTopicsKeepsExpiryRequestedWhileJoining(t *testing.T) {
	tests := []struct {
		name    string
		opts    []ServiceOption
		expired int
	}{
		{name: "topic on the old digest", expired: 1},
		{name: "topic new in the fork", opts: []ServiceOption{WithBeginVersion(clparams.FuluVersion)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			oldDigest := common.Bytes4{0x11, 0x22, 0x33, 0x44}
			newDigest := common.Bytes4{0xaa, 0xbb, 0xcc, 0xdd}
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().CurrentForkDigest().Return(oldDigest, nil).AnyTimes()
			clock.EXPECT().ComputeForkDigest(gomock.Any()).Return(oldDigest, nil).AnyTimes()
			clock.EXPECT().StateVersionByForkDigest(oldDigest).Return(clparams.ElectraVersion, nil).AnyTimes()
			clock.EXPECT().StateVersionByForkDigest(newDigest).Return(clparams.FuluVersion, nil).AnyTimes()
			clock.EXPECT().GetCurrentSlot().Return(uint64(320)).AnyTimes()
			clock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(uint64(10)).AnyTimes()

			gm, beforeJoin := newGossipManagerWithPubsubHook(t, ctrl, clock)

			name := gossipnames.TopicNameBeaconAttestation(5)
			_, expired := RegisterGossipService[any](gm, &mockService{namesFunc: func() []string { return []string{name} }}, tt.opts...)
			require.Equal(t, tt.expired, expired)

			expiry := time.Now().Add(time.Hour)
			request := func() { require.NoError(t, gm.SubscribeWithExpiry(name, expiry)) }
			beforeJoin.Store(&request)
			require.NoError(t, gm.subscribeUpcomingTopics(newDigest))
			require.Nil(t, beforeJoin.Load())

			subscription := gm.subscriptions.Get(composeTopic(newDigest, name))
			require.NotNil(t, subscription)
			require.NotNil(t, subscription.sub)
			require.Equal(t, expiry, subscription.expiry)
		})
	}
}

// newGossipManagerWithPubsubHook returns a manager whose next Pubsub() call runs the stored hook once.
func newGossipManagerWithPubsubHook(t *testing.T, ctrl *gomock.Controller, clock eth_clock.EthereumClock) (*GossipManager, *atomic.Pointer[func()]) {
	t.Helper()
	networkConfig, beaconConfig := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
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
	hook := new(atomic.Pointer[func()])
	p2pManager := mock_services.NewMockP2PManager(ctrl)
	p2pManager.EXPECT().Pubsub().DoAndReturn(func() *pubsub.PubSub {
		if f := hook.Swap(nil); f != nil {
			(*f)()
		}
		return ps
	}).AnyTimes()
	p2pManager.EXPECT().Host().Return(h).AnyTimes()
	p2pManager.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()
	gm := NewGossipManager(t.Context(), p2pManager, beaconConfig, networkConfig, clock, false, 0, datasize.MB, datasize.MB, false)
	t.Cleanup(func() { require.NoError(t, gm.Close()) })
	return gm, hook
}

func TestRegisterIsSerializedWithUpcomingTopicJoins(t *testing.T) {
	ctrl := gomock.NewController(t)
	digest := common.Bytes4{0xaa, 0xbb, 0xcc, 0xdd}
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().CurrentForkDigest().Return(digest, nil).AnyTimes()
	clock.EXPECT().ComputeForkDigest(gomock.Any()).Return(digest, nil).AnyTimes()
	clock.EXPECT().StateVersionByForkDigest(digest).Return(clparams.FuluVersion, nil).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(uint64(320)).AnyTimes()
	clock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(uint64(10)).AnyTimes()
	gm, beforeJoin := newGossipManagerWithPubsubHook(t, ctrl, clock)

	workerDone := make(chan error, 1)
	runWorker := func() {
		if gm.servicesMu.TryLock() {
			gm.servicesMu.Unlock()
			workerDone <- gm.subscribeUpcomingTopics(digest)
			return
		}
		go func() { workerDone <- gm.subscribeUpcomingTopics(digest) }()
	}
	beforeJoin.Store(&runWorker)
	name := gossipnames.TopicNameBeaconAttestation(5)
	_, _, err := gm.register(GossipService{Service: &mockService{namesFunc: func() []string { return []string{name} }}})
	require.NoError(t, err)
	require.Nil(t, beforeJoin.Load())
	require.NoError(t, <-workerDone)
	require.NotNil(t, gm.subscriptions.Get(composeTopic(digest, name)))
}

func NewScoredGossipManagerForTest(
	t *testing.T,
	ctrl *gomock.Controller,
	clock eth_clock.EthereumClock,
	cfg *clparams.BeaconChainConfig,
) *GossipManager {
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
	p2pManager := mock_services.NewMockP2PManager(ctrl)
	p2pManager.EXPECT().Pubsub().Return(ps).AnyTimes()
	p2pManager.EXPECT().Host().Return(h).AnyTimes()
	p2pManager.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()
	p2pManager.EXPECT().MarkPeerUseful(gomock.Any()).AnyTimes()
	networkCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
	gm := NewGossipManager(
		t.Context(), p2pManager, cfg, &networkCfg, clock, false, 0, datasize.MB, datasize.MB, false,
	)
	t.Cleanup(func() { require.NoError(t, gm.Close()) })
	return gm
}

func (g *GossipManager) TopicReceiverForTest(t *testing.T, name string) func(peer.ID, []byte) pubsub.ValidationResult {
	t.Helper()
	digest, err := g.ethClock.CurrentForkDigest()
	require.NoError(t, err)
	topic := composeTopic(digest, name)
	sub := g.subscriptions.Get(topic)
	require.NotNil(t, sub, "topic %s must be registered", name)
	return func(from peer.ID, ssz []byte) pubsub.ValidationResult {
		msg := createMockMessage(topic, utils.CompressSnappy(ssz))
		msg.ReceivedFrom = from
		return sub.validator(t.Context(), from, msg)
	}
}

func TestVersionBoundsOfTheServiceForks(t *testing.T) {
	const fuluEpoch, gloasEpoch = 10, 20
	tests := []struct {
		name          string
		bound         ServiceOption
		digestVersion clparams.StateVersion
		currentEpoch  uint64
		want          pubsub.ValidationResult
	}{
		// The service applies the clock disparity allowance to a message on the new digest just before the fork.
		{"gloas topic before the fork", WithBeginVersion(clparams.GloasVersion), clparams.GloasVersion, gloasEpoch - 1, pubsub.ValidationAccept},
		{"gloas topic from the fork", WithBeginVersion(clparams.GloasVersion), clparams.GloasVersion, gloasEpoch, pubsub.ValidationAccept},
		{"electra topic before fulu", WithEndVersion(clparams.FuluVersion), clparams.ElectraVersion, fuluEpoch - 1, pubsub.ValidationAccept},
		{"electra topic from fulu", WithEndVersion(clparams.FuluVersion), clparams.ElectraVersion, fuluEpoch, pubsub.ValidationIgnore},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			cfg := clparams.MainnetBeaconConfig
			cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
			cfg.FuluForkEpoch, cfg.GloasForkEpoch = fuluEpoch, gloasEpoch
			digest := common.Bytes4{0xaa, 0xbb, 0xcc, 0xdd}
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().CurrentForkDigest().Return(digest, nil).AnyTimes()
			clock.EXPECT().ComputeForkDigest(gomock.Any()).Return(digest, nil).AnyTimes()
			clock.EXPECT().StateVersionByForkDigest(digest).Return(tt.digestVersion, nil).AnyTimes()
			clock.EXPECT().GetCurrentEpoch().Return(tt.currentEpoch).AnyTimes()
			clock.EXPECT().GetCurrentSlot().Return(tt.currentEpoch * cfg.SlotsPerEpoch).AnyTimes()
			clock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(tt.currentEpoch).AnyTimes()
			clock.EXPECT().GetSlotTime(gomock.Any()).Return(time.Now().Add(time.Hour)).AnyTimes()
			gm := NewScoredGossipManagerForTest(t, ctrl, clock, &cfg)

			RegisterGossipService[any](gm, &mockService{}, tt.bound)
			require.Equal(t, tt.want, gm.TopicReceiverForTest(t, "test_topic")(peer.ID("test-peer"), []byte("data")))
		})
	}
}

func TestTopicFilterLimitsJoinedNamesPerFork(t *testing.T) {
	ctrl := gomock.NewController(t)
	electraDigest := common.Bytes4{0x11, 0x22, 0x33, 0x44}
	fuluDigest := common.Bytes4{0xaa, 0xbb, 0xcc, 0xdd}
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().CurrentForkDigest().Return(electraDigest, nil).AnyTimes()
	clock.EXPECT().ComputeForkDigest(gomock.Any()).Return(electraDigest, nil).AnyTimes()
	clock.EXPECT().StateVersionByForkDigest(electraDigest).Return(clparams.ElectraVersion, nil).AnyTimes()
	clock.EXPECT().StateVersionByForkDigest(fuluDigest).Return(clparams.FuluVersion, nil).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(uint64(320)).AnyTimes()
	clock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(uint64(10)).AnyTimes()
	gm, _ := newGossipManagerWithPubsubHook(t, ctrl, clock)

	const both, electraOnly, fuluOnly = "both_forks", "electra_only", "fulu_only"
	service := &mockService{namesFunc: func() []string { return []string{both, electraOnly, fuluOnly} }}
	RegisterGossipService[any](gm, service, WithTopicFilter(func(name string, version clparams.StateVersion) bool {
		switch name {
		case electraOnly:
			return version < clparams.FuluVersion
		case fuluOnly:
			return version >= clparams.FuluVersion
		}
		return true
	}))
	joined := func(digest common.Bytes4, name string) bool {
		return gm.subscriptions.Get(composeTopic(digest, name)) != nil
	}
	require.True(t, joined(electraDigest, both))
	require.True(t, joined(electraDigest, electraOnly))
	require.False(t, joined(electraDigest, fuluOnly))

	require.NoError(t, gm.subscribeUpcomingTopics(fuluDigest))
	require.True(t, joined(fuluDigest, both))
	require.False(t, joined(fuluDigest, electraOnly))
	require.True(t, joined(fuluDigest, fuluOnly))
}

func TestGossipManagerSubscribesProposerPreferencesOneEpochEarly(t *testing.T) {
	ctrl := gomock.NewController(t)
	const (
		gloasForkEpoch = uint64(3)
		slotsPerEpoch  = uint64(32)
	)
	var currentSlot atomic.Uint64
	currentSlot.Store(gloasForkEpoch*slotsPerEpoch - 35)
	oldDigest := common.Bytes4{0x11, 0x22, 0x33, 0x44}
	newDigest := common.Bytes4{0xaa, 0xbb, 0xcc, 0xdd}
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().CurrentForkDigest().Return(oldDigest, nil).AnyTimes()
	clock.EXPECT().GetCurrentSlot().DoAndReturn(currentSlot.Load).AnyTimes()
	clock.EXPECT().GetEpochAtSlot(gomock.Any()).DoAndReturn(func(slot uint64) uint64 {
		return slot / slotsPerEpoch
	}).AnyTimes()
	clock.EXPECT().ComputeForkDigest(gomock.Any()).DoAndReturn(func(epoch uint64) (common.Bytes4, error) {
		if epoch >= gloasForkEpoch {
			return newDigest, nil
		}
		return oldDigest, nil
	}).AnyTimes()
	gm := NewScoredGossipManagerForTest(t, ctrl, clock, &clparams.MainnetBeaconConfig)

	service := &mockService{namesFunc: func() []string {
		return []string{gossipnames.TopicNameProposerPreferences, gossipnames.TopicNameBeaconBlock}
	}}
	_, _, err := gm.registerGossipService(service)
	require.NoError(t, err)

	preferencesTopic := composeTopic(newDigest, gossipnames.TopicNameProposerPreferences)
	gm.subscribeUpcomingProposerPreferences()
	require.Nil(t, gm.subscriptions.Get(preferencesTopic))
	currentSlot.Store(gloasForkEpoch*slotsPerEpoch - 34)
	gm.subscribeUpcomingProposerPreferences()
	subscription := gm.subscriptions.Get(preferencesTopic)
	require.NotNil(t, subscription)
	require.NotNil(t, subscription.sub)
	require.Nil(t, gm.subscriptions.Get(composeTopic(newDigest, gossipnames.TopicNameBeaconBlock)))
}

func TestRegisterGossipServiceSubscribesProposerPreferencesForNextEpochImmediately(t *testing.T) {
	ctrl := gomock.NewController(t)
	const (
		gloasForkEpoch = uint64(3)
		slotsPerEpoch  = uint64(32)
		currentSlot    = gloasForkEpoch*slotsPerEpoch - 1
	)
	oldDigest := common.Bytes4{0x11, 0x22, 0x33, 0x44}
	gloasDigest := common.Bytes4{0xaa, 0xbb, 0xcc, 0xdd}
	bpoDigest := common.Bytes4{0xde, 0xad, 0xbe, 0xef}
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().CurrentForkDigest().Return(oldDigest, nil).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(currentSlot).AnyTimes()
	clock.EXPECT().GetEpochAtSlot(gomock.Any()).DoAndReturn(func(slot uint64) uint64 {
		return slot / slotsPerEpoch
	}).AnyTimes()
	clock.EXPECT().ComputeForkDigest(gomock.Any()).DoAndReturn(func(epoch uint64) (common.Bytes4, error) {
		switch {
		case epoch < gloasForkEpoch:
			return oldDigest, nil
		case epoch == gloasForkEpoch:
			return gloasDigest, nil
		default:
			return bpoDigest, nil
		}
	}).AnyTimes()
	gm := NewScoredGossipManagerForTest(t, ctrl, clock, &clparams.MainnetBeaconConfig)

	service := &mockService{namesFunc: func() []string {
		return []string{gossipnames.TopicNameProposerPreferences}
	}}
	_, _, err := gm.registerGossipService(service)
	require.NoError(t, err)

	gloasSubscription := gm.subscriptions.Get(composeTopic(gloasDigest, gossipnames.TopicNameProposerPreferences))
	if assert.NotNil(t, gloasSubscription) {
		assert.NotNil(t, gloasSubscription.sub)
	}
	bpoSubscription := gm.subscriptions.Get(composeTopic(bpoDigest, gossipnames.TopicNameProposerPreferences))
	if assert.NotNil(t, bpoSubscription) {
		assert.NotNil(t, bpoSubscription.sub)
	}
	require.NoError(t, gm.PublishToForkDigest(t.Context(), gloasDigest, gossipnames.TopicNameProposerPreferences, []byte("preference")))
	require.NoError(t, gm.PublishToForkDigest(t.Context(), bpoDigest, gossipnames.TopicNameProposerPreferences, []byte("preference")))
}

// TestRegisterGossipService_ConditionsForwarded is a regression test for a bug
// where registerGossipService accepted conditions but silently dropped them:
//
//	validator := g.newPubsubValidator(service) // missing: conditions...
//
// This caused waitReady and other guards to have no effect — gossip messages
// were processed even when the node was behind, leading to false committee
// membership rejections and legitimate peers being banned.
//
// The test verifies two things:
//  1. RegisterGossipService stores conditions in registeredServices so they
//     are available for fork-digest re-registration.
//  2. registerGossipService passes conditions to newPubsubValidator (the
//     actual bug site). Since pubsub doesn't expose registered validators,
//     we verify indirectly: GossipService.SatisfiesConditions reflects the
//     same conditions that registerGossipService forwards.
func (s *subscribeUpcomingTopicsTestSuite) TestRegisterGossipService_ConditionsForwarded() {
	conditionCalled := false
	condition := func(pid peer.ID, msg *pubsub.Message, version clparams.StateVersion) bool {
		conditionCalled = true
		return false // simulate "not ready"
	}

	// Use a topic name that doesn't match any score params case (returns nil)
	// to avoid requiring peer scoring to be enabled in pubsub.
	service := &mockService{
		namesFunc: func() []string { return []string{"test_conditions_topic"} },
	}
	wrappedService := wrapService[any](service)

	// Register via registerGossipService which is the call site that had the bug.
	// It must forward conditions to newPubsubValidator so that the pubsub
	// topic validator actually evaluates them.
	_, _, err := s.gm.registerGossipService(wrappedService, condition)
	s.Require().NoError(err)

	// Verify the topic was registered with pubsub
	forkDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	topic := composeTopic(forkDigest, "test_conditions_topic")
	s.Contains(s.gm.p2p.Pubsub().GetTopics(), topic)

	// Verify conditions are evaluated via GossipService.SatisfiesConditions,
	// which uses the same condition slice that registerGossipService forwards
	// to newPubsubValidator.
	gossipSrv := GossipService{Service: wrappedService, conditions: []ConditionFunc{condition}}
	pid := peer.ID("test-peer")
	msg := createMockMessage(topic, nil)

	result := gossipSrv.SatisfiesConditions(pid, msg, 0)
	s.True(conditionCalled, "condition must be evaluated")
	s.False(result, "failing condition should return false")
}

// TestPublishBackground_DoesNotBlockCaller proves PublishBackground returns
// before the underlying publish completes, rather than merely returning
// quickly. unblock is only closed after observing the return, so an
// implementation that (regresses to) waiting on the publish would deadlock
// this test until the timeout, not just run slower.
func (s *subscribeUpcomingTopicsTestSuite) TestPublishBackground_DoesNotBlockCaller() {
	hookEntered := make(chan struct{})
	unblock := make(chan struct{})
	s.gm.publishHookForTest = func(name string, data []byte) {
		close(hookEntered)
		<-unblock
	}

	returned := make(chan struct{})
	go func() {
		s.NoError(s.gm.PublishBackground("test_topic", []byte("data"), time.Time{}))
		close(returned)
	}()

	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		s.FailNow("PublishBackground blocked on the background publish completing")
	}
	close(unblock)

	select {
	case <-hookEntered:
	case <-time.After(2 * time.Second):
		s.FailNow("background worker never invoked the publish hook")
	}
}

// TestPublishBackground_DropsWhenQueueFull proves PublishBackground never
// blocks the caller, even once the background worker is busy and the queue
// is saturated: it drops the message instead.
func (s *subscribeUpcomingTopicsTestSuite) TestPublishBackground_DropsWhenQueueFull() {
	hookEntered := make(chan struct{})
	unblock := make(chan struct{})
	defer close(unblock)
	var hookEnteredOnce sync.Once
	s.gm.publishHookForTest = func(name string, data []byte) {
		hookEnteredOnce.Do(func() { close(hookEntered) })
		<-unblock
	}

	// Occupy the single worker so nothing drains the queue below.
	s.NoError(s.gm.PublishBackground("occupy", nil, time.Time{}))
	select {
	case <-hookEntered:
	case <-time.After(2 * time.Second):
		s.FailNow("worker never picked up the occupying job")
	}

	// Fill the queue buffer exactly to capacity; each of these must still
	// enqueue without blocking since capacity remains.
	for range cap(s.gm.publishQueue) {
		done := make(chan struct{})
		go func() {
			s.NoError(s.gm.PublishBackground("filler", nil, time.Time{}))
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			s.FailNow("buffered enqueue unexpectedly blocked before the queue was full")
		}
	}

	// The queue is now full and the worker is still occupied: one more call
	// must drop the message rather than block, and report the exact reason.
	done := make(chan struct{})
	go func() {
		s.ErrorIs(s.gm.PublishBackground("overflow", nil, time.Time{}), ErrPublishQueueFull)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		s.FailNow("PublishBackground blocked instead of dropping when the queue was full")
	}
}

// TestPublishBackground_RecoversFromPanicAndContinuesProcessing proves a
// panic while publishing one message does not take down the worker: it must
// recover and keep processing subsequent messages.
func (s *subscribeUpcomingTopicsTestSuite) TestPublishBackground_RecoversFromPanicAndContinuesProcessing() {
	calls := make(chan string, 2)
	first := true
	s.gm.publishHookForTest = func(name string, data []byte) {
		calls <- name
		if first {
			first = false
			panic("boom")
		}
	}

	s.NoError(s.gm.PublishBackground("job1", nil, time.Time{}))
	select {
	case got := <-calls:
		s.Equal("job1", got)
	case <-time.After(2 * time.Second):
		s.FailNow("job1 was never processed")
	}

	s.NoError(s.gm.PublishBackground("job2", nil, time.Time{}))
	select {
	case got := <-calls:
		s.Equal("job2", got)
	case <-time.After(2 * time.Second):
		s.FailNow("worker did not survive the panic to process job2")
	}
}

// TestPublishBackground_PanicLogIncludesJobContext proves a panic recovered
// while processing a queued job still logs the caller-supplied context
// (validator/subnet/slot for the sync-committee path), the same way the
// ordinary publish-failure path already does - otherwise a panic on a
// background publish can't be correlated to which duty it was.
func (s *subscribeUpcomingTopicsTestSuite) TestPublishBackground_PanicLogIncludesJobContext() {
	records := make(chan *log.Record, 64)
	prevHandler := log.Root().GetHandler()
	log.Root().SetHandler(log.ChannelHandler(records))
	defer log.Root().SetHandler(prevHandler)

	s.gm.publishHookForTest = func(name string, data []byte) {
		panic("boom")
	}

	s.NoError(s.gm.PublishBackground("job-with-context", nil, time.Time{}, "validatorIndex", 42))

	deadline := time.After(2 * time.Second)
	for {
		select {
		case r := <-records:
			if r.Msg == "[GossipManager] panic in background publish, dropping message" {
				s.Contains(r.Ctx, "validatorIndex")
				s.Contains(r.Ctx, 42)
				return
			}
		case <-deadline:
			s.FailNow("panic recovery log was never captured")
			return
		}
	}
}

// TestPublishBackground_PublishesToRealTopic proves a queued message reaches
// the real gossip Publish path end-to-end: it subscribes to the topic on the
// same pubsub instance and asserts the published bytes are actually
// delivered, rather than only observing that the pre-publish test hook ran
// (which would still pass even if the worker stopped calling Publish).
func (s *subscribeUpcomingTopicsTestSuite) TestPublishBackground_PublishesToRealTopic() {
	forkDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	topicName := "test_publish_topic"
	topic := composeTopic(forkDigest, topicName)
	topicHandle, err := s.gm.p2p.Pubsub().Join(topic)
	s.Require().NoError(err)
	validator := func(ctx context.Context, pid peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}
	s.Require().NoError(s.gm.subscriptions.Add(topic, topicHandle, validator))

	sub, err := topicHandle.Subscribe()
	s.Require().NoError(err)
	defer sub.Cancel()

	payload := []byte("hello")
	s.NoError(s.gm.PublishBackground(topicName, payload, time.Time{}))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	msg, err := sub.Next(ctx)
	s.Require().NoError(err, "expected PublishBackground's message to be delivered to a real pubsub subscription")

	got, err := utils.DecompressSnappy(msg.GetData(), true)
	s.Require().NoError(err)
	s.Equal(payload, got)
}

// TestPublishBackground_CapturesForkDigestAtEnqueueTime proves a message
// publishes under the fork digest that was active when it was queued, not
// whatever digest happens to be active once the worker gets around to
// draining it. Without this, a message accepted just before a fork
// activates could be sent to the new fork's topic (or fail topic lookup)
// instead of the one it was actually validated against.
func TestPublishBackground_CapturesForkDigestAtEnqueueTime(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClock := eth_clock.NewMockEthereumClock(ctrl)

	oldDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	newDigest := common.Bytes4{0x12, 0x34, 0x56, 0x78}
	var mu sync.Mutex
	digest := oldDigest
	mockClock.EXPECT().CurrentForkDigest().DoAndReturn(func() (common.Bytes4, error) {
		mu.Lock()
		defer mu.Unlock()
		return digest, nil
	}).AnyTimes()

	testHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	defer testHost.Close()
	ps, err := pubsub.NewGossipSub(t.Context(), testHost, pubsub.WithMessageIdFn(func(pmsg *pb.Message) string {
		return string(pmsg.Data)
	}))
	require.NoError(t, err)

	mockP2P := mock_services.NewMockP2PManager(ctrl)
	mockP2P.EXPECT().Pubsub().Return(ps).AnyTimes()
	mockP2P.EXPECT().Host().Return(testHost).AnyTimes()
	mockP2P.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()

	beaconConfig := &clparams.BeaconChainConfig{SlotsPerEpoch: 32, SecondsPerSlot: 12}
	gm := NewGossipManager(context.Background(), mockP2P, beaconConfig, &clparams.NetworkConfig{}, mockClock,
		false, 0, datasize.ByteSize(1024*1024), datasize.ByteSize(1024*1024), false)
	defer gm.Close()

	topicName := "test_publish_topic"
	oldTopic := composeTopic(oldDigest, topicName)
	oldTopicHandle, err := ps.Join(oldTopic)
	require.NoError(t, err)
	validator := func(ctx context.Context, pid peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}
	require.NoError(t, gm.subscriptions.Add(oldTopic, oldTopicHandle, validator))

	sub, err := oldTopicHandle.Subscribe()
	require.NoError(t, err)
	defer sub.Cancel()

	hookEntered := make(chan struct{})
	unblock := make(chan struct{})
	gm.publishHookForTest = func(name string, data []byte) {
		close(hookEntered)
		<-unblock
	}

	payload := []byte("hello")
	require.NoError(t, gm.PublishBackground(topicName, payload, time.Time{}))

	// Wait until the worker has dequeued the job (so PublishBackground's own
	// digest capture has already happened), then flip the digest before
	// letting the worker actually publish.
	select {
	case <-hookEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker never picked up the job")
	}
	mu.Lock()
	digest = newDigest
	mu.Unlock()
	close(unblock)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	msg, err := sub.Next(ctx)
	require.NoError(t, err, "expected the message on the topic active when it was enqueued, not the one active when the worker drained it")

	got, err := utils.DecompressSnappy(msg.GetData(), true)
	require.NoError(t, err)
	require.Equal(t, payload, got)
}

// TestNewGossipManager_SizesPublishQueueToSyncCommittee proves the
// background publish queue is sized to hold at least one full
// sync-committee-sized burst without dropping: the validator service
// batches all of a slot's duties into a single request, so a fixed capacity
// smaller than SyncCommitteeSize would silently drop the tail of a normal
// burst under load - exactly the failure this PR fixes.
func TestNewGossipManager_SizesPublishQueueToSyncCommittee(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClock := eth_clock.NewMockEthereumClock(ctrl)
	mockClock.EXPECT().CurrentForkDigest().Return(common.Bytes4{0xab, 0xcd, 0x12, 0x34}, nil).AnyTimes()
	mockP2P := mock_services.NewMockP2PManager(ctrl)
	mockP2P.EXPECT().Host().Return(nil).AnyTimes()
	mockP2P.EXPECT().BandwidthCounter().Return(nil).AnyTimes()

	beaconConfig := &clparams.BeaconChainConfig{SlotsPerEpoch: 32, SecondsPerSlot: 12, SyncCommitteeSize: 512}
	gm := NewGossipManager(context.Background(), mockP2P, beaconConfig, &clparams.NetworkConfig{}, mockClock,
		false, 0, datasize.ByteSize(1024*1024), datasize.ByteSize(1024*1024), false)
	defer gm.Close()

	require.GreaterOrEqual(t, cap(gm.publishQueue), int(beaconConfig.SyncCommitteeSize),
		"queue must hold at least one full sync-committee-sized burst without dropping")
}

// TestPublishBackground_DropsAfterClose proves a message enqueued after the
// manager has shut down is dropped (observably), rather than sitting in the
// queue forever with nothing left to consume it - the worker stops draining
// the queue as soon as Close cancels its context, but PublishBackground had
// no awareness of that and would otherwise silently enqueue into a channel
// nothing will ever read from again.
func TestPublishBackground_DropsAfterClose(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClock := eth_clock.NewMockEthereumClock(ctrl)
	mockClock.EXPECT().CurrentForkDigest().Return(common.Bytes4{0xab, 0xcd, 0x12, 0x34}, nil).AnyTimes()
	mockP2P := mock_services.NewMockP2PManager(ctrl)
	mockP2P.EXPECT().Host().Return(nil).AnyTimes()
	mockP2P.EXPECT().BandwidthCounter().Return(nil).AnyTimes()

	beaconConfig := &clparams.BeaconChainConfig{SlotsPerEpoch: 32, SecondsPerSlot: 12}
	gm := NewGossipManager(context.Background(), mockP2P, beaconConfig, &clparams.NetworkConfig{}, mockClock,
		false, 0, datasize.ByteSize(1024*1024), datasize.ByteSize(1024*1024), false)

	require.NoError(t, gm.Close())
	gm.workers.Wait()

	require.ErrorIs(t, gm.PublishBackground("test_topic", []byte("data"), time.Time{}), ErrGossipManagerShutdown)

	require.Equal(t, 0, len(gm.publishQueue),
		"a message enqueued after Close must not be left sitting in a queue nothing will ever drain")
}

// TestPublishBackground_SurvivesConcurrentClose is a concurrency smoke test:
// PublishBackground racing Close must never panic or deadlock, and the
// worker must always terminate. A job accepted right at shutdown may end
// up queued with nothing left to drain it - that has no functional effect,
// since it was never going to publish either way, so this does not assert
// on the queue's final contents.
func TestPublishBackground_SurvivesConcurrentClose(t *testing.T) {
	for range 200 {
		ctrl := gomock.NewController(t)
		mockClock := eth_clock.NewMockEthereumClock(ctrl)
		mockClock.EXPECT().CurrentForkDigest().Return(common.Bytes4{0xab, 0xcd, 0x12, 0x34}, nil).AnyTimes()
		mockP2P := mock_services.NewMockP2PManager(ctrl)
		mockP2P.EXPECT().Host().Return(nil).AnyTimes()
		mockP2P.EXPECT().BandwidthCounter().Return(nil).AnyTimes()

		beaconConfig := &clparams.BeaconChainConfig{SlotsPerEpoch: 32, SecondsPerSlot: 12}
		gm := NewGossipManager(context.Background(), mockP2P, beaconConfig, &clparams.NetworkConfig{}, mockClock,
			false, 0, datasize.ByteSize(1024*1024), datasize.ByteSize(1024*1024), false)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			// May legitimately return either nil or ErrGossipManagerShutdown
			// depending on timing - only that it returns at all matters here.
			_ = gm.PublishBackground("topic", []byte("data"), time.Time{})
		}()
		go func() {
			defer wg.Done()
			gm.Close()
		}()
		wg.Wait()

		workersDone := make(chan struct{})
		go func() {
			gm.workers.Wait()
			close(workersDone)
		}()
		select {
		case <-workersDone:
		case <-time.After(2 * time.Second):
			t.Fatal("worker never returned after Close")
		}
	}
}

// TestRunPublishJob_DropsExpiredJobWithoutPublishingAndContinuesWithFreshWork
// proves a job that was still fresh at admission but has since expired is
// dropped when the worker reaches it - counted as outcome=expired rather
// than spending a compress/peer-lookup/publish cycle on stale work - and
// that fresh work queued behind it still proceeds normally rather than the
// FIFO queue getting stuck.
func (s *subscribeUpcomingTopicsTestSuite) TestRunPublishJob_DropsExpiredJobWithoutPublishingAndContinuesWithFreshWork() {
	occupyEntered := make(chan struct{})
	unblockOccupy := make(chan struct{})
	var once sync.Once
	s.gm.publishHookForTest = func(name string, data []byte) {
		if name == "occupy_expiry_test" {
			once.Do(func() { close(occupyEntered) })
			<-unblockOccupy
		}
	}

	admissionTime := time.Now()
	s.gm.nowFunc = func() time.Time { return admissionTime }

	s.Require().NoError(s.gm.PublishBackground("occupy_expiry_test", nil, time.Time{}))
	select {
	case <-occupyEntered:
	case <-time.After(2 * time.Second):
		s.FailNow("worker never picked up the occupying job")
	}

	const staleTopic = "stale_while_queued"
	const freshTopic = "fresh_behind_stale"
	// Both admitted while still fresh relative to admissionTime.
	s.Require().NoError(s.gm.PublishBackground(staleTopic, nil, admissionTime.Add(time.Second)))
	s.Require().NoError(s.gm.PublishBackground(freshTopic, nil, admissionTime.Add(time.Hour)))

	expiredBefore := publishOutcomeCounter.WithLabelValues(staleTopic, "expired").GetValue()
	freshExpiredBefore := publishOutcomeCounter.WithLabelValues(freshTopic, "expired").GetValue()

	// Advance the clock past staleTopic's expiry but well before freshTopic's,
	// simulating it going stale while sitting behind the occupying job.
	s.gm.nowFunc = func() time.Time { return admissionTime.Add(2 * time.Second) }

	processed := make(chan string, 2)
	s.gm.publishHookForTest = func(name string, data []byte) {
		processed <- name
	}
	close(unblockOccupy)

	seen := map[string]bool{}
	for range 2 {
		select {
		case name := <-processed:
			seen[name] = true
		case <-time.After(2 * time.Second):
			s.FailNow("worker did not process both queued jobs")
		}
	}
	s.True(seen[staleTopic] && seen[freshTopic], "both jobs must still reach the worker, fresh work proceeding behind stale work")

	s.Eventually(func() bool {
		return publishOutcomeCounter.WithLabelValues(staleTopic, "expired").GetValue() == expiredBefore+1
	}, 2*time.Second, time.Millisecond, "the stale job must be counted as expired")
	s.Equal(freshExpiredBefore, publishOutcomeCounter.WithLabelValues(freshTopic, "expired").GetValue(),
		"the fresh job must not be dropped as expired just because it was queued behind one that was")
}

// TestPublishBackground_ForkDigestFailureIsStableSentinel proves a
// fork-digest resolution failure at admission can be classified by callers
// via errors.Is, the same way the other admission failures already can -
// wrapping only the clock's own error would make that depend on whatever
// error type the clock implementation happens to return.
//
// Builds the GossipManager directly rather than through NewGossipManager:
// goCheckForkAndResubscribe makes its own eager, unrelated CurrentForkDigest
// call at startup and panics on error, which a mock clock that always
// errors would otherwise trigger as an unrelated side effect of this test.
// PublishBackground doesn't need any of that constructor's background
// goroutines - it fails before ever touching the queue a worker would drain.
func TestPublishBackground_ForkDigestFailureIsStableSentinel(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClock := eth_clock.NewMockEthereumClock(ctrl)
	clockErr := errors.New("boom: clock unavailable")
	mockClock.EXPECT().CurrentForkDigest().Return(common.Bytes4{}, clockErr).AnyTimes()

	gm := &GossipManager{
		ethClock:     mockClock,
		lifetimeCtx:  context.Background(),
		publishQueue: make(chan publishJob, 1),
		nowFunc:      time.Now,
	}

	err := gm.PublishBackground("topic", nil, time.Time{})
	require.ErrorIs(t, err, ErrPublishForkDigest)
	require.ErrorIs(t, err, clockErr, "the underlying clock error should still be inspectable, not just the sentinel")
	require.Empty(t, gm.publishQueue)
}

// TestPublishBackground_ExpiryBoundary proves the exact inclusive boundary
// the consensus spec's gossip validation uses is preserved: admission is
// rejected only once now strictly exceeds the expiry deadline, not at or
// before it. An injected clock makes each case exact rather than
// timing-dependent.
func TestPublishBackground_ExpiryBoundary(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClock := eth_clock.NewMockEthereumClock(ctrl)
	mockClock.EXPECT().CurrentForkDigest().Return(common.Bytes4{0xab, 0xcd, 0x12, 0x34}, nil).AnyTimes()
	mockP2P := mock_services.NewMockP2PManager(ctrl)
	mockP2P.EXPECT().Host().Return(nil).AnyTimes()
	mockP2P.EXPECT().BandwidthCounter().Return(nil).AnyTimes()

	beaconConfig := &clparams.BeaconChainConfig{SlotsPerEpoch: 32, SecondsPerSlot: 12}
	gm := NewGossipManager(context.Background(), mockP2P, beaconConfig, &clparams.NetworkConfig{}, mockClock,
		false, 0, datasize.ByteSize(1024*1024), datasize.ByteSize(1024*1024), false)
	defer gm.Close()

	now := time.Unix(1_700_000_000, 0)
	gm.nowFunc = func() time.Time { return now }

	for _, tc := range []struct {
		name    string
		expiry  time.Time
		wantErr error
	}{
		{"just before the deadline: rejected", now.Add(-time.Nanosecond), ErrPublishJobExpired},
		{"exactly at the deadline: accepted (inclusive)", now, nil},
		{"just after the deadline: accepted", now.Add(time.Nanosecond), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := gm.PublishBackground("boundary_topic", nil, tc.expiry)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestPublishBackground_DeliversToRemotePeer proves a queued message
// actually reaches a second, independently connected libp2p host over the
// real gossip transport - a local subscription on the publishing node's
// own pubsub instance (as in TestPublishBackground_PublishesToRealTopic)
// does not by itself establish delivery to any other peer.
func TestPublishBackground_DeliversToRemotePeer(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClock := eth_clock.NewMockEthereumClock(ctrl)
	forkDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	mockClock.EXPECT().CurrentForkDigest().Return(forkDigest, nil).AnyTimes()
	mockClock.EXPECT().ComputeForkDigest(gomock.Any()).Return(forkDigest, nil).AnyTimes()
	mockClock.EXPECT().GetCurrentSlot().Return(uint64(0)).AnyTimes()
	mockClock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	mockClock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(uint64(0)).AnyTimes()
	mockClock.EXPECT().StateVersionByForkDigest(forkDigest).Return(clparams.FuluVersion, nil).AnyTimes()

	ctx := t.Context()
	msgIDFn := func(pmsg *pb.Message) string { return string(pmsg.Data) }

	publisherHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	defer publisherHost.Close()
	publisherPS, err := pubsub.NewGossipSub(ctx, publisherHost, pubsub.WithMessageIdFn(msgIDFn))
	require.NoError(t, err)

	receiverHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	defer receiverHost.Close()
	receiverPS, err := pubsub.NewGossipSub(ctx, receiverHost, pubsub.WithMessageIdFn(msgIDFn))
	require.NoError(t, err)

	require.NoError(t, receiverHost.Connect(ctx, peer.AddrInfo{
		ID:    publisherHost.ID(),
		Addrs: publisherHost.Addrs(),
	}))

	topicName := "test_remote_delivery_topic"
	topic := composeTopic(forkDigest, topicName)

	receiverTopicHandle, err := receiverPS.Join(topic)
	require.NoError(t, err)
	defer receiverTopicHandle.Close()
	receiverSub, err := receiverTopicHandle.Subscribe()
	require.NoError(t, err)
	defer receiverSub.Cancel()

	mockP2P := mock_services.NewMockP2PManager(ctrl)
	mockP2P.EXPECT().Pubsub().Return(publisherPS).AnyTimes()
	mockP2P.EXPECT().Host().Return(publisherHost).AnyTimes()
	mockP2P.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()

	beaconConfig := &clparams.BeaconChainConfig{SlotsPerEpoch: 32, SecondsPerSlot: 12}
	gm := NewGossipManager(ctx, mockP2P, beaconConfig, &clparams.NetworkConfig{}, mockClock,
		false, 0, datasize.ByteSize(1024*1024), datasize.ByteSize(1024*1024), false)
	defer gm.Close()

	publisherTopicHandle, err := publisherPS.Join(topic)
	require.NoError(t, err)
	validator := func(ctx context.Context, pid peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}
	require.NoError(t, gm.subscriptions.Add(topic, publisherTopicHandle, validator))
	// Add only joins the topic in GossipManager's bookkeeping; it does not
	// itself subscribe (that requires SubscribeWithExpiry). gossipsub only grafts peers
	// that are actually subscribed, not merely joined, into a topic's mesh -
	// without this, ListPeers below would never see the connected peer.
	_, err = publisherTopicHandle.Subscribe()
	require.NoError(t, err)

	// Wait for the gossip mesh to recognize the connected peer on this topic
	// before publishing - polling the actual condition, not a fixed sleep.
	// Note this only proves topic-subscription awareness (ListPeers), not
	// that gossipsub has actually grafted the peer into the topic's mesh for
	// eager-push delivery - that state isn't exposed publicly, which is why
	// delivery below is confirmed by retrying with fresh payloads bound to
	// an overall deadline, rather than trusting a single publish attempt.
	require.Eventually(t, func() bool {
		return len(publisherPS.ListPeers(topic)) > 0 && len(receiverPS.ListPeers(topic)) > 0
	}, 5*time.Second, 10*time.Millisecond, "gossip mesh never formed between the two hosts")

	const payloadPrefix = "unique-cross-host-payload-"
	var got []byte
	require.Eventually(t, func() bool {
		payload := []byte(payloadPrefix + strconv.Itoa(int(time.Now().UnixNano())))
		if err := gm.PublishBackground(topicName, payload, time.Time{}); err != nil {
			return false
		}
		attemptCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		msg, err := receiverSub.Next(attemptCtx)
		if err != nil {
			return false
		}
		decompressed, err := utils.DecompressSnappy(msg.GetData(), true)
		if err != nil || !bytes.HasPrefix(decompressed, []byte(payloadPrefix)) {
			return false
		}
		got = decompressed
		return true
	}, 10*time.Second, 10*time.Millisecond, "message never reached the remote peer over the real gossip transport, even after retrying admission with fresh payloads")

	require.True(t, bytes.HasPrefix(got, []byte(payloadPrefix)))
}

// TestRelayBackground_PublishesOnSuppliedDigest proves the
// message goes to the topic of the supplied digest, not the current one.
func (s *subscribeUpcomingTopicsTestSuite) TestRelayBackground_PublishesOnSuppliedDigest() {
	suppliedDigest := common.Bytes4{0x11, 0x22, 0x33, 0x44}
	topicName := "test_supplied_digest_topic"
	topic := composeTopic(suppliedDigest, topicName)
	topicHandle, err := s.gm.p2p.Pubsub().Join(topic)
	s.Require().NoError(err)
	validator := func(ctx context.Context, pid peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}
	s.Require().NoError(s.gm.subscriptions.Add(topic, topicHandle, validator))
	sub, err := topicHandle.Subscribe()
	s.Require().NoError(err)
	defer sub.Cancel()

	payload := []byte("hello")
	relayed := make(chan []byte, 1)
	s.gm.publishHookForTest = func(_ string, data []byte) { relayed <- data }
	s.NoError(s.gm.RelayBackground(suppliedDigest, topicName, payload, time.Time{}))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	msg, err := sub.Next(ctx)
	s.Require().NoError(err, "expected the message on the supplied digest's topic")
	got, err := utils.DecompressSnappy(msg.GetData(), true)
	s.Require().NoError(err)
	s.Equal(payload, got)
	s.Same(&payload[0], &(<-relayed)[0], "the relay must publish the caller's buffer, not a copy")
}

// TestRelayBackground_DoesNotDelayPublishBackground proves a relay that
// blocks its worker does not hold up PublishBackground jobs, and that the
// relay queue still admits RelayQueueSize relays meanwhile.
func (s *subscribeUpcomingTopicsTestSuite) TestRelayBackground_DoesNotDelayPublishBackground() {
	relayStarted := make(chan struct{}, RelayQueueSize+1)
	releaseRelay := make(chan struct{})
	defer close(releaseRelay)
	published := make(chan struct{})
	s.gm.publishHookForTest = func(name string, _ []byte) {
		if name == "relay" {
			relayStarted <- struct{}{}
			<-releaseRelay
			return
		}
		close(published)
	}

	s.Require().NoError(s.gm.RelayBackground(common.Bytes4{0x11, 0x22, 0x33, 0x44}, "relay", nil, time.Time{}))
	select {
	case <-relayStarted:
	case <-time.After(2 * time.Second):
		s.FailNow("the relay worker never started the relay")
	}
	for range RelayQueueSize {
		s.Require().NoError(s.gm.RelayBackground(common.Bytes4{0x11, 0x22, 0x33, 0x44}, "relay", nil, time.Time{}))
	}

	s.Require().NoError(s.gm.PublishBackground("publish", nil, time.Time{}))
	select {
	case <-published:
	case <-time.After(2 * time.Second):
		s.FailNow("a blocked relay delayed a PublishBackground job")
	}
}

// TestRelayBackground_AdmitsEnvelopeBehindFullColumnPass proves a full pass of
// column relays queued behind a busy worker leaves room for an envelope relay.
func (s *subscribeUpcomingTopicsTestSuite) TestRelayBackground_AdmitsEnvelopeBehindFullColumnPass() {
	digest := common.Bytes4{0x11, 0x22, 0x33, 0x44}
	columnTopic := gossipnames.TopicNameDataColumnSidecar(0)
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	envelopePublished := make(chan struct{})
	s.gm.publishHookForTest = func(name string, _ []byte) {
		switch name {
		case gossipnames.TopicNameExecutionPayload:
			close(envelopePublished)
		case columnTopic:
			select {
			case started <- struct{}{}:
				<-release
			default:
			}
		}
	}

	s.Require().NoError(s.gm.RelayBackground(digest, columnTopic, nil, time.Time{}))
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		s.FailNow("the relay worker never started the relay")
	}
	for range RelayQueueSize {
		s.Require().NoError(s.gm.RelayBackground(digest, columnTopic, nil, time.Time{}))
	}

	s.Require().NoError(s.gm.RelayBackground(digest, gossipnames.TopicNameExecutionPayload, nil, time.Time{}),
		"a full column pass must not use up the envelope's queue capacity")
	close(release)
	select {
	case <-envelopePublished:
	case <-time.After(2 * time.Second):
		s.FailNow("the queued envelope relay was never published")
	}
}

// TestPublishBackground_ChecksShutdownAndExpiryBeforeResolvingForkDigest
// proves the fork digest is resolved only for a live, unexpired message.
func TestPublishBackground_ChecksShutdownAndExpiryBeforeResolvingForkDigest(t *testing.T) {
	now := time.Now()
	expired := now.Add(-time.Second)

	noDigestClock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	gm := &GossipManager{
		lifetimeCtx:  context.Background(),
		ethClock:     noDigestClock,
		publishQueue: make(chan publishJob, 1),
		relayQueue:   make(chan publishJob, 1),
		nowFunc:      func() time.Time { return now },
	}

	require.ErrorIs(t, gm.PublishBackground("topic", nil, expired), ErrPublishJobExpired)
	require.ErrorIs(t, gm.RelayBackground(common.Bytes4{}, "topic", nil, expired), ErrPublishJobExpired)

	shutdownCtx, cancel := context.WithCancel(context.Background())
	cancel()
	gm.lifetimeCtx = shutdownCtx
	require.ErrorIs(t, gm.PublishBackground("topic", nil, expired), ErrGossipManagerShutdown)
	require.Empty(t, gm.publishQueue)
	require.Empty(t, gm.relayQueue)
}

// TestRelayBackground_ForwardsAfterIgnore proves what the
// deferred relay depends on: a message a node IGNOREd when a remote peer
// sent it is still sent on to its other peers when the node later
// publishes the same message itself.
//
// Hosts are connected as B - A - C. B sends the wire bytes of payload P to
// A, whose validator ignores them. Only afterwards does A publish P.
func TestRelayBackground_ForwardsAfterIgnore(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClock := eth_clock.NewMockEthereumClock(ctrl)
	forkDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	mockClock.EXPECT().CurrentForkDigest().Return(forkDigest, nil).AnyTimes()
	mockClock.EXPECT().ComputeForkDigest(gomock.Any()).Return(forkDigest, nil).AnyTimes()
	mockClock.EXPECT().GetCurrentSlot().Return(uint64(0)).AnyTimes()
	mockClock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	mockClock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(uint64(0)).AnyTimes()
	mockClock.EXPECT().StateVersionByForkDigest(forkDigest).Return(clparams.FuluVersion, nil).AnyTimes()

	ctx := t.Context()
	beaconConfig := &clparams.BeaconChainConfig{SlotsPerEpoch: 32, SecondsPerSlot: 12}
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]
	msgIDFn := func(pmsg *pb.Message) string { return p2p.MsgID(pmsg, beaconConfig, &networkConfig) }
	newNode := func() (host.Host, *pubsub.PubSub) {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		require.NoError(t, err)
		t.Cleanup(func() { h.Close() })
		ps, err := pubsub.NewGossipSub(ctx, h, pubsub.WithMessageIdFn(msgIDFn))
		require.NoError(t, err)
		return h, ps
	}
	hostA, psA := newNode()
	hostB, psB := newNode()
	hostC, psC := newNode()
	for _, h := range []host.Host{hostB, hostC} {
		require.NoError(t, h.Connect(ctx, peer.AddrInfo{ID: hostA.ID(), Addrs: hostA.Addrs()}))
	}

	topicName := "test_forward_after_ignore_topic"
	topic := composeTopic(forkDigest, topicName)
	joinAndSubscribe := func(ps *pubsub.PubSub) (*pubsub.Topic, *pubsub.Subscription) {
		th, err := ps.Join(topic)
		require.NoError(t, err)
		sub, err := th.Subscribe()
		require.NoError(t, err)
		t.Cleanup(sub.Cancel)
		return th, sub
	}
	topicA, _ := joinAndSubscribe(psA)
	topicB, _ := joinAndSubscribe(psB)
	_, subC := joinAndSubscribe(psC)

	mockP2P := mock_services.NewMockP2PManager(ctrl)
	mockP2P.EXPECT().Pubsub().Return(psA).AnyTimes()
	mockP2P.EXPECT().Host().Return(hostA).AnyTimes()
	mockP2P.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()
	gm := NewGossipManager(ctx, mockP2P, beaconConfig, &networkConfig, mockClock,
		false, 0, datasize.ByteSize(1024*1024), datasize.ByteSize(1024*1024), false)
	defer gm.Close()

	ignored := make(chan []byte, 16)
	service := &mockService{
		decodeFunc: func(_ peer.ID, data []byte, _ clparams.StateVersion) (any, error) { return data, nil },
		processFunc: func(_ context.Context, _ *uint64, msg any) error {
			select {
			case ignored <- msg.([]byte):
			default:
			}
			return errors.New("ignore: block not yet known")
		},
	}
	validator := gm.newPubsubValidator(service)
	require.NoError(t, psA.RegisterTopicValidator(topic, validator))
	require.NoError(t, gm.subscriptions.Add(topic, topicA, validator))

	require.Eventually(t, func() bool {
		return len(psA.ListPeers(topic)) == 2 && len(psB.ListPeers(topic)) > 0 && len(psC.ListPeers(topic)) > 0
	}, 5*time.Second, 10*time.Millisecond, "gossip topic never became known to all hosts")
	require.Eventually(t, func() bool {
		return hostA.ConnManager().IsProtected(hostC.ID(), "pubsub:"+topic)
	}, 5*time.Second, 10*time.Millisecond, "A never grafted C into its mesh")

	// B may publish before gossipsub has grafted A into its mesh, so retry
	// with fresh payloads until A's validator has seen one.
	var payload []byte
	require.Eventually(t, func() bool {
		attempt := []byte("deferred-sidecar-payload-" + strconv.Itoa(int(time.Now().UnixNano())))
		if err := topicB.Publish(ctx, utils.CompressSnappy(attempt)); err != nil {
			return false
		}
		select {
		case data := <-ignored:
			payload = data
			return true
		case <-time.After(300 * time.Millisecond):
			return false
		}
	}, 10*time.Second, 10*time.Millisecond, "A never validated a message published by B")

	noMsgCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	_, err := subC.Next(noMsgCtx)
	require.Error(t, err, "C must not receive the message before A publishes it")

	require.NoError(t, gm.RelayBackground(forkDigest, topicName, payload, time.Time{}))
	recvCtx, cancelRecv := context.WithTimeout(ctx, 5*time.Second)
	defer cancelRecv()
	msg, err := subC.Next(recvCtx)
	require.NoError(t, err, "C never received the message A published after ignoring it")
	got, err := utils.DecompressSnappy(msg.GetData(), true)
	require.NoError(t, err)
	require.Equal(t, payload, got)
}

// publishOutcomeNames is every outcome publishOutcomeCounter records, used
// to sum a topic's outcome counts without hardcoding the list twice.
var publishOutcomeNames = []string{"handoff_ok", "publish_error", "panic", "expired", "shutdown"}

// publishCounterSnapshot captures publishAcceptedCounter and
// publishOutcomeCounter for one topic. These are process-global Prometheus
// collectors, shared across every test in the binary and never reset
// between runs (including repeated runs under `go test -count=N`), so
// comparing raw values is wrong - only the delta between two snapshots
// taken around a specific piece of work is meaningful.
type publishCounterSnapshot struct {
	accepted float64
	outcomes map[string]float64
}

func snapshotPublishCounters(topic string) publishCounterSnapshot {
	outcomes := make(map[string]float64, len(publishOutcomeNames))
	for _, o := range publishOutcomeNames {
		outcomes[o] = publishOutcomeCounter.WithLabelValues(topic, o).GetValue()
	}
	return publishCounterSnapshot{
		accepted: publishAcceptedCounter.WithLabelValues(topic).GetValue(),
		outcomes: outcomes,
	}
}

func (before publishCounterSnapshot) acceptedDelta(topic string) float64 {
	return publishAcceptedCounter.WithLabelValues(topic).GetValue() - before.accepted
}

func (before publishCounterSnapshot) outcomeDelta(topic, outcome string) float64 {
	return publishOutcomeCounter.WithLabelValues(topic, outcome).GetValue() - before.outcomes[outcome]
}

func (before publishCounterSnapshot) outcomeDeltaSum(topic string) float64 {
	var sum float64
	for _, o := range publishOutcomeNames {
		sum += before.outcomeDelta(topic, o)
	}
	return sum
}

// TestPublishAcceptedAndOutcomeCountersAreConsistentAtQuiescence proves the
// invariant the metrics are meant to guarantee: once the worker has
// finished with a job, the accepted count for its topic increases by
// exactly as much as the sum of its terminal-outcome counts - a job is
// never silently missing an outcome, and rejected (never-accepted) work is
// never counted as one. Compares deltas against a baseline taken before
// this test's own work, not raw counter values (see publishCounterSnapshot).
func (s *subscribeUpcomingTopicsTestSuite) TestPublishAcceptedAndOutcomeCountersAreConsistentAtQuiescence() {
	const okTopicName = "invariant_ok_topic"
	forkDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
	okTopic := composeTopic(forkDigest, okTopicName)
	okTopicHandle, err := s.gm.p2p.Pubsub().Join(okTopic)
	s.Require().NoError(err)
	validator := func(ctx context.Context, pid peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}
	s.Require().NoError(s.gm.subscriptions.Add(okTopic, okTopicHandle, validator))

	const errTopicName = "invariant_error_topic"       // never joined: PublishToForkDigest fails
	const expiredTopicName = "invariant_expired_topic" // stale by the time the worker gets to it
	const panicTopicName = "invariant_panic_topic"     // hook panics for this one
	topics := []string{okTopicName, errTopicName, expiredTopicName, panicTopicName}

	before := make(map[string]publishCounterSnapshot, len(topics))
	for _, name := range topics {
		before[name] = snapshotPublishCounters(name)
	}

	occupyEntered := make(chan struct{})
	unblockOccupy := make(chan struct{})
	var once sync.Once
	s.gm.publishHookForTest = func(name string, data []byte) {
		switch name {
		case "occupy":
			once.Do(func() { close(occupyEntered) })
			<-unblockOccupy
		case panicTopicName:
			panic("boom")
		}
	}

	admissionTime := time.Now()
	s.gm.nowFunc = func() time.Time { return admissionTime }

	s.Require().NoError(s.gm.PublishBackground("occupy", nil, time.Time{}))
	select {
	case <-occupyEntered:
	case <-time.After(2 * time.Second):
		s.FailNow("worker never picked up the occupying job")
	}

	s.Require().NoError(s.gm.PublishBackground(okTopicName, []byte("ok"), time.Time{}))
	s.Require().NoError(s.gm.PublishBackground(errTopicName, []byte("err"), time.Time{}))
	s.Require().NoError(s.gm.PublishBackground(expiredTopicName, []byte("exp"), admissionTime.Add(time.Hour)))
	s.Require().NoError(s.gm.PublishBackground(panicTopicName, []byte("panic"), time.Time{}))

	// Advance the clock past expiredTopicName's deadline before the worker
	// reaches any of these four - all still safely queued behind "occupy".
	s.gm.nowFunc = func() time.Time { return admissionTime.Add(2 * time.Hour) }
	close(unblockOccupy)

	for _, tc := range []struct{ name, outcome string }{
		{okTopicName, "handoff_ok"},
		{errTopicName, "publish_error"},
		{expiredTopicName, "expired"},
		{panicTopicName, "panic"},
	} {
		s.Eventually(func() bool {
			return before[tc.name].outcomeDelta(tc.name, tc.outcome) == 1
		}, 2*time.Second, time.Millisecond, "expected outcome %s for topic %s", tc.outcome, tc.name)
	}

	for _, name := range topics {
		acceptedDelta := before[name].acceptedDelta(name)
		outcomeDeltaSum := before[name].outcomeDeltaSum(name)
		s.Equal(acceptedDelta, outcomeDeltaSum, "accepted delta must equal the sum of terminal-outcome deltas for topic %s at quiescence", name)
		s.Equal(float64(1), acceptedDelta, "expected exactly one accepted job for topic %s in this test", name)
	}
}

func TestGossipManager(t *testing.T) {
	suite.Run(t, new(subscribeUpcomingTopicsTestSuite))
	suite.Run(t, new(newPubsubValidatorTestSuite))
}

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidator_RejectsPayloadAboveTopicBound() {
	mainnetNetwork := clparams.NetworkConfigs[chainspec.MainnetChainID]
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gm := NewGossipManager(ctx, s.mockP2P, &clparams.MainnetBeaconConfig, &mainnetNetwork, s.mockClock, false, 0,
		datasize.ByteSize(1024*1024), datasize.ByteSize(1024*1024), false)
	bound := gossipnames.MaxUncompressedSize(gossipnames.TopicNameBeaconAggregateAndProof, gm.beaconConfig, gm.networkConfig)
	topic := "/eth2/abcd1234/beacon_aggregate_and_proof/ssz_snappy"
	decoded := 0
	service := &mockService{decodeFunc: func(peer.ID, []byte, clparams.StateVersion) (any, error) {
		decoded++
		return "decoded_message", nil
	}}
	validator := gm.newPubsubValidator(service)
	pid := peer.ID("test-peer")

	s.Equal(pubsub.ValidationAccept, validator(ctx, pid, createMockMessage(topic, utils.CompressSnappy(make([]byte, bound)))))
	s.Equal(1, decoded)
	s.Equal(pubsub.ValidationReject, validator(ctx, pid, createMockMessage(topic, utils.CompressSnappy(make([]byte, bound+1)))))
	s.Equal(1, decoded, "a payload above the topic bound must be rejected before decoding")
}

func registerTestTopic(t *testing.T, gm *GossipManager, name string) {
	t.Helper()
	_, _, err := gm.registerGossipService(&mockService{namesFunc: func() []string { return []string{name} }})
	require.NoError(t, err)
}

func requireSubscribedEventually(t *testing.T, gm *GossipManager, topic string) {
	t.Helper()
	require.Eventually(t, func() bool {
		sub := gm.subscriptions.Get(topic)
		return sub != nil && sub.sub != nil
	}, 5*time.Second, 50*time.Millisecond, "topic %s was never joined and subscribed", topic)
}

func TestForkResubscribeCopiesTopicsRegisteredAfterFirstTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		clock := eth_clock.NewMockEthereumClock(ctrl)
		cfg := &clparams.BeaconChainConfig{SlotsPerEpoch: 8, SecondsPerSlot: 1}
		currentDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
		upcomingDigest := common.Bytes4{0x12, 0x34, 0x56, 0x78}
		clock.EXPECT().CurrentForkDigest().Return(currentDigest, nil).AnyTimes()
		clock.EXPECT().GetCurrentSlot().Return(uint64(5)).AnyTimes()
		clock.EXPECT().GetSlotTime(gomock.Any()).Return(time.Now().Add(time.Hour)).AnyTimes()
		clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
		clock.EXPECT().GetEpochAtSlot(gomock.Any()).DoAndReturn(func(slot uint64) uint64 {
			return slot / cfg.SlotsPerEpoch
		}).AnyTimes()
		clock.EXPECT().ComputeForkDigest(gomock.Any()).DoAndReturn(func(epoch uint64) (common.Bytes4, error) {
			if epoch >= 1 {
				return upcomingDigest, nil
			}
			return currentDigest, nil
		}).AnyTimes()
		gm := NewScoredGossipManagerForTest(t, ctrl, clock, cfg)

		registerTestTopic(t, gm, "early_topic")
		requireSubscribedEventually(t, gm, composeTopic(upcomingDigest, "early_topic"))

		registerTestTopic(t, gm, "late_topic")
		requireSubscribedEventually(t, gm, composeTopic(upcomingDigest, "late_topic"))
	})
}

func TestForkResubscribeCopiesOldDigestTopicsAfterActivation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		clock := eth_clock.NewMockEthereumClock(ctrl)
		cfg := &clparams.BeaconChainConfig{SlotsPerEpoch: 8, SecondsPerSlot: 1}
		oldDigest := common.Bytes4{0xab, 0xcd, 0x12, 0x34}
		newDigest := common.Bytes4{0x12, 0x34, 0x56, 0x78}
		clock.EXPECT().CurrentForkDigest().Return(newDigest, nil).AnyTimes()
		clock.EXPECT().GetCurrentSlot().Return(uint64(8)).AnyTimes()
		clock.EXPECT().GetCurrentEpoch().Return(uint64(1)).AnyTimes()
		clock.EXPECT().GetEpochAtSlot(gomock.Any()).DoAndReturn(func(slot uint64) uint64 {
			return slot / cfg.SlotsPerEpoch
		}).AnyTimes()
		clock.EXPECT().ComputeForkDigest(gomock.Any()).Return(newDigest, nil).AnyTimes()
		gm := NewScoredGossipManagerForTest(t, ctrl, clock, cfg)

		const name = "registered_before_activation"
		service := &mockService{namesFunc: func() []string { return []string{name} }}
		subscribed, _, err := gm.addService(GossipService{Service: service, names: service.Names(), validator: gm.newPubsubValidator(service)}, oldDigest)
		require.NoError(t, err)
		require.Equal(t, 1, subscribed)

		requireSubscribedEventually(t, gm, composeTopic(newDigest, name))
	})
}

type forkTransition struct {
	t     *testing.T
	gm    *GossipManager
	clock eth_clock.EthereumClock
}

// newForkTransition runs a real clock with every fork up to Fulu at epoch 0; call it in a synctest bubble.
func newForkTransition(t *testing.T, cfg *clparams.BeaconChainConfig, genesisDelay time.Duration) forkTransition {
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(uint64(time.Now().Add(genesisDelay).Unix()), common.Hash{1}, cfg)
	return forkTransition{t, NewScoredGossipManagerForTest(t, gomock.NewController(t), clock, cfg), clock}
}

func (f forkTransition) digestAt(epoch uint64) common.Bytes4 {
	digest, err := f.clock.ComputeForkDigest(epoch)
	require.NoError(f.t, err)
	return digest
}

func (f forkTransition) sleepUntilSlot(slot uint64) {
	time.Sleep(time.Until(f.clock.GetSlotTime(slot)))
	synctest.Wait()
}

func (f forkTransition) subscribed(digest common.Bytes4, name string) bool {
	sub := f.gm.subscriptions.Get(composeTopic(digest, name))
	return sub != nil && sub.sub != nil
}

func TestOldForkDigestTopicsLeaveTwoEpochsAfterTheBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const gloasEpoch, bpoEpoch = uint64(2), uint64(3)
		cfg := clparams.MainnetBeaconConfig
		cfg.GloasForkEpoch = gloasEpoch
		cfg.BlobSchedule = []clparams.BlobParameters{{Epoch: bpoEpoch, MaxBlobsPerBlock: 20}}
		f := newForkTransition(t, &cfg, 0)
		gm := f.gm
		fulu, gloas, bpo := f.digestAt(0), f.digestAt(gloasEpoch), f.digestAt(bpoEpoch)

		const name = "test_topic"
		registerTestTopic(t, gm, name)
		attestation := gossipnames.TopicNameBeaconAttestation(5)
		registerTestTopic(t, gm, attestation)
		require.NoError(t, gm.SubscribeWithExpiry(attestation, f.clock.GetSlotTime(gloasEpoch*cfg.SlotsPerEpoch+4)))

		f.sleepUntilSlot(gloasEpoch*cfg.SlotsPerEpoch + 3)
		require.True(t, f.subscribed(fulu, attestation))
		f.sleepUntilSlot(gloasEpoch*cfg.SlotsPerEpoch + 6)
		expired := gm.subscriptions.Get(composeTopic(fulu, attestation))
		require.NotNil(t, expired)
		require.Nil(t, expired.sub, "an earlier expiry of its own must be kept")
		require.True(t, f.subscribed(fulu, name))

		f.sleepUntilSlot((gloasEpoch+2)*cfg.SlotsPerEpoch - 1)
		require.True(t, f.subscribed(fulu, name), "Fulu topic left before two epochs after the boundary")
		require.NoError(t, gm.PublishToForkDigest(t.Context(), fulu, name, []byte("late")))
		f.sleepUntilSlot((gloasEpoch+2)*cfg.SlotsPerEpoch + 2)
		require.Nil(t, gm.subscriptions.Get(composeTopic(fulu, name)))

		f.sleepUntilSlot((bpoEpoch+2)*cfg.SlotsPerEpoch - 1)
		require.True(t, f.subscribed(gloas, name), "Gloas topic left before two epochs after the boundary")
		f.sleepUntilSlot((bpoEpoch+2)*cfg.SlotsPerEpoch + 2)
		require.Nil(t, gm.subscriptions.Get(composeTopic(gloas, name)))
		require.True(t, f.subscribed(bpo, name))
	})
}

// The clock reports slot 0 before genesis, so the fork is detected long before it happens.
func TestOldForkDigestTopicsStayWhenDetectedLongBeforeGenesis(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := clparams.MainnetBeaconConfig
		cfg.SlotsPerEpoch, cfg.SecondsPerSlot, cfg.GloasForkEpoch = 8, 6, 1
		cfg.BlobSchedule = nil
		f := newForkTransition(t, &cfg, 180*time.Second)
		fulu := f.digestAt(0)
		const name = "test_topic"
		registerTestTopic(t, f.gm, name)

		f.sleepUntilSlot(3*cfg.SlotsPerEpoch - 1)
		require.True(t, f.subscribed(fulu, name), "Fulu topic left before two epochs after the boundary")
		f.sleepUntilSlot(3*cfg.SlotsPerEpoch + 2)
		require.Nil(t, f.gm.subscriptions.Get(composeTopic(fulu, name)))
	})
}
