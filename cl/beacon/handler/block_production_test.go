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

package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/holiman/uint256"
	libp2ppeer "github.com/libp2p/go-libp2p/core/peer"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	state_mock "github.com/erigontech/erigon/cl/abstract/mock_services"
	aggregation_mock "github.com/erigontech/erigon/cl/aggregation/mock_services"
	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/builder"
	builder_mock "github.com/erigontech/erigon/cl/beacon/builder/mock_services"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	sync_mock_services "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	blob_storage_mock "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	forkchoice_mock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	gossip_mock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	clservices "github.com/erigontech/erigon/cl/phase1/network/services"
	network_services_mock "github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/transition/machine"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/attestation_producer"
	sync_pool_mock "github.com/erigontech/erigon/cl/validator/sync_contribution_pool/mock_services"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	dbversion "github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/engineapi/engine_helpers"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/p2p/enode"
)

var _ serviceinterface.Service[*cltypes.SignedExecutionPayloadBid] = acceptingExecutionPayloadBidService{}

func TestNewAttestationCandidateUsesGloasParentHeaderSlot(t *testing.T) {
	ctrl := gomock.NewController(t)
	s := state_mock.NewMockBeaconState(ctrl)
	cfg := clparams.MainnetBeaconConfig
	data := &solid.AttestationData{Slot: 10}
	attestation := &solid.Attestation{Data: data}
	wantErr := errors.New("stop after parent slot observation")

	s.EXPECT().BaseRewardPerIncrement().Return(uint64(0))
	s.EXPECT().BeaconConfig().Return(&cfg).AnyTimes()
	s.EXPECT().Slot().Return(uint64(12)).AnyTimes()
	s.EXPECT().Version().Return(clparams.GloasVersion)
	s.EXPECT().GetLatestExecutionPayloadBid().Return(&cltypes.ExecutionPayloadBid{Slot: 9}).AnyTimes()
	s.EXPECT().LatestBlockHeader().Return(cltypes.BeaconBlockHeader{Slot: 11}).AnyTimes()
	s.EXPECT().GetAttestationParticipationFlagIndicies(data, uint64(2), uint64(11), false).Return(nil, wantErr)

	_, err := newAttestationCandidate(s, attestation)
	require.ErrorIs(t, err, wantErr)
}

func TestNewAttestationCandidateRecordsOnlyNewFlags(t *testing.T) {
	ctrl := gomock.NewController(t)
	s := state_mock.NewMockBeaconState(ctrl)
	cfg := clparams.MainnetBeaconConfig
	data := &solid.AttestationData{Slot: 32, Target: solid.Checkpoint{Epoch: 1}}
	attestation := &solid.Attestation{Data: data}

	s.EXPECT().BaseRewardPerIncrement().Return(uint64(10))
	s.EXPECT().BeaconConfig().Return(&cfg).AnyTimes()
	s.EXPECT().Slot().Return(uint64(33)).AnyTimes()
	s.EXPECT().Version().Return(clparams.ElectraVersion).AnyTimes()
	s.EXPECT().GetAttestationParticipationFlagIndicies(data, uint64(1), uint64(0), false).Return([]uint8{0, 1, 2}, nil)
	s.EXPECT().GetAttestingIndicies(attestation, true).Return([]uint64{5, 6, 7}, nil)
	s.EXPECT().EpochParticipationForValidatorIndex(true, 5).Return(cltypes.ParticipationFlags(0b001))
	s.EXPECT().EpochParticipationForValidatorIndex(true, 6).Return(cltypes.ParticipationFlags(0))
	s.EXPECT().EpochParticipationForValidatorIndex(true, 7).Return(cltypes.ParticipationFlags(0b111))
	s.EXPECT().ValidatorEffectiveBalance(5).Return(32*cfg.EffectiveBalanceIncrement, nil)
	s.EXPECT().ValidatorEffectiveBalance(6).Return(64*cfg.EffectiveBalanceIncrement, nil)

	candidate, err := newAttestationCandidate(s, attestation)
	require.NoError(t, err)
	require.True(t, candidate.currentEpoch)
	require.Equal(t, []uint64{5, 6}, candidate.attesters)
	require.Equal(t, []uint64{320, 640}, candidate.baseRewards)
	require.Equal(t, []uint8{0b110, 0b111}, candidate.newFlags)
}

func TestNewAttestationCandidateReservesNothingWithoutNewFlags(t *testing.T) {
	ctrl := gomock.NewController(t)
	s := state_mock.NewMockBeaconState(ctrl)
	cfg := clparams.MainnetBeaconConfig
	data := &solid.AttestationData{Slot: 32, Target: solid.Checkpoint{Epoch: 1}}
	attestation := &solid.Attestation{Data: data}
	attesters := make([]uint64, 425)
	for i := range attesters {
		attesters[i] = uint64(i)
	}

	s.EXPECT().BaseRewardPerIncrement().Return(uint64(10))
	s.EXPECT().BeaconConfig().Return(&cfg).AnyTimes()
	s.EXPECT().Slot().Return(uint64(33)).AnyTimes()
	s.EXPECT().Version().Return(clparams.ElectraVersion).AnyTimes()
	s.EXPECT().GetAttestationParticipationFlagIndicies(data, uint64(1), uint64(0), false).Return([]uint8{0, 1, 2}, nil)
	s.EXPECT().GetAttestingIndicies(attestation, true).Return(attesters, nil)
	s.EXPECT().EpochParticipationForValidatorIndex(true, gomock.Any()).Return(cltypes.ParticipationFlags(0b111)).Times(len(attesters))

	candidate, err := newAttestationCandidate(s, attestation)
	require.NoError(t, err)
	require.Zero(t, cap(candidate.attesters))
	require.Zero(t, cap(candidate.baseRewards))
	require.Zero(t, cap(candidate.newFlags))
}

func TestNewAttestationCandidateReadsPreviousEpochParticipation(t *testing.T) {
	ctrl := gomock.NewController(t)
	s := state_mock.NewMockBeaconState(ctrl)
	cfg := clparams.MainnetBeaconConfig
	data := &solid.AttestationData{Slot: 31, Target: solid.Checkpoint{Epoch: 0}}
	attestation := &solid.Attestation{Data: data}

	s.EXPECT().BaseRewardPerIncrement().Return(uint64(10))
	s.EXPECT().BeaconConfig().Return(&cfg).AnyTimes()
	s.EXPECT().Slot().Return(uint64(33)).AnyTimes()
	s.EXPECT().Version().Return(clparams.ElectraVersion).AnyTimes()
	s.EXPECT().GetAttestationParticipationFlagIndicies(data, uint64(2), uint64(0), false).Return([]uint8{0, 1}, nil)
	s.EXPECT().GetAttestingIndicies(attestation, true).Return([]uint64{5}, nil)
	s.EXPECT().EpochParticipationForValidatorIndex(false, 5).Return(cltypes.ParticipationFlags(0b001))
	s.EXPECT().ValidatorEffectiveBalance(5).Return(32*cfg.EffectiveBalanceIncrement, nil)

	candidate, err := newAttestationCandidate(s, attestation)
	require.NoError(t, err)
	require.False(t, candidate.currentEpoch)
	require.Equal(t, []uint8{0b010}, candidate.newFlags)
}

type publishingBlockKey struct {
	proposer uint64
	slot     uint64
}

type publishingSeenBlock struct {
	signedRoot    common.Hash
	replayAllowed bool
}

type replayableBlockService struct {
	*network_services_mock.MockBlockService
	mu        sync.Mutex
	pending   map[publishingBlockKey]common.Hash
	seen      map[publishingBlockKey]publishingSeenBlock
	scheduled chan struct{}
}

type completedPublishedBlockJob struct {
	err error
}

type waitingPublishedBlockJob struct {
	waiting chan struct{}
}

func (j waitingPublishedBlockJob) Wait(ctx context.Context) error {
	close(j.waiting)
	<-ctx.Done()
	return ctx.Err()
}

type evictingSelfBuildPayloadCache struct{}

func (evictingSelfBuildPayloadCache) Add(common.Hash, *selfBuildPayload) bool {
	return true
}

func (evictingSelfBuildPayloadCache) Get(common.Hash) (*selfBuildPayload, bool) {
	return nil, false
}

type evictingBlobBundleCache struct{}

func (evictingBlobBundleCache) Add(common.Bytes48, BlobBundle) bool { return true }

func (evictingBlobBundleCache) Get(common.Bytes48) (BlobBundle, bool) {
	return BlobBundle{}, false
}

func (j completedPublishedBlockJob) Wait(context.Context) error { return j.err }

func startBuilderHandoffWindow(handler *ApiHandler, slot uint64) {
	genesisTime := uint64(time.Now().Unix()) - slot*handler.beaconChainCfg.SecondsPerSlot
	handler.ethClock = eth_clock.NewEthereumClock(genesisTime, common.Hash{}, handler.beaconChainCfg)
}

type synchronousPublishedBlockService struct {
	*replayableBlockService
}

func (s *synchronousPublishedBlockService) SchedulePublishedBlockForLaterProcessing(_ *cltypes.SignedBeaconBlock, store func(context.Context) error) clservices.PublishedBlockJob {
	return completedPublishedBlockJob{err: store(context.Background())}
}

func (s *replayableBlockService) ValidateGossip(_ context.Context, block *cltypes.SignedBeaconBlock) error {
	root, err := block.HashSSZ()
	if err != nil {
		return err
	}
	key := publishingBlockKey{proposer: block.Block.ProposerIndex, slot: block.Block.Slot}
	s.mu.Lock()
	defer s.mu.Unlock()
	if seen, ok := s.seen[key]; ok {
		if seen.signedRoot == common.Hash(root) && seen.replayAllowed {
			seen.replayAllowed = false
			s.seen[key] = seen
			return nil
		}
		return fmt.Errorf("%w: block already seen for proposer and slot", clservices.ErrIgnore)
	}
	if _, ok := s.pending[key]; ok {
		return fmt.Errorf("%w: block reservation pending for proposer and slot", clservices.ErrIgnore)
	}
	s.pending[key] = common.Hash(root)
	return nil
}

func (s *replayableBlockService) CommitGossipReservation(block *cltypes.SignedBeaconBlock) {
	key := publishingBlockKey{proposer: block.Block.ProposerIndex, slot: block.Block.Slot}
	s.mu.Lock()
	defer s.mu.Unlock()
	if root, ok := s.pending[key]; ok {
		s.seen[key] = publishingSeenBlock{signedRoot: root}
		delete(s.pending, key)
	}
}

func (s *replayableBlockService) ReleaseGossipReservation(block *cltypes.SignedBeaconBlock) {
	root, err := block.HashSSZ()
	if err != nil {
		return
	}
	key := publishingBlockKey{proposer: block.Block.ProposerIndex, slot: block.Block.Slot}
	s.mu.Lock()
	if _, ok := s.pending[key]; ok {
		delete(s.pending, key)
	} else if seen, ok := s.seen[key]; ok && seen.signedRoot == common.Hash(root) {
		seen.replayAllowed = true
		s.seen[key] = seen
	}
	s.mu.Unlock()
}

func (s *replayableBlockService) ScheduleBlockForLaterProcessing(*cltypes.SignedBeaconBlock) {
	s.scheduled <- struct{}{}
}

func (s *replayableBlockService) SchedulePublishedBlockForLaterProcessing(*cltypes.SignedBeaconBlock, func(context.Context) error) clservices.PublishedBlockJob {
	s.scheduled <- struct{}{}
	return completedPublishedBlockJob{}
}

type failFirstSidecarGossip struct {
	*gossip_mock.MockGossip
	mu              sync.Mutex
	blockPublishes  int
	failBlockAt     int
	sidecarAttempts int
}

type unavailableUpdateDB struct {
	kv.RwDB
}

func (db unavailableUpdateDB) Update(context.Context, func(kv.RwTx) error) error {
	return errors.New("database unavailable")
}

type installingForkchoice struct {
	forkchoice.ForkChoiceStorage
	headers      map[common.Hash]*cltypes.BeaconBlockHeader
	blocks       map[common.Hash]*cltypes.SignedBeaconBlock
	onBlockCalls int
	afterOnBlock func()
}

type conflictAfterValidationForkchoice struct {
	forkchoice.ForkChoiceStorage
	conflict bool
}

type rejectingOnBlockForkchoice struct {
	forkchoice.ForkChoiceStorage
	err error
}

func (f *rejectingOnBlockForkchoice) OnBlock(context.Context, *cltypes.SignedBeaconBlock, bool, bool, bool) error {
	return f.err
}

var errNewPayloadRecorded = errors.New("newPayload recorded")

type newPayloadRecordingForkchoice struct {
	forkchoice.ForkChoiceStorage
	newPayload []bool
}

func (f *newPayloadRecordingForkchoice) OnBlock(_ context.Context, _ *cltypes.SignedBeaconBlock, newPayload, _, _ bool) error {
	f.newPayload = append(f.newPayload, newPayload)
	return errNewPayloadRecorded
}

func (f *newPayloadRecordingForkchoice) OnBlockWithEquivocationCheck(ctx context.Context, block *cltypes.SignedBeaconBlock, newPayload, fullValidation, checkDataAvailability bool) error {
	return f.OnBlock(ctx, block, newPayload, fullValidation, checkDataAvailability)
}

func (f *conflictAfterValidationForkchoice) OnBlockWithEquivocationCheck(context.Context, *cltypes.SignedBeaconBlock, bool, bool, bool) error {
	f.conflict = true
	return fmt.Errorf("%w: block conflicts with a previously validated proposal", forkchoice.ErrBlockInvalid)
}

func (f *conflictAfterValidationForkchoice) HasBlockEquivocation(uint64, uint64, common.Hash) bool {
	return f.conflict
}

func (f *installingForkchoice) GetHeader(root common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	header, ok := f.headers[root]
	return header, ok
}

func (f *installingForkchoice) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	block, ok := f.blocks[root]
	return block, ok
}

func (f *installingForkchoice) OnBlock(_ context.Context, block *cltypes.SignedBeaconBlock, _, _, _ bool) error {
	root, err := block.Block.HashSSZ()
	if err != nil {
		return err
	}
	f.headers[root] = block.SignedBeaconBlockHeader().Header.Copy()
	f.blocks[root] = block
	f.onBlockCalls++
	if f.afterOnBlock != nil {
		f.afterOnBlock()
	}
	return nil
}

func (g *failFirstSidecarGossip) Publish(_ context.Context, topic string, _ []byte) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if topic == gossip.TopicNameBeaconBlock {
		g.blockPublishes++
		if g.blockPublishes == g.failBlockAt {
			return errors.New("block unavailable")
		}
		return nil
	}
	g.sidecarAttempts++
	if g.sidecarAttempts == 1 {
		return errors.New("sidecar unavailable")
	}
	return nil
}

func (g *failFirstSidecarGossip) PublishToForkDigest(ctx context.Context, _ common.Bytes4, topic string, data []byte) error {
	return g.Publish(ctx, topic, data)
}

type acceptingExecutionPayloadBidService struct{}

func (acceptingExecutionPayloadBidService) Names() []string { return nil }

func (acceptingExecutionPayloadBidService) DecodeGossipMessage(libp2ppeer.ID, []byte, clparams.StateVersion) (*cltypes.SignedExecutionPayloadBid, error) {
	return nil, nil
}

func (acceptingExecutionPayloadBidService) ProcessMessage(context.Context, *uint64, *cltypes.SignedExecutionPayloadBid) error {
	return nil
}

func (acceptingExecutionPayloadBidService) ValidateBid(context.Context, *cltypes.SignedExecutionPayloadBid) error {
	return nil
}

func TestStoreDataColumnSidecars(t *testing.T) {
	ctrl := gomock.NewController(t)
	storage := blob_storage_mock.NewMockDataColumnStorage(ctrl)
	handler := &ApiHandler{columnStorage: storage}
	root := common.Hash{1}
	column := &cltypes.DataColumnSidecar{Index: 7}

	storage.EXPECT().WriteColumnSidecarsBatch(gomock.Any(), root, []*cltypes.DataColumnSidecar{column}).Return(nil)
	require.NoError(t, handler.storeDataColumnSidecars(context.Background(), 1, root, []*cltypes.DataColumnSidecar{column}))
}

func TestStoreDataColumnSidecarsRejectsInvalidInput(t *testing.T) {
	root := common.Hash{1}
	require.NoError(t, (&ApiHandler{}).storeDataColumnSidecars(context.Background(), 1, root, nil))
	require.NoError(t, (&ApiHandler{}).writeColumnSidecarsBatched(context.Background(), 1, root, nil))
	require.Error(t, (&ApiHandler{}).storeDataColumnSidecars(context.Background(), 1, root, []*cltypes.DataColumnSidecar{{}}))
	require.Error(t, (&ApiHandler{}).storeDataColumnSidecars(context.Background(), 1, root, []*cltypes.DataColumnSidecar{nil}))
	require.Error(t, (&ApiHandler{columnStorage: blob_storage_mock.NewMockDataColumnStorage(gomock.NewController(t))}).storeDataColumnSidecars(
		context.Background(), 1, root, []*cltypes.DataColumnSidecar{{Index: math.MaxUint64}},
	))
}

func TestStoreDataColumnSidecarsWritesNothingWhenALaterSidecarIsInvalid(t *testing.T) {
	root := common.Hash{1}
	valid := &cltypes.DataColumnSidecar{Index: 7}
	for name, invalid := range map[string]*cltypes.DataColumnSidecar{
		"nil":                  nil,
		"index above MaxInt64": {Index: math.MaxInt64 + 1},
	} {
		t.Run(name, func(t *testing.T) {
			noWritesExpected := blob_storage_mock.NewMockDataColumnStorage(gomock.NewController(t))
			handler := &ApiHandler{columnStorage: noWritesExpected}

			err := handler.storeDataColumnSidecars(t.Context(), 1, root, []*cltypes.DataColumnSidecar{valid, invalid})

			require.Error(t, err)
		})
	}
}

var errInjectedColumnFsFailure = errors.New("injected column filesystem failure")

// faultyColumnFs fails the failRenameAt-th Rename once, and every Create of a path ending in
// one of failCreateSuffixes.
type faultyColumnFs struct {
	afero.Fs
	renames            atomic.Int32
	createFailures     atomic.Int32
	failRenameAt       int32
	failCreateSuffixes []string
}

func (f *faultyColumnFs) Rename(oldname, newname string) error {
	if f.renames.Add(1) == f.failRenameAt {
		return errInjectedColumnFsFailure
	}
	return f.Fs.Rename(oldname, newname)
}

func (f *faultyColumnFs) Create(name string) (afero.File, error) {
	if slices.ContainsFunc(f.failCreateSuffixes, func(suffix string) bool { return strings.HasSuffix(name, suffix) }) {
		return nil, fmt.Errorf("%w: create failure %d", errInjectedColumnFsFailure, f.createFailures.Add(1))
	}
	return f.Fs.Create(name)
}

type realColumnStoreFixture struct {
	handler *ApiHandler
	events  chan *beaconevents.EventStream
	warns   func() string
}

func newRealColumnStoreFixture(t *testing.T, fs afero.Fs) *realColumnStoreFixture {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	emitters := beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, cfg.NumberOfColumns)
	subscription := emitters.Operation().Subscribe(events)
	t.Cleanup(subscription.Unsubscribe)

	return &realColumnStoreFixture{
		handler: &ApiHandler{columnStorage: blob_storage.NewDataColumnStore(fs, &cfg, emitters)},
		events:  events,
		warns:   captureProductionLogs(t),
	}
}

func (f *realColumnStoreFixture) eventIndices() []uint64 {
	var indices []uint64
	for len(f.events) > 0 {
		event := <-f.events
		if event.Event == beaconevents.OpDataColumnSidecar {
			indices = append(indices, event.Data.(*beaconevents.DataColumnSidecarData).Index)
		}
	}
	return indices
}

func (f *realColumnStoreFixture) savedColumns(t *testing.T, slot uint64, root common.Hash) []uint64 {
	t.Helper()
	saved, err := f.handler.columnStorage.GetSavedColumnIndex(t.Context(), slot, root)
	require.NoError(t, err)
	slices.Sort(saved)
	return saved
}

func testColumnSidecars(slot uint64, count uint64) []*cltypes.DataColumnSidecar {
	sidecars := make([]*cltypes.DataColumnSidecar, count)
	for i := range sidecars {
		sidecars[i] = cltypes.NewDataColumnSidecar()
		sidecars[i].Index = uint64(i)
		sidecars[i].SignedBlockHeader = &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}}
	}
	return sidecars
}

func TestStoreDataColumnSidecarsKeepsEveryColumnWhenTheBatchRenameFailsOnce(t *testing.T) {
	const slot, columns = 1000, 8
	root := common.Hash{1}
	f := newRealColumnStoreFixture(t, &faultyColumnFs{Fs: afero.NewMemMapFs(), failRenameAt: 1})

	require.NoError(t, f.handler.storeDataColumnSidecars(t.Context(), slot, root, testColumnSidecars(slot, columns)))

	all := []uint64{0, 1, 2, 3, 4, 5, 6, 7}
	require.Equal(t, all, f.savedColumns(t, slot, root))
	for _, index := range all {
		_, err := f.handler.columnStorage.ReadColumnSidecarByColumnIndex(t.Context(), slot, root, int64(index))
		require.NoError(t, err, "column %d", index)
	}
	indices := f.eventIndices()
	slices.Sort(indices)
	require.Equal(t, all, indices, "one data_column_sidecar event per column")
	warns := f.warns()
	require.NotContains(t, warns, "\n", "exactly one warning")
	require.Contains(t, warns, "batched data column write failed")
	require.Contains(t, warns, "slot=1000")
	require.Contains(t, warns, "columnCount=8")
}

func TestStoreDataColumnSidecarsReturnsTheWriteErrorAfterTheStoredPrefix(t *testing.T) {
	const slot, columns, failingColumn = 1000, 8, 5
	root := common.Hash{1}
	f := newRealColumnStoreFixture(t, &faultyColumnFs{Fs: afero.NewMemMapFs(), failCreateSuffixes: []string{".pack.tmp", fmt.Sprintf("_%d.tmp", failingColumn)}})

	err := f.handler.storeDataColumnSidecars(t.Context(), slot, root, testColumnSidecars(slot, columns))

	require.ErrorIs(t, err, errInjectedColumnFsFailure)
	require.ErrorContains(t, err, "create failure 1", "the batch error")
	require.ErrorContains(t, err, "create failure 2", "the single write error")
	require.ErrorContains(t, err, "after a failed batch write")
	stored := []uint64{0, 1, 2, 3, 4}
	require.Equal(t, stored, f.savedColumns(t, slot, root))
	indices := f.eventIndices()
	slices.Sort(indices)
	require.Equal(t, stored, indices)
	require.Empty(t, f.warns(), "the failing write is logged by the block service, not here")
}

func TestSelectGloasBidUsesGweiAndBoostSemantics(t *testing.T) {
	localWei := big.NewInt(1_500_000_000)
	bid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(10, 1, 1)}
	bid.Message.ExecutionPayment = 1

	selected := selectGloasBid(localWei, []gloasBidCandidate{{
		bid:                 bid,
		boostFactor:         100,
		maxExecutionPayment: 1,
	}})

	require.NotNil(t, selected)
	require.Same(t, bid, selected.bid)
	require.Equal(t, "2000000000", selected.executionValueWei.String())
}

func TestSelectGloasBidLocalWinsTieAndZeroBoost(t *testing.T) {
	bid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(10, 1, 2)}

	require.Nil(t, selectGloasBid(big.NewInt(2_000_000_000), []gloasBidCandidate{{
		bid:                 bid,
		boostFactor:         100,
		maxExecutionPayment: 0,
	}}))
	require.Nil(t, selectGloasBid(big.NewInt(1), []gloasBidCandidate{{
		bid:                 bid,
		boostFactor:         0,
		maxExecutionPayment: 0,
	}}))
}

func TestSelectGloasBidUsesValidBuilderWhenLocalBuildIsUnavailable(t *testing.T) {
	bid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(10, 1, 0)}
	selected := selectGloasBid(nil, []gloasBidCandidate{{
		bid: bid, boostFactor: 100, maxExecutionPayment: math.MaxUint64,
	}})

	require.NotNil(t, selected)
	require.Same(t, bid, selected.bid)
}

func TestProduceBlockUsesConfiguredBuilderWhenLocalExecutionIsUnavailable(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, _, _, _, postState, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	handler.beaconChainCfg.FuluForkEpoch = 0
	handler.beaconChainCfg.GloasForkEpoch = 0
	handler.beaconChainCfg.InitializeForkSchedule()
	copyUpgradedFixture(t, gloasPreparationState, postState)
	postState.GetBuilders().Append(&cltypes.Builder{Pubkey: common.Bytes48{0x42}})

	baseRoot := common.Hash{0x41}
	targetSlot := postState.Slot() + 1
	forkchoiceStore.HeadVal = baseRoot
	forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, errors.New("local execution unavailable"))
	handler.engine = engine

	parentBid := postState.GetLatestExecutionPayloadBid()
	postState.SetLatestBlockHash(parentBid.ParentBlockHash)
	forkchoiceStore.ExecutionPayloadGasLimitMap[parentBid.ParentBlockHash] = parentBid.GasLimit
	externalBid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(targetSlot, 0, 0)}
	externalBid.Message.ParentBlockHash = parentBid.ParentBlockHash
	externalBid.Message.ParentBlockRoot = baseRoot
	externalBid.Message.FeeRecipient = common.Address{}
	externalBid.Message.GasLimit = parentBid.GasLimit
	builderClient := builder_mock.NewMockBuilderClient(ctrl)
	builderClient.EXPECT().RequestExecutionPayloadBid(
		gomock.Any(), "https://builder.example", targetSlot, parentBid.ParentBlockHash, baseRoot, gomock.Any(), gomock.Any(), gomock.Any(),
	).Return(externalBid, nil)
	handler.builderClient = builderClient
	handler.executionPayloadBidService = acceptingExecutionPayloadBidService{}
	options := &gloasBlockProductionOptions{builderConfig: &cltypes.BuilderConfig{Builders: []*cltypes.BuilderEntry{{
		URL: "https://builder.example",
		Auth: &cltypes.SignedBuilderRequestAuth{Message: &cltypes.BuilderRequestAuth{
			Data: []byte("https://builder.example"), Slot: targetSlot,
		}},
		BuilderBoostFactor: 100,
	}}}}
	ctx := context.WithValue(t.Context(), gloasBlockProductionOptionsKey{}, options)
	for i := range builderRouteCapacity {
		_, trusted, claimed := handler.builderRoutes.ClaimOrAdd(common.Hash{byte(i + 1)}, fmt.Sprintf("https://untrusted-%d.example", i))
		require.True(t, claimed)
		require.False(t, trusted)
	}

	block, err := handler.produceBlock(ctx, 100, postState.Slot(), baseRoot, postState, targetSlot, common.Bytes96{}, common.Hash{})
	require.NoError(t, err)
	require.NotSame(t, externalBid, block.BeaconBody.SignedExecutionPayloadBid)
	require.NotNil(t, options.selectedBid)
	require.Same(t, externalBid, options.selectedBid.bid)
	require.Empty(t, options.selectedBuilderURL)
	candidateErr := errors.New("configured candidate transition unavailable")
	_, _, err = handler.processProducedBlockWithProcessor(postState, block,
		func(_ *state.CachingBeaconState, candidate *cltypes.BlindOrExecutionBeaconBlock) (*eth2.Impl, error) {
			require.Same(t, externalBid, candidate.BeaconBody.SignedExecutionPayloadBid)
			return nil, candidateErr
		}, options.selectedBid)
	require.ErrorIs(t, err, candidateErr)
	require.ErrorContains(t, err, "local execution unavailable")
}

func TestProduceBlockUsesP2PBidWhenLocalExecutionIsUnavailable(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, _, _, _, postState, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	handler.beaconChainCfg.FuluForkEpoch = 0
	handler.beaconChainCfg.GloasForkEpoch = 0
	handler.beaconChainCfg.InitializeForkSchedule()
	copyUpgradedFixture(t, gloasPreparationState, postState)
	postState.GetBuilders().Append(&cltypes.Builder{Pubkey: common.Bytes48{0x42}})

	baseRoot := common.Hash{0x41}
	targetSlot := postState.Slot() + 1
	forkchoiceStore.HeadVal = baseRoot
	forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, errors.New("local execution unavailable"))
	handler.engine = engine

	parentBid := postState.GetLatestExecutionPayloadBid()
	postState.SetLatestBlockHash(parentBid.ParentBlockHash)
	forkchoiceStore.ExecutionPayloadGasLimitMap[parentBid.ParentBlockHash] = parentBid.GasLimit
	externalBid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(targetSlot, 0, 0)}
	externalBid.Message.ParentBlockHash = parentBid.ParentBlockHash
	externalBid.Message.ParentBlockRoot = baseRoot
	externalBid.Message.FeeRecipient = common.Address{}
	externalBid.Message.GasLimit = parentBid.GasLimit
	handler.epbsPool = pool.NewEpbsPool()
	handler.epbsPool.StoreHighestBid(pool.HighestBidKey{
		Slot:            targetSlot,
		ParentBlockHash: parentBid.ParentBlockHash,
		ParentBlockRoot: baseRoot,
	}, externalBid)
	options := &gloasBlockProductionOptions{builderConfig: &cltypes.BuilderConfig{BuilderBoostFactor: 100}}
	ctx := context.WithValue(t.Context(), gloasBlockProductionOptionsKey{}, options)

	block, err := handler.produceBlock(ctx, 100, postState.Slot(), baseRoot, postState, targetSlot, common.Bytes96{}, common.Hash{})
	require.NoError(t, err)
	require.NotNil(t, block.ExecutionValue)
	require.Zero(t, block.ExecutionValue.Sign())
	require.Same(t, externalBid, options.selectedBid.bid)

	candidateErr := errors.New("candidate transition unavailable")
	processedSelfBuild := false
	_, _, err = handler.processProducedBlockWithProcessor(
		postState,
		block,
		func(_ *state.CachingBeaconState, candidate *cltypes.BlindOrExecutionBeaconBlock) (*eth2.Impl, error) {
			if candidate.BeaconBody.SignedExecutionPayloadBid == externalBid {
				return nil, candidateErr
			}
			processedSelfBuild = true
			return &eth2.Impl{BlockRewardsCollector: &eth2.BlockRewardsCollector{}}, nil
		},
		options.selectedBid,
	)
	require.ErrorIs(t, err, candidateErr)
	require.False(t, processedSelfBuild)
}

func TestRequestConfiguredBuilderBidsAppliesLocalProposalPolicy(t *testing.T) {
	for _, tc := range []struct {
		name          string
		feeRecipient  common.Address
		parentGas     uint64
		gasLimit      uint64
		execPayment   uint64
		maxPayment    uint64
		preferenceGas uint64
		want          int
	}{
		{name: "no P2P preference clamps toward latest bid target", feeRecipient: common.Address{0x42}, parentGas: 30_000_000, gasLimit: 30_029_295, want: 1},
		{name: "wrong fee recipient", feeRecipient: common.Address{0x43}, parentGas: 30_000_000, gasLimit: 30_000_000},
		{name: "preference overrides registration", feeRecipient: common.Address{0x43}, parentGas: 30_000_000, gasLimit: 30_000_000, preferenceGas: 30_000_000, want: 1},
		{name: "high target clamps to parent maximum", feeRecipient: common.Address{0x42}, parentGas: 30_000_000, gasLimit: 30_029_295, preferenceGas: 40_000_000, want: 1},
		{name: "high target rejects unclamped target", feeRecipient: common.Address{0x42}, parentGas: 30_000_000, gasLimit: 40_000_000, preferenceGas: 40_000_000},
		{name: "low target clamps to parent minimum", feeRecipient: common.Address{0x42}, parentGas: 30_000_000, gasLimit: 29_970_705, preferenceGas: 20_000_000, want: 1},
		{name: "low target rejects value below clamp", feeRecipient: common.Address{0x42}, parentGas: 30_000_000, gasLimit: 20_000_000, preferenceGas: 20_000_000},
		{name: "zero parent requires zero", feeRecipient: common.Address{0x42}, parentGas: 0, gasLimit: 0, preferenceGas: 1, want: 1},
		{name: "one parent requires one", feeRecipient: common.Address{0x42}, parentGas: 1, gasLimit: 1, preferenceGas: math.MaxUint64, want: 1},
		{name: "execution payment at cap", feeRecipient: common.Address{0x42}, parentGas: 30_000_000, gasLimit: 30_000_000, preferenceGas: 30_000_000, execPayment: 5, maxPayment: 5, want: 1},
		{name: "execution payment above cap remains a candidate", feeRecipient: common.Address{0x42}, parentGas: 30_000_000, gasLimit: 30_000_000, preferenceGas: 30_000_000, execPayment: 6, maxPayment: 5, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			_, _, _, _, postState, handler, _, _, forkchoiceStore, validatorParams := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
			handler.beaconChainCfg.FuluForkEpoch = 0
			handler.beaconChainCfg.GloasForkEpoch = 0
			handler.beaconChainCfg.InitializeForkSchedule()
			copyUpgradedFixture(t, gloasPreparationState, postState)
			postState.GetBuilders().Append(&cltypes.Builder{Pubkey: common.Bytes48{0x42}})
			targetSlot := postState.Slot() + 1
			proposerIndex, err := postState.GetBeaconProposerIndexForSlot(targetSlot)
			require.NoError(t, err)
			validatorParams.SetFeeRecipient(proposerIndex, common.Address{0x42})
			if tc.preferenceGas != 0 {
				handler.epbsPool = pool.NewEpbsPool()
				proposalEpoch := state.GetEpochAtSlot(handler.beaconChainCfg, targetSlot)
				dependentRoot, err := state.GetProposerDependentRoot(postState, proposalEpoch)
				require.NoError(t, err)
				handler.epbsPool.ProposerPreferences.Add(
					pool.ProposerPreferencesKey{Slot: targetSlot, DependentRoot: dependentRoot},
					&cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{
						ProposalSlot: targetSlot, ValidatorIndex: proposerIndex, FeeRecipient: tc.feeRecipient,
						TargetGasLimit: tc.preferenceGas, DependentRoot: dependentRoot,
					}},
				)
			}
			latestBid := postState.GetLatestExecutionPayloadBid()
			latestBid.GasLimit = 99_000_000
			parentBid := latestBid.Clone().(*cltypes.ExecutionPayloadBid)
			parentBid.ParentBlockHash = common.Hash{0xa1}
			forkchoiceStore.ExecutionPayloadGasLimitMap[parentBid.ParentBlockHash] = tc.parentGas
			bid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(targetSlot, 0, 1)}
			bid.Message.ParentBlockHash = parentBid.ParentBlockHash
			bid.Message.ParentBlockRoot = parentBid.ParentBlockRoot
			bid.Message.FeeRecipient = tc.feeRecipient
			bid.Message.GasLimit = tc.gasLimit
			bid.Message.ExecutionPayment = tc.execPayment
			builderClient := builder_mock.NewMockBuilderClient(ctrl)
			builderClient.EXPECT().RequestExecutionPayloadBid(
				gomock.Any(), "https://builder.example", targetSlot, parentBid.ParentBlockHash, parentBid.ParentBlockRoot,
				gomock.Any(), gomock.Any(), gomock.Any(),
			).Return(bid, nil)
			handler.builderClient = builderClient
			handler.executionPayloadBidService = acceptingExecutionPayloadBidService{}

			candidates := handler.requestConfiguredBuilderBids(t.Context(), postState, targetSlot, common.Bytes48{}, parentBid, []*cltypes.BuilderEntry{{
				URL: "https://builder.example", BuilderBoostFactor: 100, MaxExecutionPayment: tc.maxPayment,
			}})

			require.Len(t, candidates, tc.want)
		})
	}
}

func TestSelectGloasBidCapsExecutionPaymentAndAvoidsOverflow(t *testing.T) {
	capped := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(10, 1, 1)}
	capped.Message.ExecutionPayment = 100
	overflow := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(10, 2, ^uint64(0))}
	overflow.Message.ExecutionPayment = ^uint64(0)

	selected := selectGloasBid(big.NewInt(2_500_000_000), []gloasBidCandidate{
		{bid: capped, boostFactor: 100, maxExecutionPayment: 1},
		{bid: overflow, boostFactor: 1, maxExecutionPayment: ^uint64(0)},
	})

	require.NotNil(t, selected)
	require.Same(t, overflow, selected.bid)
	require.Equal(t, new(big.Int).Mul(
		new(big.Int).Add(new(big.Int).SetUint64(math.MaxUint64), new(big.Int).SetUint64(math.MaxUint64)),
		big.NewInt(1_000_000_000),
	), selected.executionValueWei)
}

func TestSelectGloasBidSaturatesOverflowTotalsAndKeepsFirstTie(t *testing.T) {
	a := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(10, 1, math.MaxUint64-1)}
	a.Message.ExecutionPayment = 2
	b := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(10, 2, math.MaxUint64)}
	b.Message.ExecutionPayment = 2

	for _, bids := range [][]*cltypes.SignedExecutionPayloadBid{{a, b}, {b, a}} {
		selected := selectGloasBid(nil, []gloasBidCandidate{
			{bid: bids[0], boostFactor: 100, maxExecutionPayment: 2},
			{bid: bids[1], boostFactor: 100, maxExecutionPayment: 2},
		})

		require.NotNil(t, selected)
		require.Same(t, bids[0], selected.bid)
		expectedValueWei := new(big.Int).Mul(
			new(big.Int).Add(
				new(big.Int).SetUint64(bids[0].Message.Value),
				new(big.Int).SetUint64(bids[0].Message.ExecutionPayment),
			),
			big.NewInt(1_000_000_000),
		)
		require.Equal(t, expectedValueWei, selected.executionValueWei)
	}
}

func TestSelectGloasBidLocalWinsOneWeiAboveSaturatedExternal(t *testing.T) {
	bid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(10, 1, math.MaxUint64)}
	bid.Message.ExecutionPayment = 1
	localValueWei := new(big.Int).Add(
		new(big.Int).Mul(new(big.Int).SetUint64(math.MaxUint64), big.NewInt(1_000_000_000)),
		big.NewInt(1),
	)

	require.Nil(t, selectGloasBid(localValueWei, []gloasBidCandidate{{
		bid: bid, boostFactor: 100, maxExecutionPayment: 1,
	}}))
}

func TestSelectGloasBidAppliesMinimumBidToCappedValue(t *testing.T) {
	bid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(10, 1, 5)}
	bid.Message.ExecutionPayment = 10
	require.Nil(t, selectGloasBid(new(big.Int), []gloasBidCandidate{{
		bid: bid, boostFactor: 100, maxExecutionPayment: 2, minBid: 8,
	}}))
	require.NotNil(t, selectGloasBid(new(big.Int), []gloasBidCandidate{{
		bid: bid, boostFactor: 100, maxExecutionPayment: 3, minBid: 8,
	}}))
}

func TestDecodeGloasBlockProductionOptionsJSONAndSSZ(t *testing.T) {
	config := &cltypes.BuilderConfig{
		MinBid:             4,
		BuilderBoostFactor: 125,
		Builders: []*cltypes.BuilderEntry{{
			URL: "https://builder.example",
			Auth: &cltypes.SignedBuilderRequestAuth{Message: &cltypes.BuilderRequestAuth{
				Data: []byte("https://builder.example"), Slot: 10,
			}},
			BuilderPubkeys:      []common.Bytes48{{1}},
			MaxExecutionPayment: 5,
			MinBid:              6,
			BuilderBoostFactor:  150,
		}},
	}
	jsonBody, err := json.Marshal(config)
	require.NoError(t, err)
	sszBody, err := config.EncodeSSZ(nil)
	require.NoError(t, err)

	for _, tc := range []struct {
		name        string
		contentType string
		body        []byte
	}{
		{name: "json", contentType: "application/json", body: jsonBody},
		{name: "ssz", contentType: "application/octet-stream", body: sszBody},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v4/validator/blocks/10?include_payload=true", bytes.NewReader(tc.body))
			req.Header.Set("Content-Type", tc.contentType)
			req.Header.Set("Eth-Consensus-Version", "gloas")
			opts, err := decodeGloasBlockProductionOptions(httptest.NewRecorder(), req, hezeScheduleConfig(), 10)
			require.NoError(t, err)
			require.True(t, opts.includePayload)
			require.Equal(t, config.MinBid, opts.builderConfig.MinBid)
			require.Equal(t, config.Builders[0].URL, opts.builderConfig.Builders[0].URL)
		})
	}
}

func TestDecodeGloasBlockProductionOptionsRejectsInvalidBuildersPerEntry(t *testing.T) {
	body := `{"min_bid":"0","builder_boost_factor":"100","builders":[null,{"url":"https://missing-auth.example"},{"url":"https://wrong-slot.example","auth":{"message":{"data":"0x01","slot":"11"},"signature":"0x000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"},"builder_pubkeys":[],"max_execution_payment":"0","min_bid":"0","builder_boost_factor":"0"},{"url":"https://builder.example","auth":{"message":{"data":"0x01","slot":"10"},"signature":"0x000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"},"builder_pubkeys":[],"max_execution_payment":"0","min_bid":"0","builder_boost_factor":"0"}]}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v4/validator/blocks/10?include_payload=true", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", "gloas")

	options, err := decodeGloasBlockProductionOptions(httptest.NewRecorder(), req, hezeScheduleConfig(), 10)
	require.NoError(t, err)
	require.Len(t, options.builderConfig.Builders, 1)
	require.Equal(t, "https://builder.example", options.builderConfig.Builders[0].URL)
}

func TestDecodeGloasBlockProductionOptionsIsolatesDuplicateEntriesJSON(t *testing.T) {
	entry := &cltypes.BuilderEntry{
		URL: "https://builder.example",
		Auth: &cltypes.SignedBuilderRequestAuth{Message: &cltypes.BuilderRequestAuth{
			Data: []byte("auth-one"), Slot: 10,
		}},
		BuilderPubkeys: []common.Bytes48{{1}},
	}
	differentAuth := entry.Clone().(*cltypes.BuilderEntry)
	differentAuth.Auth.Message.Data = []byte("auth-two")
	first, err := json.Marshal(entry)
	require.NoError(t, err)
	second, err := json.Marshal(differentAuth)
	require.NoError(t, err)
	body := fmt.Sprintf(`{"min_bid":"0","builder_boost_factor":"100","builders":[%s,%s,%s]}`, first, first, second)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v4/validator/blocks/10?include_payload=true", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", "gloas")

	options, err := decodeGloasBlockProductionOptions(httptest.NewRecorder(), req, hezeScheduleConfig(), 10)
	require.NoError(t, err)
	require.Len(t, options.builderConfig.Builders, 2)
	require.Equal(t, []byte("auth-one"), []byte(options.builderConfig.Builders[0].Auth.Message.Data))
	require.Equal(t, []byte("auth-two"), []byte(options.builderConfig.Builders[1].Auth.Message.Data))
}

func TestDecodeGloasBlockProductionOptionsDeduplicatesPoliciesForOneRequest(t *testing.T) {
	base := &cltypes.BuilderEntry{
		URL: "https://builder.example",
		Auth: &cltypes.SignedBuilderRequestAuth{Message: &cltypes.BuilderRequestAuth{
			Data: []byte("auth-one"), Slot: 10,
		}},
		BuilderPubkeys:      []common.Bytes48{{1}},
		MaxExecutionPayment: 1,
		MinBid:              2,
		BuilderBoostFactor:  100,
	}
	tests := []struct {
		name   string
		mutate func(*cltypes.BuilderEntry)
	}{
		{name: "builder pubkeys", mutate: func(entry *cltypes.BuilderEntry) { entry.BuilderPubkeys = []common.Bytes48{{2}} }},
		{name: "maximum payment", mutate: func(entry *cltypes.BuilderEntry) { entry.MaxExecutionPayment++ }},
		{name: "minimum bid", mutate: func(entry *cltypes.BuilderEntry) { entry.MinBid++ }},
		{name: "boost factor", mutate: func(entry *cltypes.BuilderEntry) { entry.BuilderBoostFactor++ }},
		{name: "auth signature", mutate: func(entry *cltypes.BuilderEntry) { entry.Auth.Signature[0] = 1 }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			variant := base.Clone().(*cltypes.BuilderEntry)
			test.mutate(variant)
			first, err := json.Marshal(base)
			require.NoError(t, err)
			second, err := json.Marshal(variant)
			require.NoError(t, err)
			body := fmt.Sprintf(`{"min_bid":"0","builder_boost_factor":"100","builders":[%s,%s]}`, first, second)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v4/validator/blocks/10?include_payload=true", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Eth-Consensus-Version", "gloas")

			options, err := decodeGloasBlockProductionOptions(httptest.NewRecorder(), req, hezeScheduleConfig(), 10)
			require.NoError(t, err)
			require.Len(t, options.builderConfig.Builders, 1)
		})
	}
}

func TestDecodeGloasBlockProductionOptionsIsolatesInvalidAndDuplicateEntriesSSZ(t *testing.T) {
	makeEntry := func(url, auth string, slot uint64) *cltypes.BuilderEntry {
		return &cltypes.BuilderEntry{
			URL: url,
			Auth: &cltypes.SignedBuilderRequestAuth{Message: &cltypes.BuilderRequestAuth{
				Data: []byte(auth), Slot: slot,
			}},
			BuilderPubkeys: []common.Bytes48{{1}},
		}
	}
	config := &cltypes.BuilderConfig{Builders: []*cltypes.BuilderEntry{
		makeEntry("https://builder.example", "auth-one-unique", 10),
		makeEntry("https://builder.example", "auth-two-unique", 10),
		makeEntry("https://builder.example", "auth-three-long", 10),
		makeEntry("https://wrong-slot.example", "auth-wrong-slot", 11),
	}}
	body, err := config.EncodeSSZ(nil)
	require.NoError(t, err)
	body = bytes.Replace(body, []byte("auth-two-unique"), []byte("auth-one-unique"), 1)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v4/validator/blocks/10?include_payload=true", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Eth-Consensus-Version", "gloas")

	options, err := decodeGloasBlockProductionOptions(httptest.NewRecorder(), req, hezeScheduleConfig(), 10)
	require.NoError(t, err)
	require.Len(t, options.builderConfig.Builders, 2)
	require.Equal(t, []byte("auth-one-unique"), []byte(options.builderConfig.Builders[0].Auth.Message.Data))
	require.Equal(t, []byte("auth-three-long"), []byte(options.builderConfig.Builders[1].Auth.Message.Data))
}

func TestDecodeGloasBlockProductionOptionsRejectsInvalidMetadata(t *testing.T) {
	valid := `{"min_bid":"0","builder_boost_factor":"100","builders":[]}`
	for _, tc := range []struct {
		name    string
		url     string
		version string
		body    string
	}{
		{name: "missing include payload", url: "/eth/v4/validator/blocks/10", version: "gloas", body: valid},
		{name: "invalid include payload", url: "/eth/v4/validator/blocks/10?include_payload=sure", version: "gloas", body: valid},
		{name: "missing version", url: "/eth/v4/validator/blocks/10?include_payload=true", body: valid},
		{name: "wrong version", url: "/eth/v4/validator/blocks/10?include_payload=true", version: "fulu", body: valid},
		{name: "missing body", url: "/eth/v4/validator/blocks/10?include_payload=true", version: "gloas"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.url, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			if tc.version != "" {
				req.Header.Set("Eth-Consensus-Version", tc.version)
			}
			_, err := decodeGloasBlockProductionOptions(httptest.NewRecorder(), req, hezeScheduleConfig(), 10)
			require.Error(t, err)
		})
	}
}

func TestDecodeGloasBlockProductionOptionsAcceptsMaximumJSONConfig(t *testing.T) {
	config := &cltypes.BuilderConfig{Builders: make([]*cltypes.BuilderEntry, cltypes.MaxBuilderEntries)}
	for i := range config.Builders {
		authData := make([]byte, cltypes.MaxBuilderAuthDataSize)
		authData[0] = byte(i)
		config.Builders[i] = &cltypes.BuilderEntry{
			URL:            "https://example.com/" + strings.Repeat("a", 2020) + fmt.Sprintf("%02d", i),
			Auth:           &cltypes.SignedBuilderRequestAuth{Message: &cltypes.BuilderRequestAuth{Data: authData, Slot: 10}},
			BuilderPubkeys: make([]common.Bytes48, cltypes.MaxBuilderPubkeys),
		}
	}
	body, err := json.Marshal(config)
	require.NoError(t, err)
	require.Greater(t, len(body), 1<<20)
	require.LessOrEqual(t, len(body), maxBuilderConfigRequestSize)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v4/validator/blocks/10?include_payload=false", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", "gloas")
	_, err = decodeGloasBlockProductionOptions(httptest.NewRecorder(), req, hezeScheduleConfig(), 10)
	require.NoError(t, err)
}

func TestPublishBlindedBlocksRejectsGloas(t *testing.T) {
	_, _, _, _, _, h, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blinded_blocks", bytes.NewReader(nil))
	req.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())

	_, err := h.publishBlindedBlocks(req, 2)
	require.Error(t, err)
	require.Contains(t, err.Error(), cltypes.ErrGloasCannotBlind.Error())
}

func TestGloasProductionUsesProposerPreferenceFeeRecipient(t *testing.T) {
	for _, tc := range []struct {
		name         string
		registered   bool
		feeRecipient common.Address
	}{
		{name: "preferences only", feeRecipient: common.Address{0x22}},
		{name: "preferences override registration", registered: true, feeRecipient: common.Address{0x22}},
		{name: "explicit zero preference", registered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			postState, handler, _, forkchoiceStore, params := setupGloasPreparationTest(t)
			logs := captureProductionLogs(t)
			baseBlockRoot := common.Hash{0x41}
			forkchoiceStore.HeadVal = baseBlockRoot
			forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
			targetSlot := postState.Slot() + 1
			proposerIndex, err := postState.GetBeaconProposerIndexForSlot(targetSlot)
			require.NoError(t, err)
			dependentRoot, err := state.GetProposerDependentRoot(postState, targetSlot/handler.beaconChainCfg.SlotsPerEpoch)
			require.NoError(t, err)
			feeRecipient := tc.feeRecipient
			if tc.registered {
				params.SetFeeRecipient(proposerIndex, common.Address{0x11})
			}
			handler.epbsPool = pool.NewEpbsPool()
			handler.epbsPool.ProposerPreferences.Add(
				pool.ProposerPreferencesKey{Slot: targetSlot, DependentRoot: dependentRoot},
				&cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{
					ProposalSlot: targetSlot, DependentRoot: dependentRoot, ValidatorIndex: proposerIndex,
					FeeRecipient: feeRecipient, TargetGasLimit: 30_000_000,
				}},
			)
			var gotFeeRecipient common.Address
			stopErr := errors.New("stop after fork-choice update")
			engine := execution_client.NewMockExecutionEngine(ctrl)
			engine.EXPECT().ForkChoiceUpdate(
				gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), clparams.GloasVersion,
			).DoAndReturn(func(
				_ context.Context,
				_, _, _ common.Hash,
				attrs *engine_types.PayloadAttributes,
				_ clparams.StateVersion,
			) ([]byte, error) {
				gotFeeRecipient = attrs.SuggestedFeeRecipient
				return nil, stopErr
			})
			handler.engine = engine

			_, _, err = handler.produceBeaconBody(
				t.Context(), postState.Slot(), baseBlockRoot, postState, targetSlot, common.Bytes96{}, common.Hash{},
			)

			require.ErrorIs(t, err, stopErr)
			require.Equal(t, feeRecipient, gotFeeRecipient)
			require.NotContains(t, logs(), "no fee recipient")
		})
	}
}

func TestGloasProductionFallsBackToEmptyWithoutMEVBoost(t *testing.T) {
	ctrl := gomock.NewController(t)
	postState, handler, _, forkchoiceStore, _ := setupGloasPreparationTest(t)
	var output syncedBuffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&output, log.LogfmtFormat()))
	handler.logger = logger
	baseBlockRoot := common.Hash{0x41}
	forkchoiceStore.HeadVal = baseBlockRoot
	forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
	parentHash := common.Hash{0xa1}
	postState.SetLatestBlockHash(parentHash)
	postState.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
		ParentBlockHash: parentHash,
		BlockHash:       common.Hash{0xb2},
		Slot:            postState.Slot(),
	})
	builderClient := builder_mock.NewMockBuilderClient(ctrl)
	builderClient.EXPECT().GetHeader(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	handler.builderClient = builderClient
	stopErr := errors.New("stop after EMPTY-parent fork-choice update")
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(
		gomock.Any(), gomock.Any(), gomock.Any(), parentHash, gomock.Any(), clparams.GloasVersion,
	).Return(nil, stopErr)
	handler.engine = engine

	_, err := handler.produceBlock(
		t.Context(),
		1,
		postState.Slot(),
		baseBlockRoot,
		postState,
		postState.Slot()+1,
		common.Bytes96{},
		common.Hash{},
	)

	require.ErrorIs(t, err, stopErr)
	require.Contains(t, output.String(), "building on EMPTY Gloas parent")
	require.Contains(t, output.String(), "path=empty")
}

func TestGloasProductionRejectsChangedBeaconHead(t *testing.T) {
	ctrl := gomock.NewController(t)
	postState, handler, _, forkchoiceStore, _ := setupGloasPreparationTest(t)
	baseBlockRoot := common.Hash{0x41}
	forkchoiceStore.HeadVal = common.Hash{0x42}
	forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusFull
	postState.SetLatestBlockHash(common.Hash{0xa1})
	postState.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
		BlockHash: common.Hash{0xb2},
		Slot:      postState.Slot(),
	})
	engineCalled := false
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, common.Hash, common.Hash, common.Hash, *engine_types.PayloadAttributes, clparams.StateVersion) ([]byte, error) {
			engineCalled = true
			return nil, errors.New("unexpected execution work on a stale parent")
		}).AnyTimes()
	handler.engine = engine

	_, _, err := handler.produceBeaconBody(t.Context(), postState.Slot(), baseBlockRoot, postState,
		postState.Slot()+1, common.Bytes96{}, common.Hash{})

	require.ErrorContains(t, err, "fork choice head changed")
	require.ErrorContains(t, err, baseBlockRoot.String())
	require.ErrorContains(t, err, forkchoiceStore.HeadVal.String())
	require.False(t, engineCalled, "an EMPTY payload must not hide a changed beacon parent")
}

func TestGloasProductionFallsBackToEmptyWhenFullEnvelopeCannotBeRead(t *testing.T) {
	ctrl := gomock.NewController(t)
	postState, handler, _, forkchoiceStore, _ := setupGloasPreparationTest(t)
	var output syncedBuffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&output, log.LogfmtFormat()))
	handler.logger = logger
	baseBlockRoot := common.Hash{0x41}
	parentHash := common.Hash{0xa1}
	postState.SetLatestBlockHash(parentHash)
	postState.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
		ParentBlockHash: parentHash,
		BlockHash:       common.Hash{0xb2},
		Slot:            postState.Slot(),
	})
	forkchoiceStore.HeadVal = baseBlockRoot
	forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusFull
	forkchoiceStore.Envelopes[baseBlockRoot] = &cltypes.SignedExecutionPayloadEnvelope{}
	readErr := errors.New("envelope storage unavailable")
	forkchoiceStore.ReadEnvelopeFromDiskFunc = func(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		require.Equal(t, baseBlockRoot, root)
		return nil, readErr
	}
	stopErr := errors.New("stop after EMPTY-parent fork-choice update")
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(
		gomock.Any(), gomock.Any(), gomock.Any(), parentHash, gomock.Any(), clparams.GloasVersion,
	).Return(nil, stopErr)
	handler.engine = engine

	_, err := handler.produceBlock(
		t.Context(),
		1,
		postState.Slot(),
		baseBlockRoot,
		postState,
		postState.Slot()+1,
		common.Bytes96{},
		common.Hash{},
	)

	require.ErrorIs(t, err, stopErr)
	require.Contains(t, output.String(), "building on EMPTY Gloas parent")
	require.Contains(t, output.String(), readErr.Error())
}

func TestProductionUsesLocalPayloadWhenBuilderClientIsMissing(t *testing.T) {
	requireProductionUsesLocalPayload(t, func(_ *gomock.Controller, handler *ApiHandler, _ *state.CachingBeaconState, _ uint64, _ common.Hash) {
		require.Nil(t, handler.builderClient)
	})
}

func TestProductionUsesLocalPayloadWhenBuilderBidIsMalformed(t *testing.T) {
	requireProductionUsesLocalPayload(t, func(ctrl *gomock.Controller, handler *ApiHandler, postState *state.CachingBeaconState, targetSlot uint64, parentHash common.Hash) {
		header := validBuilderHeaderForTest(t, postState, targetSlot, parentHash)
		header.Data.Message.Value = "not-a-number"
		builderClient := relayClient(ctrl)
		builderClient.EXPECT().GetHeader(gomock.Any(), int64(targetSlot), gomock.Any(), gomock.Any()).Return(header, nil)
		handler.builderClient = builderClient
	})
}

func TestProductionUsesLocalPayloadWhenBuilderWithdrawalsRootIsWrong(t *testing.T) {
	requireProductionUsesLocalPayload(t, func(ctrl *gomock.Controller, handler *ApiHandler, postState *state.CachingBeaconState, targetSlot uint64, parentHash common.Hash) {
		header := validBuilderHeaderForTest(t, postState, targetSlot, parentHash)
		header.Data.Message.Header.WithdrawalsRoot[0] ^= 0xff
		header.Data.Message.Value = "1000000"
		builderClient := relayClient(ctrl)
		builderClient.EXPECT().GetHeader(gomock.Any(), int64(targetSlot), parentHash, gomock.Any()).Return(header, nil)
		handler.builderClient = builderClient
	})
}

func TestProductionUsesLocalPayloadWhenBuilderBidSignatureIsInvalid(t *testing.T) {
	requireProductionUsesLocalPayload(t, func(ctrl *gomock.Controller, handler *ApiHandler, postState *state.CachingBeaconState, targetSlot uint64, parentHash common.Hash) {
		header := validBuilderHeaderForTest(t, postState, targetSlot, parentHash)
		header.Data.Message.Value = "1000000"
		signBuilderHeaderForTest(t, postState, header)
		header.Data.Signature[0] ^= 0x01
		builderClient := relayClient(ctrl)
		builderClient.EXPECT().GetHeader(gomock.Any(), int64(targetSlot), parentHash, gomock.Any()).Return(header, nil)
		handler.builderClient = builderClient
	})
}

func TestGetBuilderPayloadRejectsInvalidBidSignature(t *testing.T) {
	_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	targetSlot := postState.Slot() + 1
	parentHash := postState.LatestExecutionPayloadHeader().BlockHash

	for _, tc := range []struct {
		name   string
		mutate func(*builder.ExecutionHeader)
	}{
		{name: "unsigned", mutate: func(*builder.ExecutionHeader) {}},
		{name: "value changed after signing", mutate: func(header *builder.ExecutionHeader) {
			signBuilderHeaderForTest(t, postState, header)
			header.Data.Message.Value = "2"
		}},
		{name: "pubkey replaced after signing", mutate: func(header *builder.ExecutionHeader) {
			signBuilderHeaderForTest(t, postState, header)
			pubKey, err := postState.ValidatorPublicKey(0)
			require.NoError(t, err)
			header.Data.Message.PubKey = common.Bytes48(pubKey)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			header := validBuilderHeaderForTest(t, postState, targetSlot, parentHash)
			tc.mutate(header)
			builderClient := relayClient(ctrl)
			builderClient.EXPECT().GetHeader(gomock.Any(), int64(targetSlot), parentHash, gomock.Any()).Return(header, nil)
			handler.builderClient = builderClient

			got, value, err := handler.getBuilderPayload(t.Context(), postState, targetSlot)

			require.ErrorIs(t, err, builder.ErrInvalidBidSignature)
			require.Nil(t, got)
			require.Nil(t, value)
		})
	}
}

// TestGetBuilderPayloadVerifiesBidAtForkBoundary covers a head state in Capella with the target slot at the first Deneb
// slot. Block production advances the state to the target slot before getBuilderPayload, so the bid must be verified
// with the Deneb BuilderBid layout, which includes blob_kzg_commitments. Verifying it against the head's Capella
// layout would reject a valid bid.
func TestGetBuilderPayloadVerifiesBidAtForkBoundary(t *testing.T) {
	_, _, _, _, headState, handler, _, _, _, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), false)
	cfg := handler.beaconChainCfg
	targetSlot := (state.Epoch(headState) + 1) * cfg.SlotsPerEpoch
	cfg.DenebForkEpoch = targetSlot / cfg.SlotsPerEpoch
	cfg.InitializeForkSchedule()

	baseState := state.New(cfg)
	require.NoError(t, headState.CopyInto(baseState))
	require.Equal(t, clparams.CapellaVersion, baseState.Version())
	require.NoError(t, transition.DefaultMachine.ProcessSlots(baseState, targetSlot))
	require.Equal(t, clparams.DenebVersion, baseState.Version())

	parentHash := baseState.LatestExecutionPayloadHeader().BlockHash
	header := validBuilderHeaderForTest(t, baseState, targetSlot, parentHash)
	header.Data.Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{0xc0})
	signBuilderHeaderForTest(t, baseState, header)

	denebRoot, err := header.SigningRoot(cfg, clparams.DenebVersion)
	require.NoError(t, err)
	capellaRoot, err := header.SigningRoot(cfg, clparams.CapellaVersion)
	require.NoError(t, err)
	require.NotEqual(t, denebRoot, capellaRoot)
	require.ErrorIs(t, header.VerifySignature(cfg, clparams.CapellaVersion), builder.ErrInvalidBidSignature)

	builderClient := relayClient(gomock.NewController(t))
	builderClient.EXPECT().GetHeader(gomock.Any(), int64(targetSlot), parentHash, gomock.Any()).Return(header, nil)
	handler.builderClient = builderClient

	got, value, err := handler.getBuilderPayload(t.Context(), baseState, targetSlot)

	require.NoError(t, err)
	require.Same(t, header, got)
	require.Equal(t, header.Data.Message.Value, value.String())
}

func TestProcessBlockForProductionRejectsUnexpectedPayloadWithdrawal(t *testing.T) {
	blocks, s, _ := tests.GetCapellaRandom()
	block := blocks[0].Block
	block.Body.ExecutionPayload.Withdrawals.Clear()
	block.Body.ExecutionPayload.Withdrawals.Append(&cltypes.Withdrawal{Validator: ^uint64(0), Amount: 1})
	require.NoError(t, transition.DefaultMachine.ProcessSlots(s, block.Slot))

	_, err := processBlockForProduction(s, &cltypes.BlindOrExecutionBeaconBlock{
		Slot:          block.Slot,
		ProposerIndex: block.ProposerIndex,
		ParentRoot:    block.ParentRoot,
		BeaconBody:    block.Body,
		Cfg:           s.BeaconConfig(),
	})

	require.ErrorContains(t, err, "withdrawals root mismatch")
}

func TestProductionUsesValidBuilderPayloadAfterSlotAdvance(t *testing.T) {
	var header *builder.ExecutionHeader
	block := produceBlockWithBuilderForTest(t, func(ctrl *gomock.Controller, handler *ApiHandler, postState *state.CachingBeaconState, targetSlot uint64, parentHash common.Hash) {
		require.Equal(t, targetSlot, postState.Slot())
		expected, err := state.GetExpectedWithdrawals(postState, state.Epoch(postState))
		require.NoError(t, err)
		require.NotEmpty(t, expected.Withdrawals)
		header = validBuilderHeaderForTest(t, postState, targetSlot, parentHash)
		header.Data.Message.Value = "1000000"
		signBuilderHeaderForTest(t, postState, header)
		builderClient := relayClient(ctrl)
		builderClient.EXPECT().GetHeader(gomock.Any(), int64(targetSlot), parentHash, gomock.Any()).Return(header, nil)
		handler.builderClient = builderClient
	})

	require.True(t, block.IsBlinded())
	require.Nil(t, block.BeaconBody)
	require.NotNil(t, block.BlindedBeaconBody)
	require.Equal(t, header.Data.Message.Header, block.BlindedBeaconBody.ExecutionPayload)
	require.Equal(t, header.Data.Message.Value, block.ExecutionValue.String())
}

// relayHeaderForTest serves a relay header with the given value and stores it in header when header is not nil.
func relayHeaderForTest(t *testing.T, header **builder.ExecutionHeader, value string, corrupt bool) func(*gomock.Controller, *ApiHandler, *state.CachingBeaconState, uint64, common.Hash) {
	return func(ctrl *gomock.Controller, handler *ApiHandler, postState *state.CachingBeaconState, targetSlot uint64, parentHash common.Hash) {
		h := validBuilderHeaderForTest(t, postState, targetSlot, parentHash)
		h.Data.Message.Value = value
		signBuilderHeaderForTest(t, postState, h)
		if corrupt {
			h.Data.Signature[0] ^= 0x01
		}
		if header != nil {
			*header = h
		}
		builderClient := relayClient(ctrl)
		builderClient.EXPECT().GetHeader(gomock.Any(), int64(targetSlot), parentHash, gomock.Any()).Return(h, nil)
		handler.builderClient = builderClient
	}
}

// localCollectionFailsForTest makes every collection of the local payload fail with err.
func localCollectionFailsForTest(err error) func(*execution_client.MockExecutionEngine, []byte, *cltypes.Eth1Block) {
	return func(engine *execution_client.MockExecutionEngine, payloadID []byte, _ *cltypes.Eth1Block) {
		engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(payloadID, nil)
		engine.EXPECT().GetAssembledBlock(gomock.Any(), payloadID, clparams.ElectraVersion).
			Return(nil, nil, nil, nil, err).MinTimes(1)
	}
}

// forkchoiceUpdateBusyForTest makes the forkchoice update of the local payload fail as the direct execution client
// does when the execution module stays busy: after 30 attempts with 5.11 s of backoff in total.
func forkchoiceUpdateBusyForTest(engine *execution_client.MockExecutionEngine, _ []byte, _ *cltypes.Eth1Block) {
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, common.Hash, common.Hash, common.Hash, *engine_types.PayloadAttributes, clparams.StateVersion) ([]byte, error) {
			time.Sleep(5110 * time.Millisecond)
			return nil, chainreader.ErrExecutionBusy
		})
}

// relayFallbackCutoffForTest is the relay fallback cutoff of the mainnet test handler before Gloas: the 4 s attestation
// deadline less half of its 1 s publication margin.
const relayFallbackCutoffForTest = 3500 * time.Millisecond

// Before Gloas, a valid relay bid makes the block when the execution module is busy, in the forkchoice update or for
// the whole collection window, before the relay fallback cutoff. A busy forkchoice update fails only after its
// retries, so it leaves time for the relay only for a request made before the slot start. The bid value does not
// matter: the alternative is a missed slot.
func TestProductionUsesTheRelayBidWhenTheLocalPayloadIsBusy(t *testing.T) {
	busy := localCollectionFailsForTest(chainreader.ErrExecutionBusy)
	for _, test := range []struct {
		name        string
		value       string
		slotAge     time.Duration
		configureEL func(*execution_client.MockExecutionEngine, []byte, *cltypes.Eth1Block)
	}{
		{"busy collection", "1000000", 0, busy},
		{"busy collection, value 0", "0", 0, busy},
		{"busy collection just before the cutoff", "1000000", relayFallbackCutoffForTest - time.Millisecond, busy},
		{"busy forkchoice update, request 2 s before the slot", "1000000", -2 * time.Second, forkchoiceUpdateBusyForTest},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var header *builder.ExecutionHeader
				r, err := produceBlockWithBuilderAndLocalResult(t, t.Context(), test.slotAge, 100,
					test.configureEL, relayHeaderForTest(t, &header, test.value, false))
				block := r.block

				require.NoError(t, err)
				require.True(t, block.IsBlinded())
				require.Equal(t, header.Data.Message.Header, block.BlindedBeaconBody.ExecutionPayload)
				require.Equal(t, test.value, block.ExecutionValue.String())
			})
		})
	}
}

func TestProductionCollectsTheLocalPayloadOnceAWinningBuilderBidArrives(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := produceBlockWithBuilderAt(t, 0, 0, 1, relayHeaderForTest(t, nil, "1000000", false))

		require.True(t, r.block.IsBlinded())
		window := computeBlockBuilderWindow(r.fcuReturnedAt, r.slotStart, &clparams.MainnetBeaconConfig, clparams.ElectraVersion, 0)
		require.GreaterOrEqual(t, r.collectedAt.Sub(r.fcuReturnedAt), minimumPayloadBuildTime, "the unprepared builder must keep its minimum build time")
		require.True(t, r.collectedAt.Before(window.firstGetAt), "a winning builder bid must not wait for the local collection window")
	})
}

// The minimum build time counts from the forkchoice update's return, when the builder starts. The update returns
// 600 ms into the slot, before the first poll of the window less the minimum build time.
func TestProductionKeepsTheMinimumBuildTimeAfterASlowForkchoiceUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := produceBlockWithBuilderAt(t, 0, 600*time.Millisecond, 1, relayHeaderForTest(t, nil, "1000000", false))

		require.True(t, r.block.IsBlinded())
		require.GreaterOrEqual(t, r.collectedAt.Sub(r.fcuReturnedAt), minimumPayloadBuildTime)
	})
}

// A bid that cannot win keeps the local collection window.
func TestProductionKeepsTheLocalWindowForABidThatCannotWin(t *testing.T) {
	for _, tc := range []struct {
		name        string
		value       string
		boostFactor uint64
	}{
		{name: "zero value", value: "0", boostFactor: 1},
		{name: "zero boost factor", value: "1000000", boostFactor: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := produceBlockWithBuilderAt(t, 0, 0, tc.boostFactor, relayHeaderForTest(t, nil, tc.value, false))

				require.False(t, r.block.IsBlinded())
				window := computeBlockBuilderWindow(r.fcuReturnedAt, r.slotStart, &clparams.MainnetBeaconConfig, clparams.ElectraVersion, 0)
				require.False(t, r.collectedAt.Before(window.firstGetAt))
			})
		})
	}
}

func TestProductionFailsWhenTheLocalPayloadIsMissingAndNoRelayBidCanBeUsed(t *testing.T) {
	busy := localCollectionFailsForTest(chainreader.ErrExecutionBusy)
	for _, test := range []struct {
		name          string
		boostFactor   uint64
		corrupt       bool
		slotAge       time.Duration
		configureEL   func(*execution_client.MockExecutionEngine, []byte, *cltypes.Eth1Block)
		forkChoice    func(*forkchoice_mock.ForkChoiceStorageMock)
		expectedError string
	}{
		// A builder boost factor of 0 asks for the local payload only.
		{"boost factor 0", 0, false, 0, busy, nil, chainreader.ErrExecutionBusy.Error()},
		{"invalid bid signature", 100, true, 0, busy, nil, chainreader.ErrExecutionBusy.Error()},
		// The relay bid needs a head whose payload the EL validated: not an optimistic head, not an invalidated one,
		// and not one imported without NewPayload.
		{"optimistic head", 100, false, 0, busy, func(f *forkchoice_mock.ForkChoiceStorageMock) {
			f.PayloadStatusByRootMap[productionTestBaseBlockRoot] = execution_client.PayloadStatusNotValidated
		}, chainreader.ErrExecutionBusy.Error()},
		{"invalidated head", 100, false, 0, busy, func(f *forkchoice_mock.ForkChoiceStorageMock) {
			f.PayloadStatusByRootMap[productionTestBaseBlockRoot] = execution_client.PayloadStatusInvalidated
		}, chainreader.ErrExecutionBusy.Error()},
		{"head imported without NewPayload", 100, false, 0, busy, func(f *forkchoice_mock.ForkChoiceStorageMock) {
			delete(f.PayloadStatusByRootMap, productionTestBaseBlockRoot)
		}, chainreader.ErrExecutionBusy.Error()},
		{"cutoff reached", 100, false, relayFallbackCutoffForTest, busy, nil, chainreader.ErrExecutionBusy.Error()},
		{"busy forkchoice update, request at the slot start", 100, false, 0, forkchoiceUpdateBusyForTest, nil, chainreader.ErrExecutionBusy.Error()},
		{"EL syncing", 100, false, 0, func(engine *execution_client.MockExecutionEngine, _ []byte, _ *cltypes.Eth1Block) {
			engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(nil, nil)
		}, nil, "no payload ID"},
		{
			"invalid EL response", 100, false, 0, localCollectionFailsForTest(execution_client.ErrInvalidGetPayloadResponse), nil,
			execution_client.ErrInvalidGetPayloadResponse.Error(),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				relay := relayHeaderForTest(t, nil, "1000000", test.corrupt)
				_, err := produceBlockWithBuilderAndLocalResult(t, t.Context(), test.slotAge, test.boostFactor, test.configureEL,
					func(ctrl *gomock.Controller, handler *ApiHandler, postState *state.CachingBeaconState, targetSlot uint64, parentHash common.Hash) {
						relay(ctrl, handler, postState, targetSlot, parentHash)
						if test.forkChoice != nil {
							test.forkChoice(handler.forkchoiceStore.(*forkchoice_mock.ForkChoiceStorageMock))
						}
					})
				require.ErrorContains(t, err, test.expectedError)
			})
		})
	}
}

// A request that its caller canceled gets no block, even with a valid relay bid.
func TestProductionDoesNotUseTheRelayBidForACanceledRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		r, err := produceBlockWithBuilderAndLocalResult(t, ctx, 0, 100,
			func(engine *execution_client.MockExecutionEngine, payloadID []byte, _ *cltypes.Eth1Block) {
				engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
					Return(payloadID, nil)
				engine.EXPECT().GetAssembledBlock(gomock.Any(), payloadID, clparams.ElectraVersion).
					DoAndReturn(func(context.Context, []byte, clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
						cancel()
						return nil, nil, nil, nil, chainreader.ErrExecutionBusy
					}).MinTimes(1)
			},
			relayHeaderForTest(t, nil, "1000000", false))
		require.Nil(t, r.block)
		require.ErrorIs(t, err, chainreader.ErrExecutionBusy)
	})
}

func TestBuilderBidCanWin(t *testing.T) {
	require.True(t, builderBidCanWin(big.NewInt(100), 1))
	require.False(t, builderBidCanWin(big.NewInt(1), 0), "a zero boost factor always selects the local payload")
	require.False(t, builderBidCanWin(big.NewInt(0), 100), "a zero-value bid never beats the local payload")
	require.False(t, builderBidCanWin(nil, 100))
}

func requireProductionUsesLocalPayload(
	t *testing.T,
	configureBuilder func(*gomock.Controller, *ApiHandler, *state.CachingBeaconState, uint64, common.Hash),
) {
	t.Helper()
	block := produceBlockWithBuilderForTest(t, configureBuilder)
	require.NotNil(t, block.BeaconBody)
	require.False(t, block.IsBlinded())
	require.Equal(t, uint64(7), block.ExecutionValue.Uint64())
}

func produceBlockWithBuilderForTest(
	t *testing.T,
	configureBuilder func(*gomock.Controller, *ApiHandler, *state.CachingBeaconState, uint64, common.Hash),
) *cltypes.BlindOrExecutionBeaconBlock {
	t.Helper()
	return produceBlockWithBuilderAt(t, 10*time.Second, 0, 1, configureBuilder).block
}

type builderProductionForTest struct {
	block                                 *cltypes.BlindOrExecutionBeaconBlock
	slotStart, fcuReturnedAt, collectedAt time.Time
}

// produceBlockWithBuilderAt produces a block with the given builder boost factor for a slot that started slotAge
// before production, and reports when the slot started, the forkchoice update returned and the local payload was
// collected. A non-zero fcuDelay makes the update wait for a winning builder bid and then for fcuDelay.
func produceBlockWithBuilderAt(
	t *testing.T,
	slotAge, fcuDelay time.Duration,
	boostFactor uint64,
	configureBuilder func(*gomock.Controller, *ApiHandler, *state.CachingBeaconState, uint64, common.Hash),
) builderProductionForTest {
	t.Helper()
	var r builderProductionForTest
	configureEL := func(engine *execution_client.MockExecutionEngine, payloadID []byte, payload *cltypes.Eth1Block) {
		engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, _, _, _ common.Hash, _ *engine_types.PayloadAttributes, _ clparams.StateVersion) ([]byte, error) {
				if fcuDelay > 0 {
					select {
					case <-winningBidReadyFromContext(ctx):
					case <-time.After(5 * time.Second):
						t.Error("the winning builder bid did not arrive during the forkchoice update")
					}
					time.Sleep(fcuDelay)
				}
				r.fcuReturnedAt = time.Now()
				return payloadID, nil
			})
		engine.EXPECT().GetAssembledBlock(gomock.Any(), payloadID, clparams.ElectraVersion).
			DoAndReturn(func(context.Context, []byte, clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
				r.collectedAt = time.Now()
				return payload, &engine_types.BlobsBundle{}, nil, big.NewInt(7), nil
			})
	}
	produced, err := produceBlockWithBuilderAndLocalResult(t, t.Context(), slotAge, boostFactor, configureEL, configureBuilder)
	require.NoError(t, err)
	r.block, r.slotStart = produced.block, produced.slotStart
	return r
}

var productionTestBaseBlockRoot = common.Hash{0x41}

// produceBlockWithBuilderAndLocalResult produces a block for a slot that started slotAge before production. Its local
// payload is set up by configureEL with a payload that carries the expected withdrawals.
func produceBlockWithBuilderAndLocalResult(
	t *testing.T,
	ctx context.Context,
	slotAge time.Duration,
	boostFactor uint64,
	configureEL func(engine *execution_client.MockExecutionEngine, payloadID []byte, payload *cltypes.Eth1Block),
	configureBuilder func(*gomock.Controller, *ApiHandler, *state.CachingBeaconState, uint64, common.Hash),
) (builderProductionForTest, error) {
	t.Helper()
	ctrl := gomock.NewController(t)
	_, _, _, _, postState, handler, _, _, _, validatorParams := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	configuredState := state.New(handler.beaconChainCfg)
	require.NoError(t, postState.CopyInto(configuredState))
	postState = configuredState
	baseBlockSlot := postState.Slot()
	targetSlot := baseBlockSlot + 1
	require.NoError(t, transition.DefaultMachine.ProcessSlots(postState, targetSlot))
	proposerIndex, err := postState.GetBeaconProposerIndexForSlot(targetSlot)
	require.NoError(t, err)
	validatorParams.SetFeeRecipient(proposerIndex, common.Address{0x42})
	require.True(t, handler.routerCfg.Builder)
	// The EL validated the base block's payload.
	handler.forkchoiceStore.(*forkchoice_mock.ForkChoiceStorageMock).PayloadStatusByRootMap[productionTestBaseBlockRoot] = execution_client.PayloadStatusValidated
	configureBuilder(ctrl, handler, postState, targetSlot, postState.LatestExecutionPayloadHeader().BlockHash)

	payloadID := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	payload := cltypes.NewEth1Block(clparams.ElectraVersion, handler.beaconChainCfg)
	expected, err := state.GetExpectedWithdrawals(postState, state.Epoch(postState))
	require.NoError(t, err)
	payload.Withdrawals = solid.NewStaticListSSZFromList(expected.Withdrawals, int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), new(cltypes.Withdrawal).EncodingSizeSSZ())
	engine := execution_client.NewMockExecutionEngine(ctrl)
	configureEL(engine, payloadID, payload)
	handler.engine = engine

	r := builderProductionForTest{slotStart: time.Now().Add(-slotAge)}
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetSlotTime(targetSlot).Return(r.slotStart).AnyTimes()
	handler.ethClock = clock

	r.block, err = handler.produceBlock(
		ctx,
		boostFactor,
		baseBlockSlot,
		productionTestBaseBlockRoot,
		postState,
		targetSlot,
		common.Bytes96{},
		common.Hash{},
	)
	return r, err
}

func validBuilderHeaderForTest(
	t *testing.T,
	baseState *state.CachingBeaconState,
	targetSlot uint64,
	parentHash common.Hash,
) *builder.ExecutionHeader {
	t.Helper()
	cfg := baseState.BeaconConfig()
	version := baseState.Version()
	header := cltypes.NewEth1Header(version)
	header.ParentHash = parentHash
	header.BlockHash = common.Hash{0x42}
	header.PrevRandao = baseState.GetRandaoMixes(targetSlot / cfg.SlotsPerEpoch)
	header.Time = state.ComputeTimestampAtSlot(baseState, targetSlot)
	if version.AfterOrEqual(clparams.CapellaVersion) {
		expected, err := state.GetExpectedWithdrawals(baseState, targetSlot/cfg.SlotsPerEpoch)
		require.NoError(t, err)
		payload := cltypes.NewEth1Block(version, cfg)
		payload.Withdrawals = solid.NewStaticListSSZFromList(expected.Withdrawals, int(cfg.MaxWithdrawalsPerPayload), new(cltypes.Withdrawal).EncodingSizeSSZ())
		payloadHeader, err := payload.PayloadHeader()
		require.NoError(t, err)
		header.WithdrawalsRoot = payloadHeader.WithdrawalsRoot
	}
	return &builder.ExecutionHeader{
		Version: version.String(),
		Data: builder.ExecutionHeaderData{Message: builder.ExecutionHeaderMessage{
			Header:             header,
			BlobKzgCommitments: solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
			ExecutionRequests:  cltypes.NewExecutionRequestsWithVersion(cfg, version),
			Value:              "1",
		}},
	}
}

func signBuilderHeaderForTest(t *testing.T, baseState *state.CachingBeaconState, header *builder.ExecutionHeader) {
	t.Helper()
	key, err := bls.NewPrivateKeyFromIKM(bytes.Repeat([]byte{0x42}, 32))
	require.NoError(t, err)
	copy(header.Data.Message.PubKey[:], bls.CompressPublicKey(key.PublicKey()))
	root, err := header.SigningRoot(baseState.BeaconConfig(), baseState.Version())
	require.NoError(t, err)
	copy(header.Data.Signature[:], key.Sign(root[:]).Bytes())
}

func TestGetBuilderPayloadValidatesWithdrawalsRoot(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.BellatrixVersion, clparams.CapellaVersion, clparams.ElectraVersion} {
		t.Run(version.String(), func(t *testing.T) {
			var fixtureState *state.CachingBeaconState
			switch version {
			case clparams.BellatrixVersion:
				_, _, fixtureState = tests.GetBellatrixRandom()
			case clparams.CapellaVersion:
				_, _, fixtureState = tests.GetCapellaRandom()
			case clparams.ElectraVersion:
				_, _, fixtureState = tests.GetElectraRandom()
				fixtureState.GetPendingPartialWithdrawals().Clear()
			}
			for i := 0; i < fixtureState.ValidatorLength(); i++ {
				require.NoError(t, fixtureState.SetWithdrawalCredentialForValidatorAtIndex(i, common.Hash{}))
			}
			fixtureState.SetNextWithdrawalValidatorIndex(0)
			targetSlot := fixtureState.Slot()
			parentHash := fixtureState.LatestExecutionPayloadHeader().BlockHash

			for _, count := range []int{0, 1} {
				t.Run(fmt.Sprintf("withdrawals_%d", count), func(t *testing.T) {
					baseState, err := fixtureState.Copy()
					require.NoError(t, err)
					if count != 0 {
						require.NoError(t, baseState.SetWithdrawalCredentialForValidatorAtIndex(0, common.Hash{0x01, 0x42}))
						require.NoError(t, baseState.SetWithdrawableEpochForValidatorAtIndex(0, 0))
						require.NoError(t, baseState.SetValidatorBalance(0, 1))
					}
					expected, err := state.GetExpectedWithdrawals(baseState, state.Epoch(baseState))
					require.NoError(t, err)
					require.Len(t, expected.Withdrawals, count)

					for _, rootCase := range []string{"matching", "wrong", "zero"} {
						t.Run(rootCase, func(t *testing.T) {
							ctrl := gomock.NewController(t)
							header := validBuilderHeaderForTest(t, baseState, targetSlot, parentHash)
							switch rootCase {
							case "wrong":
								header.Data.Message.Header.WithdrawalsRoot[0] ^= 0xff
							case "zero":
								header.Data.Message.Header.WithdrawalsRoot = common.Hash{}
							}
							signBuilderHeaderForTest(t, baseState, header)
							builderClient := relayClient(ctrl)
							builderClient.EXPECT().GetHeader(gomock.Any(), int64(targetSlot), parentHash, gomock.Any()).Return(header, nil)
							handler := &ApiHandler{
								beaconChainCfg: baseState.BeaconConfig(),
								routerCfg:      &beacon_router_configuration.RouterConfiguration{Builder: true},
								builderClient:  builderClient,
							}

							got, value, err := handler.getBuilderPayload(t.Context(), baseState, targetSlot)

							if version.AfterOrEqual(clparams.CapellaVersion) && rootCase != "matching" {
								require.ErrorContains(t, err, "withdrawals root")
								require.Nil(t, got)
								require.Nil(t, value)
								return
							}
							require.NoError(t, err)
							require.Same(t, header, got)
							require.Equal(t, header.Data.Message.Value, value.String())
						})
					}
				})
			}
		})
	}
}

func TestGetMEVBoostPayloadRejectsMalformedHeader(t *testing.T) {
	_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	targetSlot := postState.Slot() + 1
	parentHash := postState.LatestExecutionPayloadHeader().BlockHash
	maxBlobs := handler.beaconChainCfg.MaxBlobsPerBlockElectra
	expectedPrevRandao := common.Hash(postState.GetRandaoMixes(targetSlot / handler.beaconChainCfg.SlotsPerEpoch))

	for _, tc := range []struct {
		name    string
		mutate  func(*builder.ExecutionHeader)
		wantErr string
	}{
		{
			name:    "empty value",
			mutate:  func(header *builder.ExecutionHeader) { header.Data.Message.Value = "" },
			wantErr: "invalid builder block value",
		},
		{
			name:    "non-numeric value",
			mutate:  func(header *builder.ExecutionHeader) { header.Data.Message.Value = "not-a-number" },
			wantErr: "invalid builder block value",
		},
		{
			name:    "negative value",
			mutate:  func(header *builder.ExecutionHeader) { header.Data.Message.Value = "-1" },
			wantErr: "invalid builder block value",
		},
		{
			name: "value over uint256",
			mutate: func(header *builder.ExecutionHeader) {
				header.Data.Message.Value = new(big.Int).Lsh(big.NewInt(1), 256).String()
			},
			wantErr: "invalid builder block value",
		},
		{
			name:    "missing execution payload header",
			mutate:  func(header *builder.ExecutionHeader) { header.Data.Message.Header = nil },
			wantErr: "missing execution payload header",
		},
		{
			name:    "missing blob commitments",
			mutate:  func(header *builder.ExecutionHeader) { header.Data.Message.BlobKzgCommitments = nil },
			wantErr: "missing blob KZG commitments",
		},
		{
			name:    "missing execution requests",
			mutate:  func(header *builder.ExecutionHeader) { header.Data.Message.ExecutionRequests = nil },
			wantErr: "missing execution requests",
		},
		{
			name: "wrong parent hash",
			mutate: func(header *builder.ExecutionHeader) {
				header.Data.Message.Header.ParentHash = common.Hash{0xff}
			},
			wantErr: "builder payload parent hash",
		},
		{
			name: "zero block hash",
			mutate: func(header *builder.ExecutionHeader) {
				header.Data.Message.Header.BlockHash = common.Hash{}
			},
			wantErr: "zero block hash",
		},
		{
			name: "wrong prev randao",
			mutate: func(header *builder.ExecutionHeader) {
				header.Data.Message.Header.PrevRandao[0] ^= 0xff
			},
			wantErr: fmt.Sprintf("does not match expected %s", expectedPrevRandao),
		},
		{
			name: "wrong timestamp",
			mutate: func(header *builder.ExecutionHeader) {
				header.Data.Message.Header.Time++
			},
			wantErr: "timestamp",
		},
		{
			name: "too many blob commitments",
			mutate: func(header *builder.ExecutionHeader) {
				for range maxBlobs + 1 {
					header.Data.Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
				}
			},
			wantErr: "too many blob kzg commitments",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			header := validBuilderHeaderForTest(t, postState, targetSlot, parentHash)
			tc.mutate(header)
			builderClient := relayClient(ctrl)
			builderClient.EXPECT().GetHeader(gomock.Any(), int64(targetSlot), gomock.Any(), gomock.Any()).Return(header, nil)
			handler.builderClient = builderClient

			got, value, err := handler.getBuilderPayload(t.Context(), postState, targetSlot)

			require.Nil(t, got)
			require.Nil(t, value)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestParseGloasPublishedBlockRejectsWrapperAndOversizeBodies(t *testing.T) {
	_, _, _, _, _, h, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	h.beaconChainCfg.GloasForkEpoch = 0
	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "wrapper", body: `{"signed_block":{}}`},
		{name: "oversize", body: `{"message":{}}` + strings.Repeat(" ", maxGloasPublishedBlockSize)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			_, err := h.parseRequestBeaconBlock(clparams.GloasVersion, req)
			require.Error(t, err)
		})
	}
}

func TestGetMEVBoostPayloadRejectsNilBlobCommitmentBeforeDeneb(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), false)
	targetSlot := postState.Slot() + 1
	parentHash := postState.LatestExecutionPayloadHeader().BlockHash
	header := validBuilderHeaderForTest(t, postState, targetSlot, parentHash)
	header.Data.Message.BlobKzgCommitments.Append(nil)
	builderClient := relayClient(ctrl)
	builderClient.EXPECT().GetHeader(gomock.Any(), int64(targetSlot), parentHash, gomock.Any()).Return(header, nil)
	handler.builderClient = builderClient

	payload, value, err := handler.getBuilderPayload(t.Context(), postState, targetSlot)

	require.Nil(t, payload)
	require.Nil(t, value)
	require.ErrorContains(t, err, "nil blob kzg commitment")
}

func TestGetBuilderPayloadUsesForkBlobLimit(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.ElectraVersion, clparams.FuluVersion} {
		t.Run(version.String(), func(t *testing.T) {
			_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
			configuredState := state.New(handler.beaconChainCfg)
			require.NoError(t, postState.CopyInto(configuredState))
			postState = configuredState
			if version == clparams.FuluVersion {
				handler.beaconChainCfg.FuluForkEpoch = state.Epoch(postState)
				handler.beaconChainCfg.InitializeForkSchedule()
				require.NoError(t, postState.UpgradeToFulu())
			}
			targetSlot := postState.Slot() + 1
			parentHash := postState.LatestExecutionPayloadHeader().BlockHash
			targetEpoch := targetSlot / handler.beaconChainCfg.SlotsPerEpoch
			require.Equal(t, version, handler.beaconChainCfg.GetCurrentStateVersion(targetEpoch))
			maxBlobs := handler.beaconChainCfg.MaxBlobsPerBlockElectra
			handler.beaconChainCfg.BlobSchedule = []clparams.BlobParameters{{
				Epoch:            targetEpoch,
				MaxBlobsPerBlock: maxBlobs + 2,
			}}
			if version == clparams.FuluVersion {
				maxBlobs += 2
			}

			for _, excess := range []uint64{0, 1} {
				t.Run(fmt.Sprintf("excess_%d", excess), func(t *testing.T) {
					ctrl := gomock.NewController(t)
					header := validBuilderHeaderForTest(t, postState, targetSlot, parentHash)
					for range maxBlobs + excess {
						header.Data.Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
					}
					header.Data.Message.Value = new(big.Int).Lsh(big.NewInt(1), 128).String()
					signBuilderHeaderForTest(t, postState, header)
					builderClient := relayClient(ctrl)
					builderClient.EXPECT().GetHeader(gomock.Any(), int64(targetSlot), parentHash, gomock.Any()).Return(header, nil)
					handler.builderClient = builderClient

					payload, value, err := handler.getBuilderPayload(t.Context(), postState, targetSlot)

					if excess != 0 {
						require.ErrorContains(t, err, "too many blob kzg commitments")
						require.Nil(t, payload)
						require.Nil(t, value)
						return
					}
					require.NoError(t, err)
					require.Same(t, header, payload)
					require.Equal(t, header.Data.Message.Value, value.String())
				})
			}
		})
	}
}

func TestParseGloasPublishedBlockRejectsNonCanonicalSSZ(t *testing.T) {
	_, _, _, _, _, h, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	h.beaconChainCfg.GloasForkEpoch = 0
	block := cltypes.NewSignedBeaconBlock(h.beaconChainCfg, clparams.GloasVersion)
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	encoded = append(encoded, 0)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks", bytes.NewReader(encoded))
	req.Header.Set("Content-Type", "application/octet-stream")

	_, err = h.parseRequestBeaconBlock(clparams.GloasVersion, req)
	require.Error(t, err)
}

func TestPostEthV2BeaconBlocksForwardsGloasBlockToWinningBuilder(t *testing.T) {
	_, _, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	forkchoiceStore.OnTickFn = func(uint64) {}
	handler.beaconChainCfg.GloasForkEpoch = 0
	handler.beaconChainCfg.InitializeForkSchedule()
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = 1
	startBuilderHandoffWindow(handler, block.Block.Slot)
	block.Block.Body.SignedExecutionPayloadBid.Message.BuilderIndex = 1
	body, err := json.Marshal(block)
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	blockService := network_services_mock.NewMockBlockService(ctrl)
	blockService.EXPECT().ValidateGossip(gomock.Any(), gomock.Any()).Return(nil)
	blockService.EXPECT().CommitGossipReservation(gomock.Any())
	blockService.EXPECT().SchedulePublishedBlockForLaterProcessing(gomock.Any(), gomock.Any()).Return(completedPublishedBlockJob{})
	handler.blockService = blockService
	builderClient := builder_mock.NewMockBuilderClient(ctrl)
	builderURL := "https://builder.example"
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	require.True(t, handler.builderRoutes.Add(blockRoot, builderURL))
	forwardedCh := make(chan struct{}, 1)
	builderClient.EXPECT().SubmitSignedBeaconBlock(gomock.Any(), builderURL, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, forwarded *cltypes.SignedBeaconBlock) error {
			require.Equal(t, block.Block.Slot, forwarded.Block.Slot)
			forwardedCh <- struct{}{}
			return nil
		},
	)
	handler.builderClient = builderClient

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	req.Header.Set("Eth-Builder-Url", builderURL)

	_, err = handler.PostEthV2BeaconBlocks(httptest.NewRecorder(), req)
	require.NoError(t, err)
	select {
	case <-forwardedCh:
	case <-time.After(time.Second):
		t.Fatal("signed block was not forwarded to the winning builder")
	}
}

func TestPostEthV2BeaconBlocksBuilderHandoffOutlivesIntegrationCancellation(t *testing.T) {
	_, _, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	forkchoiceStore.OnTickFn = func(uint64) {}
	handler.beaconChainCfg.GloasForkEpoch = 0
	handler.beaconChainCfg.InitializeForkSchedule()
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = 1
	startBuilderHandoffWindow(handler, block.Block.Slot)
	block.Block.Body.SignedExecutionPayloadBid.Message.BuilderIndex = 1
	body, err := json.Marshal(block)
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	waiting := make(chan struct{})
	blockService := network_services_mock.NewMockBlockService(ctrl)
	blockService.EXPECT().ValidateGossip(gomock.Any(), gomock.Any()).Return(nil)
	blockService.EXPECT().CommitGossipReservation(gomock.Any())
	blockService.EXPECT().SchedulePublishedBlockForLaterProcessing(gomock.Any(), gomock.Any()).Return(waitingPublishedBlockJob{waiting: waiting})
	handler.blockService = blockService
	builderURL := "https://builder.example"
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	require.True(t, handler.builderRoutes.Add(blockRoot, builderURL))
	forwarded := make(chan struct{})
	builderClient := builder_mock.NewMockBuilderClient(ctrl)
	builderClient.EXPECT().SubmitSignedBeaconBlock(gomock.Any(), builderURL, gomock.Any()).DoAndReturn(
		func(context.Context, string, *cltypes.SignedBeaconBlock) error {
			close(forwarded)
			return nil
		},
	)
	handler.builderClient = builderClient

	ctx, cancel := context.WithCancel(t.Context())
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/eth/v2/beacon/blocks", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	req.Header.Set("Eth-Builder-Url", builderURL)
	done := make(chan error, 1)
	go func() {
		_, postErr := handler.PostEthV2BeaconBlocks(httptest.NewRecorder(), req)
		done <- postErr
	}()
	<-waiting
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	select {
	case <-forwarded:
	case <-time.After(time.Second):
		t.Fatal("builder handoff did not survive integration cancellation")
	}
}

func TestPostEthV2BeaconBlocksForwardsUnboundBuilderRoute(t *testing.T) {
	_, _, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	forkchoiceStore.OnTickFn = func(uint64) {}
	handler.beaconChainCfg.GloasForkEpoch = 0
	handler.beaconChainCfg.InitializeForkSchedule()
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = 1
	startBuilderHandoffWindow(handler, block.Block.Slot)
	block.Block.Body.SignedExecutionPayloadBid.Message.BuilderIndex = 1
	body, err := json.Marshal(block)
	require.NoError(t, err)
	builderURL := "https://builder.example"
	forwarded := make(chan struct{})
	ctrl := gomock.NewController(t)
	blockService := network_services_mock.NewMockBlockService(ctrl)
	blockService.EXPECT().ValidateGossip(gomock.Any(), gomock.Any()).Return(nil)
	blockService.EXPECT().CommitGossipReservation(gomock.Any())
	blockService.EXPECT().SchedulePublishedBlockForLaterProcessing(gomock.Any(), gomock.Any()).Return(completedPublishedBlockJob{})
	handler.blockService = blockService
	client := builder_mock.NewMockBuilderClient(ctrl)
	client.EXPECT().SubmitSignedBeaconBlockPublic(gomock.Any(), builderURL, gomock.Any()).DoAndReturn(
		func(context.Context, string, *cltypes.SignedBeaconBlock) error {
			close(forwarded)
			return nil
		},
	)
	handler.builderClient = client

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	req.Header.Set("Eth-Builder-Url", builderURL)

	_, err = handler.PostEthV2BeaconBlocks(httptest.NewRecorder(), req)
	require.NoError(t, err)
	select {
	case <-forwarded:
	case <-time.After(time.Second):
		t.Fatal("signed block was not forwarded by the receiving beacon node")
	}
}

func TestPostEthV2BeaconBlocksReturnsAcceptedAndForwardsBuilderAfterPermanentIntegrationFailure(t *testing.T) {
	_, _, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	forkchoiceStore.OnTickFn = func(uint64) {}
	handler.beaconChainCfg.GloasForkEpoch = 0
	handler.beaconChainCfg.InitializeForkSchedule()
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = 1
	startBuilderHandoffWindow(handler, block.Block.Slot)
	block.Block.Body.SignedExecutionPayloadBid.Message.BuilderIndex = 1
	body, err := json.Marshal(block)
	require.NoError(t, err)

	validationErr := fmt.Errorf("%w: execution payload transactions are invalid", forkchoice.ErrBlockInvalid)
	handler.forkchoiceStore = &rejectingOnBlockForkchoice{ForkChoiceStorage: forkchoiceStore, err: validationErr}
	blockService := &replayableBlockService{
		MockBlockService: network_services_mock.NewMockBlockService(gomock.NewController(t)),
		pending:          make(map[publishingBlockKey]common.Hash),
		seen:             make(map[publishingBlockKey]publishingSeenBlock),
		scheduled:        make(chan struct{}, 1),
	}
	handler.blockService = &synchronousPublishedBlockService{replayableBlockService: blockService}
	handler.gossipManager = &failFirstSidecarGossip{}

	builderURL := "https://builder.example"
	forwarded := make(chan struct{})
	client := builder_mock.NewMockBuilderClient(gomock.NewController(t))
	client.EXPECT().SubmitSignedBeaconBlockPublic(gomock.Any(), builderURL, gomock.Any()).DoAndReturn(
		func(context.Context, string, *cltypes.SignedBeaconBlock) error {
			close(forwarded)
			return nil
		},
	)
	handler.builderClient = client

	recorder := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks?broadcast_validation=gossip", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	req.Header.Set("Eth-Builder-Url", builderURL)

	handler.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusAccepted, recorder.Code)
	require.Empty(t, recorder.Body.String())
	select {
	case <-forwarded:
	case <-time.After(time.Second):
		t.Fatal("accepted block was not forwarded to the builder")
	}
}

func TestPostEthV2BeaconBlocksConsensusRejectsPreflightFailureBeforeGossip(t *testing.T) {
	_, _, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	handler.beaconChainCfg.InitializeForkSchedule()
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = 1
	body, err := json.Marshal(block)
	require.NoError(t, err)
	forkchoiceStore.ValidateBlockForPublishingFn = func(got *cltypes.SignedBeaconBlock, rejectEquivocation bool) error {
		require.Equal(t, block.Block.Slot, got.Block.Slot)
		require.False(t, rejectEquivocation)
		return fmt.Errorf("%w: invalid consensus transition", forkchoice.ErrBlockInvalid)
	}
	handler.gossipManager = gossip_mock.NewMockGossip(gomock.NewController(t))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks?broadcast_validation=consensus", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	_, err = handler.PostEthV2BeaconBlocks(httptest.NewRecorder(), req)
	var endpointErr *beaconhttp.EndpointError
	require.ErrorAs(t, err, &endpointErr)
	require.Equal(t, http.StatusBadRequest, endpointErr.Code)
}

func TestPostEthV2BeaconBlocksRejectsIncompleteSlashings(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	block := cltypes.NewDenebSignedBeaconBlock(handler.beaconChainCfg, clparams.ElectraVersion)
	block.SignedBlock.Block.Slot = 1
	body, err := json.Marshal(block)
	require.NoError(t, err)
	zeroRoot := `"0x` + strings.Repeat("0", 64) + `"`
	signature := `"signature":"0x` + strings.Repeat("0", 192) + `"`
	header := `{"message":{"slot":"1","proposer_index":"0","parent_root":` + zeroRoot +
		`,"state_root":` + zeroRoot + `,"body_root":` + zeroRoot + `},` + signature + `}`
	for _, tc := range []struct {
		name, field, value string
	}{
		{name: "null attestation data", field: "attester_slashings", value: `[{"attestation_1":{"data":null},"attestation_2":{}}]`},
		{name: "null signed header", field: "proposer_slashings", value: `[{"signed_header_1":null,"signed_header_2":` + header + `}]`},
		{name: "null header message", field: "proposer_slashings", value: `[{"signed_header_1":{"message":null,` + signature + `},"signed_header_2":` + header + `}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			empty := `"` + tc.field + `":[]`
			require.Contains(t, string(body), empty)
			malformed := strings.Replace(string(body), empty, `"`+tc.field+`":`+tc.value, 1)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks", strings.NewReader(malformed))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Eth-Consensus-Version", clparams.ElectraVersion.String())

			_, err := handler.PostEthV2BeaconBlocks(httptest.NewRecorder(), req)
			var endpointErr *beaconhttp.EndpointError
			require.ErrorAs(t, err, &endpointErr)
			require.Equal(t, http.StatusBadRequest, endpointErr.Code)
		})
	}
}

func TestPostEthV2BeaconBlocksConsensusBroadcastsBeforeExecutionInvalidation(t *testing.T) {
	_, _, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	forkchoiceStore.OnTickFn = func(uint64) {}
	handler.beaconChainCfg.GloasForkEpoch = 0
	handler.beaconChainCfg.InitializeForkSchedule()
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = 1
	body, err := json.Marshal(block)
	require.NoError(t, err)
	preflightCalls := 0
	forkchoiceStore.ValidateBlockForPublishingFn = func(*cltypes.SignedBeaconBlock, bool) error {
		preflightCalls++
		return nil
	}
	handler.forkchoiceStore = &rejectingOnBlockForkchoice{
		ForkChoiceStorage: forkchoiceStore,
		err:               fmt.Errorf("%w: execution payload transactions are invalid", forkchoice.ErrBlockInvalid),
	}
	blockService := &replayableBlockService{
		MockBlockService: network_services_mock.NewMockBlockService(gomock.NewController(t)),
		pending:          make(map[publishingBlockKey]common.Hash),
		seen:             make(map[publishingBlockKey]publishingSeenBlock),
		scheduled:        make(chan struct{}, 1),
	}
	handler.blockService = &synchronousPublishedBlockService{replayableBlockService: blockService}
	gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameBeaconBlock, gomock.Any()).Return(nil)
	handler.gossipManager = gossipManager

	recorder := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks?broadcast_validation=consensus", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/plain")
	req.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	handler.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusAccepted, recorder.Code)
	require.Empty(t, recorder.Header().Get("Content-Type"))
	require.Empty(t, recorder.Body.String())
	require.Equal(t, 1, preflightCalls)
}

func TestPostEthV2BeaconBlocksReturnsServerErrorForTransientIntegrationFailure(t *testing.T) {
	_, _, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	forkchoiceStore.OnTickFn = func(uint64) {}
	handler.beaconChainCfg.GloasForkEpoch = 0
	handler.beaconChainCfg.InitializeForkSchedule()
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = 1
	body, err := json.Marshal(block)
	require.NoError(t, err)
	handler.forkchoiceStore = &rejectingOnBlockForkchoice{ForkChoiceStorage: forkchoiceStore, err: errors.New("database unavailable")}
	blockService := &replayableBlockService{
		MockBlockService: network_services_mock.NewMockBlockService(gomock.NewController(t)),
		pending:          make(map[publishingBlockKey]common.Hash),
		seen:             make(map[publishingBlockKey]publishingSeenBlock),
		scheduled:        make(chan struct{}, 1),
	}
	handler.blockService = &synchronousPublishedBlockService{replayableBlockService: blockService}
	handler.gossipManager = &failFirstSidecarGossip{}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks?broadcast_validation=gossip", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	_, err = handler.PostEthV2BeaconBlocks(httptest.NewRecorder(), req)
	var endpointErr *beaconhttp.EndpointError
	require.ErrorAs(t, err, &endpointErr)
	require.Equal(t, http.StatusInternalServerError, endpointErr.Code)
}

func TestPostEthV1BeaconBlocksDoesNotWaitForFullIntegration(t *testing.T) {
	_, _, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	forkchoiceStore.OnTickFn = func(uint64) {}
	version := handler.beaconChainCfg.GetCurrentStateVersion(handler.ethClock.GetCurrentEpoch())
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, version)
	block.Block.Slot = 1
	body, err := json.Marshal(&cltypes.DenebSignedBeaconBlock{SignedBlock: block})
	require.NoError(t, err)
	handler.forkchoiceStore = &rejectingOnBlockForkchoice{
		ForkChoiceStorage: forkchoiceStore,
		err:               fmt.Errorf("%w: integration rejected", forkchoice.ErrBlockInvalid),
	}
	blockService := &replayableBlockService{
		MockBlockService: network_services_mock.NewMockBlockService(gomock.NewController(t)),
		pending:          make(map[publishingBlockKey]common.Hash),
		seen:             make(map[publishingBlockKey]publishingSeenBlock),
		scheduled:        make(chan struct{}, 1),
	}
	handler.blockService = &synchronousPublishedBlockService{replayableBlockService: blockService}
	handler.gossipManager = &failFirstSidecarGossip{}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/blocks", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	requireEmptyOK(t, handler.PostEthV1BeaconBlocks, req)
}

func requireEmptyOK(t *testing.T, handle beaconhttp.EndpointHandlerFunc[*beaconhttp.BeaconResponse], req *http.Request) {
	t.Helper()
	response, err := handle(httptest.NewRecorder(), req)
	require.NoError(t, err)
	send := beaconhttp.HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*beaconhttp.BeaconResponse, error) {
		return response, nil
	})
	for _, accept := range []string{"", "application/json", "application/octet-stream", "text/plain", "*/*"} {
		req.Header.Set("Accept", accept)
		recorder := httptest.NewRecorder()
		send(recorder, req)
		require.Equal(t, http.StatusOK, recorder.Code, "%q: %s", accept, recorder.Body)
		require.Empty(t, recorder.Header().Get("Content-Type"), "%q", accept)
		require.Empty(t, recorder.Body.String(), "%q", accept)
	}
}

func newBuilderHandoff(version clparams.StateVersion) (*ApiHandler, *cltypes.SignedBeaconBlock) {
	cfg := clparams.MainnetBeaconConfig
	if version >= clparams.GloasVersion {
		scheduleForksThroughGloas(&cfg)
	}
	handler := &ApiHandler{
		logger:         log.Root(),
		beaconChainCfg: &cfg,
		builderRoutes:  newBuilderRouteStore(builderRouteCapacity, builderRouteTTL, time.Now),
	}
	block := cltypes.NewSignedBeaconBlock(&cfg, version)
	startBuilderHandoffWindow(handler, block.Block.Slot)
	return handler, block
}

func TestForwardPublishedBlockToBuilderOnlyOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler, block := newBuilderHandoff(clparams.GloasVersion)
		blockRoot, err := block.Block.HashSSZ()
		require.NoError(t, err)
		builderURL := "https://builder.example"
		require.True(t, handler.builderRoutes.Add(blockRoot, builderURL))

		ctrl := gomock.NewController(t)
		builderClient := builder_mock.NewMockBuilderClient(ctrl)
		forwardedCh := make(chan struct{})
		release := make(chan struct{})
		builderClient.EXPECT().SubmitSignedBeaconBlock(gomock.Any(), builderURL, block).DoAndReturn(
			func(context.Context, string, *cltypes.SignedBeaconBlock) error {
				close(forwardedCh)
				<-release
				return nil
			},
		)
		handler.builderClient = builderClient

		handler.forwardPublishedBlockToBuilder(builderURL, block)
		requireClosedWithin(t, forwardedCh, time.Second, "signed block was not forwarded")
		for range 32 {
			handler.forwardPublishedBlockToBuilder(builderURL, block)
		}
		synctest.Wait()
		close(release)
	})
}

func TestForwardPublishedBlockTrustedReservationSupersedesUnboundClaim(t *testing.T) {
	handler, block := newBuilderHandoff(clparams.GloasVersion)
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	builderURL := "https://builder.example"
	require.True(t, handler.builderRoutes.Reserve())
	unboundClaimID, _, claimed := handler.builderRoutes.ClaimOrAdd(blockRoot, builderURL)
	require.True(t, claimed)
	require.True(t, handler.builderRoutes.CommitReservation(blockRoot, builderURL))

	ctrl := gomock.NewController(t)
	builderClient := builder_mock.NewMockBuilderClient(ctrl)
	forwarded := make(chan struct{})
	release := make(chan struct{})
	builderClient.EXPECT().SubmitSignedBeaconBlock(gomock.Any(), builderURL, block).DoAndReturn(
		func(context.Context, string, *cltypes.SignedBeaconBlock) error {
			close(forwarded)
			<-release
			return nil
		},
	)
	handler.builderClient = builderClient

	handler.forwardPublishedBlockToBuilder(builderURL, block)
	requireClosedWithin(t, forwarded, time.Second, "trusted route was not forwarded")
	handler.builderRoutes.Complete(blockRoot, builderURL, unboundClaimID, true)
	handler.forwardPublishedBlockToBuilder(builderURL, block)
	close(release)
	require.Eventually(t, func() bool {
		handler.builderRoutes.mu.Lock()
		defer handler.builderRoutes.mu.Unlock()
		route := handler.builderRoutes.routes[builderRouteKey{root: blockRoot, url: builderURL}]
		return route != nil && route.state == builderRouteSpent
	}, time.Second, time.Millisecond)
}

func TestForwardPublishedBlockToBuilderDoesNotForwardPreGloasBlock(t *testing.T) {
	handler, block := newBuilderHandoff(clparams.ElectraVersion)
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	builderURL := "https://builder.example"
	require.True(t, handler.builderRoutes.Add(blockRoot, builderURL))
	handler.builderClient = builder_mock.NewMockBuilderClient(gomock.NewController(t))

	handler.forwardPublishedBlockToBuilder(builderURL, block)

	_, claimed := handler.builderRoutes.Claim(blockRoot, builderURL)
	require.True(t, claimed)
}

func TestForwardPublishedBlockToBuilderDoesNotStartPastPayloadDeadline(t *testing.T) {
	handler, block := newBuilderHandoff(clparams.GloasVersion)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	builderURL := "https://builder.example"
	require.True(t, handler.builderRoutes.Add(root, builderURL))
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetSlotTime(block.Block.Slot).Return(time.Now().Add(-time.Minute))
	handler.ethClock = clock
	handler.builderClient = builder_mock.NewMockBuilderClient(ctrl)

	handler.forwardPublishedBlockToBuilder(builderURL, block)

	_, claimed := handler.builderRoutes.Claim(root, builderURL)
	require.True(t, claimed)
}

func TestForwardPublishedBlockToBuilderStopsAtPayloadDeadline(t *testing.T) {
	handler, block := newBuilderHandoff(clparams.GloasVersion)
	handler.beaconChainCfg.SecondsPerSlot = 1
	handler.beaconChainCfg.PayloadDueBps = 1000
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	builderURL := "https://builder.example"
	require.True(t, handler.builderRoutes.Add(root, builderURL))
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetSlotTime(block.Block.Slot).Return(time.Now()).AnyTimes()
	handler.ethClock = clock
	started := make(chan struct{})
	builderClient := builder_mock.NewMockBuilderClient(ctrl)
	builderClient.EXPECT().SubmitSignedBeaconBlock(gomock.Any(), builderURL, block).DoAndReturn(
		func(context.Context, string, *cltypes.SignedBeaconBlock) error {
			close(started)
			return errors.New("unavailable")
		},
	)
	handler.builderClient = builderClient

	handler.forwardPublishedBlockToBuilder(builderURL, block)
	requireClosed(t, started, "builder submission did not start")
	require.Eventually(t, func() bool {
		handler.builderRoutes.mu.Lock()
		defer handler.builderRoutes.mu.Unlock()
		return handler.builderRoutes.routes[builderRouteKey{root: root, url: builderURL}].state == builderRouteIdle
	}, time.Second, time.Millisecond)
}

func TestForwardPublishedBlockToBuilderCancelsAtPayloadDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler, block := newBuilderHandoff(clparams.GloasVersion)
		handler.beaconChainCfg.SecondsPerSlot = 1
		handler.beaconChainCfg.PayloadDueBps = 1000
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		builderURL := "https://builder.example"
		require.True(t, handler.builderRoutes.Add(root, builderURL))
		ctrl := gomock.NewController(t)
		slotStart := time.Now().Add(-40 * time.Millisecond)
		handler.ethClock = slotTimeClock{slotStart: slotStart}
		var submitErr error
		done := make(chan struct{})
		builderClient := builder_mock.NewMockBuilderClient(ctrl)
		builderClient.EXPECT().SubmitSignedBeaconBlock(gomock.Any(), builderURL, block).DoAndReturn(
			func(ctx context.Context, _ string, _ *cltypes.SignedBeaconBlock) error {
				select {
				case <-ctx.Done():
				case <-time.After(time.Second):
				}
				submitErr = ctx.Err()
				close(done)
				return submitErr
			},
		)
		handler.builderClient = builderClient

		handler.forwardPublishedBlockToBuilder(builderURL, block)
		requireClosedWithin(t, done, 2*time.Second, "builder submission did not finish")
		require.ErrorIs(t, submitErr, context.DeadlineExceeded)
		require.Equal(t, slotStart.Add(100*time.Millisecond), time.Now())
	})
}

func TestConfiguredBuilderReservationCancelsPreemptedUntrustedHandoff(t *testing.T) {
	handler, block := newBuilderHandoff(clparams.GloasVersion)
	handler.builderRoutes = newBuilderRouteStore(1, time.Minute, time.Now)
	started := make(chan struct{})
	canceled := make(chan struct{})
	ctrl := gomock.NewController(t)
	builderClient := builder_mock.NewMockBuilderClient(ctrl)
	builderClient.EXPECT().SubmitSignedBeaconBlockPublic(gomock.Any(), "https://untrusted.example", block).DoAndReturn(
		func(ctx context.Context, _ string, _ *cltypes.SignedBeaconBlock) error {
			close(started)
			<-ctx.Done()
			close(canceled)
			return ctx.Err()
		},
	)
	handler.builderClient = builderClient

	handler.forwardPublishedBlockToBuilder("https://untrusted.example", block)
	requireClosed(t, started, "untrusted builder submission did not start")
	require.True(t, handler.builderRoutes.Reserve())
	requireClosedWithin(t, canceled, time.Second, "preempted untrusted handoff retained its builder request")
	handler.builderRoutes.ReleaseReservation()
}

func TestForwardPublishedBlockToBuilderRetriesAfterFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler, block := newBuilderHandoff(clparams.GloasVersion)
		blockRoot, err := block.Block.HashSSZ()
		require.NoError(t, err)
		builderURL := "https://builder.example"
		require.True(t, handler.builderRoutes.Add(blockRoot, builderURL))

		ctrl := gomock.NewController(t)
		builderClient := builder_mock.NewMockBuilderClient(ctrl)
		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		thirdDone := make(chan struct{})
		gomock.InOrder(
			builderClient.EXPECT().SubmitSignedBeaconBlock(gomock.Any(), builderURL, block).DoAndReturn(
				func(context.Context, string, *cltypes.SignedBeaconBlock) error {
					close(firstStarted)
					<-releaseFirst
					return errors.New("temporary failure")
				},
			),
			builderClient.EXPECT().SubmitSignedBeaconBlock(gomock.Any(), builderURL, block).DoAndReturn(
				func(context.Context, string, *cltypes.SignedBeaconBlock) error {
					return errors.New("still unavailable")
				},
			),
			builderClient.EXPECT().SubmitSignedBeaconBlock(gomock.Any(), builderURL, block).DoAndReturn(
				func(context.Context, string, *cltypes.SignedBeaconBlock) error {
					close(thirdDone)
					return nil
				},
			),
		)
		handler.builderClient = builderClient

		handler.forwardPublishedBlockToBuilder(builderURL, block)
		requireClosedWithin(t, firstStarted, time.Second, "first submission did not start")
		for range 32 {
			handler.forwardPublishedBlockToBuilder(builderURL, block)
		}
		close(releaseFirst)
		requireClosedWithin(t, thirdDone, 2*time.Second, "submission was not retained through repeated failure")
	})
}

type publicBuilderSubmitter struct {
	builder.BuilderClient
	submit func(context.Context, string, *cltypes.SignedBeaconBlock) error
}

func relayClient(ctrl *gomock.Controller) *builder_mock.MockBuilderClient {
	client := builder_mock.NewMockBuilderClient(ctrl)
	client.EXPECT().RelayConfigured().Return(true).AnyTimes()
	return client
}

func (c *publicBuilderSubmitter) SubmitSignedBeaconBlockPublic(ctx context.Context, builderURL string, block *cltypes.SignedBeaconBlock) error {
	return c.submit(ctx, builderURL, block)
}

func TestForwardPublishedBlockUnboundFailuresConsumeRouteBudget(t *testing.T) {
	handler, block := newBuilderHandoff(clparams.GloasVersion)
	handler.builderRoutes = newBuilderRouteStore(1, time.Minute, time.Now)
	handler.beaconChainCfg.SecondsPerSlot = 1
	handler.beaconChainCfg.PayloadDueBps = 1000
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetSlotTime(block.Block.Slot).DoAndReturn(func(uint64) time.Time { return time.Now() }).Times(2)
	handler.ethClock = clock
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	firstURL := "https://one.example"
	secondURL := "https://two.example"
	firstDone := make(chan struct{})
	secondStarted := make(chan struct{})
	var firstCalls atomic.Int32
	handler.builderClient = &publicBuilderSubmitter{submit: func(_ context.Context, builderURL string, _ *cltypes.SignedBeaconBlock) error {
		if builderURL == firstURL {
			if firstCalls.Add(1) == 1 {
				close(firstDone)
			}
			return errors.New("unavailable")
		}
		close(secondStarted)
		return nil
	}}

	handler.forwardPublishedBlockToBuilder(firstURL, block)
	requireClosedWithin(t, firstDone, time.Second, "unbound route attempts did not finish")
	require.Eventually(t, func() bool {
		handler.builderRoutes.mu.Lock()
		defer handler.builderRoutes.mu.Unlock()
		route := handler.builderRoutes.routes[builderRouteKey{root: root, url: firstURL}]
		return route != nil && route.state == builderRouteSpent
	}, time.Second, time.Millisecond)
	handler.forwardPublishedBlockToBuilder(secondURL, block)
	handler.builderRoutes.mu.Lock()
	_, firstPresent := handler.builderRoutes.routes[builderRouteKey{root: root, url: firstURL}]
	routeCount := len(handler.builderRoutes.routes)
	handler.builderRoutes.mu.Unlock()
	require.Equal(t, 1, routeCount)
	require.True(t, firstPresent)
	select {
	case <-secondStarted:
		t.Fatal("failed unbound forwarding did not consume the route budget")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestValidateSelfBuildPayloadAvailablePreservesUnsignedPayloadForValidator(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	payloadHash := common.HexToHash("0x1234")
	block.Block.Body.SignedExecutionPayloadBid.Message.BuilderIndex = clparams.BuilderIndexSelfBuild
	block.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = payloadHash
	cacheEntry := &selfBuildPayload{Payload: cltypes.NewEth1Block(clparams.GloasVersion, handler.beaconChainCfg)}
	cacheEntry.Payload.BlockHash = payloadHash
	handler.selfBuildPayloads.Add(payloadHash, cacheEntry)

	require.NoError(t, handler.validateSelfBuildPayloadAvailable(block))
	retained, ok := handler.selfBuildPayloads.Get(payloadHash)
	require.True(t, ok)
	require.Same(t, cacheEntry, retained)
	require.Empty(t, fcu.Envelopes)
}

func TestParseBlockPublishingValidationRejectsUnknownV2Value(t *testing.T) {
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks?broadcast_validation=fast", nil)
	_, err := (&ApiHandler{}).parseBlockPublishingValidation(req, 2)
	require.Error(t, err)

	for _, value := range []BlockPublishingValidation{
		BlockPublishingValidationGossip,
		BlockPublishingValidationConsensus,
		BlockPublishingValidationConsensusAndEquivocation,
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blocks?broadcast_validation="+string(value), nil)
		got, err := (&ApiHandler{}).parseBlockPublishingValidation(req, 2)
		require.NoError(t, err)
		require.Equal(t, value, got)
	}
}

func TestBroadcastBlockRunsGossipValidationBeforePublishing(t *testing.T) {
	ctrl := gomock.NewController(t)
	blockService := network_services_mock.NewMockBlockService(ctrl)
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	validationErr := errors.New("invalid gossip block")
	blockService.EXPECT().ValidateGossip(gomock.Any(), block).Return(validationErr)

	err := (&ApiHandler{blockService: blockService}).broadcastBlock(t.Context(), block, BlockPublishingValidationGossip)
	require.ErrorIs(t, err, errPublishedBlockValidation)
	require.ErrorContains(t, err, validationErr.Error())
}

func TestBroadcastBlockRejectsKnownRootWithDifferentSignature(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.GloasVersion} {
		for _, validation := range []BlockPublishingValidation{BlockPublishingValidationConsensus, BlockPublishingValidationConsensusAndEquivocation} {
			t.Run(version.String()+"/"+string(validation), func(t *testing.T) {
				_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
				stored := blocks[1]
				if version == clparams.GloasVersion {
					stored = cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, version)
					stored.Block.Slot = blocks[1].Block.Slot
				}
				root, err := stored.Block.HashSSZ()
				require.NoError(t, err)
				fcu.Headers[root] = stored.SignedBeaconBlockHeader().Header
				fcu.Blocks[root] = stored
				fcu.OnTickFn = func(uint64) {}

				incoming := &cltypes.SignedBeaconBlock{Block: stored.Block, Signature: stored.Signature}
				incoming.Signature[0] ^= 1
				incomingRoot, rootErr := incoming.Block.HashSSZ()
				require.NoError(t, rootErr)
				require.Equal(t, root, incomingRoot)
				handler.gossipManager = gossip_mock.NewMockGossip(gomock.NewController(t))
				handler.indiciesDB = unavailableUpdateDB{RwDB: handler.indiciesDB}

				err = handler.broadcastBlock(t.Context(), incoming, validation)
				require.ErrorIs(t, err, errPublishedBlockValidation)
				require.Same(t, stored, fcu.Blocks[root])
			})
		}
	}
}

func TestBroadcastBlockAcceptsExactKnownReplay(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.GloasVersion} {
		t.Run(version.String(), func(t *testing.T) {
			_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
			block := blocks[1]
			if version == clparams.GloasVersion {
				block = cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, version)
				block.Block.Slot = blocks[1].Block.Slot
			}
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			fcu.Headers[root] = block.SignedBeaconBlockHeader().Header
			fcu.Blocks[root] = block
			fcu.StateAtBlockRootVal[root] = postState
			fcu.HeadVal = root
			fcu.HeadSlotVal = block.Block.Slot
			fcu.OnTickFn = func(uint64) {}
			fcu.Eth1Hashes = map[common.Hash]common.Hash{root: {1}}
			ctrl := gomock.NewController(t)
			engine := execution_client.NewMockExecutionEngine(ctrl)
			engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).Times(2)
			handler.engine = engine
			handler.attestationProducer = attestation_producer.New(handler.beaconChainCfg)
			gossipManager := gossip_mock.NewMockGossip(ctrl)
			gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameBeaconBlock, gomock.Any()).Return(nil).Times(2)
			handler.gossipManager = gossipManager

			incoming := &cltypes.SignedBeaconBlock{Block: block.Block, Signature: block.Signature}
			incomingRoot, err := incoming.Block.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, root, incomingRoot)
			_, known := fcu.GetHeader(incomingRoot)
			require.True(t, known)
			for _, validation := range []BlockPublishingValidation{BlockPublishingValidationConsensus, BlockPublishingValidationConsensusAndEquivocation} {
				require.NoError(t, handler.broadcastBlock(t.Context(), incoming, validation))
			}
		})
	}
}

func TestBroadcastBlockRejectsUnknownBlockAtFinalizedHorizonBeforeWrites(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.GloasVersion} {
		for _, validation := range []BlockPublishingValidation{BlockPublishingValidationConsensus, BlockPublishingValidationConsensusAndEquivocation} {
			t.Run(version.String()+"/"+string(validation), func(t *testing.T) {
				ctrl := gomock.NewController(t)
				_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
				block := blocks[1]
				if version == clparams.GloasVersion {
					block = cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, version)
					block.Block.Slot = blocks[1].Block.Slot
				}
				fcu.FinalizedSlotVal = block.Block.Slot
				handler.blobStoage = blob_storage_mock.NewMockBlobStorage(ctrl)
				handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
				handler.indiciesDB = unavailableUpdateDB{RwDB: handler.indiciesDB}

				err := handler.broadcastBlock(t.Context(), block, validation)
				require.ErrorIs(t, err, errPublishedBlockValidation)
				require.ErrorContains(t, err, "finalized validation horizon")
			})
		}
	}
}

func TestBroadcastBlockReportsAcceptedWhenEquivocationAppearsDuringIntegration(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := blocks[1]
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.StateAtBlockRootVal[root] = postState
	fcu.HeadVal = root
	fcu.HeadSlotVal = block.Block.Slot
	fcu.OnTickFn = func(uint64) {}
	handler.forkchoiceStore = &conflictAfterValidationForkchoice{ForkChoiceStorage: fcu}
	handler.attestationProducer = attestation_producer.New(handler.beaconChainCfg)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameBeaconBlock, gomock.Any()).Return(nil)
	handler.gossipManager = gossipManager

	err = handler.broadcastBlock(t.Context(), block, BlockPublishingValidationConsensusAndEquivocation)

	require.ErrorIs(t, err, errPublishedBlockAccepted)
	require.ErrorContains(t, err, "conflicts with a previously validated proposal")
}

func TestBroadcastBlockRejectsKnownBlockAfterConflictingProposal(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = blocks[1].Block.Slot
	block.Block.ProposerIndex = 7
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	conflict := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	conflict.Block.Slot = block.Block.Slot
	conflict.Block.ProposerIndex = block.Block.ProposerIndex
	conflict.Block.StateRoot[0] = 1
	fcu.Headers[root] = block.SignedBeaconBlockHeader().Header
	fcu.Headers[common.Hash{0xff}] = conflict.SignedBeaconBlockHeader().Header
	fcu.Blocks[root] = block
	fcu.Blocks[common.Hash{0xff}] = conflict
	handler.indiciesDB = unavailableUpdateDB{RwDB: handler.indiciesDB}
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)

	err = handler.broadcastBlock(t.Context(), block, BlockPublishingValidationConsensusAndEquivocation)

	require.ErrorIs(t, err, errPublishedBlockValidation)
	require.ErrorContains(t, err, "conflicts with a previously validated proposal")
}

func TestBroadcastBlockReleasesGossipReservationAfterPreparationFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	blockService := network_services_mock.NewMockBlockService(ctrl)
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
	blobBundles, err := lru.New[common.Bytes48, BlobBundle]("test-blobs", 1)
	require.NoError(t, err)
	blockService.EXPECT().ValidateGossip(gomock.Any(), block).Return(nil)
	blockService.EXPECT().ReleaseGossipReservation(block)

	err = (&ApiHandler{blockService: blockService, blobBundles: blobBundles}).broadcastBlock(t.Context(), block, BlockPublishingValidationGossip)
	require.ErrorContains(t, err, "missing blob bundle")
}

func TestBroadcastBlockDoesNotStoreBeforeBlockPublication(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, blocks, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := blocks[1]
	blockService := network_services_mock.NewMockBlockService(ctrl)
	blockService.EXPECT().ValidateGossip(gomock.Any(), block).Return(nil)
	blockService.EXPECT().ReleaseGossipReservation(block)
	handler.blockService = blockService
	storeCalled := make(chan struct{})
	var closeStoreCalled sync.Once
	blobStorage := blob_storage_mock.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().WriteBlobSidecars(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, common.Hash, []*cltypes.BlobSidecar) error {
		closeStoreCalled.Do(func() { close(storeCalled) })
		return nil
	}).AnyTimes()
	handler.blobStoage = blobStorage
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameBeaconBlock, gomock.Any()).Return(errors.New("block unavailable"))
	handler.gossipManager = gossipManager

	err := handler.broadcastBlock(t.Context(), block, BlockPublishingValidationGossip)
	require.ErrorContains(t, err, "block unavailable")
	select {
	case <-storeCalled:
		t.Fatal("block storage started before beacon block publication succeeded")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestBroadcastBlockSchedulesFullRecoveryAfterBlobStorageFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, blocks, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	block := blocks[1]
	commitment := &cltypes.KZGCommitment{1}
	block.Block.Body.BlobKzgCommitments = solid.NewStaticListSSZ[*cltypes.KZGCommitment](1, 48)
	block.Block.Body.BlobKzgCommitments.Append(commitment)
	handler.blobBundles.Add(common.Bytes48(*commitment), BlobBundle{
		Commitment: common.Bytes48(*commitment),
		Blob:       &cltypes.Blob{},
		KzgProofs:  []common.Bytes48{{1}},
	})
	blockService := network_services_mock.NewMockBlockService(ctrl)
	blockService.EXPECT().ValidateGossip(gomock.Any(), block).Return(nil)
	blockService.EXPECT().CommitGossipReservation(block)
	blockService.EXPECT().ReleaseGossipReservation(block)
	blockService.EXPECT().ScheduleBlockForLaterProcessing(block).Times(0)
	scheduledStore := make(chan func(context.Context) error, 1)
	blockService.EXPECT().SchedulePublishedBlockForLaterProcessing(block, gomock.Any()).DoAndReturn(func(_ *cltypes.SignedBeaconBlock, store func(context.Context) error) clservices.PublishedBlockJob {
		scheduledStore <- store
		return completedPublishedBlockJob{}
	})
	handler.blockService = blockService
	blobStorage := blob_storage_mock.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().WriteBlobSidecars(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, common.Hash, []*cltypes.BlobSidecar) error {
		return errors.New("storage unavailable")
	}).Times(1)
	handler.blobStoage = blobStorage
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	blockDigest, err := handler.ethClock.ComputeForkDigest(block.Block.Slot / handler.beaconChainCfg.SlotsPerEpoch)
	require.NoError(t, err)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), blockDigest, gossip.TopicNameBeaconBlock, gomock.Any()).Return(nil)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), blockDigest, gossip.TopicNameBlobSidecar(uint64(0)), gomock.Any()).Return(errors.New("sidecar unavailable"))
	handler.gossipManager = gossipManager

	err = handler.broadcastBlock(t.Context(), block, BlockPublishingValidationGossip)
	require.ErrorContains(t, err, "sidecar unavailable")
	select {
	case store := <-scheduledStore:
		require.ErrorContains(t, store(t.Context()), "storage unavailable")
	case <-time.After(time.Second):
		t.Fatal("full published-block storage was not scheduled")
	}
}

func TestBroadcastBlockSchedulesRecoveryAfterSidecarsAndForkchoiceSucceed(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	block := blocks[1]
	commitment := &cltypes.KZGCommitment{1}
	block.Block.Body.BlobKzgCommitments = solid.NewStaticListSSZ[*cltypes.KZGCommitment](1, 48)
	block.Block.Body.BlobKzgCommitments.Append(commitment)
	handler.blobBundles.Add(common.Bytes48(*commitment), BlobBundle{
		Commitment: common.Bytes48(*commitment),
		Blob:       &cltypes.Blob{},
		KzgProofs:  []common.Bytes48{{1}},
	})
	handler.indiciesDB = unavailableUpdateDB{RwDB: handler.indiciesDB}
	fcu.OnTickFn = func(uint64) {}

	blockService := network_services_mock.NewMockBlockService(ctrl)
	blockService.EXPECT().ValidateGossip(gomock.Any(), block).Return(nil)
	blockService.EXPECT().CommitGossipReservation(block)
	scheduledStore := make(chan func(context.Context) error, 1)
	blockService.EXPECT().SchedulePublishedBlockForLaterProcessing(block, gomock.Any()).DoAndReturn(func(_ *cltypes.SignedBeaconBlock, store func(context.Context) error) clservices.PublishedBlockJob {
		scheduledStore <- store
		return completedPublishedBlockJob{}
	})
	handler.blockService = blockService
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	blockDigest, err := handler.ethClock.ComputeForkDigest(block.Block.Slot / handler.beaconChainCfg.SlotsPerEpoch)
	require.NoError(t, err)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), blockDigest, gossip.TopicNameBeaconBlock, gomock.Any()).Return(nil)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), blockDigest, gossip.TopicNameBlobSidecar(uint64(0)), gomock.Any()).Return(nil)
	handler.gossipManager = gossipManager

	require.NoError(t, handler.broadcastBlock(t.Context(), block, BlockPublishingValidationGossip))
	select {
	case store := <-scheduledStore:
		require.ErrorContains(t, store(t.Context()), "database unavailable")
	case <-time.After(time.Second):
		t.Fatal("post-forkchoice database failure was not scheduled")
	}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	sidecars, found, err := handler.blobStoage.ReadBlobSidecars(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, sidecars, 1)
}

func TestStoreBlockAndBlobsDoesNotRepeatForkchoiceAfterDatabaseFailure(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := blocks[1]
	fcu.OnTickFn = func(uint64) {}
	installing := &installingForkchoice{
		ForkChoiceStorage: fcu,
		headers:           make(map[common.Hash]*cltypes.BeaconBlockHeader),
		blocks:            make(map[common.Hash]*cltypes.SignedBeaconBlock),
	}
	handler.forkchoiceStore = installing
	handler.indiciesDB = unavailableUpdateDB{RwDB: handler.indiciesDB}
	handler.emitters = beaconevents.NewEventEmitter()
	indicesChanged := handler.emitters.BlockIndicesChanged()

	for range 2 {
		err := handler.storeBlockAndBlobs(t.Context(), block, nil, nil, BlockPublishingValidationGossip, func() {})
		require.ErrorContains(t, err, "database unavailable")
		var writeErr *clservices.AcceptedBlockWriteError
		require.ErrorAs(t, err, &writeErr)
		require.Same(t, block, writeErr.Block)
	}
	select {
	case <-indicesChanged:
		t.Fatal("failed writes must not notify index readers")
	default:
	}
	require.Equal(t, 1, installing.onBlockCalls)
}

func TestStoreBlockAndBlobsToleratesDeferredForkchoice(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := blocks[1]
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Headers[root] = block.SignedBeaconBlockHeader().Header
	fcu.Blocks[root] = block
	fcu.StateAtBlockRootVal[root] = postState
	fcu.HeadVal = root
	fcu.HeadSlotVal = block.Block.Slot
	fcu.OnTickFn = func(uint64) {}
	fcu.Eth1Hashes = map[common.Hash]common.Hash{root: {1}}
	engine := execution_client.NewMockExecutionEngine(ctrl)
	handler.engine = engine
	handler.attestationProducer = attestation_producer.New(handler.beaconChainCfg)
	handler.emitters = beaconevents.NewEventEmitter()
	for _, responseErr := range []error{execution_client.ErrForkChoiceUpdateBusy, execution_client.ErrForkChoiceUpdateSyncing, execution_client.ErrForkChoiceUpdateTimeout} {
		engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), nil, gomock.Any()).Return(nil, responseErr)
		indicesChanged := handler.emitters.BlockIndicesChanged()
		err = handler.storeBlockAndBlobs(t.Context(), block, nil, nil, BlockPublishingValidationConsensus, func() {})
		require.NoError(t, err)
		select {
		case <-indicesChanged:
		default:
			t.Fatal("the committed block indices must notify readers even if fork choice is deferred")
		}
	}
}

type installCountingSyncedData struct {
	synced_data.SyncedData
	copiedInstalls, ownedInstalls int
}

func (s *installCountingSyncedData) OnHeadStateWithBlockRoot(headState *state.CachingBeaconState, root common.Hash) error {
	s.copiedInstalls++
	return s.SyncedData.OnHeadStateWithBlockRoot(headState, root)
}

func (s *installCountingSyncedData) OnOwnedHeadStateWithBlockRoot(headState *state.CachingBeaconState, root common.Hash) error {
	s.ownedInstalls++
	return s.SyncedData.OnOwnedHeadStateWithBlockRoot(headState, root)
}

func TestStoreBlockAndBlobsInstallsTheOwnedHeadStateBeforeGloas(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := blocks[1]
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Headers[root] = block.SignedBeaconBlockHeader().Header
	fcu.Blocks[root] = block
	fcu.StateAtBlockRootVal[root] = postState
	fcu.HeadVal = root
	fcu.HeadSlotVal = block.Block.Slot
	fcu.OnTickFn = func(uint64) {}
	fcu.Eth1Hashes = map[common.Hash]common.Hash{root: {1}}
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), nil, gomock.Any()).Return(nil, nil)
	handler.engine = engine
	handler.attestationProducer = attestation_producer.New(handler.beaconChainCfg)
	recorder := &installCountingSyncedData{SyncedData: handler.syncedData}
	handler.syncedData = recorder
	fcu.FinalizedSlotVal = 64
	require.NoError(t, handler.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, 0)
	}))

	require.NoError(t, handler.storeBlockAndBlobs(t.Context(), block, nil, nil, BlockPublishingValidationConsensus, func() {}))

	require.Equal(t, 1, recorder.ownedInstalls, "selectedHeadState returns an owned state, so it is installed without another copy")
	require.Zero(t, recorder.copiedInstalls)
	require.NoError(t, handler.indiciesDB.View(t.Context(), func(tx kv.Tx) error {
		highestFinalized, err := beacon_indicies.ReadHighestFinalized(tx)
		require.NoError(t, err)
		require.Zero(t, highestFinalized, "only the transaction that writes the canonical index may advance the finalized slot")
		return nil
	}))
}

func TestStoreBlockAndBlobsClassifiesKnownRootMismatchAsPermanent(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	stored := blocks[1]
	root, err := stored.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Headers[root] = stored.SignedBeaconBlockHeader().Header
	fcu.Blocks[root] = stored
	incoming := &cltypes.SignedBeaconBlock{Block: stored.Block, Signature: stored.Signature}
	incoming.Signature[0] ^= 1

	err = handler.storeBlockAndBlobs(t.Context(), incoming, nil, nil, BlockPublishingValidationConsensus, func() {})
	require.ErrorIs(t, err, forkchoice.ErrBlockInvalid)
}

func TestStoreBlockAndBlobsClassifiesFinalizedHorizonRaceAsPermanent(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := blocks[1]
	fcu.FinalizedSlotVal = block.Block.Slot

	err := handler.storeBlockAndBlobs(t.Context(), block, nil, nil, BlockPublishingValidationConsensus, func() {})
	require.ErrorIs(t, err, forkchoice.ErrBlockInvalid)
}

func TestStoreBlockAndBlobsClassifiesKnownEquivocationAsPermanent(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := blocks[1]
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Headers[root] = block.SignedBeaconBlockHeader().Header
	fcu.Blocks[root] = block
	conflict := block.SignedBeaconBlockHeader().Header.Copy()
	conflict.Root[0] ^= 1
	fcu.Headers[common.Hash{0xff}] = conflict

	err = handler.storeBlockAndBlobs(t.Context(), block, nil, nil, BlockPublishingValidationConsensusAndEquivocation, func() {})
	require.ErrorIs(t, err, forkchoice.ErrBlockInvalid)
}

// publishedColumnsFixture publishes a block with one blob through a handler that imports it into fork
// choice, stores its columns in a real column store and runs the store job on its own goroutine, so
// -race sees the store job and column gossip run concurrently.
type publishedColumnsFixture struct {
	handler    *ApiHandler
	forkchoice *installingForkchoice
	columns    *hookedColumnStorage
	published  *publishedGossip
	// Closed by the gossip goroutine. Polling the recorded topics instead would share their mutex with
	// that goroutine and, through the test goroutine, order the store's writes before later gossip,
	// which hides a store/gossip race from -race.
	columnsGossiped chan struct{}
	jobs            sync.WaitGroup
	block           *cltypes.SignedBeaconBlock
	root            common.Hash
	store           func(context.Context) error
}

type hookedColumnStorage struct {
	blob_storage.DataColumnStorage
	hook         func(write func() error) error
	singleWrites atomic.Int32
}

func (s *hookedColumnStorage) WriteColumnSidecarsBatch(ctx context.Context, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
	return s.hooked(func() error {
		return s.DataColumnStorage.WriteColumnSidecarsBatch(ctx, blockRoot, sidecars)
	})
}

func (s *hookedColumnStorage) WriteColumnSidecars(ctx context.Context, blockRoot common.Hash, columnIndex int64, sidecar *cltypes.DataColumnSidecar) error {
	s.singleWrites.Add(1)
	return s.hooked(func() error {
		return s.DataColumnStorage.WriteColumnSidecars(ctx, blockRoot, columnIndex, sidecar)
	})
}

func (s *hookedColumnStorage) hooked(write func() error) error {
	if s.hook == nil {
		return write()
	}
	return s.hook(write)
}

type runningPublishedBlockJob struct {
	done chan struct{}
	err  error
}

func (j *runningPublishedBlockJob) Wait(ctx context.Context) error {
	select {
	case <-j.done:
		return j.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newPublishedColumnsFixture(t *testing.T, version clparams.StateVersion) *publishedColumnsFixture {
	t.Helper()
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	f := &publishedColumnsFixture{
		handler:         handler,
		published:       newPublishedGossip(),
		columnsGossiped: make(chan struct{}),
	}
	t.Cleanup(f.jobs.Wait)
	ctrl := gomock.NewController(t)

	b := newTestBlob(t, 1, clparams.FuluVersion)
	proofs := make([]common.Bytes48, len(b.proofs))
	for i := range b.proofs {
		proofs[i] = common.Bytes48(b.proofs[i])
	}
	handler.blobBundles.Add(common.Bytes48(b.commitment), BlobBundle{Commitment: common.Bytes48(b.commitment), Blob: b.blob, KzgProofs: proofs})
	f.block = cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, version)
	f.block.Block.Slot = blocks[1].Block.Slot
	commitment := b.commitment
	if version >= clparams.GloasVersion {
		bid := f.block.Block.Body.SignedExecutionPayloadBid.Message
		bid.BuilderIndex = clparams.BuilderIndexSelfBuild
		bid.BlobKzgCommitments.Append(&commitment)
	} else {
		f.block.Block.Body.BlobKzgCommitments.Append(&commitment)
	}
	root, err := f.block.Block.HashSSZ()
	require.NoError(t, err)
	f.root = root

	fcu.StateAtBlockRootVal[f.root] = postState
	fcu.HeadVal = f.root
	fcu.HeadSlotVal = f.block.Block.Slot
	fcu.OnTickFn = func(uint64) {}
	f.forkchoice = &installingForkchoice{
		ForkChoiceStorage: fcu,
		headers:           make(map[common.Hash]*cltypes.BeaconBlockHeader),
		blocks:            make(map[common.Hash]*cltypes.SignedBeaconBlock),
	}
	handler.forkchoiceStore = f.forkchoice
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	handler.engine = engine
	handler.attestationProducer = cachedAttestationDataProducer{}

	gossipManager := gossip_mock.NewMockGossip(ctrl)
	var allColumnsGossiped sync.Once
	publish := func(ctx context.Context, digest common.Bytes4, topic string, data []byte) error {
		if err := f.published.record(ctx, digest, topic, data); err != nil {
			return err
		}
		if f.published.columnCount() == int(handler.beaconChainCfg.NumberOfColumns) {
			allColumnsGossiped.Do(func() { close(f.columnsGossiped) })
		}
		return nil
	}
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(publish).AnyTimes()
	gossipManager.EXPECT().SubscribeWithExpiry(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	handler.gossipManager = gossipManager
	blockService := network_services_mock.NewMockBlockService(ctrl)
	blockService.EXPECT().ValidateGossip(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	blockService.EXPECT().CommitGossipReservation(gomock.Any()).AnyTimes()
	blockService.EXPECT().ReleaseGossipReservation(gomock.Any()).AnyTimes()
	blockService.EXPECT().SchedulePublishedBlockForLaterProcessing(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ *cltypes.SignedBeaconBlock, store func(context.Context) error) clservices.PublishedBlockJob {
			f.store = store
			job := &runningPublishedBlockJob{done: make(chan struct{})}
			f.jobs.Go(func() {
				defer close(job.done)
				job.err = store(context.Background())
			})
			return job
		},
	).AnyTimes()
	handler.blockService = blockService

	f.columns = &hookedColumnStorage{DataColumnStorage: blob_storage.NewDataColumnStore(afero.NewMemMapFs(), handler.beaconChainCfg, beaconevents.NewEventEmitter())}
	handler.columnStorage = f.columns
	handler.peerDas = f.newPeerDas(t, clparams.CaplinConfig{})
	return f
}

func (f *publishedColumnsFixture) newPeerDas(t *testing.T, caplinConfig clparams.CaplinConfig) das.PeerDas {
	t.Helper()
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]
	state := peerdasstate.NewPeerDasState(f.handler.beaconChainCfg, &networkConfig)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	nodeDB, err := enode.OpenDB("")
	require.NoError(t, err)
	t.Cleanup(nodeDB.Close)
	localNode := enode.NewLocalNode(nodeDB, key)
	state.SetLocalNodeID(localNode)
	return das.NewPeerDas(nil, f.handler.beaconChainCfg, &caplinConfig, f.columns, nil, nil, localNode.ID(), f.handler.ethClock, state, f.handler.gossipManager, nil, f.handler.indiciesDB)
}

func (f *publishedColumnsFixture) blockIndexed() (bool, error) {
	var slot *uint64
	err := f.handler.indiciesDB.View(context.Background(), func(tx kv.Tx) error {
		var err error
		slot, err = beacon_indicies.ReadBlockSlotByBlockRoot(tx, f.root)
		return err
	})
	return slot != nil, err
}

func (f *publishedColumnsFixture) storedColumns(t *testing.T) []uint64 {
	t.Helper()
	saved, err := f.columns.GetSavedColumnIndex(t.Context(), f.block.Block.Slot, f.root)
	require.NoError(t, err)
	slices.Sort(saved)
	return saved
}

func (f *publishedColumnsFixture) custodyColumns(t *testing.T) []uint64 {
	t.Helper()
	custody, err := f.handler.peerDas.StateReader().GetMyCustodyColumns()
	require.NoError(t, err)
	return slices.Sorted(maps.Keys(custody))
}

func requireClosed(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	requireClosedWithin(t, ch, 5*time.Second, msg)
}

func requireClosedWithin(t *testing.T, ch <-chan struct{}, timeout time.Duration, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatal(msg)
	}
}

func (p *publishedGossip) columnCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	columns := 0
	for topic := range p.topics {
		if strings.HasPrefix(topic, "data_column_sidecar_") {
			columns++
		}
	}
	return columns
}

func TestBroadcastBlockStoresAllColumnsInArchiveMode(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		t.Run(version.String(), func(t *testing.T) {
			f := newPublishedColumnsFixture(t, version)
			f.handler.peerDas = f.newPeerDas(t, clparams.CaplinConfig{Retention: clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Archive: true}}})

			require.NoError(t, f.handler.broadcastBlock(t.Context(), f.block, BlockPublishingValidationGossip))

			require.Len(t, f.storedColumns(t), int(f.handler.beaconChainCfg.NumberOfColumns))
			require.Zero(t, f.columns.singleWrites.Load(), "the columns must be stored in one batch")
		})
	}
}

func TestBroadcastBlockWritesColumnsAfterOnBlockAndIndexWrite(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		t.Run(version.String(), func(t *testing.T) {
			f := newPublishedColumnsFixture(t, version)
			var once sync.Once
			var onBlockCalls int
			var indexed bool
			var indexErr error
			f.columns.hook = func(write func() error) error {
				once.Do(func() {
					onBlockCalls = f.forkchoice.onBlockCalls
					indexed, indexErr = f.blockIndexed()
				})
				return write()
			}

			require.NoError(t, f.handler.broadcastBlock(t.Context(), f.block, BlockPublishingValidationGossip))

			require.NoError(t, indexErr)
			require.Equal(t, 1, onBlockCalls, "OnBlock must run before the first column write")
			require.True(t, indexed, "the block index must be written before the first column write")
		})
	}
}

func TestBroadcastGloasBlockPublishesOnDigestOfBlockSlot(t *testing.T) {
	f := newPublishedColumnsFixture(t, clparams.GloasVersion)
	cfg := f.handler.beaconChainCfg
	blockEpoch := f.block.Block.Slot / cfg.SlotsPerEpoch
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0
	cfg.BlobSchedule = []clparams.BlobParameters{{Epoch: blockEpoch + 1, MaxBlobsPerBlock: 15}}
	cfg.InitializeForkSchedule()
	setWallClock(f.handler, (blockEpoch+1)*cfg.SlotsPerEpoch, 0)
	blockDigest, err := f.handler.ethClock.ComputeForkDigest(blockEpoch)
	require.NoError(t, err)
	clockDigest, err := f.handler.ethClock.CurrentForkDigest()
	require.NoError(t, err)
	require.NotEqual(t, clockDigest, blockDigest)

	require.NoError(t, f.handler.broadcastBlock(t.Context(), f.block, BlockPublishingValidationGossip))

	require.Equal(t, int(cfg.NumberOfColumns), f.published.requireDigest(t, blockDigest))
}

// TestBroadcastGloasBlockHoldsColumnsUntilBlockIsServable proves Gloas column gossip waits for the
// block to be imported, so a peer that asks for the block of a column can get it, and that a stalled
// import holds the columns back for at most publishedBlockStoreWaitBeforeColumns.
func TestBroadcastGloasBlockHoldsColumnsUntilBlockIsServable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newPublishedColumnsFixture(t, clparams.GloasVersion)
		importing, release := make(chan struct{}), make(chan struct{})
		f.forkchoice.afterOnBlock = func() {
			close(importing)
			<-release
		}
		start := time.Now()
		done := make(chan error, 1)
		go func() { done <- f.handler.broadcastBlock(t.Context(), f.block, BlockPublishingValidationGossip) }()
		defer func() {
			close(release)
			require.NoError(t, <-done)
		}()

		requireClosed(t, importing, "the block was not imported")
		requireClosed(t, f.columnsGossiped, "the columns were not gossiped")
		require.GreaterOrEqual(t, time.Since(start), publishedBlockStoreWaitBeforeColumns, "columns must wait for the block import")
	})
}

func TestBroadcastGloasBlockGossipsColumnsOnceTheStoreJobFails(t *testing.T) {
	f := newPublishedColumnsFixture(t, clparams.GloasVersion)
	f.handler.forkchoiceStore = &rejectingOnBlockForkchoice{ForkChoiceStorage: f.forkchoice, err: forkchoice.ErrBlockInvalid}
	start := time.Now()

	require.ErrorIs(t, f.handler.broadcastBlock(t.Context(), f.block, BlockPublishingValidationGossip), forkchoice.ErrBlockInvalid)

	requireClosed(t, f.columnsGossiped, "the columns were not gossiped")
	require.Less(t, time.Since(start), publishedBlockStoreWaitBeforeColumns, "a failed store job must release the columns")
}

func TestBroadcastGloasBlockGossipsColumnsWhileColumnWriteBlocks(t *testing.T) {
	f := newPublishedColumnsFixture(t, clparams.GloasVersion)
	blocked, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.columns.hook = func(write func() error) error {
		once.Do(func() { close(blocked) })
		<-release
		return write()
	}
	done := make(chan error, 1)
	go func() { done <- f.handler.broadcastBlock(t.Context(), f.block, BlockPublishingValidationGossip) }()
	defer func() {
		close(release)
		require.NoError(t, <-done)
	}()

	requireClosed(t, blocked, "the column write did not start")
	blockedAt := time.Now()
	requireClosed(t, f.columnsGossiped, "the columns were not gossiped")
	require.Less(t, time.Since(blockedAt), publishedBlockStoreWaitBeforeColumns/2, "column gossip must not wait for the column writes")
}

func TestBroadcastBlockColumnWriteFailureKeepsImportedBlockAndRetries(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		t.Run(version.String(), func(t *testing.T) {
			f := newPublishedColumnsFixture(t, version)
			var failing atomic.Bool
			failing.Store(true)
			f.columns.hook = func(write func() error) error {
				if failing.Load() {
					return errors.New("disk full")
				}
				return write()
			}

			var writeErr *clservices.AcceptedBlockWriteError
			require.ErrorAs(t, f.handler.broadcastBlock(t.Context(), f.block, BlockPublishingValidationGossip), &writeErr,
				"the columns of an accepted block must be retried past the job expiry")

			indexed, err := f.blockIndexed()
			require.NoError(t, err)
			require.True(t, indexed, "a block accepted by fork choice must be persisted although its columns failed")

			failing.Store(false)
			require.NoError(t, f.store(t.Context()), "the block service retries the same store job")
			require.Equal(t, 1, f.forkchoice.onBlockCalls, "the retry must not import the block again")
			require.Equal(t, f.custodyColumns(t), f.storedColumns(t))
		})
	}
}

// TestBroadcastBlockStoresCustodyRaisedByItsOwnImport proves the columns are chosen after OnBlock,
// which may raise the custody group count.
func TestBroadcastBlockStoresCustodyRaisedByItsOwnImport(t *testing.T) {
	const raisedCgc = 16
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		t.Run(version.String(), func(t *testing.T) {
			f := newPublishedColumnsFixture(t, version)
			before := f.custodyColumns(t)
			f.forkchoice.afterOnBlock = func() { f.handler.peerDas.UpdateValidatorsCustody(raisedCgc) }

			require.NoError(t, f.handler.broadcastBlock(t.Context(), f.block, BlockPublishingValidationGossip))

			raised := f.custodyColumns(t)
			require.Len(t, raised, raisedCgc)
			require.Less(t, len(before), len(raised))
			require.Equal(t, raised, f.storedColumns(t))
			require.Equal(t, int(f.handler.beaconChainCfg.NumberOfColumns), f.published.columnCount(), "every column is gossiped")
		})
	}
}

// TestPostGloasBlockWithoutIntegrationWaitLetsStatefulEnvelopePassDA covers the v1 block POST, which
// skips the integration wait: a stateful envelope POST that follows must find the custody columns.
func TestPostGloasBlockWithoutIntegrationWaitLetsStatefulEnvelopePassDA(t *testing.T) {
	f := newPublishedColumnsFixture(t, clparams.GloasVersion)
	release := make(chan struct{})
	releaseWrites := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseWrites)
	f.columns.hook = func(write func() error) error {
		<-release
		return write()
	}
	f.forkchoice.ForkChoiceStorage.(*forkchoice_mock.ForkChoiceStorageMock).OnExecutionPayloadFn = func(_ context.Context, envelope *cltypes.SignedExecutionPayloadEnvelope, _, _ bool) error {
		available, err := f.handler.peerDas.IsDataAvailable(f.block.Block.Slot, envelope.Message.BeaconBlockRoot)
		if err != nil {
			return err
		}
		if !available {
			return forkchoice.ErrEIP7594ColumnDataNotAvailable
		}
		return nil
	}

	done := make(chan error, 1)
	f.jobs.Go(func() {
		done <- f.handler.broadcastBlockWithIntegrationWait(t.Context(), f.block, BlockPublishingValidationGossip, false)
	})
	requireClosed(t, f.columnsGossiped, "the columns were not gossiped")
	select {
	case <-done:
		t.Fatal("the response must not overtake the column writes")
	case <-time.After(100 * time.Millisecond):
	}
	releaseWrites()
	require.NoError(t, <-done)

	envelope := validTestSignedExecutionPayloadEnvelope(f.handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = f.root
	envelope.Message.BuilderIndex = clparams.BuilderIndexSelfBuild
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	request.Header.Set("Eth-Blob-Data-Included", "false")
	recorder := httptest.NewRecorder()
	f.handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestBroadcastBlockExactReplayCompletesMissingDataSidecars(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.DenebVersion, clparams.FuluVersion} {
		t.Run(version.String(), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			cfg := clparams.MainnetBeaconConfig
			block := cltypes.NewSignedBeaconBlock(&cfg, version)
			block.Block.Slot = cfg.SlotsPerEpoch
			commitment := &cltypes.KZGCommitment{1}
			block.Block.Body.BlobKzgCommitments.Append(commitment)
			blobBundles, err := lru.New[common.Bytes48, BlobBundle]("test-replay-blobs", 1)
			require.NoError(t, err)
			proofs := []common.Bytes48{{1}}
			if version >= clparams.FuluVersion {
				proofs = make([]common.Bytes48, cfg.NumberOfColumns)
			}
			blobBundles.Add(common.Bytes48(*commitment), BlobBundle{
				Commitment: common.Bytes48(*commitment),
				Blob:       &cltypes.Blob{},
				KzgProofs:  proofs,
			})

			blockService := &replayableBlockService{
				MockBlockService: network_services_mock.NewMockBlockService(ctrl),
				pending:          make(map[publishingBlockKey]common.Hash),
				seen:             make(map[publishingBlockKey]publishingSeenBlock),
				scheduled:        make(chan struct{}, 2),
			}
			gossipManager := &failFirstSidecarGossip{MockGossip: gossip_mock.NewMockGossip(ctrl)}
			handler := &ApiHandler{
				beaconChainCfg: &cfg,
				ethClock:       eth_clock.NewEthereumClock(0, common.Hash{}, &cfg),
				blockService:   blockService,
				blobBundles:    blobBundles,
				gossipManager:  gossipManager,
				logger:         log.Root(),
			}
			if version < clparams.FuluVersion {
				blobStorage := blob_storage_mock.NewMockBlobStorage(ctrl)
				blobStorage.EXPECT().WriteBlobSidecars(gomock.Any(), gomock.Any(), gomock.Any()).Return(errors.New("storage unavailable")).AnyTimes()
				handler.blobStoage = blobStorage
			} else {
				columnStorage := blob_storage_mock.NewMockDataColumnStorage(ctrl)
				columnStorage.EXPECT().WriteColumnSidecarsBatch(gomock.Any(), gomock.Any(), gomock.Any()).Return(errors.New("storage unavailable")).AnyTimes()
				columnStorage.EXPECT().WriteColumnSidecars(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(errors.New("storage unavailable")).AnyTimes()
				handler.columnStorage = columnStorage
			}

			err = handler.broadcastBlock(t.Context(), block, BlockPublishingValidationGossip)
			require.ErrorContains(t, err, "sidecar unavailable")
			gossipManager.mu.Lock()
			gossipManager.failBlockAt = 2
			gossipManager.mu.Unlock()
			err = handler.broadcastBlock(t.Context(), block, BlockPublishingValidationGossip)
			require.ErrorContains(t, err, "block unavailable")
			require.NoError(t, handler.broadcastBlock(t.Context(), block, BlockPublishingValidationGossip))
			err = handler.broadcastBlock(t.Context(), block, BlockPublishingValidationGossip)
			require.ErrorIs(t, err, errPublishedBlockValidation)
			require.ErrorIs(t, err, clservices.ErrIgnore)

			block.Block.StateRoot[0] ^= 1
			err = handler.broadcastBlock(t.Context(), block, BlockPublishingValidationGossip)
			require.ErrorIs(t, err, errPublishedBlockValidation)
			require.ErrorIs(t, err, clservices.ErrIgnore)

			for range 2 {
				select {
				case <-blockService.scheduled:
				case <-time.After(time.Second):
					t.Fatal("sidecar storage failure did not schedule full recovery")
				}
			}
			gossipManager.mu.Lock()
			require.Equal(t, 3, gossipManager.blockPublishes)
			require.GreaterOrEqual(t, gossipManager.sidecarAttempts, 2)
			gossipManager.mu.Unlock()
		})
	}
}

func TestPublishGossipReturnsPublishFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().Publish(gomock.Any(), gossip.TopicNameBeaconBlock, []byte{1}).Return(errors.New("gossip unavailable"))
	handler := &ApiHandler{gossipManager: gossipManager}

	err := handler.publishGossip(t.Context(), gossip.TopicNameBeaconBlock, []byte{1})

	require.ErrorContains(t, err, "gossip unavailable")
}

func TestPublishBlindedBlocksRejectsPreBellatrix(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.AltairVersion} {
		t.Run(version.String(), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := &ApiHandler{
				beaconChainCfg: &clparams.MainnetBeaconConfig,
				builderClient:  builder_mock.NewMockBuilderClient(ctrl),
			}
			block := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, version)
			body, err := json.Marshal(block)
			require.NoError(t, err)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blinded_blocks", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Eth-Consensus-Version", version.String())

			_, err = h.publishBlindedBlocks(req, 2)
			require.ErrorContains(t, err, "blinded blocks are unsupported before Bellatrix")
		})
	}

	require.NoError(t, validateBlindedBlockRequest(
		cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.BellatrixVersion),
		clparams.BellatrixVersion,
	))
}

func TestPublishBlindedBlocksRejectsUnsupportedContentType(t *testing.T) {
	h := &ApiHandler{beaconChainCfg: &clparams.MainnetBeaconConfig}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blinded_blocks", nil)
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("Eth-Consensus-Version", clparams.FuluVersion.String())

	_, err := h.publishBlindedBlocks(req, 2)
	var endpointErr *beaconhttp.EndpointError
	require.ErrorAs(t, err, &endpointErr)
	require.Equal(t, http.StatusUnsupportedMediaType, endpointErr.Code)
	require.ErrorContains(t, err, "unsupported content type")
}

func TestPublishBlockContentType(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	for _, route := range []struct {
		name    string
		version clparams.StateVersion
		v2      bool
	}{
		{"v1/fulu", clparams.FuluVersion, false},
		{"v2/fulu", clparams.FuluVersion, true},
		{"v2/gloas", clparams.GloasVersion, true},
	} {
		var block interface{ EncodeSSZ([]byte) ([]byte, error) }
		if route.version >= clparams.GloasVersion {
			block = cltypes.NewSignedBeaconBlock(&cfg, route.version)
		} else {
			block = cltypes.NewDenebSignedBeaconBlock(&cfg, route.version)
		}
		jsonBody, err := json.Marshal(block)
		require.NoError(t, err)
		sszBody, err := block.EncodeSSZ(nil)
		require.NoError(t, err)
		for _, tc := range []struct {
			contentType string
			body        []byte
			wantCode    int
		}{
			{"application/json", jsonBody, 0},
			{"application/json; charset=utf-8", jsonBody, 0},
			{"", jsonBody, 0},
			{"application/octet-stream", sszBody, 0},
			{"Application/Octet-Stream; foo=bar", sszBody, 0},
			{"text/plain", jsonBody, http.StatusUnsupportedMediaType},
			{"application/octet-stream; bad", sszBody, http.StatusUnsupportedMediaType},
		} {
			name := tc.contentType
			if name == "" {
				name = "no content type"
			}
			t.Run(route.name+"/"+name, func(t *testing.T) {
				blockService := network_services_mock.NewMockBlockService(gomock.NewController(t))
				decoded := errors.New("decoded block reached gossip validation")
				if tc.wantCode == 0 {
					blockService.EXPECT().ValidateGossip(gomock.Any(), gomock.Any()).Return(decoded)
				}
				h := &ApiHandler{beaconChainCfg: &cfg, blockService: blockService}
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(tc.body))
				if tc.contentType != "" {
					req.Header.Set("Content-Type", tc.contentType)
				}
				req.Header.Set("Eth-Consensus-Version", route.version.String())

				publish := h.PostEthV1BeaconBlocks
				if route.v2 {
					publish = h.PostEthV2BeaconBlocks
				}
				_, err := publish(httptest.NewRecorder(), req)
				if tc.wantCode == 0 {
					require.ErrorIs(t, err, decoded)
					return
				}
				var endpointErr *beaconhttp.EndpointError
				require.ErrorAs(t, err, &endpointErr)
				require.Equal(t, tc.wantCode, endpointErr.Code)
				require.ErrorContains(t, err, "unsupported content type")
			})
		}
	}
}

func TestPublishBlocksPreDeneb(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.AltairVersion, clparams.BellatrixVersion, clparams.CapellaVersion} {
		block := cltypes.NewSignedBeaconBlock(cfg, version)
		block.Block.Slot = 7
		block.Block.Body.Graffiti = common.Hash{1}
		block.Signature = common.Bytes96{2}
		want, err := block.HashSSZ()
		require.NoError(t, err)
		jsonBody, err := json.Marshal(block)
		require.NoError(t, err)
		sszBody, err := block.EncodeSSZ(nil)
		require.NoError(t, err)
		for contentType, body := range map[string][]byte{"application/json": jsonBody, "application/octet-stream": sszBody} {
			for apiVersion := 1; apiVersion <= 2; apiVersion++ {
				t.Run(fmt.Sprintf("%s/v%d/%s", version, apiVersion, contentType), func(t *testing.T) {
					reached := errors.New("decoded block reached gossip validation")
					service := network_services_mock.NewMockBlockService(gomock.NewController(t))
					service.EXPECT().ValidateGossip(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, got *cltypes.SignedBeaconBlock) error {
						require.Equal(t, version, got.Version())
						root, err := got.HashSSZ()
						require.NoError(t, err)
						require.Equal(t, want, root)
						return reached
					})
					h := &ApiHandler{beaconChainCfg: cfg, blockService: service}
					req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
					req.Header.Set("Content-Type", contentType)
					req.Header.Set("Eth-Consensus-Version", version.String())

					_, err := h.postBeaconBlocks(req, apiVersion)
					require.ErrorIs(t, err, reached)
				})
			}
		}
	}
}

func TestPublishPlainBlocksRequiresMessage(t *testing.T) {
	h := &ApiHandler{beaconChainCfg: &clparams.MainnetBeaconConfig}
	post := func(t *testing.T, version clparams.StateVersion, body, wantErr string) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Eth-Consensus-Version", version.String())

		_, err := h.postBeaconBlocks(req, 2)
		require.ErrorContains(t, err, wantErr)
		var endpointErr *beaconhttp.EndpointError
		require.ErrorAs(t, err, &endpointErr)
		require.Equal(t, http.StatusBadRequest, endpointErr.Code)
	}
	for _, version := range []clparams.StateVersion{clparams.CapellaVersion, clparams.GloasVersion} {
		// A message without a body must not decode to an empty block and reach gossip validation.
		for body, wantErr := range map[string]string{
			`{}`:                       "message is missing or null",
			`{"message":null}`:         "message is missing or null",
			`{"message":{}}`:           "body is missing or null",
			`{"message":{"slot":"7"}}`: "body is missing or null",
		} {
			t.Run(version.String()+"/"+body, func(t *testing.T) { post(t, version, body, wantErr) })
		}
	}
	// The wrapped block is covered for Gloas by TestParseGloasPublishedBlockRejectsWrapperAndOversizeBodies.
	t.Run("Capella/signed_block wrapper", func(t *testing.T) {
		post(t, clparams.CapellaVersion, `{"signed_block":{"message":{}}}`, `unknown field "signed_block"`)
	})
}

func TestPublishBlocksPreDenebRejectsSSZOfOtherFork(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	h := &ApiHandler{beaconChainCfg: cfg}
	for sent, header := range map[clparams.StateVersion]clparams.StateVersion{
		clparams.AltairVersion:  clparams.Phase0Version,
		clparams.CapellaVersion: clparams.BellatrixVersion,
	} {
		t.Run(fmt.Sprintf("%s as %s", sent, header), func(t *testing.T) {
			body, err := cltypes.NewSignedBeaconBlock(cfg, sent).EncodeSSZ(nil)
			require.NoError(t, err)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/octet-stream")
			req.Header.Set("Eth-Consensus-Version", header.String())

			_, err = h.postBeaconBlocks(req, 2)
			// The strict SSZ decoder rejects the wrong length; the error names ssz, not the
			// generic "failed to create block" the old code returned for every pre-Deneb block.
			require.ErrorContains(t, err, "ssz")
			var endpointErr *beaconhttp.EndpointError
			require.ErrorAs(t, err, &endpointErr)
			require.Equal(t, http.StatusBadRequest, endpointErr.Code)
		})
	}
}

// The mock engine expects no call, because a Phase0 block has no execution payload.
func TestPublishPhase0BlockIsStoredWithoutTheEngine(t *testing.T) {
	_, blocks, _, preState, _, h, opPool, synced, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := blocks[0]
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	graph, err := fork_graph.NewForkGraphDisk(preState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{Beacon: true})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(h.ethClock, preState, engine, opPool, graph, beaconevents.NewEventEmitter(), synced.(*synced_data.SyncedDataManager), h.blobStoage,
		public_keys_registry.NewInMemoryPublicKeysRegistry(), h.validatorParams, false, nil)
	require.NoError(t, err)
	h.forkchoiceStore = store
	h.engine = engine
	h.emitters = beaconevents.NewEventEmitter()
	h.attestationProducer = attestation_producer.New(h.beaconChainCfg)
	body, err := json.Marshal(block)
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", clparams.Phase0Version.String())

	resp, err := h.postBeaconBlocks(req, 2)

	require.NoError(t, err)
	require.Equal(t, beaconhttp.NewOKResponse(), resp)
	head, _, err := store.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, common.Hash(root), head)
	require.Equal(t, common.Hash(root), synced.HeadRoot())
}

func TestStoreBlockAndBlobsSendsOnlyRealPayloadsToTheEngine(t *testing.T) {
	for _, tc := range []struct {
		name     string
		version  clparams.StateVersion
		gasLimit uint64
		want     bool
	}{
		{name: "phase0", version: clparams.Phase0Version},
		{name: "altair", version: clparams.AltairVersion},
		{name: "bellatrix default payload", version: clparams.BellatrixVersion},
		{name: "bellatrix payload without a block hash", version: clparams.BellatrixVersion, gasLimit: 1, want: true},
		{name: "capella", version: clparams.CapellaVersion, want: true},
		{name: "gloas", version: clparams.GloasVersion, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
			fcu.OnTickFn = func(uint64) {}
			store := &newPayloadRecordingForkchoice{ForkChoiceStorage: fcu}
			h.forkchoiceStore = store
			block := cltypes.NewSignedBeaconBlock(h.beaconChainCfg, tc.version)
			block.Block.Slot = 1
			if tc.gasLimit != 0 {
				block.Block.Body.ExecutionPayload.GasLimit = tc.gasLimit
			}

			for _, validation := range []BlockPublishingValidation{BlockPublishingValidationGossip, BlockPublishingValidationConsensusAndEquivocation} {
				require.ErrorIs(t, h.storeBlockAndBlobs(t.Context(), block, nil, nil, validation, func() {}), errNewPayloadRecorded)
			}

			require.Equal(t, []bool{tc.want, tc.want}, store.newPayload)
		})
	}
}

// A Gloas head whose execution hash is still zero must send the fork choice update anyway,
// so the zero hash it records as the execution head matches what was sent.
func TestStoreBlockAndBlobsUpdatesForkchoiceForGloasHeadWithoutExecution(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	cfg := handler.beaconChainCfg
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0, 0
	cfg.InitializeForkSchedule()
	block := blocks[1]
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Headers[root] = block.SignedBeaconBlockHeader().Header
	fcu.Blocks[root] = block
	fcu.StateAtBlockRootVal[root] = postState
	fcu.HeadVal = root
	fcu.HeadSlotVal = block.Block.Slot
	fcu.OnTickFn = func(uint64) {}
	fcu.Eth1Hashes = map[common.Hash]common.Hash{root: {}}
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), common.Hash{}, nil, clparams.GloasVersion).Return(nil, nil)
	handler.engine = engine
	handler.attestationProducer = attestation_producer.New(handler.beaconChainCfg)

	require.NoError(t, handler.storeBlockAndBlobs(t.Context(), block, nil, nil, BlockPublishingValidationConsensus, func() {}))

	require.Equal(t, common.Hash{}, fcu.LastExecutionHead(), "the zero execution head is recorded because the update was sent")
}

func TestPublishBlindedBlocksPreDeneb(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.BellatrixVersion, clparams.CapellaVersion} {
		t.Run(version.String(), func(t *testing.T) {
			_, blocks, _, _, _, h, _, _, _, _ := setupTestingHandler(t, version, log.Root(), true)
			block := blocks[1]
			blinded, err := block.Blinded()
			require.NoError(t, err)
			want, err := blinded.Block.HashSSZ()
			require.NoError(t, err)
			payload, err := json.Marshal(block.Block.Body.ExecutionPayload)
			require.NoError(t, err)
			relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/eth/v1/builder/status" {
					w.WriteHeader(http.StatusNoContent)
					return
				}
				if err := json.NewEncoder(w).Encode(builder.BlindedBlockResponse{Version: version.String(), Data: payload}); err != nil {
					t.Error(err)
				}
			}))
			defer relay.Close()
			h.builderClient = builder.NewBlockBuilderClientWithPolicy(relay.URL, h.beaconChainCfg, builder.BuilderTargetPolicy{})
			service := network_services_mock.NewMockBlockService(gomock.NewController(t))
			service.EXPECT().ValidateGossip(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, got *cltypes.SignedBeaconBlock) error {
				root, err := got.Block.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, want, root)
				return nil
			})
			service.EXPECT().CommitGossipReservation(gomock.Any())
			service.EXPECT().SchedulePublishedBlockForLaterProcessing(gomock.Any(), gomock.Any()).Return(completedPublishedBlockJob{})
			h.blockService = service

			body, err := json.Marshal(blinded)
			require.NoError(t, err)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blinded_blocks", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Eth-Consensus-Version", version.String())
			resp, err := h.publishBlindedBlocks(req, 2)
			require.NoError(t, err)
			require.NotNil(t, resp)
		})
	}
}

func TestPublishBlindedBlocksAcceptsEmptyFuluBuilderResponse(t *testing.T) {
	ctrl := gomock.NewController(t)
	builderClient := builder_mock.NewMockBuilderClient(ctrl)
	builderClient.EXPECT().SubmitBlindedBlocks(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, block *cltypes.SignedBlindedBeaconBlock) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *cltypes.ExecutionRequests, error) {
			require.Equal(t, cltypes.NewEth1Header(clparams.FuluVersion).EncodingSizeSSZ(), block.Block.Body.ExecutionPayload.EncodingSizeSSZ())
			return nil, nil, nil, nil
		},
	)
	h := &ApiHandler{
		beaconChainCfg: &clparams.MainnetBeaconConfig,
		builderClient:  builderClient,
	}
	block := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.FuluVersion)
	body, err := json.Marshal(block)
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blinded_blocks", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Eth-Consensus-Version", clparams.FuluVersion.String())

	requireEmptyOK(t, h.PostEthV2BlindedBlocks, req)
}

func TestPublishBlindedBlocksBroadcastsUnblindedBlock(t *testing.T) {
	for _, tc := range []struct {
		name          string
		relayRequests *cltypes.ExecutionRequests
	}{
		{name: "empty relay requests", relayRequests: cltypes.NewExecutionRequests(&clparams.MainnetBeaconConfig)},
		{name: "nil relay requests"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
			fcu.OnTickFn = func(uint64) {}
			ctrl := gomock.NewController(t)
			payload := cltypes.NewEth1Block(clparams.ElectraVersion, h.beaconChainCfg)
			payload.BlockHash = common.Hash{1}
			payload.Extra = solid.NewExtraData()
			payload.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{{1}})
			payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(h.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
			payloadHeader, err := payload.PayloadHeader()
			require.NoError(t, err)
			block := cltypes.NewSignedBlindedBeaconBlock(h.beaconChainCfg, clparams.ElectraVersion)
			block.Block.Slot = 1
			block.Block.Body.ExecutionPayload = payloadHeader
			block.Block.Body.ExecutionRequests.Withdrawals.Append(&solid.WithdrawalRequest{Amount: 1})
			signedRoot, err := block.Block.HashSSZ()
			require.NoError(t, err)
			builderClient := builder_mock.NewMockBuilderClient(ctrl)
			builderClient.EXPECT().SubmitBlindedBlocks(gomock.Any(), gomock.Any()).Return(payload, nil, tc.relayRequests, nil)
			h.builderClient = builderClient
			blockService := network_services_mock.NewMockBlockService(ctrl)
			blockService.EXPECT().ValidateGossip(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, got *cltypes.SignedBeaconBlock) error {
				require.Same(t, payload.Transactions, got.Block.Body.ExecutionPayload.Transactions)
				root, err := got.Block.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, signedRoot, root)
				return nil
			})
			blockService.EXPECT().CommitGossipReservation(gomock.Any())
			blockService.EXPECT().SchedulePublishedBlockForLaterProcessing(gomock.Any(), gomock.Any()).Return(completedPublishedBlockJob{})
			h.blockService = blockService
			body, err := json.Marshal(block)
			require.NoError(t, err)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blinded_blocks", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Eth-Consensus-Version", clparams.ElectraVersion.String())

			requireEmptyOK(t, h.PostEthV2BlindedBlocks, req)
		})
	}
}

func TestPublishBlindedBlocksRejectsMissingPreFuluPayload(t *testing.T) {
	ctrl := gomock.NewController(t)
	builderClient := builder_mock.NewMockBuilderClient(ctrl)
	builderClient.EXPECT().SubmitBlindedBlocks(gomock.Any(), gomock.Any()).Return(nil, nil, nil, nil)
	h := &ApiHandler{
		beaconChainCfg: &clparams.MainnetBeaconConfig,
		builderClient:  builderClient,
	}
	block := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.ElectraVersion)
	body, err := json.Marshal(block)
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blinded_blocks", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", clparams.ElectraVersion.String())

	_, err = h.publishBlindedBlocks(req, 2)
	require.ErrorContains(t, err, "builder returned nil execution payload")
}

func TestPublishBlindedBlocksRejectsMalformedRequest(t *testing.T) {
	for _, tc := range []struct {
		name       string
		mutate     func(*cltypes.SignedBlindedBeaconBlock)
		mutateJSON func(*testing.T, []byte) []byte
		wantErr    string
	}{
		{
			name: "missing block",
			mutate: func(block *cltypes.SignedBlindedBeaconBlock) {
				block.Block = nil
			},
			wantErr: "missing block",
		},
		{
			name: "missing body",
			mutate: func(block *cltypes.SignedBlindedBeaconBlock) {
				block.Block.Body = nil
			},
			wantErr: "missing block body",
		},
		{
			name: "null execution payload header",
			mutate: func(block *cltypes.SignedBlindedBeaconBlock) {
				block.Block.Body.ExecutionPayload = nil
			},
			mutateJSON: func(t *testing.T, body []byte) []byte {
				var request map[string]any
				require.NoError(t, json.Unmarshal(body, &request))
				message := request["message"].(map[string]any)
				blockBody := message["body"].(map[string]any)
				blockBody["execution_payload_header"] = nil
				encoded, err := json.Marshal(request)
				require.NoError(t, err)
				return encoded
			},
			wantErr: "blinded beacon body contains null execution payload header",
		},
		{
			name: "omitted execution payload header",
			mutate: func(block *cltypes.SignedBlindedBeaconBlock) {
				block.Block.Body.ExecutionPayload = nil
			},
			wantErr: "fulu blinded beacon body is missing execution_payload_header",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			builderClient := builder_mock.NewMockBuilderClient(ctrl)
			h := &ApiHandler{
				beaconChainCfg: &clparams.MainnetBeaconConfig,
				builderClient:  builderClient,
			}
			block := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.FuluVersion)
			tc.mutate(block)
			body, err := json.Marshal(block)
			require.NoError(t, err)
			if tc.mutateJSON != nil {
				body = tc.mutateJSON(t, body)
			}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blinded_blocks", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Eth-Consensus-Version", clparams.FuluVersion.String())

			_, err = h.publishBlindedBlocks(req, 2)
			require.ErrorContains(t, err, tc.wantErr)
			var endpointErr *beaconhttp.EndpointError
			require.ErrorAs(t, err, &endpointErr)
			require.Equal(t, http.StatusBadRequest, endpointErr.Code)
		})
	}
}

func TestPublishBlindedBlocksRejectsNullAttestations(t *testing.T) {
	ctrl := gomock.NewController(t)
	builderClient := builder_mock.NewMockBuilderClient(ctrl)
	h := &ApiHandler{
		beaconChainCfg: &clparams.MainnetBeaconConfig,
		builderClient:  builderClient,
	}
	block := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.FuluVersion)
	body, err := json.Marshal(block)
	require.NoError(t, err)
	var request map[string]any
	require.NoError(t, json.Unmarshal(body, &request))
	request["message"].(map[string]any)["body"].(map[string]any)["attestations"] = nil
	body, err = json.Marshal(request)
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blinded_blocks", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Eth-Consensus-Version", clparams.FuluVersion.String())

	require.NotPanics(t, func() {
		_, err = h.publishBlindedBlocks(req, 2)
	})
	var endpointErr *beaconhttp.EndpointError
	require.ErrorAs(t, err, &endpointErr)
	require.Equal(t, http.StatusBadRequest, endpointErr.Code)
}

func TestPublishBlocksRejectsFieldsOfOtherBodies(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	h := &ApiHandler{beaconChainCfg: cfg}
	encoded, err := json.Marshal(cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion))
	require.NoError(t, err)
	var unknownField map[string]any
	require.NoError(t, json.Unmarshal(encoded, &unknownField))
	unknownField["message"].(map[string]any)["body"].(map[string]any)["no_such_field"] = 1
	capellaEncoded, err := json.Marshal(cltypes.NewSignedBeaconBlock(cfg, clparams.CapellaVersion))
	require.NoError(t, err)
	var capellaUnknownField map[string]any
	require.NoError(t, json.Unmarshal(capellaEncoded, &capellaUnknownField))
	capellaUnknownField["message"].(map[string]any)["body"].(map[string]any)["no_such_field"] = 1
	var hezeList map[string]any
	require.NoError(t, json.Unmarshal(encoded, &hezeList))
	hezeList["message"].(map[string]any)["body"].(map[string]any)["parent_execution_requests"].(map[string]any)["validator_pq_registrations"] = []any{}
	for _, tc := range []struct {
		name    string
		block   any
		header  clparams.StateVersion
		publish func(*http.Request, int) (*beaconhttp.BeaconResponse, error)
		wantErr string
	}{
		{
			name:    "blinded Electra block as Deneb",
			block:   cltypes.NewSignedBlindedBeaconBlock(cfg, clparams.ElectraVersion),
			header:  clparams.DenebVersion,
			publish: h.publishBlindedBlocks,
			wantErr: "deneb blinded beacon body contains execution_requests",
		},
		{
			name:    "Gloas block as Fulu",
			block:   map[string]any{"signed_block": cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)},
			header:  clparams.FuluVersion,
			publish: h.postBeaconBlocks,
			wantErr: "fulu beacon body contains signed_execution_payload_bid",
		},
		{
			name:    "Gloas block as Fulu without signed_block",
			block:   cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion),
			header:  clparams.FuluVersion,
			publish: h.postBeaconBlocks,
			wantErr: "signed_block is missing or null",
		},
		{
			name:    "Fulu block as Gloas",
			block:   cltypes.NewSignedBeaconBlock(cfg, clparams.FuluVersion),
			header:  clparams.GloasVersion,
			publish: h.postBeaconBlocks,
			wantErr: "gloas beacon body contains execution_payload",
		},
		{
			name:    "Heze block as Gloas",
			block:   cltypes.NewSignedBeaconBlock(cfg, clparams.HezeVersion),
			header:  clparams.GloasVersion,
			publish: h.postBeaconBlocks,
			wantErr: "gloas beacon body is missing eth1_data",
		},
		{
			name:    "Heze list in the execution requests of a Gloas block",
			block:   hezeList,
			header:  clparams.GloasVersion,
			publish: h.postBeaconBlocks,
			wantErr: "before heze",
		},
		{
			name:    "blinded Fulu block as full",
			block:   map[string]any{"signed_block": cltypes.NewSignedBlindedBeaconBlock(cfg, clparams.FuluVersion)},
			header:  clparams.FuluVersion,
			publish: h.postBeaconBlocks,
			wantErr: "fulu beacon body contains execution_payload_header",
		},
		{
			name:    "blinded Fulu block as full without signed_block",
			block:   cltypes.NewSignedBlindedBeaconBlock(cfg, clparams.FuluVersion),
			header:  clparams.FuluVersion,
			publish: h.postBeaconBlocks,
			wantErr: "signed_block is missing or null",
		},
		{
			name:    "null signed_block",
			block:   map[string]any{"signed_block": nil},
			header:  clparams.DenebVersion,
			publish: h.postBeaconBlocks,
			wantErr: "signed_block is missing or null",
		},
		{
			name:    "full Fulu block as blinded",
			block:   cltypes.NewSignedBeaconBlock(cfg, clparams.FuluVersion),
			header:  clparams.FuluVersion,
			publish: h.publishBlindedBlocks,
			wantErr: "fulu blinded beacon body contains execution_payload",
		},
		{
			name:    "unknown field in a Gloas body",
			block:   unknownField,
			header:  clparams.GloasVersion,
			publish: h.postBeaconBlocks,
			wantErr: `unknown field "no_such_field"`,
		},
		{
			name:    "unknown field in a Capella body",
			block:   capellaUnknownField,
			header:  clparams.CapellaVersion,
			publish: h.postBeaconBlocks,
			wantErr: `unknown field "no_such_field"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(tc.block)
			require.NoError(t, err)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Eth-Consensus-Version", tc.header.String())

			require.NotPanics(t, func() {
				_, err = tc.publish(req, 2)
			})
			require.ErrorContains(t, err, tc.wantErr)
			var endpointErr *beaconhttp.EndpointError
			require.ErrorAs(t, err, &endpointErr)
			require.Equal(t, http.StatusBadRequest, endpointErr.Code)
		})
	}
}

func TestPublishBlocksRejectsObjectAfterNull(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	h := &ApiHandler{beaconChainCfg: cfg}
	// The body made after the null has version Phase0, so only a complete Phase0 body passes the check of its fields.
	phase0Body, err := json.Marshal(cltypes.NewBeaconBody(cfg, clparams.Phase0Version))
	require.NoError(t, err)
	wrapped := []string{
		`{"signed_block":{"message":{"body":null,"body":{}}}}`,
		`{"signed_block":{"message":null,"message":{"body":{}}}}`,
		`{"signed_block":null,"signed_block":{"message":{"body":{}}}}`,
	}
	plain := []string{
		`{"message":{"body":null,"body":{}}}`,
		`{"message":null,"message":{"body":{}}}`,
	}
	for version, inputs := range map[clparams.StateVersion][]string{
		clparams.DenebVersion:   wrapped,
		clparams.ElectraVersion: wrapped,
		clparams.FuluVersion:    wrapped,
		clparams.GloasVersion:   plain,
		clparams.HezeVersion:    plain,
	} {
		for _, input := range inputs {
			t.Run(version.String()+"/"+input, func(t *testing.T) {
				body := strings.Replace(input, `{}`, string(phase0Body), 1)
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Eth-Consensus-Version", version.String())

				var err error
				require.NotPanics(t, func() { _, err = h.postBeaconBlocks(req, 2) })
				require.ErrorContains(t, err, "beacon body has no beacon config")
				var endpointErr *beaconhttp.EndpointError
				require.ErrorAs(t, err, &endpointErr)
				require.Equal(t, http.StatusBadRequest, endpointErr.Code)
			})
		}
	}
}

func TestPublishRejectsMissingFields(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	builderClient := builder_mock.NewMockBuilderClient(gomock.NewController(t))
	builderClient.EXPECT().SubmitBlindedBlocks(gomock.Any(), gomock.Any()).Return(nil, nil, nil, errors.New("block sent to the relay")).AnyTimes()
	h := &ApiHandler{beaconChainCfg: cfg, ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, cfg), builderClient: builderClient}
	publishEnvelope := func(r *http.Request, _ int) (*beaconhttp.BeaconResponse, error) {
		recorder := httptest.NewRecorder()
		h.PostEthV1BeaconExecutionPayloadEnvelope(recorder, r)
		return nil, beaconhttp.NewEndpointError(recorder.Code, errors.New(recorder.Body.String()))
	}
	envelope := func(version clparams.StateVersion) any {
		return &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(cfg, version)}
	}
	for _, tc := range []struct {
		version clparams.StateVersion
		request any
		publish func(*http.Request, int) (*beaconhttp.BeaconResponse, error)
		field   string
		wantErr string
	}{
		{clparams.FuluVersion, cltypes.NewDenebSignedBeaconBlock(cfg, clparams.FuluVersion), h.postBeaconBlocks, "signed_block.message.body.execution_payload", "fulu beacon body is missing execution_payload"},
		{clparams.FuluVersion, cltypes.NewDenebSignedBeaconBlock(cfg, clparams.FuluVersion), h.postBeaconBlocks, "signed_block.message.body.execution_requests.deposits", "fulu execution requests: deposits is missing"},
		{clparams.GloasVersion, cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion), h.postBeaconBlocks, "message.body.payload_attestations", "gloas beacon body is missing payload_attestations"},
		{clparams.HezeVersion, cltypes.NewSignedBeaconBlock(cfg, clparams.HezeVersion), h.postBeaconBlocks, "message.body.parent_execution_requests.builder_pq_registrations", "heze execution requests: builder_pq_registrations is missing"},
		{clparams.FuluVersion, cltypes.NewSignedBlindedBeaconBlock(cfg, clparams.FuluVersion), h.publishBlindedBlocks, "message.body.attestations", "fulu blinded beacon body is missing attestations"},
		{clparams.GloasVersion, envelope(clparams.GloasVersion), publishEnvelope, "message.execution_requests.builder_exits", "gloas execution requests: builder_exits is missing"},
		{clparams.GloasVersion, map[string]any{"signed_execution_payload_envelope": envelope(clparams.GloasVersion), "kzg_proofs": []any{}, "blobs": []any{}}, publishEnvelope, "signed_execution_payload_envelope.message.execution_requests.builder_deposits", "gloas execution requests: builder_deposits is missing"},
		{clparams.HezeVersion, envelope(clparams.HezeVersion), publishEnvelope, "message.execution_requests.validator_pq_registrations", "heze execution requests: validator_pq_registrations is missing"},
	} {
		t.Run(tc.wantErr, func(t *testing.T) {
			encoded, err := json.Marshal(tc.request)
			require.NoError(t, err)
			var request map[string]any
			require.NoError(t, json.Unmarshal(encoded, &request))
			parents := strings.Split(tc.field, ".")
			field := parents[len(parents)-1]
			object := request
			for _, name := range parents[:len(parents)-1] {
				object = object[name].(map[string]any)
			}
			require.Contains(t, object, field)
			delete(object, field)
			body, err := json.Marshal(request)
			require.NoError(t, err)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Eth-Consensus-Version", tc.version.String())
			req.Header.Set("Eth-Blob-Data-Included", strconv.FormatBool(request["blobs"] != nil))

			_, err = tc.publish(req, 2)
			require.ErrorContains(t, err, tc.wantErr)
			var endpointErr *beaconhttp.EndpointError
			require.ErrorAs(t, err, &endpointErr)
			require.Equal(t, http.StatusBadRequest, endpointErr.Code)
		})
	}
}

func TestValidateBuilderPayload(t *testing.T) {
	validPayload := func(version clparams.StateVersion) *cltypes.Eth1Block {
		payload := cltypes.NewEth1Block(version, &clparams.MainnetBeaconConfig)
		payload.Extra = solid.NewExtraData()
		payload.Transactions = &solid.TransactionsSSZ{}
		if version.AfterOrEqual(clparams.CapellaVersion) {
			payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(clparams.MainnetBeaconConfig.MaxWithdrawalsPerPayload), 44)
		}
		return payload
	}
	validBellatrix := validPayload(clparams.BellatrixVersion)
	require.NoError(t, validateBuilderPayload(validBellatrix, clparams.BellatrixVersion))

	for _, tc := range []struct {
		name    string
		payload *cltypes.Eth1Block
		version clparams.StateVersion
		wantErr string
	}{
		{name: "missing payload", version: clparams.BellatrixVersion, wantErr: "nil execution payload"},
		{
			name: "missing extra data",
			payload: func() *cltypes.Eth1Block {
				payload := validPayload(clparams.BellatrixVersion)
				payload.Extra = nil
				return payload
			}(),
			version: clparams.BellatrixVersion,
			wantErr: "missing extra data",
		},
		{
			name: "missing transactions",
			payload: func() *cltypes.Eth1Block {
				payload := validPayload(clparams.BellatrixVersion)
				payload.Transactions = nil
				return payload
			}(),
			version: clparams.BellatrixVersion,
			wantErr: "missing transactions",
		},
		{
			name: "missing withdrawals",
			payload: func() *cltypes.Eth1Block {
				payload := validPayload(clparams.CapellaVersion)
				payload.Withdrawals = nil
				return payload
			}(),
			version: clparams.CapellaVersion,
			wantErr: "missing withdrawals",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorContains(t, validateBuilderPayload(tc.payload, tc.version), tc.wantErr)
		})
	}
}

func TestValidateBuilderPayloadRejectsOlderResponseVersion(t *testing.T) {
	payload := cltypes.NewEth1Block(clparams.BellatrixVersion, &clparams.MainnetBeaconConfig)
	payload.Extra = solid.NewExtraData()
	payload.Transactions = &solid.TransactionsSSZ{}

	require.ErrorContains(t, validateBuilderPayload(payload, clparams.ElectraVersion), "version mismatch")
}

func TestValidateBuilderExecutionRequestsDoesNotApplyLegacyGloasDepositMaximum(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxDepositRequestsPerPayload = 1
	requests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.GloasVersion)
	requests.Deposits.Append(&solid.DepositRequest{})
	requests.Deposits.Append(&solid.DepositRequest{})

	require.NoError(t, validateBuilderExecutionRequests(&cfg, clparams.GloasVersion, requests))
}

func TestValidateBuilderExecutionRequestsBoundsGloasDepositResources(t *testing.T) {
	requests := cltypes.NewExecutionRequestsWithVersion(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	request := &solid.DepositRequest{}
	for range int(clparams.MaxChunkSize)/solid.SizeDepositRequest + 1 {
		requests.Deposits.Append(request)
	}

	require.ErrorContains(t, validateBuilderExecutionRequests(&clparams.MainnetBeaconConfig, clparams.GloasVersion, requests), "too many deposit requests")
}

func TestValidateBuilderExecutionRequestsPreservesOtherProtocolLimits(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxDepositRequestsPerPayload = 1
	cfg.MaxWithdrawalRequestsPerPayload = 1
	electra := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.ElectraVersion)
	electra.Deposits.Append(&solid.DepositRequest{})
	electra.Deposits.Append(&solid.DepositRequest{})
	require.ErrorContains(t, validateBuilderExecutionRequests(&cfg, clparams.ElectraVersion, electra), "too many deposit requests")

	gloas := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.GloasVersion)
	gloas.Withdrawals.Append(&solid.WithdrawalRequest{})
	gloas.Withdrawals.Append(&solid.WithdrawalRequest{})
	require.ErrorContains(t, validateBuilderExecutionRequests(&cfg, clparams.GloasVersion, gloas), "too many withdrawal requests")
}

func TestBlockBuilderWindowEarliestCollectionKeepsMinimumBuildTime(t *testing.T) {
	cfg := &clparams.BeaconChainConfig{
		SecondsPerSlot:         12,
		IntervalsPerSlot:       3,
		AttestationDueBps:      clparams.AttestationDueBps,
		AttestationDueBpsGloas: clparams.AttestationDueBpsGloas,
	}
	slotStart := time.Unix(100, 0)

	for _, test := range []struct {
		name      string
		startedAt time.Duration
		warmup    time.Duration
		earliest  time.Duration
	}{
		{"unprepared", 0, 0, minimumPayloadBuildTime},
		{"short warmup", 0, 200 * time.Millisecond, 300 * time.Millisecond},
		{"prepared", 0, 2 * time.Second, 0},
		{"late start", 2950 * time.Millisecond, 0, 2950 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			window := computeBlockBuilderWindow(slotStart.Add(test.startedAt), slotStart, cfg, clparams.ElectraVersion, test.warmup)
			require.Equal(t, slotStart.Add(test.earliest), window.earliestGetAt)
			require.False(t, window.earliestGetAt.After(window.firstGetAt))
		})
	}
}

func TestBlockBuilderWindowLateStartKeepsPublicationMargin(t *testing.T) {
	cfg := &clparams.BeaconChainConfig{
		SecondsPerSlot:         12,
		IntervalsPerSlot:       3,
		AttestationDueBps:      clparams.AttestationDueBps,
		AttestationDueBpsGloas: clparams.AttestationDueBpsGloas,
	}
	slotStart := time.Unix(100, 0)
	now := slotStart.Add(2950 * time.Millisecond)

	window := computeBlockBuilderWindow(now, slotStart, cfg, clparams.ElectraVersion, 0)

	require.Equal(t, now, window.firstGetAt)
	require.Equal(t, slotStart.Add(3*time.Second), window.pollUntil)
}

func TestBlockBuilderWindowLateRequestGrabsImmediately(t *testing.T) {
	cfg := &clparams.BeaconChainConfig{
		SecondsPerSlot:         12,
		IntervalsPerSlot:       3,
		AttestationDueBps:      clparams.AttestationDueBps,
		AttestationDueBpsGloas: clparams.AttestationDueBpsGloas,
	}
	slotStart := time.Unix(100, 0)
	now := slotStart.Add(5 * time.Second)

	window := computeBlockBuilderWindow(now, slotStart, cfg, clparams.GloasVersion, 0)

	require.Equal(t, now, window.firstGetAt)
	require.Equal(t, now, window.pollUntil)
}

func TestShouldRetryGetPayloadStopsAtDeadline(t *testing.T) {
	deadline := time.Unix(100, 0)

	require.True(t, shouldRetryGetPayload(deadline.Add(-time.Nanosecond), deadline))
	require.False(t, shouldRetryGetPayload(deadline, deadline))
	require.False(t, shouldRetryGetPayload(deadline.Add(time.Nanosecond), deadline))
}

func TestPollAssembledPayloadReturnsReadyPayload(t *testing.T) {
	ctx := t.Context()
	now := time.Now()
	window := blockBuilderWindow{firstGetAt: now.Add(-time.Millisecond), pollUntil: now.Add(time.Second)}
	want := &cltypes.Eth1Block{}
	calls := 0
	payload, _, _, _, err := pollAssembledPayload(ctx, window, time.Millisecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			calls++
			return want, nil, nil, nil, nil
		})
	require.NoError(t, err)
	require.Same(t, want, payload)
	require.Equal(t, 1, calls)
}

func TestPollAssembledPayloadCollectsEarlyWhenSignalled(t *testing.T) {
	for _, test := range []struct {
		name     string
		signalIn time.Duration
	}{
		{"signal before the earliest collection", 0},
		{"signal after the earliest collection", 100 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			started := time.Now()
			collectEarly := make(chan struct{})
			time.AfterFunc(test.signalIn, func() { close(collectEarly) })
			window := blockBuilderWindow{
				firstGetAt:    started.Add(time.Minute),
				earliestGetAt: started.Add(50 * time.Millisecond),
				pollUntil:     started.Add(time.Minute),
				collectEarly:  collectEarly,
			}
			var collectedAt time.Time
			payload, _, _, _, err := pollAssembledPayload(t.Context(), window, time.Millisecond,
				func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
					collectedAt = time.Now()
					return &cltypes.Eth1Block{}, nil, nil, big.NewInt(1), nil
				})
			require.NoError(t, err)
			require.NotNil(t, payload)
			require.False(t, collectedAt.Before(window.earliestGetAt))
			require.False(t, collectedAt.Before(started.Add(test.signalIn)))
			require.Less(t, time.Since(started), 10*time.Second)
		})
	}
}

func TestPollAssembledPayloadRetriesWhileBusy(t *testing.T) {
	ctx := t.Context()
	now := time.Now()
	window := blockBuilderWindow{firstGetAt: now, pollUntil: now.Add(time.Second)}
	want := &cltypes.Eth1Block{}
	calls := 0
	payload, _, _, _, err := pollAssembledPayload(ctx, window, time.Millisecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			calls++
			if calls < 3 {
				return nil, nil, nil, nil, nil
			}
			return want, nil, nil, nil, nil
		})
	require.NoError(t, err)
	require.Same(t, want, payload)
	require.Equal(t, 3, calls)
}

func TestPollAssembledPayloadRetriesOnError(t *testing.T) {
	ctx := t.Context()
	now := time.Now()
	window := blockBuilderWindow{firstGetAt: now, pollUntil: now.Add(time.Second)}
	want := &cltypes.Eth1Block{}
	calls := 0
	payload, _, _, _, err := pollAssembledPayload(ctx, window, time.Millisecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			calls++
			if calls == 1 {
				return nil, nil, nil, nil, errors.New("EL busy")
			}
			return want, nil, nil, nil, nil
		})
	require.NoError(t, err)
	require.Same(t, want, payload)
	require.Equal(t, 2, calls)
}

func TestPollAssembledPayloadStopsOnUnknownPayload(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"direct execution client", fmt.Errorf("get payload: %w", chainreader.ErrUnknownPayload)},
		{"remote execution client", fmt.Errorf("get payload: %w", &engine_helpers.UnknownPayloadErr)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			window := blockBuilderWindow{firstGetAt: now, pollUntil: now.Add(50 * time.Millisecond)}
			calls := 0
			payload, _, _, _, err := pollAssembledPayload(context.Background(), window, time.Millisecond,
				func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
					calls++
					return nil, nil, nil, nil, tc.err
				})
			require.True(t, execution_client.IsUnknownPayloadError(err))
			require.Nil(t, payload)
			require.Equal(t, 1, calls)
		})
	}
}

func TestPollAssembledPayloadKeepsMostActionableFailure(t *testing.T) {
	busy := fmt.Errorf("get payload: %w", chainreader.ErrExecutionBusy)
	failure := errors.New("payload finalization failed")
	laterFailure := errors.New("later payload failure")
	for _, tc := range []struct {
		name         string
		responses    []error
		want         error
		wantLogLevel string
	}{
		{
			name:         "busy before unknown payload",
			responses:    []error{busy, &engine_helpers.UnknownPayloadErr},
			want:         &engine_helpers.UnknownPayloadErr,
			wantLogLevel: "lvl=warn",
		},
		{
			name:         "builder failure after busy",
			responses:    []error{busy, failure, chainreader.ErrUnknownPayload},
			want:         failure,
			wantLogLevel: "lvl=eror",
		},
		{
			name:         "first builder failure on equal priority",
			responses:    []error{failure, laterFailure, chainreader.ErrUnknownPayload},
			want:         failure,
			wantLogLevel: "lvl=eror",
		},
		{
			name:         "builder cancellation after busy",
			responses:    []error{busy, context.Canceled, chainreader.ErrUnknownPayload},
			want:         context.Canceled,
			wantLogLevel: "lvl=eror",
		},
		{
			name:         "builder cancellation before unknown payload",
			responses:    []error{context.Canceled, &engine_helpers.UnknownPayloadErr},
			want:         context.Canceled,
			wantLogLevel: "lvl=eror",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureProductionLogs(t)
			now := time.Now()
			window := blockBuilderWindow{firstGetAt: now, pollUntil: now.Add(time.Second)}
			calls := 0

			payload, _, _, _, err := pollAssembledPayload(t.Context(), window, time.Millisecond,
				func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
					err := tc.responses[calls]
					calls++
					return nil, nil, nil, nil, err
				})

			require.ErrorIs(t, err, tc.want)
			require.NotErrorIs(t, err, chainreader.ErrExecutionBusy)
			require.NotErrorIs(t, err, laterFailure)
			if errors.Is(tc.want, context.Canceled) {
				require.ErrorContains(t, err, "canceled while request remained active")
			}
			require.Equal(t, execution_client.IsUnknownPayloadError(tc.want), execution_client.IsUnknownPayloadError(err))
			require.ErrorContains(t, err, fmt.Sprintf("%d attempts, %d failed", len(tc.responses), len(tc.responses)))
			require.Nil(t, payload)
			require.Equal(t, len(tc.responses), calls)

			reportProductionFailure(err, 123)
			captured := logs()
			require.Equal(t, 1, strings.Count(captured, "BlockProduction:"), "records:\n"+captured)
			require.Contains(t, captured, tc.wantLogLevel)
		})
	}
}

func TestProductionReportsBuilderCancellationAfterPollDeadline(t *testing.T) {
	logs := captureProductionLogs(t)
	past := time.Now().Add(-time.Second)
	window := blockBuilderWindow{firstGetAt: past, pollUntil: past}
	calls := 0

	_, _, _, _, err := pollAssembledPayload(t.Context(), window, time.Millisecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			calls++
			return nil, nil, nil, nil, context.Canceled
		})

	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
	reportProductionFailure(err, 123)

	captured := logs()
	require.Contains(t, captured, "lvl=eror")
	require.Contains(t, captured, "no payload after 1 attempt, 1 failed: canceled while request remained active")
}

func TestPollAssembledPayloadStopsOnInvalidResponse(t *testing.T) {
	now := time.Now()
	window := blockBuilderWindow{firstGetAt: now, pollUntil: now.Add(50 * time.Millisecond)}
	calls := 0

	payload, _, _, _, err := pollAssembledPayload(t.Context(), window, time.Millisecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			calls++
			return nil, nil, nil, nil, fmt.Errorf("get payload: %w", execution_client.ErrInvalidGetPayloadResponse)
		})

	require.ErrorIs(t, err, execution_client.ErrInvalidGetPayloadResponse)
	require.Nil(t, payload)
	require.Equal(t, 1, calls)
}

func TestProductionReportsUnknownPayloadOnce(t *testing.T) {
	logs := captureProductionLogs(t)

	err := produceBlockWithFailingCollection(t, t.Context(), &engine_helpers.UnknownPayloadErr, nil)
	require.Error(t, err)

	captured := logs()
	require.Equal(t, 1, strings.Count(captured, "execution payload is unknown"), "records:\n"+captured)
	require.Contains(t, captured, "lvl=warn")
	require.NotContains(t, captured, "lvl=eror")
}

func TestPollAssembledPayloadStopsAtDeadline(t *testing.T) {
	ctx := t.Context()
	now := time.Now()
	window := blockBuilderWindow{firstGetAt: now, pollUntil: now.Add(50 * time.Millisecond)}
	calls := 0
	payload, _, _, _, err := pollAssembledPayload(ctx, window, time.Millisecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			calls++
			return nil, nil, nil, nil, nil
		})
	require.Error(t, err)
	require.Nil(t, payload)
	require.NotZero(t, calls)
}

func TestPollAssembledPayloadLateRequestGrabsOnce(t *testing.T) {
	ctx := t.Context()
	past := time.Now().Add(-time.Second)
	window := blockBuilderWindow{firstGetAt: past, pollUntil: past}
	calls := 0
	_, _, _, _, err := pollAssembledPayload(ctx, window, time.Millisecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			calls++
			return nil, nil, nil, nil, nil
		})
	require.Error(t, err)
	require.Equal(t, 1, calls)
}

func TestPollAssembledPayloadReturnsOnContextCancel(t *testing.T) {
	now := time.Now()
	window := blockBuilderWindow{firstGetAt: now.Add(time.Hour), pollUntil: now.Add(time.Hour)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	_, _, _, _, err := pollAssembledPayload(ctx, window, time.Millisecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			calls++
			return nil, nil, nil, nil, nil
		})
	require.Error(t, err)
	require.Zero(t, calls)
}

func TestSetupHeaderResponseForBlockProductionGloasPayloadIncluded(t *testing.T) {
	h := &ApiHandler{}
	rr := httptest.NewRecorder()

	h.setupHeaderReponseForBlockProduction(rr, clparams.GloasVersion, false, true, big.NewInt(123), big.NewInt(456))

	require.Equal(t, "gloas", rr.Header().Get("Eth-Consensus-Version"))
	require.Equal(t, "123", rr.Header().Get("Eth-Execution-Payload-Value"))
	require.Equal(t, "456", rr.Header().Get("Eth-Consensus-Block-Value"))
	require.Equal(t, "false", rr.Header().Get("Eth-Execution-Payload-Blinded"))
	require.Equal(t, "true", rr.Header().Get("Eth-Execution-Payload-Included"))
}

func TestSetupHeaderResponseForBlockProductionPreGloasOmitsPayloadIncluded(t *testing.T) {
	h := &ApiHandler{}
	rr := httptest.NewRecorder()

	h.setupHeaderReponseForBlockProduction(rr, clparams.ElectraVersion, false, true, big.NewInt(123), big.NewInt(456))

	require.Empty(t, rr.Header().Get("Eth-Execution-Payload-Included"))
}

func TestProduceBlockV4IncludesRequestPayloadAfterSharedCacheEviction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		_, _, _, _, postState, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
		handler.beaconChainCfg.FuluForkEpoch = 0
		handler.beaconChainCfg.GloasForkEpoch = 0
		handler.beaconChainCfg.NumberOfColumns = 1
		handler.beaconChainCfg.InitializeForkSchedule()
		copyUpgradedFixture(t, gloasPreparationState, postState)

		parentHash := common.HexToHash("0x1111")
		emptyRequests := cltypes.NewExecutionRequestsWithVersion(handler.beaconChainCfg, clparams.GloasVersion)
		emptyRequestsRoot, err := emptyRequests.HashSSZ()
		require.NoError(t, err)
		postState.SetLatestBlockHash(parentHash)
		postState.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
			BlockHash:             parentHash,
			ParentBlockHash:       parentHash,
			GasLimit:              30_000_000,
			ExecutionRequestsRoot: common.Hash(emptyRequestsRoot),
		})
		require.NoError(t, handler.syncedData.OnHeadState(postState))
		targetSlot := postState.Slot() + 1
		baseRoot, err := postState.BlockRoot()
		require.NoError(t, err)
		forkchoiceStore.HeadVal = baseRoot
		forkchoiceStore.HeadSlotVal = postState.Slot()
		forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
		forkchoiceStore.ExecutionPayloadGasLimitMap[parentHash] = 30_000_000

		clock := eth_clock.NewMockEthereumClock(ctrl)
		clock.EXPECT().GetCurrentSlot().Return(targetSlot).AnyTimes()
		clock.EXPECT().GetSlotTime(targetSlot).Return(time.Now()).AnyTimes()
		handler.ethClock = clock

		payloadHash := common.HexToHash("0x2222")
		payload := cltypes.NewEth1Block(clparams.GloasVersion, handler.beaconChainCfg)
		payload.ParentHash = parentHash
		payload.BlockHash = payloadHash
		payload.PrevRandao = postState.GetRandaoMixes(targetSlot / handler.beaconChainCfg.SlotsPerEpoch)
		payload.GasLimit = 30_000_000
		payload.Extra = solid.NewExtraData()
		payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
		payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
		engine := execution_client.NewMockExecutionEngine(ctrl)
		engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), parentHash, gomock.Any(), clparams.GloasVersion).
			Return([]byte{1}, nil)
		blob := make(hexutil.Bytes, cltypes.BYTES_PER_BLOB)
		commitment := make(hexutil.Bytes, length.Bytes48)
		proof := make(hexutil.Bytes, length.Bytes48)
		engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.GloasVersion).
			Return(payload, &engine_types.BlobsBundle{
				Blobs: []hexutil.Bytes{blob}, Commitments: []hexutil.Bytes{commitment}, Proofs: []hexutil.Bytes{proof},
			}, nil, big.NewInt(1_000_000_000), nil)
		handler.engine = engine
		handler.elClientVersion.Store(elClientVersionUnavailable) // avoid mocking GetClientVersionV1
		handler.selfBuildPayloads = evictingSelfBuildPayloadCache{}
		handler.blobBundles = evictingBlobBundleCache{}

		body := strings.NewReader(`{"min_bid":"0","builder_boost_factor":"0","builders":[]}`)
		url := fmt.Sprintf("/eth/v4/validator/blocks/%d?randao_reveal=0x%s&graffiti=0x%s&skip_randao_verification=true&include_payload=true", targetSlot, strings.Repeat("00", 96), strings.Repeat("00", 32))
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, url, body)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", "gloas")
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)

		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		require.Equal(t, "true", recorder.Header().Get("Eth-Execution-Payload-Included"))
		require.Contains(t, recorder.Body.String(), `"execution_payload_envelope"`)
		require.Contains(t, recorder.Body.String(), `"blobs":["0x`)
		require.Contains(t, recorder.Body.String(), `"kzg_proofs":["0x`)
	})
}

func TestProduceBeaconBodyRejectsInvalidFuluCellProofLength(t *testing.T) {
	proofIndexes := []struct {
		name  string
		index int
	}{
		{name: "first", index: 0},
		{name: "last", index: 2*int(clparams.MainnetBeaconConfig.NumberOfColumns) - 1},
	}
	for _, proofIndex := range proofIndexes {
		for _, proofLength := range []int{length.Bytes48 - 1, length.Bytes48 + 1} {
			t.Run(fmt.Sprintf("%s proof length %d", proofIndex.name, proofLength), func(t *testing.T) {
				body, err := produceFuluBodyWithProofLength(t, proofIndex.index, proofLength)

				requireRejectedPayloadNotInBody(t, body)
				require.ErrorContains(t, err, "invalid proof length")
			})
		}
	}
}

// requireRejectedPayloadNotInBody checks that a failed collection returns the consensus part of the body without
// the payload it rejected: the body keeps its empty placeholder, which has neither withdrawals nor transactions, and
// no blob commitments.
func requireRejectedPayloadNotInBody(t *testing.T, body *cltypes.BeaconBody) {
	t.Helper()
	require.NotNil(t, body)
	require.Nil(t, body.ExecutionPayload.Withdrawals)
	require.Nil(t, body.ExecutionPayload.Transactions)
	require.Zero(t, body.BlobKzgCommitments.Len())
}

func TestProduceBeaconBodyAcceptsExactFuluCellProofLength(t *testing.T) {
	body, err := produceFuluBodyWithProofLength(t, 0, length.Bytes48)

	require.NoError(t, err)
	require.NotNil(t, body)
}

func TestProduceBeaconBodyDropsTheCommitmentsOfARejectedBundle(t *testing.T) {
	bundle := &engine_types.BlobsBundle{
		Blobs:       []hexutil.Bytes{make([]byte, cltypes.BYTES_PER_BLOB), make([]byte, cltypes.BYTES_PER_BLOB)},
		Commitments: []hexutil.Bytes{make([]byte, length.Bytes48), make([]byte, length.Bytes48-1)},
		Proofs:      []hexutil.Bytes{make([]byte, length.Bytes48), make([]byte, length.Bytes48)},
	}

	body, err := produceBodyWithBundle(t, clparams.ElectraVersion, bundle)

	requireRejectedPayloadNotInBody(t, body)
	require.ErrorContains(t, err, "invalid commitment length")
}

func TestProduceBeaconBodyDropsTheRequestsOfARejectedPayload(t *testing.T) {
	deposit := append([]byte{byte(clparams.MainnetBeaconConfig.DepositRequestType)}, make([]byte, new(solid.DepositRequest).EncodingSizeSSZ())...)
	requests := &typesproto.RequestsBundle{Requests: [][]byte{deposit}}

	body, _, err := produceBodyWithNilWithdrawals(t, clparams.ElectraVersion, requests)

	require.ErrorContains(t, err, "missing withdrawals")
	requireRejectedPayloadNotInBody(t, body)
	require.Zero(t, body.ExecutionRequests.Deposits.Len())
}

func TestProduceBeaconBodyPreservesPreFuluValidationOrder(t *testing.T) {
	bundle := &engine_types.BlobsBundle{
		Blobs:       []hexutil.Bytes{make([]byte, cltypes.BYTES_PER_BLOB)},
		Commitments: []hexutil.Bytes{make([]byte, length.Bytes48-1)},
		Proofs:      []hexutil.Bytes{make([]byte, length.Bytes48-1)},
	}

	body, err := produceBodyWithBundle(t, clparams.ElectraVersion, bundle)

	requireRejectedPayloadNotInBody(t, body)
	require.ErrorContains(t, err, "invalid commitment length")
}

func produceFuluBodyWithProofLength(t *testing.T, proofIndex, proofLength int) (*cltypes.BeaconBody, error) {
	t.Helper()
	proofs := make([]hexutil.Bytes, 2*int(clparams.MainnetBeaconConfig.NumberOfColumns))
	for i := range proofs {
		proofs[i] = make([]byte, length.Bytes48)
	}
	proofs[proofIndex] = make([]byte, proofLength)
	bundle := &engine_types.BlobsBundle{
		Blobs: []hexutil.Bytes{
			make([]byte, cltypes.BYTES_PER_BLOB),
			make([]byte, cltypes.BYTES_PER_BLOB),
		},
		Commitments: []hexutil.Bytes{
			make([]byte, length.Bytes48),
			make([]byte, length.Bytes48),
		},
		Proofs: proofs,
	}
	return produceBodyWithBundle(t, clparams.FuluVersion, bundle)
}

func produceBodyWithBundle(t *testing.T, version clparams.StateVersion, bundle *engine_types.BlobsBundle) (*cltypes.BeaconBody, error) {
	t.Helper()
	_, blocks, _, _, postState, h, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	if version.AfterOrEqual(clparams.FuluVersion) {
		h.beaconChainCfg.FuluForkEpoch = 1
		h.beaconChainCfg.InitializeForkSchedule()
	}

	payload := cltypes.NewEth1Block(version, h.beaconChainCfg)
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(h.beaconChainCfg.MaxWithdrawalsPerPayload), 44)

	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return([]byte{1}, nil)
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, version).Return(payload, bundle, nil, nil, nil)
	h.engine = engine

	baseBlock := blocks[len(blocks)-1].Block
	baseBlockRoot, err := baseBlock.HashSSZ()
	require.NoError(t, err)

	body, _, err := h.produceBeaconBody(
		t.Context(), baseBlock.Slot, baseBlockRoot, postState, baseBlock.Slot+1,
		common.Bytes96{0xc0}, common.Hash{},
	)
	return body, err
}

func TestProduceBeaconBodyAcceptsMissingBlobsBundleBeforeDeneb(t *testing.T) {
	_, blocks, _, _, postState, h, _, _, _, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), true)

	payload := cltypes.NewEth1BlockFromExecutionHeader(postState.LatestExecutionPayloadHeader(), clparams.CapellaVersion, h.beaconChainCfg)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return([]byte{1}, nil)
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.CapellaVersion).
		Return(payload, nil, nil, nil, nil)
	h.engine = engine

	baseBlock := blocks[len(blocks)-1].Block
	baseBlockRoot, err := baseBlock.HashSSZ()
	require.NoError(t, err)

	body, _, err := h.produceBeaconBody(
		t.Context(), baseBlock.Slot, baseBlockRoot, postState, baseBlock.Slot+1,
		common.Bytes96{0xc0}, common.Hash{},
	)

	require.NoError(t, err)
	require.NotNil(t, body)
	require.Zero(t, body.BlobKzgCommitments.Len())
}

func TestProduceBeaconBodyRejectsMissingBlobsBundleAtDeneb(t *testing.T) {
	_, blocks, _, _, postState, h, _, _, _, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), true)

	baseBlock := blocks[len(blocks)-1].Block
	targetSlot := baseBlock.Slot + 1
	h.beaconChainCfg.DenebForkEpoch = targetSlot / h.beaconChainCfg.SlotsPerEpoch

	payload := cltypes.NewEth1BlockFromExecutionHeader(postState.LatestExecutionPayloadHeader(), clparams.DenebVersion, h.beaconChainCfg)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return([]byte{1}, nil)
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.DenebVersion).
		Return(payload, nil, nil, nil, nil)
	h.engine = engine

	baseBlockRoot, err := baseBlock.HashSSZ()
	require.NoError(t, err)

	body, _, err := h.produceBeaconBody(
		t.Context(), baseBlock.Slot, baseBlockRoot, postState, targetSlot,
		common.Bytes96{0xc0}, common.Hash{},
	)

	requireRejectedPayloadNotInBody(t, body)
	require.ErrorIs(t, err, execution_client.ErrInvalidGetPayloadResponse)
	require.ErrorContains(t, err, "missing blobs bundle")
}

func produceBodyWithNilWithdrawals(t *testing.T, version clparams.StateVersion, requests *typesproto.RequestsBundle) (*cltypes.BeaconBody, *tests.MockBlockReader, error) {
	t.Helper()
	_, blocks, _, _, postState, h, _, _, _, _ := setupTestingHandler(t, version, log.Root(), true)
	reader := h.blockReader.(*tests.MockBlockReader)

	// The engine adapter leaves Withdrawals nil when the response omits the field.
	payload := cltypes.NewEth1Block(version, h.beaconChainCfg)
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)

	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return([]byte{1}, nil)
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, version).
		Return(payload, &engine_types.BlobsBundle{}, requests, nil, nil)
	h.engine = engine

	baseBlock := blocks[len(blocks)-1].Block
	baseBlockRoot, err := baseBlock.HashSSZ()
	require.NoError(t, err)

	body, _, err := h.produceBeaconBody(
		t.Context(), baseBlock.Slot, baseBlockRoot, postState, baseBlock.Slot+1,
		common.Bytes96{0xc0}, common.Hash{},
	)
	return body, reader, err
}

func TestCacheExecutionBodyUsesBlockHash(t *testing.T) {
	reader := tests.NewMockBlockReader()
	handler := &ApiHandler{blockReader: reader}
	payload := cltypes.NewEth1Block(clparams.BellatrixVersion, &clparams.MainnetBeaconConfig)
	payload.BlockNumber = 42
	payload.BlockHash = common.Hash{0x42}

	handler.cacheExecutionBody(payload)

	require.Equal(t, []uint64{42}, reader.CachedBodies)
	require.Equal(t, []common.Hash{{0x42}}, reader.CachedBodyHashes)
}

func TestProduceBeaconBodyRejectsMissingWithdrawalsAtCapella(t *testing.T) {
	body, reader, err := produceBodyWithNilWithdrawals(t, clparams.CapellaVersion, nil)

	requireRejectedPayloadNotInBody(t, body)
	require.ErrorIs(t, err, execution_client.ErrInvalidGetPayloadResponse)
	require.ErrorContains(t, err, "missing withdrawals")
	require.Empty(t, reader.CachedBodies)
}

func TestProduceBeaconBodyAcceptsMissingWithdrawalsBeforeCapella(t *testing.T) {
	body, _, err := produceBodyWithNilWithdrawals(t, clparams.BellatrixVersion, nil)

	require.NoError(t, err)
	require.NotNil(t, body)
	require.Zero(t, body.ExecutionPayload.Withdrawals.Len())
}

func TestProduceBeaconBodySkipsSyncAggregateBeforeAltair(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, blocks, _, _, postState, h, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	syncPool := sync_pool_mock.NewMockSyncContributionPool(ctrl)
	syncPool.EXPECT().GetSyncAggregate(gomock.Any(), gomock.Any()).Times(0)
	h.syncMessagePool = syncPool

	payload := cltypes.NewEth1Block(clparams.Phase0Version, h.beaconChainCfg)
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Extra = solid.NewExtraData()
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), clparams.Phase0Version).Return([]byte{1}, nil)
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.Phase0Version).Return(payload, &engine_types.BlobsBundle{}, nil, nil, nil)
	h.engine = engine

	baseBlock := blocks[len(blocks)-1].Block
	baseBlockRoot, err := baseBlock.HashSSZ()
	require.NoError(t, err)
	body, _, err := h.produceBeaconBody(t.Context(), baseBlock.Slot, baseBlockRoot, postState, baseBlock.Slot+1, common.Bytes96{0xc0}, common.Hash{})

	require.NoError(t, err)
	require.NotNil(t, body)
}

func TestSelectHigherGloasP2PBidValueUsesWei(t *testing.T) {
	t.Run("higher bid", func(t *testing.T) {
		localValueWei := gweiToWei(big.NewInt(2))
		externalBid := &cltypes.SignedExecutionPayloadBid{
			Message: &cltypes.ExecutionPayloadBid{Value: 3},
		}

		selectedValueWei, selected := selectHigherGloasP2PBidValue(localValueWei, externalBid)

		require.True(t, selected)
		require.Equal(t, "3000000000", selectedValueWei.String())
	})

	t.Run("equal bid", func(t *testing.T) {
		localValueWei := gweiToWei(big.NewInt(2))
		externalBid := &cltypes.SignedExecutionPayloadBid{
			Message: &cltypes.ExecutionPayloadBid{Value: 2},
		}

		selectedValueWei, selected := selectHigherGloasP2PBidValue(localValueWei, externalBid)

		require.False(t, selected)
		require.Same(t, localValueWei, selectedValueWei)
	})

	t.Run("maximum bid", func(t *testing.T) {
		externalBid := &cltypes.SignedExecutionPayloadBid{
			Message: &cltypes.ExecutionPayloadBid{Value: ^uint64(0)},
		}
		wantWei := gweiToWei(new(big.Int).SetUint64(^uint64(0)))

		selectedValueWei, selected := selectHigherGloasP2PBidValue(new(big.Int), externalBid)

		require.True(t, selected)
		require.Equal(t, wantWei, selectedValueWei)
	})
}

func TestPreferLocalExecutionValueRejectsNilBuilderValue(t *testing.T) {
	require.True(t, preferLocalExecutionValue(big.NewInt(1), nil, 100))
}

func TestShouldRequestBuilderHeader(t *testing.T) {
	require.True(t, shouldRequestBuilderHeader(clparams.FuluVersion))
	require.False(t, shouldRequestBuilderHeader(clparams.GloasVersion))
}

func TestGetBuilderPayloadRejectsInvalidBlockValue(t *testing.T) {
	for _, test := range []struct {
		name  string
		value string
	}{
		{name: "empty"},
		{name: "not_a_number", value: "not-a-number"},
		{name: "leading_plus", value: "+1"},
		{name: "negative", value: "-1"},
		{name: "over_uint256", value: new(big.Int).Lsh(big.NewInt(1), 256).String()},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
			builderClient := relayClient(ctrl)
			builderClient.EXPECT().GetHeader(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(&builder.ExecutionHeader{
				Version: postState.Version().String(),
				Data: builder.ExecutionHeaderData{Message: builder.ExecutionHeaderMessage{
					Value: test.value,
				}},
			}, nil)
			handler.builderClient = builderClient

			_, _, err := handler.getBuilderPayload(t.Context(), postState, postState.Slot()+1)

			require.ErrorContains(t, err, "invalid builder block value")
		})
	}
}

func TestGetBuilderPayloadWithoutRelay(t *testing.T) {
	_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	client := builder_mock.NewMockBuilderClient(gomock.NewController(t))
	client.EXPECT().RelayConfigured().Return(false)
	handler.routerCfg.Builder = true
	handler.builderClient = client

	_, _, err := handler.getBuilderPayload(t.Context(), postState, postState.Slot()+1)

	require.ErrorIs(t, err, errBuilderNotEnabled)
}

func TestProcessProducedBlockFallsBackWithoutCandidateStateLeak(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{exitBuilder: true})
	selfBid := fixture.block.BeaconBody.SignedExecutionPayloadBid
	expectedState, err := fixture.productionState.Copy()
	require.NoError(t, err)
	_, err = processBlockForProduction(expectedState, fixture.block)
	require.NoError(t, err)
	expectedRoot, err := expectedState.HashSSZ()
	require.NoError(t, err)
	logs := captureProductionLogs(t)
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
	handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)

	selectedState, _, err := handler.processProducedBlock(fixture.productionState, fixture.block)

	require.NoError(t, err)
	require.Same(t, fixture.productionState, selectedState)
	require.Same(t, selfBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
	require.Equal(t, "1000000000", fixture.block.ExecutionValue.String())
	require.Len(t, fixture.block.Blobs, 1)
	require.Len(t, fixture.block.KzgProofs, 1)
	selectedRoot, err := selectedState.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, expectedRoot, selectedRoot)
	_, found := handler.epbsPool.GetHighestBid(fixture.bidKey)
	require.False(t, found)
	require.Contains(t, logs(), "builderIndex=0")
	require.Contains(t, logs(), "bidValueGwei=3")
}

func TestProcessProducedBlockRetainsBidAfterUnclassifiedTransitionFailure(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
	selfBid := fixture.block.BeaconBody.SignedExecutionPayloadBid
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
	handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)
	transitionErr := errors.New("temporary transition failure")
	processBlock := func(
		productionState *state.CachingBeaconState,
		block *cltypes.BlindOrExecutionBeaconBlock,
	) (*eth2.Impl, error) {
		bid := block.BeaconBody.GetSignedExecutionPayloadBid()
		if bid.Message.BuilderIndex != clparams.BuilderIndexSelfBuild {
			return nil, transitionErr
		}
		return processBlockForProduction(productionState, block)
	}

	selectedState, _, err := handler.processProducedBlockWithProcessor(
		fixture.productionState,
		fixture.block,
		processBlock,
	)

	require.NoError(t, err)
	require.Same(t, fixture.productionState, selectedState)
	require.Same(t, selfBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
	storedBid, found := handler.epbsPool.GetHighestBid(fixture.bidKey)
	require.True(t, found)
	require.Same(t, fixture.externalBid, storedBid)
}

func TestProcessProducedBlockDoesNotReplacePreselectedConfiguredBid(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
	configuredBid := fixture.externalBid
	configuredBid.Message.Value = 2
	fixture.block.BeaconBody.SignedExecutionPayloadBid = configuredBid
	fixture.block.ExecutionValue = gweiToWei(big.NewInt(2))
	p2pBid := &cltypes.SignedExecutionPayloadBid{Message: fixture.externalBid.Message.Clone().(*cltypes.ExecutionPayloadBid)}
	p2pBid.Message.Value = 3
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
	handler.epbsPool.StoreHighestBid(fixture.bidKey, p2pBid)

	_, _, err := handler.processProducedBlockWithProcessor(
		fixture.productionState,
		fixture.block,
		func(_ *state.CachingBeaconState, block *cltypes.BlindOrExecutionBeaconBlock) (*eth2.Impl, error) {
			require.Same(t, configuredBid, block.BeaconBody.SignedExecutionPayloadBid)
			return &eth2.Impl{BlockRewardsCollector: &eth2.BlockRewardsCollector{}}, nil
		},
	)

	require.NoError(t, err)
	require.Same(t, configuredBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
}

func TestProcessProducedBlockUsesAuthoritativeP2PSelection(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
	selfBid := fixture.block.BeaconBody.SignedExecutionPayloadBid
	selectedBid := fixture.externalBid
	selectedBid.Message.Value = 2
	higherBid := &cltypes.SignedExecutionPayloadBid{Message: selectedBid.Message.Clone().(*cltypes.ExecutionPayloadBid)}
	higherBid.Message.Value = 3
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
	handler.epbsPool.StoreHighestBid(fixture.bidKey, higherBid)
	candidate := &gloasBidCandidate{bid: selectedBid, executionValueWei: gweiToWei(big.NewInt(2))}
	processed := 0

	_, _, err := handler.processProducedBlockWithProcessor(
		fixture.productionState,
		fixture.block,
		func(_ *state.CachingBeaconState, block *cltypes.BlindOrExecutionBeaconBlock) (*eth2.Impl, error) {
			processed++
			require.Same(t, selectedBid, block.BeaconBody.SignedExecutionPayloadBid)
			return &eth2.Impl{BlockRewardsCollector: &eth2.BlockRewardsCollector{}}, nil
		},
		candidate,
	)

	require.NoError(t, err)
	require.Equal(t, 1, processed)
	require.NotSame(t, selfBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
	require.Same(t, selectedBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
}

func TestProcessProducedBlockHonorsAuthoritativeNoP2PSelection(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
	selfBid := fixture.block.BeaconBody.SignedExecutionPayloadBid
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
	handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)

	_, _, err := handler.processProducedBlockWithProcessor(
		fixture.productionState,
		fixture.block,
		func(_ *state.CachingBeaconState, block *cltypes.BlindOrExecutionBeaconBlock) (*eth2.Impl, error) {
			require.Same(t, selfBid, block.BeaconBody.SignedExecutionPayloadBid)
			return &eth2.Impl{BlockRewardsCollector: &eth2.BlockRewardsCollector{}}, nil
		},
		nil,
	)

	require.NoError(t, err)
	require.Same(t, selfBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
}

func TestProcessProducedBlockEvictsInvalidBidWhenSelfBuildFails(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
	handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)
	invalidBidErr := fmt.Errorf("%w: rejected candidate", machine.ErrInvalidExecutionPayloadBid)
	selfBuildErr := errors.New("self-build failed")
	processBlock := func(
		_ *state.CachingBeaconState,
		block *cltypes.BlindOrExecutionBeaconBlock,
	) (*eth2.Impl, error) {
		bid := block.BeaconBody.GetSignedExecutionPayloadBid()
		if bid.Message.BuilderIndex == clparams.BuilderIndexSelfBuild {
			return nil, selfBuildErr
		}
		return nil, invalidBidErr
	}

	_, _, err := handler.processProducedBlockWithProcessor(
		fixture.productionState,
		fixture.block,
		processBlock,
	)

	require.ErrorIs(t, err, invalidBidErr)
	require.ErrorIs(t, err, selfBuildErr)
	require.ErrorContains(t, err, "bid evicted: true")
	_, found := handler.epbsPool.GetHighestBid(fixture.bidKey)
	require.False(t, found)
}

func TestProcessProducedBlockEvictsInvalidBidSignatureThroughMachine(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
	selfBid := fixture.block.BeaconBody.SignedExecutionPayloadBid
	wrongKey, err := bls.GenerateKey()
	require.NoError(t, err)
	domain, err := fixture.productionState.GetDomain(
		fixture.productionState.BeaconConfig().DomainBeaconBuilder,
		state.Epoch(fixture.productionState),
	)
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(fixture.externalBid.Message, domain)
	require.NoError(t, err)
	copy(fixture.externalBid.Signature[:], wrongKey.Sign(signingRoot[:]).Bytes())

	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
	handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)

	selectedState, _, err := handler.processProducedBlock(fixture.productionState, fixture.block)

	require.NoError(t, err)
	require.Same(t, fixture.productionState, selectedState)
	require.Same(t, selfBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
	_, found := handler.epbsPool.GetHighestBid(fixture.bidKey)
	require.False(t, found)
}

func TestProcessProducedBlockRetainsValidBidAfterInvalidPayloadAttestationSignature(t *testing.T) {
	for _, test := range []struct {
		name             string
		invalidSignature bool
	}{
		{name: "valid"},
		{name: "invalid", invalidSignature: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
			fixture.productionState.BeaconConfig().GloasForkEpoch = 0
			selfBid := fixture.block.BeaconBody.SignedExecutionPayloadBid
			ptc, err := fixture.productionState.GetPTC(fixture.productionState.Slot() - 1)
			require.NoError(t, err)
			require.NotEmpty(t, ptc)
			require.Equal(t, uint64(0), ptc[0])
			attestation := &cltypes.PayloadAttestation{
				AggregationBits: solid.NewBitVector(int(fixture.productionState.BeaconConfig().PtcSize)),
				Data: &cltypes.PayloadAttestationData{
					BeaconBlockRoot: fixture.block.ParentRoot,
					Slot:            fixture.productionState.Slot() - 1,
					PayloadPresent:  true,
				},
			}
			require.NoError(t, attestation.AggregationBits.SetBitAt(0, true))
			domain, err := fixture.productionState.GetDomain(
				fixture.productionState.BeaconConfig().DomainPtcAttester,
				state.GetEpochAtSlot(fixture.productionState.BeaconConfig(), attestation.Data.Slot),
			)
			require.NoError(t, err)
			signingRoot, err := fork.ComputeSigningRoot(attestation.Data, domain)
			require.NoError(t, err)
			validatorKey := fixture.builderKey
			signingKey := validatorKey
			if test.invalidSignature {
				signingKey, err = bls.GenerateKey()
				require.NoError(t, err)
			}
			copy(attestation.Signature[:], signingKey.Sign(signingRoot[:]).Bytes())
			fixture.block.BeaconBody.PayloadAttestations.Append(attestation)

			handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
			handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)

			selectedState, _, err := handler.processProducedBlock(fixture.productionState, fixture.block)
			storedBid, found := handler.epbsPool.GetHighestBid(fixture.bidKey)
			require.True(t, found)
			require.Same(t, fixture.externalBid, storedBid)
			if !test.invalidSignature {
				require.NoError(t, err)
				require.NotSame(t, fixture.productionState, selectedState)
				require.Same(t, fixture.externalBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
				return
			}
			require.ErrorContains(t, err, "(bid evicted: false): block signature validation failed")
			require.NotErrorIs(t, err, machine.ErrInvalidExecutionPayloadBid)
			require.Same(t, fixture.productionState, selectedState)
			require.Same(t, selfBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
		})
	}
}

func TestProcessProducedBlockSelectsExternalBidWithoutLegacyBuilderBoost(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
	originalRoot, err := fixture.productionState.HashSSZ()
	require.NoError(t, err)
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
	handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)

	selectedState, blockMachine, err := handler.processProducedBlock(fixture.productionState, fixture.block)

	require.NoError(t, err)
	require.NotSame(t, fixture.productionState, selectedState)
	require.NotNil(t, blockMachine.BlockRewardsCollector)
	require.Same(t, fixture.externalBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
	require.Equal(t, "3000000000", fixture.block.ExecutionValue.String())
	require.Nil(t, fixture.block.Blobs)
	require.Nil(t, fixture.block.KzgProofs)
	afterRoot, err := fixture.productionState.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, originalRoot, afterRoot)
	require.Equal(t, fixture.externalBid.Message.BlockHash, selectedState.GetLatestExecutionPayloadBid().BlockHash)
}

func TestProcessProducedBlockSelectsHezeExternalBid(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{
		version: clparams.HezeVersion,
	})
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
	handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)

	_, _, err := handler.processProducedBlock(fixture.productionState, fixture.block)

	require.NoError(t, err)
	require.Same(t, fixture.externalBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
}

// newGloasProductionHandler returns a handler that produces a block on the fixture's head: the
// execution engine builds `builds` payloads worth localValueWei each.
func newGloasProductionHandler(t *testing.T, fixture *gloasBidSelectionFixture, builds int, localValueWei *big.Int) (*ApiHandler, *forkchoice_mock.ForkChoiceStorageMock) {
	t.Helper()
	_, _, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	handler.beaconChainCfg = fixture.block.Cfg
	startBuilderHandoffWindow(handler, fixture.block.Slot)
	forkEpoch := state.Epoch(fixture.productionState)
	handler.beaconChainCfg.AltairForkEpoch = forkEpoch
	handler.beaconChainCfg.BellatrixForkEpoch = forkEpoch
	handler.beaconChainCfg.CapellaForkEpoch = forkEpoch
	handler.beaconChainCfg.DenebForkEpoch = forkEpoch
	handler.beaconChainCfg.ElectraForkEpoch = forkEpoch
	handler.beaconChainCfg.FuluForkEpoch = forkEpoch
	handler.beaconChainCfg.GloasForkEpoch = forkEpoch
	version := fixture.productionState.Version()
	if version >= clparams.HezeVersion {
		handler.beaconChainCfg.HezeForkEpoch = forkEpoch
		parentBid := *fixture.productionState.GetLatestExecutionPayloadBid()
		heze, err := cltypes.NewExecutionRequestsWithVersion(handler.beaconChainCfg, version).HashSSZ()
		require.NoError(t, err)
		parentBid.ExecutionRequestsRoot = heze
		fixture.productionState.SetLatestExecutionPayloadBid(&parentBid)
	}
	handler.beaconChainCfg.InitializeForkSchedule()
	headState, err := fixture.productionState.Copy()
	require.NoError(t, err)
	require.NoError(t, headState.SetSlot(fixture.block.Slot-1))
	headStateRoot, err := headState.HashSSZ()
	require.NoError(t, err)
	headHeader := headState.LatestBlockHeader()
	headHeader.Root = common.Hash(headStateRoot)
	headState.SetLatestBlockHeader(&headHeader)
	headRootRaw, err := headHeader.HashSSZ()
	require.NoError(t, err)
	headRoot := common.Hash(headRootRaw)
	fixture.externalBid.Message.ParentBlockRoot = headRoot
	fixture.bidKey.ParentBlockRoot = headRoot
	domain, err := headState.GetDomain(handler.beaconChainCfg.DomainBeaconBuilder, state.Epoch(headState))
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(fixture.externalBid.Message, domain)
	require.NoError(t, err)
	copy(fixture.externalBid.Signature[:], fixture.builderKey.Sign(signingRoot[:]).Bytes())
	syncedData := synced_data.NewSyncedDataManager(handler.beaconChainCfg, true)
	require.NoError(t, syncedData.OnHeadStateWithBlockRoot(headState, headRoot))
	handler.syncedData = syncedData
	forkchoiceStore.HeadVal = headRoot
	forkchoiceStore.HeadSlotVal = headState.Slot()
	handler.epbsPool = pool.NewEpbsPool()
	syncPool := sync_pool_mock.NewMockSyncContributionPool(gomock.NewController(t))
	syncPool.EXPECT().GetSyncAggregate(gomock.Any(), gomock.Any()).
		Return(cltypes.NewSyncAggregateWithSize(int(handler.beaconChainCfg.SyncCommitteeSize/8)), nil).
		Times(builds)
	handler.syncMessagePool = syncPool

	payload := cltypes.NewEth1Block(version, handler.beaconChainCfg)
	payload.ParentHash = fixture.externalBid.Message.ParentBlockHash
	payload.BlockHash = common.Hash{0x66}
	payload.PrevRandao = fixture.externalBid.Message.PrevRandao
	payload.FeeRecipient = common.Address{0x77}
	payload.GasLimit = 30_000_000
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
	payload.SlotNumber = fixture.block.Slot

	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), version).
		Return([]byte{1}, nil).
		Times(builds)
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, version).
		Return(payload, &engine_types.BlobsBundle{}, nil, localValueWei, nil).
		Times(builds)
	handler.engine = engine
	handler.elClientVersion.Store(elClientVersionUnavailable) // avoid mocking GetClientVersionV1
	return handler, forkchoiceStore
}

func TestPostEthV4ValidatorBlockKeepsSelfBuildEnvelopeByBlockRoot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{slotOffset: 1})
		handler, _ := newGloasProductionHandler(t, &fixture, 2, big.NewInt(1))

		produce := func() *cltypes.BeaconBlock {
			request := postV4BlockRequest(t.Context(), fixture.block.Slot, false, "&graffiti=0x01", v4RequestBody(0, 100))
			response, err := handler.PostEthV4ValidatorBlock(httptest.NewRecorder(), request)
			require.NoError(t, err)
			producedBlock, ok := response.Data.(*cltypes.BeaconBlock)
			require.True(t, ok)
			return producedBlock
		}

		selfBuiltBlock := produce()
		require.Equal(t, uint64(clparams.BuilderIndexSelfBuild), selfBuiltBlock.Body.SignedExecutionPayloadBid.Message.BuilderIndex)
		// Exercises the graffiti wiring end-to-end (graffitiFromHex, requestGraffiti,
		// combinedGraffiti), not just those functions directly: the request's graffiti=0x01
		// combines with the (EL-unavailable) consensus-only identification segment.
		clCommit := graffitiCommitPrefix(dbversion.GitCommit)
		require.Equal(t, graffitiFromString(caplinClientCode+clCommit+" \x01"), selfBuiltBlock.Body.Graffiti)
		selfBuiltRoot, err := selfBuiltBlock.HashSSZ()
		require.NoError(t, err)
		key := selfBuildEnvelopeKey{Slot: fixture.block.Slot, BeaconBlockRoot: common.Hash(selfBuiltRoot)}
		_, found := handler.selfBuildEnvelopes.Get(key)
		require.True(t, found)

		handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)
		externalBlock := produce()
		require.Equal(t, fixture.externalBid.Message.BuilderIndex, externalBlock.Body.SignedExecutionPayloadBid.Message.BuilderIndex)
		_, found = handler.selfBuildEnvelopes.Get(key)
		require.True(t, found)
	})
}

// produceAcrossAHeadChange runs PostEthV4ValidatorBlock while the head changes during the wait for
// the parked envelope of the old head. The new head's state is published only if publish is set,
// and the request is cancelled while production waits for that state if cancel is set.
func produceAcrossAHeadChange(t *testing.T, publish, cancel bool) (*beaconhttp.BeaconResponse, error, common.Hash) {
	t.Helper()
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{slotOffset: 1})
	_, _, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	handler.beaconChainCfg = fixture.block.Cfg
	forkEpoch := state.Epoch(fixture.productionState)
	handler.beaconChainCfg.AltairForkEpoch = forkEpoch
	handler.beaconChainCfg.BellatrixForkEpoch = forkEpoch
	handler.beaconChainCfg.CapellaForkEpoch = forkEpoch
	handler.beaconChainCfg.DenebForkEpoch = forkEpoch
	handler.beaconChainCfg.ElectraForkEpoch = forkEpoch
	handler.beaconChainCfg.FuluForkEpoch = forkEpoch
	handler.beaconChainCfg.GloasForkEpoch = forkEpoch
	handler.beaconChainCfg.InitializeForkSchedule()
	startBuilderHandoffWindow(handler, fixture.block.Slot)
	sinceCutoff := proposalWaitCutoff(time.Unix(0, 0), handler.beaconChainCfg, clparams.GloasVersion).Sub(time.Unix(0, 0))
	handler.ethClock = slotTimeClock{EthereumClock: handler.ethClock, slotStart: time.Now().Add(time.Second - sinceCutoff)}

	// headState returns the parent state at the slot before the block, under a header made
	// distinct by bodyRoot, and that header's root.
	headState := func(bodyRoot common.Hash) (*state.CachingBeaconState, common.Hash) {
		s, err := fixture.productionState.Copy()
		require.NoError(t, err)
		require.NoError(t, s.SetSlot(fixture.block.Slot-1))
		stateRoot, err := s.HashSSZ()
		require.NoError(t, err)
		header := s.LatestBlockHeader()
		header.Slot = fixture.block.Slot - 1
		header.Root = common.Hash(stateRoot)
		header.BodyRoot = bodyRoot
		s.SetLatestBlockHeader(&header)
		root, err := header.HashSSZ()
		require.NoError(t, err)
		return s, common.Hash(root)
	}
	oldState, oldRoot := headState(common.Hash{0x0a})
	newState, newRoot := headState(common.Hash{0x0b})
	require.NotEqual(t, oldRoot, newRoot)
	syncedData := synced_data.NewSyncedDataManager(handler.beaconChainCfg, true)
	require.NoError(t, syncedData.OnHeadStateWithBlockRoot(oldState, oldRoot))
	handler.syncedData = syncedData

	// The old head is EMPTY with a parked envelope. The first retry moves the fork-choice head,
	// and the new head's state is published a little later.
	var headChanged atomic.Bool
	forkchoiceStore.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
		if headChanged.Load() {
			return forkchoice.ForkChoiceNode{Root: newRoot, PayloadStatus: cltypes.PayloadStatusEmpty}, newState.Slot(), nil
		}
		return forkchoice.ForkChoiceNode{Root: oldRoot, PayloadStatus: cltypes.PayloadStatusEmpty}, oldState.Slot(), nil
	}
	forkchoiceStore.PendingEnvelopeRoots = map[common.Hash]struct{}{oldRoot: {}}
	published := make(chan error, 1)
	requestCtx, cancelRequest := context.WithCancel(t.Context())
	defer cancelRequest()
	forkchoiceStore.RetryPendingEnvelopeFunc = func(context.Context, common.Hash) time.Time {
		if !headChanged.Swap(true) {
			go func() {
				time.Sleep(3 * proposalWaitPollInterval) // after the wait has seen the head change
				if cancel {
					cancelRequest()
				}
				if publish {
					published <- syncedData.OnHeadStateWithBlockRoot(newState, newRoot)
				}
			}()
		}
		return time.Now().Add(time.Second)
	}

	builds := 0
	if publish {
		builds = 1
	}
	handler.epbsPool = pool.NewEpbsPool()
	syncPool := sync_pool_mock.NewMockSyncContributionPool(gomock.NewController(t))
	syncPool.EXPECT().GetSyncAggregate(gomock.Any(), gomock.Any()).
		Return(cltypes.NewSyncAggregateWithSize(int(handler.beaconChainCfg.SyncCommitteeSize/8)), nil).
		Times(builds)
	handler.syncMessagePool = syncPool
	payload := cltypes.NewEth1Block(clparams.GloasVersion, handler.beaconChainCfg)
	payload.ParentHash = newState.GetLatestBlockHash()
	payload.BlockHash = common.Hash{0x66}
	payload.PrevRandao = fixture.externalBid.Message.PrevRandao
	payload.FeeRecipient = common.Address{0x77}
	payload.GasLimit = 30_000_000
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
	payload.SlotNumber = fixture.block.Slot
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), clparams.GloasVersion).
		Return([]byte{1}, nil).
		Times(builds)
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.GloasVersion).
		Return(payload, &engine_types.BlobsBundle{}, nil, big.NewInt(1), nil).
		Times(builds)
	handler.engine = engine
	handler.elClientVersion.Store(elClientVersionUnavailable) // avoid mocking GetClientVersionV1

	request := postV4BlockRequest(requestCtx, fixture.block.Slot, false, "", v4RequestBody(0, 100))
	response, err := handler.PostEthV4ValidatorBlock(httptest.NewRecorder(), request)
	require.True(t, headChanged.Load(), "production waited for the parked envelope")
	if publish {
		require.NoError(t, <-published)
	}
	return response, err, newRoot
}

// The head changes while production waits for the parked envelope of the old head: production is
// retried once the new head's state is published, and the block builds on the new head.
func TestGetEthV3ValidatorBlockRetriesOnTheNewHeadAfterAHeadChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureAllProductionLogs(t)
		response, err, newRoot := produceAcrossAHeadChange(t, true, false)
		require.NoError(t, err)
		producedBlock, ok := response.Data.(*cltypes.BeaconBlock)
		require.True(t, ok)
		require.Equal(t, newRoot, producedBlock.ParentRoot)
		require.Equal(t, 1, strings.Count(logs(), "retrying on the new head"))
		require.Zero(t, headChangeWarnings(logs()))
	})
}

func headChangeWarnings(logs string) int {
	warnings := 0
	for line := range strings.SplitSeq(logs, "\n") {
		if strings.Contains(line, "lvl=warn") && strings.Contains(line, "fork choice head changed") {
			warnings++
		}
	}
	return warnings
}

// A retry that gives up returns the head change and records it once at warning level, so a missed
// proposal is visible above Info.
func TestGetEthV3ValidatorBlockWarnsOnceWhenTheRetryGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureAllProductionLogs(t)
		_, err, _ := produceAcrossAHeadChange(t, false, false)
		require.ErrorIs(t, err, errForkChoiceHeadChanged)
		require.Equal(t, 1, headChangeWarnings(logs()))
		require.NotContains(t, logs(), "retrying on the new head")
	})
}

// A request cancelled while production waits for the new head's state is not retried and leaves no
// record of the head change.
func TestGetEthV3ValidatorBlockStaysQuietWhenCancelledDuringTheRetryWait(t *testing.T) {
	logs := captureAllProductionLogs(t)
	_, err, _ := produceAcrossAHeadChange(t, false, true)
	require.ErrorIs(t, err, errForkChoiceHeadChanged)
	require.Zero(t, headChangeWarnings(logs()))
	require.NotContains(t, logs(), "retrying on the new head")
}

func TestSelfBuildEnvelopeCacheSeparatesBlockRoots(t *testing.T) {
	cache, err := lru.New[selfBuildEnvelopeKey, *cltypes.ExecutionPayloadEnvelope]("testSelfBuildEnvelopes", 4)
	require.NoError(t, err)
	handler := &ApiHandler{selfBuildEnvelopes: cache}
	slot := uint64(1)
	firstRoot := common.Hash{0x01}
	secondRoot := common.Hash{0x02}
	first := &cltypes.ExecutionPayloadEnvelope{
		BuilderIndex:    clparams.BuilderIndexSelfBuild,
		BeaconBlockRoot: firstRoot,
	}
	second := &cltypes.ExecutionPayloadEnvelope{
		BuilderIndex:    clparams.BuilderIndexSelfBuild,
		BeaconBlockRoot: secondRoot,
	}
	handler.selfBuildEnvelopes.Add(selfBuildEnvelopeKey{Slot: slot, BeaconBlockRoot: firstRoot}, first)
	handler.selfBuildEnvelopes.Add(selfBuildEnvelopeKey{Slot: slot, BeaconBlockRoot: secondRoot}, second)

	gotFirst, firstFound := handler.selfBuildEnvelopes.Get(selfBuildEnvelopeKey{Slot: slot, BeaconBlockRoot: firstRoot})
	gotSecond, secondFound := handler.selfBuildEnvelopes.Get(selfBuildEnvelopeKey{Slot: slot, BeaconBlockRoot: secondRoot})
	require.True(t, firstFound)
	require.True(t, secondFound)
	require.Same(t, first, gotFirst)
	require.Same(t, second, gotSecond)
}

func TestProcessProducedBlockTreatsNilExecutionValueAsZero(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
	fixture.block.ExecutionValue = nil
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
	handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)

	_, _, err := handler.processProducedBlock(fixture.productionState, fixture.block)

	require.NoError(t, err)
	require.Same(t, fixture.externalBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
	require.Equal(t, "3000000000", fixture.block.GetExecutionValue().String())
}

func TestProcessProducedBlockRejectsBlindedGloasBlock(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
	block := &cltypes.BlindOrExecutionBeaconBlock{
		BlindedBeaconBody: cltypes.NewBlindedBeaconBody(fixture.block.Cfg, clparams.GloasVersion),
		Cfg:               fixture.block.Cfg,
	}
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}

	_, _, err := handler.processProducedBlock(fixture.productionState, block)

	require.ErrorContains(t, err, "cannot process blinded Gloas block")
}

func TestProcessProducedBlockRejectsNilBlock(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}

	_, _, err := handler.processProducedBlock(fixture.productionState, nil)

	require.ErrorContains(t, err, "cannot process nil block")
}

func TestProcessProducedBlockRejectsBlockWithoutBody(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{})
	handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
	block := &cltypes.BlindOrExecutionBeaconBlock{Cfg: fixture.block.Cfg}
	processed := false
	processBlock := func(
		_ *state.CachingBeaconState,
		_ *cltypes.BlindOrExecutionBeaconBlock,
	) (*eth2.Impl, error) {
		processed = true
		return &eth2.Impl{}, nil
	}

	_, _, err := handler.processProducedBlockWithProcessor(
		fixture.productionState,
		block,
		processBlock,
	)

	require.ErrorContains(t, err, "cannot process block without body")
	require.False(t, processed)
}

func TestProcessProducedBlockRejectsInvalidExternalBidGuards(t *testing.T) {
	tests := []struct {
		name    string
		options gloasBidSelectionOptions
	}{
		{
			name: "randao mismatch",
			options: gloasBidSelectionOptions{mutateBid: func(bid *cltypes.ExecutionPayloadBid) {
				bid.PrevRandao[0] ^= 0xff
			}},
		},
		{
			name: "builder version mismatch",
			options: gloasBidSelectionOptions{mutateBuilder: func(builder *cltypes.Builder) {
				builder.Version++
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newGloasBidSelectionFixture(t, test.options)
			selfBid := fixture.block.BeaconBody.SignedExecutionPayloadBid
			handler := &ApiHandler{epbsPool: pool.NewEpbsPool()}
			handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)

			_, _, err := handler.processProducedBlock(fixture.productionState, fixture.block)

			require.NoError(t, err)
			require.Same(t, selfBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
			_, found := handler.epbsPool.GetHighestBid(fixture.bidKey)
			require.False(t, found)
		})
	}
}

func TestConsensusBlockValueUsesWeiWithoutOverflow(t *testing.T) {
	rewards := &eth2.BlockRewardsCollector{
		Attestations:      ^uint64(0),
		AttesterSlashings: 2,
		ProposerSlashings: 3,
		SyncAggregate:     4,
	}
	wantGwei := new(big.Int).Add(new(big.Int).SetUint64(^uint64(0)), big.NewInt(9))
	wantWei := gweiToWei(wantGwei)

	require.Equal(t, wantWei, consensusBlockValueWei(rewards))
}

type gloasBidSelectionOptions struct {
	version       clparams.StateVersion
	exitBuilder   bool
	slotOffset    uint64
	mutateBuilder func(*cltypes.Builder)
	mutateBid     func(*cltypes.ExecutionPayloadBid)
}

type gloasBidSelectionFixture struct {
	productionState *state.CachingBeaconState
	block           *cltypes.BlindOrExecutionBeaconBlock
	externalBid     *cltypes.SignedExecutionPayloadBid
	bidKey          pool.HighestBidKey
	builderKey      *bls.PrivateKey
}

func newGloasBidSelectionFixture(t *testing.T, options gloasBidSelectionOptions) gloasBidSelectionFixture {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	cfg.PayloadBuilderVersion = 7
	version := max(options.version, clparams.GloasVersion)
	productionState := state.New(&cfg)
	productionState.SetVersion(version)
	slot := cfg.SlotsPerEpoch + options.slotOffset
	require.NoError(t, productionState.SetSlot(slot))
	productionState.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 1})
	productionState.SetGenesisValidatorsRoot(common.Hash{0x91})
	productionState.SetFork(&cltypes.Fork{
		PreviousVersion: utils.Uint32ToBytes4(uint32(cfg.FuluForkVersion)),
		CurrentVersion:  utils.Uint32ToBytes4(uint32(cfg.GetForkVersionByVersion(version))),
		Epoch:           state.Epoch(productionState),
	})
	require.NoError(t, productionState.SetRandaoMixAt(
		int(state.Epoch(productionState)%cfg.EpochsPerHistoricalVector),
		common.Hash{0xa1},
	))

	privateKey, err := bls.GenerateKey()
	require.NoError(t, err)
	pubkey := common.Bytes48(bls.CompressPublicKey(privateKey.PublicKey()))
	require.NoError(t, productionState.AddValidator(solid.NewValidatorFromParameters(
		pubkey,
		common.Hash{},
		cfg.MaxEffectiveBalance,
		false,
		0,
		0,
		cfg.FarFutureEpoch,
		cfg.FarFutureEpoch,
	), cfg.MaxEffectiveBalance))
	committee := make([]common.Bytes48, int(cfg.SyncCommitteeSize))
	for i := range committee {
		committee[i] = pubkey
	}
	require.NoError(t, productionState.SetCurrentSyncCommittee(
		solid.NewSyncCommitteeFromParameters(committee, pubkey),
	))

	executionAddress := common.Address{0x42}
	builders := solid.NewStaticListSSZ[*cltypes.Builder](int(cfg.BuilderRegistryLimit), new(cltypes.Builder).EncodingSizeSSZ())
	payloadBuilder := &cltypes.Builder{
		Pubkey:            pubkey,
		Version:           cfg.PayloadBuilderVersion,
		ExecutionAddress:  executionAddress,
		Balance:           cfg.MinDepositAmount + 100,
		DepositEpoch:      0,
		WithdrawableEpoch: cfg.FarFutureEpoch,
	}
	if options.mutateBuilder != nil {
		options.mutateBuilder(payloadBuilder)
	}
	builders.Append(payloadBuilder)
	productionState.SetBuilders(builders)

	parentHeader := productionState.LatestBlockHeader()
	parentRootRaw, err := (&parentHeader).HashSSZ()
	require.NoError(t, err)
	parentRoot := common.Hash(parentRootRaw)
	parentHash := common.Hash{0x22}
	require.NoError(t, productionState.SetBlockRootAt(int((slot-1)%cfg.SlotsPerHistoricalRoot), parentRoot))
	parentRequests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.GloasVersion)
	if options.exitBuilder {
		parentRequests.BuilderExits.Append(&solid.BuilderExitRequest{
			SourceAddress: executionAddress,
			PubKey:        pubkey,
		})
	}
	parentRequestsRoot, err := parentRequests.HashSSZ()
	require.NoError(t, err)
	productionState.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
		BlockHash:             parentHash,
		Slot:                  slot - 1,
		ExecutionRequestsRoot: parentRequestsRoot,
	})
	productionState.SetLatestBlockHash(parentHash)

	commitments := solid.NewStaticProgressiveListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48)
	commitments.Append(&cltypes.KZGCommitment{0x33})
	externalBid := &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
		ParentBlockHash:    parentHash,
		ParentBlockRoot:    parentRoot,
		BlockHash:          common.Hash{0x44},
		PrevRandao:         productionState.GetRandaoMixes(state.Epoch(productionState)),
		FeeRecipient:       common.Address{0x55},
		BuilderIndex:       0,
		Slot:               slot,
		Value:              3,
		BlobKzgCommitments: *commitments,
	}}
	if options.mutateBid != nil {
		options.mutateBid(externalBid.Message)
	}
	domain, err := productionState.GetDomain(cfg.DomainBeaconBuilder, state.Epoch(productionState))
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(externalBid.Message, domain)
	require.NoError(t, err)
	copy(externalBid.Signature[:], privateKey.Sign(signingRoot[:]).Bytes())

	selfCommitments := solid.NewStaticProgressiveListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48)
	body := cltypes.NewBeaconBody(&cfg, version)
	body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{
			ParentBlockHash:    parentHash,
			ParentBlockRoot:    parentRoot,
			BlockHash:          common.Hash{0x66},
			PrevRandao:         productionState.GetRandaoMixes(state.Epoch(productionState)),
			BuilderIndex:       clparams.BuilderIndexSelfBuild,
			Slot:               slot,
			BlobKzgCommitments: *selfCommitments,
		},
		Signature: common.Bytes96(bls.InfiniteSignature),
	}
	body.ParentExecutionRequests = parentRequests

	block := &cltypes.BlindOrExecutionBeaconBlock{
		Slot:           slot,
		ProposerIndex:  0,
		ParentRoot:     parentRoot,
		BeaconBody:     body,
		Blobs:          []*cltypes.Blob{{0x77}},
		KzgProofs:      []common.Bytes48{{0x88}},
		ExecutionValue: gweiToWei(big.NewInt(1)),
		Cfg:            &cfg,
	}
	return gloasBidSelectionFixture{
		productionState: productionState,
		block:           block,
		externalBid:     externalBid,
		builderKey:      privateKey,
		bidKey: pool.HighestBidKey{
			Slot:            slot,
			ParentBlockHash: parentHash,
			ParentBlockRoot: parentRoot,
		},
	}
}

func TestSetupHeaderResponsePreservesLargeExecutionValue(t *testing.T) {
	h := &ApiHandler{}
	rr := httptest.NewRecorder()
	valueWei := gweiToWei(new(big.Int).SetUint64(^uint64(0)))

	h.setupHeaderReponseForBlockProduction(rr, clparams.GloasVersion, false, true, valueWei, new(big.Int))

	require.Equal(t, valueWei.String(), rr.Header().Get("Eth-Execution-Payload-Value"))
}

func TestProduceBlockPreservesLargeExecutionValue(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, _, _, _, postState, h, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	h.routerCfg.Builder = false
	payload := cltypes.NewEth1Block(clparams.ElectraVersion, h.beaconChainCfg)
	payload.Transactions = &solid.TransactionsSSZ{}
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(h.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
	valueWei := new(big.Int).Add(new(big.Int).SetUint64(^uint64(0)), big.NewInt(1))
	wantValueWei := valueWei.String()

	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return([]byte{1, 2, 3, 4, 5, 6, 7, 8}, nil).AnyTimes()
	engine.EXPECT().GetAssembledBlock(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(payload, &engine_types.BlobsBundle{}, nil, valueWei, nil).AnyTimes()
	engine.EXPECT().SupportInsertion().Return(true).AnyTimes()
	h.engine = engine

	block, err := h.produceBlock(t.Context(), 1, postState.Slot(), common.Hash{0x41}, postState,
		postState.Slot()+1, common.Bytes96{}, common.Hash{})

	require.NoError(t, err)
	require.Equal(t, wantValueWei, block.ExecutionValue.String())
}

func TestProduceBlockUsesLocalPayloadWithoutBuilderClient(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, _, _, _, postState, h, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	require.True(t, h.routerCfg.Builder)
	require.Nil(t, h.builderClient)
	payload := cltypes.NewEth1Block(clparams.ElectraVersion, h.beaconChainCfg)
	payload.Transactions = &solid.TransactionsSSZ{}
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(h.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
	valueWei := big.NewInt(1)

	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return([]byte{1, 2, 3, 4, 5, 6, 7, 8}, nil).AnyTimes()
	engine.EXPECT().GetAssembledBlock(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(payload, &engine_types.BlobsBundle{}, nil, valueWei, nil).AnyTimes()
	engine.EXPECT().SupportInsertion().Return(true).AnyTimes()
	h.engine = engine

	block, err := h.produceBlock(t.Context(), 1, postState.Slot(), common.Hash{0x41}, postState,
		postState.Slot()+1, common.Bytes96{}, common.Hash{})

	require.NoError(t, err)
	require.False(t, block.IsBlinded())
	require.Equal(t, valueWei, block.ExecutionValue)
}

func TestBroadcastExternalGloasBidDoesNotRequireLocalBlobBundles(t *testing.T) {
	logs := captureAllProductionLogs(t)
	_, _, _, _, _, h, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	forkchoiceStore.OnTickFn = func(uint64) {}
	h.indiciesDB = updateFailingDB{RwDB: h.indiciesDB, err: errors.New("stop after persistence")}
	block := cltypes.NewSignedBeaconBlock(h.beaconChainCfg, clparams.GloasVersion)
	bid := block.Block.Body.GetSignedExecutionPayloadBid()
	require.NotNil(t, bid)
	require.NotNil(t, bid.Message)
	bid.Message.BuilderIndex = 1
	bid.Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{0x01})

	err := h.broadcastBlock(t.Context(), block, BlockPublishingValidationGossip)
	require.ErrorContains(t, err, "stop after persistence")
	require.Contains(t, logs(), "blobSidecars=0")
	require.Contains(t, logs(), "columnSidecars=0")
}

func TestSetupHeaderResponsePreservesExecutionValueAboveUint64(t *testing.T) {
	h := &ApiHandler{}
	rr := httptest.NewRecorder()
	value := new(big.Int).Lsh(big.NewInt(1), 80)
	h.setupHeaderReponseForBlockProduction(rr, clparams.GloasVersion, false, false, value, new(big.Int))
	require.Equal(t, value.String(), rr.Header().Get("Eth-Execution-Payload-Value"))
}

func TestBroadcastGloasBuilderBlockDoesNotRequireEnvelopeBlobsYet(t *testing.T) {
	commitments := solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48)
	commitment := cltypes.KZGCommitment{1}
	commitments.Append(&commitment)
	columns, pending, err := collectPublishedPayloadData(commitments, true, func(common.Bytes48) (BlobBundle, bool) {
		return BlobBundle{}, false
	})
	require.NoError(t, err)
	require.True(t, pending)
	require.Empty(t, columns)
	_, _, err = collectPublishedPayloadData(commitments, false, func(common.Bytes48) (BlobBundle, bool) {
		return BlobBundle{}, false
	})
	require.Error(t, err)
}

// TestCaplinBlockProductionWithWithdrawalRequest tests Caplin's produceBeaconBody
// against a real Erigon execution layer. A withdrawal request transaction is
// submitted to the EIP-7002 system contract, and then Caplin's actual block
// production code builds the beacon body — calling ForkChoiceUpdate,
// GetAssembledBlock, and decoding the execution requests. This is the code path
// that was broken in issue #14319 and fixed in PR #14326.
func TestCaplinBlockProductionWithWithdrawalRequest(t *testing.T) {
	ctx := context.Background()

	// --- Set up real execution layer ---

	m := execmoduletester.New(t, execmoduletester.WithTxPool(), execmoduletester.WithChainConfig(chain.AllProtocolChanges))

	// Insert 1 initial block so we have a chain head.
	chainPack, err := m.GenerateChain(1, func(i int, gen *blockgen.BlockGen) {
		tx, err := types.SignTx(
			types.NewTransaction(gen.TxNonce(m.Address), common.Address{1}, uint256.NewInt(10_000), params.TxGas, uint256.NewInt(m.Genesis.BaseFee().Uint64()), nil),
			*types.LatestSignerForChainID(m.ChainConfig.ChainID), m.Key,
		)
		require.NoError(t, err)
		gen.AddTx(tx)
	})
	require.NoError(t, err)
	err = m.InsertChain(chainPack)
	require.NoError(t, err)

	// Submit a withdrawal request transaction (EIP-7002).
	var pubkey [48]byte
	for i := range pubkey {
		pubkey[i] = 0x01
	}
	var calldata []byte
	calldata = append(calldata, pubkey[:]...)
	calldata = append(calldata, make([]byte, 8)...) // amount=0 → full exit

	baseFee := chainPack.TopBlock.BaseFee().Uint64()
	withdrawalAddr := params.WithdrawalRequestAddress.Value()
	withdrawalTx, err := types.SignTx(
		&types.LegacyTx{
			CommonTx: types.CommonTx{
				Nonce:    1,
				GasLimit: 1_000_000,
				To:       &withdrawalAddr,
				Value:    *uint256.NewInt(500_000_000_000_000_000), // 0.5 ETH
				Data:     calldata,
			},
			GasPrice: *uint256.NewInt(baseFee),
		},
		*types.LatestSignerForChainID(m.ChainConfig.ChainID),
		m.Key,
	)
	require.NoError(t, err)

	var txBuf bytes.Buffer
	err = withdrawalTx.EncodeRLP(&txBuf)
	require.NoError(t, err)
	addResp, err := m.TxPoolGrpcServer.Add(ctx, &txpoolproto.AddRequest{RlpTxs: [][]byte{txBuf.Bytes()}})
	require.NoError(t, err)
	require.Equal(t, "success", addResp.Errors[0])

	// --- Wire real EL into Caplin's ApiHandler ---

	chainRW := chainreader.NewChainReaderEth1(
		m.ChainConfig,
		m.ExecModule,
		time.Hour,
	)
	engine, err := execution_client.NewExecutionClientDirect(chainRW, nil)
	require.NoError(t, err)

	// Set up handler with Electra test data (provides validator set, RANDAO, etc.)
	// and our real execution engine.
	_, blocks, _, _, postState, h, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	h.engine = engine

	// Patch the beacon state's execution payload header to point at the real
	// EL chain head — this is how produceBeaconBody knows what hash to send
	// in ForkChoiceUpdate.
	elHead := chainPack.TopBlock.Header()
	elHeader := cltypes.NewEth1Header(clparams.ElectraVersion)
	elHeader.BlockHash = elHead.Hash()
	elHeader.BlockNumber = elHead.Number.Uint64()
	elHeader.Time = elHead.Time
	elHeader.BaseFeePerGas = common.BigToHash(elHead.BaseFee.ToBig())
	postState.SetLatestExecutionPayloadHeader(elHeader)

	// Make GetEth1Hash return the EL head hash for any checkpoint root —
	// produceBeaconBody falls back to head when the hash is zero, but we
	// set it explicitly for clarity.
	elHeadHash := elHead.Hash()
	fcu.Eth1Hashes[postState.FinalizedCheckpoint().Root] = elHeadHash
	fcu.Eth1Hashes[postState.CurrentJustifiedCheckpoint().Root] = elHeadHash

	// --- Call Caplin's actual block production ---

	baseBlock := blocks[len(blocks)-1].Block
	targetSlot := baseBlock.Slot + 1
	baseBlockRoot, err := baseBlock.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = baseBlockRoot
	fcu.HeadPayloadStatusVal = cltypes.PayloadStatusFull
	require.NoError(t, m.WaitForTxPool(ctx, elHeadHash))

	beaconBody, execValue, err := h.produceBeaconBody(
		ctx, baseBlock.Slot, baseBlockRoot, postState, targetSlot,
		common.Bytes96{0xc0}, // infinity BLS signature (skip RANDAO verification)
		common.Hash{},
	)
	require.NoError(t, err)
	require.NotNil(t, beaconBody)
	require.Positive(t, execValue.Sign())

	// --- Verify execution requests were decoded by Caplin ---

	require.NotNil(t, beaconBody.ExecutionRequests,
		"ExecutionRequests must not be nil — this was the bug in issue #14319")
	require.Greater(t, beaconBody.ExecutionRequests.Withdrawals.Len(), 0,
		"expected at least 1 withdrawal request from the EL system contract")

	gotWithdrawal := beaconBody.ExecutionRequests.Withdrawals.Get(0)
	require.Equal(t, common.Bytes48(pubkey), gotWithdrawal.ValidatorPubKey,
		"withdrawal request pubkey should match what was submitted")
	require.Equal(t, uint64(0), gotWithdrawal.Amount,
		"withdrawal request amount should be 0 (full exit)")
}

// fcuSpy wraps an ExecutionEngine and captures the PayloadAttributes from
// the most recent ForkChoiceUpdate call.
type fcuSpy struct {
	execution_client.ExecutionEngine
	lastAttributes *engine_types.PayloadAttributes
}

func (s *fcuSpy) ForkChoiceUpdate(ctx context.Context, finalized, safe, head common.Hash, attributes *engine_types.PayloadAttributes, version clparams.StateVersion) ([]byte, error) {
	s.lastAttributes = attributes
	return s.ExecutionEngine.ForkChoiceUpdate(ctx, finalized, safe, head, attributes, version)
}

// TestCaplinBlockProductionGlamsterdamSlotNumber verifies that Caplin passes
// the slot number to the execution engine in PayloadAttributes when the
// Glamsterdam (Gloas) fork is active, per EIP-7843.
func TestCaplinBlockProductionGlamsterdamSlotNumber(t *testing.T) {
	ctx := context.Background()

	// --- Set up real execution layer with Amsterdam activated ---

	m := execmoduletester.New(t, execmoduletester.WithTxPool(), execmoduletester.WithChainConfig(chain.AllProtocolChanges))

	// Insert 1 initial block so we have a chain head.
	chainPack, err := m.GenerateChain(1, func(i int, gen *blockgen.BlockGen) {
		tx, err := types.SignTx(
			types.NewTransaction(gen.TxNonce(m.Address), common.Address{1}, uint256.NewInt(10_000), params.TxGas, uint256.NewInt(m.Genesis.BaseFee().Uint64()), nil),
			*types.LatestSignerForChainID(m.ChainConfig.ChainID), m.Key,
		)
		require.NoError(t, err)
		gen.AddTx(tx)
	})
	require.NoError(t, err)
	err = m.InsertChain(chainPack)
	require.NoError(t, err)

	// --- Wire real EL into Caplin's ApiHandler ---

	chainRW := chainreader.NewChainReaderEth1(
		m.ChainConfig,
		m.ExecModule,
		time.Hour,
	)
	engine, err := execution_client.NewExecutionClientDirect(chainRW, nil)
	require.NoError(t, err)

	// Wrap the real engine with a spy to capture PayloadAttributes.
	spy := &fcuSpy{ExecutionEngine: engine}

	// Set up handler with Electra test data (provides validator set, RANDAO,
	// etc.) and plug in our spy engine.
	_, blocks, _, _, postState, h, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	h.engine = spy

	// Activate Fulu and Gloas at epoch 1 (same as the other forks in the
	// Electra fixture setup) so GetCurrentStateVersion returns GloasVersion.
	h.beaconChainCfg.FuluForkEpoch = 1
	h.beaconChainCfg.GloasForkEpoch = 1
	h.beaconChainCfg.InitializeForkSchedule()

	// Patch the beacon state's execution payload header to point at the real
	// EL chain head.
	elHead := chainPack.TopBlock.Header()
	elHeader := cltypes.NewEth1Header(clparams.ElectraVersion)
	elHeader.BlockHash = elHead.Hash()
	elHeader.BlockNumber = elHead.Number.Uint64()
	elHeader.Time = elHead.Time
	elHeader.BaseFeePerGas = common.BigToHash(elHead.BaseFee.ToBig())
	postState.SetLatestExecutionPayloadHeader(elHeader)
	// GLOAS uses GetLatestBlockHash() instead of LatestExecutionPayloadHeader().BlockHash
	postState.SetLatestBlockHash(elHead.Hash())
	// The FULL parent path builds on the bid's payload hash, after applying its requests.
	postState.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
		BlockHash:       elHead.Hash(),
		ParentBlockHash: elHead.Hash(),
	})

	elHeadHash := elHead.Hash()
	fcu.Eth1Hashes[postState.FinalizedCheckpoint().Root] = elHeadHash
	fcu.Eth1Hashes[postState.CurrentJustifiedCheckpoint().Root] = elHeadHash

	// --- Call Caplin's actual block production ---

	baseBlock := blocks[len(blocks)-1].Block
	targetSlot := baseBlock.Slot + 1
	baseBlockRoot, err := baseBlock.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = baseBlockRoot
	fcu.HeadPayloadStatusVal = cltypes.PayloadStatusFull

	// A FULL parent needs its envelope's execution requests to compute withdrawals.
	fcu.SetEnvelope(baseBlockRoot, &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			ExecutionRequests: cltypes.NewExecutionRequestsWithVersion(h.beaconChainCfg, clparams.GloasVersion),
		},
	})

	beaconBody, _, err := h.produceBeaconBody(
		ctx, baseBlock.Slot, baseBlockRoot, postState, targetSlot,
		common.Bytes96{0xc0}, // infinity BLS signature (skip RANDAO verification)
		common.Hash{},
	)
	require.NoError(t, err)
	require.NotNil(t, beaconBody)

	// --- Verify the slot number was passed to the EL (EIP-7843) ---

	require.NotNil(t, spy.lastAttributes,
		"ForkChoiceUpdate should have been called with PayloadAttributes")
	require.NotNil(t, spy.lastAttributes.SlotNumber,
		"PayloadAttributes.SlotNumber must be set for Glamsterdam (EIP-7843)")
	require.Equal(t, hexutil.Uint64(targetSlot), *spy.lastAttributes.SlotNumber,
		"SlotNumber should equal the target slot")
}

// The block after the requested state can be gone after pruning while the canonical index still names it.
func TestExpectedWithdrawalsHistoricalBlockBodyPruned(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), true)
	delete(handler.blockReader.(*tests.MockBlockReader).U, blocks[1].Block.Slot)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		fmt.Sprintf("/eth/v1/builder/states/%d/expected_withdrawals", blocks[0].Block.Slot), http.NoBody)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "next block body not found")
}

// A block the fork choice still holds in memory serves the request before the DB has it.
func TestExpectedWithdrawalsReadsTheNextBlockFromForkChoice(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), true)
	delete(handler.blockReader.(*tests.MockBlockReader).U, blocks[1].Block.Slot)
	root, err := blocks[1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.Headers[root] = blocks[1].SignedBeaconBlockHeader().Header
	fcu.Blocks[root] = blocks[1]

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		fmt.Sprintf("/eth/v1/builder/states/%d/expected_withdrawals", blocks[0].Block.Slot), http.NoBody)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestExpectedWithdrawalsReadsTheRightSourcePerFork(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	a := &ApiHandler{beaconChainCfg: &cfg}

	capellaState := state.New(&cfg)
	capellaState.SetVersion(clparams.CapellaVersion)

	// Before Gloas the expectation is computed from the head state itself, and the list is present
	// even when empty: the execution layer rejects a nil one after Shanghai.
	withdrawals, err := a.expectedWithdrawals(capellaState, capellaState, 0)
	require.NoError(t, err)
	require.NotNil(t, withdrawals)
	require.Empty(t, withdrawals)

	gloasState := state.New(&cfg)
	gloasState.SetVersion(clparams.GloasVersion)

	// A Gloas head whose payload was revealed is read from the state copy carrying that payload,
	// not from the head state. Only that copy carries a pending builder withdrawal, so reading the
	// wrong one comes back empty rather than merely equal.
	withParentPayload := state.New(&cfg)
	withParentPayload.SetVersion(clparams.GloasVersion)
	pending := solid.NewDynamicListSSZ[*cltypes.BuilderPendingWithdrawal](int(cfg.MaxWithdrawalsPerPayload))
	pending.Append(&cltypes.BuilderPendingWithdrawal{FeeRecipient: common.Address{0xbb}, Amount: 12, BuilderIndex: 3})
	withParentPayload.SetBuilderPendingWithdrawals(pending)

	withdrawals, err = a.expectedWithdrawals(gloasState, withParentPayload, 0)
	require.NoError(t, err)
	require.Equal(t, []*types.Withdrawal{{
		Index:     0,
		Validator: hexutil.Uint64(state.ConvertBuilderIndexToValidatorIndex(3)),
		Address:   common.Address{0xbb},
		Amount:    12,
	}}, withdrawals)

	// An EMPTY Gloas head uses the expectation the state already cached rather than computing a
	// fresh one, so what it returns is whatever was cached.
	withdrawals, err = a.expectedWithdrawals(gloasState, nil, 0)
	require.NoError(t, err)
	require.Empty(t, withdrawals)

	cached := solid.NewDynamicListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload))
	cached.Append(&cltypes.Withdrawal{Index: 7, Validator: 8, Address: common.Address{0xaa}, Amount: 9})
	gloasState.SetPayloadExpectedWithdrawals(cached)
	withdrawals, err = a.expectedWithdrawals(gloasState, nil, 0)
	require.NoError(t, err)
	require.Equal(t, []*types.Withdrawal{
		{Index: 7, Validator: 8, Address: common.Address{0xaa}, Amount: 9},
	}, withdrawals)
}

func TestProduceBeaconBodyComputesWithdrawalsAtGloasTransition(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, _, _, _, postState, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	handler.beaconChainCfg.FuluForkEpoch = 0
	handler.beaconChainCfg.GloasForkEpoch = 1
	handler.beaconChainCfg.InitializeForkSchedule()
	copyUpgradedFixture(t, gloasPreparationState, postState)
	require.NoError(t, postState.SetSlot(handler.beaconChainCfg.SlotsPerEpoch))
	parentHeader := postState.LatestBlockHeader()
	parentHeader.Slot = handler.beaconChainCfg.SlotsPerEpoch - 1
	postState.SetLatestBlockHeader(&parentHeader)

	pending := solid.NewDynamicListSSZ[*cltypes.BuilderPendingWithdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload))
	pending.Append(&cltypes.BuilderPendingWithdrawal{FeeRecipient: common.Address{0xbb}, Amount: 12, BuilderIndex: 3})
	postState.SetBuilderPendingWithdrawals(pending)
	expected, err := state.GetExpectedWithdrawals(postState, 1)
	require.NoError(t, err)
	expectedWithdrawals := cltypes.ConvertConsensusWithdrawalsToExecutionWithdrawals(expected.Withdrawals)

	baseRoot := common.Hash{0x41}
	forkchoiceStore.HeadVal = baseRoot
	forkchoiceStore.HeadSlotVal = handler.beaconChainCfg.SlotsPerEpoch - 1
	forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty

	var gotWithdrawals []*types.Withdrawal
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), clparams.GloasVersion).
		DoAndReturn(func(_ context.Context, _, _, _ common.Hash, attrs *engine_types.PayloadAttributes, _ clparams.StateVersion) ([]byte, error) {
			gotWithdrawals = attrs.Withdrawals
			return nil, errors.New("stop after capturing payload attributes")
		})
	handler.engine = engine

	_, _, err = handler.produceBeaconBody(
		t.Context(), handler.beaconChainCfg.SlotsPerEpoch-1, baseRoot, postState,
		handler.beaconChainCfg.SlotsPerEpoch, common.Bytes96{0xc0}, common.Hash{},
	)
	require.ErrorContains(t, err, "stop after capturing payload attributes")
	require.Equal(t, expectedWithdrawals, gotWithdrawals)
}

func TestPayloadAttributesOmitFieldsTheChosenVersionCannotCarry(t *testing.T) {
	root := common.Hash{0xaa}
	withdrawals := []*types.Withdrawal{{Index: 1}}
	slotNumber := hexutil.Uint64(64)
	targetGasLimit := hexutil.Uint64(36_000_000)

	for _, tc := range []struct {
		version         clparams.StateVersion
		wantWithdrawals bool
		wantParentRoot  bool
		wantGloasFields bool
	}{
		{clparams.BellatrixVersion, false, false, false},
		{clparams.CapellaVersion, true, false, false},
		{clparams.DenebVersion, true, true, false},
		{clparams.FuluVersion, true, true, false},
		{clparams.GloasVersion, true, true, true},
	} {
		t.Run(tc.version.String(), func(t *testing.T) {
			attrs := payloadAttributes(tc.version, 1, common.Hash{0xbb}, common.Address{0xcc},
				withdrawals, &root, &slotNumber, &targetGasLimit)

			// A version that does not define a field must not have it populated: V1 carries no
			// withdrawals, V1 and V2 no parent beacon block root, and supplying one is rejected
			// rather than ignored.
			require.Equal(t, tc.wantWithdrawals, attrs.Withdrawals != nil)
			require.Equal(t, tc.wantParentRoot, attrs.ParentBeaconBlockRoot != nil)

			// The values have to arrive, not merely be non-nil: dropping either Gloas field leaves
			// every Gloas proposal rejected with -38003.
			if tc.wantGloasFields {
				require.Equal(t, &slotNumber, attrs.SlotNumber)
				require.Equal(t, &targetGasLimit, attrs.TargetGasLimit)
			} else {
				require.Nil(t, attrs.SlotNumber)
				require.Nil(t, attrs.TargetGasLimit)
			}
			require.Equal(t, hexutil.Uint64(1), attrs.Timestamp)
			require.Equal(t, common.Hash{0xbb}, attrs.PrevRandao)
			require.Equal(t, common.Address{0xcc}, attrs.SuggestedFeeRecipient)
		})
	}
}

// syncedBuffer is a writer the log package can hand to several goroutines at once, which
// StreamHandler requires and a bare bytes.Buffer does not provide.
type syncedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncedBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncedBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func captureAllProductionLogs(t *testing.T) func() string {
	t.Helper()
	output := &syncedBuffer{}
	previous := log.Root().GetHandler()
	log.Root().SetHandler(log.StreamHandler(output, log.LogfmtFormat()))
	t.Cleanup(func() { log.Root().SetHandler(previous) })
	return output.String
}

// captureProductionLogs redirects the root logger for one test and returns everything written at
// warning level or above. It deliberately does not filter by message: a record this package emits
// under another name is exactly what a test asserting silence needs to see.
func captureProductionLogs(t *testing.T) func() string {
	t.Helper()
	allLogs := captureAllProductionLogs(t)
	return func() string {
		var loud []string
		for line := range strings.SplitSeq(allLogs(), "\n") {
			if strings.Contains(line, "lvl=eror") || strings.Contains(line, "lvl=warn") {
				loud = append(loud, line)
			}
		}
		return strings.Join(loud, "\n")
	}
}

func TestPollAssembledPayloadStaysQuietWhenAFailedPollRecovers(t *testing.T) {
	ctx := t.Context()
	logs := captureProductionLogs(t)
	window := blockBuilderWindow{firstGetAt: time.Now(), pollUntil: time.Now().Add(time.Second)}

	calls := 0
	payload, _, _, _, err := pollAssembledPayload(ctx, window, time.Millisecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			calls++
			if calls == 1 {
				return nil, nil, nil, nil, errors.New("execution module is busy")
			}
			return &cltypes.Eth1Block{}, &engine_types.BlobsBundle{}, nil, big.NewInt(1), nil
		})

	require.NoError(t, err)
	require.NotNil(t, payload)
	// Contention that clears is a healthy slot, so nothing may be reported at error level.
	require.NotContains(t, logs(), "lvl=eror")
}

func TestPollAssembledPayloadReportsAWindowThatNeverProducedOnce(t *testing.T) {
	ctx := t.Context()
	logs := captureProductionLogs(t)
	window := blockBuilderWindow{firstGetAt: time.Now(), pollUntil: time.Now().Add(50 * time.Millisecond)}

	boom := errors.New("boom")
	calls := 0
	_, _, _, _, err := pollAssembledPayload(ctx, window, time.Millisecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			calls++
			return nil, nil, nil, nil, boom
		})

	require.NotZero(t, calls)

	// The returned error carries the highest-priority failure and poll counts.
	// Logging belongs to the caller.
	require.ErrorIs(t, err, boom)
	require.Contains(t, err.Error(), "attempt")
	require.Empty(t, logs(), "the poll does not report; its caller does")
}

func TestPollAssembledPayloadStaysQuietWhenTheCallerGoesAway(t *testing.T) {
	logs := captureProductionLogs(t)
	ctx, cancel := context.WithCancel(t.Context())
	window := blockBuilderWindow{firstGetAt: time.Now(), pollUntil: time.Now().Add(time.Minute)}

	_, _, _, _, err := pollAssembledPayload(ctx, window, time.Millisecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			cancel()
			return nil, nil, nil, nil, context.Canceled
		})

	// Caller cancellation alone is not a production failure.
	require.Error(t, err)
	require.NotContains(t, logs(), "lvl=eror")
}

func TestPollAssembledPayloadStillReportsFailuresThatPrecededTheCancellation(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "builder failure", err: errors.New("boom")},
		{name: "builder cancellation", err: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureProductionLogs(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			window := blockBuilderWindow{firstGetAt: time.Now(), pollUntil: time.Now().Add(time.Second)}

			calls := 0
			_, _, _, _, err := pollAssembledPayload(ctx, window, time.Millisecond,
				func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
					calls++
					if calls == 1 {
						return nil, nil, nil, nil, tc.err
					}
					cancel()
					return nil, nil, nil, nil, context.Canceled
				})

			// The caller may cancel because production is already failing. Reporting only the
			// cancellation would hide the earlier failure.
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			require.Equal(t, 2, calls)
			require.ErrorIs(t, err, tc.err)
			if errors.Is(tc.err, context.Canceled) {
				require.ErrorIs(t, err, errProductionOperationCanceled)
			} else {
				require.NotErrorIs(t, err, context.Canceled)
			}
			require.ErrorContains(t, err, "2 attempts, 1 failed")
			reportProductionFailure(err, 123)

			captured := logs()
			require.Equal(t, 1, strings.Count(captured, "lvl=eror"), "records:\n"+captured)
			require.Contains(t, captured, err.Error())
		})
	}
}

func TestFeeRecipientForProposalUsesGenesisPreferences(t *testing.T) {
	config := clparams.MainnetBeaconConfig
	config.GloasForkEpoch = 0
	config.MinSeedLookahead = 1
	const proposerIndex = uint64(7)
	feeRecipient := common.Address{0x22}
	for _, targetSlot := range []uint64{1, 2, config.SlotsPerEpoch} {
		for _, registered := range []bool{false, true} {
			t.Run(fmt.Sprintf("slot_%d/registered_%t", targetSlot, registered), func(t *testing.T) {
				baseState := state.New(&config)
				baseState.SetVersion(clparams.GloasVersion)
				genesisRoot, err := baseState.BlockRoot()
				require.NoError(t, err)
				require.NoError(t, baseState.SetSlot(targetSlot-1))
				if baseState.Slot() > 0 {
					require.NoError(t, baseState.SetBlockRootAt(0, genesisRoot))
				}
				params := validator_params.NewValidatorParams()
				if registered {
					params.SetFeeRecipient(proposerIndex, common.Address{0x11})
				}
				handler := &ApiHandler{beaconChainCfg: &config, validatorParams: params, epbsPool: pool.NewEpbsPool()}
				handler.epbsPool.ProposerPreferences.Add(
					pool.ProposerPreferencesKey{Slot: targetSlot, DependentRoot: genesisRoot},
					&cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{
						ProposalSlot: targetSlot, DependentRoot: genesisRoot, ValidatorIndex: proposerIndex,
						FeeRecipient: feeRecipient, TargetGasLimit: 36_000_000,
					}},
				)

				require.Equal(t, feeRecipient, handler.feeRecipientForProposal(baseState, targetSlot, proposerIndex, clparams.GloasVersion))
				gasLimit := handler.targetGasLimitForProposal(baseState, targetSlot, proposerIndex, clparams.GloasVersion)
				require.NotNil(t, gasLimit)
				require.Equal(t, hexutil.Uint64(36_000_000), *gasLimit)
			})
		}
	}
}

func TestFeeRecipientForProposalIgnoresUnrelatedPreferences(t *testing.T) {
	config := clparams.MainnetBeaconConfig
	targetSlot := 3 * config.SlotsPerEpoch
	baseState := state.New(&config)
	baseState.SetVersion(clparams.FuluVersion)
	require.NoError(t, baseState.SetSlot(targetSlot-1))
	dependentRoot, err := state.GetProposerDependentRoot(baseState, targetSlot/config.SlotsPerEpoch)
	require.NoError(t, err)
	const proposerIndex = uint64(7)
	registered := common.Address{0x11}
	for _, tc := range []struct {
		name          string
		version       clparams.StateVersion
		slot          uint64
		validator     uint64
		dependentRoot common.Hash
	}{
		{"before Gloas", clparams.FuluVersion, targetSlot, proposerIndex, dependentRoot},
		{"other slot", clparams.GloasVersion, targetSlot + 1, proposerIndex, dependentRoot},
		{"other validator", clparams.GloasVersion, targetSlot, proposerIndex + 1, dependentRoot},
		{"other dependent root", clparams.GloasVersion, targetSlot, proposerIndex, common.Hash{0x33}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := validator_params.NewValidatorParams()
			params.SetFeeRecipient(proposerIndex, registered)
			handler := &ApiHandler{beaconChainCfg: &config, validatorParams: params, epbsPool: pool.NewEpbsPool()}
			handler.epbsPool.ProposerPreferences.Add(
				pool.ProposerPreferencesKey{Slot: tc.slot, DependentRoot: tc.dependentRoot},
				&cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{
					ProposalSlot: tc.slot, DependentRoot: tc.dependentRoot, ValidatorIndex: tc.validator,
					FeeRecipient: common.Address{0x22},
				}},
			)

			require.Equal(t, registered, handler.feeRecipientForProposal(baseState, targetSlot, proposerIndex, tc.version))
		})
	}
}

func TestFeeRecipientDeduplicatesWarningsWhileCached(t *testing.T) {
	logs := captureProductionLogs(t)
	warned, err := lru.New[uint64, struct{}]("unregisteredProposers", 2)
	require.NoError(t, err)
	params := validator_params.NewValidatorParams()
	a := &ApiHandler{validatorParams: params, unregisteredProposers: warned}

	registered := common.Address{0x11}
	params.SetFeeRecipient(7, registered)
	require.Equal(t, registered, a.feeRecipientForProposal(nil, 1, 7, clparams.FuluVersion))
	require.NotContains(t, logs(), "lvl=warn", "a registered proposer must stay quiet")

	// Repeated requests for a proposer share one warning while its entry remains cached.
	require.Equal(t, common.Address{}, a.feeRecipientForProposal(nil, 2, 9, clparams.FuluVersion))
	require.Equal(t, common.Address{}, a.feeRecipientForProposal(nil, 3, 9, clparams.FuluVersion))
	require.Equal(t, 1, strings.Count(logs(), "lvl=warn"))

	require.Equal(t, common.Address{}, a.feeRecipientForProposal(nil, 4, 10, clparams.FuluVersion))
	require.Equal(t, 2, strings.Count(logs(), "lvl=warn"), "a different proposer is worth saying again")

	// Another proposer must not reset a cached warning while capacity remains.
	require.Equal(t, common.Address{}, a.feeRecipientForProposal(nil, 5, 9, clparams.FuluVersion))
	require.Equal(t, 2, strings.Count(logs(), "lvl=warn"))

	// Once capacity evicts an entry, that proposer can produce another useful warning.
	require.Equal(t, common.Address{}, a.feeRecipientForProposal(nil, 6, 11, clparams.FuluVersion))
	require.Equal(t, common.Address{}, a.feeRecipientForProposal(nil, 7, 9, clparams.FuluVersion))
	require.Equal(t, 4, strings.Count(logs(), "lvl=warn"))
}

func TestFeeRecipientDeduplicatesConcurrentWarnings(t *testing.T) {
	logs := captureProductionLogs(t)
	warned, err := lru.New[uint64, struct{}]("unregisteredProposers", 8)
	require.NoError(t, err)
	a := &ApiHandler{validatorParams: validator_params.NewValidatorParams(), unregisteredProposers: warned}

	// Several block template requests for the same slot arrive together, and each would otherwise
	// find the proposer absent and report it.
	var wg sync.WaitGroup
	for range 128 {
		wg.Go(func() { a.feeRecipientForProposal(nil, 2, 9, clparams.FuluVersion) })
	}
	wg.Wait()

	require.Equal(t, 1, strings.Count(logs(), "lvl=warn"))
}

func TestPollAssembledPayloadDoesNotCollectAfterTheCallerHasGone(t *testing.T) {
	logs := captureProductionLogs(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	past := time.Now().Add(-time.Second)
	window := blockBuilderWindow{firstGetAt: past, pollUntil: past}

	calls := 0
	_, _, _, _, err := pollAssembledPayload(ctx, window, time.Microsecond,
		func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			calls++
			return nil, nil, nil, nil, errors.New("execution module is busy")
		})

	require.Error(t, err)
	require.Zero(t, calls, "collection must not be started for a caller that has gone")
	require.NotContains(t, logs(), "lvl=eror")
}

// produceBlockWithFailingCollection exercises the production error boundary with controlled
// execution-payload and sync-aggregate failures.
func produceBlockWithFailingCollection(t *testing.T, ctx context.Context, collect, syncFailure error) error {
	t.Helper()
	ctrl := gomock.NewController(t)
	_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)

	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return([]byte{1, 2, 3, 4, 5, 6, 7, 8}, nil).AnyTimes()
	engine.EXPECT().GetAssembledBlock(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, nil, nil, nil, collect).AnyTimes()
	engine.EXPECT().SupportInsertion().Return(true).AnyTimes()
	handler.engine = engine
	if syncFailure != nil {
		syncPool := sync_pool_mock.NewMockSyncContributionPool(ctrl)
		syncPool.EXPECT().GetSyncAggregate(gomock.Any(), gomock.Any()).
			Return(nil, syncFailure).AnyTimes()
		handler.syncMessagePool = syncPool
	}

	_, err := handler.produceBlock(ctx, 1, postState.Slot(), common.Hash{0x41}, postState,
		postState.Slot()+1, common.Bytes96{}, common.Hash{})
	return err
}

func TestProductionReportsAFailedCollectionExactlyOnce(t *testing.T) {
	ctx := t.Context()
	logs := captureProductionLogs(t)

	err := produceBlockWithFailingCollection(t, ctx, errors.New("boom"), nil)
	require.Error(t, err)

	// One record for the whole request, and it carries the cause: the generic failure the caller
	// used to see said only that production failed.
	captured := logs()
	require.Equal(t, 1, strings.Count(captured, "lvl=eror"), "records:\n"+captured)
	require.Contains(t, captured, "boom")
}

func produceBlockWithForkChoiceResult(t *testing.T, ctx context.Context, forkChoiceErr error) error {
	t.Helper()
	ctrl := gomock.NewController(t)
	_, _, _, _, postState, handler, _, _, _, validatorParams := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	targetSlot := postState.Slot() + 1
	proposerIndex, err := postState.GetBeaconProposerIndexForSlot(targetSlot)
	require.NoError(t, err)
	validatorParams.SetFeeRecipient(proposerIndex, common.Address{0x42})

	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, forkChoiceErr)
	engine.EXPECT().SupportInsertion().Return(true).AnyTimes()
	handler.engine = engine

	_, err = handler.produceBlock(ctx, 1, postState.Slot(), common.Hash{0x41}, postState,
		targetSlot, common.Bytes96{}, common.Hash{})
	return err
}

func TestProductionReportsForkChoiceCancellationWhileRequestRemainsActive(t *testing.T) {
	logs := captureProductionLogs(t)
	err := produceBlockWithForkChoiceResult(t, t.Context(), context.Canceled)
	require.ErrorIs(t, err, context.Canceled)

	captured := logs()
	require.Equal(t, 1, strings.Count(captured, "lvl=eror"), "records:\n"+captured)
	require.Contains(t, captured, "forkchoice update: canceled while request remained active")
}

func TestProductionReportsForkChoiceCallerCancellationAtDebug(t *testing.T) {
	logs := captureAllProductionLogs(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := produceBlockWithForkChoiceResult(t, ctx, context.Canceled)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, errProductionOperationCanceled)
	require.ErrorContains(t, err, "forkchoice update: context canceled")

	captured := logs()
	require.Equal(t, 1, strings.Count(captured, "BlockProduction: abandoned by its caller"), "records:\n"+captured)
	require.Contains(t, captured, `lvl=dbug msg="BlockProduction: abandoned by its caller"`)
	require.NotContains(t, captured, "lvl=eror")
	require.NotContains(t, captured, "lvl=warn")
	require.NotContains(t, captured, "canceled while request remained active")
}

func TestProductionReportsForkChoiceFailureWithOperation(t *testing.T) {
	logs := captureProductionLogs(t)
	err := produceBlockWithForkChoiceResult(t, t.Context(), chainreader.ErrExecutionBusy)
	require.ErrorIs(t, err, chainreader.ErrExecutionBusy)
	require.ErrorContains(t, err, "forkchoice update: execution module is busy")

	captured := logs()
	require.Equal(t, 1, strings.Count(captured, "lvl=eror"), "records:\n"+captured)
	require.Contains(t, captured, "forkchoice update: execution module is busy")
}

func TestProductionReportsMissingPayloadIDExactlyOnce(t *testing.T) {
	logs := captureProductionLogs(t)
	err := produceBlockWithForkChoiceResult(t, t.Context(), nil)
	require.ErrorContains(t, err, "forkchoice update returned no payload ID")

	captured := logs()
	require.Equal(t, 1, strings.Count(captured, "forkchoice update returned no payload ID"), "records:\n"+captured)
	require.Equal(t, 1, strings.Count(captured, "lvl=eror"), "records:\n"+captured)
	require.NotContains(t, captured, "lvl=warn", "records:\n"+captured)
	require.NotContains(t, captured, "failed to produce execution payload")
}

func TestProductionPrefersExecutionFailureOnEqualPriority(t *testing.T) {
	logs := captureProductionLogs(t)
	executionErr := errors.New("boom")
	syncAggregateErr := errors.New("no aggregate")
	err := produceBlockWithFailingCollection(t, t.Context(), executionErr, syncAggregateErr)
	require.ErrorIs(t, err, executionErr)
	require.NotErrorIs(t, err, syncAggregateErr)
	require.ErrorContains(t, err, "sync aggregate: no aggregate")

	captured := logs()
	require.Equal(t, 1, strings.Count(captured, "lvl=eror"), "records:\n"+captured)
	require.Contains(t, captured, executionErr.Error())
	require.Contains(t, captured, syncAggregateErr.Error())
}

func TestProductionReportsActionableConcurrentFailure(t *testing.T) {
	for _, tc := range []struct {
		name          string
		collectionErr error
	}{
		{name: "canceled payload collection", collectionErr: context.Canceled},
		{name: "unknown execution payload", collectionErr: &engine_helpers.UnknownPayloadErr},
		{name: "busy execution module", collectionErr: fmt.Errorf("get payload: %w", chainreader.ErrExecutionBusy)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureProductionLogs(t)
			err := produceBlockWithFailingCollection(t, t.Context(), tc.collectionErr, errors.New("no aggregate"))
			require.ErrorContains(t, err, "no aggregate")

			captured := logs()
			require.Equal(t, 1, strings.Count(captured, "lvl=eror"), "records:\n"+captured)
			require.Contains(t, captured, "no aggregate")
		})
	}
}

func TestProductionSaysNothingWhenTheRequestWasAbandoned(t *testing.T) {
	logs := captureProductionLogs(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := produceBlockWithFailingCollection(t, ctx, context.Canceled, nil)
	require.Error(t, err)

	// Caller cancellation is logged at Debug. During node shutdown, the API drains
	// active requests even if the builder has stopped, so builder cancellation can
	// still log at Error. The fee-recipient warning is unrelated to this check.
	require.NotContains(t, logs(), "lvl=eror", "records:\n"+logs())
}

func TestProcessProducedBlockConfiguredBidPreservesSelfBuildFallback(t *testing.T) {
	for _, exitBuilder := range []bool{false, true} {
		t.Run(fmt.Sprint(exitBuilder), func(t *testing.T) {
			fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{exitBuilder: exitBuilder})
			selfBid := fixture.block.BeaconBody.SignedExecutionPayloadBid
			expectedState, err := fixture.productionState.Copy()
			require.NoError(t, err)
			_, err = processBlockForProduction(expectedState, fixture.block)
			require.NoError(t, err)
			expectedRoot, err := expectedState.HashSSZ()
			require.NoError(t, err)
			candidate := &gloasBidCandidate{
				bid: fixture.externalBid, executionValueWei: gweiToWei(big.NewInt(3)),
				builderURL: "https://builder.example",
			}
			handler := &ApiHandler{}
			selectedState, _, err := handler.processProducedBlock(fixture.productionState, fixture.block, candidate)
			require.NoError(t, err)
			if exitBuilder {
				require.Same(t, selfBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
				actualRoot, err := selectedState.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, expectedRoot, actualRoot)
				require.Len(t, fixture.block.Blobs, 1)
				require.Len(t, fixture.block.KzgProofs, 1)
			} else {
				require.Same(t, fixture.externalBid, fixture.block.BeaconBody.SignedExecutionPayloadBid)
				require.Empty(t, fixture.block.Blobs)
				require.Empty(t, fixture.block.KzgProofs)
			}
		})
	}
}

func TestProduceBeaconBodyIncludesPTCVotesReceivedDuringPayloadWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		postState, handler, _, forkchoiceStore, _ := setupGloasPreparationTest(t)
		// The state needs the Gloas fork epoch in its own config for GetPTC.
		baseState := state.New(handler.beaconChainCfg)
		require.NoError(t, postState.CopyInto(baseState))
		handler.epbsPool = pool.NewEpbsPool()
		handler.elClientVersion.Store(elClientVersionUnavailable)
		handler.selfBuildPayloads = evictingSelfBuildPayloadCache{}
		handler.blobBundles = evictingBlobBundleCache{}

		parentHash := common.HexToHash("0x1111")
		emptyRequests := cltypes.NewExecutionRequestsWithVersion(handler.beaconChainCfg, clparams.GloasVersion)
		emptyRequestsRoot, err := emptyRequests.HashSSZ()
		require.NoError(t, err)
		baseState.SetLatestBlockHash(parentHash)
		baseState.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
			BlockHash:             parentHash,
			ParentBlockHash:       parentHash,
			GasLimit:              30_000_000,
			ExecutionRequestsRoot: common.Hash(emptyRequestsRoot),
		})
		targetSlot := baseState.Slot() + 1
		root, err := baseState.BlockRoot()
		require.NoError(t, err)
		baseBlockRoot := common.Hash(root)
		forkchoiceStore.HeadVal = baseBlockRoot
		forkchoiceStore.HeadSlotVal = baseState.Slot()
		forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
		forkchoiceStore.ExecutionPayloadGasLimitMap[parentHash] = 30_000_000

		clock := eth_clock.NewMockEthereumClock(ctrl)
		clock.EXPECT().GetCurrentSlot().Return(targetSlot).AnyTimes()
		clock.EXPECT().GetSlotTime(targetSlot).Return(time.Now()).AnyTimes()
		handler.ethClock = clock

		ptc, err := baseState.GetPTC(targetSlot - 1)
		require.NoError(t, err)
		require.NotEmpty(t, ptc)
		vote := newTestPayloadAttestationMessage(t, ptc[0], baseBlockRoot)
		vote.Data.Slot = targetSlot - 1

		payload := cltypes.NewEth1Block(clparams.GloasVersion, handler.beaconChainCfg)
		payload.ParentHash = parentHash
		payload.BlockHash = common.HexToHash("0x2222")
		payload.PrevRandao = baseState.GetRandaoMixes(targetSlot / handler.beaconChainCfg.SlotsPerEpoch)
		payload.GasLimit = 30_000_000
		payload.Extra = solid.NewExtraData()
		payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
		payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
		engine := execution_client.NewMockExecutionEngine(ctrl)
		engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), parentHash, gomock.Any(), clparams.GloasVersion).
			DoAndReturn(func(context.Context, common.Hash, common.Hash, common.Hash, *engine_types.PayloadAttributes, clparams.StateVersion) ([]byte, error) {
				// The vote lands while the payload is being built.
				time.Sleep(20 * time.Millisecond)
				handler.epbsPool.PayloadAttestations.Add(pool.PayloadAttestationKey{Slot: vote.Data.Slot, ValidatorIndex: vote.ValidatorIndex}, vote)
				return []byte{1}, nil
			})
		engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.GloasVersion).
			Return(payload, &engine_types.BlobsBundle{}, nil, big.NewInt(1), nil)
		handler.engine = engine

		body, _, err := handler.produceBeaconBody(t.Context(), baseState.Slot(), baseBlockRoot, baseState,
			targetSlot, common.Bytes96{0xc0}, common.Hash{})

		require.NoError(t, err)
		require.NotNil(t, body)
		require.Equal(t, 1, body.PayloadAttestations.Len())
		attestation := body.PayloadAttestations.Get(0)
		require.Equal(t, baseBlockRoot, attestation.Data.BeaconBlockRoot)
		require.Equal(t, targetSlot-1, attestation.Data.Slot)
		require.Contains(t, attestation.AggregationBits.GetOnIndices(), 0)
	})
}

type cachedAttestationDataProducer struct {
	data         solid.AttestationData
	cached       bool
	cacheRoot    *common.Hash
	calls        *int
	produceCalls *int
}

type doneObservedContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *doneObservedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func (p cachedAttestationDataProducer) ProduceAndCacheAttestationData(*state.CachingBeaconState, common.Hash, uint64) (solid.AttestationData, error) {
	if p.calls != nil {
		(*p.calls)++
	}
	if p.produceCalls != nil {
		(*p.produceCalls)++
	}
	return p.data, nil
}

func (p cachedAttestationDataProducer) CachedAttestationData(headRoot common.Hash, _ uint64) (solid.AttestationData, bool) {
	if p.cacheRoot != nil {
		*p.cacheRoot = headRoot
	}
	if p.calls != nil {
		(*p.calls)++
	}
	return p.data, p.cached
}

func requestAttestationData(t *testing.T, handler *ApiHandler, ctx context.Context, slot uint64) (int, solid.AttestationData) {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("/eth/v1/validator/attestation_data?slot=%d&committee_index=3", slot), http.NoBody))
	if recorder.Code != http.StatusOK {
		t.Logf("attestation data response: %s", recorder.Body.String())
		return recorder.Code, solid.AttestationData{}
	}
	var response struct {
		Data solid.AttestationData `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	return recorder.Code, response.Data
}

func TestGetEthV1ValidatorAttestationDataHeadLockBusy(t *testing.T) {
	const waitCap = 60 * time.Millisecond
	fallbackRoot := common.HexToHash("0xfaaa")
	forkChoiceRoot := common.HexToHash("0xfc01")

	setup := func(t *testing.T) (*ApiHandler, *forkchoice_mock.ForkChoiceStorageMock, uint64, *int) {
		t.Helper()
		_, _, _, _, headState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
		slot := headState.Slot() + 1
		clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
		clock.EXPECT().GetCurrentSlot().Return(slot).AnyTimes()
		handler.ethClock = clock
		handler.importWait = waitCap
		produceCalls := 0
		handler.attestationProducer = cachedAttestationDataProducer{
			data:         solid.AttestationData{Slot: slot, BeaconBlockRoot: fallbackRoot},
			produceCalls: &produceCalls,
		}
		fcu.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
			time.Sleep(3 * waitCap)
			return forkchoice.ForkChoiceNode{}, 0, errors.New("head unavailable")
		}
		return handler, fcu, slot, &produceCalls
	}

	t.Run("falls back after cap and memoizes wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			handler, fcu, slot, produceCalls := setup(t)
			fcu.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
				return forkchoice.ForkChoiceNode{}, false
			}

			start := time.Now()
			status, data := requestAttestationData(t, handler, t.Context(), slot)
			elapsed := time.Since(start)
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, fallbackRoot, data.BeaconBlockRoot)
			require.GreaterOrEqual(t, elapsed, waitCap)
			require.Less(t, elapsed, 2*waitCap+25*time.Millisecond)
			require.Equal(t, 1, *produceCalls)

			start = time.Now()
			status, data = requestAttestationData(t, handler, t.Context(), slot)
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, fallbackRoot, data.BeaconBlockRoot)
			require.Less(t, time.Since(start), waitCap)
			require.Equal(t, 2, *produceCalls)
		})
	})

	t.Run("cached fallback does not read state", func(t *testing.T) {
		handler, fcu, slot, produceCalls := setup(t)
		var cacheRoot common.Hash
		handler.attestationProducer = cachedAttestationDataProducer{
			data:         solid.AttestationData{Slot: slot, BeaconBlockRoot: fallbackRoot},
			cached:       true,
			cacheRoot:    &cacheRoot,
			produceCalls: produceCalls,
		}
		syncedData := sync_mock_services.NewMockSyncedData(gomock.NewController(t))
		syncedData.EXPECT().StateHead().Return(fallbackRoot, slot-1, true).AnyTimes()
		syncedData.EXPECT().CommitteeCount(gomock.Any()).Return(uint64(1)).AnyTimes()
		handler.syncedData = syncedData
		fcu.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
			return forkchoice.ForkChoiceNode{}, false
		}

		status, data := requestAttestationData(t, handler, t.Context(), slot)
		require.Equal(t, http.StatusOK, status)
		require.Equal(t, fallbackRoot, cacheRoot)
		require.Equal(t, fallbackRoot, data.BeaconBlockRoot)
		require.Zero(t, *produceCalls)
	})

	t.Run("uses fork choice when lock becomes free", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			handler, fcu, slot, produceCalls := setup(t)
			handler.importWait = defaultImportWait
			var attempts atomic.Int64
			fcu.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
				return forkchoice.ForkChoiceNode{Root: forkChoiceRoot}, attempts.Add(1) >= 4
			}
			fcu.AttestationDataFn = func(headRoot common.Hash, slot uint64) (solid.AttestationData, bool) {
				return solid.AttestationData{Slot: slot, BeaconBlockRoot: headRoot}, true
			}

			start := time.Now()
			status, data := requestAttestationData(t, handler, t.Context(), slot)
			elapsed := time.Since(start)
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, forkChoiceRoot, data.BeaconBlockRoot)
			require.GreaterOrEqual(t, elapsed, 2*importPollInterval)
			require.Less(t, elapsed, defaultImportWait/2)
			require.Zero(t, *produceCalls)
		})
	})

	t.Run("request cancellation stops the wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			handler, fcu, slot, _ := setup(t)
			fcu.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
				return forkchoice.ForkChoiceNode{}, false
			}
			ctx, cancel := context.WithCancel(t.Context())
			time.AfterFunc(15*time.Millisecond, cancel)

			start := time.Now()
			status, _ := requestAttestationData(t, handler, ctx, slot)
			require.Equal(t, http.StatusInternalServerError, status)
			require.Less(t, time.Since(start), waitCap)
		})
	})
}

func TestGetEthV1ValidatorAttestationDataUsesForkChoiceHead(t *testing.T) {
	syncedHeadRoot := common.HexToHash("0x1234")
	for _, tt := range []struct {
		name               string
		forkChoiceHeadRoot common.Hash
		headAtSlot         bool
		headAfterSlot      bool
	}{
		{name: "empty slot", forkChoiceHeadRoot: syncedHeadRoot},
		{name: "head imported but not published, selected head stale, epoch start", forkChoiceHeadRoot: common.HexToHash("0x5678"), headAtSlot: true},
		{name: "request before unpublished head", forkChoiceHeadRoot: common.HexToHash("0x5678"), headAfterSlot: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, _, syncedHeadState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
			syncedHeadSlot := syncedHeadState.Slot()
			attestationSlot := syncedHeadSlot + 1
			forkChoiceHeadSlot := syncedHeadSlot
			if tt.headAtSlot {
				attestationSlot = (syncedHeadSlot/handler.beaconChainCfg.SlotsPerEpoch + 1) * handler.beaconChainCfg.SlotsPerEpoch
				syncedHeadSlot = attestationSlot - 1
				forkChoiceHeadSlot = attestationSlot
				require.NoError(t, syncedHeadState.SetSlot(syncedHeadSlot))
			}
			require.NoError(t, syncedData.OnHeadStateWithBlockRoot(syncedHeadState, syncedHeadRoot))
			if tt.headAtSlot {
				syncedDataManager, ok := syncedData.(*synced_data.SyncedDataManager)
				require.True(t, ok)
				syncedDataManager.OnSelectedHead(syncedHeadRoot, syncedHeadSlot)
				handler.enableMemoizedHeadState = true
			}

			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentSlot().Return(attestationSlot).AnyTimes()
			handler.ethClock = clock
			calls := 0
			handler.attestationProducer = cachedAttestationDataProducer{
				data:  solid.AttestationData{Slot: attestationSlot, BeaconBlockRoot: syncedHeadRoot},
				calls: &calls,
			}
			fcu.HeadVal = tt.forkChoiceHeadRoot
			fcu.HeadSlotVal = forkChoiceHeadSlot
			attestationRoot := tt.forkChoiceHeadRoot
			if tt.headAfterSlot {
				fcu.HeadSlotVal = attestationSlot + 1
				attestationRoot = common.HexToHash("0x9abc")
				fcu.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
					attestationSlot: {Root: attestationRoot},
				}
			}
			fcu.Headers[fcu.HeadVal] = &cltypes.BeaconBlockHeader{Slot: fcu.HeadSlotVal}
			var queriedHeadRoot common.Hash
			var queriedSlot uint64
			fcu.AttestationDataFn = func(gotHeadRoot common.Hash, gotSlot uint64) (solid.AttestationData, bool) {
				queriedHeadRoot = gotHeadRoot
				queriedSlot = gotSlot
				if gotHeadRoot != attestationRoot {
					return solid.AttestationData{}, false
				}
				return solid.AttestationData{
					Slot:            gotSlot,
					BeaconBlockRoot: gotHeadRoot,
					Source:          solid.Checkpoint{Epoch: 1, Root: common.HexToHash("0x1111")},
					Target: solid.Checkpoint{
						Epoch: gotSlot / handler.beaconChainCfg.SlotsPerEpoch,
						Root:  gotHeadRoot,
					},
				}, true
			}

			status, data := requestAttestationData(t, handler, t.Context(), attestationSlot)
			require.Equal(t, http.StatusOK, status)
			require.Zero(t, calls)
			require.Equal(t, attestationRoot, queriedHeadRoot)
			require.Equal(t, attestationSlot, queriedSlot)
			require.Equal(t, attestationRoot, data.BeaconBlockRoot)
			require.Equal(t, attestationSlot/handler.beaconChainCfg.SlotsPerEpoch, data.Target.Epoch)
			require.Equal(t, attestationRoot, data.Target.Root)
		})
	}
}

func TestGetEthV1ValidatorAttestationDataBoundsAncestorLookup(t *testing.T) {
	slotsPerEpoch := clparams.MainnetBeaconConfig.SlotsPerEpoch
	for _, tt := range []struct {
		name              string
		headSlot          uint64
		slot              uint64
		missingHeader     bool
		wantAncestorCalls int64
	}{
		{name: "before previous epoch", headSlot: 2 * slotsPerEpoch, slot: slotsPerEpoch - 1},
		{name: "previous epoch start", headSlot: 3*slotsPerEpoch - 1, slot: slotsPerEpoch, wantAncestorCalls: 1},
		{name: "current epoch", headSlot: 2*slotsPerEpoch + 1, slot: 2 * slotsPerEpoch, wantAncestorCalls: 1},
		{name: "head slot", headSlot: 2 * slotsPerEpoch, slot: 2 * slotsPerEpoch},
		{name: "later slot in head epoch", headSlot: 2 * slotsPerEpoch, slot: 2*slotsPerEpoch + 1},
		{name: "epoch zero", headSlot: 1, slot: 0, wantAncestorCalls: 1},
		{name: "previous epoch zero", headSlot: slotsPerEpoch, slot: 0, wantAncestorCalls: 1},
		{name: "epoch after head", headSlot: slotsPerEpoch - 1, slot: slotsPerEpoch},
		{name: "head header unavailable", headSlot: 2 * slotsPerEpoch, slot: 2*slotsPerEpoch - 1, missingHeader: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, _, headState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
			handler.aggregatePool = nil
			publishedRoot, headRoot, ancestorRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}
			require.NoError(t, headState.SetSlot(tt.slot))
			require.NoError(t, syncedData.OnHeadStateWithBlockRoot(headState, publishedRoot))
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentSlot().Return(tt.headSlot + 2*slotsPerEpoch).AnyTimes()
			handler.ethClock = clock
			fcu.HeadVal, fcu.HeadSlotVal = headRoot, tt.headSlot
			if !tt.missingHeader {
				fcu.Headers[headRoot] = &cltypes.BeaconBlockHeader{Slot: tt.headSlot}
			}
			data := solid.AttestationData{Slot: tt.slot, BeaconBlockRoot: ancestorRoot}
			handler.attestationProducer = cachedAttestationDataProducer{data: data, cached: true}
			fcu.AttestationDataFn = func(root common.Hash, slot uint64) (solid.AttestationData, bool) {
				require.Equal(t, tt.slot, slot)
				return data, root == ancestorRoot
			}
			fcu.AncestorFn = func(root common.Hash, slot uint64) forkchoice.ForkChoiceNode {
				require.Equal(t, headRoot, root)
				require.Equal(t, tt.slot, slot)
				return forkchoice.ForkChoiceNode{Root: ancestorRoot}
			}

			status, got := requestAttestationData(t, handler, t.Context(), tt.slot)
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, ancestorRoot, got.BeaconBlockRoot)
			require.Equal(t, tt.wantAncestorCalls, fcu.AncestorCalls.Load())
		})
	}
}

func TestGetEthV1ValidatorAttestationDataCacheHeadChange(t *testing.T) {
	for _, haveHead := range []bool{true, false} {
		t.Run(fmt.Sprintf("fork choice head available %t", haveHead), func(t *testing.T) {
			_, _, _, _, headState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
			handler.aggregatePool = nil
			handler.importWait = 0
			slot := headState.Slot()
			oldRoot, newRoot := common.Hash{1}, common.Hash{2}
			targetSlot := handler.beaconChainCfg.RoundSlotToEpoch(slot)
			targetRoot := newRoot
			if targetSlot < slot {
				var err error
				targetRoot, err = headState.GetBlockRootAtSlot(targetSlot)
				require.NoError(t, err)
			}
			require.NoError(t, handler.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
				return beacon_indicies.MarkRootCanonical(tx, targetSlot, common.Hash{3})
			}))
			producer := attestation_producer.New(handler.beaconChainCfg)
			handler.attestationProducer = producer
			_, err := producer.ProduceAndCacheAttestationData(headState, oldRoot, slot)
			require.NoError(t, err)
			require.NoError(t, syncedData.OnHeadStateWithBlockRoot(headState, newRoot))
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentSlot().Return(slot).AnyTimes()
			handler.ethClock = clock
			fcu.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
				return forkchoice.ForkChoiceNode{Root: newRoot}, haveHead
			}
			fcu.AttestationDataFn = func(common.Hash, uint64) (solid.AttestationData, bool) {
				return solid.AttestationData{}, false
			}

			status, data := requestAttestationData(t, handler, t.Context(), slot)
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, newRoot, data.BeaconBlockRoot)
			require.Equal(t, targetRoot, data.Target.Root)
		})
	}
}

func TestGetEthV1ValidatorAttestationDataRejectsMismatchedHeadState(t *testing.T) {
	_, _, _, _, headState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	handler.aggregatePool = nil
	slot := headState.Slot()
	oldRoot, newRoot := common.Hash{1}, common.Hash{2}
	producer := attestation_producer.New(handler.beaconChainCfg)
	handler.attestationProducer = producer
	_, err := producer.ProduceAndCacheAttestationData(headState, oldRoot, slot)
	require.NoError(t, err)
	require.NoError(t, syncedData.OnHeadStateWithBlockRoot(headState, oldRoot))
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().Return(slot).AnyTimes()
	handler.ethClock = clock
	fcu.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
		return forkchoice.ForkChoiceNode{Root: newRoot}, true
	}
	fcu.AttestationDataFn = func(common.Hash, uint64) (solid.AttestationData, bool) {
		return solid.AttestationData{}, false
	}

	status, _ := requestAttestationData(t, handler, t.Context(), slot)
	require.Equal(t, http.StatusServiceUnavailable, status)
	require.NoError(t, syncedData.OnHeadStateWithBlockRoot(headState, newRoot))
	status, data := requestAttestationData(t, handler, t.Context(), slot)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, newRoot, data.BeaconBlockRoot)
}

func TestGetEthV1ValidatorAttestationDataWaitsForSlotImport(t *testing.T) {
	oldRoot := common.HexToHash("0x1234")
	newRoot := common.HexToHash("0x5678")
	for _, tt := range []struct {
		name              string
		claim             bool
		claimNextSlot     bool
		finishAfter       time.Duration
		cancelAfter       time.Duration
		highestSeenAtSlot bool
		wantNewHead       bool
		minWait           time.Duration
		wantStatus        int
	}{
		{name: "in-flight block finishes", claim: true, finishAfter: 20 * time.Millisecond, wantNewHead: true, minWait: 15 * time.Millisecond},
		{name: "no claim"},
		{name: "claim for another slot", claim: true, claimNextSlot: true},
		{name: "block already seen", claim: true, highestSeenAtSlot: true},
		{name: "request canceled", claim: true, cancelAfter: 20 * time.Millisecond, minWait: 15 * time.Millisecond, wantStatus: http.StatusInternalServerError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, _, headState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
			oldSlot := headState.Slot()
			attestationSlot := oldSlot + 1
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentSlot().Return(attestationSlot).AnyTimes()
			handler.ethClock = clock
			const importWait = time.Second
			handler.importWait = importWait
			calls := 0
			handler.attestationProducer = cachedAttestationDataProducer{calls: &calls}

			oldHead := forkchoice.ForkChoiceNode{Root: oldRoot}
			newHead := forkchoice.ForkChoiceNode{Root: newRoot}
			var currentHead atomic.Pointer[forkchoice.ForkChoiceNode]
			currentHead.Store(&oldHead)
			fcu.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
				head := currentHead.Load()
				slot := oldSlot
				if head.Root == newRoot {
					slot = attestationSlot
				}
				return *head, slot, nil
			}
			fcu.AttestationDataFn = func(headRoot common.Hash, slot uint64) (solid.AttestationData, bool) {
				return solid.AttestationData{
					Slot:            slot,
					BeaconBlockRoot: headRoot,
					Target:          solid.Checkpoint{Epoch: slot / handler.beaconChainCfg.SlotsPerEpoch, Root: headRoot},
				}, true
			}
			fcu.HighestSeenVal = oldSlot
			if tt.highestSeenAtSlot {
				fcu.HighestSeenVal = attestationSlot
			}

			var finishImport func()
			if tt.claim {
				claimSlot := attestationSlot
				if tt.claimNextSlot {
					claimSlot++
				}
				finishImport = fcu.BeginPayloadImport(claimSlot)
				if tt.finishAfter == 0 {
					defer finishImport()
				}
			}

			start := time.Now()
			var importFinished chan struct{}
			if tt.finishAfter > 0 {
				importFinished = make(chan struct{})
				go func() {
					time.Sleep(tt.finishAfter)
					currentHead.Store(&newHead)
					finishImport()
					close(importFinished)
				}()
			}
			requestContext := t.Context()
			if tt.cancelAfter > 0 {
				var cancel context.CancelFunc
				requestContext, cancel = context.WithTimeout(requestContext, tt.cancelAfter)
				defer cancel()
			}
			status, data := requestAttestationData(t, handler, requestContext, attestationSlot)
			elapsed := time.Since(start)
			if importFinished != nil {
				<-importFinished
			}

			require.GreaterOrEqual(t, elapsed, tt.minWait)
			require.NotEqual(t, attestationSlot+1, handler.attestationDataWaitedSlot.Load(), "the response came from the import-wait cap")
			require.Zero(t, calls)
			wantStatus := tt.wantStatus
			if wantStatus == 0 {
				wantStatus = http.StatusOK
			}
			require.Equal(t, wantStatus, status)
			if wantStatus != http.StatusOK {
				return
			}
			wantRoot := oldRoot
			if tt.wantNewHead {
				wantRoot = newRoot
			}
			require.Equal(t, wantRoot, data.BeaconBlockRoot)
		})
	}
}

func TestGetEthV1ValidatorAttestationDataWaitCapIsMemoized(t *testing.T) {
	const waitCap = 60 * time.Millisecond
	root := common.HexToHash("0x1234")
	_, _, _, _, headState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	headSlot := headState.Slot()
	attestationSlot := headSlot + 1
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().Return(attestationSlot + 1).AnyTimes()
	handler.ethClock = clock
	handler.importWait = waitCap
	calls := 0
	handler.attestationProducer = cachedAttestationDataProducer{calls: &calls}
	fcu.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
		return forkchoice.ForkChoiceNode{Root: root}, headSlot, nil
	}
	fcu.AttestationDataFn = func(headRoot common.Hash, slot uint64) (solid.AttestationData, bool) {
		return solid.AttestationData{Slot: slot, BeaconBlockRoot: headRoot}, true
	}
	fcu.HighestSeenVal = headSlot
	finishImport := fcu.BeginPayloadImport(attestationSlot)
	defer finishImport()
	finishNextImport := fcu.BeginPayloadImport(attestationSlot + 1)
	defer finishNextImport()

	synctest.Test(t, func(t *testing.T) {
		request := func(slot uint64) time.Duration {
			start := time.Now()
			status, data := requestAttestationData(t, handler, t.Context(), slot)
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, root, data.BeaconBlockRoot)
			return time.Since(start)
		}

		require.GreaterOrEqual(t, request(attestationSlot), waitCap)
		require.Less(t, request(attestationSlot), waitCap)
		require.GreaterOrEqual(t, request(attestationSlot+1), waitCap)
		require.Zero(t, calls)
	})
}

func TestGetEthV1ValidatorAttestationDataConcurrentWaitReusesMemo(t *testing.T) {
	const waitCap = 400 * time.Millisecond
	root := common.HexToHash("0x1234")
	_, _, _, _, headState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	headSlot := headState.Slot()
	attestationSlot := headSlot + 1
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().Return(attestationSlot).AnyTimes()
	handler.ethClock = clock
	handler.importWait = waitCap
	calls := 0
	handler.attestationProducer = cachedAttestationDataProducer{calls: &calls}
	fcu.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
		return forkchoice.ForkChoiceNode{Root: root}, headSlot, nil
	}
	fcu.AttestationDataFn = func(headRoot common.Hash, slot uint64) (solid.AttestationData, bool) {
		return solid.AttestationData{Slot: slot, BeaconBlockRoot: headRoot}, true
	}
	fcu.HighestSeenVal = headSlot
	finishImport := fcu.BeginPayloadImport(attestationSlot)
	defer finishImport()

	type requestResult struct {
		elapsed time.Duration
		code    int
		data    solid.AttestationData
	}
	request := func(ctx context.Context) requestResult {
		start := time.Now()
		status, data := requestAttestationData(t, handler, ctx, attestationSlot)
		return requestResult{elapsed: time.Since(start), code: status, data: data}
	}

	firstEntered := make(chan struct{})
	firstResult := make(chan requestResult, 1)
	go func() {
		firstResult <- request(&doneObservedContext{Context: t.Context(), entered: firstEntered})
	}()
	select {
	case <-firstEntered:
	case <-firstResult:
		t.Fatal("first request returned without waiting")
	}
	secondResult := make(chan requestResult, 1)
	time.AfterFunc(waitCap/2, func() { secondResult <- request(t.Context()) })
	first := <-firstResult
	second := <-secondResult
	require.GreaterOrEqual(t, first.elapsed, waitCap)
	require.Less(t, second.elapsed, waitCap)
	for _, result := range []requestResult{first, second} {
		require.Equal(t, http.StatusOK, result.code)
		require.Equal(t, root, result.data.BeaconBlockRoot)
	}
	require.Zero(t, calls)
}

// Gloas attestation data uses index 1 for FULL blocks in the head's chain, 0 for EMPTY blocks or blocks from the
// attestation slot, and returns 503 for a FULL block whose payload is not verified.
func TestGetEthV1ValidatorAttestationDataGloasPayloadIndex(t *testing.T) {
	const attestationSlot = uint64(10)
	root := common.HexToHash("0xabcd")
	for _, tt := range []struct {
		name       string
		blockSlot  uint64
		status     cltypes.PayloadStatus
		verified   bool
		childHead  bool // the selected head is a child of the attested block
		cached     bool
		headErr    bool
		forkChoice bool
		wantStatus int
		wantIndex  string
	}{
		{name: "older FULL head", blockSlot: attestationSlot - 2, status: cltypes.PayloadStatusFull, verified: true, cached: true, wantStatus: http.StatusOK, wantIndex: "1"},
		{name: "older EMPTY head", blockSlot: attestationSlot - 2, status: cltypes.PayloadStatusEmpty, cached: true, wantStatus: http.StatusOK, wantIndex: "0"},
		{name: "block of the attestation slot", blockSlot: attestationSlot, status: cltypes.PayloadStatusFull, verified: true, cached: true, wantStatus: http.StatusOK, wantIndex: "0"},
		{name: "FULL in the head's chain", blockSlot: attestationSlot - 2, status: cltypes.PayloadStatusFull, verified: true, childHead: true, cached: true, wantStatus: http.StatusOK, wantIndex: "1"},
		{name: "EMPTY in the head's chain", blockSlot: attestationSlot - 2, status: cltypes.PayloadStatusEmpty, childHead: true, cached: true, wantStatus: http.StatusOK, wantIndex: "0"},
		{name: "optimistic FULL head", blockSlot: attestationSlot - 2, status: cltypes.PayloadStatusFull, cached: true, wantStatus: http.StatusServiceUnavailable},
		{name: "optimistic FULL in the head's chain", blockSlot: attestationSlot - 2, status: cltypes.PayloadStatusFull, childHead: true, wantStatus: http.StatusServiceUnavailable},
		{name: "head unavailable", blockSlot: attestationSlot - 2, status: cltypes.PayloadStatusFull, verified: true, cached: true, headErr: true, wantStatus: http.StatusServiceUnavailable},
		{name: "head unavailable, block of the attestation slot", blockSlot: attestationSlot, status: cltypes.PayloadStatusFull, verified: true, cached: true, headErr: true, wantStatus: http.StatusOK, wantIndex: "0"},
		{name: "older FULL head from fork choice", blockSlot: attestationSlot - 2, status: cltypes.PayloadStatusFull, verified: true, forkChoice: true, wantStatus: http.StatusOK, wantIndex: "1"},
		{name: "older EMPTY head from fork choice", blockSlot: attestationSlot - 2, status: cltypes.PayloadStatusEmpty, forkChoice: true, wantStatus: http.StatusOK, wantIndex: "0"},
		{name: "block of the attestation slot from fork choice", blockSlot: attestationSlot, status: cltypes.PayloadStatusFull, verified: true, forkChoice: true, wantStatus: http.StatusOK, wantIndex: "0"},
		{name: "optimistic FULL head from fork choice", blockSlot: attestationSlot - 2, status: cltypes.PayloadStatusFull, forkChoice: true, wantStatus: http.StatusServiceUnavailable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, _, headState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
			handler.importWait = 20 * time.Millisecond
			cfg := handler.beaconChainCfg
			cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0, 0, 0, 0, 0
			cfg.InitializeForkSchedule()
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentSlot().Return(attestationSlot).AnyTimes()
			handler.ethClock = clock
			data := solid.AttestationData{Slot: attestationSlot, BeaconBlockRoot: root}
			handler.attestationProducer = cachedAttestationDataProducer{data: data, cached: tt.cached}
			if tt.forkChoice {
				handler.attestationProducer = cachedAttestationDataProducer{cached: true}
				fcu.AttestationDataFn = func(headRoot common.Hash, slot uint64) (solid.AttestationData, bool) {
					require.Equal(t, root, headRoot)
					require.Equal(t, attestationSlot, slot)
					return data, true
				}
			}
			fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: tt.blockSlot}
			fcu.VerifiedPayloads = map[common.Hash]bool{root: tt.verified}
			fcu.HeadVal = root
			fcu.HeadSlotVal = tt.blockSlot
			fcu.HeadPayloadStatusVal = tt.status
			if tt.childHead {
				fcu.HeadVal = common.HexToHash("0xbeef")
				fcu.HeadSlotVal = tt.blockSlot + 1
				fcu.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
				fcu.Ancestors = map[uint64]forkchoice.ForkChoiceNode{tt.blockSlot: {Root: root, PayloadStatus: tt.status}}
			}
			require.NoError(t, syncedData.OnHeadStateWithBlockRoot(headState, fcu.HeadVal))
			wantErr := "payload of the beacon block root is not verified"
			if tt.headErr {
				wantErr = "fork-choice head unavailable"
				fcu.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
					return forkchoice.ForkChoiceNode{}, 0, errors.New("head lookup failed")
				}
			}
			// The served data is pinned in the aggregation pool, with the index the validator signs.
			aggregatePool := aggregation_mock.NewMockAggregationPool(gomock.NewController(t))
			var pinned *solid.AttestationData
			if tt.wantStatus == http.StatusOK {
				aggregatePool.EXPECT().PinAttestationData(gomock.Any()).DoAndReturn(func(data *solid.AttestationData) error {
					copied := *data // the data as pinned, not as the handler may change it later
					pinned = &copied
					return nil
				})
			}
			handler.aggregatePool = aggregatePool
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				fmt.Sprintf("/eth/v1/validator/attestation_data?slot=%d&committee_index=3", attestationSlot), http.NoBody)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			require.Equal(t, tt.wantStatus, recorder.Code, recorder.Body.String())
			if tt.wantStatus == http.StatusOK {
				require.Contains(t, recorder.Body.String(), `"index":"`+tt.wantIndex+`"`)
				require.NotNil(t, pinned)
				require.Equal(t, root, pinned.BeaconBlockRoot)
				require.Equal(t, tt.wantIndex, strconv.FormatUint(pinned.CommitteeIndex, 10))
			} else {
				require.Contains(t, recorder.Body.String(), wantErr)
			}
		})
	}
}

func TestGetEthV1ValidatorAttestationDataGloasFallbackKeepsRequestHead(t *testing.T) {
	const attestationSlot = uint64(10)
	root := common.HexToHash("0xabcd")
	childRoot := common.HexToHash("0x1111")
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	handler.aggregatePool = nil
	cfg := handler.beaconChainCfg
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0, 0, 0, 0, 0
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().Return(attestationSlot).AnyTimes()
	handler.ethClock = clock
	handler.attestationProducer = cachedAttestationDataProducer{
		data:   solid.AttestationData{Slot: attestationSlot, BeaconBlockRoot: root},
		cached: true,
	}
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: attestationSlot - 1}
	fcu.VerifiedPayloads = map[common.Hash]bool{root: true}
	fcu.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
		attestationSlot - 1: {Root: root, PayloadStatus: cltypes.PayloadStatusEmpty},
	}
	fcu.AttestationDataFn = func(common.Hash, uint64) (solid.AttestationData, bool) {
		return solid.AttestationData{}, false
	}
	tryHeadCalls := 0
	fcu.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
		tryHeadCalls++
		if tryHeadCalls == 1 {
			return forkchoice.ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusFull}, true
		}
		return forkchoice.ForkChoiceNode{Root: childRoot, PayloadStatus: cltypes.PayloadStatusEmpty}, true
	}

	status, data := requestAttestationData(t, handler, t.Context(), attestationSlot)

	require.Equal(t, http.StatusOK, status)
	require.Equal(t, root, data.BeaconBlockRoot)
	require.Equal(t, uint64(1), data.CommitteeIndex)
	require.Equal(t, 1, tryHeadCalls)
}

func TestGetEthV1ValidatorAttestationDataGloasHeadReadDoesNotBlock(t *testing.T) {
	const (
		attestationSlot = uint64(10)
		waitCap         = 20 * time.Millisecond
		maxWait         = waitCap + 100*time.Millisecond
	)
	root := common.HexToHash("0xabcd")

	setup := func(t *testing.T) (*ApiHandler, *forkchoice_mock.ForkChoiceStorageMock, func(), *atomic.Int32) {
		t.Helper()
		_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
		handler.importWait = waitCap
		handler.aggregatePool = nil
		cfg := handler.beaconChainCfg
		cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0, 0, 0, 0, 0
		cfg.InitializeForkSchedule()
		clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
		clock.EXPECT().GetCurrentSlot().Return(attestationSlot).AnyTimes()
		handler.ethClock = clock
		handler.attestationProducer = cachedAttestationDataProducer{
			data:   solid.AttestationData{Slot: attestationSlot, BeaconBlockRoot: root},
			cached: true,
		}
		fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: attestationSlot - 1}
		fcu.VerifiedPayloads = map[common.Hash]bool{root: true}

		release := make(chan struct{})
		releaseHead := sync.OnceFunc(func() { close(release) })
		t.Cleanup(releaseHead)
		getHeadCalls := &atomic.Int32{}
		fcu.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
			getHeadCalls.Add(1)
			<-release
			return forkchoice.ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusFull}, attestationSlot - 1, nil
		}
		return handler, fcu, releaseHead, getHeadCalls
	}

	type result struct {
		status  int
		body    []byte
		elapsed time.Duration
	}
	request := func(t *testing.T, handler *ApiHandler) <-chan result {
		t.Helper()
		done := make(chan result, 1)
		go func() {
			start := time.Now()
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				fmt.Sprintf("/eth/v1/validator/attestation_data?slot=%d&committee_index=3", attestationSlot), http.NoBody))
			done <- result{status: recorder.Code, body: recorder.Body.Bytes(), elapsed: time.Since(start)}
		}()
		return done
	}
	wait := func(t *testing.T, done <-chan result, releaseHead func()) result {
		t.Helper()
		select {
		case got := <-done:
			return got
		case <-time.After(maxWait):
			releaseHead()
			select {
			case got := <-done:
				t.Fatalf("request exceeded %s: status %d, body %s", maxWait, got.status, got.body)
			case <-time.After(time.Second):
				t.Fatal("request did not return after the head read was released")
			}
			return result{}
		}
	}

	t.Run("unavailable", func(t *testing.T) {
		handler, fcu, releaseHead, getHeadCalls := setup(t)
		fcu.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
			return forkchoice.ForkChoiceNode{}, false
		}
		fcu.HighestSeenVal = attestationSlot - 1
		finishImport := fcu.BeginPayloadImport(attestationSlot)
		defer finishImport()

		got := wait(t, request(t, handler), releaseHead)

		require.Equal(t, http.StatusServiceUnavailable, got.status, string(got.body))
		require.GreaterOrEqual(t, got.elapsed, waitCap)
		require.Less(t, got.elapsed, maxWait)
		require.Zero(t, getHeadCalls.Load())
	})

	t.Run("available", func(t *testing.T) {
		handler, fcu, releaseHead, getHeadCalls := setup(t)
		var tryHeadCalls atomic.Int32
		fcu.TryGetHeadNodeFn = func() (forkchoice.ForkChoiceNode, bool) {
			tryHeadCalls.Add(1)
			return forkchoice.ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusFull}, true
		}
		fcu.AttestationDataFn = func(headRoot common.Hash, slot uint64) (solid.AttestationData, bool) {
			return solid.AttestationData{Slot: slot, BeaconBlockRoot: headRoot}, true
		}

		got := wait(t, request(t, handler), releaseHead)

		require.Equal(t, http.StatusOK, got.status, string(got.body))
		var response struct {
			Data solid.AttestationData `json:"data"`
		}
		require.NoError(t, json.Unmarshal(got.body, &response))
		require.Equal(t, uint64(1), response.Data.CommitteeIndex)
		require.Equal(t, int32(1), tryHeadCalls.Load())
		require.Zero(t, getHeadCalls.Load())
	})
}

// Before Electra the served data carries the requested committee index, so pins would grow with the
// requests; the pool uses pins only from Electra on, so none are made.
func TestGetEthV1ValidatorAttestationDataPinsOnlyFromElectra(t *testing.T) {
	const attestationSlot = uint64(10)
	for _, tc := range []struct {
		version clparams.StateVersion
		pins    bool
	}{
		{version: clparams.DenebVersion, pins: false},
		{version: clparams.ElectraVersion, pins: true},
	} {
		t.Run(tc.version.String(), func(t *testing.T) {
			_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
			cfg := handler.beaconChainCfg
			cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
			cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = cfg.FarFutureEpoch, cfg.FarFutureEpoch, cfg.FarFutureEpoch
			if tc.version == clparams.ElectraVersion {
				cfg.ElectraForkEpoch = 0
			}
			cfg.InitializeForkSchedule()
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentSlot().Return(attestationSlot).AnyTimes()
			handler.ethClock = clock
			handler.attestationProducer = cachedAttestationDataProducer{data: solid.AttestationData{Slot: attestationSlot}, cached: true}
			aggregatePool := aggregation_mock.NewMockAggregationPool(gomock.NewController(t))
			if tc.pins {
				// The served data, with data.index 0 from Electra on.
				aggregatePool.EXPECT().PinAttestationData(&solid.AttestationData{Slot: attestationSlot}).Return(nil).Times(1)
			}
			handler.aggregatePool = aggregatePool

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				fmt.Sprintf("/eth/v1/validator/attestation_data?slot=%d&committee_index=3", attestationSlot), http.NoBody))

			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		})
	}
}

// Attestation data for an optimistic block is a 503 at every fork, and is not pinned for aggregation.
func TestGetEthV1ValidatorAttestationDataRefusesOptimisticBlock(t *testing.T) {
	const attestationSlot = uint64(10)
	optimisticRoot, validRoot := common.Hash{1}, common.Hash{2}
	for _, tc := range []struct {
		name  string
		gloas bool
		root  common.Hash
		code  int
	}{
		{name: "optimistic", root: optimisticRoot, code: http.StatusServiceUnavailable},
		{name: "not optimistic", root: validRoot, code: http.StatusOK},
		{name: "optimistic at a Gloas slot", gloas: true, root: optimisticRoot, code: http.StatusServiceUnavailable},
		{name: "not optimistic at a Gloas slot", gloas: true, root: validRoot, code: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
			cfg := handler.beaconChainCfg
			cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
			cfg.FuluForkEpoch, cfg.GloasForkEpoch = cfg.FarFutureEpoch, cfg.FarFutureEpoch
			if tc.gloas {
				cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0
			}
			cfg.InitializeForkSchedule()
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentSlot().Return(attestationSlot).AnyTimes()
			handler.ethClock = clock
			data := solid.AttestationData{Slot: attestationSlot, BeaconBlockRoot: tc.root}
			handler.attestationProducer = cachedAttestationDataProducer{data: data, cached: true}
			aggregatePool := aggregation_mock.NewMockAggregationPool(gomock.NewController(t))
			if tc.code == http.StatusOK {
				aggregatePool.EXPECT().PinAttestationData(&data).Return(nil).Times(1)
			}
			handler.aggregatePool = aggregatePool
			fcu.IsRootOptimisticFn = func(root common.Hash) bool { return root == optimisticRoot }

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				fmt.Sprintf("/eth/v1/validator/attestation_data?slot=%d", attestationSlot), http.NoBody))

			require.Equal(t, tc.code, recorder.Code, recorder.Body.String())
			if tc.code != http.StatusOK {
				require.Contains(t, recorder.Body.String(), "optimistic")
			}
		})
	}
}

// A requested slot far ahead must be rejected before the head state is advanced slot by slot to it.
func TestGetEthV3ValidatorBlockRejectsFarFutureSlot(t *testing.T) {
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().Return(uint64(100)).AnyTimes()
	cfg := clparams.MainnetBeaconConfig
	handler := &ApiHandler{ethClock: clock, beaconChainCfg: &cfg}

	slot := fmt.Sprint(uint64(math.MaxUint64))
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		"/eth/v3/validator/blocks/"+slot+"?randao_reveal="+(common.Bytes96{}).String(), http.NoBody)
	routeContext := chi.NewRouteContext()
	routeContext.URLParams.Add("slot", slot)
	request = request.WithContext(context.WithValue(request.Context(), chi.RouteCtxKey, routeContext))

	_, err := handler.GetEthV3ValidatorBlock(httptest.NewRecorder(), request)
	var endpointErr *beaconhttp.EndpointError
	require.ErrorAs(t, err, &endpointErr)
	require.Equal(t, http.StatusBadRequest, endpointErr.Code)
}

func TestCheckBlockProductionSlot(t *testing.T) {
	const current = 100
	require.NoError(t, checkBlockProductionSlot(current-1, current), "a past slot keeps today's behaviour")
	require.NoError(t, checkBlockProductionSlot(current, current))
	require.NoError(t, checkBlockProductionSlot(current+1, current), "a validator may ask for the next slot")
	require.Error(t, checkBlockProductionSlot(current+2, current))
	require.Error(t, checkBlockProductionSlot(math.MaxUint64, current))
}

func (a *ApiHandler) broadcastBlock(ctx context.Context, blk *cltypes.SignedBeaconBlock, validation BlockPublishingValidation) error {
	return a.broadcastBlockWithIntegrationWait(ctx, blk, validation, true)
}
