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

package forkchoice

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	das_mock "github.com/erigontech/erigon/cl/das/mock_services"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state2 "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/optimistic"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/types"
)

const (
	admissionSigningKey = "01234567890123456789012345678901"
	otherSigningKey     = "abcdefghijklmnopqrstuvwxyz123456"
)

type failingUpdateDB struct {
	kv.RwDB
	fail  bool
	calls int
}

type blockingUpdateDB struct {
	kv.RwDB
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

type panickingUpdateDB struct {
	kv.RwDB
	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

type blockRefreshForkGraph struct {
	fork_graph.ForkGraph
	block    *cltypes.SignedBeaconBlock
	rejected bool
}

func (g blockRefreshForkGraph) IsEnvelopeRejected(common.Hash) bool { return g.rejected }

type dataAvailabilityForkGraph struct {
	fork_graph.ForkGraph
	state       *state2.CachingBeaconState
	stateErr    *error
	block       *cltypes.SignedBeaconBlock
	replayCalls *atomic.Int32
}

func (g dataAvailabilityForkGraph) IsEnvelopeRejected(common.Hash) bool { return false }

type persistedEnvelopeForkGraph struct {
	dataAvailabilityForkGraph
	hasEnvelope bool
	envelope    *cltypes.SignedExecutionPayloadEnvelope
}

func (g *persistedEnvelopeForkGraph) HasEnvelope(common.Hash) bool { return g.hasEnvelope }
func (g *persistedEnvelopeForkGraph) DumpEnvelopeOnDisk(_ common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) error {
	g.hasEnvelope = true
	g.envelope = envelope
	return nil
}

func (g *persistedEnvelopeForkGraph) ReadEnvelopeFromDisk(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	return g.envelope, nil
}
func (g *persistedEnvelopeForkGraph) IsBlockInvalid(common.Hash) bool          { return false }
func (g *persistedEnvelopeForkGraph) IsPayloadUnavailable(common.Hash) bool    { return false }
func (g *persistedEnvelopeForkGraph) ClearPayloadAccepted(common.Hash)         {}
func (g *persistedEnvelopeForkGraph) MarkPayloadUnavailable(common.Hash)       {}
func (g *persistedEnvelopeForkGraph) MarkPayloadAvailable(common.Hash)         {}
func (g *persistedEnvelopeForkGraph) MarkPayloadAccepted(common.Hash, bool)    {}
func (g *persistedEnvelopeForkGraph) PayloadAccepted(common.Hash) (bool, bool) { return false, false }

type admissionYieldForkGraph struct {
	dataAvailabilityForkGraph
	stateRead   chan struct{}
	once        sync.Once
	hasEnvelope atomic.Bool
}

type blockingValidationForkGraph struct {
	dataAvailabilityForkGraph
	blockedRoot common.Hash
	stateRead   chan struct{}
	release     chan struct{}
	once        sync.Once
}

type boundedGossipValidationForkGraph struct {
	dataAvailabilityForkGraph
	stateCopies  atomic.Int32
	activeCopies atomic.Int32
	peakCopies   atomic.Int32
	firstEntered chan struct{}
	releaseFirst chan struct{}
}

type panickingGossipValidationForkGraph struct {
	dataAvailabilityForkGraph
	panicIn string
}

type currentStateGossipValidationForkGraph struct {
	dataAvailabilityForkGraph
}

func (g currentStateGossipValidationForkGraph) CurrentStateLocked(common.Hash) *state2.CachingBeaconState {
	return g.state
}

func (currentStateGossipValidationForkGraph) ReplayState(common.Hash) (*state2.CachingBeaconState, error) {
	panic("unexpected state replay")
}

type concurrentPayloadValidationForkGraph struct {
	dataAvailabilityForkGraph
	stateReads  atomic.Int32
	bothRead    chan struct{}
	readOnce    sync.Once
	hasEnvelope atomic.Bool
	envelope    *cltypes.SignedExecutionPayloadEnvelope
	accepted    atomic.Bool
	verified    atomic.Bool
}

func (g *concurrentPayloadValidationForkGraph) ReplayState(common.Hash) (*state2.CachingBeaconState, error) {
	if g.stateReads.Add(1) == 2 {
		g.readOnce.Do(func() { close(g.bothRead) })
	}
	return g.state.Copy()
}

func (g *concurrentPayloadValidationForkGraph) HasEnvelope(common.Hash) bool {
	return g.hasEnvelope.Load()
}

func (g *concurrentPayloadValidationForkGraph) DumpEnvelopeOnDisk(_ common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) error {
	g.envelope = envelope
	g.hasEnvelope.Store(true)
	return nil
}

func (g *concurrentPayloadValidationForkGraph) ReadEnvelopeFromDisk(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	return g.envelope, nil
}

func (*concurrentPayloadValidationForkGraph) IsBlockInvalid(common.Hash) bool       { return false }
func (*concurrentPayloadValidationForkGraph) IsPayloadUnavailable(common.Hash) bool { return false }
func (g *concurrentPayloadValidationForkGraph) PayloadAccepted(common.Hash) (bool, bool) {
	return g.verified.Load(), g.accepted.Load()
}
func (*concurrentPayloadValidationForkGraph) MarkPayloadAvailable(common.Hash)   {}
func (*concurrentPayloadValidationForkGraph) MarkPayloadUnavailable(common.Hash) {}
func (g *concurrentPayloadValidationForkGraph) MarkPayloadAccepted(_ common.Hash, verified bool) {
	g.verified.Store(verified)
	g.accepted.Store(true)
}

func (g *concurrentPayloadValidationForkGraph) ClearPayloadAccepted(common.Hash) {
	g.accepted.Store(false)
	g.verified.Store(false)
}
func (*concurrentPayloadValidationForkGraph) MarkHeaderAsInvalid(common.Hash) {}

type admissionPersistingForkGraph struct {
	persistingEnvelopeForkGraph
	stateRead chan struct{}
	once      sync.Once
}
type commitmentFallbackForkGraph struct {
	persistingEnvelopeForkGraph
	blockReads atomic.Int32
}
type pendingCommitmentReadinessForkGraph struct {
	dataAvailabilityForkGraph
	header     *cltypes.BeaconBlockHeader
	stateReads atomic.Int32
}
type dumpFailingForkGraph struct {
	dataAvailabilityForkGraph
	err error
}

type failOnceEnvelopeForkGraph struct {
	persistingEnvelopeForkGraph
	err    error
	failed atomic.Bool
}

type hasEnvelopeCountdownForkGraph struct {
	*persistingEnvelopeForkGraph
	remaining atomic.Int32
}

type persistingEnvelopeForkGraph struct {
	dataAvailabilityForkGraph
	mu       sync.RWMutex
	envelope *cltypes.SignedExecutionPayloadEnvelope
	invalid  atomic.Bool
	accepted atomic.Bool
	verified atomic.Bool
	rejected sync.Map
}

type currentEnvelopeForkGraph struct {
	*persistingEnvelopeForkGraph
	root common.Hash
}

func (g *currentEnvelopeForkGraph) CurrentStateLocked(root common.Hash) *state2.CachingBeaconState {
	if root != g.root {
		return nil
	}
	return g.state
}

func (g *currentEnvelopeForkGraph) ReplayState(common.Hash) (*state2.CachingBeaconState, error) {
	return g.state.Copy()
}

type interleavingIndexRepairForkGraph struct {
	fork_graph.ForkGraph
	envelope *cltypes.SignedExecutionPayloadEnvelope
	started  chan struct{}
	release  chan struct{}
	reads    atomic.Int32
}

func (g *interleavingIndexRepairForkGraph) HasEnvelope(common.Hash) bool { return true }

func (g *interleavingIndexRepairForkGraph) IsEnvelopeRejected(common.Hash) bool { return false }

func (g *interleavingIndexRepairForkGraph) DumpEnvelopeOnDisk(_ common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) error {
	g.envelope = envelope
	return nil
}

func (g *interleavingIndexRepairForkGraph) ReadEnvelopeFromDisk(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	envelope := g.envelope
	if g.reads.Add(1) == 1 {
		close(g.started)
		<-g.release
	}
	return envelope, nil
}

func (*interleavingIndexRepairForkGraph) IsBlockInvalid(common.Hash) bool       { return false }
func (*interleavingIndexRepairForkGraph) IsPayloadUnavailable(common.Hash) bool { return false }
func (*interleavingIndexRepairForkGraph) PayloadAccepted(common.Hash) (bool, bool) {
	return false, false
}
func (*interleavingIndexRepairForkGraph) MarkPayloadAvailable(common.Hash)      {}
func (*interleavingIndexRepairForkGraph) MarkPayloadUnavailable(common.Hash)    {}
func (*interleavingIndexRepairForkGraph) MarkPayloadAccepted(common.Hash, bool) {}
func (*interleavingIndexRepairForkGraph) ClearPayloadAccepted(common.Hash)      {}
func (*interleavingIndexRepairForkGraph) MarkHeaderAsInvalid(common.Hash)       {}

func (g dataAvailabilityForkGraph) HasEnvelope(common.Hash) bool {
	return false
}

func (g dataAvailabilityForkGraph) CurrentStateLocked(common.Hash) *state2.CachingBeaconState {
	return nil
}

func (g dataAvailabilityForkGraph) ReplayState(common.Hash) (*state2.CachingBeaconState, error) {
	if g.replayCalls != nil {
		g.replayCalls.Add(1)
	}
	if g.stateErr != nil && *g.stateErr != nil {
		return nil, *g.stateErr
	}
	return g.state, nil
}

func (dataAvailabilityForkGraph) IsBlockInvalid(common.Hash) bool { return false }

func (dataAvailabilityForkGraph) RangeRetainedBlocks(func(common.Hash, *cltypes.BeaconBlock)) {}

func (g dataAvailabilityForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	return g.block, g.block != nil && root != g.block.Block.ParentRoot
}

func (g dataAvailabilityForkGraph) GetHeader(common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	if g.state == nil || g.block == nil || g.block.Block == nil {
		return nil, false
	}
	return &cltypes.BeaconBlockHeader{Slot: g.block.Block.Slot, Root: g.block.Block.StateRoot}, true
}

func (g *admissionYieldForkGraph) ReplayState(root common.Hash) (*state2.CachingBeaconState, error) {
	g.once.Do(func() { close(g.stateRead) })
	return g.dataAvailabilityForkGraph.ReplayState(root)
}

func (g *admissionPersistingForkGraph) ReplayState(root common.Hash) (*state2.CachingBeaconState, error) {
	g.once.Do(func() { close(g.stateRead) })
	return g.persistingEnvelopeForkGraph.ReplayState(root)
}

func (g *commitmentFallbackForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if g.blockReads.Add(1) == 1 {
		return nil, false
	}
	return g.dataAvailabilityForkGraph.GetBlock(root)
}

func (g *pendingCommitmentReadinessForkGraph) CurrentStateLocked(root common.Hash) *state2.CachingBeaconState {
	g.stateReads.Add(1)
	return g.dataAvailabilityForkGraph.CurrentStateLocked(root)
}

func (g *pendingCommitmentReadinessForkGraph) ReplayState(root common.Hash) (*state2.CachingBeaconState, error) {
	g.stateReads.Add(1)
	return g.dataAvailabilityForkGraph.ReplayState(root)
}

func (g *pendingCommitmentReadinessForkGraph) GetHeader(common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	return g.header, g.header != nil
}

func TestValidatePendingEnvelopeCommitmentsUsesHeaderAsReadinessMarker(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)

	t.Run("block without header is not ready", func(t *testing.T) {
		graph := &pendingCommitmentReadinessForkGraph{
			dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
		}
		f := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph}

		ready, err := f.validatePendingEnvelopeCommitments(envelope, false)

		require.NoError(t, err)
		require.False(t, ready)
		require.Zero(t, graph.stateReads.Load())
	})

	t.Run("header is ready without state load", func(t *testing.T) {
		graph := &pendingCommitmentReadinessForkGraph{
			dataAvailabilityForkGraph: dataAvailabilityForkGraph{block: block},
			header:                    &cltypes.BeaconBlockHeader{Root: block.Block.StateRoot},
		}
		f := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph}

		ready, err := f.validatePendingEnvelopeCommitments(envelope, false)

		require.NoError(t, err)
		require.True(t, ready)
		require.Zero(t, graph.stateReads.Load())
	})
}

func (g *admissionYieldForkGraph) HasEnvelope(common.Hash) bool {
	return g.hasEnvelope.Load()
}

func (g *blockingValidationForkGraph) ReplayState(root common.Hash) (*state2.CachingBeaconState, error) {
	if root == g.blockedRoot {
		g.once.Do(func() { close(g.stateRead) })
		<-g.release
	}
	return g.dataAvailabilityForkGraph.ReplayState(root)
}

func (g *boundedGossipValidationForkGraph) ReplayState(common.Hash) (*state2.CachingBeaconState, error) {
	active := g.activeCopies.Add(1)
	defer g.activeCopies.Add(-1)
	for {
		peak := g.peakCopies.Load()
		if active <= peak || g.peakCopies.CompareAndSwap(peak, active) {
			break
		}
	}
	if g.stateCopies.Add(1) == 1 {
		close(g.firstEntered)
		<-g.releaseFirst
	}
	return g.state.Copy()
}

func (g *panickingGossipValidationForkGraph) ReplayState(root common.Hash) (*state2.CachingBeaconState, error) {
	if g.panicIn == "state" {
		panic("injected state panic")
	}
	return g.dataAvailabilityForkGraph.ReplayState(root)
}

func (g *panickingGossipValidationForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if g.panicIn == "block" {
		panic("injected block panic")
	}
	return g.dataAvailabilityForkGraph.GetBlock(root)
}

func (g dumpFailingForkGraph) DumpEnvelopeOnDisk(common.Hash, *cltypes.SignedExecutionPayloadEnvelope) error {
	return g.err
}

func (g *failOnceEnvelopeForkGraph) DumpEnvelopeOnDisk(root common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) error {
	if g.failed.CompareAndSwap(false, true) {
		return g.err
	}
	return g.persistingEnvelopeForkGraph.DumpEnvelopeOnDisk(root, envelope)
}

func (g *hasEnvelopeCountdownForkGraph) HasEnvelope(root common.Hash) bool {
	if g.remaining.Add(-1) < 0 {
		return false
	}
	return g.persistingEnvelopeForkGraph.HasEnvelope(root)
}

func (g *hasEnvelopeCountdownForkGraph) ReadEnvelopeFromDisk(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	if g.remaining.Load() <= 0 {
		return nil, errors.New("envelope pruned after countdown")
	}
	return g.persistingEnvelopeForkGraph.ReadEnvelopeFromDisk(root)
}

func (g *persistingEnvelopeForkGraph) HasEnvelope(common.Hash) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.envelope != nil
}

func (g *persistingEnvelopeForkGraph) RejectEnvelope(root common.Hash) bool {
	g.rejected.Store(root, struct{}{})
	return true
}

func (g *persistingEnvelopeForkGraph) IsEnvelopeRejected(root common.Hash) bool {
	_, rejected := g.rejected.Load(root)
	return rejected
}

func (g *persistingEnvelopeForkGraph) DumpEnvelopeOnDisk(_ common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.envelope = envelope
	return nil
}

func (g *persistingEnvelopeForkGraph) ReadEnvelopeFromDisk(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.envelope, nil
}

func (g *persistingEnvelopeForkGraph) IsBlockInvalid(common.Hash) bool { return g.invalid.Load() }
func (*persistingEnvelopeForkGraph) IsPayloadUnavailable(common.Hash) bool {
	return false
}

func (g *persistingEnvelopeForkGraph) PayloadAccepted(common.Hash) (bool, bool) {
	return g.verified.Load(), g.accepted.Load()
}
func (*persistingEnvelopeForkGraph) MarkPayloadAvailable(common.Hash)   {}
func (*persistingEnvelopeForkGraph) MarkPayloadUnavailable(common.Hash) {}
func (g *persistingEnvelopeForkGraph) MarkPayloadAccepted(_ common.Hash, verified bool) {
	g.verified.Store(verified)
	g.accepted.Store(true)
}

func (g *persistingEnvelopeForkGraph) ClearPayloadAccepted(common.Hash) {
	g.verified.Store(false)
	g.accepted.Store(false)
}

func (g *persistingEnvelopeForkGraph) MarkHeaderAsInvalid(common.Hash) {
	g.invalid.Store(true)
	g.ClearPayloadAccepted(common.Hash{})
}

func (g blockRefreshForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	return g.block, g.block != nil && root != g.block.Block.ParentRoot
}

func (blockRefreshForkGraph) CurrentStateLocked(common.Hash) *state2.CachingBeaconState {
	return nil
}

func (blockRefreshForkGraph) ReplayState(common.Hash) (*state2.CachingBeaconState, error) {
	panic("refresh must not replay state")
}

func (db *panickingUpdateDB) Update(ctx context.Context, f func(kv.RwTx) error) error {
	if db.calls.Add(1) == 1 {
		close(db.started)
		<-db.release
		panic("injected update panic")
	}
	return db.RwDB.Update(ctx, f)
}

type observedContext struct {
	context.Context
	doneObserved chan struct{}
	once         sync.Once
}

func (ctx *observedContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.doneObserved) })
	return ctx.Context.Done()
}

func (db *blockingUpdateDB) Update(ctx context.Context, f func(kv.RwTx) error) error {
	if db.calls.Add(1) == 1 {
		close(db.started)
		select {
		case <-db.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return db.RwDB.Update(ctx, f)
}

func (db *failingUpdateDB) Update(ctx context.Context, f func(kv.RwTx) error) error {
	db.calls++
	if db.fail {
		return errors.New("injected update failure")
	}
	return db.RwDB.Update(ctx, f)
}

type pendingRetryForkGraph struct {
	fork_graph.ForkGraph
	completed         common.Hash
	completedEnvelope *cltypes.SignedExecutionPayloadEnvelope
	completedBlock    *cltypes.SignedBeaconBlock
}

type transientViewDB struct {
	kv.RwDB
	fail atomic.Bool
}

func (db *transientViewDB) View(ctx context.Context, f func(kv.Tx) error) error {
	if db.fail.Load() {
		return errors.New("injected view failure")
	}
	return db.RwDB.View(ctx, f)
}

type transientEnvelopeReadForkGraph struct {
	pendingRetryForkGraph
	fail atomic.Bool
}

type transientPersistingEnvelopeReadForkGraph struct {
	persistingEnvelopeForkGraph
	fail atomic.Bool
}

type countingEnvelopeReadForkGraph struct {
	pendingRetryForkGraph
	failFirstRead func() error
	reads         atomic.Int32
}

type admissionEnvelopeReadForkGraph struct {
	fork_graph.ForkGraph
	hasEnvelope atomic.Bool
}

func (g *admissionEnvelopeReadForkGraph) HasEnvelope(common.Hash) bool {
	return g.hasEnvelope.Load()
}

type replacingPendingForkGraph struct {
	fork_graph.ForkGraph
	replace func()
}

type missingBlockForkGraph struct {
	pendingRetryForkGraph
	state *state2.CachingBeaconState
}

func TestEnvelopeGossipClaimTreatsPersistedPresenceAsSeenWithoutReading(t *testing.T) {
	graph := &admissionEnvelopeReadForkGraph{}
	graph.hasEnvelope.Store(true)
	store := &ForkChoiceStore{forkGraph: graph}
	root := common.HexToHash("0x1234")

	_, err := store.ClaimExecutionPayloadEnvelopeForGossip(t.Context(), root, 42)

	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeAlreadySeen)
	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeLookupRequired)
	_, err = store.envelopeGossipAdmissions.TryClaim(root, 42)
	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeAlreadySeen)
}

func TestEnvelopeGossipTryClaimSeesPersistedEnvelopeWhenAdmissionIsSaturated(t *testing.T) {
	graph := &admissionEnvelopeReadForkGraph{}
	graph.hasEnvelope.Store(true)
	store := &ForkChoiceStore{forkGraph: graph}
	tokens := make([]ExecutionPayloadEnvelopeAdmissionToken, 0, maxInflightExecutionPayloadEnvelopes)
	for i := range maxInflightExecutionPayloadEnvelopes {
		token, err := store.envelopeGossipAdmissions.TryClaim(common.Hash{byte(i), byte(i >> 8)}, uint64(i))
		require.NoError(t, err)
		tokens = append(tokens, token)
	}
	root := common.HexToHash("0xffff")

	_, err := store.TryClaimExecutionPayloadEnvelopeForGossip(root, 42)

	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeAlreadySeen)
	require.NotErrorIs(t, err, ErrExecutionPayloadEnvelopeAdmissionBusy)
	for _, token := range tokens {
		store.envelopeGossipAdmissions.Finish(token, false)
	}
	token, err := store.envelopeGossipAdmissions.TryClaim(root, 42)
	require.NoError(t, err)
	store.envelopeGossipAdmissions.Finish(token, false)
}

func (g replacingPendingForkGraph) GetHeader(common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	g.replace()
	return nil, false
}

func (g replacingPendingForkGraph) CurrentStateLocked(common.Hash) *state2.CachingBeaconState {
	return nil
}

func (g replacingPendingForkGraph) ReplayState(common.Hash) (*state2.CachingBeaconState, error) {
	g.replace()
	return nil, nil
}

func (g replacingPendingForkGraph) HasEnvelope(common.Hash) bool        { return false }
func (g replacingPendingForkGraph) IsEnvelopeRejected(common.Hash) bool { return false }

func (g missingBlockForkGraph) ReplayState(common.Hash) (*state2.CachingBeaconState, error) {
	return g.state, nil
}

func (g missingBlockForkGraph) GetBlock(common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	return nil, false
}

func (g *transientEnvelopeReadForkGraph) ReadEnvelopeFromDisk(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	if g.fail.Load() {
		return nil, errors.New("injected envelope read failure")
	}
	return g.pendingRetryForkGraph.ReadEnvelopeFromDisk(root)
}

func (g *transientPersistingEnvelopeReadForkGraph) ReadEnvelopeFromDisk(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	if g.fail.Load() {
		return nil, errors.New("injected envelope read failure")
	}
	return g.persistingEnvelopeForkGraph.ReadEnvelopeFromDisk(root)
}

func (g *countingEnvelopeReadForkGraph) ReadEnvelopeFromDisk(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	if g.reads.Add(1) == 1 && g.failFirstRead != nil {
		return nil, g.failFirstRead()
	}
	return g.pendingRetryForkGraph.ReadEnvelopeFromDisk(root)
}

func TestApplyLocalSelfBuildEnvelopeRejectsNilPayloadAtIngress(t *testing.T) {
	f := &ForkChoiceStore{}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{}}

	require.ErrorContains(t, f.ApplyLocalSelfBuildEnvelope(context.Background(), envelope), "nil payload")
}

func validIngressEnvelope(cfg *clparams.BeaconChainConfig, blockRoot common.Hash) *cltypes.SignedExecutionPayloadEnvelope {
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
	envelope.Message.BeaconBlockRoot = blockRoot
	envelope.Message.Payload.Extra = solid.NewExtraData()
	envelope.Message.Payload.Transactions = &solid.TransactionsSSZ{}
	envelope.Message.Payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	return envelope
}

func (g pendingRetryForkGraph) HasEnvelope(root common.Hash) bool   { return root == g.completed }
func (g pendingRetryForkGraph) IsBlockInvalid(common.Hash) bool     { return false }
func (g pendingRetryForkGraph) IsEnvelopeRejected(common.Hash) bool { return false }
func (g pendingRetryForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	return g.completedBlock, root == g.completed && g.completedBlock != nil
}

func (g pendingRetryForkGraph) GetHeader(common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	return nil, false
}

func (g pendingRetryForkGraph) ReadEnvelopeFromDisk(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	if root != g.completed {
		return nil, nil
	}
	return g.completedEnvelope, nil
}

func (g pendingRetryForkGraph) CurrentStateLocked(common.Hash) *state2.CachingBeaconState {
	return nil
}

func (g pendingRetryForkGraph) ReplayState(common.Hash) (*state2.CachingBeaconState, error) {
	return nil, nil
}

func TestApplyPendingEnvelopeDoesNotIndexConcurrentWinner(t *testing.T) {
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	blockRoot := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: blockRoot}}
	pending.Add(blockRoot, envelope)
	f := &ForkChoiceStore{
		forkGraph:        payloadVoteForkGraph{hasEnvelope: true},
		pendingEnvelopes: pending,
	}

	appliedEnvelope, _, _ := f.applyPendingEnvelope(context.Background(), blockRoot, false)
	require.Nil(t, appliedEnvelope)
	require.False(t, pending.Contains(blockRoot))
}

func TestApplyPendingEnvelopeDropsHardFailure(t *testing.T) {
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	blockRoot := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{}
	pending.Add(blockRoot, envelope)
	f := &ForkChoiceStore{
		forkGraph:                      payloadVoteForkGraph{},
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
	}

	appliedEnvelope, _, _ := f.applyPendingEnvelope(context.Background(), blockRoot, false)
	require.Nil(t, appliedEnvelope)
	require.False(t, pending.Contains(blockRoot))
}

func TestPendingExecutionPayloadRejectsInvalidCommitmentsBeforePersistence(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	envelope.Message.Payload.GasUsed++
	resignAdmissionEnvelope(t, cfg, blockState, envelope)
	root := envelope.Message.BeaconBlockRoot
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	pending.Add(root, envelope)
	graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	f := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph, pendingEnvelopes: pending}

	f.applyPendingEnvelope(t.Context(), root, false)
	require.False(t, pending.Contains(root))
	require.False(t, graph.HasEnvelope(root))
}

func TestPendingEnvelopeErrorClassification(t *testing.T) {
	f := &ForkChoiceStore{beaconCfg: &clparams.MainnetBeaconConfig}
	f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 2})
	recent := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	recent.Message.Payload.SlotNumber = 64
	stale := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	stale.Message.Payload.SlotNumber = 63
	require.True(t, f.retryPendingEnvelopeError(errors.New("temporary disk failure"), nil))
	require.True(t, f.retryPendingEnvelopeError(errors.New("temporary disk failure"), stale))
	require.True(t, f.retryPendingEnvelopeError(fmt.Errorf("%w: %w", ErrPayloadValidationInterrupted, context.Canceled), recent))
	require.False(t, f.retryPendingEnvelopeError(fmt.Errorf("%w: %w", ErrPayloadValidationInterrupted, context.Canceled), stale))
	require.True(t, f.retryPendingEnvelopeError(ErrEIP7594ColumnDataNotAvailable, recent))
	require.False(t, f.retryPendingEnvelopeError(ErrEIP7594ColumnDataNotAvailable, stale))
	require.False(t, f.retryPendingEnvelopeError(fmt.Errorf("%w: bad signature", ErrInvalidExecutionPayloadEnvelope), nil))
}

func TestOnExecutionPayloadRetainsEnvelopeWhenColumnDataIsUnavailable(t *testing.T) {
	ctrl := gomock.NewController(t)
	cfg, blockState, block, envelope := validBlobEnvelopeFixture(t)
	blockRoot := envelope.Message.BeaconBlockRoot
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	peerDas := das_mock.NewMockPeerDas(ctrl)
	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, blockRoot).Return(false, nil)
	syncedData := synced_data.NewSyncedDataManager(cfg, true)
	var stateErr error
	f := &ForkChoiceStore{
		forkGraph: dataAvailabilityForkGraph{
			state:    blockState,
			stateErr: &stateErr,
			block:    block,
		},
		beaconCfg:                      cfg,
		peerDas:                        peerDas,
		syncedDataManager:              syncedData,
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
	}

	err = f.OnExecutionPayload(context.Background(), envelope, true, false)
	require.ErrorIs(t, err, ErrEIP7594ColumnDataNotAvailable)
	retained, ok := pending.Peek(blockRoot)
	require.True(t, ok)
	require.Same(t, envelope, retained)

	stateErr = errors.New("temporary state read failure")
	replacement := validIngressEnvelope(cfg, blockRoot)
	replacement.Message.Payload.SlotNumber = block.Block.Slot
	require.Error(t, f.OnExecutionPayload(context.Background(), replacement, false, false))
	retained, ok = pending.Peek(blockRoot)
	require.True(t, ok)
	require.Same(t, envelope, retained)
}

func TestOnExecutionPayloadRecordsFirstValidatedArrivalBeforeColumnAvailability(t *testing.T) {
	ctrl := gomock.NewController(t)
	cfg, blockState, block, envelope := validBlobEnvelopeFixture(t)
	blockRoot := envelope.Message.BeaconBlockRoot
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	peerDas := das_mock.NewMockPeerDas(ctrl)
	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, blockRoot).Return(false, nil).Times(2)
	f := &ForkChoiceStore{
		forkGraph:                      dataAvailabilityForkGraph{state: blockState, block: block},
		beaconCfg:                      cfg,
		peerDas:                        peerDas,
		syncedDataManager:              synced_data.NewSyncedDataManager(cfg, true),
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
	}
	firstArrival := time.Unix(1_700_000_000, 250_000_000)

	require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), envelope, true, true, firstArrival), ErrEIP7594ColumnDataNotAvailable)
	require.True(t, f.ExecutionPayloadReceivedBefore(blockRoot, firstArrival.Add(time.Nanosecond)))
	require.False(t, f.ExecutionPayloadReceivedBefore(blockRoot, firstArrival))

	require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), envelope, true, true, firstArrival.Add(10*time.Second)), ErrEIP7594ColumnDataNotAvailable)
	require.True(t, f.ExecutionPayloadReceivedBefore(blockRoot, firstArrival.Add(time.Nanosecond)))
}

func TestExecutionPayloadFirstArrivalSurvivesUnrelatedRoots(t *testing.T) {
	f := &ForkChoiceStore{}
	timelyRoot := common.Hash{0xff, 0xff}
	timelyArrival := time.Unix(1_700_000_000, 0)
	f.recordExecutionPayloadArrival(timelyRoot, 10, timelyArrival)

	for i := range queueCacheSize {
		root := common.Hash{byte(i), byte(i >> 8)}
		f.recordExecutionPayloadArrival(root, 10, timelyArrival.Add(time.Duration(i+1)*time.Millisecond))
	}

	require.True(t, f.ExecutionPayloadReceivedBefore(timelyRoot, timelyArrival.Add(time.Nanosecond)))
}

func gossipEnvelopeAt(root common.Hash, slot uint64) *cltypes.SignedExecutionPayloadEnvelope {
	return &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root, Payload: &cltypes.Eth1Block{SlotNumber: slot}}}
}

func requireGossipEnvelope(t *testing.T, f *ForkChoiceStore, root common.Hash, held bool) {
	t.Helper()
	_, ok := f.GetGossipEnvelope(root)
	require.Equal(t, held, ok, "root %x", root)
}

func TestGossipEnvelopesHaveTheBoundOfThePendingQueue(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	f := newBlockTestStore(t, anchor)
	slot := f.FinalizedSlot()
	for i := range queueCacheSize {
		f.RecordGossipEnvelope(gossipEnvelopeAt(common.Hash{byte(i)}, slot))
	}
	requireGossipEnvelope(t, f, common.Hash{}, true)

	f.RecordGossipEnvelope(gossipEnvelopeAt(common.Hash{queueCacheSize}, slot))
	requireGossipEnvelope(t, f, common.Hash{}, false)
	requireGossipEnvelope(t, f, common.Hash{1}, true)
	requireGossipEnvelope(t, f, common.Hash{queueCacheSize}, true)
}

func TestGossipEnvelopeIsHeldUntilItsSlotIsFinalized(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	f := newBlockTestStore(t, anchor)
	epoch := f.FinalizedCheckpoint().Epoch
	next := f.computeStartSlotAtEpoch(epoch + 1)
	f.RecordGossipEnvelope(gossipEnvelopeAt(common.Hash{1}, next-1))
	f.RecordGossipEnvelope(gossipEnvelopeAt(common.Hash{2}, next))
	requireGossipEnvelope(t, f, common.Hash{1}, true)

	f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: epoch + 1})
	f.RecordGossipEnvelope(gossipEnvelopeAt(common.Hash{3}, next+1))
	requireGossipEnvelope(t, f, common.Hash{1}, false)
	requireGossipEnvelope(t, f, common.Hash{2}, true)
}

type oneRootEnvelopeForkGraph struct {
	*persistingEnvelopeForkGraph
	root common.Hash
}

func (g oneRootEnvelopeForkGraph) HasEnvelope(root common.Hash) bool {
	return root == g.root && g.persistingEnvelopeForkGraph.HasEnvelope(root)
}

func TestGossipEnvelopeIsDroppedOnceOnDisk(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	f, graph := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
	root := envelope.Message.BeaconBlockRoot
	f.forkGraph = oneRootEnvelopeForkGraph{persistingEnvelopeForkGraph: graph, root: root}
	f.RecordGossipEnvelope(envelope)
	f.RecordGossipEnvelope(gossipEnvelopeAt(common.Hash{1}, envelope.Message.Payload.SlotNumber))
	requireGossipEnvelope(t, f, root, true)

	require.NoError(t, f.OnExecutionPayload(t.Context(), envelope, false, true))
	f.RecordGossipEnvelope(gossipEnvelopeAt(common.Hash{2}, envelope.Message.Payload.SlotNumber))
	requireGossipEnvelope(t, f, root, false)
	requireGossipEnvelope(t, f, common.Hash{1}, true)
}

func TestInvalidImportDropsItsGossipEnvelope(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	f, _ := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
	badSignature := *envelope
	signAdmissionEnvelopeWithKey(t, cfg, blockState, &badSignature, otherSigningKey)
	f.RecordGossipEnvelope(&badSignature)

	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), &badSignature, false, true), ErrInvalidExecutionPayloadEnvelope)
	requireGossipEnvelope(t, f, envelope.Message.BeaconBlockRoot, false)
}

func TestGossipEnvelopeWaitsForColumnsUntilARetryFindsItInvalid(t *testing.T) {
	f, block, available, _ := newColumnWaitingEnvelopeStore(t, func(g dataAvailabilityForkGraph) fork_graph.ForkGraph {
		return &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: g}
	})
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	f.finalizedCheckpoint.Store(solid.Checkpoint{})
	f.gossipEnvelopes, err = lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	envelope, ok := f.pendingEnvelopes.Peek(root)
	require.True(t, ok)
	f.RecordGossipEnvelope(envelope)
	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), envelope, true, true), ErrEIP7594ColumnDataNotAvailable)
	requireGossipEnvelope(t, f, root, true)
	f.RetryPendingExecutionPayloadEnvelopes(t.Context(), 1)
	requireGossipEnvelope(t, f, root, true)

	envelope.Signature[0] ^= 1
	*available = true
	f.RetryPendingExecutionPayloadEnvelopes(t.Context(), 1)
	require.False(t, f.pendingEnvelopes.Contains(root))
	requireGossipEnvelope(t, f, root, false)
}

func TestInvalidPayloadHidesGossipEnvelope(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	f, _ := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusInvalidated, &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{0x99}})
	f.engine = engine
	f.RecordGossipEnvelope(envelope)

	badSignature := *envelope
	signAdmissionEnvelopeWithKey(t, cfg, blockState, &badSignature, otherSigningKey)
	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), &badSignature, false, true), ErrInvalidExecutionPayloadEnvelope)
	held, ok := f.GetGossipEnvelope(root)
	require.True(t, ok, "a bad signature on another copy says nothing about the payload")
	require.Same(t, envelope, held)

	otherCopy := *envelope
	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), &otherCopy, false, true), ErrInvalidExecutionPayloadEnvelope)
	require.False(t, f.IsEnvelopeRejected(root))
	_, ok = f.GetGossipEnvelope(root)
	require.False(t, ok)
}

func TestCutOffBlockHidesGossipEnvelope(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cutOff func(v *viabilityTree, parent, child common.Hash)
	}{
		{name: "parent payload is invalid", cutOff: func(v *viabilityTree, parent, _ common.Hash) {
			v.store.RecordGloasPayloadResult(parent, &cltypes.Eth1Block{BlockHash: parent}, execution_client.PayloadStatusInvalidated, nil)
		}},
		{name: "parent payload is invalid and the block is pruned", cutOff: func(v *viabilityTree, parent, child common.Hash) {
			v.store.RecordGloasPayloadResult(parent, &cltypes.Eth1Block{BlockHash: parent}, execution_client.PayloadStatusInvalidated, nil)
			delete(v.graph.blocks, child)
		}},
		{name: "parent envelope is rejected", cutOff: func(v *viabilityTree, parent, _ common.Hash) {
			v.store.RejectEnvelope(parent)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := newViabilityTree(t)
			parentRoot, childRoot, emptyChildRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}
			v.add(parentRoot, v.justified.Root, 64, true, true)
			v.add(childRoot, parentRoot, 65, true, true)
			v.add(emptyChildRoot, parentRoot, 65, false, true)
			v.graph.noEnvelope = map[common.Hash]bool{childRoot: true, emptyChildRoot: true}
			var err error
			v.store.gossipEnvelopes, err = lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](2)
			require.NoError(t, err)
			for _, root := range []common.Hash{childRoot, emptyChildRoot} {
				v.store.RecordGossipEnvelope(&cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
					BeaconBlockRoot: root,
					Payload:         &cltypes.Eth1Block{BlockHash: root, ParentHash: v.graph.blocks[root].Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash},
				}})
			}
			full, ok := v.store.GetGossipEnvelope(childRoot)
			require.True(t, ok)
			empty, ok := v.store.GetGossipEnvelope(emptyChildRoot)
			require.True(t, ok)

			tc.cutOff(v, parentRoot, childRoot)

			deadline := time.Now()
			v.store.RecordKnownEnvelopeArrival(full, deadline.Add(-time.Millisecond))
			v.store.RecordKnownEnvelopeArrival(empty, deadline.Add(-time.Millisecond))
			require.False(t, v.store.ExecutionPayloadReceivedBefore(childRoot, deadline))
			require.True(t, v.store.ExecutionPayloadReceivedBefore(emptyChildRoot, deadline))

			requireGossipEnvelope(t, v.store, childRoot, false)
			requireGossipEnvelope(t, v.store, emptyChildRoot, true)
		})
	}
}

func TestRecordExecutionPayloadArrivalKeepsFirstArrival(t *testing.T) {
	f := &ForkChoiceStore{}
	root := common.Hash{1}
	first := time.Unix(1_700_000_000, 0)

	f.recordExecutionPayloadArrival(root, 10, first)
	f.recordExecutionPayloadArrival(root, 10, first.Add(time.Second))

	require.True(t, f.ExecutionPayloadReceivedBefore(root, first.Add(time.Nanosecond)))
}

func TestExecutionPayloadFirstArrivalPrunesWithForkGraphSlot(t *testing.T) {
	f := &ForkChoiceStore{}
	oldRoot := common.Hash{1}
	retainedRoot := common.Hash{2}
	arrival := time.Unix(1_700_000_000, 0)
	f.recordExecutionPayloadArrival(oldRoot, 10, arrival)
	f.recordExecutionPayloadArrival(retainedRoot, 11, arrival)

	f.pruneExecutionPayloadFirstSeen(11)

	require.False(t, f.ExecutionPayloadReceivedBefore(oldRoot, arrival.Add(time.Nanosecond)))
	require.True(t, f.ExecutionPayloadReceivedBefore(retainedRoot, arrival.Add(time.Nanosecond)))
}

func TestQueuePendingExecutionPayloadEnvelopeParksEnvelopeAndPreservesArrival(t *testing.T) {
	_, _, _, envelope := validAdmissionCancellationFixture(t)
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	f := &ForkChoiceStore{
		forkGraph:        dataAvailabilityForkGraph{},
		pendingEnvelopes: pending,
	}
	receivedAt := time.Unix(1_700_000_000, 250_000_000)

	later := *envelope
	f.QueuePendingExecutionPayloadEnvelope(&later, receivedAt.Add(time.Second))
	f.QueuePendingExecutionPayloadEnvelope(envelope, receivedAt)

	root := envelope.Message.BeaconBlockRoot
	require.True(t, f.HasPendingExecutionPayloadEnvelope(root))
	require.Equal(t, receivedAt, f.pendingEnvelopeReceivedAt(envelope, time.Time{}))
}

func TestOnExecutionPayloadDoesNotRecordInvalidEarlyEnvelope(t *testing.T) {
	ctrl := gomock.NewController(t)
	cfg, blockState, block, envelope := validBlobEnvelopeFixture(t)
	blockRoot := envelope.Message.BeaconBlockRoot
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	peerDas := das_mock.NewMockPeerDas(ctrl)
	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, blockRoot).Return(false, nil)
	f := &ForkChoiceStore{
		forkGraph:                      dataAvailabilityForkGraph{state: blockState, block: block},
		beaconCfg:                      cfg,
		peerDas:                        peerDas,
		syncedDataManager:              synced_data.NewSyncedDataManager(cfg, true),
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
	}
	early := time.Unix(1_700_000_000, 250_000_000)
	deadline := early.Add(time.Second)
	validSignature := envelope.Signature
	envelope.Signature[0] ^= 0xff

	require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), envelope, true, true, early), ErrInvalidExecutionPayloadEnvelope)
	require.False(t, f.ExecutionPayloadReceivedBefore(blockRoot, deadline))

	envelope.Signature = validSignature
	require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), envelope, true, true, deadline.Add(time.Second)), ErrEIP7594ColumnDataNotAvailable)
	require.False(t, f.ExecutionPayloadReceivedBefore(blockRoot, deadline))
}

func TestOnExecutionPayloadPreservesArrivalBeforeBlockValidation(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	blockRoot := envelope.Message.BeaconBlockRoot
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	graph := &persistedEnvelopeForkGraph{}
	f := newPayloadVoteTestStore(t, blockRoot, false, false)
	f.beaconCfg = cfg
	f.forkGraph = graph
	f.pendingEnvelopes = pending
	f.pendingLocalSelfBuildEnvelopes = local
	arrival := time.Unix(1_700_000_000, 250_000_000)
	deadline := arrival.Add(250 * time.Millisecond)

	require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), envelope, false, true, arrival), ErrIgnore)
	require.False(t, f.ExecutionPayloadReceivedBefore(blockRoot, deadline))

	graph.state = blockState
	graph.block = block
	f.RetryPendingExecutionPayloadEnvelopes(t.Context(), 1)
	require.False(t, pending.Contains(blockRoot))
	require.True(t, f.ExecutionPayloadReceivedBefore(blockRoot, deadline))
	require.False(t, f.ExecutionPayloadReceivedBefore(blockRoot, arrival))
}

type failingEnvelopeDumpForkGraph struct {
	persistedEnvelopeForkGraph
}

func (*failingEnvelopeDumpForkGraph) DumpEnvelopeOnDisk(common.Hash, *cltypes.SignedExecutionPayloadEnvelope) error {
	return errors.New("disk full")
}

func TestRetryDataAvailablePendingExecutionPayloadEnvelopesAppliesZeroBlobEnvelope(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	retryAt, err := lru.New[common.Hash, *pendingEnvelopeRetryBooking](queueCacheSize)
	require.NoError(t, err)
	dataGraph := dataAvailabilityForkGraph{state: blockState, block: block}
	f := newPayloadVoteTestStore(t, blockRoot, false, false)
	f.beaconCfg = cfg
	f.forkGraph = &failingEnvelopeDumpForkGraph{persistedEnvelopeForkGraph{dataAvailabilityForkGraph: dataGraph}}
	f.syncedDataManager = synced_data.NewSyncedDataManager(cfg, true)
	f.pendingEnvelopes = pending
	f.pendingLocalSelfBuildEnvelopes = local
	f.dataAvailableEnvelopeRetryAt = retryAt
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, blockRoot).Return(false, nil).AnyTimes()
	f.peerDas = peerDas

	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), envelope, true, true), ErrExecutionPayloadEnvelopePersistenceFailed)
	require.True(t, pending.Contains(blockRoot))

	graph := &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: dataGraph}
	f.forkGraph = graph
	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
	require.True(t, graph.HasEnvelope(blockRoot))
	require.False(t, pending.Contains(blockRoot))
}

// newColumnWaitingEnvelopeStore queues a valid envelope whose block has one blob commitment and no stored columns yet.
// Setting *available makes the columns appear; *probes counts data availability checks.
func newColumnWaitingEnvelopeStore(t *testing.T, newGraph func(dataAvailabilityForkGraph) fork_graph.ForkGraph) (f *ForkChoiceStore, block *cltypes.SignedBeaconBlock, available *bool, probes *int) {
	t.Helper()
	cfg, blockState, block, envelope := validBlobEnvelopeFixture(t)
	blockRoot := envelope.Message.BeaconBlockRoot
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	retryAt, err := lru.New[common.Hash, *pendingEnvelopeRetryBooking](queueCacheSize)
	require.NoError(t, err)
	f = newPayloadVoteTestStore(t, blockRoot, false, false)
	f.beaconCfg = cfg
	f.forkGraph = newGraph(dataAvailabilityForkGraph{state: blockState, block: block})
	f.syncedDataManager = synced_data.NewSyncedDataManager(cfg, true)
	f.pendingEnvelopes = pending
	f.pendingLocalSelfBuildEnvelopes = local
	f.dataAvailableEnvelopeRetryAt = retryAt
	f.emitters = beaconevents.NewEventEmitter()
	available, probes = new(bool), new(int)
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, blockRoot).DoAndReturn(func(uint64, common.Hash) (bool, error) {
		*probes++
		return *available, nil
	}).AnyTimes()
	f.peerDas = peerDas

	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), envelope, true, true), ErrEIP7594ColumnDataNotAvailable)
	require.True(t, pending.Contains(blockRoot))
	return f, block, available, probes
}

func TestOnExecutionPayloadWakesRetryWhenParkingForColumns(t *testing.T) {
	f, block, _, _ := newColumnWaitingEnvelopeStore(t, func(g dataAvailabilityForkGraph) fork_graph.ForkGraph {
		return &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: g}
	})
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	wake := f.PendingEnvelopeRetryWake()

	require.Len(t, wake, 1, "parking for missing columns wakes the retry")
	<-wake

	f.RetryPendingExecutionPayloadEnvelopes(t.Context(), 1)
	require.True(t, f.pendingEnvelopes.Contains(blockRoot), "columns are still missing")
	require.Empty(t, wake, "a retry does not wake itself")
}

func TestRetryDataAvailablePendingExecutionPayloadEnvelopesAppliesOnceColumnsArrive(t *testing.T) {
	graph := &persistedEnvelopeForkGraph{}
	f, block, available, _ := newColumnWaitingEnvelopeStore(t, func(g dataAvailabilityForkGraph) fork_graph.ForkGraph {
		graph.dataAvailabilityForkGraph = g
		return graph
	})
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
	require.True(t, f.pendingEnvelopes.Contains(blockRoot), "columns are still missing")
	f.dataAvailableEnvelopeRetryAt.Remove(blockRoot) // the probe interval has passed

	*available = true
	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot+1)
	require.True(t, f.pendingEnvelopes.Contains(blockRoot), "blocks before minSlot are left to chain tip sync")

	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
	require.False(t, f.pendingEnvelopes.Contains(blockRoot))
	require.True(t, graph.HasEnvelope(blockRoot))
}

func TestRetryPendingExecutionPayloadEnvelopesOnColumnsStoredIgnoresProbeBooking(t *testing.T) {
	graph := &persistedEnvelopeForkGraph{}
	f, block, available, _ := newColumnWaitingEnvelopeStore(t, func(g dataAvailabilityForkGraph) fork_graph.ForkGraph {
		graph.dataAvailabilityForkGraph = g
		return graph
	})
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot) // books a probe

	*available = true
	f.RetryPendingExecutionPayloadEnvelopesOnColumnsStored(t.Context(), block.Block.Slot+1)
	require.True(t, f.pendingEnvelopes.Contains(blockRoot), "blocks before minSlot are left to the poll")

	f.RetryPendingExecutionPayloadEnvelopesOnColumnsStored(t.Context(), block.Block.Slot)
	require.False(t, f.pendingEnvelopes.Contains(blockRoot))
	require.True(t, graph.HasEnvelope(blockRoot))
}

func TestRetryPendingExecutionPayloadEnvelopesOnColumnsStoredHonoursAttemptBooking(t *testing.T) {
	f, block, available, probes := newColumnWaitingEnvelopeStore(t, func(g dataAvailabilityForkGraph) fork_graph.ForkGraph {
		return &failingEnvelopeDumpForkGraph{persistedEnvelopeForkGraph{dataAvailabilityForkGraph: g}}
	})
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	*available = true
	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
	require.True(t, f.pendingEnvelopes.Contains(blockRoot), "a storage failure keeps the envelope queued")
	attemptProbes := *probes

	f.RetryPendingExecutionPayloadEnvelopesOnColumnsStored(t.Context(), block.Block.Slot)
	require.True(t, f.pendingEnvelopes.Contains(blockRoot))
	require.Equal(t, attemptProbes, *probes, "a column wake must not probe or repeat a failed attempt")
}

func TestRetryDataAvailablePendingExecutionPayloadEnvelopesPacesMissingDataProbes(t *testing.T) {
	f, block, _, probes := newColumnWaitingEnvelopeStore(t, func(g dataAvailabilityForkGraph) fork_graph.ForkGraph {
		return &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: g}
	})
	probesBefore := *probes

	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
	require.Equal(t, probesBefore+1, *probes)
	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
	require.Equal(t, probesBefore+1, *probes, "the next poll tick must not probe storage again")
}

func TestRetryDataAvailablePendingExecutionPayloadEnvelopesBacksOffAfterFailedAttempt(t *testing.T) {
	f, block, available, probes := newColumnWaitingEnvelopeStore(t, func(g dataAvailabilityForkGraph) fork_graph.ForkGraph {
		return &failingEnvelopeDumpForkGraph{persistedEnvelopeForkGraph{dataAvailabilityForkGraph: g}}
	})
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	*available = true

	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
	require.True(t, f.pendingEnvelopes.Contains(blockRoot), "a storage failure keeps the envelope queued")
	attemptProbes := *probes

	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
	require.True(t, f.pendingEnvelopes.Contains(blockRoot))
	require.Equal(t, attemptProbes, *probes, "the next poll tick must not repeat the failed attempt")
}

func TestInvalidPendingEnvelopeDoesNotPoisonLaterArrival(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	blockRoot := envelope.Message.BeaconBlockRoot
	invalid := *envelope
	invalid.Signature[0] ^= 0xff
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	graph := &persistedEnvelopeForkGraph{}
	f := newPayloadVoteTestStore(t, blockRoot, false, false)
	f.beaconCfg = cfg
	f.forkGraph = graph
	f.pendingEnvelopes = pending
	f.pendingLocalSelfBuildEnvelopes = local
	early := time.Unix(1_700_000_000, 250_000_000)
	deadline := early.Add(time.Second)
	late := deadline.Add(time.Nanosecond)

	require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), &invalid, false, true, early), ErrIgnore)
	require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), envelope, false, true, late), ErrIgnore)
	graph.state = blockState
	graph.block = block
	f.RetryPendingExecutionPayloadEnvelopes(t.Context(), 1)
	require.False(t, pending.Contains(blockRoot))
	require.False(t, f.ExecutionPayloadReceivedBefore(blockRoot, deadline))
}

func TestOnExecutionPayloadWithoutEngineMarksPayloadOptimistic(t *testing.T) {
	for _, tc := range []struct {
		name            string
		withEngine      bool
		validatePayload bool
	}{
		{name: "without engine", validatePayload: true},
		{name: "without EL validation", withEngine: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			envelope.Message.Payload.GasLimit = 36_000_000
			block.Block.Body.GetSignedExecutionPayloadBid().Message.GasLimit = envelope.Message.Payload.GasLimit
			rebindAdmissionPayload(t, blockState, block, envelope)
			resignAdmissionEnvelope(t, cfg, blockState, envelope)
			root := envelope.Message.BeaconBlockRoot
			f := newPayloadVoteTestStore(t, root, false, false)
			gasLimits, err := lru.New[common.Hash, uint64](1)
			require.NoError(t, err)
			f.executionPayloadGasLimit = gasLimits
			f.beaconCfg = cfg
			f.forkGraph = &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{
				state: blockState,
				block: block,
			}}
			if tc.withEngine {
				f.engine = execution_client.NewMockExecutionEngine(gomock.NewController(t))
			}

			require.NoError(t, f.OnExecutionPayload(t.Context(), envelope, false, tc.validatePayload))
			require.True(t, f.isPayloadAvailable(root))
			status, ok := f.GetRecentExecutionPayloadStatusByRoot(root)
			require.True(t, ok)
			require.Equal(t, execution_client.PayloadStatus(execution_client.PayloadStatusNotValidated), status)
			require.False(t, f.IsPayloadVerified(root))
			gasLimit, ok := f.GetExecutionPayloadGasLimit(envelope.Message.Payload.BlockHash)
			require.True(t, ok)
			require.Equal(t, envelope.Message.Payload.GasLimit, gasLimit)
			exits, ok := f.GetCachedParentBuilderExitRequests(root)
			require.True(t, ok)
			require.Empty(t, exits)
		})
	}
}

func TestRetryPendingExecutionPayloadEnvelopesDropsStaleStorageFailure(t *testing.T) {
	for _, localOrigin := range []bool{false, true} {
		t.Run(fmt.Sprintf("local=%t", localOrigin), func(t *testing.T) {
			blockRoot := common.HexToHash("0x1234")
			payload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
			payload.SlotNumber = 63
			envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
				BeaconBlockRoot: blockRoot,
				Payload:         payload,
			}}
			pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
			require.NoError(t, err)
			local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
			require.NoError(t, err)
			origin := pending
			if localOrigin {
				origin = local
			}
			origin.Add(blockRoot, envelope)
			stateErr := errors.New("persistent state read failure")
			f := &ForkChoiceStore{
				forkGraph:                      dataAvailabilityForkGraph{stateErr: &stateErr},
				beaconCfg:                      &clparams.MainnetBeaconConfig,
				pendingEnvelopes:               pending,
				pendingLocalSelfBuildEnvelopes: local,
			}
			f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 2})

			f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 1)
			require.False(t, origin.Contains(blockRoot))
		})
	}
}

func TestRetryPendingExecutionPayloadEnvelopesDropsMissingIndexRepairEnvelope(t *testing.T) {
	for _, localOrigin := range []bool{false, true} {
		t.Run(fmt.Sprintf("local=%t", localOrigin), func(t *testing.T) {
			pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			blockRoot := common.HexToHash("0x1234")
			origin := pending
			if localOrigin {
				origin = local
			}
			origin.Add(blockRoot, nil)
			f := &ForkChoiceStore{
				forkGraph:                      pendingRetryForkGraph{},
				pendingEnvelopes:               pending,
				pendingLocalSelfBuildEnvelopes: local,
			}

			f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 1)
			require.False(t, origin.Contains(blockRoot))
		})
	}
}

func TestRetryPendingExecutionPayloadEnvelopesCleansCompletedWork(t *testing.T) {
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](2)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	blockRoot := common.HexToHash("0x1234")
	otherRoot := common.HexToHash("0x5678")
	pending.Add(blockRoot, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: blockRoot}})
	pending.Add(otherRoot, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: otherRoot}})
	f := &ForkChoiceStore{
		forkGraph:                      payloadVoteForkGraph{hasEnvelope: true},
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
	}

	f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 1)
	require.Equal(t, 1, pending.Len())
}

func TestRetryPendingExecutionPayloadEnvelopesSharesBudgetAcrossOrigins(t *testing.T) {
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](2)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](2)
	require.NoError(t, err)
	localRoot := common.HexToHash("0x1234")
	gossipRoot := common.HexToHash("0x5678")
	local.Add(localRoot, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: localRoot}})
	pending.Add(gossipRoot, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: gossipRoot}})
	f := &ForkChoiceStore{
		forkGraph:                      payloadVoteForkGraph{hasEnvelope: true},
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
	}

	f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 2)
	require.Zero(t, local.Len())
	require.Zero(t, pending.Len())
}

func TestRetryPendingExecutionPayloadEnvelopesRotatesFailures(t *testing.T) {
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](3)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	roots := []common.Hash{common.HexToHash("0x1"), common.HexToHash("0x2"), common.HexToHash("0x3")}
	for _, root := range roots {
		envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
		envelope.Message.BeaconBlockRoot = root
		pending.Add(root, envelope)
	}
	completedEnvelope, ok := pending.Peek(roots[2])
	require.True(t, ok)
	f := &ForkChoiceStore{
		forkGraph:                      pendingRetryForkGraph{completed: roots[2], completedEnvelope: completedEnvelope},
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
	}

	f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 2)
	require.True(t, pending.Contains(roots[2]))
	f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 2)
	require.False(t, pending.Contains(roots[2]))
}

func TestRetryPendingExecutionPayloadEnvelopesDropsMissingBlockOlderThanFinality(t *testing.T) {
	for _, localOrigin := range []bool{false, true} {
		t.Run(fmt.Sprintf("local=%t", localOrigin), func(t *testing.T) {
			pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](3)
			require.NoError(t, err)
			local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](3)
			require.NoError(t, err)
			staleRoot := common.HexToHash("0x1234")
			boundaryRoot := common.HexToHash("0x3456")
			recentRoot := common.HexToHash("0x5678")
			stale := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
			stale.Message.BeaconBlockRoot = staleRoot
			stale.Message.Payload.SlotNumber = 63
			boundary := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
			boundary.Message.BeaconBlockRoot = boundaryRoot
			boundary.Message.Payload.SlotNumber = 64
			recent := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
			recent.Message.BeaconBlockRoot = recentRoot
			recent.Message.Payload.SlotNumber = 94
			origin := pending
			if localOrigin {
				origin = local
			}
			origin.Add(staleRoot, stale)
			origin.Add(boundaryRoot, boundary)
			origin.Add(recentRoot, recent)
			f := &ForkChoiceStore{
				beaconCfg:                      &clparams.MainnetBeaconConfig,
				forkGraph:                      pendingRetryForkGraph{},
				pendingEnvelopes:               pending,
				pendingLocalSelfBuildEnvelopes: local,
			}
			f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 2})

			f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 1)
			require.False(t, origin.Contains(staleRoot))
			require.True(t, origin.Contains(boundaryRoot))
			require.True(t, origin.Contains(recentRoot))
			f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 2)
			require.True(t, origin.Contains(boundaryRoot))
			require.True(t, origin.Contains(recentRoot))

			f.forkGraph = pendingRetryForkGraph{completed: recentRoot, completedEnvelope: recent}
			f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 2)
			require.True(t, origin.Contains(boundaryRoot))
			require.False(t, origin.Contains(recentRoot))
		})
	}
}

func TestRetryPendingExecutionPayloadEnvelopesDropsFarFutureSlot(t *testing.T) {
	for _, localOrigin := range []bool{false, true} {
		t.Run(fmt.Sprintf("local=%t", localOrigin), func(t *testing.T) {
			pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			blockRoot := common.HexToHash("0x1234")
			envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
			envelope.Message.BeaconBlockRoot = blockRoot
			clock := eth_clock.NewEthereumClock(0, common.Hash{}, &clparams.MainnetBeaconConfig)
			envelope.Message.Payload.SlotNumber = clock.GetCurrentSlot() + (uint64(1) << 62)
			origin := pending
			if localOrigin {
				origin = local
			}
			origin.Add(blockRoot, envelope)
			f := &ForkChoiceStore{
				beaconCfg:                      &clparams.MainnetBeaconConfig,
				ethClock:                       clock,
				forkGraph:                      pendingRetryForkGraph{},
				pendingEnvelopes:               pending,
				pendingLocalSelfBuildEnvelopes: local,
			}
			f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 2})

			f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 1)
			require.False(t, origin.Contains(blockRoot))
		})
	}
}

func TestRetryPendingExecutionPayloadEnvelopesKeepsNextSlotWithinClockDisparity(t *testing.T) {
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	blockRoot := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = blockRoot
	envelope.Message.Payload.SlotNumber = 101
	pending.Add(blockRoot, envelope)
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().Return(uint64(100))
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(uint64(101)).Return(true)
	f := &ForkChoiceStore{
		beaconCfg:                      &clparams.MainnetBeaconConfig,
		ethClock:                       clock,
		forkGraph:                      pendingRetryForkGraph{},
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
	}
	f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 2})

	f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 1)
	require.True(t, pending.Contains(blockRoot))
}

func TestMissingBlockExecutionPayloadEnvelopeQueuesAtIngress(t *testing.T) {
	for _, missingState := range []bool{false, true} {
		for _, localOrigin := range []bool{false, true} {
			t.Run(fmt.Sprintf("missing-state=%t/local=%t", missingState, localOrigin), func(t *testing.T) {
				pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
				require.NoError(t, err)
				local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
				require.NoError(t, err)
				blockRoot := common.HexToHash("0x1234")
				envelope := validIngressEnvelope(&clparams.MainnetBeaconConfig, blockRoot)
				var graph fork_graph.ForkGraph = missingBlockForkGraph{state: state2.New(&clparams.MainnetBeaconConfig)}
				if missingState {
					graph = pendingRetryForkGraph{}
				}
				f := &ForkChoiceStore{
					forkGraph:                      graph,
					beaconCfg:                      &clparams.MainnetBeaconConfig,
					pendingEnvelopes:               pending,
					pendingLocalSelfBuildEnvelopes: local,
				}

				if localOrigin {
					require.ErrorIs(t, f.ApplyLocalSelfBuildEnvelope(context.Background(), envelope), ErrIgnore)
					require.True(t, local.Contains(blockRoot))
				} else {
					require.ErrorIs(t, f.OnExecutionPayload(context.Background(), envelope, false, true), ErrIgnore)
					require.True(t, pending.Contains(blockRoot))
				}

				f.forkGraph = pendingRetryForkGraph{completed: blockRoot, completedEnvelope: envelope}
				f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 1)
				require.False(t, local.Contains(blockRoot))
				require.False(t, pending.Contains(blockRoot))
			})
		}
	}
}

func TestRetryPendingExecutionPayloadEnvelopesKeepsConcurrentReplacement(t *testing.T) {
	for _, localOrigin := range []bool{false, true} {
		t.Run(fmt.Sprintf("local=%t", localOrigin), func(t *testing.T) {
			pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			blockRoot := common.HexToHash("0x1234")
			stale := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
			stale.Message.BeaconBlockRoot = blockRoot
			stale.Message.Payload.SlotNumber = 63
			replacement := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
			replacement.Message.BeaconBlockRoot = blockRoot
			replacement.Message.Payload.SlotNumber = 64
			origin := pending
			if localOrigin {
				origin = local
			}
			origin.Add(blockRoot, stale)
			f := &ForkChoiceStore{
				beaconCfg:                      &clparams.MainnetBeaconConfig,
				pendingEnvelopes:               pending,
				pendingLocalSelfBuildEnvelopes: local,
			}
			f.forkGraph = replacingPendingForkGraph{replace: func() { origin.Add(blockRoot, replacement) }}
			f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 2})

			f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 1)
			queued, ok := origin.Peek(blockRoot)
			require.True(t, ok)
			require.Same(t, replacement, queued)
		})
	}
}

func TestRetryPendingExecutionPayloadEnvelopesHandlesMalformedEnvelope(t *testing.T) {
	for name, envelope := range map[string]*cltypes.SignedExecutionPayloadEnvelope{
		"nil message": {},
		"nil payload": {Message: &cltypes.ExecutionPayloadEnvelope{}},
	} {
		t.Run(name, func(t *testing.T) {
			pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			blockRoot := common.HexToHash("0x1234")
			if envelope.Message != nil {
				envelope.Message.BeaconBlockRoot = blockRoot
			}
			pending.Add(blockRoot, envelope)
			f := &ForkChoiceStore{
				beaconCfg:                      &clparams.MainnetBeaconConfig,
				forkGraph:                      pendingRetryForkGraph{},
				pendingEnvelopes:               pending,
				pendingLocalSelfBuildEnvelopes: local,
			}
			f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 2})

			require.NotPanics(t, func() {
				f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 1)
			})
			require.False(t, pending.Contains(blockRoot))
		})
	}
}

func TestPendingEnvelopeIndexWriteRetriesThroughOriginQueue(t *testing.T) {
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	blockRoot := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = blockRoot
	envelope.Message.Payload.BlockNumber = 42
	envelope.Message.Payload.BlockHash = common.HexToHash("0xabcd")
	pending.Add(blockRoot, envelope)
	db := &failingUpdateDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB), fail: true}
	f := &ForkChoiceStore{
		forkGraph:                      pendingRetryForkGraph{completed: blockRoot, completedEnvelope: envelope},
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
		db:                             db,
	}

	f.ProcessPendingExecutionPayloadEnvelope(context.Background(), blockRoot, false)
	require.False(t, pending.Contains(blockRoot))
	require.Len(t, f.envelopeIndexRepairs.repairs(), 1)
	require.Equal(t, 1, db.calls)
	db.fail = false
	f.RetryPendingExecutionPayloadEnvelopeIndices(context.Background(), 1)
	require.False(t, pending.Contains(blockRoot))
	require.Equal(t, 2, db.calls)
}

func TestIndexRepairSurvivesUnknownRootQueueAdmissions(t *testing.T) {
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	blockRoot := common.HexToHash("0x1234")
	persisted := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	persisted.Message.BeaconBlockRoot = blockRoot
	persisted.Message.Payload.BlockNumber = 42
	persisted.Message.Payload.BlockHash = common.HexToHash("0xabcd")
	pending.Add(blockRoot, nil)
	rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	db := &failingUpdateDB{RwDB: rwdb, fail: true}
	f := &ForkChoiceStore{
		forkGraph:                      pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted},
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
		db:                             db,
	}

	f.ProcessPendingExecutionPayloadEnvelope(context.Background(), blockRoot, false)
	require.False(t, pending.Contains(blockRoot))
	require.Len(t, f.envelopeIndexRepairs.repairs(), 1)
	for i := range queueCacheSize {
		root := common.BigToHash(new(big.Int).SetUint64(uint64(i + 1)))
		envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
		envelope.Message.BeaconBlockRoot = root
		pending.Add(root, envelope)
	}
	require.False(t, pending.Contains(blockRoot))

	db.fail = false
	f.RetryPendingExecutionPayloadEnvelopeIndices(context.Background(), 1)

	require.NoError(t, rwdb.View(context.Background(), func(tx kv.Tx) error {
		blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, blockRoot)
		require.NoError(t, err)
		require.NotNil(t, blockNumber)
		require.Equal(t, persisted.Message.Payload.BlockNumber, *blockNumber)
		blockHash, err := beacon_indicies.ReadExecutionBlockHash(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, persisted.Message.Payload.BlockHash, blockHash)
		return nil
	}))
}

func TestCombinedIndexRepairBacklogDoesNotBlockPersistence(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	root := common.Hash(envelope.Message.BeaconBlockRoot)
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	pendingLocal, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	eth2Roots, err := lru.New[common.Hash, common.Hash](queueCacheSize)
	require.NoError(t, err)
	graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	db := &failingUpdateDB{RwDB: rwdb, fail: true}
	f := &ForkChoiceStore{
		beaconCfg:                      cfg,
		forkGraph:                      graph,
		eth2Roots:                      eth2Roots,
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: pendingLocal,
		db:                             db,
	}
	for i := range envelopeIndexRepairCapacity {
		root := common.BigToHash(new(big.Int).SetUint64(uint64(i + 1)))
		_, ok := f.envelopeIndexRepairs.claim(root)
		require.True(t, ok)
	}

	err = f.OnExecutionPayload(context.Background(), envelope, false, false)

	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeIndicesPending)
	require.True(t, graph.HasEnvelope(root))
	require.True(t, pending.Contains(root))

	db.fail = false
	f.RetryPendingExecutionPayloadEnvelopes(context.Background(), 1)
	require.False(t, pending.Contains(root))
	require.NoError(t, rwdb.View(context.Background(), func(tx kv.Tx) error {
		blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, root)
		require.NoError(t, err)
		require.NotNil(t, blockNumber)
		require.Equal(t, envelope.Message.Payload.BlockNumber, *blockNumber)
		return nil
	}))
}

func TestIndexRepairGenerationDoesNotClearReplacement(t *testing.T) {
	var repairs envelopeIndexRepairTracker
	root := common.HexToHash("0x1234")
	first, ok := repairs.claim(root)
	require.True(t, ok)
	first = repairs.setValues(first, 1, 1, common.HexToHash("0x01"), common.Bytes96{1})
	repairs.complete(first)
	replacement, ok := repairs.claim(root)
	require.True(t, ok)
	require.NotEqual(t, first.generation, replacement.generation)

	repairs.complete(first)
	require.Equal(t, []envelopeIndexRepairToken{replacement}, repairs.repairs())
	repairs.complete(replacement)
	require.Empty(t, repairs.repairs())
}

func TestStaleIndexRepairValuesDoNotMutateReplacement(t *testing.T) {
	var repairs envelopeIndexRepairTracker
	root := common.HexToHash("0x1234")
	first, ok := repairs.claim(root)
	require.True(t, ok)
	repairs.complete(first)
	replacement, ok := repairs.claim(root)
	require.True(t, ok)

	stale := repairs.setValues(first, 99, 99, common.HexToHash("0x99"), common.Bytes96{9})

	require.Zero(t, stale.generation)
	require.Equal(t, []envelopeIndexRepairToken{replacement}, repairs.repairs())
}

func TestStaleIndexRepairCannotOverwriteConcurrentSuccessfulRepair(t *testing.T) {
	root := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = root
	envelope.Message.Payload.BlockNumber = 42
	envelope.Message.Payload.BlockHash = common.HexToHash("0xaaaa")
	graph := &interleavingIndexRepairForkGraph{
		envelope: envelope,
		started:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	eth2Roots, err := lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	f := &ForkChoiceStore{forkGraph: graph, db: db, eth2Roots: eth2Roots}
	_, ok := f.envelopeIndexRepairs.claim(root)
	require.True(t, ok)

	retryDone := make(chan struct{})
	go func() {
		f.RetryPendingExecutionPayloadEnvelopeIndices(context.Background(), 1)
		close(retryDone)
	}()
	<-graph.started
	require.NoError(t, f.StoreAnchorEnvelope(root, envelope))
	close(graph.release)
	<-retryDone

	require.Empty(t, f.envelopeIndexRepairs.repairs())
	require.NoError(t, db.View(context.Background(), func(tx kv.Tx) error {
		blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, root)
		require.NoError(t, err)
		require.NotNil(t, blockNumber)
		require.Equal(t, envelope.Message.Payload.BlockNumber, *blockNumber)
		blockHash, err := beacon_indicies.ReadExecutionBlockHash(tx, root)
		require.NoError(t, err)
		require.Equal(t, envelope.Message.Payload.BlockHash, blockHash)
		return nil
	}))
}

func TestUntrackedIndexCheckUsesRequestedNonzeroRoot(t *testing.T) {
	zeroEnvelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	zeroEnvelope.Message.Payload.BlockHash = common.HexToHash("0xaaaa")
	db := &failingUpdateDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
	f := &ForkChoiceStore{
		forkGraph: pendingRetryForkGraph{completedEnvelope: zeroEnvelope},
		db:        db,
	}
	requestedRoot := common.HexToHash("0x1234")
	requested := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	requested.Message.BeaconBlockRoot = requestedRoot

	_, _, err := f.ensureClaimedEnvelopeIndexRepair(context.Background(), requestedRoot, envelopeIndexRepairToken{}, false, requested, false)

	require.NoError(t, err)
	require.Zero(t, db.calls)
}

func TestIndexRepairFailureQueuesPersistedEnvelope(t *testing.T) {
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	blockRoot := common.HexToHash("0x1234")
	persisted := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	persisted.Message.BeaconBlockRoot = blockRoot
	persisted.Message.Payload.BlockHash = common.HexToHash("0xaaaa")
	pending.Add(blockRoot, nil)
	f := &ForkChoiceStore{
		forkGraph:                      pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted},
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
		db:                             &failingUpdateDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB), fail: true},
	}

	f.ProcessPendingExecutionPayloadEnvelope(context.Background(), blockRoot, false)
	repairs := f.envelopeIndexRepairs.repairs()
	require.Len(t, repairs, 1)
	require.Equal(t, blockRoot, repairs[0].root)
}

func TestIndexRepairRewritesWellShapedWrongIndices(t *testing.T) {
	blockRoot := common.HexToHash("0x1234")
	persisted := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	persisted.Message.BeaconBlockRoot = blockRoot
	persisted.Message.Payload.BlockNumber = 42
	persisted.Message.Payload.BlockHash = common.HexToHash("0xaaaa")
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	pending.Add(blockRoot, persisted)
	rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, rwdb.Update(context.Background(), func(tx kv.RwTx) error {
		wrong := cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)
		wrong.Payload.BlockNumber = 7
		wrong.Payload.BlockHash = common.HexToHash("0xbbbb")
		return beacon_indicies.WriteExecutionPayloadEnvelopeIndicies(tx, blockRoot, wrong)
	}))
	db := &failingUpdateDB{RwDB: rwdb, fail: true}
	f := &ForkChoiceStore{
		forkGraph:                      pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted},
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
		db:                             db,
	}

	f.ProcessPendingExecutionPayloadEnvelope(context.Background(), blockRoot, false)
	require.Len(t, f.envelopeIndexRepairs.repairs(), 1)
	db.fail = false
	f.RetryPendingExecutionPayloadEnvelopeIndices(context.Background(), 1)

	require.Empty(t, f.envelopeIndexRepairs.repairs())
	require.NoError(t, rwdb.View(context.Background(), func(tx kv.Tx) error {
		blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, persisted.Message.Payload.BlockNumber, *blockNumber)
		blockHash, err := beacon_indicies.ReadExecutionBlockHash(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, persisted.Message.Payload.BlockHash, blockHash)
		return nil
	}))
}

func requireEnvelopeIndexRows(t *testing.T, db kv.RoDB, envelope *cltypes.SignedExecutionPayloadEnvelope) {
	t.Helper()
	root := common.Hash(envelope.Message.BeaconBlockRoot)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, root)
		require.NoError(t, err)
		require.NotNil(t, blockNumber)
		require.Equal(t, envelope.Message.Payload.BlockNumber, *blockNumber)
		blockHash, err := beacon_indicies.ReadExecutionBlockHash(tx, root)
		require.NoError(t, err)
		require.Equal(t, envelope.Message.Payload.BlockHash, blockHash)
		signature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, envelope.Message.Payload.SlotNumber, root)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, envelope.Signature, signature)
		return nil
	}))
}

func TestIndexRepairSurvivesEnvelopePruning(t *testing.T) {
	blockRoot := common.HexToHash("0x1234")
	persisted := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	persisted.Message.BeaconBlockRoot = blockRoot
	persisted.Message.Payload.SlotNumber = 64
	persisted.Message.Payload.BlockNumber = 42
	persisted.Message.Payload.BlockHash = common.HexToHash("0xaaaa")
	persisted.Signature = common.Bytes96{1, 2, 3}
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	pending.Add(blockRoot, persisted)
	rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	db := &failingUpdateDB{RwDB: rwdb, fail: true}
	f := &ForkChoiceStore{
		forkGraph:                      pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted},
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
		db:                             db,
	}

	f.ProcessPendingExecutionPayloadEnvelope(context.Background(), blockRoot, false)
	require.Len(t, f.envelopeIndexRepairs.repairs(), 1)
	f.forkGraph = pendingRetryForkGraph{}
	db.fail = false
	f.RetryPendingExecutionPayloadEnvelopeIndices(context.Background(), 1)

	require.Empty(t, f.envelopeIndexRepairs.repairs())
	requireEnvelopeIndexRows(t, rwdb, persisted)
}

func TestIndexRepairReadsPersistedEnvelopeWithoutHeader(t *testing.T) {
	blockRoot := common.HexToHash("0x1234")
	persisted := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	persisted.Message.BeaconBlockRoot = blockRoot
	persisted.Message.Payload.SlotNumber = 64
	persisted.Message.Payload.BlockNumber = 42
	persisted.Message.Payload.BlockHash = common.HexToHash("0xaaaa")
	persisted.Signature = common.Bytes96{1, 2, 3}
	rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	f := &ForkChoiceStore{
		forkGraph: pendingRetryForkGraph{
			completed:         blockRoot,
			completedEnvelope: persisted,
		},
		db: rwdb,
	}
	_, ok := f.envelopeIndexRepairs.claim(blockRoot)
	require.True(t, ok)

	f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)

	require.Empty(t, f.envelopeIndexRepairs.repairs())
	require.NoError(t, rwdb.View(t.Context(), func(tx kv.Tx) error {
		signature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, 64, blockRoot)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, persisted.Signature, signature)
		return nil
	}))
}

func TestIndexRepairSurvivesIndexWritePanic(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	db := &panickingUpdateDB{
		RwDB:    mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	eth2Roots, err := lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	executionPayloadGasLimit, err := lru.New[common.Hash, uint64](1)
	require.NoError(t, err)
	f := &ForkChoiceStore{
		beaconCfg:                cfg,
		forkGraph:                graph,
		db:                       db,
		eth2Roots:                eth2Roots,
		executionPayloadStatus:   executionPayloadStatus,
		payloadStatusByRoot:      payloadStatusByRoot,
		executionPayloadGasLimit: executionPayloadGasLimit,
	}
	type callResult struct {
		panicValue any
		err        error
	}
	resultCh := make(chan callResult, 1)
	go func() {
		var callErr error
		defer func() { resultCh <- callResult{panicValue: recover(), err: callErr} }()
		callErr = f.OnExecutionPayload(context.Background(), envelope, false, false)
	}()
	select {
	case <-db.started:
	case result := <-resultCh:
		require.Failf(t, "index write did not start", "panic=%v err=%v", result.panicValue, result.err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "index write did not start")
	}
	close(db.release)

	result := <-resultCh
	require.NoError(t, result.err)
	require.Equal(t, "injected update panic", result.panicValue)
	repairs := f.envelopeIndexRepairs.repairs()
	require.Len(t, repairs, 1)
	require.True(t, repairs[0].valuesKnown)
	f.RetryPendingExecutionPayloadEnvelopeIndices(context.Background(), 1)

	require.Empty(t, f.envelopeIndexRepairs.repairs())
	requireEnvelopeIndexRows(t, db, envelope)
}

func TestOnExecutionPayloadIndexesEnvelopePrunedBeforeIndexWrite(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	f, graph := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
	f.forkGraph = &hasEnvelopeCountdownForkGraph{persistingEnvelopeForkGraph: graph}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	f.db = db

	require.NoError(t, f.OnExecutionPayload(t.Context(), envelope, false, false))
	require.Empty(t, f.envelopeIndexRepairs.repairs())
	requireEnvelopeIndexRows(t, db, envelope)
}

func TestDuplicateDeliveryKeepsKnownIndexValuesAcrossPrune(t *testing.T) {
	for flipAfter := int32(0); flipAfter <= 6; flipAfter++ {
		t.Run(fmt.Sprintf("flipAfter=%d", flipAfter), func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			f, graph := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
			rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			db := &failingUpdateDB{RwDB: rwdb, fail: true}
			f.db = db

			require.ErrorIs(t, f.OnExecutionPayload(t.Context(), envelope, false, false), ErrExecutionPayloadEnvelopeIndicesPending)
			require.Len(t, f.envelopeIndexRepairs.repairs(), 1)

			db.fail = false
			countdown := &hasEnvelopeCountdownForkGraph{persistingEnvelopeForkGraph: graph}
			countdown.remaining.Store(flipAfter)
			f.forkGraph = countdown
			err := f.OnExecutionPayload(t.Context(), envelope, false, false)
			if err != nil {
				require.ErrorIs(t, err, ErrIgnore)
			}
			f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)

			require.Empty(t, f.envelopeIndexRepairs.repairs())
			requireEnvelopeIndexRows(t, rwdb, envelope)
		})
	}
}

func TestStoreAnchorEnvelopeCoordinatesCanonicalIndexWrite(t *testing.T) {
	root := common.HexToHash("0x1234")
	first := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	first.Message.BeaconBlockRoot = root
	first.Message.Payload.BlockNumber = 42
	first.Message.Payload.BlockHash = common.HexToHash("0xaaaa")
	second := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	second.Message.BeaconBlockRoot = root
	second.Message.Payload.BlockNumber = 99
	second.Message.Payload.BlockHash = common.HexToHash("0xbbbb")
	graph := &persistingEnvelopeForkGraph{}
	db := &blockingUpdateDB{
		RwDB:    mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	eth2Roots, err := lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	f := &ForkChoiceStore{forkGraph: graph, db: db, eth2Roots: eth2Roots}
	results := make(chan error, 2)
	go func() { results <- f.StoreAnchorEnvelope(root, first) }()
	<-db.started
	go func() { results <- f.StoreAnchorEnvelope(root, second) }()
	close(db.release)

	require.NoError(t, <-results)
	require.NoError(t, <-results)
	persisted, err := graph.ReadEnvelopeFromDisk(root)
	require.NoError(t, err)
	require.Same(t, first, persisted)
	require.Equal(t, int32(1), db.calls.Load())
	require.NoError(t, db.View(context.Background(), func(tx kv.Tx) error {
		blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, root)
		require.NoError(t, err)
		require.Equal(t, first.Message.Payload.BlockNumber, *blockNumber)
		blockHash, err := beacon_indicies.ReadExecutionBlockHash(tx, root)
		require.NoError(t, err)
		require.Equal(t, first.Message.Payload.BlockHash, blockHash)
		return nil
	}))
}

func TestStoreAnchorEnvelopeStoresSignature(t *testing.T) {
	root := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = root
	envelope.Message.Payload.SlotNumber = 64
	envelope.Message.Payload.BlockNumber = 42
	envelope.Message.Payload.BlockHash = common.HexToHash("0xaaaa")
	envelope.Signature = common.Bytes96{1, 2, 3}
	graph := &persistingEnvelopeForkGraph{}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	eth2Roots, err := lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	f := &ForkChoiceStore{forkGraph: graph, db: db, eth2Roots: eth2Roots}

	require.NoError(t, f.StoreAnchorEnvelope(root, envelope))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		signature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, 64, root)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, envelope.Signature, signature)
		return nil
	}))
}

func TestStoreAnchorEnvelopeUsesDedicatedIndexRepairSlot(t *testing.T) {
	root := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = root
	envelope.Message.Payload.BlockNumber = 42
	envelope.Message.Payload.BlockHash = common.HexToHash("0xaaaa")
	graph := &persistingEnvelopeForkGraph{}
	rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	db := &failingUpdateDB{RwDB: rwdb, fail: true}
	eth2Roots, err := lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	f := &ForkChoiceStore{forkGraph: graph, db: db, eth2Roots: eth2Roots}
	for i := range envelopeIndexRepairCapacity {
		_, ok := f.envelopeIndexRepairs.claim(common.BigToHash(new(big.Int).SetUint64(uint64(i + 1))))
		require.True(t, ok)
	}

	require.ErrorIs(t, f.StoreAnchorEnvelope(root, envelope), ErrExecutionPayloadEnvelopeIndicesPending)
	require.Len(t, f.envelopeIndexRepairs.repairs(), envelopeIndexRepairCapacity+1)

	db.fail = false
	f.RetryPendingExecutionPayloadEnvelopeIndices(context.Background(), envelopeIndexRepairCapacity+1)
	require.NoError(t, rwdb.View(context.Background(), func(tx kv.Tx) error {
		blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, root)
		require.NoError(t, err)
		require.NotNil(t, blockNumber)
		require.Equal(t, envelope.Message.Payload.BlockNumber, *blockNumber)
		return nil
	}))
}

func TestIndexRepairDropsUnknownValuesAfterEnvelopeDisappears(t *testing.T) {
	root := common.HexToHash("0x1234")
	f := &ForkChoiceStore{forkGraph: pendingRetryForkGraph{}}
	_, ok := f.envelopeIndexRepairs.claim(root)
	require.True(t, ok)

	f.RetryPendingExecutionPayloadEnvelopeIndices(context.Background(), 1)

	require.Empty(t, f.envelopeIndexRepairs.repairs())
}

func TestExecutionPayloadImportEmitsIntegrationEventsExactlyOnce(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	blockRoot := envelope.Message.BeaconBlockRoot
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	graph := &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	emitter := beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 2)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	f := newPayloadVoteTestStore(t, blockRoot, false, false)
	f.beaconCfg = cfg
	f.forkGraph = graph
	f.pendingEnvelopes = pending
	f.pendingLocalSelfBuildEnvelopes = local
	f.emitters = emitter

	require.NoError(t, f.OnExecutionPayload(t.Context(), envelope, false, true))
	require.Equal(t, beaconevents.OpExecutionPayload, (<-events).Event)
	require.Equal(t, beaconevents.OpExecutionPayloadAvailable, (<-events).Event)
	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), envelope, false, true), ErrIgnore)
	select {
	case event := <-events:
		t.Fatalf("emitted duplicate integration event: %#v", event)
	default:
	}
}

func TestExecutionPayloadImportStoresEnvelopeSignature(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	blockRoot := common.Hash(envelope.Message.BeaconBlockRoot)
	graph := &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	f := newPayloadVoteTestStore(t, blockRoot, false, false)
	f.beaconCfg = cfg
	f.forkGraph = graph
	f.db = db

	slot := block.Block.Slot
	blockNumber := envelope.Message.Payload.BlockNumber
	require.Equal(t, uint64(64), slot)
	require.Equal(t, slot, envelope.Message.Payload.SlotNumber)
	require.NoError(t, f.OnExecutionPayload(t.Context(), envelope, false, true))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		gotBlockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, blockNumber, *gotBlockNumber)
		signature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, slot, blockRoot)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, envelope.Signature, signature)
		return nil
	}))
}

func TestExecutionPayloadIndexRepairEmitsIntegrationEventsExactlyOnce(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	blockRoot := envelope.Message.BeaconBlockRoot
	require.NoError(t, blockState.SetBlockRootAt(55, common.Hash{5}))
	require.NoError(t, blockState.SetBlockRootAt(63, common.Hash{6}))
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	graph := &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	db := &failingUpdateDB{RwDB: rwdb, fail: true}
	emitter := beaconevents.NewEventEmitter()
	operationEvents := make(chan *beaconevents.EventStream, 2)
	operationSubscription := emitter.Operation().Subscribe(operationEvents)
	defer operationSubscription.Unsubscribe()
	stateEvents := make(chan *beaconevents.EventStream, 1)
	stateSubscription := emitter.State().Subscribe(stateEvents)
	defer stateSubscription.Unsubscribe()
	f := newPayloadVoteTestStore(t, blockRoot, false, false)
	f.beaconCfg = cfg
	f.forkGraph = graph
	f.pendingEnvelopes = pending
	f.pendingLocalSelfBuildEnvelopes = local
	f.db = db
	f.emitters = emitter

	require.ErrorContains(t, f.OnExecutionPayload(t.Context(), envelope, false, true), "failed to write execution payload indices")
	require.Len(t, f.envelopeIndexRepairs.repairs(), 1)
	select {
	case event := <-operationEvents:
		t.Fatalf("emitted integration event before indices were durable: %#v", event)
	default:
	}

	f.mu.Lock()
	f.headHash = blockRoot
	f.headSlot = block.Block.Slot
	f.headPayloadStatus = cltypes.PayloadStatusFull
	f.mu.Unlock()
	db.fail = false
	f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)
	require.False(t, pending.Contains(blockRoot))
	require.Equal(t, 2, db.calls)
	nextEvent := func(events <-chan *beaconevents.EventStream) *beaconevents.EventStream {
		select {
		case event := <-events:
			return event
		case <-time.After(time.Second):
			t.Fatal("integration event was not emitted after index repair")
			return nil
		}
	}
	require.Equal(t, beaconevents.OpExecutionPayload, nextEvent(operationEvents).Event)
	require.Equal(t, beaconevents.OpExecutionPayloadAvailable, nextEvent(operationEvents).Event)
	require.Equal(t, beaconevents.StateHeadV2, nextEvent(stateEvents).Event)

	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), envelope, false, true), ErrIgnore)
	select {
	case event := <-operationEvents:
		t.Fatalf("emitted duplicate integration event: %#v", event)
	default:
	}
	select {
	case event := <-stateEvents:
		t.Fatalf("emitted duplicate head event: %#v", event)
	default:
	}
}

func TestExecutionPayloadIndexRepairRetainsNotificationAcrossTransientReadFailure(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	blockRoot := envelope.Message.BeaconBlockRoot
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	graph := &transientPersistingEnvelopeReadForkGraph{persistingEnvelopeForkGraph: persistingEnvelopeForkGraph{
		dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
	}}
	db := &failingUpdateDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB), fail: true}
	emitter := beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 2)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	f := newPayloadVoteTestStore(t, blockRoot, false, false)
	f.beaconCfg = cfg
	f.forkGraph = graph
	f.pendingEnvelopes = pending
	f.pendingLocalSelfBuildEnvelopes = local
	f.db = db
	f.emitters = emitter

	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), envelope, false, true), ErrExecutionPayloadEnvelopeIndicesPending)
	require.Len(t, f.envelopeIndexRepairs.repairs(), 1)

	db.fail = false
	graph.fail.Store(true)
	f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)
	require.Len(t, f.envelopeIndexRepairs.repairs(), 1)
	select {
	case event := <-events:
		t.Fatalf("emitted integration event without the persisted envelope: %#v", event)
	default:
	}

	graph.fail.Store(false)
	f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)
	require.Empty(t, f.envelopeIndexRepairs.repairs())
	require.Equal(t, beaconevents.OpExecutionPayload, (<-events).Event)
	require.Equal(t, beaconevents.OpExecutionPayloadAvailable, (<-events).Event)
}

func TestExecutionPayloadOperationEventsDoNotRequireHeadData(t *testing.T) {
	const slot = uint64(64)
	blockRoot := common.HexToHash("0x1234")
	blockHash := common.HexToHash("0xabcd")
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	block.Block.Slot = slot
	bid := block.Block.Body.SignedExecutionPayloadBid.Message
	bid.Slot = slot
	bid.BuilderIndex = clparams.BuilderIndexSelfBuild
	bid.BlockHash = blockHash
	envelope := envelopeForIndexRepair(envelopeIndexRepairToken{envelopeIndexRepairEntry: envelopeIndexRepairEntry{blockNumber: 42, blockHash: blockHash}})
	emitter := beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 2)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	f := newPayloadVoteTestStore(t, blockRoot, false, false)
	f.forkGraph = dataAvailabilityForkGraph{block: block}
	f.emitters = emitter

	f.emitExecutionPayloadIntegrationEvents(blockRoot, envelope)
	nextEvent := func() *beaconevents.EventStream {
		select {
		case event := <-events:
			return event
		case <-time.After(time.Second):
			t.Fatal("operation event was gated on unavailable head data")
			return nil
		}
	}
	payloadEvent := nextEvent()
	require.Equal(t, beaconevents.OpExecutionPayload, payloadEvent.Event)
	require.Equal(t, &beaconevents.ExecutionPayloadData{
		Slot: slot, BuilderIndex: clparams.BuilderIndexSelfBuild, BlockHash: blockHash, BlockRoot: blockRoot,
	}, payloadEvent.Data)
	availableEvent := nextEvent()
	require.Equal(t, beaconevents.OpExecutionPayloadAvailable, availableEvent.Event)
	require.Equal(t, &beaconevents.ExecutionPayloadAvailableData{Slot: slot, BlockRoot: blockRoot}, availableEvent.Data)
}

func TestExecutionPayloadOperationEventsSkipMissingBlock(t *testing.T) {
	blockRoot := common.HexToHash("0x1234")
	emitter := beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 1)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	f := newPayloadVoteTestStore(t, blockRoot, false, false)
	f.forkGraph = dataAvailabilityForkGraph{}
	f.emitters = emitter

	f.emitExecutionPayloadIntegrationEvents(blockRoot, envelopeForIndexRepair(envelopeIndexRepairToken{}))

	select {
	case event := <-events:
		t.Fatalf("emitted operation event without the beacon block: %#v", event)
	default:
	}
}

func TestExecutionPayloadIndexWriteHasSingleNotificationOwner(t *testing.T) {
	blockRoot := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = blockRoot
	envelope.Message.Payload.BlockNumber = 42
	envelope.Message.Payload.BlockHash = common.HexToHash("0xabcd")
	baseDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	db := &blockingUpdateDB{RwDB: baseDB, started: make(chan struct{}), release: make(chan struct{})}
	f := &ForkChoiceStore{
		forkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: envelope},
		db:        db,
	}
	type result struct {
		notify bool
		err    error
	}
	results := make(chan result, 2)

	go func() {
		_, notify, err := f.ensureExecutionPayloadEnvelopeIndices(t.Context(), blockRoot, envelope, false)
		results <- result{notify: notify, err: err}
	}()
	<-db.started
	waiterCtx := &observedContext{Context: t.Context(), doneObserved: make(chan struct{})}
	go func() {
		_, notify, err := f.ensureExecutionPayloadEnvelopeIndices(waiterCtx, blockRoot, envelope, true)
		results <- result{notify: notify, err: err}
	}()
	<-waiterCtx.doneObserved
	close(db.release)

	first := <-results
	second := <-results
	require.NoError(t, first.err)
	require.NoError(t, second.err)
	notifications := 0
	if first.notify {
		notifications++
	}
	if second.notify {
		notifications++
	}
	require.Equal(t, 1, notifications)
}

func TestIndexRepairReadFailureQueuesRootRepair(t *testing.T) {
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	blockRoot := common.HexToHash("0x1234")
	persisted := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	persisted.Message.BeaconBlockRoot = blockRoot
	persisted.Message.Payload.BlockHash = common.HexToHash("0xaaaa")
	pending.Add(blockRoot, nil)
	graph := &transientEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted}}
	graph.fail.Store(true)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	f := &ForkChoiceStore{
		forkGraph:                      graph,
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
		db:                             db,
	}

	f.ProcessPendingExecutionPayloadEnvelope(context.Background(), blockRoot, false)
	queued, ok := pending.Get(blockRoot)
	require.True(t, ok)
	require.Nil(t, queued)
	graph.fail.Store(false)
	f.ProcessPendingExecutionPayloadEnvelope(context.Background(), blockRoot, false)
	require.False(t, pending.Contains(blockRoot))
	require.NoError(t, db.View(context.Background(), func(tx kv.Tx) error {
		blockHash, err := beacon_indicies.ReadExecutionBlockHash(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, persisted.Message.Payload.BlockHash, blockHash)
		return nil
	}))
}

func TestOnExecutionPayloadRedeliveryRepairsMissingIndices(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	blockRoot := common.HexToHash("0x1234")
	persisted := validIngressEnvelope(cfg, blockRoot)
	persisted.Message.Payload.BlockNumber = 42
	persisted.Message.Payload.BlockHash = common.HexToHash("0xabcd")
	redelivered := validIngressEnvelope(cfg, blockRoot)
	redelivered.Message.Payload.BlockNumber = 99
	redelivered.Message.Payload.BlockHash = common.HexToHash("0xffff")
	rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	db := &failingUpdateDB{RwDB: rwdb}
	graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted}}
	f := &ForkChoiceStore{forkGraph: graph, beaconCfg: cfg, db: db}

	require.ErrorIs(t, f.OnExecutionPayload(context.Background(), redelivered, false, true), ErrIgnore)
	require.Equal(t, int32(1), graph.reads.Load())
	require.Equal(t, 1, db.calls)
	require.NoError(t, rwdb.View(context.Background(), func(tx kv.Tx) error {
		blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, persisted.Message.Payload.BlockNumber, *blockNumber)
		blockHash, err := beacon_indicies.ReadExecutionBlockHash(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, persisted.Message.Payload.BlockHash, blockHash)
		return nil
	}))
}

func TestOnExecutionPayloadRedeliveryRepairsZeroHashIndices(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	blockRoot := common.HexToHash("0x1234")
	persisted := validIngressEnvelope(cfg, blockRoot)
	persisted.Message.Payload.BlockNumber = 42
	persisted.Message.Payload.BlockHash = common.HexToHash("0xabcd")
	redelivered := validIngressEnvelope(cfg, blockRoot)
	redelivered.Message.Payload.BlockNumber = 99
	redelivered.Message.Payload.BlockHash = common.HexToHash("0xffff")
	rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, rwdb.Update(context.Background(), func(tx kv.RwTx) error {
		if err := tx.Put(kv.BlockRootToBlockNumber, blockRoot[:], make([]byte, 4)); err != nil {
			return err
		}
		return tx.Put(kv.BlockRootToBlockHash, blockRoot[:], make([]byte, 32))
	}))
	db := &failingUpdateDB{RwDB: rwdb}
	graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted}}
	f := &ForkChoiceStore{forkGraph: graph, beaconCfg: cfg, db: db}

	require.ErrorIs(t, f.OnExecutionPayload(context.Background(), redelivered, false, true), ErrIgnore)
	require.Equal(t, int32(1), graph.reads.Load())
	require.Equal(t, 1, db.calls)
	require.NoError(t, rwdb.View(context.Background(), func(tx kv.Tx) error {
		blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, persisted.Message.Payload.BlockNumber, *blockNumber)
		blockHash, err := beacon_indicies.ReadExecutionBlockHash(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, persisted.Message.Payload.BlockHash, blockHash)
		return nil
	}))
}

func TestOnExecutionPayloadIndexPrecheckFailureQueuesRootRepair(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	blockRoot := common.HexToHash("0x1234")
	persisted := validIngressEnvelope(cfg, blockRoot)
	persisted.Message.Payload.BlockNumber = 42
	persisted.Message.Payload.BlockHash = common.HexToHash("0xabcd")
	redelivered := validIngressEnvelope(cfg, blockRoot)
	redelivered.Message.Payload.BlockNumber = 99
	redelivered.Message.Payload.BlockHash = common.HexToHash("0xffff")
	rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	db := &transientViewDB{RwDB: rwdb}
	db.fail.Store(true)
	graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted}}
	f := &ForkChoiceStore{
		forkGraph:                      graph,
		beaconCfg:                      cfg,
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
		db:                             db,
	}

	require.ErrorIs(t, f.OnExecutionPayload(context.Background(), redelivered, false, true), ErrExecutionPayloadEnvelopeIndicesPending)
	repairs := f.envelopeIndexRepairs.repairs()
	require.Len(t, repairs, 1)
	require.Equal(t, blockRoot, repairs[0].root)
	require.Equal(t, int32(1), graph.reads.Load())

	db.fail.Store(false)
	f.RetryPendingExecutionPayloadEnvelopeIndices(context.Background(), 1)
	require.False(t, pending.Contains(blockRoot))
	require.Empty(t, f.envelopeIndexRepairs.repairs())
	require.Equal(t, int32(2), graph.reads.Load())
	require.NoError(t, rwdb.View(context.Background(), func(tx kv.Tx) error {
		blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, persisted.Message.Payload.BlockNumber, *blockNumber)
		blockHash, err := beacon_indicies.ReadExecutionBlockHash(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, persisted.Message.Payload.BlockHash, blockHash)
		return nil
	}))
}

func TestOnExecutionPayloadRedeliverySkipsExistingIndices(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	blockRoot := common.HexToHash("0x1234")
	executionHash := common.HexToHash("0xabcd")
	persisted := validIngressEnvelope(cfg, blockRoot)
	persisted.Message.Payload.BlockNumber = 42
	persisted.Message.Payload.BlockHash = executionHash
	redelivered := validIngressEnvelope(cfg, blockRoot)
	redelivered.Message.Payload.BlockNumber = 99
	redelivered.Message.Payload.BlockHash = common.HexToHash("0xffff")
	rwdb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, rwdb.Update(context.Background(), func(tx kv.RwTx) error {
		if err := beacon_indicies.WriteExecutionPayloadEnvelopeIndicies(tx, blockRoot, persisted.Message); err != nil {
			return err
		}
		return beacon_indicies.WriteExecutionPayloadEnvelopeSignature(tx, persisted.Message.Payload.SlotNumber, blockRoot, persisted.Signature)
	}))
	db := &failingUpdateDB{RwDB: rwdb}
	graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted}}
	f := &ForkChoiceStore{
		forkGraph: graph,
		beaconCfg: cfg,
		db:        db,
	}

	require.ErrorIs(t, f.OnExecutionPayload(context.Background(), redelivered, false, true), ErrIgnore)
	require.Equal(t, int32(1), graph.reads.Load())
	require.Zero(t, db.calls)
}

func TestEnsureExecutionPayloadEnvelopeIndicesRepairsMissingSignature(t *testing.T) {
	for _, test := range []struct {
		name                string
		writeWrongSignature bool
	}{
		{name: "missing"},
		{name: "different", writeWrongSignature: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			blockRoot := common.HexToHash("0x1234")
			persisted := validIngressEnvelope(cfg, blockRoot)
			persisted.Message.Payload.SlotNumber = 64
			persisted.Message.Payload.BlockNumber = 42
			persisted.Message.Payload.BlockHash = common.HexToHash("0xabcd")
			persisted.Signature = common.Bytes96{1, 2, 3}
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				if err := beacon_indicies.WriteExecutionPayloadEnvelopeIndicies(tx, blockRoot, persisted.Message); err != nil {
					return err
				}
				if test.writeWrongSignature {
					return beacon_indicies.WriteExecutionPayloadEnvelopeSignature(tx, 64, blockRoot, common.Bytes96{9})
				}
				return nil
			}))
			graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted}}
			f := &ForkChoiceStore{forkGraph: graph, db: db}

			_, indexed, err := f.ensureExecutionPayloadEnvelopeIndices(t.Context(), blockRoot, persisted, false)

			require.NoError(t, err)
			require.True(t, indexed)
			require.Equal(t, int32(1), graph.reads.Load())
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				signature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, 64, blockRoot)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, persisted.Signature, signature)
				return nil
			}))
		})
	}
}

func TestOnExecutionPayloadRedeliveryRepairsMissingOrMalformedSignature(t *testing.T) {
	for _, test := range []struct {
		name   string
		stored []byte
	}{
		{name: "missing"},
		{name: "empty", stored: []byte{}},
		{name: "short", stored: make([]byte, 95)},
		{name: "long", stored: make([]byte, 97)},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			blockRoot := common.HexToHash("0x1234")
			persisted := validIngressEnvelope(cfg, blockRoot)
			persisted.Message.Payload.SlotNumber = 64
			persisted.Message.Payload.BlockNumber = 42
			persisted.Message.Payload.BlockHash = common.HexToHash("0xabcd")
			persisted.Signature = common.Bytes96{1, 2, 3}
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				if err := beacon_indicies.WriteExecutionPayloadEnvelopeIndicies(tx, blockRoot, persisted.Message); err != nil {
					return err
				}
				if test.stored != nil {
					return tx.Put(kv.ExecutionPayloadEnvelopeSignatures, dbutils.BlockBodyKey(64, blockRoot), test.stored)
				}
				return nil
			}))
			f := &ForkChoiceStore{
				forkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted},
				beaconCfg: cfg,
				db:        db,
			}

			require.ErrorIs(t, f.OnExecutionPayload(t.Context(), persisted, false, true), ErrIgnore)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				signature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, 64, blockRoot)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, persisted.Signature, signature)
				return nil
			}))
			require.Empty(t, f.envelopeIndexRepairs.repairs())
		})
	}
}

func TestPendingEnvelopeRepairsMalformedIndices(t *testing.T) {
	validBlockNumber := []byte{0, 0, 0, 42}
	validBlockHash := common.HexToHash("0xabcd")
	for _, test := range []struct {
		name        string
		blockNumber []byte
		blockHash   []byte
	}{
		{name: "short block number", blockNumber: []byte{1}, blockHash: validBlockHash[:]},
		{name: "oversized block number", blockNumber: make([]byte, 5), blockHash: validBlockHash[:]},
		{name: "short block hash", blockNumber: validBlockNumber, blockHash: []byte{1}},
		{name: "oversized block hash", blockNumber: validBlockNumber, blockHash: make([]byte, 33)},
		{name: "well-sized wrong block number", blockNumber: []byte{0, 0, 0, 7}, blockHash: validBlockHash[:]},
		{name: "well-sized wrong block hash", blockNumber: validBlockNumber, blockHash: bytes.Repeat([]byte{7}, 32)},
	} {
		t.Run(test.name, func(t *testing.T) {
			blockRoot := common.HexToHash("0x1234")
			persisted := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
			persisted.Message.BeaconBlockRoot = blockRoot
			persisted.Message.Payload.SlotNumber = 64
			persisted.Message.Payload.BlockNumber = 42
			persisted.Message.Payload.BlockHash = common.HexToHash("0xabcd")
			persisted.Signature = common.Bytes96{1, 2, 3}
			pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			pending.Add(blockRoot, nil)
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
				if err := tx.Put(kv.BlockRootToBlockNumber, blockRoot[:], test.blockNumber); err != nil {
					return err
				}
				if err := tx.Put(kv.BlockRootToBlockHash, blockRoot[:], test.blockHash); err != nil {
					return err
				}
				return beacon_indicies.WriteExecutionPayloadEnvelopeSignature(tx, 64, blockRoot, persisted.Signature)
			}))
			graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: persisted}}
			f := &ForkChoiceStore{
				forkGraph:                      graph,
				pendingEnvelopes:               pending,
				pendingLocalSelfBuildEnvelopes: local,
				db:                             db,
			}

			require.NotPanics(t, func() {
				f.ProcessPendingExecutionPayloadEnvelope(context.Background(), blockRoot, false)
			})
			require.Equal(t, int32(2), graph.reads.Load())
			require.NoError(t, db.View(context.Background(), func(tx kv.Tx) error {
				blockNumberBytes, err := tx.GetOne(kv.BlockRootToBlockNumber, blockRoot[:])
				require.NoError(t, err)
				require.Len(t, blockNumberBytes, 4)
				blockHashBytes, err := tx.GetOne(kv.BlockRootToBlockHash, blockRoot[:])
				require.NoError(t, err)
				require.Len(t, blockHashBytes, 32)
				blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, blockRoot)
				require.NoError(t, err)
				require.Equal(t, persisted.Message.Payload.BlockNumber, *blockNumber)
				blockHash, err := beacon_indicies.ReadExecutionBlockHash(tx, blockRoot)
				require.NoError(t, err)
				require.Equal(t, persisted.Message.Payload.BlockHash, blockHash)
				return nil
			}))
		})
	}
}

func TestExecutionPayloadIndexWritesCollapseByRoot(t *testing.T) {
	blockRoot := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = blockRoot
	db := &blockingUpdateDB{
		RwDB:    mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	f := &ForkChoiceStore{
		forkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: envelope},
		db:        db,
	}

	results := make(chan error, 1)
	go func() {
		_, _, err := f.ensureExecutionPayloadEnvelopeIndices(context.Background(), blockRoot, envelope, true)
		results <- err
	}()
	<-db.started
	waiterCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := f.ensureExecutionPayloadEnvelopeIndices(waiterCtx, blockRoot, envelope, false)
	require.ErrorIs(t, err, context.Canceled)
	close(db.release)
	require.NoError(t, <-results)
	require.Equal(t, int32(1), db.calls.Load())
}

func TestExecutionPayloadIndexWriteCanceledLeaderDoesNotPoisonWaiter(t *testing.T) {
	blockRoot := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = blockRoot
	db := &blockingUpdateDB{
		RwDB:    mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	f := &ForkChoiceStore{forkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: envelope}, db: db}
	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leaderDone := make(chan error, 1)
	go func() {
		_, _, err := f.ensureExecutionPayloadEnvelopeIndices(leaderCtx, blockRoot, envelope, true)
		leaderDone <- err
	}()
	<-db.started
	waiterCtx := &observedContext{Context: context.Background(), doneObserved: make(chan struct{})}
	waiterDone := make(chan error, 1)
	go func() {
		_, _, err := f.ensureExecutionPayloadEnvelopeIndices(waiterCtx, blockRoot, envelope, false)
		waiterDone <- err
	}()
	<-waiterCtx.doneObserved
	cancelLeader()
	require.ErrorIs(t, <-leaderDone, context.Canceled)
	require.NoError(t, <-waiterDone)
	require.Equal(t, int32(2), db.calls.Load())
}

func TestExecutionPayloadIndexWritePanicDoesNotReportSuccessToWaiter(t *testing.T) {
	blockRoot := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = blockRoot
	db := &panickingUpdateDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB), started: make(chan struct{}), release: make(chan struct{})}
	f := &ForkChoiceStore{forkGraph: pendingRetryForkGraph{completed: blockRoot, completedEnvelope: envelope}, db: db}
	leaderDone := make(chan any, 1)
	go func() {
		defer func() { leaderDone <- recover() }()
		_, _, _ = f.ensureExecutionPayloadEnvelopeIndices(context.Background(), blockRoot, envelope, true)
	}()
	<-db.started
	waiterCtx := &observedContext{Context: context.Background(), doneObserved: make(chan struct{})}
	waiterDone := make(chan error, 1)
	go func() {
		_, _, err := f.ensureExecutionPayloadEnvelopeIndices(waiterCtx, blockRoot, envelope, false)
		waiterDone <- err
	}()
	<-waiterCtx.doneObserved
	close(db.release)
	require.Equal(t, "injected update panic", <-leaderDone)
	require.NoError(t, <-waiterDone)
	require.Equal(t, int32(2), db.calls.Load())
}

func TestValidateExecutionPayloadEnvelopeForGossipRechecksFinalizationAfterLockRelease(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	releaseState := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseState:
		default:
			close(releaseState)
		}
	})
	graph := &blockingValidationForkGraph{
		dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
		blockedRoot:               envelope.Message.BeaconBlockRoot,
		stateRead:                 make(chan struct{}),
		release:                   releaseState,
	}
	store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})
	validationDone := make(chan error, 1)
	go func() { validationDone <- store.ValidateExecutionPayloadEnvelopeForGossip(envelope) }()
	select {
	case <-graph.stateRead:
	case <-time.After(5 * time.Second):
		t.Fatal("state replay did not start")
	}

	writerStarted := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		close(writerStarted)
		store.mu.Lock()
		store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: envelope.Message.Payload.SlotNumber/cfg.SlotsPerEpoch + 1})
		store.mu.Unlock()
		close(writerDone)
	}()
	select {
	case <-writerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("finality writer did not start")
	}
	select {
	case <-writerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("finality writer did not finish")
	}
	close(releaseState)
	var err error
	select {
	case err = <-validationDone:
	case <-time.After(5 * time.Second):
		t.Fatal("gossip validation did not finish")
	}
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorContains(t, err, "before finalized slot")
}

func TestValidateExecutionPayloadEnvelopeForGossipReleasesReadLockAfterForkGraphPanic(t *testing.T) {
	for _, panicIn := range []string{"state", "block"} {
		t.Run(panicIn, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			graph := &panickingGossipValidationForkGraph{
				dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
				panicIn:                   panicIn,
			}
			store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph}
			store.finalizedCheckpoint.Store(solid.Checkpoint{})
			validation := store.envelopeValidationSemaphore()
			var recovered any
			func() {
				defer func() { recovered = recover() }()
				_ = store.ValidateExecutionPayloadEnvelopeForGossip(envelope)
			}()

			require.NotNil(t, recovered)
			require.True(t, store.mu.TryLock())
			store.mu.Unlock()
			select {
			case validation <- struct{}{}:
				<-validation
			default:
				t.Fatal("validation capacity leaked after panic")
			}
		})
	}
}

func TestValidateExecutionPayloadEnvelopeForGossipIgnoresUnavailableBlockData(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	stateErr := errors.New("temporary state read failure")
	for _, tc := range []struct {
		name                 string
		graph                dataAvailabilityForkGraph
		wantError            string
		wantStateUnavailable bool
		wantReplayFailed     bool
	}{
		{name: "state", graph: dataAvailabilityForkGraph{block: block}, wantError: "state", wantStateUnavailable: true},
		{name: "state error", graph: dataAvailabilityForkGraph{block: block, stateErr: &stateErr}, wantError: "state", wantReplayFailed: true},
		{name: "block", graph: dataAvailabilityForkGraph{state: blockState}, wantError: "block"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: tc.graph}
			store.finalizedCheckpoint.Store(solid.Checkpoint{})

			err := store.ValidateExecutionPayloadEnvelopeForGossip(envelope)

			require.ErrorIs(t, err, ErrIgnore)
			if tc.wantStateUnavailable {
				require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeStateUnavailable)
			} else {
				require.NotErrorIs(t, err, ErrExecutionPayloadEnvelopeStateUnavailable)
			}
			require.Equal(t, tc.wantReplayFailed, errors.Is(err, ErrExecutionPayloadEnvelopeStateReplayFailed))
			require.ErrorContains(t, err, tc.wantError)
			require.True(t, store.mu.TryLock())
			store.mu.Unlock()
		})
	}
}

func TestValidateExecutionPayloadEnvelopeForGossipRejectsBidMismatchBeforePayloadHashAndStateReplay(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	envelope.Message.Payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions([][]byte{{1, 2, 3}})
	require.NoError(t, envelope.Message.Payload.BlockAccessList.SetBytes([]byte{4, 5, 6}))
	envelope.Message.Payload.BlockHash[0]++
	var replayCalls atomic.Int32
	store := &ForkChoiceStore{
		beaconCfg: cfg,
		forkGraph: dataAvailabilityForkGraph{
			state:       blockState,
			block:       block,
			replayCalls: &replayCalls,
		},
	}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})

	err := store.ValidateExecutionPayloadEnvelopeForGossip(envelope)

	require.Error(t, err)
	require.NotErrorIs(t, err, ErrIgnore)
	require.ErrorContains(t, err, "failed gossip validation")
	require.Zero(t, replayCalls.Load())
	require.False(t, progressiveRootCached(t, envelope.Message.Payload.Transactions))
	require.False(t, progressiveRootCached(t, envelope.Message.Payload.BlockAccessList))
}

func TestValidateExecutionPayloadEnvelopeForGossipRejectsTheWrongRequestsLayoutForTheBlockFork(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	hezeBody := cltypes.NewBeaconBody(cfg, clparams.HezeVersion)
	hezeBody.SignedExecutionPayloadBid = block.Block.Body.SignedExecutionPayloadBid
	block.Block.Body = hezeBody
	require.Equal(t, clparams.GloasVersion, envelope.Message.ExecutionRequests.Version())
	store := &ForkChoiceStore{
		beaconCfg: cfg,
		forkGraph: dataAvailabilityForkGraph{state: blockState, block: block, replayCalls: new(atomic.Int32)},
	}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})

	err := store.ValidateExecutionPayloadEnvelopeForGossip(envelope)

	require.ErrorContains(t, err, "execution requests version")
}

func TestValidateExecutionPayloadEnvelopeForGossipBoundsStateCopiesAndAllowsWriter(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	secondEnvelope := *envelope
	secondMessage := *envelope.Message
	secondEnvelope.Message = &secondMessage
	secondEnvelope.Message.BeaconBlockRoot[0]++
	resignAdmissionEnvelope(t, cfg, blockState, &secondEnvelope)
	releaseFirst := make(chan struct{})
	releaseWriter := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseFirst:
		default:
			close(releaseFirst)
		}
		select {
		case <-releaseWriter:
		default:
			close(releaseWriter)
		}
	})
	graph := &boundedGossipValidationForkGraph{
		dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
		firstEntered:              make(chan struct{}),
		releaseFirst:              releaseFirst,
	}
	store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})
	validation := store.envelopeValidationSemaphore()
	firstDone := make(chan error, 1)
	go func() { firstDone <- store.ValidateExecutionPayloadEnvelopeForGossip(envelope) }()
	<-graph.firstEntered

	limiterHeld := true
	select {
	case validation <- struct{}{}:
		<-validation
		limiterHeld = false
	default:
	}
	secondDone := make(chan error, 1)
	go func() { secondDone <- store.ValidateExecutionPayloadEnvelopeForGossip(&secondEnvelope) }()

	writerStarted := make(chan struct{})
	writerAcquired := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		close(writerStarted)
		store.mu.Lock()
		close(writerAcquired)
		<-releaseWriter
		store.mu.Unlock()
		close(writerDone)
	}()
	<-writerStarted
	for store.mu.TryRLock() {
		store.mu.RUnlock()
	}
	close(releaseFirst)
	<-writerAcquired
	close(releaseWriter)
	<-writerDone

	require.NoError(t, <-firstDone)
	require.NoError(t, <-secondDone)
	require.True(t, limiterHeld)
	require.Equal(t, int32(2), graph.stateCopies.Load())
	require.Equal(t, int32(1), graph.peakCopies.Load())
}

func TestValidateExecutionPayloadEnvelopeForGossipVerifiesCurrentStateWithoutValidationCapacity(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	graph := currentStateGossipValidationForkGraph{
		dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
	}
	store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})
	validation := store.envelopeValidationSemaphore()
	validation <- struct{}{}
	defer func() { <-validation }()
	done := make(chan error, 1)
	go func() { done <- store.ValidateExecutionPayloadEnvelopeForGossip(envelope) }()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("current-state gossip validation waited for validation capacity")
	}
}

func TestValidateExecutionPayloadEnvelopeDoesNotBlockStateReaders(t *testing.T) {
	blockedRoot := common.Hash{1}
	otherRoot := common.Hash{2}
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	graph := &blockingValidationForkGraph{
		dataAvailabilityForkGraph: dataAvailabilityForkGraph{
			state: state2.New(&clparams.MainnetBeaconConfig),
			block: &cltypes.SignedBeaconBlock{Block: cltypes.NewBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)},
		},
		blockedRoot: blockedRoot,
		stateRead:   make(chan struct{}),
		release:     release,
	}
	store := &ForkChoiceStore{forkGraph: graph}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = blockedRoot
	validationDone := make(chan error, 1)
	go func() { validationDone <- store.ValidateExecutionPayloadEnvelope(t.Context(), envelope) }()
	<-graph.stateRead

	readDone := make(chan error, 1)
	go func() {
		_, err := store.GetStateAtBlockRoot(otherRoot)
		readDone <- err
	}()
	select {
	case err := <-readDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("state reader blocked behind envelope validation")
	}

	close(release)
	require.Error(t, <-validationDone)
}

func TestValidateExecutionPayloadEnvelopeAdmissionIsCancellable(t *testing.T) {
	blockedRoot := common.Hash{1}
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	graph := &blockingValidationForkGraph{
		dataAvailabilityForkGraph: dataAvailabilityForkGraph{
			state: state2.New(&clparams.MainnetBeaconConfig),
			block: &cltypes.SignedBeaconBlock{Block: cltypes.NewBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)},
		},
		blockedRoot: blockedRoot,
		stateRead:   make(chan struct{}),
		release:     release,
	}
	store := &ForkChoiceStore{forkGraph: graph}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = blockedRoot
	validationDone := make(chan error, 1)
	go func() { validationDone <- store.ValidateExecutionPayloadEnvelope(t.Context(), envelope) }()
	<-graph.stateRead

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, store.ValidateExecutionPayloadEnvelope(ctx, envelope), context.Canceled)

	close(release)
	require.Error(t, <-validationDone)
}

func TestValidateEnvelopeAgainstBlock_NoBid(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	f := &ForkChoiceStore{beaconCfg: cfg}

	payload := cltypes.NewEth1Block(clparams.GloasVersion, cfg)
	payload.SlotNumber = 100 // Must match block.Slot to pass slot_number check
	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			BuilderIndex: 1,
			Payload:      payload,
		},
	}

	// Block without bid (SignedExecutionPayloadBid is nil by default)
	body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
	body.SignedExecutionPayloadBid = nil // Explicitly set to nil

	block := &cltypes.SignedBeaconBlock{
		Block: &cltypes.BeaconBlock{
			Slot: 100,
			Body: body,
		},
	}

	err := f.validateEnvelopeAgainstBlock(envelope, block, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "block missing signed_execution_payload_bid")
}

func TestOnExecutionPayloadRejectsNilWithdrawalBeforeForkchoice(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	envelope := cltypes.NewExecutionPayloadEnvelope(cfg)
	envelope.Payload.Extra = solid.NewExtraData()
	envelope.Payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	envelope.Payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	envelope.Payload.Withdrawals.Append(nil)
	envelope.Payload.BlockAccessList = solid.NewByteListSSZ(cfg.MaxBytesPerTransaction)
	f := &ForkChoiceStore{beaconCfg: cfg}

	require.NotPanics(t, func() {
		err := f.OnExecutionPayload(context.Background(), &cltypes.SignedExecutionPayloadEnvelope{Message: envelope}, false, true)
		require.ErrorContains(t, err, "nil withdrawal at index 0")
	})
}

func TestExecutionPayloadIngressRejectsUnpersistableEnvelopeBeforeForkchoice(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	envelope := cltypes.NewExecutionPayloadEnvelope(&cfg)
	envelope.Payload.Extra = solid.NewExtraData()
	envelope.Payload.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{make([]byte, clparams.MaxChunkSize)})
	envelope.Payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	envelope.Payload.BlockAccessList = solid.NewByteListSSZ(cfg.MaxBytesPerTransaction)
	signedEnvelope := &cltypes.SignedExecutionPayloadEnvelope{Message: envelope}

	for _, test := range []struct {
		name string
		call func(*ForkChoiceStore) error
	}{
		{name: "remote", call: func(f *ForkChoiceStore) error {
			return f.OnExecutionPayload(context.Background(), signedEnvelope, false, true)
		}},
		{name: "local", call: func(f *ForkChoiceStore) error {
			return f.ApplyLocalSelfBuildEnvelope(context.Background(), signedEnvelope)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := &ForkChoiceStore{beaconCfg: &cfg}
			require.NotPanics(t, func() {
				require.ErrorContains(t, test.call(f), "exceeds max")
			})
		})
	}
}

// TestValidateEnvelopeAgainstBlock_SlotNumberMismatch tests that validation fails when
// block.slot != envelope.payload.slot_number (EIP-7843 / GLOAS p2p-interface REJECT rule).
func TestValidateEnvelopeAgainstBlock_SlotNumberMismatch(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	f := &ForkChoiceStore{beaconCfg: cfg}

	blockHash := common.HexToHash("0x1234")
	payload := cltypes.NewEth1Block(clparams.GloasVersion, cfg)
	payload.BlockHash = blockHash
	payload.SlotNumber = 200 // Different from block slot

	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			BuilderIndex: 1,
			Payload:      payload,
		},
	}

	body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
	body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{
			BuilderIndex:       1,
			BlockHash:          blockHash,
			BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](0, 48),
		},
	}

	block := &cltypes.SignedBeaconBlock{
		Block: &cltypes.BeaconBlock{
			Slot: 100, // Different from payload.SlotNumber
			Body: body,
		},
	}

	err := f.validateEnvelopeAgainstBlock(envelope, block, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "block slot 100 != envelope.payload.slot_number 200")
}

// TestValidateEnvelopeAgainstBlock_BuilderIndexMismatch tests that validation fails when builder indices don't match
func TestValidateEnvelopeAgainstBlock_BuilderIndexMismatch(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	f := &ForkChoiceStore{beaconCfg: cfg}

	blockHash := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			BuilderIndex: 1,
			Payload: &cltypes.Eth1Block{
				BlockHash:  blockHash,
				SlotNumber: 100, // Match block.Slot to pass slot_number check
			},
		},
	}

	body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
	body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{
			BuilderIndex:       2, // Different builder
			BlockHash:          blockHash,
			BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](0, 48),
		},
	}

	block := &cltypes.SignedBeaconBlock{
		Block: &cltypes.BeaconBlock{
			Slot: 100,
			Body: body,
		},
	}

	err := f.validateEnvelopeAgainstBlock(envelope, block, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "envelope builder_index 1 != bid builder_index 2")
}

// TestValidateEnvelopeAgainstBlock_NilPayload tests that validation fails when envelope has no payload
func TestValidateEnvelopeAgainstBlock_NilPayload(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	f := &ForkChoiceStore{beaconCfg: cfg}

	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			BuilderIndex: 1,
			Payload:      nil, // No payload
		},
	}

	body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
	body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{
			BuilderIndex:       1,
			BlockHash:          common.HexToHash("0x1234"),
			BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](0, 48),
		},
	}

	block := &cltypes.SignedBeaconBlock{
		Block: &cltypes.BeaconBlock{
			Slot: 100,
			Body: body,
		},
	}

	err := f.validateEnvelopeAgainstBlock(envelope, block, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "envelope missing payload")
}

// TestValidateEnvelopeAgainstBlock_BlockHashMismatch tests that validation fails when block hashes don't match
func TestValidateEnvelopeAgainstBlock_BlockHashMismatch(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	f := &ForkChoiceStore{beaconCfg: cfg}

	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			BuilderIndex: 1,
			Payload: &cltypes.Eth1Block{
				BlockHash:  common.HexToHash("0x1111"), // Different hash
				SlotNumber: 100,                        // Match block.Slot
			},
		},
	}

	body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
	body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{
			BuilderIndex:       1,
			BlockHash:          common.HexToHash("0x2222"), // Different hash
			BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](0, 48),
		},
	}

	block := &cltypes.SignedBeaconBlock{
		Block: &cltypes.BeaconBlock{
			Slot: 100,
			Body: body,
		},
	}

	err := f.validateEnvelopeAgainstBlock(envelope, block, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "payload block_hash")
	require.Contains(t, err.Error(), "!= bid block_hash")
}

// TestCheckDataAvailability_NoBid tests that checkDataAvailability returns nil when there's no bid
func TestCheckDataAvailability_NoBid(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	f := &ForkChoiceStore{beaconCfg: cfg}

	body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
	body.SignedExecutionPayloadBid = nil

	block := &cltypes.SignedBeaconBlock{
		Block: &cltypes.BeaconBlock{
			Slot: 100,
			Body: body,
		},
	}

	err := f.checkDataAvailability(block, common.Hash{})
	require.NoError(t, err)
}

// TestCheckDataAvailability_NoBlobs tests that checkDataAvailability returns nil when there are no blobs
func TestCheckDataAvailability_NoBlobs(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	f := &ForkChoiceStore{beaconCfg: cfg}

	body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
	body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{
			BuilderIndex:       1,
			BlockHash:          common.HexToHash("0x1234"),
			BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](0, 48), // Empty
		},
	}

	block := &cltypes.SignedBeaconBlock{
		Block: &cltypes.BeaconBlock{
			Slot: 100,
			Body: body,
		},
	}

	err := f.checkDataAvailability(block, common.Hash{})
	require.NoError(t, err)
}

// TestValidatePayloadWithEL_NoEngine tests that validatePayloadWithEL returns nil when there's no engine
func TestValidatePayloadWithEL_NoEngine(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	f := &ForkChoiceStore{
		beaconCfg: cfg,
		engine:    nil, // No engine
	}

	envelope := &cltypes.ExecutionPayloadEnvelope{
		Payload: cltypes.NewEth1Block(clparams.GloasVersion, cfg),
	}

	body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
	block := &cltypes.SignedBeaconBlock{
		Block: &cltypes.BeaconBlock{
			Slot: 100,
			Body: body,
		},
	}

	_, err := f.validatePayloadWithEL(context.TODO(), envelope, block, common.Hash{})
	require.NoError(t, err)
}

func TestValidatePayloadWithELDoesNotRelockForkChoiceMu(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, tt := range []struct {
		name       string
		status     execution_client.PayloadStatus
		wantErr    bool
		wantVerify bool
	}{
		{
			name:       "validated",
			status:     execution_client.PayloadStatusValidated,
			wantVerify: false,
		},
		{
			name:    "invalidated",
			status:  execution_client.PayloadStatusInvalidated,
			wantErr: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			engine := execution_client.NewMockExecutionEngine(ctrl)
			engine.EXPECT().
				NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(tt.status, nil)

			verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](16)
			require.NoError(t, err)
			executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](16)
			require.NoError(t, err)
			payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](16)
			require.NoError(t, err)
			executionPayloadGasLimit, err := lru.New[common.Hash, uint64](16)
			require.NoError(t, err)

			blockRoot := common.HexToHash("0x1234")
			executionBlockHash := common.HexToHash("0xabcd")
			invalidatedRoots := map[common.Hash]bool{}
			f := &ForkChoiceStore{
				beaconCfg:                cfg,
				engine:                   engine,
				forkGraph:                payloadVoteForkGraph{invalidatedRoots: invalidatedRoots},
				verifiedExecutionPayload: verifiedExecutionPayload,
				executionPayloadStatus:   executionPayloadStatus,
				payloadStatusByRoot:      payloadStatusByRoot,
				executionPayloadGasLimit: executionPayloadGasLimit,
			}
			envelope := &cltypes.ExecutionPayloadEnvelope{
				BeaconBlockRoot: blockRoot,
				Payload:         &cltypes.Eth1Block{BlockHash: executionBlockHash},
			}
			body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
			body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
				Message: &cltypes.ExecutionPayloadBid{
					BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](0, 48),
				},
			}
			block := &cltypes.SignedBeaconBlock{
				Block: &cltypes.BeaconBlock{
					Body: body,
				},
			}

			done := make(chan error, 1)
			go func() {
				f.mu.Lock()
				defer f.mu.Unlock()
				status, validationErr := f.validatePayloadWithEL(context.Background(), envelope, block, blockRoot)
				done <- f.applyPayloadValidationResultLocked(status, validationErr, envelope)
			}()

			select {
			case err := <-done:
				if tt.wantErr {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
			case <-time.After(time.Second):
				t.Fatal("validatePayloadWithEL blocked while forkchoice mutex was already held")
			}
			require.Equal(t, tt.wantVerify, f.IsPayloadVerified(blockRoot))
			if tt.status == execution_client.PayloadStatusInvalidated {
				require.Empty(t, invalidatedRoots)
			}
		})
	}
}

func TestValidatePayloadWithELReleasesForkChoiceMuDuringNewPayload(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engineStarted := make(chan struct{})
	releaseEngine := make(chan struct{})
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			close(engineStarted)
			<-releaseEngine
			return execution_client.PayloadStatusValidated, nil
		})

	verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](16)
	require.NoError(t, err)
	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](16)
	require.NoError(t, err)
	payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](16)
	require.NoError(t, err)
	executionPayloadGasLimit, err := lru.New[common.Hash, uint64](16)
	require.NoError(t, err)

	f := &ForkChoiceStore{
		beaconCfg:                cfg,
		engine:                   engine,
		forkGraph:                payloadVoteForkGraph{},
		verifiedExecutionPayload: verifiedExecutionPayload,
		executionPayloadStatus:   executionPayloadStatus,
		payloadStatusByRoot:      payloadStatusByRoot,
		executionPayloadGasLimit: executionPayloadGasLimit,
	}
	body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
	body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
		BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](0, 48),
	}}
	block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Body: body}}
	envelope := cltypes.NewExecutionPayloadEnvelope(cfg)
	envelope.BeaconBlockRoot = common.HexToHash("0x1234")
	envelope.Payload.BlockHash = common.HexToHash("0xabcd")
	envelope.Payload.Transactions = solid.NewProgressiveTransactionsSSZ()

	done := make(chan error, 1)
	go func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		status, validationErr := f.validatePayloadWithEL(context.Background(), envelope, block, envelope.BeaconBlockRoot)
		done <- f.applyPayloadValidationResultLocked(status, validationErr, envelope)
	}()
	<-engineStarted

	lockAcquired := make(chan struct{})
	go func() {
		f.mu.Lock()
		close(lockAcquired)
		f.mu.Unlock()
	}()
	select {
	case <-lockAcquired:
	case <-time.After(time.Second):
		close(releaseEngine)
		t.Fatal("forkchoice mutex stayed locked during NewPayload")
	}
	close(releaseEngine)
	require.NoError(t, <-done)
}

func TestOnExecutionPayloadMergesStrongerConcurrentValidationResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
		blockRoot := envelope.Message.BeaconBlockRoot
		ctrl := gomock.NewController(t)
		engine := execution_client.NewMockExecutionEngine(ctrl)
		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		secondStarted := make(chan struct{})
		releaseSecond := make(chan struct{})
		var calls atomic.Int32
		engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(2).
			DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
				if calls.Add(1) == 1 {
					close(firstStarted)
					<-releaseFirst
					return execution_client.PayloadStatusNotValidated, nil
				}
				close(secondStarted)
				<-releaseSecond
				return execution_client.PayloadStatusValidated, nil
			})
		graph := &concurrentPayloadValidationForkGraph{
			dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
			bothRead:                  make(chan struct{}),
		}
		f := newPayloadVoteTestStore(t, blockRoot, false, false)
		f.beaconCfg = cfg
		f.engine = engine
		f.forkGraph = graph
		f.executionPayloadGasLimit, _ = lru.New[common.Hash, uint64](16)
		firstDone := make(chan error, 1)
		secondDone := make(chan error, 1)

		go func() { firstDone <- f.OnExecutionPayload(t.Context(), envelope, false, true) }()
		<-firstStarted
		go func() { secondDone <- f.OnExecutionPayload(t.Context(), envelope, false, true) }()
		<-graph.bothRead
		// The second call must wait for admission before the fork-choice lock is taken here: earlier it can still need
		// the lock back, and would block on it while this goroutine waits for it to start validating.
		synctest.Wait()
		f.envelopeAppliesMu.Lock()
		applies := f.envelopeApplies[blockRoot]
		f.envelopeAppliesMu.Unlock()
		require.Equal(t, 2, applies)
		f.mu.Lock()
		close(releaseFirst)
		<-secondStarted
		f.mu.Unlock()
		require.NoError(t, <-firstDone)
		close(releaseSecond)
		require.ErrorIs(t, <-secondDone, ErrIgnore)

		status, ok := f.GetRecentExecutionPayloadStatusByRoot(blockRoot)
		require.True(t, ok)
		require.Equal(t, execution_client.PayloadStatus(execution_client.PayloadStatusValidated), status)
		require.True(t, f.IsPayloadVerified(blockRoot))
	})
}

func TestRefreshEnvelopeBlockDoesNotReplayState(t *testing.T) {
	want := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{}}
	f := &ForkChoiceStore{forkGraph: blockRefreshForkGraph{block: want}}

	var got *cltypes.SignedBeaconBlock
	require.NotPanics(t, func() {
		var err error
		got, err = f.refreshEnvelopeBlockLocked(common.HexToHash("0x1234"))
		require.NoError(t, err)
	})
	require.Same(t, want, got)
	f.forkGraph = blockRefreshForkGraph{block: want, rejected: true}
	_, err := f.refreshEnvelopeBlockLocked(common.Hash{1})
	require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
}

func TestNewPayloadWithAdmissionDefersNonBlobTransactionValidation(t *testing.T) {
	payload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
	payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions([][]byte{{types.DynamicFeeTxType, 0xc0}})
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	invalidTransaction := errors.New("invalid transaction")
	engine.EXPECT().NewPayload(gomock.Any(), payload, gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusInvalidated, invalidTransaction)
	f := &ForkChoiceStore{engine: engine}

	status, err := f.NewPayloadWithAdmission(t.Context(), payload, nil, []common.Hash{}, nil)

	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
	require.ErrorIs(t, err, invalidTransaction)
}

func TestNewPayloadWithAdmissionSerializesCallers(t *testing.T) {
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	started := make(chan struct{}, 2)
	release := make(chan struct{}, 2)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Times(2).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			started <- struct{}{}
			<-release
			return execution_client.PayloadStatusValidated, nil
		})

	f := &ForkChoiceStore{engine: engine}
	call := func(done chan<- error) {
		_, err := f.NewPayloadWithAdmission(context.Background(), nil, nil, nil, nil)
		done <- err
	}
	done := make(chan error, 2)
	go call(done)
	go call(done)

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first NewPayload call did not start")
	}
	select {
	case <-started:
		t.Fatal("second NewPayload call bypassed shared admission")
	case <-time.After(20 * time.Millisecond):
	}
	release <- struct{}{}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("second NewPayload call did not start after admission release")
	}
	release <- struct{}{}
	require.NoError(t, <-done)
	require.NoError(t, <-done)
}

func TestNewPayloadWithAdmissionHoldsPayloadPreparation(t *testing.T) {
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	started := make(chan struct{})
	release := make(chan struct{})
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			close(started)
			<-release
			return execution_client.PayloadStatusValidated, nil
		},
	)
	f := &ForkChoiceStore{engine: engine}
	payload := &cltypes.Eth1Block{SlotNumber: 10}
	done := make(chan error, 1)
	go func() {
		_, err := f.NewPayloadWithAdmission(t.Context(), payload, nil, nil, nil)
		done <- err
	}()
	<-started

	_, _, ok := f.TryBeginPayloadPreparation(t.Context(), 10, 11)
	require.False(t, ok)
	close(release)
	require.NoError(t, <-done)
	_, finish, ok := f.TryBeginPayloadPreparation(t.Context(), 10, 11)
	require.True(t, ok)
	finish()
}

func TestPersistedEnvelopeDoesNotSynthesizeValidatedELResult(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	require.NoError(t, envelope.Message.Payload.BlockAccessList.SetBytes([]byte{0xc0}))
	resignAdmissionEnvelope(t, cfg, blockState, envelope)

	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusNotValidated, nil)
	verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](1)
	require.NoError(t, err)
	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	executionPayloadGasLimit, err := lru.New[common.Hash, uint64](1)
	require.NoError(t, err)
	eth2Roots, err := lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	graph := &admissionPersistingForkGraph{
		persistingEnvelopeForkGraph: persistingEnvelopeForkGraph{
			dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
		},
		stateRead: make(chan struct{}),
	}
	f := &ForkChoiceStore{
		beaconCfg:                  cfg,
		engine:                     engine,
		forkGraph:                  graph,
		optimisticStore:            optimistic.NewOptimisticStore(),
		verifiedExecutionPayload:   verifiedExecutionPayload,
		executionPayloadStatus:     executionPayloadStatus,
		executionPayloadGasLimit:   executionPayloadGasLimit,
		eth2Roots:                  eth2Roots,
		payloadValidationAdmission: make(chan struct{}, 1),
	}
	f.payloadValidationOnce.Do(func() {})
	f.payloadValidationAdmission <- struct{}{}
	f.finalizedCheckpoint.Store(solid.Checkpoint{})

	done := make(chan error, 1)
	go func() {
		done <- f.OnExecutionPayload(context.Background(), envelope, false, true)
	}()
	<-graph.stateRead
	require.Eventually(t, func() bool {
		return f.ExecutionPayloadApplyInFlight(envelope.Message.BeaconBlockRoot)
	}, lockScopeTimeout, time.Millisecond)
	require.NoError(t, f.OnExecutionPayload(context.Background(), envelope, false, false))
	<-f.payloadValidationAdmission

	require.ErrorIs(t, <-done, ErrIgnore)
	require.False(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
	if status, ok := executionPayloadStatus.Get(envelope.Message.Payload.BlockHash); ok {
		require.NotEqualValues(t, execution_client.PayloadStatusValidated, status)
	}
}

func TestValidatePayloadWithELDoesNotWaitForUnrelatedForkChoiceWriter(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engineStarted := make(chan struct{})
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			close(engineStarted)
			return execution_client.PayloadStatusValidated, nil
		})

	f := &ForkChoiceStore{
		beaconCfg:                  cfg,
		engine:                     engine,
		forkGraph:                  payloadVoteForkGraph{},
		payloadValidationAdmission: make(chan struct{}, 1),
	}
	f.payloadValidationOnce.Do(func() {})
	f.payloadValidationAdmission <- struct{}{}
	body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
	body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
		BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](0, 48),
	}}
	block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Body: body}}
	envelope := cltypes.NewExecutionPayloadEnvelope(cfg)
	envelope.Payload.Transactions = solid.NewProgressiveTransactionsSSZ()

	done := make(chan struct{})
	validationLocked := make(chan struct{})
	startValidation := make(chan struct{})
	go func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		close(validationLocked)
		<-startValidation
		_, _ = f.validatePayloadWithEL(context.Background(), envelope, block, common.HexToHash("0x1234"))
		close(done)
	}()
	<-validationLocked
	close(startValidation)

	writerAcquired := make(chan struct{})
	releaseWriter := make(chan struct{})
	go func() {
		f.mu.Lock()
		close(writerAcquired)
		<-releaseWriter
		f.mu.Unlock()
	}()
	select {
	case <-writerAcquired:
	case <-time.After(time.Second):
		t.Fatal("unrelated writer did not acquire forkchoice lock")
	}
	<-f.payloadValidationAdmission
	select {
	case <-engineStarted:
	case <-time.After(50 * time.Millisecond):
		close(releaseWriter)
		<-done
		t.Fatal("admitted NewPayload waited for an unrelated forkchoice writer")
	}
	close(releaseWriter)
	<-done
}

func TestValidatePayloadWithELReportsAdmissionCancellation(t *testing.T) {
	f := &ForkChoiceStore{
		engine:                     execution_client.NewMockExecutionEngine(gomock.NewController(t)),
		payloadValidationAdmission: make(chan struct{}, 1),
	}
	f.payloadValidationOnce.Do(func() {})
	f.payloadValidationAdmission <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	f.mu.Lock()
	status, err := f.newPayloadWhileYieldingForkChoiceLock(ctx, nil, nil, nil, nil)
	f.mu.Unlock()

	require.EqualValues(t, execution_client.PayloadStatusNone, status)
	require.ErrorIs(t, err, ErrPayloadValidationInterrupted)
	require.ErrorIs(t, err, context.Canceled)
}

func TestExecutionPayloadAdmissionCancellationTransfersPendingOwnership(t *testing.T) {
	for _, local := range []bool{false, true} {
		t.Run(fmt.Sprintf("local=%t", local), func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
			require.NoError(t, err)
			pendingLocal, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
			require.NoError(t, err)
			f := &ForkChoiceStore{
				beaconCfg:                      cfg,
				engine:                         execution_client.NewMockExecutionEngine(gomock.NewController(t)),
				forkGraph:                      dataAvailabilityForkGraph{state: blockState, block: block},
				pendingEnvelopes:               pending,
				pendingLocalSelfBuildEnvelopes: pendingLocal,
				payloadValidationAdmission:     make(chan struct{}, 1),
			}
			f.payloadValidationOnce.Do(func() {})
			f.payloadValidationAdmission <- struct{}{}
			f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 9})
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			if local {
				err = f.ApplyLocalSelfBuildEnvelope(ctx, envelope)
			} else {
				err = f.OnExecutionPayload(ctx, envelope, false, true)
			}
			require.ErrorIs(t, err, ErrPayloadValidationInterrupted)
			require.ErrorIs(t, err, context.Canceled)
			// Not an IGNORE: the REST publication of the proposer's own envelope takes the 202 + publish path.
			require.NotErrorIs(t, err, ErrIgnore)
			origin := pending
			if local {
				origin = pendingLocal
			}
			queued, ok := origin.Peek(envelope.Message.BeaconBlockRoot)
			require.True(t, ok)
			require.Same(t, envelope, queued)

			f.RetryPendingExecutionPayloadEnvelopes(ctx, 1)
			require.False(t, origin.Contains(envelope.Message.BeaconBlockRoot))
		})
	}
}

// verdictRecordingForkGraph lets an EL verdict be recorded on the data-availability fixture.
type verdictRecordingForkGraph struct {
	dataAvailabilityForkGraph
}

func (verdictRecordingForkGraph) IsBlockInvalid(common.Hash) bool          { return false }
func (verdictRecordingForkGraph) MarkHeaderAsInvalid(common.Hash)          {}
func (verdictRecordingForkGraph) IsPayloadUnavailable(common.Hash) bool    { return false }
func (verdictRecordingForkGraph) MarkPayloadAvailable(common.Hash)         {}
func (verdictRecordingForkGraph) MarkPayloadUnavailable(common.Hash)       {}
func (verdictRecordingForkGraph) MarkPayloadAccepted(common.Hash, bool)    {}
func (verdictRecordingForkGraph) ClearPayloadAccepted(common.Hash)         {}
func (verdictRecordingForkGraph) PayloadAccepted(common.Hash) (bool, bool) { return false, false }

// The apply of an envelope that passed its signature check is in flight until it returns; an
// envelope the EL rejects stops counting then, although its arrival stays recorded.
func TestExecutionPayloadApplyInFlightEndsWithARejectedEnvelope(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	engine, entered, release := blockingEngine(t, 1, execution_client.PayloadStatusInvalidated, errors.New("invalid payload"))
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	pendingLocal, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	f := newPayloadVoteTestStore(t, root, false, false)
	f.beaconCfg = cfg
	f.engine = engine
	f.forkGraph = verdictRecordingForkGraph{dataAvailabilityForkGraph{state: blockState, block: block}}
	f.pendingEnvelopes = pending
	f.pendingLocalSelfBuildEnvelopes = pendingLocal
	f.executionPayloadGasLimit, err = lru.New[common.Hash, uint64](queueCacheSize)
	require.NoError(t, err)
	require.False(t, f.ExecutionPayloadApplyInFlight(root))

	done := make(chan error, 1)
	go func() { done <- f.OnExecutionPayload(t.Context(), envelope, false, true) }()
	awaitSignal(t, entered, "NewPayload")
	require.True(t, f.ExecutionPayloadApplyInFlight(root))
	close(release)
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(lockScopeTimeout):
		t.Fatal("the apply did not return")
	}

	require.False(t, f.ExecutionPayloadApplyInFlight(root))
	require.True(t, f.ExecutionPayloadReceivedBefore(root, time.Now().Add(time.Second)), "the arrival stays recorded")
}

func TestExecutionPayloadApplyInFlightCoversAcceptedImportBeforeApply(t *testing.T) {
	root := common.Hash{1}
	f := &ForkChoiceStore{}

	finish := f.BeginPendingPayloadEnvelope(root)
	require.True(t, f.ExecutionPayloadApplyInFlight(root))
	require.False(t, f.ExecutionPayloadApplyInFlight(common.Hash{2}))
	finish()
	require.False(t, f.ExecutionPayloadApplyInFlight(root))
}

// availabilityRecordingForkGraph keeps the payload availability fork choice marks.
type availabilityRecordingForkGraph struct {
	*persistingEnvelopeForkGraph
	unavailable map[common.Hash]bool
}

func (g availabilityRecordingForkGraph) IsPayloadUnavailable(root common.Hash) bool {
	return g.unavailable[root]
}

func (g availabilityRecordingForkGraph) MarkPayloadAvailable(root common.Hash) {
	delete(g.unavailable, root)
}

func (g availabilityRecordingForkGraph) MarkPayloadUnavailable(root common.Hash) {
	g.unavailable[root] = true
}

// A NewPayload whose context ends inside the EL call is no verdict: the envelope stays pending
// and no status is recorded, where recording None would hide a locally available payload.
func TestExecutionPayloadInterruptedInsideTheELCallStaysPending(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ *cltypes.Eth1Block, _ *common.Hash, _ []common.Hash, _ []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			cancel()
			return execution_client.PayloadStatusNone, ctx.Err()
		})
	byHash, err := lru.New[common.Hash, execution_client.PayloadStatus](queueCacheSize)
	require.NoError(t, err)
	byRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](queueCacheSize)
	require.NoError(t, err)
	graph := availabilityRecordingForkGraph{
		persistingEnvelopeForkGraph: &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}},
		unavailable:                 map[common.Hash]bool{},
	}
	f := &ForkChoiceStore{
		beaconCfg:              cfg,
		engine:                 engine,
		forkGraph:              graph,
		pendingEnvelopes:       pending,
		executionPayloadStatus: byHash,
		payloadStatusByRoot:    byRoot,
		optimisticStore:        optimistic.NewOptimisticStore(),
	}
	f.executionPayloadGasLimit, err = lru.New[common.Hash, uint64](queueCacheSize)
	require.NoError(t, err)
	f.eth2Roots, err = lru.New[common.Hash, common.Hash](queueCacheSize)
	require.NoError(t, err)
	f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 9})
	root := envelope.Message.BeaconBlockRoot

	err = f.OnExecutionPayload(ctx, envelope, false, true)

	require.ErrorIs(t, err, ErrPayloadValidationInterrupted)
	queued, ok := pending.Peek(root)
	require.True(t, ok)
	require.Same(t, envelope, queued)
	_, recorded := f.GetRecentExecutionPayloadStatusByRoot(root)
	require.False(t, recorded)
	require.False(t, graph.IsPayloadUnavailable(root))
	require.False(t, graph.HasEnvelope(root))
}

func TestLocalSelfBuildPersistenceFailureIsRetryable(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	require.NoError(t, err)
	injected := errors.New("injected envelope persistence failure")
	f := &ForkChoiceStore{
		beaconCfg: cfg,
		forkGraph: dumpFailingForkGraph{
			dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
			err:                       injected,
		},
		pendingLocalSelfBuildEnvelopes: pending,
	}

	err = f.ApplyLocalSelfBuildEnvelope(context.Background(), envelope)

	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopePersistenceFailed)
	require.ErrorIs(t, err, injected)
	queued, ok := pending.Peek(envelope.Message.BeaconBlockRoot)
	require.True(t, ok)
	require.Same(t, envelope, queued)
}

func TestExecutionPayloadIngressRejectsPayloadThatDoesNotDeriveClaimedBlockHash(t *testing.T) {
	for _, test := range []struct {
		name            string
		withEngine      bool
		validatePayload bool
	}{
		{name: "deferred validation", withEngine: true},
		{name: "engine-less sync persistence"},
		{name: "engine-less network persistence", validatePayload: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			envelope.Message.Payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions([][]byte{{types.BlobTxType, 0xc0}})
			resignAdmissionEnvelope(t, cfg, blockState, envelope)
			f, graph := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
			if test.withEngine {
				f.engine = execution_client.NewMockExecutionEngine(gomock.NewController(t))
			}

			err := f.OnExecutionPayload(t.Context(), envelope, false, test.validatePayload)

			require.ErrorContains(t, err, "mismatching hash")
			require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
			require.False(t, graph.IsBlockInvalid(envelope.Message.BeaconBlockRoot))
			require.False(t, f.IsEnvelopeRejected(envelope.Message.BeaconBlockRoot))
			_, recorded := f.GetRecentExecutionPayloadStatus(envelope.Message.Payload.BlockHash)
			require.False(t, recorded)
		})
	}
}

func TestExecutionPayloadGossipRejectsIncorrectBlockHash(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	envelope.Message.Payload.GasUsed++
	resignAdmissionEnvelope(t, cfg, blockState, envelope)
	f := &ForkChoiceStore{
		beaconCfg: cfg,
		forkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
	}
	f.finalizedCheckpoint.Store(solid.Checkpoint{})

	require.Error(t, f.ValidateExecutionPayloadEnvelopeForGossip(envelope))
}

func TestExecutionPayloadGossipTransactionLimits(t *testing.T) {
	txs, err := types.MarshalTransactionsBinary(types.Transactions{
		&types.LegacyTx{CommonTx: types.CommonTx{To: &common.Address{1}, GasLimit: 21_000}},
		&types.LegacyTx{CommonTx: types.CommonTx{To: &common.Address{1}, GasLimit: 21_000, Nonce: 1}},
	})
	require.NoError(t, err)
	for _, tc := range []struct {
		name           string
		parentGasLimit uint64
		transactions   [][]byte
		wantErr        string
	}{
		// The two parent gas limits allow 8,191 and 8,192 gas respectively.
		{"one gas below two transactions", 8_185, txs, "execution payload contains too many transactions"},
		{"exactly two transactions", 8_186, txs, ""},
		{"empty transaction", 8_186, [][]byte{{}}, "execution payload contains an empty transaction"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			payload := envelope.Message.Payload
			payload.ParentHash = common.Hash{11}
			payload.GasLimit = 2 * cfg.MinTransactionGas
			payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions(tc.transactions)
			bid := block.Block.Body.SignedExecutionPayloadBid.Message
			bid.ParentBlockHash, bid.GasLimit = payload.ParentHash, payload.GasLimit
			blockState.SetLatestBlockHash(payload.ParentHash)
			rebindAdmissionPayload(t, blockState, block, envelope)
			resignAdmissionEnvelope(t, cfg, blockState, envelope)

			full := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
			full.Block.Slot = block.Block.Slot - 2
			full.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = payload.ParentHash
			full.Block.Body.SignedExecutionPayloadBid.Message.GasLimit = tc.parentGasLimit
			skipped := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
			skipped.Block.Slot = block.Block.Slot - 1
			skipped.Block.ParentRoot = common.Hash{1}
			skipped.Block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = payload.ParentHash
			skipped.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = common.Hash{12}
			root := envelope.Message.BeaconBlockRoot
			store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: &getFinalizedExecutionHashForkGraph{
				blocks: map[common.Hash]*cltypes.SignedBeaconBlock{root: block, block.Block.ParentRoot: skipped, skipped.Block.ParentRoot: full},
				states: map[common.Hash]*state2.CachingBeaconState{root: blockState},
			}}
			store.finalizedCheckpoint.Store(solid.Checkpoint{})

			err := store.ValidateExecutionPayloadEnvelopeForGossip(envelope)
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tc.wantErr)
			}
		})
	}
}

func TestExecutionPayloadIngressDoesNotPersistDerivedHashRejectedByEngine(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	require.NoError(t, envelope.Message.Payload.BlockAccessList.SetBytes([]byte{0xc0}))
	envelope.Message.Payload.GasUsed++
	resignAdmissionEnvelope(t, cfg, blockState, envelope)

	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, payload *cltypes.Eth1Block, parentRoot *common.Hash, _ []common.Hash, requests []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			bal, err := execution_client.DecodeAndValidateBlockAccessList(payload)
			if err != nil {
				return execution_client.PayloadStatusInvalidated, err
			}
			requestsHash := cltypes.ComputeExecutionRequestHash(requests)
			if _, err := payload.RlpHeader(parentRoot, requestsHash, bal); err != nil {
				return execution_client.PayloadStatusInvalidated, err
			}
			return execution_client.PayloadStatusValidated, nil
		})

	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	executionPayloadGasLimit, err := lru.New[common.Hash, uint64](1)
	require.NoError(t, err)
	graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	f := &ForkChoiceStore{
		beaconCfg:                cfg,
		engine:                   engine,
		forkGraph:                graph,
		executionPayloadStatus:   executionPayloadStatus,
		executionPayloadGasLimit: executionPayloadGasLimit,
	}
	f.finalizedCheckpoint.Store(solid.Checkpoint{})

	err = f.OnExecutionPayload(context.Background(), envelope, false, true)

	require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
	require.False(t, graph.invalid.Load())
	require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
}

func TestExecutionPayloadDerivedHashRejectionDoesNotInvalidateVerifiedSibling(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	executionHash := envelope.Message.Payload.BlockHash
	verifiedRoot := common.HexToHash("0xaa")
	envelope.Message.Payload.GasUsed++
	resignAdmissionEnvelope(t, cfg, blockState, envelope)

	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	injected := errors.New("injected invalid block hash")
	gomock.InOrder(
		engine.EXPECT().
			NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(execution_client.PayloadStatusInvalidated, injected),
		engine.EXPECT().
			NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(execution_client.PayloadStatusValidated, nil),
	)

	verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](2)
	require.NoError(t, err)
	verifiedExecutionPayloadHashes, err := lru.New[common.Hash, common.Hash](2)
	require.NoError(t, err)
	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
	require.NoError(t, err)
	payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
	require.NoError(t, err)
	executionPayloadGasLimit, err := lru.New[common.Hash, uint64](2)
	require.NoError(t, err)
	eth2Roots, err := lru.New[common.Hash, common.Hash](2)
	require.NoError(t, err)
	graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	f := &ForkChoiceStore{
		beaconCfg:                      cfg,
		engine:                         engine,
		forkGraph:                      graph,
		optimisticStore:                optimistic.NewOptimisticStore(),
		verifiedExecutionPayload:       verifiedExecutionPayload,
		verifiedExecutionPayloadHashes: verifiedExecutionPayloadHashes,
		executionPayloadStatus:         executionPayloadStatus,
		payloadStatusByRoot:            payloadStatusByRoot,
		executionPayloadGasLimit:       executionPayloadGasLimit,
		eth2Roots:                      eth2Roots,
	}
	f.finalizedCheckpoint.Store(solid.Checkpoint{})
	f.MarkPayloadVerified(verifiedRoot, executionHash)

	err = f.OnExecutionPayload(context.Background(), envelope, false, true)

	require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
	require.ErrorContains(t, err, "mismatching hash")
	require.True(t, verifiedExecutionPayload.Contains(verifiedRoot))
	require.False(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
	require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
	require.False(t, graph.invalid.Load())
	_, ok := payloadStatusByRoot.Get(envelope.Message.BeaconBlockRoot)
	require.False(t, ok)

	envelope.Message.Payload.GasUsed--
	resignAdmissionEnvelope(t, cfg, blockState, envelope)
	require.NoError(t, f.OnExecutionPayload(context.Background(), envelope, false, true))
	require.True(t, verifiedExecutionPayload.Contains(verifiedRoot))
	require.True(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
	require.True(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
	require.False(t, graph.invalid.Load())
}

func TestValidatePayloadBlobHashes(t *testing.T) {
	hashes := []common.Hash{{1, 1}, {1, 2}, {1, 3}}
	blob := &types.BlobTx{
		DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{To: &common.Address{1}}},
		BlobVersionedHashes:   hashes[:2],
	}
	frame := &types.FrameTransaction{Frames: []types.Frame{{}}, BlobVersionedHashes: hashes[2:]}
	raw, err := types.MarshalTransactionsBinary(types.Transactions{
		&types.LegacyTx{}, &types.AccessListTx{}, &types.DynamicFeeTransaction{},
		&types.SetCodeTransaction{DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{To: &common.Address{1}}}},
		blob, &types.DynamicFeeTransaction{}, frame,
	})
	require.NoError(t, err)
	var wrapped bytes.Buffer
	require.NoError(t, blob.EncodeRLP(&wrapped))

	for _, tc := range []struct {
		name         string
		transactions [][]byte
		expected     []common.Hash
		mismatch     bool
	}{
		{name: "empty"},
		{name: "non-blob", transactions: raw[:4]},
		{name: "mixed", transactions: raw, expected: hashes},
		{name: "no commitments", transactions: raw, mismatch: true},
		{name: "missing commitment", transactions: raw, expected: hashes[:2], mismatch: true},
		{name: "extra commitment", transactions: raw, expected: append(hashes, common.Hash{1, 4}), mismatch: true},
		{name: "reordered", transactions: raw, expected: []common.Hash{hashes[1], hashes[0], hashes[2]}, mismatch: true},
		{name: "wrapped blob", transactions: [][]byte{wrapped.Bytes()}, mismatch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
			payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions(tc.transactions)
			err := ValidatePayloadBlobHashes(payload, tc.expected)
			if tc.mismatch {
				require.ErrorIs(t, err, misc.ErrMismatchBlobHashes)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidatePayloadBlobHashesRejectsUndecodableCandidates(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{name: "empty transaction"},
		{name: "blob type without payload", raw: []byte{types.BlobTxType}},
		{name: "blob transaction with empty payload list", raw: []byte{types.BlobTxType, 0xc0}},
		{name: "frame transaction with empty payload list", raw: []byte{types.FrameTxType, 0xc0}},
		{name: "unknown transaction type", raw: []byte{0x7f, 0xc0}},
		{name: "RLP string instead of transaction", raw: []byte{0x81, types.BlobTxType}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
			payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions([][]byte{tc.raw})
			err := ValidatePayloadBlobHashes(payload, []common.Hash{})
			require.Error(t, err)
			require.NotErrorIs(t, err, misc.ErrMismatchBlobHashes)
		})
	}
}

func TestExecutionPayloadInvalidSignatureDoesNotRecordTerminalVerdict(t *testing.T) {
	for _, failure := range []string{"blob mismatch", "decode failure"} {
		for _, mode := range []struct {
			name            string
			withEngine      bool
			validatePayload bool
		}{
			{name: "validated", withEngine: true, validatePayload: true},
			{name: "deferred", withEngine: true},
			{name: "without engine", validatePayload: true},
		} {
			t.Run(failure+"/"+mode.name, func(t *testing.T) {
				cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
				payload := envelope.Message.Payload
				if failure == "blob mismatch" {
					block.Block.Body.SignedExecutionPayloadBid.Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
					rebindAdmissionBlockRoot(t, blockState, block, envelope)
				} else {
					setUndecodablePayload(t, blockState, block, envelope, types.BlobTxType)
				}
				signAdmissionEnvelopeWithKey(t, cfg, blockState, envelope, otherSigningKey)
				f, graph := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
				if mode.withEngine {
					f.engine = execution_client.NewMockExecutionEngine(gomock.NewController(t))
				}

				err := f.OnExecutionPayload(t.Context(), envelope, false, mode.validatePayload)

				require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
				require.False(t, f.IsEnvelopeRejected(envelope.Message.BeaconBlockRoot))
				require.False(t, graph.invalid.Load())
				_, recorded := f.GetRecentExecutionPayloadStatus(payload.BlockHash)
				require.False(t, recorded)
				require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
				require.ErrorContains(t, err, "signature")
			})
		}
	}
}

func TestExecutionPayloadDecodeFailureIsTerminal(t *testing.T) {
	for _, tx := range []struct {
		name   string
		txType byte
	}{
		{name: "blob", txType: types.BlobTxType},
		{name: "frame", txType: types.FrameTxType},
	} {
		for _, mode := range []struct {
			name            string
			withEngine      bool
			validatePayload bool
		}{
			{name: "validated", withEngine: true, validatePayload: true},
			{name: "deferred", withEngine: true},
			{name: "without engine", validatePayload: true},
		} {
			t.Run(tx.name+"/"+mode.name, func(t *testing.T) {
				cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
				payload := envelope.Message.Payload
				setUndecodablePayload(t, blockState, block, envelope, tx.txType)
				resignAdmissionEnvelope(t, cfg, blockState, envelope)
				f, graph := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
				if mode.withEngine {
					f.engine = execution_client.NewMockExecutionEngine(gomock.NewController(t))
				}

				err := f.OnExecutionPayload(t.Context(), envelope, false, mode.validatePayload)

				require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
				require.NotErrorIs(t, err, misc.ErrMismatchBlobHashes)
				status, recorded := f.GetRecentExecutionPayloadStatus(payload.BlockHash)
				require.True(t, recorded, "authenticated decode failures must record an execution verdict")
				require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
				require.False(t, graph.invalid.Load())
				require.False(t, f.IsEnvelopeRejected(envelope.Message.BeaconBlockRoot))
				require.False(t, f.HasEnvelope(envelope.Message.BeaconBlockRoot))

				child := cltypes.NewBeaconBlock(cfg, clparams.GloasVersion)
				child.ParentRoot = envelope.Message.BeaconBlockRoot
				child.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = payload.BlockHash
				err = f.validateParentPayloadPath(child, mode.withEngine)
				require.ErrorContains(t, err, "parent execution payload is invalid")
				require.NotErrorIs(t, err, ErrParentEnvelopePending)

				f.executionPayloadStatus.Remove(payload.BlockHash)
				err = f.validateParentPayloadPath(child, mode.withEngine)
				require.ErrorContains(t, err, "parent execution payload is invalid")
				require.NotErrorIs(t, err, ErrParentEnvelopePending)
			})
		}
	}
}

func TestExecutionPayloadUnauthenticatedBlobMismatchAllowsRetry(t *testing.T) {
	cfg, blockState, block, envelope := validBlobEnvelopeFixture(t)
	payload := envelope.Message.Payload
	beaconRoot := common.Hash(envelope.Message.BeaconBlockRoot)
	executionHash := payload.BlockHash
	verifiedRoot := common.HexToHash("0xaa")
	authenticTransactions := payload.Transactions
	txn, err := types.UnmarshalTransactionFromBinary(authenticTransactions.UnderlyngReference()[0], false)
	require.NoError(t, err)
	txn.(*types.BlobTx).BlobVersionedHashes[0][1] ^= 1
	raw, err := types.MarshalTransactionsBinary(types.Transactions{txn})
	require.NoError(t, err)
	payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions(raw)
	resignAdmissionEnvelope(t, cfg, blockState, envelope)

	f, graph := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	f.engine = engine
	f.MarkPayloadVerified(verifiedRoot, executionHash)

	err = f.OnExecutionPayload(t.Context(), envelope, false, true)

	require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
	require.NotErrorIs(t, err, misc.ErrMismatchBlobHashes)
	require.ErrorContains(t, err, "mismatching hash")
	require.False(t, f.IsEnvelopeRejected(beaconRoot))
	require.False(t, f.IsEnvelopeRejected(verifiedRoot))
	require.True(t, f.verifiedExecutionPayload.Contains(verifiedRoot))
	require.False(t, f.IsPayloadVerified(beaconRoot))
	require.False(t, graph.HasEnvelope(beaconRoot))
	require.False(t, graph.invalid.Load())
	_, ok := f.payloadStatusByRoot.Get(beaconRoot)
	require.False(t, ok)
	status, ok := f.GetRecentExecutionPayloadStatus(executionHash)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusValidated, status)

	payload.Transactions = authenticTransactions
	resignAdmissionEnvelope(t, cfg, blockState, envelope)
	engine.EXPECT().
		NewPayload(gomock.Any(), payload, gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusValidated, nil)
	require.NoError(t, f.OnExecutionPayload(t.Context(), envelope, false, true))
	require.True(t, f.verifiedExecutionPayload.Contains(verifiedRoot))
	require.False(t, f.IsEnvelopeRejected(beaconRoot))
	require.True(t, f.IsPayloadVerified(beaconRoot))
	require.True(t, graph.HasEnvelope(beaconRoot))
	require.False(t, graph.invalid.Load())
}

type blobPurgeRecorder struct {
	execmodule.ExecutionModule
	hashes []common.Hash
}

func (r *blobPurgeRecorder) ScheduleBadBlockPurge(hash common.Hash, _ uint64) {
	r.hashes = append(r.hashes, hash)
}

func newBlobPurgeTestClient(t *testing.T) (*execution_client.ExecutionClientDirect, *blobPurgeRecorder) {
	t.Helper()
	recorder := new(blobPurgeRecorder)
	client, err := execution_client.NewExecutionClientDirect(chainreader.NewChainReaderEth1(chain.AllProtocolChanges, recorder, time.Second), nil)
	require.NoError(t, err)
	return client, recorder
}

func TestGloasBlobMismatchSchedulesPurge(t *testing.T) {
	for _, tc := range []struct {
		name      string
		blobGas   uint64
		wrongHash bool
		wantPurge bool
	}{
		{name: "wrong commitments only", blobGas: misc.GetBlobGasUsed(1)},
		{name: "wrong commitments and blob gas", wantPurge: true},
		{name: "unverified execution hash", blobGas: misc.GetBlobGasUsed(1), wrongHash: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validBlobEnvelopeFixture(t)
			bid := block.Block.Body.SignedExecutionPayloadBid.Message
			bid.BlobKzgCommitments.Append(new(cltypes.KZGCommitment))
			payload := envelope.Message.Payload
			payload.BlobGasUsed = tc.blobGas
			rebindAdmissionPayload(t, blockState, block, envelope)
			if tc.wrongHash {
				payload.BlobGasUsed = 0
			}
			resignAdmissionEnvelope(t, cfg, blockState, envelope)
			f, _ := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
			client, purges := newBlobPurgeTestClient(t)
			f.engine = client
			checkRejection := func(err error) {
				t.Helper()
				if tc.wrongHash {
					require.ErrorContains(t, err, "mismatching hash")
				} else {
					require.ErrorIs(t, err, misc.ErrMismatchBlobHashes)
				}
				if tc.wantPurge {
					require.Equal(t, []common.Hash{payload.BlockHash}, purges.hashes)
				} else {
					require.Empty(t, purges.hashes)
				}
				purges.hashes = nil
			}

			requests := cltypes.GetExecutionRequestsList(cfg, envelope.Message.ExecutionRequests)
			status, err := f.NewPayloadWithAdmission(t.Context(), payload, &block.Block.ParentRoot, bid.VersionedHashes(), requests)
			require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
			checkRejection(err)

			err = f.OnExecutionPayload(t.Context(), envelope, false, true)
			require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
			require.Equal(t, !tc.wrongHash, f.IsEnvelopeRejected(envelope.Message.BeaconBlockRoot))
			checkRejection(err)
		})
	}
}

func TestExecutionPayloadBlobCommitmentMismatchPreservesVerifiedSibling(t *testing.T) {
	for _, mode := range []struct {
		name            string
		withEngine      bool
		validatePayload bool
		checkBlobData   bool
		consensus       bool
	}{
		{name: "validated", withEngine: true, validatePayload: true},
		{name: "deferred", withEngine: true},
		{name: "without engine", validatePayload: true},
		{name: "validated missing columns", withEngine: true, validatePayload: true, checkBlobData: true},
		{name: "deferred missing columns", withEngine: true, checkBlobData: true},
		{name: "without engine missing columns", validatePayload: true, checkBlobData: true},
		{name: "consensus missing columns", withEngine: true, consensus: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			verifiedRoot := common.Hash(envelope.Message.BeaconBlockRoot)
			executionHash := envelope.Message.Payload.BlockHash
			block.Block.Body.SignedExecutionPayloadBid.Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{0xc0})
			rebindAdmissionBlockRoot(t, blockState, block, envelope)
			require.NotEqual(t, verifiedRoot, envelope.Message.BeaconBlockRoot)
			resignAdmissionEnvelope(t, cfg, blockState, envelope)

			f, graph := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
			if mode.withEngine {
				f.engine = execution_client.NewMockExecutionEngine(gomock.NewController(t))
			}
			pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
			require.NoError(t, err)
			f.pendingEnvelopes = pending
			peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
			peerDas.EXPECT().IsDataAvailable(block.Block.Slot, envelope.Message.BeaconBlockRoot).Return(false, nil).AnyTimes()
			f.peerDas = peerDas
			f.syncedDataManager = synced_data.NewSyncedDataManager(cfg, true)
			f.MarkPayloadVerified(verifiedRoot, executionHash)

			if mode.consensus {
				err = f.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, true)
			} else {
				err = f.OnExecutionPayload(t.Context(), envelope, mode.checkBlobData, mode.validatePayload)
			}

			require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
			require.ErrorIs(t, err, misc.ErrMismatchBlobHashes)
			require.True(t, f.IsEnvelopeRejected(envelope.Message.BeaconBlockRoot))
			require.False(t, f.IsEnvelopeRejected(verifiedRoot))
			require.True(t, f.verifiedExecutionPayload.Contains(verifiedRoot))
			require.False(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
			require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
			require.False(t, graph.invalid.Load())
			require.False(t, f.HasPendingExecutionPayloadEnvelope(envelope.Message.BeaconBlockRoot))
			status, ok := f.GetRecentExecutionPayloadStatus(executionHash)
			require.True(t, ok)
			require.EqualValues(t, execution_client.PayloadStatusValidated, status)
		})
	}
}

func TestAuthenticatedExecutionPayloadInvalidationRevokesVerifiedSibling(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	executionHash := envelope.Message.Payload.BlockHash
	verifiedRoot := common.HexToHash("0xcc")
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusInvalidated, errors.New("injected invalid payload"))

	verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](2)
	require.NoError(t, err)
	verifiedExecutionPayloadHashes, err := lru.New[common.Hash, common.Hash](2)
	require.NoError(t, err)
	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
	require.NoError(t, err)
	payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
	require.NoError(t, err)
	executionPayloadGasLimit, err := lru.New[common.Hash, uint64](2)
	require.NoError(t, err)
	graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	f := &ForkChoiceStore{
		beaconCfg:                      cfg,
		engine:                         engine,
		forkGraph:                      graph,
		verifiedExecutionPayload:       verifiedExecutionPayload,
		verifiedExecutionPayloadHashes: verifiedExecutionPayloadHashes,
		executionPayloadStatus:         executionPayloadStatus,
		payloadStatusByRoot:            payloadStatusByRoot,
		executionPayloadGasLimit:       executionPayloadGasLimit,
	}
	f.finalizedCheckpoint.Store(solid.Checkpoint{})
	f.MarkPayloadVerified(verifiedRoot, executionHash)

	err = f.OnExecutionPayload(context.Background(), envelope, false, true)

	require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
	require.False(t, f.IsPayloadVerified(verifiedRoot))
	require.False(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
	require.False(t, graph.invalid.Load())
	status, ok := f.GetRecentExecutionPayloadStatus(executionHash)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
}

func TestCachedValidatedHashDoesNotVerifySiblingWithoutHashAuthentication(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status execution_client.PayloadStatus
		err    error
	}{
		{name: "engine unavailable", status: execution_client.PayloadStatusNone, err: errors.New("injected engine transport failure")},
		{name: "engine syncing", status: execution_client.PayloadStatusNotValidated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			executionHash := envelope.Message.Payload.BlockHash
			verifiedRoot := common.HexToHash("0xbb")
			envelope.Message.Payload.GasUsed++
			resignAdmissionEnvelope(t, cfg, blockState, envelope)

			ctrl := gomock.NewController(t)
			engine := execution_client.NewMockExecutionEngine(ctrl)
			engine.EXPECT().
				NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(tc.status, tc.err)

			verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](2)
			require.NoError(t, err)
			verifiedExecutionPayloadHashes, err := lru.New[common.Hash, common.Hash](2)
			require.NoError(t, err)
			executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
			require.NoError(t, err)
			payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
			require.NoError(t, err)
			executionPayloadGasLimit, err := lru.New[common.Hash, uint64](2)
			require.NoError(t, err)
			graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
			f := &ForkChoiceStore{
				beaconCfg:                      cfg,
				engine:                         engine,
				forkGraph:                      graph,
				optimisticStore:                optimistic.NewOptimisticStore(),
				verifiedExecutionPayload:       verifiedExecutionPayload,
				verifiedExecutionPayloadHashes: verifiedExecutionPayloadHashes,
				executionPayloadStatus:         executionPayloadStatus,
				payloadStatusByRoot:            payloadStatusByRoot,
				executionPayloadGasLimit:       executionPayloadGasLimit,
			}
			f.finalizedCheckpoint.Store(solid.Checkpoint{})
			f.MarkPayloadVerified(verifiedRoot, executionHash)

			err = f.OnExecutionPayload(context.Background(), envelope, false, true)

			require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
			require.ErrorContains(t, err, "mismatching hash")
			require.True(t, verifiedExecutionPayload.Contains(verifiedRoot))
			require.False(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
			require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
		})
	}
}

func TestExecutionPayloadIngressDoesNotPersistUncheckedHashWhenEngineUnavailable(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	require.NoError(t, envelope.Message.Payload.BlockAccessList.SetBytes([]byte{0xc0}))
	envelope.Message.Payload.GasUsed++
	resignAdmissionEnvelope(t, cfg, blockState, envelope)

	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	injected := errors.New("injected engine transport failure")
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusNone, injected)

	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	executionPayloadGasLimit, err := lru.New[common.Hash, uint64](1)
	require.NoError(t, err)
	eth2Roots, err := lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	optimisticStore := optimistic.NewOptimisticStore()
	f := &ForkChoiceStore{
		beaconCfg:                cfg,
		engine:                   engine,
		forkGraph:                graph,
		optimisticStore:          optimisticStore,
		executionPayloadStatus:   executionPayloadStatus,
		executionPayloadGasLimit: executionPayloadGasLimit,
		eth2Roots:                eth2Roots,
	}
	f.finalizedCheckpoint.Store(solid.Checkpoint{})

	err = f.OnExecutionPayload(context.Background(), envelope, false, true)

	require.ErrorContains(t, err, "mismatching hash")
	require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
	require.False(t, optimisticStore.IsOptimistic(envelope.Message.BeaconBlockRoot))
}

func TestExecutionPayloadWithoutEngineVerdictStaysPending(t *testing.T) {
	for _, tc := range []struct {
		name      string
		engineErr error
		local     bool
	}{
		{name: "engine unavailable", engineErr: errors.New("engine transport failure")},
		{name: "no verdict"},
		{name: "no verdict on local build", local: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			f, graph := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
			engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
			engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(execution_client.PayloadStatusNone, tc.engineErr)
			f.engine = engine
			pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)

			if tc.local {
				f.pendingLocalSelfBuildEnvelopes = pending
				err = f.ApplyLocalSelfBuildEnvelope(t.Context(), envelope)
			} else {
				f.pendingEnvelopes = pending
				err = f.OnExecutionPayload(t.Context(), envelope, false, true)
			}

			require.ErrorIs(t, err, ErrIgnore)
			if tc.engineErr != nil {
				require.ErrorIs(t, err, tc.engineErr)
			}
			root := envelope.Message.BeaconBlockRoot
			require.False(t, graph.HasEnvelope(root))
			require.True(t, pending.Contains(root))
			_, recorded := f.GetRecentExecutionPayloadStatus(envelope.Message.Payload.BlockHash)
			require.False(t, recorded)

			engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(execution_client.PayloadStatusValidated, nil)
			f.ProcessPendingExecutionPayloadEnvelope(t.Context(), root, false)
			require.True(t, graph.HasEnvelope(root))
			require.False(t, pending.Contains(root))
		})
	}
}

func TestLocalSelfBuildValidatesPayloadHashWhenEngineUnavailable(t *testing.T) {
	for _, valid := range []bool{false, true} {
		t.Run(fmt.Sprintf("valid=%t", valid), func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			require.NoError(t, envelope.Message.Payload.BlockAccessList.SetBytes([]byte{0xc0}))
			exit := solid.BuilderExitRequest{SourceAddress: common.HexToAddress("0x1234")}
			envelope.Message.ExecutionRequests.BuilderExits.Append(&exit)
			requestsRoot, err := envelope.Message.ExecutionRequests.HashSSZ()
			require.NoError(t, err)
			block.Block.Body.GetSignedExecutionPayloadBid().Message.ExecutionRequestsRoot = requestsRoot
			rebindAdmissionPayload(t, blockState, block, envelope)
			if !valid {
				envelope.Message.Payload.GasUsed++
			}

			ctrl := gomock.NewController(t)
			engine := execution_client.NewMockExecutionEngine(ctrl)
			injected := errors.New("injected engine transport failure")
			engine.EXPECT().
				NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(execution_client.PayloadStatusNone, injected)

			executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
			require.NoError(t, err)
			executionPayloadGasLimit, err := lru.New[common.Hash, uint64](1)
			require.NoError(t, err)
			eth2Roots, err := lru.New[common.Hash, common.Hash](1)
			require.NoError(t, err)
			graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
			f := &ForkChoiceStore{
				beaconCfg:                cfg,
				engine:                   engine,
				forkGraph:                graph,
				optimisticStore:          optimistic.NewOptimisticStore(),
				executionPayloadStatus:   executionPayloadStatus,
				executionPayloadGasLimit: executionPayloadGasLimit,
				eth2Roots:                eth2Roots,
			}
			f.pendingLocalSelfBuildEnvelopes, _ = lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			f.finalizedCheckpoint.Store(solid.Checkpoint{})

			err = f.ApplyLocalSelfBuildEnvelope(context.Background(), envelope)

			if valid {
				require.ErrorIs(t, err, injected)
				require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
				_, queued := f.pendingLocalSelfBuildEnvelopes.Peek(envelope.Message.BeaconBlockRoot)
				require.True(t, queued)
			} else {
				require.ErrorContains(t, err, "mismatching hash")
				require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
				require.Empty(t, f.pendingELPayloads)
			}
		})
	}
}

func TestLocalSelfBuildValidatesPayloadHashWithoutEngine(t *testing.T) {
	for _, valid := range []bool{false, true} {
		t.Run(fmt.Sprintf("valid=%t", valid), func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			require.NoError(t, envelope.Message.Payload.BlockAccessList.SetBytes([]byte{0xc0}))
			if !valid {
				envelope.Message.Payload.GasUsed++
			}
			eth2Roots, err := lru.New[common.Hash, common.Hash](1)
			require.NoError(t, err)
			graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
			f := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph, eth2Roots: eth2Roots}
			f.finalizedCheckpoint.Store(solid.Checkpoint{})

			err = f.ApplyLocalSelfBuildEnvelope(context.Background(), envelope)

			if valid {
				require.NoError(t, err)
				require.True(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
			} else {
				require.ErrorContains(t, err, "mismatching hash")
				require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
			}
		})
	}
}

func TestExecutionPayloadIngressDoesNotOverwriteConcurrentInvalidation(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	require.NoError(t, envelope.Message.Payload.BlockAccessList.SetBytes([]byte{0xc0}))
	resignAdmissionEnvelope(t, cfg, blockState, envelope)

	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engineStarted := make(chan struct{})
	releaseEngine := make(chan struct{})
	injected := errors.New("injected engine transport failure")
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			close(engineStarted)
			<-releaseEngine
			return execution_client.PayloadStatusNone, injected
		})

	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	executionPayloadGasLimit, err := lru.New[common.Hash, uint64](1)
	require.NoError(t, err)
	eth2Roots, err := lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	optimisticStore := optimistic.NewOptimisticStore()
	f := &ForkChoiceStore{
		beaconCfg:                cfg,
		engine:                   engine,
		forkGraph:                graph,
		optimisticStore:          optimisticStore,
		executionPayloadStatus:   executionPayloadStatus,
		payloadStatusByRoot:      payloadStatusByRoot,
		executionPayloadGasLimit: executionPayloadGasLimit,
		eth2Roots:                eth2Roots,
	}
	f.finalizedCheckpoint.Store(solid.Checkpoint{})

	done := make(chan error, 1)
	go func() {
		done <- f.OnExecutionPayload(context.Background(), envelope, false, true)
	}()
	<-engineStarted
	f.MarkPayloadInvalid(envelope.Message.BeaconBlockRoot, envelope.Message.Payload.BlockHash)
	close(releaseEngine)

	require.ErrorIs(t, <-done, ErrInvalidExecutionPayloadEnvelope)
	status, ok := executionPayloadStatus.Get(envelope.Message.Payload.BlockHash)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
	require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
	require.False(t, optimisticStore.IsOptimistic(envelope.Message.BeaconBlockRoot))
	require.Empty(t, f.pendingELPayloads)
}

func TestExecutionPayloadIngressAppliesTerminalResultBeforeDuplicateShortCircuit(t *testing.T) {
	for _, tc := range []struct {
		name            string
		status          execution_client.PayloadStatus
		validationErr   error
		cachedValidated bool
		local           bool
	}{
		{name: "invalidated", status: execution_client.PayloadStatusInvalidated},
		{name: "validated", status: execution_client.PayloadStatusValidated},
		{name: "cached validated none", status: execution_client.PayloadStatusNone, validationErr: errors.New("injected engine transport failure"), cachedValidated: true},
		{name: "cached validated not validated", status: execution_client.PayloadStatusNotValidated, cachedValidated: true},
		{name: "local cached validated none", status: execution_client.PayloadStatusNone, validationErr: errors.New("injected engine transport failure"), cachedValidated: true, local: true},
		{name: "local cached validated not validated", status: execution_client.PayloadStatusNotValidated, cachedValidated: true, local: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			require.NoError(t, envelope.Message.Payload.BlockAccessList.SetBytes([]byte{0xc0}))
			resignAdmissionEnvelope(t, cfg, blockState, envelope)

			graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
			ctrl := gomock.NewController(t)
			engine := execution_client.NewMockExecutionEngine(ctrl)
			engineStarted := make(chan struct{})
			releaseEngine := make(chan struct{})
			engine.EXPECT().
				NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
					close(engineStarted)
					<-releaseEngine
					return tc.status, tc.validationErr
				})

			verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](1)
			require.NoError(t, err)
			executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
			require.NoError(t, err)
			payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
			require.NoError(t, err)
			executionPayloadGasLimit, err := lru.New[common.Hash, uint64](1)
			require.NoError(t, err)
			eth2Roots, err := lru.New[common.Hash, common.Hash](1)
			require.NoError(t, err)
			f := &ForkChoiceStore{
				beaconCfg:                cfg,
				engine:                   engine,
				forkGraph:                graph,
				verifiedExecutionPayload: verifiedExecutionPayload,
				executionPayloadStatus:   executionPayloadStatus,
				payloadStatusByRoot:      payloadStatusByRoot,
				executionPayloadGasLimit: executionPayloadGasLimit,
				eth2Roots:                eth2Roots,
			}
			f.finalizedCheckpoint.Store(solid.Checkpoint{})
			if tc.cachedValidated {
				executionPayloadStatus.Add(envelope.Message.Payload.BlockHash, execution_client.PayloadStatusValidated)
			}

			done := make(chan error, 1)
			go func() {
				if tc.local {
					done <- f.ApplyLocalSelfBuildEnvelope(context.Background(), envelope)
					return
				}
				done <- f.OnExecutionPayload(context.Background(), envelope, false, true)
			}()
			<-engineStarted
			require.NoError(t, f.OnExecutionPayload(context.Background(), envelope, false, false))
			close(releaseEngine)
			err = <-done

			if tc.status == execution_client.PayloadStatusInvalidated {
				require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
				require.False(t, graph.invalid.Load())
				require.False(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
			} else {
				if tc.local {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, ErrIgnore)
				}
				require.True(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
			}
			cachedStatus, ok := executionPayloadStatus.Get(envelope.Message.Payload.BlockHash)
			require.True(t, ok)
			wantStatus := tc.status
			if tc.cachedValidated {
				wantStatus = execution_client.PayloadStatusValidated
			}
			require.EqualValues(t, wantStatus, cachedStatus)
		})
	}
}

func TestCachedValidatedStatusSurvivesPersistenceFailureRetry(t *testing.T) {
	for _, local := range []bool{false, true} {
		for _, retryStatus := range []execution_client.PayloadStatus{
			execution_client.PayloadStatusNone,
			execution_client.PayloadStatusNotValidated,
		} {
			t.Run(fmt.Sprintf("local=%t/status=%d", local, retryStatus), func(t *testing.T) {
				cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
				require.NoError(t, envelope.Message.Payload.BlockAccessList.SetBytes([]byte{0xc0}))
				resignAdmissionEnvelope(t, cfg, blockState, envelope)

				ctrl := gomock.NewController(t)
				engine := execution_client.NewMockExecutionEngine(ctrl)
				calls := atomic.Int32{}
				engine.EXPECT().
					NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
					Times(2).
					DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
						if calls.Add(1) == 1 {
							return execution_client.PayloadStatusValidated, nil
						}
						return retryStatus, nil
					})
				verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](1)
				require.NoError(t, err)
				executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
				require.NoError(t, err)
				payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
				require.NoError(t, err)
				executionPayloadGasLimit, err := lru.New[common.Hash, uint64](1)
				require.NoError(t, err)
				eth2Roots, err := lru.New[common.Hash, common.Hash](1)
				require.NoError(t, err)
				pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
				require.NoError(t, err)
				pendingLocal, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
				require.NoError(t, err)
				injected := errors.New("injected first persistence failure")
				graph := &failOnceEnvelopeForkGraph{
					persistingEnvelopeForkGraph: persistingEnvelopeForkGraph{
						dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
					},
					err: injected,
				}
				f := &ForkChoiceStore{
					beaconCfg:                      cfg,
					engine:                         engine,
					forkGraph:                      graph,
					optimisticStore:                optimistic.NewOptimisticStore(),
					verifiedExecutionPayload:       verifiedExecutionPayload,
					executionPayloadStatus:         executionPayloadStatus,
					payloadStatusByRoot:            payloadStatusByRoot,
					executionPayloadGasLimit:       executionPayloadGasLimit,
					eth2Roots:                      eth2Roots,
					pendingEnvelopes:               pending,
					pendingLocalSelfBuildEnvelopes: pendingLocal,
				}
				f.finalizedCheckpoint.Store(solid.Checkpoint{})
				apply := func() error {
					if local {
						return f.ApplyLocalSelfBuildEnvelope(context.Background(), envelope)
					}
					return f.OnExecutionPayload(context.Background(), envelope, false, true)
				}

				err = apply()
				require.ErrorIs(t, err, ErrExecutionPayloadEnvelopePersistenceFailed)
				require.ErrorIs(t, err, injected)
				require.False(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
				require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
				_, imported := f.GetExecutionPayloadGasLimit(envelope.Message.Payload.BlockHash)
				require.False(t, imported)

				require.NoError(t, apply())
				require.True(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
				_, imported = f.GetExecutionPayloadGasLimit(envelope.Message.Payload.BlockHash)
				require.True(t, imported)
				require.True(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
				status, ok := executionPayloadStatus.Get(envelope.Message.Payload.BlockHash)
				require.True(t, ok)
				require.EqualValues(t, execution_client.PayloadStatusValidated, status)
				require.Empty(t, f.pendingELPayloads)
			})
		}
	}
}

func TestGloasEnvelopeRejectionAfterOptimisticELVerdict(t *testing.T) {
	for _, tc := range []struct {
		name       string
		persistErr error
		verdictErr error
	}{
		{"null latestValidHash before persistence", errors.New("disk full"), execution_client.ErrInvalidEnvelope},
		{"blob hashes disagree after persistence", nil, misc.ErrMismatchBlobHashes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, st, block, envelope := validAdmissionCancellationFixture(t)
			root, payload := envelope.Message.BeaconBlockRoot, envelope.Message.Payload
			f := newPayloadVoteTestStore(t, root, false, false)
			f.beaconCfg = cfg
			graph := dataAvailabilityForkGraph{state: st, block: block}
			f.forkGraph = &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: graph}
			if tc.persistErr != nil {
				f.forkGraph = &failOnceEnvelopeForkGraph{persistingEnvelopeForkGraph: persistingEnvelopeForkGraph{dataAvailabilityForkGraph: graph}, err: tc.persistErr}
			}
			var err error
			f.pendingEnvelopes, err = lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			f.finalizedCheckpoint.Store(solid.Checkpoint{})
			engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
			engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusNotValidated, nil)
			f.engine = engine
			require.ErrorIs(t, f.OnExecutionPayload(t.Context(), envelope, false, true), tc.persistErr)
			require.Equal(t, tc.persistErr == nil, f.HasEnvelope(root))

			f.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusInvalidated, tc.verdictErr)
			require.True(t, f.IsEnvelopeRejected(root))
			require.False(t, f.executionHashMarkedInvalid(payload.BlockHash))
		})
	}
}

func TestCachedTerminalHashProjectsToSiblingRoot(t *testing.T) {
	for _, tc := range []struct {
		name           string
		cachedStatus   execution_client.PayloadStatus
		incomingStatus execution_client.PayloadStatus
		wantStatus     execution_client.PayloadStatus
		wantInvalid    bool
	}{
		{
			name:           "validated_dominates_none",
			cachedStatus:   execution_client.PayloadStatusValidated,
			incomingStatus: execution_client.PayloadStatusNone,
			wantStatus:     execution_client.PayloadStatusValidated,
		},
		{
			name:           "invalidated_dominates_none",
			cachedStatus:   execution_client.PayloadStatusInvalidated,
			incomingStatus: execution_client.PayloadStatusNone,
			wantStatus:     execution_client.PayloadStatusInvalidated,
			wantInvalid:    true,
		},
		{
			name:           "invalidated_dominates_not_validated",
			cachedStatus:   execution_client.PayloadStatusInvalidated,
			incomingStatus: execution_client.PayloadStatusNotValidated,
			wantStatus:     execution_client.PayloadStatusInvalidated,
			wantInvalid:    true,
		},
		{
			name:           "incoming_invalidation_dominates_cached_validation",
			cachedStatus:   execution_client.PayloadStatusValidated,
			incomingStatus: execution_client.PayloadStatusInvalidated,
			wantStatus:     execution_client.PayloadStatusInvalidated,
			wantInvalid:    true,
		},
		{
			name:           "cached_invalidation_dominates_incoming_validation",
			cachedStatus:   execution_client.PayloadStatusInvalidated,
			incomingStatus: execution_client.PayloadStatusValidated,
			wantStatus:     execution_client.PayloadStatusInvalidated,
			wantInvalid:    true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			executionHash := envelope.Message.Payload.BlockHash
			root := envelope.Message.BeaconBlockRoot
			verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](2)
			require.NoError(t, err)
			executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
			require.NoError(t, err)
			payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
			require.NoError(t, err)
			executionPayloadGasLimit, err := lru.New[common.Hash, uint64](2)
			require.NoError(t, err)
			executionPayloadStatus.Add(executionHash, tc.cachedStatus)
			graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
			f := &ForkChoiceStore{
				beaconCfg:                cfg,
				forkGraph:                graph,
				optimisticStore:          optimistic.NewOptimisticStore(),
				verifiedExecutionPayload: verifiedExecutionPayload,
				executionPayloadStatus:   executionPayloadStatus,
				payloadStatusByRoot:      payloadStatusByRoot,
				executionPayloadGasLimit: executionPayloadGasLimit,
			}

			err = f.applyPayloadValidationResultLocked(tc.incomingStatus, nil, envelope.Message)

			if tc.wantInvalid {
				require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
				require.False(t, graph.invalid.Load())
				require.False(t, f.IsPayloadVerified(root))
			} else {
				require.NoError(t, err)
				verified, accepted := graph.PayloadAccepted(root)
				require.True(t, accepted)
				require.True(t, verified)
				require.False(t, graph.invalid.Load())
			}
			status, ok := executionPayloadStatus.Get(executionHash)
			require.True(t, ok)
			require.EqualValues(t, tc.wantStatus, status)
			rootStatus, ok := payloadStatusByRoot.Get(root)
			require.True(t, ok)
			require.EqualValues(t, tc.wantStatus, rootStatus)
			require.False(t, f.optimisticStore.IsOptimistic(root))
		})
	}
}

func TestSiblingInvalidationRevokesVerifiedExecutionHash(t *testing.T) {
	rootA := common.HexToHash("0x01")
	rootB := common.HexToHash("0x02")
	executionHash := common.HexToHash("0x03")
	verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](2)
	require.NoError(t, err)
	verifiedExecutionPayloadHashes, err := lru.New[common.Hash, common.Hash](2)
	require.NoError(t, err)
	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
	require.NoError(t, err)
	payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
	require.NoError(t, err)
	graph := &persistingEnvelopeForkGraph{envelope: &cltypes.SignedExecutionPayloadEnvelope{}}
	f := &ForkChoiceStore{
		forkGraph:                      graph,
		verifiedExecutionPayload:       verifiedExecutionPayload,
		verifiedExecutionPayloadHashes: verifiedExecutionPayloadHashes,
		executionPayloadStatus:         executionPayloadStatus,
		payloadStatusByRoot:            payloadStatusByRoot,
	}

	f.MarkPayloadVerified(rootA, executionHash)
	require.True(t, f.IsPayloadVerified(rootA))
	f.MarkPayloadInvalid(rootB, executionHash)

	require.False(t, f.IsPayloadVerified(rootA))
	require.False(t, verifiedExecutionPayload.Contains(rootA))
	status, ok := f.GetRecentExecutionPayloadStatusByRoot(rootA)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
	executionPayloadStatus.Add(common.HexToHash("0x04"), execution_client.PayloadStatusValidated)
	executionPayloadStatus.Add(common.HexToHash("0x05"), execution_client.PayloadStatusValidated)
	require.False(t, f.IsPayloadVerified(rootA))
	rootC := common.HexToHash("0x06")
	f.MarkPayloadVerified(rootC, executionHash)
	require.False(t, f.IsPayloadVerified(rootC))
	status, ok = f.GetRecentExecutionPayloadStatus(executionHash)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
}

func TestLocalSelfBuildPreservesTerminalInvalidationAcrossYield(t *testing.T) {
	for _, tc := range []struct {
		name            string
		status          execution_client.PayloadStatus
		invalidateFirst bool
	}{
		{name: "cached invalidation dominates stale accepted result", status: execution_client.PayloadStatusNotValidated, invalidateFirst: true},
		{name: "optimistic result survives concurrent persistence", status: execution_client.PayloadStatusNotValidated},
		{name: "invalid result dominates concurrent persistence", status: execution_client.PayloadStatusInvalidated},
		{name: "validated result survives concurrent persistence", status: execution_client.PayloadStatusValidated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
			ctrl := gomock.NewController(t)
			engine := execution_client.NewMockExecutionEngine(ctrl)
			engineStarted := make(chan struct{})
			releaseEngine := make(chan struct{})
			engine.EXPECT().
				NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
					close(engineStarted)
					<-releaseEngine
					return tc.status, nil
				})

			verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](1)
			require.NoError(t, err)
			executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
			require.NoError(t, err)
			payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
			require.NoError(t, err)
			executionPayloadGasLimit, err := lru.New[common.Hash, uint64](1)
			require.NoError(t, err)
			eth2Roots, err := lru.New[common.Hash, common.Hash](1)
			require.NoError(t, err)
			f := &ForkChoiceStore{
				beaconCfg:                cfg,
				engine:                   engine,
				forkGraph:                graph,
				optimisticStore:          optimistic.NewOptimisticStore(),
				verifiedExecutionPayload: verifiedExecutionPayload,
				executionPayloadStatus:   executionPayloadStatus,
				payloadStatusByRoot:      payloadStatusByRoot,
				executionPayloadGasLimit: executionPayloadGasLimit,
				eth2Roots:                eth2Roots,
			}
			f.finalizedCheckpoint.Store(solid.Checkpoint{})

			done := make(chan error, 1)
			go func() {
				done <- f.ApplyLocalSelfBuildEnvelope(context.Background(), envelope)
			}()
			<-engineStarted
			if tc.invalidateFirst {
				f.RecordGloasPayloadResult(envelope.Message.BeaconBlockRoot, envelope.Message.Payload, execution_client.PayloadStatusInvalidated, nil)
			} else {
				require.NoError(t, f.OnExecutionPayload(context.Background(), envelope, false, false))
			}
			close(releaseEngine)

			err = <-done
			if tc.status == execution_client.PayloadStatusNotValidated && !tc.invalidateFirst {
				require.NoError(t, err)
				status, recorded := f.RecordGloasPayloadResult(envelope.Message.BeaconBlockRoot, envelope.Message.Payload, execution_client.PayloadStatusInvalidated, execution_client.ErrInvalidEnvelope)
				require.True(t, recorded)
				require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
				return
			}
			if tc.status == execution_client.PayloadStatusValidated {
				require.NoError(t, err)
				require.True(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
			} else {
				require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
				require.False(t, graph.invalid.Load())
				require.False(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
			}
			status, ok := executionPayloadStatus.Get(envelope.Message.Payload.BlockHash)
			require.True(t, ok)
			expectedStatus := tc.status
			if tc.status == execution_client.PayloadStatusNotValidated {
				expectedStatus = execution_client.PayloadStatusInvalidated
			}
			require.EqualValues(t, expectedStatus, status)
		})
	}
}

func TestExecutionPayloadIngressDoesNotMarkVerifiedWhenEngineReturnsValidationError(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)

	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	injected := errors.New("injected validation error")
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusValidated, injected)

	verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](1)
	require.NoError(t, err)
	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	executionPayloadGasLimit, err := lru.New[common.Hash, uint64](1)
	require.NoError(t, err)
	graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	f := &ForkChoiceStore{
		beaconCfg:                cfg,
		engine:                   engine,
		forkGraph:                graph,
		verifiedExecutionPayload: verifiedExecutionPayload,
		executionPayloadStatus:   executionPayloadStatus,
		executionPayloadGasLimit: executionPayloadGasLimit,
	}
	f.finalizedCheckpoint.Store(solid.Checkpoint{})

	err = f.OnExecutionPayload(context.Background(), envelope, false, true)

	require.ErrorIs(t, err, injected)
	require.False(t, f.IsPayloadVerified(envelope.Message.BeaconBlockRoot))
	_, ok := executionPayloadStatus.Get(envelope.Message.Payload.BlockHash)
	require.False(t, ok)
	require.False(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
}

func TestExecutionPayloadIngressPersistsEngineAcceptedPayload(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	require.NoError(t, envelope.Message.Payload.BlockAccessList.SetBytes([]byte{0xc0}))
	resignAdmissionEnvelope(t, cfg, blockState, envelope)

	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, payload *cltypes.Eth1Block, parentRoot *common.Hash, _ []common.Hash, requests []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			bal, err := execution_client.DecodeAndValidateBlockAccessList(payload)
			if err != nil {
				return execution_client.PayloadStatusInvalidated, err
			}
			requestsHash := cltypes.ComputeExecutionRequestHash(requests)
			if _, err := payload.RlpHeader(parentRoot, requestsHash, bal); err != nil {
				return execution_client.PayloadStatusInvalidated, err
			}
			return execution_client.PayloadStatusNotValidated, nil
		})

	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	executionPayloadGasLimit, err := lru.New[common.Hash, uint64](1)
	require.NoError(t, err)
	eth2Roots, err := lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	graph := &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	optimisticStore := optimistic.NewOptimisticStore()
	f := &ForkChoiceStore{
		beaconCfg:                cfg,
		engine:                   engine,
		forkGraph:                graph,
		optimisticStore:          optimisticStore,
		executionPayloadStatus:   executionPayloadStatus,
		executionPayloadGasLimit: executionPayloadGasLimit,
		eth2Roots:                eth2Roots,
	}
	f.finalizedCheckpoint.Store(solid.Checkpoint{})

	err = f.OnExecutionPayload(context.Background(), envelope, false, true)

	require.NoError(t, err)
	require.True(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
	status, ok := executionPayloadStatus.Get(envelope.Message.Payload.BlockHash)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusNotValidated, status)
	require.Empty(t, f.pendingELPayloads)
}

func TestWithForkChoiceLockYieldedAllowsConcurrentLockUser(t *testing.T) {
	f := &ForkChoiceStore{}
	injected := errors.New("injected commitment failure")
	f.mu.Lock()
	err := f.withForkChoiceLockYielded(func() error {
		require.True(t, f.mu.TryLock())
		f.mu.Unlock()
		return injected
	})
	f.mu.Unlock()
	require.ErrorIs(t, err, injected)
}

func TestPayloadHashFallbackReconcilesInvalidationWhileLockYielded(t *testing.T) {
	blockRoot := common.HexToHash("0x01")
	executionBlockHash := common.HexToHash("0x02")
	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	graph := &persistingEnvelopeForkGraph{}
	f := &ForkChoiceStore{
		forkGraph:              graph,
		executionPayloadStatus: executionPayloadStatus,
		payloadStatusByRoot:    payloadStatusByRoot,
	}

	f.mu.Lock()
	err = f.validatePayloadHashFallbackLocked(blockRoot, executionBlockHash, func() error {
		require.True(t, f.mu.TryLock())
		executionPayloadStatus.Add(executionBlockHash, execution_client.PayloadStatusInvalidated)
		f.mu.Unlock()
		return nil
	})
	f.mu.Unlock()

	require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
	require.False(t, graph.invalid.Load())
	rootStatus, ok := payloadStatusByRoot.Get(blockRoot)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, rootStatus)
	status, ok := executionPayloadStatus.Get(executionBlockHash)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
}

func TestExecutionPayloadCommitmentFallbackRefreshesAfterYield(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	graph := &commitmentFallbackForkGraph{
		persistingEnvelopeForkGraph: persistingEnvelopeForkGraph{
			dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
		},
	}
	eth2Roots, err := lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	f := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph, eth2Roots: eth2Roots}
	require.NoError(t, f.OnExecutionPayload(t.Context(), envelope, false, false))
	require.Equal(t, int32(4), graph.blockReads.Load())
	require.True(t, graph.HasEnvelope(envelope.Message.BeaconBlockRoot))
}

func TestExecutionPayloadEnvelopeCurrentStateCopiesAreCoherent(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	validator := blockState.ValidatorSet().Get(0).Clone()
	for range 1_000 {
		require.NoError(t, blockState.AddValidator(validator, cfg.MaxEffectiveBalance))
	}
	for blockState.PreviousEpochParticipation().Length() < blockState.ValidatorLength() {
		blockState.AddPreviousEpochParticipationFlags(0)
		blockState.AddCurrentEpochParticipationFlags(0)
		blockState.AddInactivityScore(0)
	}
	root := envelope.Message.BeaconBlockRoot
	beforeRoot, err := blockState.HashSSZ()
	require.NoError(t, err)
	expectedAfter, err := blockState.Copy()
	require.NoError(t, err)
	expectedAfter.SetPreviousStateRoot(block.Block.StateRoot)
	require.NoError(t, transition.ValidatingMachine.ProcessExecutionPayloadEnvelope(expectedAfter, envelope))
	afterRoot, err := expectedAfter.HashSSZ()
	require.NoError(t, err)

	graph := &currentEnvelopeForkGraph{
		persistingEnvelopeForkGraph: &persistingEnvelopeForkGraph{
			dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
		},
		root: root,
	}
	eth2Roots, err := lru.New[common.Hash, common.Hash](1)
	require.NoError(t, err)
	store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph, eth2Roots: eth2Roots}

	checkCopy := func() error {
		copied, err := store.GetStateAtBlockRoot(root)
		if err != nil {
			return err
		}
		cachedRoot, err := copied.HashSSZ()
		if err != nil {
			return err
		}
		encoded, err := copied.EncodeSSZ(nil)
		if err != nil {
			return err
		}
		decoded := state2.New(cfg)
		if err := decoded.DecodeSSZ(encoded, int(copied.Version())); err != nil {
			return err
		}
		freshRoot, err := decoded.HashSSZ()
		if err != nil {
			return err
		}
		if cachedRoot != freshRoot || cachedRoot != beforeRoot && cachedRoot != afterRoot {
			return fmt.Errorf("incoherent copied state: cached %x, fresh %x", cachedRoot, freshRoot)
		}
		return nil
	}
	start := make(chan struct{})
	errs := make(chan error, 4)
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			<-start
			for range 4 {
				if err := checkCopy(); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	writerDone := make(chan error, 1)
	go func() {
		<-start
		writerDone <- store.OnExecutionPayload(t.Context(), envelope, false, false)
	}()
	close(start)
	require.NoError(t, <-writerDone)
	readers.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	actualAfter, err := blockState.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, afterRoot, actualAfter)
}

func TestExecutionPayloadAdmissionCancellationReconcilesConcurrentOwner(t *testing.T) {
	for _, persisted := range []bool{false, true} {
		for _, local := range []bool{false, true} {
			t.Run(fmt.Sprintf("persisted=%t/local=%t", persisted, local), func(t *testing.T) {
				cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
				pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
				require.NoError(t, err)
				pendingLocal, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
				require.NoError(t, err)
				graph := &admissionYieldForkGraph{
					dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
					stateRead:                 make(chan struct{}),
				}
				f := &ForkChoiceStore{
					beaconCfg:                      cfg,
					engine:                         execution_client.NewMockExecutionEngine(gomock.NewController(t)),
					forkGraph:                      graph,
					pendingEnvelopes:               pending,
					pendingLocalSelfBuildEnvelopes: pendingLocal,
					payloadValidationAdmission:     make(chan struct{}, 1),
				}
				f.payloadValidationOnce.Do(func() {})
				f.payloadValidationAdmission <- struct{}{}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				done := make(chan error, 1)
				go func() {
					if local {
						done <- f.ApplyLocalSelfBuildEnvelope(ctx, envelope)
					} else {
						done <- f.OnExecutionPayload(ctx, envelope, false, true)
					}
				}()
				<-graph.stateRead
				if !local {
					require.Eventually(t, func() bool {
						return f.ExecutionPayloadApplyInFlight(envelope.Message.BeaconBlockRoot)
					}, lockScopeTimeout, time.Millisecond)
				}

				f.mu.Lock()
				replacement := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
					BeaconBlockRoot: envelope.Message.BeaconBlockRoot,
					Payload:         envelope.Message.Payload,
				}}
				origin := pending
				if local {
					origin = pendingLocal
				}
				origin.Add(envelope.Message.BeaconBlockRoot, replacement)
				graph.hasEnvelope.Store(persisted)
				cancel()
				f.mu.Unlock()

				err = <-done
				require.ErrorIs(t, err, ErrPayloadValidationInterrupted)
				queued, ok := origin.Peek(envelope.Message.BeaconBlockRoot)
				require.True(t, ok)
				if persisted {
					require.Same(t, replacement, queued)
				} else {
					require.Same(t, envelope, queued)
				}
			})
		}
	}
}

func TestValidateExecutionPayloadEnvelopeForConsensusTakesBlobDataInHand(t *testing.T) {
	cfg, blockState, block, envelope := validBlobEnvelopeFixture(t)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusValidated, nil)
	store := &ForkChoiceStore{
		beaconCfg: cfg,
		forkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
		engine:    engine,
	}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})

	require.ErrorIs(t, store.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, true), ErrEIP7594ColumnDataNotAvailable)
	storageErr := errors.New("custody read failed")
	peer := das_mock.NewMockPeerDas(gomock.NewController(t))
	peer.EXPECT().IsDataAvailable(block.Block.Slot, envelope.Message.BeaconBlockRoot).Return(false, storageErr)
	store.peerDas = peer
	err := store.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, true)
	require.ErrorIs(t, err, storageErr)
	require.ErrorIs(t, err, ErrExecutionPayloadColumnRead)
	require.NotErrorIs(t, err, ErrEIP7594ColumnDataNotAvailable)
	require.NoError(t, store.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, false))
}

func TestExecutionPayloadInvalidated(t *testing.T) {
	byRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
	require.NoError(t, err)
	byHash, err := lru.New[common.Hash, execution_client.PayloadStatus](2)
	require.NoError(t, err)
	store := &ForkChoiceStore{payloadStatusByRoot: byRoot, executionPayloadStatus: byHash}
	blockRoot := common.HexToHash("0x01")
	executionBlockHash := common.HexToHash("0x02")
	otherRoot := common.HexToHash("0x03")
	otherHash := common.HexToHash("0x04")

	require.False(t, store.ExecutionPayloadInvalidated(blockRoot, executionBlockHash))
	byRoot.Add(blockRoot, execution_client.PayloadStatusInvalidated)
	require.True(t, store.ExecutionPayloadInvalidated(blockRoot, otherHash))
	byRoot.Purge()
	byHash.Add(executionBlockHash, execution_client.PayloadStatusInvalidated)
	require.True(t, store.ExecutionPayloadInvalidated(otherRoot, executionBlockHash))
}

func TestValidateExecutionPayloadEnvelopeForConsensusRepeatsForAnAppliedEnvelope(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusValidated, nil).Times(2)
	store := &ForkChoiceStore{
		beaconCfg: cfg,
		forkGraph: &persistedEnvelopeForkGraph{
			dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
			hasEnvelope:               true,
		},
		engine: engine,
	}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})

	require.NoError(t, store.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, false))
	require.NoError(t, store.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, false))
}

func TestValidateExecutionPayloadEnvelopeForConsensusRequiresELValidation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    execution_client.PayloadStatus
		engineErr error
		wantErr   bool
	}{
		{name: "valid", status: execution_client.PayloadStatusValidated},
		{name: "invalid", status: execution_client.PayloadStatusInvalidated, wantErr: true},
		{name: "invalid with error", status: execution_client.PayloadStatusInvalidated, engineErr: errors.New("execution state root mismatch"), wantErr: true},
		{name: "syncing", status: execution_client.PayloadStatusNotValidated, wantErr: true},
		{name: "unavailable", status: execution_client.PayloadStatusNone, wantErr: true},
		{name: "engine error", status: execution_client.PayloadStatusNone, engineErr: errors.New("engine unavailable"), wantErr: true},
		{name: "valid with error", status: execution_client.PayloadStatusValidated, engineErr: errors.New("engine unavailable"), wantErr: true},
		{name: "unknown status", status: execution_client.PayloadStatus(100), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
			engine.EXPECT().NewPayload(gomock.Any(), envelope.Message.Payload, &block.Block.ParentRoot, []common.Hash{}, []hexutil.Bytes{}).Return(tc.status, tc.engineErr)
			store := &ForkChoiceStore{
				beaconCfg: cfg,
				forkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
				engine:    engine,
			}
			store.finalizedCheckpoint.Store(solid.Checkpoint{})
			err := store.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, true)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidateExecutionPayloadEnvelopeForConsensusHoldsPayloadPreparation(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	started := make(chan struct{})
	release := make(chan struct{})
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			close(started)
			<-release
			return execution_client.PayloadStatusValidated, nil
		},
	)
	store := &ForkChoiceStore{
		beaconCfg: cfg,
		forkGraph: dataAvailabilityForkGraph{state: blockState, block: block},
		engine:    engine,
	}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})
	done := make(chan error, 1)
	go func() { done <- store.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, true) }()
	<-started

	_, _, ok := store.TryBeginPayloadPreparation(t.Context(), block.Block.Slot, block.Block.Slot+1)
	require.False(t, ok)
	close(release)
	require.NoError(t, <-done)
	_, finish, ok := store.TryBeginPayloadPreparation(t.Context(), block.Block.Slot, block.Block.Slot+1)
	require.True(t, ok)
	finish()
}

func TestValidateExecutionPayloadEnvelopeForConsensusRechecksAfterEL(t *testing.T) {
	for _, change := range []string{"invalidated", "finalized", "pruned"} {
		t.Run(change, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			graph := &dataAvailabilityForkGraph{state: blockState, block: block}
			engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
			store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph, engine: engine}
			store.finalizedCheckpoint.Store(solid.Checkpoint{})
			engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
					require.True(t, store.mu.TryLock(), "EL validation must release the fork-choice lock")
					defer store.mu.Unlock()
					switch change {
					case "invalidated":
						store.executionPayloadStatus, _ = lru.New[common.Hash, execution_client.PayloadStatus](1)
						store.executionPayloadStatus.Add(envelope.Message.Payload.BlockHash, execution_client.PayloadStatusInvalidated)
					case "finalized":
						store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: envelope.Message.Payload.SlotNumber/cfg.SlotsPerEpoch + 1})
					case "pruned":
						graph.block = nil
					}
					return execution_client.PayloadStatusValidated, nil
				},
			)
			require.Error(t, store.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, true))
		})
	}
}

func TestValidateExecutionPayloadEnvelopeForConsensusWithoutEL(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})
	require.Error(t, store.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, true))
}

func TestValidateExecutionPayloadEnvelopeForConsensusAdmissionCancellation(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: dataAvailabilityForkGraph{state: blockState, block: block}, engine: engine}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})
	store.payloadValidationOnce.Do(func() { store.payloadValidationAdmission = make(chan struct{}, 1) })
	store.payloadValidationAdmission <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, store.ValidateExecutionPayloadEnvelopeForConsensus(ctx, envelope, true), context.Canceled)
	require.True(t, store.mu.TryLock())
	store.mu.Unlock()
	require.Len(t, store.payloadValidationAdmission, 1)
	<-store.payloadValidationAdmission
}

func TestExecutionPayloadEnvelopeValidationUsesFinalizedEpochStart(t *testing.T) {
	for _, validator := range []string{"gossip", "consensus"} {
		for _, tc := range []struct {
			name    string
			slot    uint64
			wantErr bool
		}{
			{name: "before epoch start", slot: 63, wantErr: true},
			{name: "at epoch start", slot: 64},
			{name: "at epoch end", slot: 71},
		} {
			t.Run(validator+"/"+tc.name, func(t *testing.T) {
				cfg, blockState, block, envelope := validAdmissionCancellationFixtureAtSlot(t, tc.slot)
				store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
				store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 8})
				if validator == "consensus" {
					engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
					if !tc.wantErr {
						engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusValidated, nil)
					}
					store.engine = engine
				}

				var err error
				if validator == "gossip" {
					err = store.ValidateExecutionPayloadEnvelopeForGossip(envelope)
				} else {
					err = store.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, true)
				}
				if tc.wantErr {
					require.ErrorContains(t, err, "before finalized slot 64")
					if validator == "gossip" {
						require.ErrorIs(t, err, ErrIgnore)
					}
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

func validAdmissionCancellationFixture(t testing.TB) (*clparams.BeaconChainConfig, *state2.CachingBeaconState, *cltypes.SignedBeaconBlock, *cltypes.SignedExecutionPayloadEnvelope) {
	return validAdmissionCancellationFixtureAtSlot(t, 64)
}

func validBlobEnvelopeFixture(t testing.TB) (*clparams.BeaconChainConfig, *state2.CachingBeaconState, *cltypes.SignedBeaconBlock, *cltypes.SignedExecutionPayloadEnvelope) {
	t.Helper()
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	commitment := new(cltypes.KZGCommitment)
	versionedHash, err := utils.KzgCommitmentToVersionedHash(common.Bytes48(*commitment))
	require.NoError(t, err)
	txn := &types.BlobTx{
		DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{GasLimit: 21_000, To: &common.Address{1}}},
		BlobVersionedHashes:   []common.Hash{versionedHash},
	}
	raw, err := types.MarshalTransactionsBinary(types.Transactions{txn})
	require.NoError(t, err)
	payload := envelope.Message.Payload
	payload.GasLimit = txn.GasLimit
	block.Block.Body.SignedExecutionPayloadBid.Message.GasLimit = payload.GasLimit
	payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions(raw)
	payload.BlobGasUsed = misc.GetBlobGasUsed(1)
	block.Block.Body.SignedExecutionPayloadBid.Message.BlobKzgCommitments.Append(commitment)
	rebindAdmissionPayload(t, blockState, block, envelope)
	resignAdmissionEnvelope(t, cfg, blockState, envelope)
	return cfg, blockState, block, envelope
}

func validAdmissionCancellationFixtureAtSlot(t testing.TB, slot uint64) (*clparams.BeaconChainConfig, *state2.CachingBeaconState, *cltypes.SignedBeaconBlock, *cltypes.SignedExecutionPayloadEnvelope) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	cfg.GloasForkEpoch = 0
	cfg.GloasForkVersion = 0x80000038
	cfg.InitializeForkSchedule()

	blockState := state2.New(&cfg)
	blockState.SetVersion(clparams.GloasVersion)
	require.NoError(t, blockState.SetSlot(slot))
	blockState.SetGenesisValidatorsRoot(common.HexToHash("0x01"))
	blockState.SetFork(&cltypes.Fork{
		PreviousVersion: utils.Uint32ToBytes4(uint32(cfg.GloasForkVersion)),
		CurrentVersion:  utils.Uint32ToBytes4(uint32(cfg.GloasForkVersion)),
	})
	parentRoot := common.HexToHash("0x11")
	blockState.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{ProposerIndex: 0, ParentRoot: parentRoot})
	privateKey, err := bls.NewPrivateKeyFromIKM([]byte(admissionSigningKey))
	require.NoError(t, err)
	publicKey := common.Bytes48(bls.CompressPublicKey(privateKey.PublicKey()))
	require.NoError(t, blockState.AddValidator(solid.NewValidatorFromParameters(publicKey, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch), cfg.MaxEffectiveBalance))
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)
	builders.Append(&cltypes.Builder{Pubkey: publicKey})
	blockState.SetBuilders(builders)

	requests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.GloasVersion)
	requestsRoot, err := requests.HashSSZ()
	require.NoError(t, err)
	withdrawals := solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	payload := cltypes.NewEth1Block(clparams.GloasVersion, &cfg)
	payload.BlockHash = common.HexToHash("0x22")
	payload.SlotNumber = blockState.Slot()
	payload.Time = state2.ComputeTimestampAtSlot(blockState, blockState.Slot())
	payload.Withdrawals = withdrawals
	payload.Transactions = &solid.TransactionsSSZ{}
	payload.Extra = solid.NewExtraData()
	require.NoError(t, payload.BlockAccessList.SetBytes([]byte{0xc0}))
	requestsHash := cltypes.ComputeExecutionRequestHash(cltypes.GetExecutionRequestsList(&cfg, requests))
	blockHash, err := payload.ComputeBlockHash(&parentRoot, requestsHash, nil)
	require.NoError(t, err)
	payload.BlockHash = blockHash
	bid := &cltypes.ExecutionPayloadBid{
		BlockHash:             payload.BlockHash,
		BuilderIndex:          0,
		Slot:                  payload.SlotNumber,
		BlobKzgCommitments:    *solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
		ExecutionRequestsRoot: requestsRoot,
	}
	blockState.SetLatestExecutionPayloadBid(bid)
	blockState.SetLatestBlockHash(payload.ParentHash)
	blockState.SetPayloadExpectedWithdrawals(withdrawals)

	stateRoot := common.HexToHash("0x33")
	body := cltypes.NewBeaconBody(&cfg, clparams.GloasVersion)
	body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: bid}
	block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{
		Slot:       blockState.Slot(),
		ParentRoot: parentRoot,
		StateRoot:  stateRoot,
		Body:       body,
	}}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
		Payload:               payload,
		ExecutionRequests:     requests,
		BuilderIndex:          bid.BuilderIndex,
		ParentBeaconBlockRoot: parentRoot,
	}}
	rebindAdmissionBlockRoot(t, blockState, block, envelope)
	signAdmissionEnvelopeWithKey(t, &cfg, blockState, envelope, admissionSigningKey)
	return &cfg, blockState, block, envelope
}

func setUndecodablePayload(
	t testing.TB,
	blockState *state2.CachingBeaconState,
	block *cltypes.SignedBeaconBlock,
	envelope *cltypes.SignedExecutionPayloadEnvelope,
	txType byte,
) {
	t.Helper()
	envelope.Message.Payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions([][]byte{{txType, 0xc0}})
	rebindAdmissionPayload(t, blockState, block, envelope)
}

func rebindAdmissionPayload(t testing.TB, blockState *state2.CachingBeaconState, block *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope) {
	t.Helper()
	payload := envelope.Message.Payload
	requestsHash := cltypes.ComputeExecutionRequestHash(cltypes.GetExecutionRequestsList(blockState.BeaconConfig(), envelope.Message.ExecutionRequests))
	blockHash, err := payload.ComputeBlockHash(&envelope.Message.ParentBeaconBlockRoot, requestsHash, nil)
	require.NoError(t, err)
	payload.BlockHash = blockHash
	block.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = blockHash
	rebindAdmissionBlockRoot(t, blockState, block, envelope)
}

func rebindAdmissionBlockRoot(
	t testing.TB,
	blockState *state2.CachingBeaconState,
	block *cltypes.SignedBeaconBlock,
	envelope *cltypes.SignedExecutionPayloadEnvelope,
) {
	t.Helper()
	bodyRoot, err := block.Block.Body.HashSSZ()
	require.NoError(t, err)
	blockState.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{
		Slot:          block.Block.Slot,
		ProposerIndex: block.Block.ProposerIndex,
		ParentRoot:    block.Block.ParentRoot,
		BodyRoot:      bodyRoot,
	})
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	envelope.Message.BeaconBlockRoot = blockRoot
}

func signAdmissionEnvelopeWithKey(
	t testing.TB,
	cfg *clparams.BeaconChainConfig,
	blockState *state2.CachingBeaconState,
	envelope *cltypes.SignedExecutionPayloadEnvelope,
	keyMaterial string,
) {
	t.Helper()
	privateKey, err := bls.NewPrivateKeyFromIKM([]byte(keyMaterial))
	require.NoError(t, err)
	domain, err := blockState.GetDomain(cfg.DomainBeaconBuilder, state2.GetEpochAtSlot(cfg, blockState.Slot()))
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(envelope.Message, domain)
	require.NoError(t, err)
	copy(envelope.Signature[:], privateKey.Sign(signingRoot[:]).Bytes())
}

func resignAdmissionEnvelope(
	t testing.TB,
	cfg *clparams.BeaconChainConfig,
	blockState *state2.CachingBeaconState,
	envelope *cltypes.SignedExecutionPayloadEnvelope,
) {
	t.Helper()
	signAdmissionEnvelopeWithKey(t, cfg, blockState, envelope, admissionSigningKey)
}

type invalidBlockForkGraph struct {
	dataAvailabilityForkGraph
}

func (invalidBlockForkGraph) IsBlockInvalid(common.Hash) bool { return true }

func TestValidateExecutionPayloadEnvelopeForGossipRejectsInvalidBlock(t *testing.T) {
	cfg, _, _, envelope := validAdmissionCancellationFixture(t)
	store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: invalidBlockForkGraph{}}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})

	err := store.ValidateExecutionPayloadEnvelopeForGossip(envelope)

	require.Error(t, err)
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestHeadV2PayloadArrivalDoesNotDuplicateStageEvent(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	f := newPayloadVoteTestStore(t, root, true, false)
	f.beaconCfg = cfg
	f.forkGraph = &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}, hasEnvelope: true}
	f.emitters = beaconevents.NewEventEmitter()
	f.headHash, f.headSlot, f.headPayloadStatus = root, block.Block.Slot, cltypes.PayloadStatusEmpty
	events := make(chan *beaconevents.EventStream, 8)
	sub := f.emitters.State().SubscribeHeadV2(events)
	defer sub.Unsubscribe()
	emitStage := func(status string) {
		t.Helper()
		v2, err := beaconevents.BuildHeadV2Data(cfg, blockState, block.Block.Slot, root, block.Block.StateRoot, status, f.IsRootOptimistic(root))
		require.NoError(t, err)
		require.True(t, f.emitters.EmitHeadEventsIfCurrent(&beaconevents.HeadData{Slot: block.Block.Slot, Block: root}, v2, func() bool {
			head, slot, err := f.GetHeadNode()
			return err == nil && head.Root == root && slot == block.Block.Slot && beaconevents.PayloadStatusName(head.PayloadStatus) == status
		}))
	}
	emitStage("empty")
	f.headPayloadStatus = cltypes.PayloadStatusFull
	f.emitExecutionPayloadIntegrationEvents(root, envelope)
	emitStage("full")
	var statuses []string
	for len(events) > 0 {
		statuses = append(statuses, (<-events).Data.(*beaconevents.HeadV2Data).Data.PayloadStatus)
	}
	require.Equal(t, []string{"empty", "full"}, statuses, "payload integration followed by the forkchoice stage must emit full once")
}

func TestPayloadArrivalDuringCatchUpSelectsNoHead(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	for _, test := range []struct {
		name          string
		age           uint64
		headPublished bool
		wantHeads     int
	}{
		{name: "old block", age: cfg.SlotsPerEpoch + 1},
		{name: "recent block", age: cfg.SlotsPerEpoch, wantHeads: 1},
		{name: "old block is the published head", age: cfg.SlotsPerEpoch + 1, headPublished: true, wantHeads: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newPayloadVoteTestStore(t, root, true, false)
			f.beaconCfg = cfg
			f.forkGraph = &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}, hasEnvelope: true}
			f.syncedDataManager = synced_data.NewSyncedDataManager(cfg, true)
			if test.headPublished {
				require.NoError(t, f.syncedDataManager.OnHeadStateWithBlockRoot(blockState, root))
			}
			f.emitters = beaconevents.NewEventEmitter()
			f.headHash, f.headSlot, f.headPayloadStatus = root, block.Block.Slot, cltypes.PayloadStatusFull
			f.setTimeWithSlotStartsRun((block.Block.Slot + test.age) * cfg.SecondsPerSlot * 1000)
			operationEvents := make(chan *beaconevents.EventStream, 8)
			defer f.emitters.Operation().Subscribe(operationEvents).Unsubscribe()
			headEvents := make(chan *beaconevents.EventStream, 8)
			defer f.emitters.State().SubscribeHeadV2(headEvents).Unsubscribe()

			f.emitExecutionPayloadIntegrationEvents(root, envelope)

			require.Len(t, operationEvents, 2)
			require.Len(t, headEvents, test.wantHeads)
			require.Equal(t, test.wantHeads == 1, f.selectedHead.Load() != nil)
		})
	}
}

func TestHeadV2ReorgBackAfterPayloadArrival(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	oldRoot := common.Hash{0xab}
	f := newPayloadVoteTestStore(t, root, true, false)
	f.beaconCfg = cfg
	f.forkGraph = &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}, hasEnvelope: true}
	f.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 8)
	sub := f.emitters.State().SubscribeHeadV2(events)
	defer sub.Unsubscribe()
	emitOldHead := func() {
		t.Helper()
		f.headHash, f.headSlot, f.headPayloadStatus = oldRoot, block.Block.Slot, cltypes.PayloadStatusFull
		v2, err := beaconevents.BuildHeadV2Data(cfg, blockState, block.Block.Slot, oldRoot, block.Block.StateRoot, "full", f.IsRootOptimistic(oldRoot))
		require.NoError(t, err)
		require.True(t, f.emitters.EmitHeadEventsIfCurrent(&beaconevents.HeadData{Slot: block.Block.Slot, Block: oldRoot}, v2, func() bool {
			head, _, err := f.GetHeadNode()
			return err == nil && head.Root == oldRoot
		}))
	}
	emitOldHead()
	f.headHash, f.headSlot, f.headPayloadStatus = root, block.Block.Slot, cltypes.PayloadStatusFull
	f.emitExecutionPayloadIntegrationEvents(root, envelope)
	emitOldHead()
	var roots []common.Hash
	for len(events) > 0 {
		roots = append(roots, (<-events).Data.(*beaconevents.HeadV2Data).Data.Block)
	}
	require.Equal(t, []common.Hash{oldRoot, root, oldRoot}, roots, "head_v2 must announce a return to the old head after payload integration announced another head")
}

func TestQueuePendingExecutionPayloadEnvelopeAfterStorage(t *testing.T) {
	_, _, _, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	graph := &countingEnvelopeReadForkGraph{}
	graph.completed, graph.completedEnvelope = root, envelope
	f := &ForkChoiceStore{forkGraph: graph}
	deadline := time.Unix(1_700_000_000, 0)
	early := deadline.Add(-time.Millisecond)
	f.recordExecutionPayloadArrival(root, envelope.Message.Payload.SlotNumber, deadline)

	f.QueuePendingExecutionPayloadEnvelope(envelope, time.Time{})
	f.QueuePendingExecutionPayloadEnvelope(envelope, deadline.Add(time.Second))
	require.Zero(t, graph.reads.Load())
	other := *envelope
	other.Signature[0] ^= 1
	f.QueuePendingExecutionPayloadEnvelope(&other, early)
	require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))

	f.QueuePendingExecutionPayloadEnvelope(envelope, early)
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
	require.False(t, f.ExecutionPayloadReceivedBefore(root, early))
	require.False(t, f.HasPendingExecutionPayloadEnvelope(root))

	// The import path parks while holding the write lock.
	f.mu.Lock()
	f.queuePendingEnvelopeWhileYieldingForkChoiceLock(envelope, queueMissingEnvelope, early.Add(-time.Millisecond))
	f.mu.Unlock()
	require.True(t, f.ExecutionPayloadReceivedBefore(root, early))

	var err error
	f.payloadStatusByRoot, err = lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	f.payloadStatusByRoot.Add(root, execution_client.PayloadStatusInvalidated)
	f.QueuePendingExecutionPayloadEnvelope(envelope, early.Add(-2*time.Millisecond))
	require.False(t, f.ExecutionPayloadReceivedBefore(root, early.Add(-time.Millisecond)))
}

func TestParkedEnvelopeArrival(t *testing.T) {
	for _, tc := range []struct {
		name                                       string
		mismatch, differentMessage, evicted, local bool
		invalidated                                bool
	}{
		{name: "same envelope"},
		{name: "different message", differentMessage: true},
		{name: "receipt evicted", evicted: true},
		{name: "local copy", local: true},
		{name: "different signature", mismatch: true},
		{name: "invalidated after storage", invalidated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, envelope := validAdmissionCancellationFixture(t)
			root := envelope.Message.BeaconBlockRoot
			pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			graph := &pendingRetryForkGraph{}
			f := &ForkChoiceStore{forkGraph: graph, pendingEnvelopes: pending}
			deadline := time.Unix(1_700_000_000, 0)
			f.QueuePendingExecutionPayloadEnvelope(envelope, deadline.Add(-time.Millisecond))
			if tc.evicted {
				f.forgetPendingEnvelopeArrival(envelope)
			}
			if tc.local {
				pending.Remove(root)
				f.pendingLocalSelfBuildEnvelopes, err = lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
				require.NoError(t, err)
				f.pendingLocalSelfBuildEnvelopes.Add(root, envelope)
			}
			stored := *envelope
			if tc.differentMessage {
				msg := *envelope.Message
				msg.BuilderIndex++
				stored.Message = &msg
			}
			if tc.mismatch {
				stored.Signature[0] ^= 1
			}
			graph.completed, graph.completedEnvelope = root, &stored
			f.recordExecutionPayloadArrival(root, envelope.Message.Payload.SlotNumber, deadline)
			if tc.invalidated {
				f.payloadStatusByRoot, err = lru.New[common.Hash, execution_client.PayloadStatus](1)
				require.NoError(t, err)
				f.payloadStatusByRoot.Add(root, execution_client.PayloadStatusInvalidated)
			}
			f.ProcessPendingExecutionPayloadEnvelope(t.Context(), root, false)
			require.False(t, f.HasPendingExecutionPayloadEnvelope(root))
			require.Equal(t, !tc.mismatch && !tc.invalidated && !tc.differentMessage && !tc.evicted && !tc.local, f.ExecutionPayloadReceivedBefore(root, deadline))
		})
	}
}

func TestParkedEnvelopeEarlierReceiptDuringApply(t *testing.T) {
	cfg, state, block, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	f, _ := newParkedReceiptStore(t, cfg, state, block, root)
	deadline := time.Unix(1_700_000_000, 0)
	f.QueuePendingExecutionPayloadEnvelope(envelope, deadline)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	f.engine = engine
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			// Fork choice released the lock while waiting for the engine.
			earlier := *envelope
			require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			f.QueuePendingExecutionPayloadEnvelope(&earlier, deadline.Add(-time.Millisecond))
			require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline), "a vote can run before NewPayload returns")
			return execution_client.PayloadStatusValidated, nil
		})

	f.applyPendingEnvelope(t.Context(), root, false)
	stored, err := f.forkGraph.ReadEnvelopeFromDisk(root)
	require.NoError(t, err)
	require.True(t, stored.Equal(envelope))
	require.False(t, f.pendingEnvelopes.Contains(root))
	require.True(t, f.pendingEnvelopeReceivedAt(envelope, time.Time{}).IsZero())
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))

	f.RememberEnvelopeArrival(envelope, deadline.Add(-2*time.Millisecond))
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline.Add(-time.Millisecond)))
}

func TestStoredEnvelopeOverTransactionLimit(t *testing.T) {
	for _, parked := range []bool{false, true} {
		cfg, state, block, envelope := validAdmissionCancellationFixture(t)
		root := envelope.Message.BeaconBlockRoot
		envelope.Message.Payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions([][]byte{{1}})
		f, graph := newParkedReceiptStore(t, cfg, state, block, root)
		deadline := time.Now()
		require.ErrorContains(t, f.ValidateExecutionPayloadEnvelopeForGossip(envelope), "too many transactions")
		if parked {
			f.QueuePendingExecutionPayloadEnvelope(envelope, deadline.Add(-time.Millisecond))
		}
		require.NoError(t, graph.DumpEnvelopeOnDisk(root, envelope))
		f.recordExecutionPayloadArrival(root, block.Block.Slot, deadline)
		if parked {
			f.ProcessPendingExecutionPayloadEnvelope(t.Context(), root, false)
		} else {
			f.QueuePendingExecutionPayloadEnvelope(envelope, deadline.Add(-time.Millisecond))
		}
		require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
	}
}

func newParkedReceiptStore(t *testing.T, cfg *clparams.BeaconChainConfig, state *state2.CachingBeaconState, block *cltypes.SignedBeaconBlock, root common.Hash) (*ForkChoiceStore, *persistedEnvelopeForkGraph) {
	t.Helper()
	f := newPayloadVoteTestStore(t, root, false, false)
	graph := &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: state, block: block}}
	f.beaconCfg, f.forkGraph = cfg, graph
	var err error
	f.pendingEnvelopes, err = lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	f.syncedDataManager = synced_data.NewSyncedDataManager(cfg, true)
	f.finalizedCheckpoint.Store(solid.Checkpoint{})
	return f, graph
}

func TestLiveImportCreditsParkedReceipt(t *testing.T) {
	overLimit := func(block *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope) {
		raw, err := types.MarshalTransactionsBinary(types.Transactions{&types.LegacyTx{CommonTx: types.CommonTx{GasLimit: 21_000, To: &common.Address{1}}}})
		require.NoError(t, err)
		envelope.Message.Payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions(raw)
	}
	for _, tc := range []struct {
		name        string
		change      func(*cltypes.SignedBeaconBlock, *cltypes.SignedExecutionPayloadEnvelope)
		engine      execution_client.PayloadStatus
		wrongHash   bool
		invalidated bool
		wantErr     string
		stored      bool
		credited    bool
	}{
		{name: "valid", stored: true, credited: true},
		{name: "valid with an execution client", engine: execution_client.PayloadStatusValidated, stored: true, credited: true},
		{name: "wrong payload hash with an execution client", engine: execution_client.PayloadStatusInvalidated, wrongHash: true, wantErr: "invalid"},
		{name: "wrong timestamp", change: func(_ *cltypes.SignedBeaconBlock, e *cltypes.SignedExecutionPayloadEnvelope) {
			e.Message.Payload.Time++
		}, wantErr: "invalid timestamp"},
		{name: "too many transactions", change: overLimit, stored: true},
		{name: "invalidated", invalidated: true, wantErr: "execution payload was invalidated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, state, block, envelope := validAdmissionCancellationFixture(t)
			if tc.change != nil {
				tc.change(block, envelope)
				rebindAdmissionPayload(t, state, block, envelope)
				resignAdmissionEnvelope(t, cfg, state, envelope)
			}
			if tc.wrongHash {
				envelope.Message.Payload.StateRoot[0] ^= 1
				resignAdmissionEnvelope(t, cfg, state, envelope)
			}
			root := envelope.Message.BeaconBlockRoot
			f, graph := newParkedReceiptStore(t, cfg, state, block, root)
			if tc.engine != 0 {
				engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
				engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(tc.engine, nil)
				f.engine = engine
			}
			if tc.invalidated {
				f.payloadStatusByRoot.Add(root, execution_client.PayloadStatusInvalidated)
			}
			deadline := time.Now()
			f.QueuePendingExecutionPayloadEnvelope(envelope, deadline.Add(-time.Millisecond))
			copy := *envelope

			err := f.OnExecutionPayloadAt(t.Context(), &copy, false, true, deadline)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.stored, graph.hasEnvelope)
			require.Equal(t, tc.credited, f.ExecutionPayloadReceivedBefore(root, deadline))
			require.Equal(t, tc.credited, f.ExecutionPayloadReceivedBefore(root, deadline.Add(time.Hour)), "a rejected receipt must not leave a later time either")
		})
	}
}

func TestSyncReceiptBeforeColumns(t *testing.T) {
	for _, mode := range []string{"POST", "parked then earlier POST", "parked root evicted", "sync only"} {
		t.Run(mode, func(t *testing.T) {
			cfg, state, block, envelope := validBlobEnvelopeFixture(t)
			root := envelope.Message.BeaconBlockRoot
			f, _ := newParkedReceiptStore(t, cfg, state, block, root)
			peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
			deadline := time.Now()
			peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).DoAndReturn(func(uint64, common.Hash) (bool, error) {
				require.Equal(t, mode != "sync only", f.ExecutionPayloadReceivedBefore(root, deadline), "receipt must be visible before the column lookup")
				return false, nil
			})
			f.peerDas = peerDas
			early := deadline.Add(-time.Millisecond)
			switch mode {
			case "parked root evicted":
				f.QueuePendingExecutionPayloadEnvelope(envelope, early)
				f.pendingEnvelopes.Remove(root)
			case "parked then earlier POST":
				f.QueuePendingExecutionPayloadEnvelope(envelope, deadline)
				fallthrough
			case "POST":
				f.RememberEnvelopeArrival(envelope, early)
			}
			require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), envelope, true, false, early), ErrEIP7594ColumnDataNotAvailable)
			require.Equal(t, mode != "sync only", f.ExecutionPayloadReceivedBefore(root, deadline))
		})
	}
}

func TestUnverifiedPostLeavesCacheOnTransferOrDiscard(t *testing.T) {
	cfg, state, block, envelope := validAdmissionCancellationFixture(t)
	f, _ := newParkedReceiptStore(t, cfg, state, block, envelope.Message.BeaconBlockRoot)
	deadline := time.Now()
	f.RememberEnvelopeArrival(envelope, deadline.Add(-time.Millisecond))
	f.forgetPendingEnvelopeArrival(envelope)
	require.Equal(t, deadline, f.pendingEnvelopeReceivedAt(envelope, deadline))
	f.RememberEnvelopeArrival(envelope, deadline)
	f.RecordValidatedEnvelopeArrival(envelope, deadline)
	require.Zero(t, f.pendingEnvelopeReceivedAt(envelope, time.Time{}))
}

func TestSyncImportWithoutELCreditsEarlierReceipt(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		parked, post, mismatch, retain bool
	}{
		{name: "same envelope", parked: true, retain: true},
		{name: "different signature", parked: true, mismatch: true},
		{name: "admission failed before sync", post: true, retain: true},
		{name: "admission failed for a different signature", post: true, mismatch: true},
		{name: "nothing parked"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, state, block, envelope := validAdmissionCancellationFixture(t)
			root := envelope.Message.BeaconBlockRoot
			f, graph := newParkedReceiptStore(t, cfg, state, block, root)
			deadline := time.Now()
			if tc.parked || tc.post {
				parked := *envelope
				if tc.mismatch {
					parked.Signature[0] ^= 1
				}
				if tc.post {
					f.RememberEnvelopeArrival(&parked, deadline.Add(-time.Millisecond))
					require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
				} else {
					f.QueuePendingExecutionPayloadEnvelope(&parked, deadline.Add(-time.Millisecond))
				}
			}
			require.NoError(t, f.OnExecutionPayload(t.Context(), envelope, false, false))
			require.True(t, graph.hasEnvelope)
			require.Equal(t, tc.retain, f.ExecutionPayloadReceivedBefore(root, deadline), "an attestation can precede the parked retry")
			require.Equal(t, tc.retain, f.ExecutionPayloadReceivedBefore(root, deadline.Add(time.Hour)), "sync itself is no receipt")
		})
	}
}

type rejectedEnvelopeForkGraph struct{ dataAvailabilityForkGraph }

func (rejectedEnvelopeForkGraph) IsEnvelopeRejected(common.Hash) bool { return true }

func TestRecordKnownEnvelopeArrivalSkipsRejectedEnvelope(t *testing.T) {
	cfg, state, block, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	f, _ := newParkedReceiptStore(t, cfg, state, block, root)
	graph := f.forkGraph
	f.forkGraph = rejectedEnvelopeForkGraph{dataAvailabilityForkGraph{state: state, block: block}}
	now := time.Now()
	f.RecordKnownEnvelopeArrival(envelope, now)
	require.False(t, f.ExecutionPayloadReceivedBefore(root, now.Add(time.Second)))
	f.forkGraph = graph
	parent := envelope.Message.Payload.ParentHash
	f.invalidatedExecutionPayloads.Store(parent, nil)
	f.RecordKnownEnvelopeArrival(envelope, now)
	f.invalidatedExecutionPayloads.Delete(parent)
	require.False(t, f.ExecutionPayloadReceivedBefore(root, now.Add(time.Second)))
	f.RecordKnownEnvelopeArrival(envelope, now)
	require.True(t, f.ExecutionPayloadReceivedBefore(root, now.Add(time.Second)))
	f.invalidatedExecutionPayloads.Store(parent, nil)
	f.RecordValidatedEnvelopeArrival(envelope, now.Add(-time.Millisecond))
	require.False(t, f.ExecutionPayloadReceivedBefore(root, now))
	require.True(t, f.ExecutionPayloadReceivedBefore(root, now.Add(time.Second)))
}

type storeDuringValidationForkGraph struct {
	persistedEnvelopeForkGraph
	store func()
}

func (g *storeDuringValidationForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if store := g.store; store != nil {
		g.store = nil
		store()
	}
	return g.persistedEnvelopeForkGraph.GetBlock(root)
}

func TestImportKeepsReceiptWhenAnotherImportStoresFirst(t *testing.T) {
	for _, tc := range []struct {
		name                                string
		mismatch, invalidated, skip, credit bool
	}{
		{name: "same envelope", credit: true},
		{name: "different signature", mismatch: true},
		{name: "invalidated", invalidated: true},
		{name: "import without payload validation", skip: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, state, block, envelope := validAdmissionCancellationFixture(t)
			root := envelope.Message.BeaconBlockRoot
			f := newPayloadVoteTestStore(t, root, false, false)
			f.beaconCfg = cfg
			graph := &storeDuringValidationForkGraph{persistedEnvelopeForkGraph: persistedEnvelopeForkGraph{
				dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: state, block: block},
			}}
			f.forkGraph = graph
			f.syncedDataManager = synced_data.NewSyncedDataManager(cfg, true)
			deadline := time.Now()
			stored := *envelope
			if tc.mismatch {
				stored.Signature[0] ^= 1
			}
			graph.store = func() {
				require.NoError(t, graph.DumpEnvelopeOnDisk(root, &stored))
				f.recordExecutionPayloadArrival(root, block.Block.Slot, deadline)
				if tc.invalidated {
					f.payloadStatusByRoot.Add(root, execution_client.PayloadStatusInvalidated)
				}
			}

			err := f.OnExecutionPayloadAt(t.Context(), envelope, true, !tc.skip, deadline.Add(-time.Millisecond))
			require.ErrorIs(t, err, ErrIgnore)
			require.Nil(t, graph.store)
			require.Equal(t, tc.credit, f.ExecutionPayloadReceivedBefore(root, deadline))
		})
	}
}

func TestRejectedImportCannotCreditReceipt(t *testing.T) {
	for _, wantErr := range []string{"invalid timestamp", "withdrawals root mismatch", "mismatching hash"} {
		for _, earlyFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/earlyFirst=%t", wantErr, earlyFirst), func(t *testing.T) {
				cfg, state, block, envelope := validAdmissionCancellationFixture(t)
				switch wantErr {
				case "mismatching hash":
					envelope.Message.Payload.GasUsed++
				case "invalid timestamp":
					envelope.Message.Payload.Time++
					rebindAdmissionPayload(t, state, block, envelope)
				case "withdrawals root mismatch":
					envelope.Message.Payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
					envelope.Message.Payload.Withdrawals.Append(&cltypes.Withdrawal{Amount: 1})
					rebindAdmissionPayload(t, state, block, envelope)
				}
				resignAdmissionEnvelope(t, cfg, state, envelope)
				root := envelope.Message.BeaconBlockRoot
				f := newPayloadVoteTestStore(t, root, false, false)
				f.beaconCfg = cfg
				f.forkGraph = &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: state, block: block}}
				f.syncedDataManager = synced_data.NewSyncedDataManager(cfg, true)
				if wantErr == "mismatching hash" {
					engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
					f.engine = engine
					engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusInvalidated, nil)
				}
				deadline := time.Now()
				early := deadline.Add(-time.Millisecond)
				if earlyFirst {
					f.RememberEnvelopeArrival(envelope, early)
				}
				require.ErrorContains(t, f.OnExecutionPayloadAt(t.Context(), envelope, false, true, deadline), wantErr)
				if !earlyFirst {
					f.RememberEnvelopeArrival(envelope, early)
				}
				require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			})
		}
	}
}

func TestUnverifiedPostsPreserveParkedReceipt(t *testing.T) {
	_, _, _, envelope := validAdmissionCancellationFixture(t)
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	f := &ForkChoiceStore{forkGraph: &pendingRetryForkGraph{}, pendingEnvelopes: pending}
	deadline := time.Now()
	f.QueuePendingExecutionPayloadEnvelope(envelope, deadline.Add(-time.Millisecond))
	for i := range queueCacheSize {
		other := *envelope
		other.Signature[0] ^= byte(i + 1)
		f.RememberEnvelopeArrival(&other, deadline)
	}
	f.RecordValidatedEnvelopeArrival(envelope, deadline)
	require.True(t, f.ExecutionPayloadReceivedBefore(envelope.Message.BeaconBlockRoot, deadline))
}

func TestImportUsesRememberedReceipt(t *testing.T) {
	const beforeImport, duringEL, afterImport = 0, 1, 2
	for _, tc := range []struct {
		name              string
		at                int
		mismatch, invalid bool
	}{
		{name: "before the import", at: beforeImport},
		{name: "during the EL call", at: duringEL},
		{name: "after the import", at: afterImport},
		{name: "different signature before the import", at: beforeImport, mismatch: true},
		{name: "different signature during the EL call", at: duringEL, mismatch: true},
		{name: "different signature after the import", at: afterImport, mismatch: true},
		{name: "after an invalid verdict", at: afterImport, invalid: true},
		{name: "before an invalid verdict", at: beforeImport, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, state, block, envelope := validAdmissionCancellationFixture(t)
			root := envelope.Message.BeaconBlockRoot
			f := newPayloadVoteTestStore(t, root, false, false)
			f.beaconCfg = cfg
			f.forkGraph = &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: state, block: block}}
			var err error
			f.pendingEnvelopes, err = lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			f.syncedDataManager = synced_data.NewSyncedDataManager(cfg, true)
			deadline := time.Now()
			remember := func(at int) {
				if at != tc.at {
					return
				}
				turnedAway := *envelope
				if tc.mismatch {
					turnedAway.Signature[0] ^= 1
				}
				f.RememberEnvelopeArrival(&turnedAway, deadline.Add(-time.Millisecond))
			}
			remember(beforeImport)
			require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline), "a remembered receipt alone proves nothing")
			engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
			f.engine = engine
			engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
					remember(duringEL)
					require.Equal(t, !tc.mismatch && tc.at != afterImport, f.ExecutionPayloadReceivedBefore(root, deadline), "an attestation can read the time before the EL answers")
					if tc.invalid {
						return execution_client.PayloadStatusInvalidated, nil
					}
					return execution_client.PayloadStatusValidated, nil
				})

			err = f.OnExecutionPayloadAt(t.Context(), envelope, false, true, deadline)
			require.Equal(t, tc.invalid, err != nil, "%v", err)
			remember(afterImport)
			// A later INVALID cannot change when the envelope was seen or admit a new correction.
			credited := !tc.mismatch && !(tc.invalid && tc.at == afterImport)
			require.Equal(t, credited, f.ExecutionPayloadReceivedBefore(root, deadline))
			require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline.Add(time.Millisecond)))
			require.False(t, f.HasPendingExecutionPayloadEnvelope(root))
		})
	}
}

func TestStoredEnvelopeReceiptAfterAdmissionFailure(t *testing.T) {
	_, _, _, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	for _, mode := range []string{"match", "signature", "payload", "admission read"} {
		t.Run(mode, func(t *testing.T) {
			graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: root, completedEnvelope: envelope}}
			f := &ForkChoiceStore{forkGraph: graph, beaconCfg: &clparams.MainnetBeaconConfig}
			post := *envelope
			switch mode {
			case "signature":
				post.Signature[0] ^= 1
			case "payload":
				msg := *envelope.Message
				payload := *msg.Payload
				payload.GasUsed++
				msg.Payload = &payload
				post.Message = &msg
			}
			var err error
			f.pendingEnvelopes, err = lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			deadline := time.Now()
			if mode == "admission read" {
				f.RememberEnvelopeArrival(&post, deadline.Add(-time.Millisecond))
				require.True(t, f.pendingEnvelopeReads.Contains(root))
				stored, err := f.ReadEnvelopeForAdmission(root)
				require.NoError(t, err)
				require.True(t, stored.Equal(&post))
				require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
				f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), 0)
				require.Equal(t, int32(1), graph.reads.Load())
				return
			}
			// Sync has stored the envelope. Neither a later import nor an index repair is coming.
			f.RememberEnvelopeArrival(&post, deadline.Add(-time.Millisecond))
			f.RememberEnvelopeArrival(&post, deadline)
			require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			require.Zero(t, graph.reads.Load())
			f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), 0)
			require.Equal(t, mode == "match", f.ExecutionPayloadReceivedBefore(root, deadline))
			if mode == "match" {
				later := *envelope
				later.Signature[0] ^= 1
				f.RememberEnvelopeArrival(&later, deadline)
			}
			f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), 0)
			require.Equal(t, int32(1), graph.reads.Load())
			require.False(t, f.pendingEnvelopeReads.Contains(root))
		})
	}
}

func TestRememberedReceiptMeetsUnvalidatedStorage(t *testing.T) {
	_, _, _, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: root, completedEnvelope: envelope}}
	f := &ForkChoiceStore{forkGraph: graph, beaconCfg: &clparams.MainnetBeaconConfig}
	deadline := time.Now()
	f.RememberEnvelopeArrival(envelope, deadline.Add(-time.Millisecond))
	require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))

	require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), envelope, false, true, deadline), ErrIgnore)
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
	f.RememberEnvelopeArrival(envelope, deadline.Add(-2*time.Millisecond))
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline.Add(-time.Millisecond)))
	require.Equal(t, int32(1), graph.reads.Load())
}

func TestImportKeepsReceiptOfStoredEnvelopeWithOneRead(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, mode := range []string{"normal", "db failure", "full repair queue"} {
		dbFails := mode == "db failure"
		root := common.HexToHash("0x1234")
		stored := validIngressEnvelope(cfg, root)
		redelivered := validIngressEnvelope(cfg, root)
		graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: root, completedEnvelope: stored}}
		db := &transientViewDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
		db.fail.Store(dbFails)
		f := &ForkChoiceStore{forkGraph: graph, beaconCfg: cfg, db: db}
		if mode == "full repair queue" {
			for i := range envelopeIndexRepairCapacity {
				_, ok := f.envelopeIndexRepairs.claim(common.BigToHash(new(big.Int).SetUint64(uint64(i + 1))))
				require.True(t, ok)
			}
		}
		deadline := time.Now()
		f.recordExecutionPayloadArrival(root, stored.Message.Payload.SlotNumber, deadline)

		err := f.OnExecutionPayloadAt(t.Context(), redelivered, false, true, deadline.Add(-time.Millisecond))
		if dbFails {
			require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeIndicesPending)
		} else {
			require.ErrorIs(t, err, ErrIgnore)
		}
		require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
		require.Equal(t, int32(1), graph.reads.Load())
	}
}

func TestFullRepairQueueReusesFallbackReceiptRead(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, mismatch := range []bool{false, true} {
		root := common.HexToHash("0x1234")
		stored := validIngressEnvelope(cfg, root)
		early := validIngressEnvelope(cfg, root)
		if mismatch {
			early.Signature[0] ^= 1
		}
		graph := &countingEnvelopeReadForkGraph{
			pendingRetryForkGraph: pendingRetryForkGraph{completed: root, completedEnvelope: stored},
			failFirstRead:         func() error { return errors.New("temporary read failure") },
		}
		f := &ForkChoiceStore{forkGraph: graph, beaconCfg: cfg, db: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
		for i := range envelopeIndexRepairCapacity {
			_, ok := f.envelopeIndexRepairs.claim(common.BigToHash(new(big.Int).SetUint64(uint64(i + 1))))
			require.True(t, ok)
		}
		deadline := time.Now()
		require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), early, false, true, deadline.Add(-time.Millisecond)), ErrIgnore)
		require.Equal(t, int32(2), graph.reads.Load())
		require.Equal(t, !mismatch, f.ExecutionPayloadReceivedBefore(root, deadline))
		require.False(t, f.pendingEnvelopeReads.Contains(root))
	}
}

func TestReceiptRetryBudget(t *testing.T) {
	graph := &countingEnvelopeReadForkGraph{}
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	f := &ForkChoiceStore{forkGraph: graph, pendingEnvelopes: pending}
	f.initPendingEnvelopeArrival()
	for i := range 5 {
		f.pendingEnvelopeReads.Add(common.Hash{byte(i + 1)}, struct{}{})
	}
	f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 5)
	require.Zero(t, graph.reads.Load())
	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), 0)
	require.Equal(t, int32(4), graph.reads.Load())
	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), 0)
	require.Equal(t, int32(5), graph.reads.Load())
}

func TestReceiptRetryReadsOnceAndDropsMissingEnvelope(t *testing.T) {
	root := common.HexToHash("0x1234")
	stored := validIngressEnvelope(&clparams.MainnetBeaconConfig, root)
	graph := &countingEnvelopeReadForkGraph{
		pendingRetryForkGraph: pendingRetryForkGraph{completed: root, completedEnvelope: stored},
		failFirstRead:         func() error { return errors.New("temporary read failure") },
	}
	f := &ForkChoiceStore{forkGraph: graph}
	f.initPendingEnvelopeArrival()
	f.retryEnvelopeReceipt(root)
	repair, ok := f.envelopeIndexRepairs.claim(root)
	require.True(t, ok)
	f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 2)
	require.Equal(t, int32(1), graph.reads.Load())
	require.True(t, f.pendingEnvelopeReads.Contains(root))

	f.envelopeIndexRepairs.complete(repair)
	graph.completed = common.Hash{}
	var err error
	f.pendingEnvelopes, err = lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
	require.NoError(t, err)
	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), 0)
	require.False(t, f.pendingEnvelopeReads.Contains(root))
}

func TestStoredReceiptAfterReadFailure(t *testing.T) {
	for _, tc := range []struct {
		name                                                        string
		redeliver, syncFirst, overlap, mismatch, invalidate, credit bool
	}{
		{name: "redelivery", redeliver: true, credit: true},
		{name: "background repair", credit: true},
		{name: "sync completes repair first", syncFirst: true, credit: true},
		{name: "overlapping repair", overlap: true, credit: true},
		{name: "different signature", mismatch: true},
		{name: "invalidated before repair", invalidate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			root := common.HexToHash("0x1234")
			stored := validIngressEnvelope(cfg, root)
			early := validIngressEnvelope(cfg, root)
			if tc.mismatch {
				early.Signature[0] = 1
			}
			graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: root, completedEnvelope: stored}}
			f := newPayloadVoteTestStore(t, root, false, false)
			f.forkGraph = graph
			f.db = mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			deadline := time.Now()
			graph.failFirstRead = func() error {
				require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
				if tc.overlap {
					f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)
				}
				return errors.New("temporary read failure")
			}

			err := f.OnExecutionPayloadAt(t.Context(), early, false, true, deadline.Add(-time.Millisecond))
			require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeIndicesPending)
			if tc.invalidate {
				f.payloadStatusByRoot.Add(root, execution_client.PayloadStatusInvalidated)
			}
			if !tc.overlap {
				require.Equal(t, int32(1), graph.reads.Load())
				require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
				if tc.syncFirst {
					require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), stored, false, false, deadline), ErrIgnore)
				}
				if tc.redeliver {
					require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), stored, false, true, deadline), ErrIgnore)
				} else {
					f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)
				}
			}
			f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)
			require.Empty(t, f.envelopeIndexRepairs.repairs())
			f.pendingEnvelopes, err = lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), 0)
			require.Equal(t, int32(2), graph.reads.Load())
			require.Equal(t, tc.credit, f.ExecutionPayloadReceivedBefore(root, deadline))
		})
	}
}

func TestKnownIndexRepairRetriesStoredReceipt(t *testing.T) {
	for _, mode := range []string{"normal", "mismatch", "indexed duplicate"} {
		t.Run(mode, func(t *testing.T) {
			mismatch := mode == "mismatch"
			cfg, _, block, stored := validAdmissionCancellationFixture(t)
			root := stored.Message.BeaconBlockRoot
			early := *stored
			if mismatch {
				early.Signature[0] ^= 1
			}
			graph := &transientEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: root, completedEnvelope: stored, completedBlock: block}}
			db := &transientViewDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
			f := newPayloadVoteTestStore(t, root, false, false)
			f.forkGraph, f.beaconCfg, f.db = graph, cfg, db
			deadline := time.Now()

			// A failed index check leaves the values cached without a notification.
			require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), stored, false, false, deadline), ErrIgnore)
			db.fail.Store(true)
			require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), stored, false, false, deadline), ErrExecutionPayloadEnvelopeIndicesPending)
			repairs := f.envelopeIndexRepairs.repairs()
			require.Len(t, repairs, 1)
			require.True(t, repairs[0].valuesKnown)
			require.False(t, repairs[0].notify)

			db.fail.Store(false)
			graph.fail.Store(true)
			f.emitters = beaconevents.NewEventEmitter()
			events := make(chan *beaconevents.EventStream, 4)
			sub := f.emitters.Operation().Subscribe(events)
			defer sub.Unsubscribe()
			if mode == "indexed duplicate" {
				graph.fail.Store(false)
				f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)
				require.Empty(t, f.envelopeIndexRepairs.repairs())
				require.Empty(t, events)
				f.emitExecutionPayloadIntegrationEvents(root, stored)
				require.NotEmpty(t, events)
				return
			}
			require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), &early, false, true, deadline.Add(-time.Millisecond)), ErrIgnore)
			require.Empty(t, f.envelopeIndexRepairs.repairs())
			var err error
			f.pendingEnvelopes, err = lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1)
			require.NoError(t, err)
			f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
			graph.fail.Store(false)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			f.RetryDataAvailablePendingExecutionPayloadEnvelopes(ctx, block.Block.Slot)
			require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
			require.Equal(t, !mismatch, f.ExecutionPayloadReceivedBefore(root, deadline))
			require.Empty(t, events)
			f.emitExecutionPayloadIntegrationEvents(root, stored)
			require.NotEmpty(t, events, "the fixture must be able to emit integration events")
		})
	}
}

func TestIndexRepairNotificationUsesStoredReceipt(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	root := common.HexToHash("0x1234")
	stored := validIngressEnvelope(cfg, root)
	graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: root, completedEnvelope: stored}}
	db := &transientViewDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
	f := &ForkChoiceStore{forkGraph: graph, beaconCfg: cfg, db: db}
	deadline := time.Now()

	db.fail.Store(true)
	require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), stored, false, false, deadline), ErrExecutionPayloadEnvelopeIndicesPending)
	f.RememberEnvelopeArrival(validIngressEnvelope(cfg, root), deadline.Add(-time.Millisecond))
	require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))

	db.fail.Store(false)
	f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)
	require.Empty(t, f.envelopeIndexRepairs.repairs())
	require.Equal(t, int32(2), graph.reads.Load())
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
}

func TestKnownEnvelopeUsesRememberedReceipt(t *testing.T) {
	_, _, _, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	deadline := time.Now()
	for _, invalid := range []bool{false, true} {
		for _, validated := range []bool{false, true} {
			for _, earlyFirst := range []bool{false, true} {
				f := newPayloadVoteTestStore(t, root, false, false)
				f.forkGraph = dataAvailabilityForkGraph{}
				if invalid {
					f.payloadStatusByRoot.Add(root, execution_client.PayloadStatusInvalidated)
				}
				if earlyFirst {
					f.RememberEnvelopeArrival(envelope, deadline.Add(-time.Millisecond))
				}
				if validated {
					f.RecordValidatedEnvelopeArrival(envelope, deadline)
				} else {
					f.RecordKnownEnvelopeArrival(envelope, deadline)
				}
				if !earlyFirst {
					f.RememberEnvelopeArrival(envelope, deadline.Add(-time.Millisecond))
				}
				require.Equal(t, !invalid, f.ExecutionPayloadReceivedBefore(root, deadline))
			}
		}
	}
}

func TestSupersededClaimDropsStoredCopy(t *testing.T) {
	root := common.HexToHash("0x1234")
	envelope := validIngressEnvelope(&clparams.MainnetBeaconConfig, root)
	graph := &interleavingIndexRepairForkGraph{envelope: envelope, started: make(chan struct{}), release: make(chan struct{})}
	f := &ForkChoiceStore{forkGraph: graph, db: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
	first, ok := f.envelopeIndexRepairs.claim(root)
	require.True(t, ok)

	done := make(chan envelopeIndexRepairToken, 1)
	go func() {
		token, _, _ := f.claimEnvelopeIndexRepair(root, envelope, false)
		done <- token
	}()
	<-graph.started
	f.envelopeIndexRepairs.complete(first)
	close(graph.release)

	require.Zero(t, <-done, "a completed generation cannot provide the stored envelope for a later write")
}

func TestUntimedEnvelopePostDuringNewPayload(t *testing.T) {
	cfg, state, block, env := validAdmissionCancellationFixture(t)
	root := env.Message.BeaconBlockRoot
	f, _ := newParkedReceiptStore(t, cfg, state, block, root)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	f.engine = engine
	deadline := time.Now()
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			other := *env
			other.Signature[0] ^= 1
			f.RememberEnvelopeArrival(&other, deadline.Add(-time.Millisecond))
			require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline.Add(time.Second)))
			f.RememberEnvelopeArrival(env, deadline.Add(-time.Millisecond))
			require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			return execution_client.PayloadStatusValidated, nil
		})
	require.NoError(t, f.OnExecutionPayloadAt(t.Context(), env, false, true, time.Time{}))
}

func TestDeferredSyncReceipt(t *testing.T) {
	for _, path := range []string{"sync", "retry", "later gossip"} {
		t.Run(path, func(t *testing.T) {
			cfg, state, block, env := validAdmissionCancellationFixture(t)
			root := env.Message.BeaconBlockRoot
			f, graph := newParkedReceiptStore(t, cfg, nil, block, root)
			at := time.Now()
			require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), env, false, false, at), ErrExecutionPayloadEnvelopeStateUnavailable)
			require.True(t, f.pendingEnvelopes.Contains(root))
			graph.state = state
			if path == "later gossip" {
				f.QueuePendingExecutionPayloadEnvelope(env, at.Add(time.Millisecond))
			}
			if path == "retry" {
				f.applyPendingEnvelope(t.Context(), root, false)
			} else {
				require.NoError(t, f.OnExecutionPayloadAt(t.Context(), env, false, false, at))
			}
			require.True(t, graph.hasEnvelope)
			require.False(t, f.ExecutionPayloadReceivedBefore(root, at.Add(time.Millisecond)))
			require.Equal(t, path == "later gossip", f.ExecutionPayloadReceivedBefore(root, at.Add(time.Hour)))
		})
	}
}

type receiptDuringReplayGraph struct {
	*persistedEnvelopeForkGraph
	onReplay func()
}

func (g receiptDuringReplayGraph) ReplayState(root common.Hash) (*state2.CachingBeaconState, error) {
	g.onReplay()
	return g.persistedEnvelopeForkGraph.ReplayState(root)
}

func TestPendingReplayBeforeColumns(t *testing.T) {
	cfg, state, block, env := validBlobEnvelopeFixture(t)
	root := env.Message.BeaconBlockRoot
	f, graph := newParkedReceiptStore(t, cfg, state, block, root)
	deadline := time.Now()
	f.QueuePendingExecutionPayloadEnvelope(env, deadline)
	f.forkGraph = receiptDuringReplayGraph{graph, func() { f.QueuePendingExecutionPayloadEnvelope(env, deadline.Add(-time.Millisecond)) }}
	das := das_mock.NewMockPeerDas(gomock.NewController(t))
	das.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(false, nil)
	f.peerDas = das
	f.applyPendingEnvelope(t.Context(), root, true)
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
}

func TestLiveImportEarlierThanParked(t *testing.T) {
	cfg, state, block, env := validAdmissionCancellationFixture(t)
	root := env.Message.BeaconBlockRoot
	f, _ := newParkedReceiptStore(t, cfg, state, block, root)
	deadline := time.Now()
	f.QueuePendingExecutionPayloadEnvelope(env, deadline)
	require.NoError(t, f.OnExecutionPayloadAt(t.Context(), env, false, true, deadline.Add(-time.Millisecond)))
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
}

func TestParkedEnvelopeWithInvalidParent(t *testing.T) {
	cfg, state, block, env := validAdmissionCancellationFixture(t)
	root := env.Message.BeaconBlockRoot
	f, _ := newParkedReceiptStore(t, cfg, state, block, root)
	deadline := time.Now()
	f.QueuePendingExecutionPayloadEnvelope(env, deadline.Add(-time.Millisecond))
	f.invalidatedExecutionPayloads.Store(env.Message.Payload.ParentHash, nil)
	_ = f.OnExecutionPayloadAt(t.Context(), env, false, false, deadline)
	require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
}

type receiptLockGraph struct {
	*persistedEnvelopeForkGraph
	check func()
}

func (g receiptLockGraph) IsEnvelopeRejected(root common.Hash) bool {
	g.check()
	return g.persistedEnvelopeForkGraph.IsEnvelopeRejected(root)
}

func TestValidatedReceiptRechecksUnderLock(t *testing.T) {
	cfg, state, block, env := validAdmissionCancellationFixture(t)
	root := env.Message.BeaconBlockRoot
	f, graph := newParkedReceiptStore(t, cfg, state, block, root)
	checked := false
	f.forkGraph = receiptLockGraph{graph, func() {
		checked = true
		if f.mu.TryLock() {
			f.mu.Unlock()
			t.Error("validation must hold the fork-choice lock")
		}
	}}
	deadline := time.Now()
	done := make(chan struct{})
	func() {
		f.executionPayloadFirstSeenMu.Lock()
		defer f.executionPayloadFirstSeenMu.Unlock()
		go func() {
			defer close(done)
			f.RecordValidatedEnvelopeArrival(env, deadline)
		}()
		requireGoroutineBlockedIn(t, "RecordValidatedEnvelopeArrival", "recordExecutionPayloadArrival", "sync.Mutex.Lock")
		if f.mu.TryLock() {
			f.mu.Unlock()
			t.Error("the receipt write must still hold the fork-choice lock")
		}
	}()
	<-done
	require.True(t, checked)
	f.payloadStatusByRoot.Add(root, execution_client.PayloadStatusInvalidated)
	f.RecordValidatedEnvelopeArrival(env, deadline.Add(-time.Millisecond))
	require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline.Add(time.Millisecond)))
}

type receiptDuringStoreGraph struct {
	*persistingEnvelopeForkGraph
	beforeStore func()
	beforeRead  func()
}

func (g *receiptDuringStoreGraph) DumpEnvelopeOnDisk(root common.Hash, env *cltypes.SignedExecutionPayloadEnvelope) error {
	if g.beforeStore != nil {
		g.beforeStore()
	}
	return g.persistingEnvelopeForkGraph.DumpEnvelopeOnDisk(root, env)
}

func (g *receiptDuringStoreGraph) ReadEnvelopeFromDisk(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	if hook := g.beforeRead; hook != nil {
		g.beforeRead = nil
		hook()
	}
	return g.persistingEnvelopeForkGraph.ReadEnvelopeFromDisk(root)
}

func TestPostDuringSyncStoreKeepsReceipt(t *testing.T) {
	cfg, state, block, env := validAdmissionCancellationFixture(t)
	root := env.Message.BeaconBlockRoot
	f, _ := newParkedReceiptStore(t, cfg, state, block, root)
	deadline := time.Now()
	f.forkGraph = &receiptDuringStoreGraph{
		persistingEnvelopeForkGraph: &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: state, block: block}},
		beforeStore:                 func() { f.RememberEnvelopeArrival(env, deadline.Add(-time.Millisecond)) },
	}
	require.NoError(t, f.OnExecutionPayloadAt(t.Context(), env, false, false, deadline))
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
}

func TestIndexRepairRedeliveryDuringNotificationRead(t *testing.T) {
	cfg, state, block, env := validAdmissionCancellationFixture(t)
	root := env.Message.BeaconBlockRoot
	f, _ := newParkedReceiptStore(t, cfg, state, block, root)
	graph := &receiptDuringStoreGraph{persistingEnvelopeForkGraph: &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: state, block: block}}}
	f.forkGraph = graph
	db := &failingUpdateDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB), fail: true}
	f.db = db
	f.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 6)
	sub := f.emitters.Operation().Subscribe(events)
	defer sub.Unsubscribe()
	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), env, false, true), ErrExecutionPayloadEnvelopeIndicesPending)
	db.fail = false
	graph.beforeRead = func() {
		require.ErrorIs(t, f.OnExecutionPayload(t.Context(), env, false, false), ErrIgnore)
		require.Len(t, events, 2)
	}
	f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)
	require.Nil(t, graph.beforeRead)
	require.Empty(t, f.envelopeIndexRepairs.repairs())
	require.Len(t, events, 2)
	require.Equal(t, beaconevents.OpExecutionPayload, (<-events).Event)
	require.Equal(t, beaconevents.OpExecutionPayloadAvailable, (<-events).Event)
}

type postAtHashRefreshGraph struct {
	*persistedEnvelopeForkGraph
	lookups int
	post    func()
}

func (g *postAtHashRefreshGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if root == g.block.Block.ParentRoot {
		return g.persistedEnvelopeForkGraph.GetBlock(root)
	}
	g.lookups++
	// With commitments already checked, the second lookup refreshes the block after hashing.
	if g.lookups == 2 {
		g.post()
	}
	return g.persistedEnvelopeForkGraph.GetBlock(root)
}

func TestSyncEnvelopePostAtHashRefreshBeforeColumns(t *testing.T) {
	cfg, state, block, env := validBlobEnvelopeFixture(t)
	root := env.Message.BeaconBlockRoot
	f, graph := newParkedReceiptStore(t, cfg, state, block, root)
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	f.peerDas = peerDas
	deadline := time.Now()
	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).DoAndReturn(func(uint64, common.Hash) (bool, error) {
		require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
		return false, nil
	})
	f.forkGraph = &postAtHashRefreshGraph{persistedEnvelopeForkGraph: graph, post: func() { f.RememberEnvelopeArrival(env, deadline.Add(-time.Millisecond)) }}
	f.mu.Lock()
	defer f.mu.Unlock()
	_, err := f.applyEnvelopeCoordinated(t.Context(), env, true, false, true, queueMissingEnvelope, time.Time{}, state, false)
	require.ErrorIs(t, err, ErrEIP7594ColumnDataNotAvailable)
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
}

func TestParkedEnvelopeDuringHashRefresh(t *testing.T) {
	for _, mode := range []string{"later import", "deferred import", "with engine", "wrong execution hash", "different signature"} {
		t.Run(mode, func(t *testing.T) {
			cfg, state, block, env := validBlobEnvelopeFixture(t)
			root := env.Message.BeaconBlockRoot
			f, graph := newParkedReceiptStore(t, cfg, state, block, root)
			peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
			f.peerDas = peerDas
			deadline := time.Now()
			at := deadline
			peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).DoAndReturn(func(uint64, common.Hash) (bool, error) {
				require.Equal(t, mode != "different signature" && mode != "wrong execution hash", f.ExecutionPayloadReceivedBefore(root, deadline))
				return false, nil
			})
			if mode == "wrong execution hash" {
				env.Message.Payload.StateRoot[0] ^= 1
				resignAdmissionEnvelope(t, cfg, state, env)
			}
			if mode == "with engine" || mode == "wrong execution hash" {
				f.engine = execution_client.NewMockExecutionEngine(gomock.NewController(t))
				f.recordExecutionPayloadArrival(root, block.Block.Slot, deadline)
			}
			if mode == "deferred import" {
				at = time.Time{}
			}
			f.forkGraph = &postAtHashRefreshGraph{persistedEnvelopeForkGraph: graph, post: func() {
				earlier := *env
				if mode == "different signature" {
					earlier.Signature[0] ^= 1
				}
				f.parkEnvelopeLocked(&earlier, deadline.Add(-time.Millisecond), false)
				require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			}}
			f.mu.Lock()
			defer f.mu.Unlock()
			_, err := f.applyEnvelopeCoordinated(t.Context(), env, true, true, true, queueMissingEnvelope, at, state, true)
			require.ErrorIs(t, err, ErrEIP7594ColumnDataNotAvailable)
			require.Equal(t, mode != "different signature" && mode != "wrong execution hash", f.ExecutionPayloadReceivedBefore(root, deadline))
		})
	}
}

func TestIndexRepairStaleWaiter(t *testing.T) {
	cfg, state, block, env := validAdmissionCancellationFixture(t)
	root := env.Message.BeaconBlockRoot
	f, _ := newParkedReceiptStore(t, cfg, state, block, root)
	graph := &receiptDuringStoreGraph{persistingEnvelopeForkGraph: &persistingEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: state, block: block}}}
	f.forkGraph = graph
	require.NoError(t, graph.DumpEnvelopeOnDisk(root, env))
	f.db = mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	f.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 4)
	sub := f.emitters.Operation().Subscribe(events)
	defer sub.Unsubscribe()
	waiter, tracked, err := f.claimEnvelopeIndexRepair(root, env, false)
	require.NoError(t, err)
	require.True(t, tracked)
	require.False(t, waiter.notify)
	graph.beforeRead = func() {
		_, notify, err := f.ensureClaimedEnvelopeIndexRepair(t.Context(), root, waiter, true, env, false)
		require.NoError(t, err)
		require.False(t, f.envelopeIndexRepairs.finishWrite(waiter, notify))
	}
	f.RetryPendingExecutionPayloadEnvelopeIndices(t.Context(), 1)
	require.Nil(t, graph.beforeRead)
	require.Empty(t, f.envelopeIndexRepairs.repairs())
	require.Len(t, events, 2)
	require.Equal(t, beaconevents.OpExecutionPayload, (<-events).Event)
	require.Equal(t, beaconevents.OpExecutionPayloadAvailable, (<-events).Event)
}

func TestEnvelopeReceiptAtColumnCheck(t *testing.T) {
	for _, mode := range []string{"during", "after", "mismatch", "evicted"} {
		t.Run(mode, func(t *testing.T) {
			cfg, state, block, env := validBlobEnvelopeFixture(t)
			root := env.Message.BeaconBlockRoot
			f, _ := newParkedReceiptStore(t, cfg, state, block, root)
			deadline := time.Now()
			early := deadline.Add(-time.Millisecond)
			post := *env
			if mode == "mismatch" {
				post.Signature[0] ^= 1
			}
			if mode == "evicted" {
				f.RecordValidatedEnvelopeArrival(env, deadline)
				f.forgetPendingEnvelopeArrival(env)
				f.RememberEnvelopeArrival(&post, early)
			}
			das := das_mock.NewMockPeerDas(gomock.NewController(t))
			das.EXPECT().IsDataAvailable(block.Block.Slot, root).DoAndReturn(func(uint64, common.Hash) (bool, error) {
				if mode == "during" || mode == "mismatch" {
					f.RememberEnvelopeArrival(&post, early)
				}
				return false, nil
			})
			f.peerDas = das
			require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), env, true, mode == "evicted", deadline), ErrEIP7594ColumnDataNotAvailable)
			if mode == "after" {
				require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline.Add(time.Second)))
				f.RememberEnvelopeArrival(&post, early)
			}
			require.Equal(t, mode != "mismatch", f.ExecutionPayloadReceivedBefore(root, deadline))
		})
	}
}

func TestAppliedEnvelopePostDuringNewPayload(t *testing.T) {
	cfg, state, block, env := validAdmissionCancellationFixture(t)
	root := env.Message.BeaconBlockRoot
	f, _ := newParkedReceiptStore(t, cfg, state, block, root)
	deadline := time.Now()
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	f.engine = engine
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			f.forgetPendingEnvelopeArrival(env)
			f.RememberEnvelopeArrival(env, deadline.Add(-time.Millisecond))
			require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			return execution_client.PayloadStatusValidated, nil
		})
	require.NoError(t, f.OnExecutionPayloadAt(t.Context(), env, false, true, deadline))
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
}

func TestIndexRepairNotificationOwnership(t *testing.T) {
	for _, applied := range []bool{false, true} {
		t.Run(fmt.Sprintf("importer=%t", applied), func(t *testing.T) {
			cfg, state, block, env := validAdmissionCancellationFixture(t)
			root := env.Message.BeaconBlockRoot
			f, graph := newParkedReceiptStore(t, cfg, state, block, root)
			require.NoError(t, graph.DumpEnvelopeOnDisk(root, env))
			f.db = mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			writer, tracked, err := f.claimEnvelopeIndexRepair(root, env, false)
			require.NoError(t, err)
			require.True(t, tracked)
			require.False(t, writer.notify)
			if applied {
				f.trackStoredEnvelope(root, env)
			}
			other, tracked, err := f.claimEnvelopeIndexRepair(root, env, applied)
			require.NoError(t, err)
			require.True(t, tracked)
			require.Equal(t, writer.generation, other.generation)
			_, notify, err := f.ensureClaimedEnvelopeIndexRepair(t.Context(), root, writer, true, env, false)
			require.NoError(t, err)
			require.True(t, notify)
			if !applied {
				require.False(t, f.envelopeIndexRepairs.complete(other), "a stale waiter cannot retire an index write before notification")
			}
			require.True(t, f.envelopeIndexRepairs.finishWrite(writer, notify))
			if applied {
				require.False(t, f.envelopeIndexRepairs.finishWrite(other, other.notify), "the importer must not also notify")
			}
			require.Empty(t, f.envelopeIndexRepairs.repairs())
		})
	}
}

func TestUntimedEnvelopeColumnFailure(t *testing.T) {
	storageErr := errors.New("columns unavailable on disk")
	for _, tc := range []struct {
		name     string
		validate bool
		readErr  error
	}{
		{"parked retry", true, nil},
		{"retry read error", true, storageErr},
		{"sync read error", false, storageErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, state, block, env := validBlobEnvelopeFixture(t)
			root := env.Message.BeaconBlockRoot
			f, _ := newParkedReceiptStore(t, cfg, state, block, root)
			das := das_mock.NewMockPeerDas(gomock.NewController(t))
			das.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(false, tc.readErr)
			f.peerDas = das
			want := tc.readErr
			if want == nil {
				want = ErrEIP7594ColumnDataNotAvailable
			}
			require.ErrorIs(t, f.OnExecutionPayloadAt(t.Context(), env, true, tc.validate, time.Time{}), want)
			deadline := time.Now()
			require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			f.RememberEnvelopeArrival(env, deadline.Add(-time.Millisecond))
			require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
		})
	}
}

func TestEnvelopeValidationDependencyErrors(t *testing.T) {
	cfg, state, block, env := validAdmissionCancellationFixture(t)
	root := env.Message.BeaconBlockRoot
	f, graph := newParkedReceiptStore(t, cfg, state, block, root)
	graph.block = nil
	err := f.ValidateExecutionPayloadEnvelopeForGossip(env)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeBlockUnavailable)
	require.EqualError(t, err, fmt.Sprintf("%v: beacon block %v is unavailable", ErrIgnore, root))
	err = f.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), env, true)
	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeBlockUnavailable)
	require.EqualError(t, err, fmt.Sprintf("beacon block %v is unavailable", root))
	graph.block = block
	require.NoError(t, f.ValidateExecutionPayloadEnvelopeForGossip(env))
	graph.state = nil
	err = f.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), env, true)
	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeStateUnavailable)
	require.EqualError(t, err, fmt.Sprintf("beacon block state %v is unavailable", root))
	err = f.ValidateExecutionPayloadEnvelope(t.Context(), env)
	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeStateUnavailable)
	require.EqualError(t, err, fmt.Sprintf("block state not found for beacon_block_root %v", root))
	replayErr := errors.New("state replay failed")
	graph.stateErr = &replayErr
	err = f.ValidateExecutionPayloadEnvelope(t.Context(), env)
	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeStateReplayFailed)
	require.ErrorIs(t, err, replayErr)
	graph.block = nil
	require.ErrorIs(t, f.ValidateExecutionPayloadEnvelope(t.Context(), env), ErrExecutionPayloadEnvelopeBlockUnavailable)
}

func TestParkedEnvelopeSettlesQueuedRead(t *testing.T) {
	root := common.HexToHash("0x1234")
	stored := validIngressEnvelope(&clparams.MainnetBeaconConfig, root)
	graph := &countingEnvelopeReadForkGraph{pendingRetryForkGraph: pendingRetryForkGraph{completed: root, completedEnvelope: stored}}
	f := &ForkChoiceStore{forkGraph: graph}
	deadline := time.Now()
	f.RememberEnvelopeArrival(stored, deadline.Add(-time.Millisecond))
	require.True(t, f.pendingEnvelopeReads.Contains(root))
	other := *stored
	other.Signature[0] ^= 1
	require.True(t, f.parkEnvelope(&other, deadline.Add(-time.Second), false))
	f.retryPendingEnvelopeReads(t.Context(), 1)
	require.Equal(t, int32(1), graph.reads.Load())
	require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
	require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline.Add(-time.Millisecond)))
}

func TestEnvelopeRedeliveryBeforeImporterClaimsRepair(t *testing.T) {
	for _, full := range []bool{false, true} {
		t.Run(fmt.Sprintf("full=%t", full), func(t *testing.T) {
			cfg, state, block, env := validAdmissionCancellationFixture(t)
			root := env.Message.BeaconBlockRoot
			f, _ := newParkedReceiptStore(t, cfg, state, block, root)
			f.db = mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			f.emitters = beaconevents.NewEventEmitter()
			events := make(chan *beaconevents.EventStream, 6)
			sub := f.emitters.Operation().Subscribe(events)
			defer sub.Unsubscribe()
			if full {
				for i := range envelopeIndexRepairCapacity {
					_, ok := f.envelopeIndexRepairs.claim(common.BigToHash(new(big.Int).SetUint64(uint64(i + 1))))
					require.True(t, ok)
				}
			}
			f.pendingEnvelopes.Add(root, env)
			pending, local, applied := f.applyPendingEnvelope(t.Context(), root, false)
			require.True(t, applied)
			require.ErrorIs(t, f.OnExecutionPayload(t.Context(), env, false, false), ErrIgnore)
			f.writePendingEnvelopeIndices(t.Context(), root, pending, local, applied)
			require.Len(t, events, 2)
			require.Equal(t, beaconevents.OpExecutionPayload, (<-events).Event)
			require.Equal(t, beaconevents.OpExecutionPayloadAvailable, (<-events).Event)
			if !full {
				require.Empty(t, f.envelopeIndexRepairs.repairs())
			}
		})
	}
}

func TestIndexRepairMarksNotificationBeforeRelease(t *testing.T) {
	cfg, state, block, env := validAdmissionCancellationFixture(t)
	root := env.Message.BeaconBlockRoot
	f, graph := newParkedReceiptStore(t, cfg, state, block, root)
	require.NoError(t, graph.DumpEnvelopeOnDisk(root, env))
	db := &blockingUpdateDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB), started: make(chan struct{}), release: make(chan struct{})}
	f.db = db
	token, tracked, err := f.claimEnvelopeIndexRepair(root, env, false)
	require.NoError(t, err)
	require.True(t, tracked)
	done := make(chan error, 1)
	go func() {
		_, _, err := f.ensureClaimedEnvelopeIndexRepair(t.Context(), root, token, true, env, false)
		done <- err
	}()
	<-db.started
	active, ok := f.envelopeIndexWrites.Load(root)
	require.True(t, ok)
	func() {
		f.envelopeIndexRepairs.mu.Lock()
		defer f.envelopeIndexRepairs.mu.Unlock()
		close(db.release)
		requireGoroutineBlockedIn(t, "runExecutionPayloadEnvelopeIndexWrite", "markNotify", "sync.Mutex.Lock")
		select {
		case <-active.(*envelopeIndexWrite).done:
			t.Error("waiters released before the notification was marked")
		default:
		}
	}()
	require.NoError(t, <-done)
}
