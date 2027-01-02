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

package forkchoice

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	das_mock "github.com/erigontech/erigon/cl/das/mock_services"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/hashicorp/golang-lru/v2"
)

type retryPendingForkGraph struct {
	payloadVoteForkGraph
	block *cltypes.SignedBeaconBlock
	gate  chan struct{} // HasEnvelope blocks on it, inside the coordinated section
	// HasEnvelope counts its calls inside the coordinated section; while gate blocks the first call, that is
	// the number of attempts.
	attempts *atomic.Int32
}

func (g retryPendingForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	return g.block, g.block != nil && root != g.block.Block.ParentRoot
}

func (g retryPendingForkGraph) GetHeader(common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	if g.block == nil || g.block.Block == nil {
		return nil, false
	}
	return &cltypes.BeaconBlockHeader{Slot: g.block.Block.Slot, Root: g.block.Block.StateRoot}, true
}

// With a gate, HasEnvelope blocks until it opens and then reports the envelope as present, so
// the apply ends on the already-persisted path without touching a config the stub lacks.
func (g retryPendingForkGraph) HasEnvelope(common.Hash) bool {
	if g.attempts != nil {
		g.attempts.Add(1)
	}
	if g.gate != nil {
		<-g.gate
		return true
	}
	return false
}

func newRetryPendingStore(t *testing.T, peerDas *das_mock.MockPeerDas) (*ForkChoiceStore, *lru.Cache[common.Hash, *cltypes.SignedExecutionPayloadEnvelope]) {
	t.Helper()
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](2)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](2)
	require.NoError(t, err)
	block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 7, Body: &cltypes.BeaconBody{
		Version: clparams.GloasVersion,
		SignedExecutionPayloadBid: &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
			BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](4, 48),
		}},
	}}}
	block.Block.Body.SignedExecutionPayloadBid.Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
	retryAt, err := lru.New[common.Hash, *pendingEnvelopeRetryBooking](2)
	require.NoError(t, err)
	f := &ForkChoiceStore{
		forkGraph:                      retryPendingForkGraph{block: block},
		pendingEnvelopes:               pending,
		pendingLocalSelfBuildEnvelopes: local,
		peerDas:                        peerDas,
		dataAvailableEnvelopeRetryAt:   retryAt,
		emitters:                       beaconevents.NewEventEmitter(),
	}
	f.finalizedCheckpoint.Store(solid.Checkpoint{})
	return f, pending
}

func TestRetryPendingExecutionPayloadEnvelopeIgnoresRootsWithoutPendingEnvelope(t *testing.T) {
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	f, _ := newRetryPendingStore(t, peerDas)

	require.True(t, f.RetryPendingExecutionPayloadEnvelope(t.Context(), common.HexToHash("0x1")).IsZero())
}

// While the columns are missing, the retry probes them once per probe interval, and a caller
// that comes earlier gets the time of the next probe.
func TestRetryPendingExecutionPayloadEnvelopeProbesMissingColumnDataOncePerInterval(t *testing.T) {
	root := common.HexToHash("0x1")
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().IsDataAvailable(uint64(7), root).Return(false, nil).Times(1)
	f, pending := newRetryPendingStore(t, peerDas)
	pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{})

	start := time.Now()
	next := f.RetryPendingExecutionPayloadEnvelope(t.Context(), root)
	require.WithinDuration(t, start.Add(missingEnvelopeDataProbeInterval), next, 100*time.Millisecond)
	require.Equal(t, next, f.RetryPendingExecutionPayloadEnvelope(t.Context(), root))
	require.True(t, pending.Contains(root))
}

func TestRetryPendingExecutionPayloadEnvelopeAppliesOnceColumnDataBecomesAvailable(t *testing.T) {
	cfg, blockState, block, envelope := validBlobEnvelopeFixture(t)
	root := envelope.Message.BeaconBlockRoot

	f := newPayloadVoteTestStore(t, root, false, false)
	gasLimits, err := lru.New[common.Hash, uint64](1)
	require.NoError(t, err)
	f.executionPayloadGasLimit = gasLimits
	f.beaconCfg = cfg
	graph := &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{state: blockState, block: block}}
	f.forkGraph = graph
	pending, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](2)
	require.NoError(t, err)
	local, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](2)
	require.NoError(t, err)
	pending.Add(root, envelope)
	f.pendingEnvelopes = pending
	f.pendingLocalSelfBuildEnvelopes = local
	retryAt, err := lru.New[common.Hash, *pendingEnvelopeRetryBooking](2)
	require.NoError(t, err)
	f.dataAvailableEnvelopeRetryAt = retryAt
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	gomock.InOrder(
		peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(false, nil),
		peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(true, nil),
		// The apply checks the columns again after admission: the custody set can grow meanwhile.
		peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(true, nil),
	)
	f.peerDas = peerDas

	// The columns are still missing at the first retry and complete by the next one.
	require.False(t, f.RetryPendingExecutionPayloadEnvelope(t.Context(), root).IsZero())
	require.True(t, pending.Contains(root))
	retryAt.Remove(root) // the probe interval has passed
	f.RetryPendingExecutionPayloadEnvelope(t.Context(), root)

	require.True(t, graph.HasEnvelope(root))
	require.True(t, f.isPayloadAvailable(root))
	status, ok := f.GetRecentExecutionPayloadStatusByRoot(root)
	require.True(t, ok)
	require.Equal(t, execution_client.PayloadStatus(execution_client.PayloadStatusNotValidated), status)
	require.False(t, pending.Contains(root))
}

// A caller that comes while an attempt is in flight is not admitted: it gets the time of the next
// attempt, one retry interval after the one in flight started.
func TestRetryPendingExecutionPayloadEnvelopeAdmitsOneAttemptPerInterval(t *testing.T) {
	root := common.HexToHash("0x1")
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().IsDataAvailable(uint64(7), root).Return(true, nil).Times(1)
	f, pending := newRetryPendingStore(t, peerDas)
	release := make(chan struct{})
	f.forkGraph = retryPendingForkGraph{block: f.forkGraph.(retryPendingForkGraph).block, gate: release}
	pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root}})

	start := time.Now()
	first := make(chan struct{})
	go func() {
		f.RetryPendingExecutionPayloadEnvelope(t.Context(), root)
		close(first)
	}()
	require.Eventually(t, func() bool {
		return envelopeApplyBusy(f, root)
	}, 5*time.Second, time.Millisecond)

	next := f.RetryPendingExecutionPayloadEnvelope(t.Context(), root)
	require.WithinDuration(t, start.Add(dataAvailableEnvelopeRetryInterval), next, 500*time.Millisecond)
	busy := envelopeApplyBusy(f, root)
	require.True(t, busy, "the first attempt is still in flight")
	close(release)
	awaitSignal(t, first, "the first retry")
}

// A caller that comes while another one probes the columns is not admitted: the retry is booked
// before the probe, so it gets the time of the next retry without probing again.
func TestRetryPendingExecutionPayloadEnvelopeBooksBeforeProbingTheColumns(t *testing.T) {
	root := common.HexToHash("0x1")
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	probing, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	peerDas.EXPECT().IsDataAvailable(uint64(7), root).DoAndReturn(func(uint64, common.Hash) (bool, error) {
		close(probing)
		<-release
		return false, nil
	}).Times(1)
	f, pending := newRetryPendingStore(t, peerDas)
	pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{})

	go func() {
		f.RetryPendingExecutionPayloadEnvelope(t.Context(), root)
		close(done)
	}()
	awaitSignal(t, probing, "the first probe")
	require.False(t, f.RetryPendingExecutionPayloadEnvelope(t.Context(), root).IsZero())
	close(release)
	awaitSignal(t, done, "the first retry")
}

func TestHasAttemptablePendingEnvelopeChecksParkedRootsAtOrAboveTheFloor(t *testing.T) {
	root := common.HexToHash("0x1")
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().IsDataAvailable(uint64(7), root).Return(true, nil).AnyTimes()
	f, pending := newRetryPendingStore(t, peerDas)

	require.False(t, f.HasAttemptablePendingEnvelope(0), "no envelope is parked")
	pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{})
	require.False(t, f.HasAttemptablePendingEnvelope(8), "the block is below the floor")
	require.True(t, f.HasAttemptablePendingEnvelope(7))
}

func TestHasAttemptablePendingEnvelopeReportsOnlyRootsThatCanBeAttemptedNow(t *testing.T) {
	root := common.HexToHash("0x1")
	hourAhead, hourAgo := time.Now().Add(time.Hour), time.Now().Add(-time.Hour)
	for _, tc := range []struct {
		name       string
		booking    *pendingEnvelopeRetryBooking
		available  bool
		want       bool
		wantProbes int
	}{
		{"columns missing", nil, false, false, 1},
		{"columns available", nil, true, true, 1},
		{"a probe booking does not hold the wake", &pendingEnvelopeRetryBooking{at: hourAhead}, true, true, 1},
		{"an attempt is booked ahead", &pendingEnvelopeRetryBooking{at: hourAhead, attempt: true}, true, false, 0},
		{"the attempt interval is over", &pendingEnvelopeRetryBooking{at: hourAgo, attempt: true}, true, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probes int
			peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
			peerDas.EXPECT().IsDataAvailable(uint64(7), root).DoAndReturn(func(uint64, common.Hash) (bool, error) {
				probes++
				return tc.available, nil
			}).AnyTimes()
			f, pending := newRetryPendingStore(t, peerDas)
			pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{})
			if tc.booking != nil {
				f.dataAvailableEnvelopeRetryAt.Add(root, tc.booking)
			}

			require.Equal(t, tc.want, f.HasAttemptablePendingEnvelope(0))

			require.Equal(t, tc.wantProbes, probes)
			booking, booked := f.dataAvailableEnvelopeRetryAt.Peek(root)
			require.Equal(t, tc.booking != nil, booked, "the check books nothing")
			require.Same(t, tc.booking, booking)
		})
	}
}

func TestHasAttemptablePendingEnvelopeTreatsMissingPeerDasAsUnavailable(t *testing.T) {
	root := common.HexToHash("0x1")
	f, pending := newRetryPendingStore(t, nil)
	f.peerDas = nil
	pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{})

	require.False(t, f.HasAttemptablePendingEnvelope(0))
}

func TestHasAttemptablePendingEnvelopeReportsAZeroBlobRootWithoutProbingColumns(t *testing.T) {
	root := common.HexToHash("0x1")
	f, pending := newRetryPendingStore(t, das_mock.NewMockPeerDas(gomock.NewController(t)))
	f.forkGraph = retryPendingForkGraph{block: &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 7, Body: &cltypes.BeaconBody{
		Version: clparams.GloasVersion,
		SignedExecutionPayloadBid: &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
			BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](4, 48),
		}},
	}}}}
	pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{})

	require.True(t, f.HasAttemptablePendingEnvelope(0))
}

// A booking that vanished while the caller probed (evicted, or dropped by an interrupted attempt) does not
// stop the caller from attempting: only an attempt that another caller booked since does.
func TestRetryPendingExecutionPayloadEnvelopeAttemptsWhenItsBookingVanished(t *testing.T) {
	root := common.HexToHash("0x1")
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	f, pending := newRetryPendingStore(t, peerDas)
	peerDas.EXPECT().IsDataAvailable(uint64(7), root).DoAndReturn(func(uint64, common.Hash) (bool, error) {
		f.dataAvailableEnvelopeRetryAt.Remove(root)
		return true, nil
	}).AnyTimes()
	opened := make(chan struct{})
	close(opened) // the apply ends on the persisted path instead of the stub's missing config
	f.forkGraph = retryPendingForkGraph{block: f.forkGraph.(retryPendingForkGraph).block, gate: opened}
	pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root}})

	f.RetryPendingExecutionPayloadEnvelope(t.Context(), root)

	require.False(t, pending.Contains(root), "the attempt ran")
}

// The attempt that follows a vanished probe booking holds the interval itself, so a caller that comes while the
// attempt is in flight does not attempt again.
func TestRetryPendingExecutionPayloadEnvelopeBooksItsAttemptWhenItsBookingVanished(t *testing.T) {
	root := common.HexToHash("0x1")
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	f, pending := newRetryPendingStore(t, peerDas)
	peerDas.EXPECT().IsDataAvailable(uint64(7), root).DoAndReturn(func(uint64, common.Hash) (bool, error) {
		f.dataAvailableEnvelopeRetryAt.Remove(root)
		return true, nil
	}).Times(1)
	release := make(chan struct{})
	f.forkGraph = retryPendingForkGraph{block: f.forkGraph.(retryPendingForkGraph).block, gate: release}
	pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root}})
	done := make(chan struct{})
	go func() {
		f.RetryPendingExecutionPayloadEnvelope(t.Context(), root)
		close(done)
	}()
	require.Eventually(t, func() bool {
		return envelopeApplyBusy(f, root)
	}, 5*time.Second, time.Millisecond)

	booking, booked := f.dataAvailableEnvelopeRetryAt.Peek(root)
	close(release)
	awaitSignal(t, done, "the retry")
	require.True(t, booked, "the attempt in flight holds a booking")
	require.True(t, booking.attempt)
}

// A caller whose probe booking was replaced yields only to a booking that attempts: the caller that saw the columns
// attempts after a wake that saw none, and not after a wake that attempts, even when both bookings carry the same time.
func TestRetryPendingExecutionPayloadEnvelopeYieldsToAColumnWake(t *testing.T) {
	for _, wakeSeesData := range []bool{true, false} {
		t.Run(fmt.Sprintf("wakeSeesData=%t", wakeSeesData), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				root := common.HexToHash("0x1")
				probing, releaseProbe := make(chan struct{}), make(chan struct{})
				var probes atomic.Int32
				peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
				peerDas.EXPECT().IsDataAvailable(uint64(7), root).DoAndReturn(func(uint64, common.Hash) (bool, error) {
					if probes.Add(1) == 1 {
						close(probing)
						<-releaseProbe
						return true, nil
					}
					return wakeSeesData, nil
				}).AnyTimes()
				f, pending := newRetryPendingStore(t, peerDas)
				holdApply := make(chan struct{})
				var attempts atomic.Int32
				f.forkGraph = retryPendingForkGraph{block: f.forkGraph.(retryPendingForkGraph).block, gate: holdApply, attempts: &attempts}
				pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root}})
				releaseProbeOnce, releaseApplyOnce := sync.OnceFunc(func() { close(releaseProbe) }), sync.OnceFunc(func() { close(holdApply) })
				defer releaseProbeOnce()
				defer releaseApplyOnce()

				targeted, woken := make(chan struct{}), make(chan struct{})
				go func() {
					f.RetryPendingExecutionPayloadEnvelope(t.Context(), root)
					close(targeted)
				}()
				<-probing
				go func() {
					f.RetryPendingExecutionPayloadEnvelopesOnColumnsStored(t.Context(), 0)
					close(woken)
				}()
				synctest.Wait()
				applying := envelopeApplyBusy(f, root)
				require.Equal(t, wakeSeesData, applying, "the wake applies the envelope only when it sees the columns")

				releaseProbeOnce()
				synctest.Wait()
				returned := false
				select {
				case <-targeted:
					returned = true
				default:
				}
				require.Equal(t, wakeSeesData, returned, "the replaced caller returns only when the wake attempts")
				require.EqualValues(t, 1, attempts.Load(), "one attempt per interval")
				releaseApplyOnce()
				synctest.Wait()
				for name, done := range map[string]chan struct{}{"the targeted retry": targeted, "the wake": woken} {
					select {
					case <-done:
					default:
						t.Fatalf("%s did not finish", name)
					}
				}
			})
		})
	}
}

// Without PeerDAS the columns of a blob-carrying envelope count as missing, so the retry probes
// again later and does not apply the envelope.
func TestRetryPendingExecutionPayloadEnvelopeTreatsMissingPeerDasAsUnavailable(t *testing.T) {
	root := common.HexToHash("0x1")
	f, pending := newRetryPendingStore(t, nil)
	f.peerDas = nil
	pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root}})

	start := time.Now()
	next := f.RetryPendingExecutionPayloadEnvelope(t.Context(), root)
	require.WithinDuration(t, start.Add(missingEnvelopeDataProbeInterval), next, 100*time.Millisecond)
	require.True(t, pending.Contains(root))
	applying := envelopeApplyBusy(f, root)
	require.False(t, applying)
}

func TestCheckDataAvailabilityTreatsMissingPeerDasAsUnavailable(t *testing.T) {
	f, _ := newRetryPendingStore(t, nil)
	f.peerDas = nil
	block, _ := f.forkGraph.GetBlock(common.Hash{}) // commits to one blob
	require.ErrorIs(t, f.checkDataAvailability(block, common.Hash{}), ErrEIP7594ColumnDataNotAvailable)
}

// An attempt that the caller's context ends before a verdict does not hold the retry interval,
// so the next caller does not lose up to one interval of its budget.
func TestRetryPendingExecutionPayloadEnvelopeReleasesTheIntervalOfAnInterruptedAttempt(t *testing.T) {
	root := common.HexToHash("0x1")
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().IsDataAvailable(uint64(7), root).Return(true, nil).Times(1)
	f, pending := newRetryPendingStore(t, peerDas)
	release := make(chan struct{})
	f.forkGraph = retryPendingForkGraph{block: f.forkGraph.(retryPendingForkGraph).block, gate: release}
	pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root}})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		f.RetryPendingExecutionPayloadEnvelope(ctx, root)
		close(done)
	}()
	require.Eventually(t, func() bool {
		return envelopeApplyBusy(f, root)
	}, 5*time.Second, time.Millisecond)
	_, booked := f.dataAvailableEnvelopeRetryAt.Peek(root)
	require.True(t, booked, "the attempt in flight holds the interval")
	cancel()
	close(release)
	awaitSignal(t, done, "the interrupted retry")

	_, booked = f.dataAvailableEnvelopeRetryAt.Peek(root)
	require.False(t, booked)
}

// gateWaitSignal closes waiting when the apply under test starts to wait at a busy per-root gate:
// before admission, only that branch of Claim calls Done.
type gateWaitSignal struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *gateWaitSignal) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

// applyWaitingAtTheGate starts an apply while the test holds the gate and returns once it waits
// there, so the test changes the queue only after the apply is blocked.
func applyWaitingAtTheGate(t *testing.T, f *ForkChoiceStore, root common.Hash) <-chan struct{} {
	t.Helper()
	return applyWaitingWithContext(t, t.Context(), f, root)
}

func applyWaitingWithContext(t *testing.T, parent context.Context, f *ForkChoiceStore, root common.Hash) <-chan struct{} {
	t.Helper()
	ctx := &gateWaitSignal{Context: parent, waiting: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		if _, _, _, err := f.applyPendingEnvelope(ctx, root, false); err != nil && !errors.Is(err, ctx.Err()) {
			t.Errorf("waiting for admission: %v", err)
		}
		close(done)
	}()
	awaitSignal(t, ctx.waiting, "the apply waiting at the gate")
	return done
}

func envelopeApplyBusy(f *ForkChoiceStore, root common.Hash) bool {
	a := &f.envelopeApplyAdmissions
	a.mu.Lock()
	defer a.mu.Unlock()
	_, busy := a.inflight[executionPayloadEnvelopeIdentity{beaconBlockRoot: root}]
	return busy
}

func TestBusyEnvelopeKeepsHolderInFlight(t *testing.T) {
	cfg, state, block, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	f, _ := newRetryPendingStore(t, nil)
	f.beaconCfg, f.forkGraph = cfg, dataAvailabilityForkGraph{state: state, block: block}
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	f.engine = engine
	started := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			close(started)
			<-ctx.Done()
			return execution_client.PayloadStatusNone, ctx.Err()
		})
	done := make(chan error, 1)
	go func() { done <- f.OnExecutionPayload(ctx, envelope, false, true) }()
	awaitSignal(t, started, "holder in NewPayload")
	waitCtx, stop := context.WithCancel(t.Context())
	defer stop()
	waiting := applyWaitingWithContext(t, waitCtx, f, root)
	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), envelope, false, true), ErrExecutionPayloadEnvelopeAdmissionBusy)
	require.True(t, f.ExecutionPayloadApplyInFlight(root))
	stop()
	awaitSignal(t, waiting, "canceled waiter")
	cancel()
	require.Error(t, <-done)
	require.False(t, f.ExecutionPayloadApplyInFlight(root))
}

func TestEnvelopeApplyBoundsWaitersAcrossOrigins(t *testing.T) {
	cfg, state, block, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	f, pending := newRetryPendingStore(t, nil)
	f.beaconCfg, f.forkGraph = cfg, dataAvailabilityForkGraph{state: state, block: block}
	f.engine = execution_client.NewMockExecutionEngine(gomock.NewController(t))
	holder, err := f.claimEnvelopeApply(t.Context(), root)
	require.NoError(t, err)
	waiting := applyWaitingAtTheGate(t, f, root)
	defer func() {
		pending.Remove(root)
		f.pendingLocalSelfBuildEnvelopes.Remove(root)
		f.envelopeApplyAdmissions.Finish(holder, false)
		awaitSignal(t, waiting, "the admitted waiter")
		require.False(t, envelopeApplyBusy(f, root))
	}()

	badConsensus := *envelope
	badConsensus.Signature[0] ^= 1
	require.ErrorContains(t, f.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), &badConsensus, false), "invalid builder signature")
	require.ErrorIs(t, f.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, false), ErrExecutionPayloadEnvelopeAdmissionBusy)
	require.False(t, pending.Contains(root))
	preparation, finish, ok := f.TryBeginPayloadPreparation(t.Context(), block.Block.Slot, block.Block.Slot)
	require.True(t, ok)
	defer finish()
	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), envelope, false, true), ErrExecutionPayloadEnvelopeAdmissionBusy)
	require.Len(t, f.PendingEnvelopeRetryWake(), 1)
	require.NoError(t, preparation.Err(), "a parked copy must not interrupt preparation")
	queued, ok := pending.Peek(root)
	require.True(t, ok)
	require.Same(t, envelope, queued)
	bad := *envelope
	bad.Signature[0] ^= 1
	require.ErrorIs(t, f.OnExecutionPayload(t.Context(), &bad, false, true), ErrInvalidExecutionPayloadEnvelope)
	queued, _ = pending.Peek(root)
	require.Same(t, envelope, queued, "a bad signature cannot displace a valid copy")
	require.ErrorIs(t, f.ApplyLocalSelfBuildEnvelope(t.Context(), envelope), ErrExecutionPayloadEnvelopeAdmissionBusy)
	require.NoError(t, preparation.Err(), "a parked local copy must not interrupt preparation")
	local, ok := f.pendingLocalSelfBuildEnvelopes.Peek(root)
	require.True(t, ok)
	require.Same(t, envelope, local)
	other, err := f.claimEnvelopeApply(t.Context(), common.Hash{1})
	require.NoError(t, err)
	f.envelopeApplyAdmissions.Finish(other, false)
}

func TestEnvelopeApplyInterruptedWhileWaiting(t *testing.T) {
	cfg, state, block, envelope := validAdmissionCancellationFixture(t)
	synctest.Test(t, func(t *testing.T) {
		f, pending := newRetryPendingStore(t, nil)
		f.beaconCfg, f.forkGraph = cfg, dataAvailabilityForkGraph{state: state, block: block}
		f.engine = execution_client.NewMockExecutionEngine(gomock.NewController(t))
		root := envelope.Message.BeaconBlockRoot
		holder, err := f.claimEnvelopeApply(t.Context(), root)
		require.NoError(t, err)
		defer f.envelopeApplyAdmissions.Finish(holder, false)

		for _, tc := range []struct {
			apply       func(context.Context) error
			park, local bool
		}{
			{func(ctx context.Context) error { return f.OnExecutionPayload(ctx, envelope, false, true) }, true, false},
			{func(ctx context.Context) error { return f.ApplyLocalSelfBuildEnvelope(ctx, envelope) }, false, true},
			{func(ctx context.Context) error {
				return f.ValidateExecutionPayloadEnvelopeForConsensus(ctx, envelope, false)
			}, false, false},
		} {
			for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				done := make(chan error, 1)
				go func() { done <- tc.apply(ctx) }()
				synctest.Wait()
				if errors.Is(cause, context.Canceled) {
					cancel()
				}
				err := <-done
				cancel()
				require.ErrorIs(t, err, cause)
				require.ErrorIs(t, err, ErrPayloadValidationInterrupted)
				require.True(t, envelopeApplyBusy(f, root))
				require.Equal(t, tc.park, pending.Remove(root))
				require.Equal(t, tc.local, f.pendingLocalSelfBuildEnvelopes.Remove(root))
			}
		}
	})
}

func TestBusyEnvelopeChecksColumnsBeforeDeferring(t *testing.T) {
	cfg, state, block, envelope := validBlobEnvelopeFixture(t)
	root := envelope.Message.BeaconBlockRoot
	f, pending := newRetryPendingStore(t, nil)
	f.peerDas = nil
	f.beaconCfg, f.forkGraph = cfg, dataAvailabilityForkGraph{state: state, block: block}
	holder, err := f.claimEnvelopeApply(t.Context(), root)
	require.NoError(t, err)
	waiting := applyWaitingAtTheGate(t, f, root)
	err = f.OnExecutionPayload(t.Context(), envelope, true, true)
	parked := pending.Remove(root)
	f.envelopeApplyAdmissions.Finish(holder, false)
	awaitSignal(t, waiting, "the admitted waiter")
	require.ErrorIs(t, err, ErrEIP7594ColumnDataNotAvailable)
	require.True(t, parked)
}

func TestPersistedEnvelopeOnlySkipsAdmissionForDuplicateImport(t *testing.T) {
	cfg, state, block, envelope := validAdmissionCancellationFixture(t)
	root := envelope.Message.BeaconBlockRoot
	f, _ := newRetryPendingStore(t, nil)
	f.beaconCfg, f.forkGraph = cfg, &persistedEnvelopeForkGraph{dataAvailabilityForkGraph: dataAvailabilityForkGraph{block: block, state: state}, hasEnvelope: true}
	holder, err := f.claimEnvelopeApply(t.Context(), root)
	require.NoError(t, err)
	// A stored duplicate is a no-op, but consensus still needs an EL verdict.
	f.engine = execution_client.NewMockExecutionEngine(gomock.NewController(t))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	signal := &gateWaitSignal{Context: ctx, waiting: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- f.OnExecutionPayload(signal, envelope, false, true) }()
	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrIgnore)
	case <-signal.waiting:
		t.Fatal("stored duplicate waited for admission")
	}
	go func() { _, err := f.applyLocalSelfBuildEnvelope(signal, envelope, queueMissingEnvelope); done <- err }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-signal.waiting:
		t.Fatal("stored local duplicate waited for admission")
	}
	waiting := applyWaitingAtTheGate(t, f, root)
	defer func() {
		f.envelopeApplyAdmissions.Finish(holder, false)
		awaitSignal(t, waiting, "the admitted waiter")
	}()
	require.ErrorIs(t, f.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, false), ErrExecutionPayloadEnvelopeAdmissionBusy)
	f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: block.Block.Slot/cfg.SlotsPerEpoch + 1})
	require.ErrorIs(t, f.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, false), errBeforeFinalizedSlot)
}

func TestBusyPendingEnvelopeKeepsProbeInterval(t *testing.T) {
	root := common.Hash{1}
	peer := das_mock.NewMockPeerDas(gomock.NewController(t))
	peer.EXPECT().IsDataAvailable(uint64(7), root).Return(true, nil)
	f, pending := newRetryPendingStore(t, peer)
	pending.Add(root, validIngressEnvelope(&clparams.MainnetBeaconConfig, root))
	holder, err := f.claimEnvelopeApply(t.Context(), root)
	require.NoError(t, err)
	waiting := applyWaitingAtTheGate(t, f, root)
	next := f.RetryPendingExecutionPayloadEnvelope(t.Context(), root)
	booking, ok := f.dataAvailableEnvelopeRetryAt.Peek(root)
	pending.Remove(root)
	f.envelopeApplyAdmissions.Finish(holder, false)
	awaitSignal(t, waiting, "the admitted waiter")
	require.True(t, ok)
	require.False(t, booking.attempt)
	require.Equal(t, booking.at, next)
	require.WithinDuration(t, time.Now(), next, missingEnvelopeDataProbeInterval)
}

func TestCanceledPendingEnvelopeWaiterKeepsCopyAndReleasesWaiterSlot(t *testing.T) {
	f, pending := newRetryPendingStore(t, nil)
	root := common.Hash{1}
	pending.Add(root, validIngressEnvelope(&clparams.MainnetBeaconConfig, root))
	holder, err := f.claimEnvelopeApply(t.Context(), root)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := applyWaitingWithContext(t, ctx, f, root)
	cancel()
	awaitSignal(t, done, "the canceled waiter")
	require.True(t, pending.Contains(root))
	next := applyWaitingAtTheGate(t, f, root)
	pending.Remove(root)
	f.envelopeApplyAdmissions.Finish(holder, false)
	awaitSignal(t, next, "the replacement waiter")
	require.False(t, envelopeApplyBusy(f, root))
}

// Every caller of applyPendingEnvelope, block import included, holds the per-root gate.
func TestApplyPendingEnvelopeHoldsThePerRootGate(t *testing.T) {
	root := common.HexToHash("0x1")
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().IsDataAvailable(uint64(7), root).Return(true, nil).AnyTimes()
	f, pending := newRetryPendingStore(t, peerDas)
	release := make(chan struct{})
	f.forkGraph = retryPendingForkGraph{block: f.forkGraph.(retryPendingForkGraph).block, gate: release}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root}}
	pending.Add(root, envelope)

	done := make(chan struct{})
	go func() {
		if _, _, _, err := f.applyPendingEnvelope(t.Context(), root, false); err != nil {
			t.Errorf("applying pending envelope: %v", err)
		}
		close(done)
	}()
	require.Eventually(t, func() bool {
		return envelopeApplyBusy(f, root)
	}, 5*time.Second, time.Millisecond)
	close(release)
	awaitSignal(t, done, "the waiting apply")
	busy := envelopeApplyBusy(f, root)
	require.False(t, busy)
}

type countingForkGraph struct {
	retryPendingForkGraph
	hasEnvelopeCalls *atomic.Int32
}

func (g countingForkGraph) HasEnvelope(root common.Hash) bool {
	g.hasEnvelopeCalls.Add(1)
	return g.retryPendingForkGraph.HasEnvelope(root)
}

// A waiter admitted after the holder settled the same parked copy must not apply it again.
func TestApplyPendingEnvelopeSkipsACopyTheHolderSettled(t *testing.T) {
	root := common.HexToHash("0x1")
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().IsDataAvailable(uint64(7), root).Return(true, nil).AnyTimes()
	f, pending := newRetryPendingStore(t, peerDas)
	calls := &atomic.Int32{}
	opened := make(chan struct{})
	close(opened) // an unexpected apply ends on the persisted path instead of the stub's missing config
	f.forkGraph = countingForkGraph{retryPendingForkGraph: retryPendingForkGraph{block: f.forkGraph.(retryPendingForkGraph).block, gate: opened}, hasEnvelopeCalls: calls}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root}}
	pending.Add(root, envelope)

	holder, err := f.claimEnvelopeApply(t.Context(), root)
	require.NoError(t, err)
	done := applyWaitingAtTheGate(t, f, root)
	pending.Remove(root) // the holder settled the copy
	f.envelopeApplyAdmissions.Finish(holder, false)
	awaitSignal(t, done, "the waiting apply")

	require.Zero(t, calls.Load(), "the waiter must return without touching the envelope")
}

// A waiter whose copy was replaced while it waited applies the newer parked copy instead of
// leaving it for the next external trigger.
func TestApplyPendingEnvelopeAppliesANewerParkedCopy(t *testing.T) {
	root := common.HexToHash("0x1")
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().IsDataAvailable(uint64(7), root).Return(true, nil).AnyTimes()
	f, pending := newRetryPendingStore(t, peerDas)
	calls := &atomic.Int32{}
	opened := make(chan struct{})
	close(opened) // the apply ends on the persisted path instead of the stub's missing config
	f.forkGraph = countingForkGraph{retryPendingForkGraph: retryPendingForkGraph{block: f.forkGraph.(retryPendingForkGraph).block, gate: opened}, hasEnvelopeCalls: calls}
	older := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root}}
	newer := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root, BuilderIndex: 1}}
	pending.Add(root, older)

	holder, err := f.claimEnvelopeApply(t.Context(), root)
	require.NoError(t, err)
	done := applyWaitingAtTheGate(t, f, root)
	pending.Add(root, newer) // the holder parked a newer copy
	f.envelopeApplyAdmissions.Finish(holder, false)
	awaitSignal(t, done, "the waiting apply")

	require.NotZero(t, calls.Load(), "the waiter must apply the newer parked copy")
	require.False(t, pending.Contains(root), "the newer copy left the queue")
}

// The admitted apply picks the queue itself: a waiter whose self-built copy the holder settled
// applies the gossip copy parked meanwhile.
func TestApplyPendingEnvelopePicksTheQueueOnceAdmitted(t *testing.T) {
	root := common.HexToHash("0x1")
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().IsDataAvailable(uint64(7), root).Return(true, nil).AnyTimes()
	f, pending := newRetryPendingStore(t, peerDas)
	opened := make(chan struct{})
	close(opened) // the apply ends on the persisted path instead of the stub's missing config
	f.forkGraph = retryPendingForkGraph{block: f.forkGraph.(retryPendingForkGraph).block, gate: opened}
	f.pendingLocalSelfBuildEnvelopes.Add(root, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root}})

	holder, err := f.claimEnvelopeApply(t.Context(), root)
	require.NoError(t, err)
	done := applyWaitingAtTheGate(t, f, root)
	f.pendingLocalSelfBuildEnvelopes.Remove(root) // the holder settled the self-built copy
	pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root, BuilderIndex: 1}})
	f.envelopeApplyAdmissions.Finish(holder, false)
	awaitSignal(t, done, "the waiting apply")

	require.False(t, pending.Contains(root), "the gossip copy was applied")
}

// Callers that respect the booking, each with a column probe longer than the probe interval, overtake each
// other's probe booking before their probes end. The caller that saw the columns must still attempt.
func TestRetryPendingExecutionPayloadEnvelopeSlowProbesDoNotStarveTheAttempt(t *testing.T) {
	const (
		slowProbe    = 2 * missingEnvelopeDataProbeInterval
		pollInterval = 200 * time.Millisecond
		proposalPoll = 100 * time.Millisecond
	)
	synctest.Test(t, func(t *testing.T) {
		root := common.HexToHash("0x1")
		peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
		peerDas.EXPECT().IsDataAvailable(uint64(7), root).DoAndReturn(func(uint64, common.Hash) (bool, error) {
			time.Sleep(slowProbe)
			return true, nil
		}).AnyTimes()
		f, pending := newRetryPendingStore(t, peerDas)
		var attempts atomic.Int32
		opened := make(chan struct{})
		close(opened) // the apply ends on the persisted path instead of the stub's missing config
		f.forkGraph = retryPendingForkGraph{block: f.forkGraph.(retryPendingForkGraph).block, gate: opened, attempts: &attempts}
		pending.Add(root, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root}})
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		var wg sync.WaitGroup
		wg.Go(func() {
			for ctx.Err() == nil && pending.Contains(root) {
				next := f.RetryPendingExecutionPayloadEnvelope(ctx, root)
				select {
				case <-ctx.Done():
				case <-time.After(min(time.Until(next), proposalPoll)):
				}
			}
		})
		wg.Go(func() {
			ticker := time.NewTicker(pollInterval)
			defer ticker.Stop()
			for ctx.Err() == nil && pending.Contains(root) {
				select {
				case <-ctx.Done():
				case <-ticker.C:
					f.RetryDataAvailablePendingExecutionPayloadEnvelopes(ctx, 0)
				}
			}
		})
		wg.Wait()

		require.NotZero(t, attempts.Load(), "the envelope must be attempted while its columns stay available")
	})
}

func TestPendingReplacementSurvivesEarlierRetry(t *testing.T) {
	f, _ := newRetryPendingStore(t, nil)
	root := common.Hash{1}
	old, replacement := new(cltypes.SignedExecutionPayloadEnvelope), new(cltypes.SignedExecutionPayloadEnvelope)
	for _, local := range []bool{false, true} {
		// The LRU invokes the callback before Add or Remove returns. Check both
		// writers use the same lock without relying on a particular scheduling order.
		evictions := 0
		queue, err := lru.NewWithEvict[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](1, func(common.Hash, *cltypes.SignedExecutionPayloadEnvelope) {
			evictions++
			if f.pendingEnvelopeMu.TryLock() {
				f.pendingEnvelopeMu.Unlock()
				t.Error("pending writer did not hold the replacement lock")
			}
		})
		require.NoError(t, err)
		add := f.addPendingEnvelope
		if local {
			f.pendingLocalSelfBuildEnvelopes = queue
			add = f.addPendingLocalEnvelope
		} else {
			f.pendingEnvelopes = queue
		}
		add(common.Hash{2}, old)
		add(root, old)
		require.Equal(t, 1, evictions)
		f.removePendingEnvelope(root, old, local)
		require.Equal(t, 2, evictions)
		add(root, replacement)
		f.removePendingEnvelope(root, old, local)
		current, fromLocal, ok := f.parkedEnvelope(root)
		require.True(t, ok)
		require.Equal(t, local, fromLocal)
		require.Same(t, replacement, current)
		f.removePendingEnvelope(root, replacement, local)
		require.Equal(t, 3, evictions)
	}
}

func TestEnvelopeFinalizedDuringAdmissionSkipsEL(t *testing.T) {
	for _, importing := range []bool{false, true} {
		cfg, state, block, envelope := validAdmissionCancellationFixture(t)
		synctest.Test(t, func(t *testing.T) {
			f, _ := newRetryPendingStore(t, nil)
			f.beaconCfg, f.forkGraph = cfg, dataAvailabilityForkGraph{state: state, block: block}
			engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
			f.engine = engine
			engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusValidated, nil).Times(0)
			holder, err := f.claimEnvelopeApply(t.Context(), envelope.Message.BeaconBlockRoot)
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() {
				if importing {
					done <- f.ImportConsensusEnvelope(t.Context(), envelope, time.Now())
					return
				}
				done <- f.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, false)
			}()
			synctest.Wait()
			// Only a queued retry may still store the envelope of the checkpoint block.
			f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: block.Block.Slot/cfg.SlotsPerEpoch + 1, Root: envelope.Message.BeaconBlockRoot})
			f.envelopeApplyAdmissions.Finish(holder, false)
			require.ErrorIs(t, <-done, errBeforeFinalizedSlot)
			require.False(t, f.ExecutionPayloadReceivedBefore(envelope.Message.BeaconBlockRoot, time.Now().Add(time.Second)))
			require.Zero(t, state.PeekPreviousStateRoot(), "finalized envelope must not enter the state transition")
		})
	}
}

func TestEnvelopeFinalizedDuringELWaitSkipsEL(t *testing.T) {
	for _, mode := range []string{"validate", "import", "direct", "retry", "retry of the finalized root", "local retry"} {
		cfg, state, block, envelope := validAdmissionCancellationFixture(t)
		root := envelope.Message.BeaconBlockRoot
		synctest.Test(t, func(t *testing.T) {
			f, pending := newRetryPendingStore(t, nil)
			f.beaconCfg, f.forkGraph = cfg, dataAvailabilityForkGraph{state: state, block: block}
			engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
			f.engine = engine
			engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
			f.payloadValidationOnce.Do(func() { f.payloadValidationAdmission = make(chan struct{}, 1) })
			f.payloadValidationAdmission <- struct{}{}
			finalizedEpoch := block.Block.Slot/cfg.SlotsPerEpoch + 1
			done := make(chan error, 1)
			go func() {
				defer close(done)
				switch mode {
				case "direct":
					done <- f.OnExecutionPayloadAt(t.Context(), envelope, true, true, time.Now())
				case "local retry":
					f.addPendingLocalEnvelope(root, envelope)
					f.ProcessPendingExecutionPayloadEnvelope(t.Context(), root, true)
				case "retry of the finalized root":
					f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: finalizedEpoch, Root: root})
					finalizedEpoch++
					fallthrough
				case "retry":
					f.addPendingEnvelope(root, envelope)
					f.ProcessPendingExecutionPayloadEnvelope(t.Context(), root, true)
				case "import":
					done <- f.ImportConsensusEnvelope(t.Context(), envelope, time.Now())
				default:
					done <- f.ValidateExecutionPayloadEnvelopeForConsensus(t.Context(), envelope, false)
				}
			}()
			synctest.Wait()
			f.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: finalizedEpoch})
			<-f.payloadValidationAdmission
			err := <-done
			if mode == "validate" || mode == "import" || mode == "direct" {
				require.ErrorIs(t, err, errBeforeFinalizedSlot)
			}
			require.False(t, pending.Contains(root), "a finalized envelope must leave the pending queue")
			require.False(t, f.pendingLocalSelfBuildEnvelopes.Contains(root))
		})
	}
}

func TestDirectEnvelopeAfterFinality(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		checkpoint, validate bool
	}{
		{name: "stale", validate: true},
		{name: "checkpoint", validate: true, checkpoint: true},
		{name: "historical storage"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, state, block, env := validAdmissionCancellationFixture(t)
			f, _ := newRetryPendingStore(t, nil)
			dumpErr := errors.New("reached storage")
			f.beaconCfg = cfg
			f.forkGraph = dumpFailingForkGraph{dataAvailabilityForkGraph{state: state, block: block}, dumpErr}
			checkpoint := solid.Checkpoint{Epoch: block.Block.Slot/cfg.SlotsPerEpoch + 1}
			if tc.checkpoint {
				checkpoint.Root = env.Message.BeaconBlockRoot
			}
			f.finalizedCheckpoint.Store(checkpoint)
			err := f.OnExecutionPayloadAt(t.Context(), env, false, tc.validate, time.Now())
			if tc.validate && !tc.checkpoint {
				require.ErrorIs(t, err, errBeforeFinalizedSlot)
				require.Zero(t, state.PeekPreviousStateRoot())
			} else {
				require.ErrorIs(t, err, dumpErr)
			}
		})
	}
}

func TestPendingEnvelopeRetryAfterFinality(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		local, checkpointBlock bool
	}{
		{name: "older block"},
		{name: "checkpoint block", checkpointBlock: true},
		{name: "local older block", local: true},
		{name: "local checkpoint block", local: true, checkpointBlock: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, state, block, envelope := validAdmissionCancellationFixture(t)
			root := envelope.Message.BeaconBlockRoot
			f, pending := newRetryPendingStore(t, nil)
			f.beaconCfg, f.forkGraph = cfg, verdictRecordingForkGraph{dataAvailabilityForkGraph{state: state, block: block}}
			engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
			f.engine = engine
			checkpoint := solid.Checkpoint{Epoch: block.Block.Slot/cfg.SlotsPerEpoch + 1, Root: common.Hash{0xaa}}
			calls := 0
			if tc.checkpointBlock {
				checkpoint.Root, calls = root, 1
			}
			engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(execution_client.PayloadStatusNone, errors.New("no answer")).Times(calls)
			f.finalizedCheckpoint.Store(checkpoint)
			if tc.local {
				f.addPendingLocalEnvelope(root, envelope)
				pending = f.pendingLocalSelfBuildEnvelopes
			} else {
				f.addPendingEnvelope(root, envelope)
			}

			f.ProcessPendingExecutionPayloadEnvelope(t.Context(), root, true)

			if !tc.checkpointBlock {
				require.False(t, pending.Contains(root))
			}
			require.Equal(t, tc.checkpointBlock, state.PeekPreviousStateRoot() != common.Hash{}, "only an undecided payload may enter the state transition")
		})
	}
}

func TestOnBlockWakesBusyPendingEnvelope(t *testing.T) {
	f, _, block := prepareEmbeddedPtcVoteBlock(t, 0, nil, nil, false, nil)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	holder, err := f.claimEnvelopeApply(t.Context(), root)
	require.NoError(t, err)
	waiting := applyWaitingAtTheGate(t, f, root)
	defer func() {
		f.pendingEnvelopes.Remove(root)
		f.envelopeApplyAdmissions.Finish(holder, false)
		awaitSignal(t, waiting, "the admitted waiter")
	}()
	f.addPendingEnvelope(root, new(cltypes.SignedExecutionPayloadEnvelope))
	wake := f.PendingEnvelopeRetryWake()
	require.Empty(t, wake)
	require.NoError(t, f.OnBlock(t.Context(), block, false, false, false))
	require.Len(t, wake, 1)
	require.True(t, f.pendingEnvelopes.Contains(root))
}

func TestEnvelopeCustodyReadErrorParksCopy(t *testing.T) {
	for name, busy := range map[string]bool{"admitted": false, "busy": true} {
		t.Run(name, func(t *testing.T) {
			cfg, state, block, envelope := validBlobEnvelopeFixture(t)
			root := envelope.Message.BeaconBlockRoot
			peer := das_mock.NewMockPeerDas(gomock.NewController(t))
			f, pending := newRetryPendingStore(t, peer)
			f.beaconCfg, f.forkGraph = cfg, dataAvailabilityForkGraph{state: state, block: block}
			if busy {
				holder, err := f.claimEnvelopeApply(t.Context(), root)
				require.NoError(t, err)
				waiting := applyWaitingAtTheGate(t, f, root)
				defer func() {
					pending.Remove(root)
					f.envelopeApplyAdmissions.Finish(holder, false)
					awaitSignal(t, waiting, "the admitted waiter")
				}()
			}
			readErr := errors.New("temporary custody read error")
			peer.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(false, readErr)
			wake := f.PendingEnvelopeRetryWake()
			require.ErrorIs(t, f.OnExecutionPayload(t.Context(), envelope, true, true), readErr)
			queued, ok := pending.Peek(root)
			require.True(t, ok)
			require.Same(t, envelope, queued)
			require.Len(t, wake, 1)
		})
	}
}

func TestBusyEnvelopeDoesNotParkSettledRoots(t *testing.T) {
	root := common.Hash{1}
	envelope := validIngressEnvelope(&clparams.MainnetBeaconConfig, root)
	for _, rejected := range []bool{false, true} {
		f, pending := newRetryPendingStore(t, nil)
		f.forkGraph = payloadVoteForkGraph{hasEnvelope: !rejected, rejectedEnvelopes: map[common.Hash]bool{root: rejected}}
		err := f.deferEnvelopeApplyLocked(envelope, ErrExecutionPayloadEnvelopeAdmissionBusy, f.addPendingEnvelope)
		if rejected {
			require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
		} else {
			require.NoError(t, err)
		}
		require.False(t, pending.Contains(root))
		require.Empty(t, f.PendingEnvelopeRetryWake())
	}
}
