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

package network

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das/mock_services"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	blobstoragemock "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
)

func TestBlobHistoryDownloaderProcessesFirstUnfrozenSlot(t *testing.T) {
	const firstUnfrozenSlot = uint64(100)
	wantErr := errors.New("first unfrozen slot visited")
	reader := &boundaryBlockReader{err: wantErr}
	downloader := newBoundaryDownloader(t, firstUnfrozenSlot, firstUnfrozenSlot, firstUnfrozenSlot, reader)

	require.ErrorIs(t, downloader.downloadOnce(false), wantErr)
	require.Equal(t, []uint64{firstUnfrozenSlot}, reader.slots)
}

func TestBlobHistoryDownloaderBatchStopsAtFrozenBoundary(t *testing.T) {
	const firstUnfrozenSlot = uint64(100)
	reader := &boundaryBlockReader{}
	downloader := newBoundaryDownloader(t, firstUnfrozenSlot+1, firstUnfrozenSlot, 0, reader)

	require.NoError(t, downloader.downloadOnce(false))
	require.Equal(t, []uint64{firstUnfrozenSlot + 1, firstUnfrozenSlot}, reader.slots)
}

func TestBlobHistoryDownloaderRefreshesFrozenBoundaryBetweenBatches(t *testing.T) {
	snapshot := &boundaryMutableSnapshot{}
	reader := &boundaryBlockReader{onRead: func(slot uint64) {
		if slot == 13 {
			snapshot.frozen.Store(13)
		}
	}}
	downloader := newBoundaryDownloader(t, 20, 0, 0, reader)
	downloader.sn = snapshot

	require.NoError(t, downloader.downloadOnce(false))
	require.Equal(t, []uint64{20, 19, 18, 17, 16, 15, 14, 13}, reader.slots)
}

func TestBlobHistoryDownloaderRefreshesFrozenBoundaryAfterRetry(t *testing.T) {
	snapshot := &boundaryMutableSnapshot{}
	reader := &boundaryBlockReader{onRead: func(slot uint64) {
		if slot == 1 {
			snapshot.frozen.Store(15)
		}
	}}
	downloader := newBoundaryDownloader(t, 20, 0, 0, reader)
	downloader.sn = snapshot
	downloader.addRetrySlot(1)
	notified := false
	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(completed bool) { notified = completed }))

	require.NoError(t, downloader.downloadOnce(false))
	require.Equal(t, []uint64{1, 20, 19, 18, 17, 16, 15}, reader.slots)
	require.Empty(t, downloader.retryRanges)
	require.True(t, downloader.backfillCompleted.Load())
	require.True(t, notified)
}

func TestBlobHistoryDownloaderBoundedArchiveStopsAtFloor(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	cfg.MinEpochsForBlobSidecarsRequests = 1
	const head = uint64(100)
	serveFloor := cfg.BlobSidecarServeRangeStartSlot(head)
	require.Equal(t, uint64(64), serveFloor)

	for _, tc := range []struct {
		name      string
		fromSlot  uint64
		wantFloor uint64
	}{
		{name: "full archive", fromSlot: 0, wantFloor: 0},
		{name: "from slot below the serving window", fromSlot: 50, wantFloor: 50},
		{name: "from slot inside the serving window keeps the window", fromSlot: 90, wantFloor: serveFloor},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := &boundaryBlockReader{}
			downloader := newBoundaryDownloader(t, head, 0, 0, reader)
			downloader.beaconCfg = &cfg
			downloader.archiveFromSlot = tc.fromSlot

			require.NoError(t, downloader.downloadOnce(false))
			require.NotEmpty(t, reader.slots)
			require.Equal(t, head, reader.slots[0])
			require.Equal(t, tc.wantFloor, slices.Min(reader.slots))
			require.True(t, downloader.backfillCompleted.Load())
		})
	}
}

func TestBlobHistoryDownloaderBackfillsOneWindow(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	cfg.MinEpochsForBlobSidecarsRequests = 1
	const head = uint64(100)
	serveFloor := cfg.BlobSidecarServeRangeStartSlot(head)
	require.Equal(t, uint64(64), serveFloor)

	reader := &boundaryBlockReader{}
	downloader := newBoundaryDownloader(t, head, 0, 0, reader)
	downloader.beaconCfg = &cfg
	downloader.archiveBlobs = false
	downloader.immediateBlobsBackfilling = true

	require.NoError(t, downloader.downloadOnce(false))
	require.NotEmpty(t, reader.slots)
	require.Equal(t, head, reader.slots[0])
	require.Equal(t, serveFloor, slices.Min(reader.slots))
}

func TestBlobHistoryDownloaderRunsWithSinglePeer(t *testing.T) {
	const slot = uint64(100)
	wantErr := errors.New("single peer admitted")
	reader := &boundaryBlockReader{err: wantErr}
	downloader := newBoundaryDownloader(t, slot, 0, slot, reader)
	downloader.rpc = boundaryPeerCounter(1)

	require.ErrorIs(t, downloader.downloadOnce(false), wantErr)
}

func TestBlobHistoryDownloaderWaitsWithoutPeers(t *testing.T) {
	reader := &boundaryBlockReader{}
	downloader := newBoundaryDownloader(t, 100, 0, 100, reader)
	downloader.rpc = boundaryPeerCounter(0)

	require.NoError(t, downloader.downloadOnce(false))
	require.Empty(t, reader.slots)
}

func TestBlobHistoryDownloaderStopsWhenPeersDisappear(t *testing.T) {
	ctrl := gomock.NewController(t)
	blobStorage := blobstoragemock.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), nil).AnyTimes()
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	block.Block.Slot = 20
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	reader := &boundaryBlockReader{block: block}
	downloader := newBoundaryDownloader(t, 20, 0, 0, reader)
	peers := &boundarySequencePeerCounter{counts: []uint64{1, 0}}
	downloader.rpc = peers
	downloader.blobStorage = blobStorage
	notified := false
	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(completed bool) { notified = completed }))

	require.NoError(t, downloader.downloadOnce(false))
	wantSlots := make([]uint64, 0, 21)
	for slot := uint64(20); ; slot-- {
		wantSlots = append(wantSlots, slot)
		if slot == 0 {
			break
		}
	}
	require.Equal(t, wantSlots, reader.slots)
	require.Zero(t, peers.requests)
	require.False(t, notified)
	require.Zero(t, downloader.nextBackfillTargetSlot)
}

func TestBlobHistoryDownloaderNewRetryRevokesPriorCompletionBeforeCancellationReturn(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx, cancel := context.WithCancel(t.Context())
	blobStorage := blobstoragemock.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), nil).AnyTimes()
	peerDas := mock_services.NewMockPeerDas(ctrl)
	peerDas.EXPECT().DownloadColumnsAndRecoverBlobs(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, []cltypes.ColumnSyncableSignedBlock) error {
			cancel()
			return context.Canceled
		},
	)

	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.FuluVersion)
	block.Block.Slot = 20
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	downloader := newBoundaryDownloader(t, block.GetSlot(), 0, block.GetSlot(), &boundaryBlockReader{block: block})
	downloader.ctx = ctx
	downloader.blobStorage = blobStorage
	downloader.peerDasGetter = staticPeerDasGetter{pd: peerDas}
	downloader.backfillCompleted.Store(true)
	var downstreamComplete atomic.Bool
	var transitions []bool
	downstreamComplete.Store(true)
	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(completed bool) {
		downstreamComplete.Store(completed)
		transitions = append(transitions, completed)
	}))

	require.NoError(t, downloader.downloadOnce(false))
	require.NotEmpty(t, downloader.retryRanges)
	require.False(t, downloader.backfillCompleted.Load())
	require.False(t, downstreamComplete.Load())
	require.Equal(t, []bool{true, false}, transitions)
	downloader.addRetrySlot(block.GetSlot())
	require.Equal(t, []bool{true, false}, transitions, "duplicate retry emitted another false transition")
}

func TestBlobHistoryDownloaderCompletionCallbackCanReplaceItself(t *testing.T) {
	downloader := &BlobHistoryDownloader{}
	done := make(chan struct{})
	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(bool) {
		downloader.SetNotifyBlobBackfilled(nil)
		close(done)
	}))

	go downloader.setBackfillCompleted(true)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("completion callback ran while the callback lock was held")
	}
}

func TestBlobHistoryDownloaderLateCompletionCallbackReceivesCurrentState(t *testing.T) {
	downloader := &BlobHistoryDownloader{}
	downloader.setBackfillCompleted(true)
	var completed atomic.Bool
	var notifications atomic.Int32

	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(value bool) {
		completed.Store(value)
		notifications.Add(1)
	}))

	require.True(t, completed.Load())
	require.Equal(t, int32(1), notifications.Load())
}

func TestBlobHistoryDownloaderCompletionCallbackCanReregisterItself(t *testing.T) {
	downloader := &BlobHistoryDownloader{}
	downloader.setBackfillCompleted(true)
	done := make(chan struct{})
	var callback *BlobBackfilledNotifier
	callback = NewBlobBackfilledNotifier(func(bool) { downloader.SetNotifyBlobBackfilled(callback) })

	go func() {
		downloader.SetNotifyBlobBackfilled(callback)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("completion callback re-registration did not finish")
	}
}

func TestBlobHistoryDownloaderLateCompletionReplayPreservesNewerTransition(t *testing.T) {
	downloader := &BlobHistoryDownloader{}
	downloader.setBackfillCompleted(true)
	started := make(chan struct{})
	release := make(chan struct{})
	values := make(chan bool, 2)
	done := make(chan struct{})

	go func() {
		downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(completed bool) {
			values <- completed
			if completed {
				close(started)
				<-release
			}
		}))
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("completion replay did not start")
	}
	downloader.setBackfillCompleted(false)
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("completion replay did not finish")
	}

	require.Equal(t, true, <-values)
	require.Equal(t, false, <-values)
}

func TestBlobHistoryDownloaderReplacementReceivesTransitionQueuedDuringReplay(t *testing.T) {
	downloader := &BlobHistoryDownloader{}
	downloader.setBackfillCompleted(true)
	done := make(chan bool, 1)

	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(completed bool) {
		if !completed {
			return
		}
		downloader.setBackfillCompleted(false)
		downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(value bool) { done <- value }))
	}))

	select {
	case completed := <-done:
		require.False(t, completed)
	case <-time.After(time.Second):
		t.Fatal("replacement callback did not receive the queued transition")
	}
}

func TestBlobHistoryDownloaderReplacementReceivesCurrentStateDuringReplay(t *testing.T) {
	downloader := &BlobHistoryDownloader{}
	downloader.setBackfillCompleted(true)
	started := make(chan struct{})
	release := make(chan struct{})
	replacementValues := make(chan bool, 1)

	go downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(bool) {
		close(started)
		<-release
	}))
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("initial replay did not start")
	}
	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(value bool) { replacementValues <- value }))
	close(release)

	select {
	case value := <-replacementValues:
		require.True(t, value)
	case <-time.After(time.Second):
		t.Fatal("replacement callback did not receive current state")
	}
}

func TestBlobHistoryDownloaderRetryRechecksPeersBeforeDenebRequest(t *testing.T) {
	ctrl := gomock.NewController(t)
	blobStorage := blobstoragemock.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), nil).AnyTimes()
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	block.Block.Slot = 20
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	ctx, cancel := context.WithCancel(t.Context())
	downloader := newBoundaryDownloader(t, block.GetSlot(), 0, block.GetSlot(), &boundaryBlockReader{block: block})
	downloader.ctx = ctx
	peers := &boundarySequencePeerCounter{counts: []uint64{1, 0}, onRequest: cancel}
	downloader.rpc = peers
	downloader.blobStorage = blobStorage
	downloader.addRetrySlot(block.GetSlot())

	require.NoError(t, downloader.downloadOnce(false))
	require.GreaterOrEqual(t, peers.calls, 2)
	require.Zero(t, peers.requests)
	require.Equal(t, []blobRetryRange{{start: block.GetSlot(), end: block.GetSlot(), cursor: block.GetSlot()}}, downloader.retryRanges)
}

func TestBlobHistoryDownloaderRechecksPeersBeforeFuluRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		blobStorage := blobstoragemock.NewMockBlobStorage(ctrl)
		blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(1), nil).AnyTimes()
		peerDas := mock_services.NewMockPeerDas(ctrl)
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.FuluVersion)
		block.Block.Slot = 20
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
		downloader := newBoundaryDownloader(t, block.GetSlot(), 0, block.GetSlot(), &boundaryBlockReader{block: block})
		peers := &boundarySequencePeerCounter{counts: []uint64{1, 1, 0}}
		downloader.rpc = peers
		downloader.blobStorage = blobStorage
		downloader.peerDasGetter = staticPeerDasGetter{pd: peerDas}
		downloader.columnBackfillTimeout = time.Second

		require.NoError(t, downloader.downloadOnce(false))
		require.GreaterOrEqual(t, peers.calls, 3)
		require.Equal(t, []blobRetryRange{{start: block.GetSlot(), end: block.GetSlot(), cursor: block.GetSlot()}}, downloader.retryRanges)
	})
}

func TestBlobHistoryDownloaderLocalOnlyPassChecksPeersOnce(t *testing.T) {
	reader := &boundaryBlockReader{}
	downloader := newBoundaryDownloader(t, blocksBatchSize*2+1, 0, 1, reader)
	peers := &boundarySequencePeerCounter{counts: []uint64{1}}
	downloader.rpc = peers

	require.NoError(t, downloader.downloadOnce(false))
	require.Equal(t, 1, peers.calls)
}

func TestBlobHistoryDownloaderUnsyncedWaitObservesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{})
	downloader := newBoundaryDownloader(t, 20, 0, 0, &boundaryBlockReader{err: errors.New("retry ran while unsynced")})
	downloader.ctx = ctx
	downloader.addRetrySlot(20)
	downloader.syncedChecker = boundarySyncedCheckerFunc(func() bool {
		select {
		case <-entered:
		default:
			close(entered)
		}
		return false
	})
	done := make(chan error, 1)
	go func() { done <- downloader.downloadOnce(false) }()

	select {
	case <-entered:
		cancel()
		require.NoError(t, <-done)
	case err := <-done:
		require.Failf(t, "retry bypassed sync gate", "download exited before sync gate: %v", err)
	}
}

func TestBlobHistoryDownloaderKeepsRetryTargetAtDenebStart(t *testing.T) {
	const denebStart = uint64(100)
	downloader := newBoundaryDownloader(t, denebStart+10, 0, denebStart, &boundaryBlockReader{})

	require.NoError(t, downloader.downloadOnce(false))
	require.Equal(t, denebStart, downloader.nextBackfillTargetSlot)
}

func TestBlobHistoryDownloaderSecondCompletedPassScansRecentUnfrozenRange(t *testing.T) {
	const head = uint64(1_000)
	reader := &boundaryBlockReader{block: cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)}
	downloader := newBoundaryDownloader(t, head, 0, 0, reader)

	require.NoError(t, downloader.downloadOnce(false))
	reader.slots = nil
	require.NoError(t, downloader.downloadOnce(false))

	recentFloor := head - clparams.MainnetBeaconConfig.SlotsPerEpoch*2
	require.Equal(t, recentFloor, downloader.nextBackfillTargetSlot)
	require.Equal(t, head-recentFloor+1, uint64(len(reader.slots)))
	require.Equal(t, recentFloor, reader.slots[len(reader.slots)-1])
}

func TestBlobHistoryDownloaderRetryReadFailureDoesNotBlockRecentScan(t *testing.T) {
	const (
		head      = uint64(1_000)
		retrySlot = uint64(1)
	)
	recentFloor := head - clparams.MainnetBeaconConfig.SlotsPerEpoch*2
	reader := &boundaryBlockReader{errors: map[uint64]error{retrySlot: errors.New("retry read failed")}}
	downloader := newBoundaryDownloader(t, head, 0, recentFloor, reader)
	downloader.addRetrySlot(retrySlot)

	for range 2 {
		reader.slots = nil
		require.NoError(t, downloader.downloadOnce(false))
		require.Equal(t, retrySlot, reader.slots[0])
		require.Equal(t, head, reader.slots[1])
		require.Equal(t, recentFloor, reader.slots[len(reader.slots)-1])
		require.Equal(t, []blobRetryRange{{start: retrySlot, end: retrySlot, cursor: retrySlot}}, downloader.retryRanges)
	}
}

func TestBlobHistoryDownloaderCancellationDuringRetryStopsBeforeRecentScan(t *testing.T) {
	const (
		head      = uint64(1_000)
		retrySlot = uint64(1)
	)
	ctx, cancel := context.WithCancel(t.Context())
	reader := &boundaryBlockReader{
		errors: map[uint64]error{retrySlot: context.Canceled},
		onRead: func(slot uint64) {
			if slot == retrySlot {
				cancel()
			}
		},
	}
	recentFloor := head - clparams.MainnetBeaconConfig.SlotsPerEpoch*2
	downloader := newBoundaryDownloader(t, head, 0, recentFloor, reader)
	downloader.ctx = ctx
	downloader.addRetrySlot(retrySlot)
	notified := false
	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(completed bool) { notified = completed }))

	require.NoError(t, downloader.downloadOnce(false))
	require.Equal(t, []uint64{retrySlot}, reader.slots)
	require.Equal(t, []blobRetryRange{{start: retrySlot, end: retrySlot, cursor: retrySlot}}, downloader.retryRanges)
	require.False(t, downloader.backfillCompleted.Load())
	require.False(t, notified)
}

func TestBlobHistoryDownloaderFailedRecoveryContinuesScanWithoutNotifying(t *testing.T) {
	const (
		head   = uint64(100)
		target = uint64(80)
	)
	ctrl := gomock.NewController(t)
	blobStorage := blobstoragemock.NewMockBlobStorage(ctrl)
	failedRecovery := errors.New("recovery failed")
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), nil).AnyTimes()
	peerDas := mock_services.NewMockPeerDas(ctrl)
	peerDas.EXPECT().DownloadColumnsAndRecoverBlobs(gomock.Any(), gomock.Any()).Return(failedRecovery)

	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.FuluVersion)
	block.Block.Slot = head
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	reader := &boundaryBlockReader{blocks: map[uint64]*cltypes.SignedBeaconBlock{head: block}}
	downloader := newBoundaryDownloader(t, head, 0, target, reader)
	downloader.blobStorage = blobStorage
	downloader.peerDasGetter = staticPeerDasGetter{pd: peerDas}
	notified := false
	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(completed bool) { notified = completed }))

	require.NoError(t, downloader.downloadOnce(false))
	require.Equal(t, target, reader.slots[len(reader.slots)-1])
	require.False(t, notified)
	require.False(t, downloader.backfillCompleted.Load())
	require.NotEmpty(t, downloader.retryRanges)
}

func TestBlobHistoryDownloaderNonArchiveSecondPassScansRecentRange(t *testing.T) {
	const head = uint64(1_000)
	reader := &boundaryBlockReader{}
	downloader := newBoundaryDownloader(t, head, 0, 0, reader)
	downloader.archiveBlobs = false
	downloader.immediateBlobsBackfilling = true

	require.NoError(t, downloader.downloadOnce(false))
	reader.slots = nil
	require.NoError(t, downloader.downloadOnce(false))

	recentFloor := head - clparams.MainnetBeaconConfig.SlotsPerEpoch*2
	require.Equal(t, recentFloor, downloader.nextBackfillTargetSlot)
	require.Equal(t, head-recentFloor+1, uint64(len(reader.slots)))
	require.Equal(t, recentFloor, reader.slots[len(reader.slots)-1])
}

func TestBlobHistoryDownloaderRetriesSparseSlotsWithoutScanningGap(t *testing.T) {
	reader := &boundaryBlockReader{}
	downloader := newBoundaryDownloader(t, 1_000, 0, 1_000, reader)
	downloader.addRetrySlot(1)
	downloader.addRetrySlot(20)

	require.NoError(t, downloader.downloadOnce(false))
	require.Equal(t, []uint64{1, 20}, reader.slots[:2])
	require.Empty(t, downloader.retryRanges)
}

func TestBlobHistoryDownloaderRetryRangesRemainFairAcrossSparseFailures(t *testing.T) {
	ctrl := gomock.NewController(t)
	reader := &boundaryBlockReader{blocks: map[uint64]*cltypes.SignedBeaconBlock{
		1:         cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion),
		1_000_000: cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion),
	}}
	for slot, block := range reader.blocks {
		block.Block.Slot = slot
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	}
	downloader := newBoundaryDownloader(t, 1_000_000, 0, 1_000_000, reader)
	blobStorage := blobstoragemock.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), errors.New("temporary read failure")).AnyTimes()
	downloader.blobStorage = blobStorage
	downloader.addRetrySlot(1)
	downloader.addRetrySlot(1_000_000)

	require.NoError(t, downloader.retryFailedRecoveries(0, 0))
	require.Equal(t, []uint64{1, 1_000_000}, reader.slots)
}

func TestBlobHistoryDownloaderDropsExpiredFuluRetryButKeepsDenebRetry(t *testing.T) {
	const slot = uint64(100)

	t.Run("Fulu", func(t *testing.T) {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.FuluVersion)
		block.Block.Slot = slot
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
		downloader := newBoundaryDownloader(t, slot, 0, slot, &boundaryBlockReader{block: block})
		downloader.archiveBlobs = false
		downloader.addRetrySlot(slot)

		require.NoError(t, downloader.retryFailedRecoveries(0, slot+1))
		require.Empty(t, downloader.retryRanges)
	})

	t.Run("Deneb", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		storage := blobstoragemock.NewMockBlobStorage(ctrl)
		wantErr := errors.New("storage unavailable")
		storage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), wantErr)
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
		block.Block.Slot = slot
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
		downloader := newBoundaryDownloader(t, slot, 0, slot, &boundaryBlockReader{block: block})
		downloader.blobStorage = storage
		downloader.archiveBlobs = false
		downloader.addRetrySlot(slot)

		require.NoError(t, downloader.retryFailedRecoveries(0, slot+1))
		require.NotEmpty(t, downloader.retryRanges)
	})

	t.Run("exact floor", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		storage := blobstoragemock.NewMockBlobStorage(ctrl)
		storage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), nil)
		peerDas := mock_services.NewMockPeerDas(ctrl)
		peerDas.EXPECT().DownloadColumnsAndRecoverBlobs(gomock.Any(), gomock.Any()).Return(errors.New("unavailable"))
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.FuluVersion)
		block.Block.Slot = slot
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
		downloader := newBoundaryDownloader(t, slot, 0, slot, &boundaryBlockReader{block: block})
		downloader.blobStorage = storage
		downloader.peerDasGetter = staticPeerDasGetter{pd: peerDas}
		downloader.addRetrySlot(slot)

		require.NoError(t, downloader.retryFailedRecoveries(0, slot))
		require.NotEmpty(t, downloader.retryRanges)
	})
}

func TestBlobHistoryDownloaderRetryRangeExtensionPreservesProgress(t *testing.T) {
	ctrl := gomock.NewController(t)
	blocks := make(map[uint64]*cltypes.SignedBeaconBlock, blobRetryBatchSize*2+1)
	for slot := uint64(1); slot <= blobRetryBatchSize*2+1; slot++ {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
		block.Block.Slot = slot
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
		blocks[slot] = block
	}
	reader := &boundaryBlockReader{blocks: blocks}
	downloader := newBoundaryDownloader(t, blobRetryBatchSize*2+1, 0, blobRetryBatchSize*2+1, reader)
	blobStorage := blobstoragemock.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), errors.New("temporary read failure")).AnyTimes()
	downloader.blobStorage = blobStorage
	downloader.retryRanges = []blobRetryRange{{start: 1, end: blobRetryBatchSize * 2, cursor: blobRetryBatchSize * 2}}

	require.NoError(t, downloader.retryFailedRecoveries(0, 0))
	reader.slots = nil
	downloader.addRetrySlot(blobRetryBatchSize*2 + 1)
	require.NoError(t, downloader.retryFailedRecoveries(0, 0))

	require.Contains(t, reader.slots, uint64(1))
}

func TestBlobHistoryDownloaderRetriesThirtyThreeSparseFailuresWithoutDenseFallback(t *testing.T) {
	const failureCount = 33
	ctrl := gomock.NewController(t)
	blocks := make(map[uint64]*cltypes.SignedBeaconBlock, failureCount)
	downloader := newBoundaryDownloader(t, 1, 0, 1, &boundaryBlockReader{blocks: blocks})
	reader := downloader.blockReader.(*boundaryBlockReader)
	for i := range failureCount {
		slot := uint64(i)*1_000_000 + 1
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
		block.Block.Slot = slot
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
		blocks[slot] = block
		downloader.addRetrySlot(slot)
	}
	blobStorage := blobstoragemock.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), errors.New("temporary read failure")).AnyTimes()
	downloader.blobStorage = blobStorage

	require.Len(t, downloader.retryRanges, 1)
	require.Equal(t, failureCount, downloader.retryRanges[0].intervals.Len())
	passes := (failureCount + int(blobRetryBatchSize) - 1) / int(blobRetryBatchSize)
	for pass := range passes {
		require.NoError(t, downloader.retryFailedRecoveries(0, 0))
		if pass == 0 {
			require.Len(t, reader.slots, int(blobRetryBatchSize), "one retry cycle must stay within its serial attempt budget")
		}
	}
	for slot := range blocks {
		require.Contains(t, reader.slots, slot)
	}
}

func TestBlobHistoryDownloaderRetryRangeOverflowConservesEveryFailure(t *testing.T) {
	downloader := newBoundaryDownloader(t, 1, 0, 1, &boundaryBlockReader{})
	for shard := range maxBlobRetryRanges {
		downloader.addRetrySlot(uint64(shard) << blobRetryShardShift)
	}
	downloader.addRetrySlot(1)

	require.Len(t, downloader.retryRanges, maxBlobRetryRanges)
	require.Equal(t, uint64(0), downloader.retryRanges[0].start)
	require.Equal(t, uint64(1), downloader.retryRanges[0].end)
	require.Equal(t, uint64(2), downloader.retryRanges[0].workCount())
	for shard := range maxBlobRetryRanges {
		slot := uint64(shard) << blobRetryShardShift
		contained := false
		for _, retryRange := range downloader.retryRanges {
			contained = contained || retryRange.contains(slot)
		}
		require.Truef(t, contained, "retry slot %d was discarded", slot)
	}
	require.True(t, downloader.retryRanges[0].contains(1))
}

func TestBlobHistoryDownloaderRetryRangeOverflowVisitsOnlySparseFailures(t *testing.T) {
	const failureCount = maxBlobRetryRanges + 1
	ctrl := gomock.NewController(t)
	blocks := make(map[uint64]*cltypes.SignedBeaconBlock, failureCount)
	failures := make(map[uint64]struct{}, failureCount)
	reader := &boundaryBlockReader{blocks: blocks}
	downloader := newBoundaryDownloader(t, 1, 0, 1, reader)
	for i := range failureCount {
		slot := uint64(i)*1_000_000 + 1
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
		block.Block.Slot = slot
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
		blocks[slot] = block
		failures[slot] = struct{}{}
		downloader.addRetrySlot(slot)
	}
	blobStorage := blobstoragemock.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), errors.New("temporary read failure")).AnyTimes()
	downloader.blobStorage = blobStorage

	passes := (failureCount + int(blobRetryBatchSize) - 1) / int(blobRetryBatchSize)
	for range passes {
		require.NoError(t, downloader.retryFailedRecoveries(0, 0))
	}
	seen := make(map[uint64]struct{}, len(reader.slots))
	for _, slot := range reader.slots {
		_, failed := failures[slot]
		require.Truef(t, failed, "retried synthetic gap slot %d", slot)
		seen[slot] = struct{}{}
	}
	require.Len(t, seen, failureCount)
}

func TestBlobHistoryDownloaderRetryVisitsMixedDenseAndSparseFailuresWithinOneCycle(t *testing.T) {
	const denseFailures = 32
	const sparseFailures = 32
	ctrl := gomock.NewController(t)
	blocks := make(map[uint64]*cltypes.SignedBeaconBlock, denseFailures+sparseFailures)
	reader := &boundaryBlockReader{blocks: blocks}
	downloader := newBoundaryDownloader(t, 1, 0, 1, reader)
	addFailure := func(slot uint64) {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
		block.Block.Slot = slot
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
		blocks[slot] = block
		downloader.addRetrySlot(slot)
	}
	for slot := range uint64(denseFailures) {
		addFailure(slot)
	}
	for i := range sparseFailures {
		addFailure(uint64(i+1) * 1_000_000)
	}
	blobStorage := blobstoragemock.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), errors.New("temporary read failure")).AnyTimes()
	downloader.blobStorage = blobStorage

	for range (len(blocks) + int(blobRetryBatchSize) - 1) / int(blobRetryBatchSize) {
		require.NoError(t, downloader.retryFailedRecoveries(0, 0))
	}
	seen := make(map[uint64]struct{}, len(reader.slots))
	for _, slot := range reader.slots {
		_, failed := blocks[slot]
		require.Truef(t, failed, "retried synthetic gap slot %d", slot)
		seen[slot] = struct{}{}
	}
	require.Len(t, seen, len(blocks))
}

func TestBlobHistoryDownloaderRetryRangeCompressesContiguousSlots(t *testing.T) {
	downloader := &BlobHistoryDownloader{}
	for slot := range uint64(21) {
		downloader.addRetrySlot(slot)
	}

	require.Equal(t, []blobRetryRange{{start: 0, end: 20, cursor: 0}}, downloader.retryRanges)
}

func TestBlobHistoryDownloaderResolveRetrySlotClearsVacatedRange(t *testing.T) {
	newRange := func(slot uint64) blobRetryRange {
		intervals := newBlobRetryIntervalTree()
		intervals.ReplaceOrInsert(blobRetryInterval{start: slot, end: slot, cursor: slot})
		return blobRetryRange{start: slot, end: slot, cursor: slot, intervals: intervals, work: 1}
	}

	downloader := &BlobHistoryDownloader{retryRanges: make([]blobRetryRange, 3, 4)}
	downloader.retryRanges[0] = newRange(1)
	downloader.retryRanges[1] = newRange(2)
	downloader.retryRanges[2] = newRange(3)

	downloader.resolveRetrySlot(2)

	require.Equal(t, []uint64{1, 3}, []uint64{downloader.retryRanges[0].start, downloader.retryRanges[1].start})
	for _, released := range downloader.retryRanges[len(downloader.retryRanges):cap(downloader.retryRanges)] {
		require.Equal(t, blobRetryRange{}, released)
	}

	empty := &BlobHistoryDownloader{}
	empty.resolveRetrySlot(1)
	empty.trimRetryRanges(1)
	require.Nil(t, empty.retryRanges)
}

func TestBlobHistoryDownloaderTrimRetryRangesClearsVacatedRanges(t *testing.T) {
	newRange := func(slots ...uint64) blobRetryRange {
		intervals := newBlobRetryIntervalTree()
		for _, slot := range slots {
			intervals.ReplaceOrInsert(blobRetryInterval{start: slot, end: slot, cursor: slot})
		}
		return blobRetryRange{start: slots[0], end: slots[len(slots)-1], cursor: slots[0], intervals: intervals, work: uint64(len(slots))}
	}

	downloader := &BlobHistoryDownloader{retryRanges: make([]blobRetryRange, 3, 4)}
	downloader.retryRanges[0] = newRange(1)
	downloader.retryRanges[1] = newRange(2, 5)
	downloader.retryRanges[2] = newRange(8)

	downloader.trimRetryRanges(4)

	require.Equal(t, []uint64{5, 8}, []uint64{downloader.retryRanges[0].start, downloader.retryRanges[1].start})
	require.True(t, downloader.retryRanges[0].contains(5))
	require.False(t, downloader.retryRanges[0].contains(2))
	for _, released := range downloader.retryRanges[len(downloader.retryRanges):cap(downloader.retryRanges)] {
		require.Equal(t, blobRetryRange{}, released)
	}
}

func TestBlobHistoryDownloaderResolvedRetrySlotsAreRemovedAroundReadFailure(t *testing.T) {
	reader := &boundaryBlockReader{errors: map[uint64]error{2: errors.New("retry read failed")}}
	downloader := newBoundaryDownloader(t, 2, 0, 2, reader)
	downloader.retryRanges = []blobRetryRange{{start: 0, end: 2, cursor: 1}}

	require.NoError(t, downloader.retryFailedRecoveries(0, 0))
	require.ElementsMatch(t, []uint64{0, 1, 2}, reader.slots)
	require.Equal(t, []blobRetryRange{{start: 2, end: 2, cursor: 2}}, downloader.retryRanges)
}

func TestBlobHistoryDownloaderInteriorResolveKeepsRetryRangeBound(t *testing.T) {
	downloader := newBoundaryDownloader(t, 10, 0, 10, &boundaryBlockReader{})
	for slot := range uint64(11) {
		downloader.addRetrySlot(slot)
	}
	for i := 1; i < maxBlobRetryRanges; i++ {
		slot := uint64(i+1) * 10
		downloader.addRetrySlot(slot)
	}

	downloader.resolveRetrySlot(5)

	require.LessOrEqual(t, len(downloader.retryRanges), maxBlobRetryRanges)
	for _, retryRange := range downloader.retryRanges {
		require.False(t, retryRange.contains(5))
	}
	for i := range maxBlobRetryRanges + 1 {
		slot := uint64(i) * 10
		contained := false
		for _, retryRange := range downloader.retryRanges {
			contained = contained || retryRange.contains(slot)
		}
		require.Truef(t, contained, "retry slot %d was discarded", slot)
	}
}

func TestBlobHistoryDownloaderUsesWallClockEpochRetentionFloor(t *testing.T) {
	const (
		wallClockSlot    = uint64(128) // epoch 8
		headSlot         = uint64(111) // epoch 6
		retentionFloor   = uint64(96)
		expiredRetrySlot = uint64(80)
	)
	ctrl := gomock.NewController(t)
	storage := blobstoragemock.NewMockBlobStorage(ctrl)
	storage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), errors.New("expired retry visited")).AnyTimes()
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	block.Block.Slot = expiredRetrySlot
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	reader := &boundaryBlockReader{blocks: map[uint64]*cltypes.SignedBeaconBlock{expiredRetrySlot: block}}
	downloader := newBoundaryDownloader(t, headSlot, 0, 0, reader)
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.SlotsPerEpoch = 16
	beaconCfg.MinEpochsForBlobSidecarsRequests = 2
	beaconCfg.DenebForkEpoch = 0
	downloader.beaconCfg = &beaconCfg
	downloader.blobStorage = storage
	downloader.archiveBlobs = false
	downloader.immediateBlobsBackfilling = true
	downloader.addRetrySlot(expiredRetrySlot)
	downloader.addRetrySlot(retentionFloor)
	var completed atomic.Bool
	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(value bool) { completed.Store(value) }))

	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(wallClockSlot)
	downloader.ethClock = clock

	require.NoError(t, downloader.downloadOnce(false))
	require.Empty(t, downloader.retryRanges, "wall-clock floor must discard work outside the serving window")
	require.True(t, downloader.backfillCompleted.Load())
	require.True(t, completed.Load(), "discarding expired work must allow the downstream completion signal")
}

func TestBlobHistoryDownloaderLaggingHeadStillRetriesBeforeCompletion(t *testing.T) {
	const (
		wallClockSlot  = uint64(160) // epoch 10
		headSlot       = uint64(64)  // epoch 4
		retentionFloor = uint64(128)
	)
	reader := &boundaryBlockReader{}
	downloader := newBoundaryDownloader(t, headSlot, 0, retentionFloor, reader)
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.SlotsPerEpoch = 16
	beaconCfg.MinEpochsForBlobSidecarsRequests = 2
	beaconCfg.DenebForkEpoch = 0
	downloader.beaconCfg = &beaconCfg
	downloader.denebStartSlot = 0
	downloader.archiveBlobs = false
	downloader.immediateBlobsBackfilling = true
	downloader.addRetrySlot(retentionFloor)
	var completed atomic.Bool
	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(value bool) { completed.Store(value) }))

	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(wallClockSlot).Times(2)
	downloader.ethClock = clock

	require.NoError(t, downloader.downloadOnce(false))
	require.Equal(t, []uint64{retentionFloor}, reader.slots, "the exact-floor retry must be read, not trimmed or dropped")
	require.Empty(t, downloader.retryRanges, "a retention floor above the head must not skip pending retry work")
	require.True(t, downloader.backfillCompleted.Load())
	require.True(t, completed.Load(), "completion must be published only after retry work advances")

	require.NoError(t, downloader.downloadOnce(false))
	require.Equal(t, []uint64{retentionFloor}, reader.slots, "a completed recurring pass must not recreate stale scan work")
	require.Empty(t, downloader.retryRanges)
	require.True(t, downloader.backfillCompleted.Load())
	require.True(t, completed.Load())
}

func TestBlobHistoryDownloaderLaggingHeadDoesNotResurrectExpiredDenebWork(t *testing.T) {
	const (
		wallClockSlot = uint64(160) // epoch 10
		headSlot      = uint64(64)  // epoch 4
	)
	ctrl := gomock.NewController(t)
	storage := blobstoragemock.NewMockBlobStorage(ctrl)
	storage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), nil).AnyTimes()
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	block.Block.Slot = headSlot
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	reader := &boundaryBlockReader{block: block}
	downloader := newBoundaryDownloader(t, headSlot, 0, 0, reader)
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.SlotsPerEpoch = 16
	beaconCfg.MinEpochsForBlobSidecarsRequests = 2
	beaconCfg.DenebForkEpoch = 0
	downloader.beaconCfg = &beaconCfg
	downloader.blobStorage = storage
	downloader.archiveBlobs = false
	downloader.immediateBlobsBackfilling = true
	ctx, cancel := context.WithCancel(t.Context())
	downloader.ctx = ctx
	peers := &boundarySequencePeerCounter{counts: []uint64{1}, onRequest: cancel}
	downloader.rpc = peers
	var completed atomic.Bool
	downloader.SetNotifyBlobBackfilled(NewBlobBackfilledNotifier(func(value bool) { completed.Store(value) }))

	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(wallClockSlot).Times(2)
	downloader.ethClock = clock

	require.NoError(t, downloader.downloadOnce(false))
	require.NoError(t, downloader.downloadOnce(false))
	require.Zero(t, peers.requests, "expired Deneb work must not be re-requested on recurring passes")
	require.Empty(t, downloader.retryRanges, "expired Deneb work must not be resurrected as retry state")
	require.True(t, downloader.backfillCompleted.Load())
	require.True(t, completed.Load())
}

func newBoundaryDownloader(t *testing.T, headSlot, frozenBlobs, targetSlot uint64, reader *boundaryBlockReader) *BlobHistoryDownloader {
	t.Helper()
	downloader := &BlobHistoryDownloader{
		ctx:                    t.Context(),
		beaconCfg:              &clparams.MainnetBeaconConfig,
		rpc:                    boundaryPeerCounter(1),
		indiciesDB:             mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		blockReader:            reader,
		sn:                     boundarySnapshot(frozenBlobs),
		syncedChecker:          boundarySyncedChecker(true),
		nextBackfillTargetSlot: targetSlot,
		denebStartSlot:         targetSlot,
		archiveBlobs:           true,
		logger:                 log.New(),
	}
	downloader.headSlot.Store(headSlot)
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().DoAndReturn(func() uint64 { return downloader.headSlot.Load() }).AnyTimes()
	downloader.ethClock = clock
	// The downloader resolves each block's root from the canonical index, so a fixture without
	// one would make every slot look like a gap regardless of what the reader serves.
	seedCanonicalRoots(t, downloader.indiciesDB.(kv.RwDB), headSlot, reader)
	return downloader
}

// seedCanonicalRoots stands in for a synced index: each slot maps to the root of the block the
// reader serves there, so the production lookup and the storage mocks agree. The reader's own
// fields are read directly rather than through ReadBeaconBlockBodyBySlot, which would pollute
// the slot list tests assert on.
func seedCanonicalRoots(t *testing.T, db kv.RwDB, headSlot uint64, reader *boundaryBlockReader) {
	t.Helper()
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		for slot := uint64(0); slot <= headSlot; slot++ {
			block := reader.blocks[slot]
			if block == nil {
				block = reader.block
			}
			if block == nil {
				continue
			}
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			if err := beacon_indicies.MarkRootCanonical(tx, slot, root); err != nil {
				return err
			}
		}
		return nil
	}))
}

type boundaryBlockReader struct {
	freezeblocks.BeaconSnapshotReader
	slots  []uint64
	err    error
	errors map[uint64]error
	block  *cltypes.SignedBeaconBlock
	blocks map[uint64]*cltypes.SignedBeaconBlock
	onRead func(uint64)

	blindedErr error
}

func (r *boundaryBlockReader) ReadBeaconBlockBodyBySlot(_ context.Context, _ kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	r.slots = append(r.slots, slot)
	if r.onRead != nil {
		r.onRead(slot)
	}
	if err := r.errors[slot]; err != nil {
		return nil, err
	}
	if r.blocks != nil {
		return r.blocks[slot], r.err
	}
	return r.block, r.err
}

func (r *boundaryBlockReader) ReadBlindedBlockBySlot(_ context.Context, _ kv.Tx, slot uint64) (*cltypes.SignedBlindedBeaconBlock, error) {
	if r.blindedErr != nil {
		return nil, r.blindedErr
	}
	return r.blocks[slot].Blinded()
}

type boundaryPeerCounter uint64

func (p boundaryPeerCounter) Peers() (uint64, error) { return uint64(p), nil }

func (p boundaryPeerCounter) SendBlobsSidecarByIdentifierReq(context.Context, *solid.ListSSZ[*cltypes.BlobIdentifier]) ([]*cltypes.BlobSidecar, string, error) {
	return nil, "", nil
}

type boundarySequencePeerCounter struct {
	counts    []uint64
	calls     int
	requests  int
	onRequest func()
}

func (p *boundarySequencePeerCounter) Peers() (uint64, error) {
	index := min(p.calls, len(p.counts)-1)
	p.calls++
	return p.counts[index], nil
}

func (p *boundarySequencePeerCounter) SendBlobsSidecarByIdentifierReq(context.Context, *solid.ListSSZ[*cltypes.BlobIdentifier]) ([]*cltypes.BlobSidecar, string, error) {
	p.requests++
	if p.onRequest != nil {
		p.onRequest()
	}
	return nil, "", nil
}

type boundarySnapshot uint64

func (s boundarySnapshot) FrozenBlobs() uint64                       { return uint64(s) }
func (s boundarySnapshot) VisibleSegmentsMaxTo(snaptype.Enum) uint64 { return uint64(s) }

func (s boundarySnapshot) ViewSingleFile(_ snaptype.Type, slot uint64) (*snapshotsync.VisibleSegment, bool, func()) {
	return nil, slot < uint64(s), func() {}
}

type boundaryMutableSnapshot struct {
	frozen atomic.Uint64
}

func (s *boundaryMutableSnapshot) FrozenBlobs() uint64 { return s.frozen.Load() }

func (s *boundaryMutableSnapshot) VisibleSegmentsMaxTo(snaptype.Enum) uint64 { return s.frozen.Load() }

func (s *boundaryMutableSnapshot) ViewSingleFile(_ snaptype.Type, slot uint64) (*snapshotsync.VisibleSegment, bool, func()) {
	return nil, slot < s.frozen.Load(), func() {}
}

type boundarySyncedChecker bool

func (s boundarySyncedChecker) Synced() bool { return bool(s) }

type boundarySyncedCheckerFunc func() bool

func (f boundarySyncedCheckerFunc) Synced() bool { return f() }

// unindexCanonicalRoot removes a slot's canonical row, leaving the state a snapshot-backed slot is
// in before the antiquary's indexing walk reaches it.
func unindexCanonicalRoot(t *testing.T, db kv.RwDB, slot uint64) {
	t.Helper()
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		return tx.Delete(kv.CanonicalBlockRoots, base_encoding.Encode64ToBytes4(slot))
	}))
}

// Below BlocksAvailable the reader serves a block straight from the segment without consulting the
// canonical index, so a block can be visible before its index row exists. Treating that as an empty
// slot would count it as visited, leave it out of retryRanges, and let the pass ratchet the target
// up to the recent window and report completion — the slot's blobs would never be fetched and blob
// retirement could then wedge on the dump.
func TestBlobHistoryDownloaderDoesNotCompleteWhileASlotIsUnindexed(t *testing.T) {
	ctrl := gomock.NewController(t)
	const head = uint64(1_000)

	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	block.Block.Slot = head
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	reader := &boundaryBlockReader{blocks: map[uint64]*cltypes.SignedBeaconBlock{head: block}}

	downloader := newBoundaryDownloader(t, head, 0, head, reader)
	blobStorage := blobstoragemock.NewMockBlobStorage(ctrl)
	expectSidecarFilesPresent(blobStorage)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(1), nil).AnyTimes()
	downloader.blobStorage = blobStorage

	db := downloader.indiciesDB.(kv.RwDB)
	unindexCanonicalRoot(t, db, head)
	targetBefore := downloader.nextBackfillTargetSlot

	require.Error(t, downloader.downloadOnce(false), "an unindexed slot must fail the pass, not be skipped")
	require.Equal(t, targetBefore, downloader.nextBackfillTargetSlot, "the pass advanced its target over an unindexed slot")
	require.False(t, downloader.backfillCompleted.Load(), "the pass reported completion over an unindexed slot")

	// Indexing catches up: the slot is now resolvable and the pass can finish.
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, head, root)
	}))
	reader.slots = nil

	require.NoError(t, downloader.downloadOnce(false))
	require.Contains(t, reader.slots, head, "the slot was not revisited after its index row appeared")
	require.True(t, downloader.backfillCompleted.Load(), "a fully indexed and stored range must complete")
}

// A Gloas block's blobs ship with its payload, so a block whose payload the child skipped has none on the network.
func TestCollectIncompleteBlocksSkipsAGloasBlockWhosePayloadTheChildSkipped(t *testing.T) {
	const slot = 100
	parent := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	parent.Block.Slot = slot
	parent.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = common.Hash{0xaa}
	parent.Block.Body.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{0xc0})
	parentRoot, err := parent.Block.HashSSZ()
	require.NoError(t, err)
	child := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	child.Block.Slot, child.Block.ParentRoot = slot+1, parentRoot
	child.Block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{0xbb}

	downloader := newBoundaryDownloader(t, slot+1, 0, slot, &boundaryBlockReader{blocks: map[uint64]*cltypes.SignedBeaconBlock{slot: parent, slot + 1: child}})
	blobStorage := blobstoragemock.NewMockBlobStorage(gomock.NewController(t))
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), nil).AnyTimes()
	downloader.blobStorage = blobStorage

	batch, _, err := downloader.collectIncompleteBlocks(slot+1, slot, 0)
	require.NoError(t, err)
	require.Empty(t, batch)
}

func TestRetryResolvesAGloasBlockWhosePayloadTheChildSkipped(t *testing.T) {
	const slot = 100
	parent := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	parent.Block.Slot = slot
	parent.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = common.Hash{0xaa}
	parent.Block.Body.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{0xc0})
	parentRoot, err := parent.Block.HashSSZ()
	require.NoError(t, err)
	child := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	child.Block.Slot, child.Block.ParentRoot = slot+1, parentRoot
	child.Block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{0xbb}

	downloader := newBoundaryDownloader(t, slot+1, 0, slot, &boundaryBlockReader{blocks: map[uint64]*cltypes.SignedBeaconBlock{slot: parent, slot + 1: child}})
	blobStorage := blobstoragemock.NewMockBlobStorage(gomock.NewController(t))
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), nil).AnyTimes()
	downloader.blobStorage = blobStorage

	downloader.addRetrySlot(slot)

	require.NoError(t, downloader.retryFailedRecoveries(0, 0))
	require.Empty(t, downloader.retryRanges)
}

func TestBlobHistoryDownloaderScansBelowAMissingSegmentWord(t *testing.T) {
	const missing = uint64(102)
	parent := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	parent.Block.Slot = missing - 1
	parent.Block.Body.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{0xc0})
	older := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	older.Block.Slot = missing - 2
	older.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{0xc0})
	reader := &boundaryBlockReader{
		blocks: map[uint64]*cltypes.SignedBeaconBlock{missing - 2: older, missing - 1: parent},
		errors: map[uint64]error{missing: fmt.Errorf("read: %w", snapshotsync.ErrMissingWord)},
	}
	downloader := newBoundaryDownloader(t, missing+1, 0, missing-2, reader)
	require.NoError(t, downloader.indiciesDB.(kv.RwDB).Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, missing, common.Hash{0x42})
	}))
	blobStorage := blobstoragemock.NewMockBlobStorage(gomock.NewController(t))
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(0), nil).AnyTimes()
	downloader.blobStorage = blobStorage
	downloader.backfillCompleted.Store(true)

	batch, visited, err := downloader.collectIncompleteBlocks(missing+1, missing-2, 0)
	require.NoError(t, err)
	require.Equal(t, uint64(4), visited)
	require.Len(t, batch, 2)
	require.Equal(t, parent, batch[0].block)
	require.True(t, batch[0].payloadUnresolved, "the missing child cannot tell if the payload was skipped")
	require.Equal(t, older, batch[1].block)
	require.False(t, downloader.backfillCompleted.Load())
	retries := []blobRetryRange{{start: missing, end: missing, cursor: missing}}
	require.Equal(t, retries, downloader.retryRanges)

	require.NoError(t, downloader.retryFailedRecoveries(0, 0))
	require.Len(t, downloader.retryRanges, 1, "the slot stays queued while the word is missing")
	require.Equal(t, uint64(1), downloader.retryRanges[0].workCount())
}

type boundaryWindowSnapshot struct {
	first, frozen uint64
	heldLookups   int
}

func (s *boundaryWindowSnapshot) FrozenBlobs() uint64 { return s.frozen }

func (s *boundaryWindowSnapshot) VisibleSegmentsMaxTo(snaptype.Enum) uint64 { return s.frozen }

func (s *boundaryWindowSnapshot) ViewSingleFile(_ snaptype.Type, slot uint64) (*snapshotsync.VisibleSegment, bool, func()) {
	held := s.first <= slot && slot < s.frozen
	if held {
		s.heldLookups++
	}
	return nil, held, func() {}
}

func TestBlobHistoryDownloaderScansAndRetriesBelowTheFirstBlobSegment(t *testing.T) {
	const first, frozen, head, retrySlot = uint64(10_000), uint64(20_000), uint64(20_010), uint64(1)
	reader := &boundaryBlockReader{errors: map[uint64]error{retrySlot: errors.New("retry read failed")}}
	downloader := newBoundaryDownloader(t, head, 0, first/2, reader)
	window := &boundaryWindowSnapshot{first: first, frozen: frozen}
	downloader.sn = window
	downloader.addRetrySlot(retrySlot)
	downloader.addRetrySlot(first + 5)

	require.NoError(t, downloader.downloadOnce(false))

	require.Equal(t, []blobRetryRange{{start: retrySlot, end: retrySlot, cursor: retrySlot}}, downloader.retryRanges)
	require.Contains(t, reader.slots, first-1)
	for _, slot := range reader.slots {
		require.False(t, first <= slot && slot < frozen, "read slot %d of a blob segment", slot)
	}
	require.Less(t, window.heldLookups, 10, "the scan must jump over a segment, not walk its slots")
}

func TestFullBlobArchiveClearsFrozenRetriesInOnePass(t *testing.T) {
	const deneb = uint64(12_000)
	downloader := newBoundaryDownloader(t, 20_001, 0, deneb, &boundaryBlockReader{})
	downloader.sn = &boundaryWindowSnapshot{first: 10_000, frozen: 20_000}
	for i := range blobRetryBatchSize + 1 {
		downloader.addRetrySlot(deneb + i)
	}

	require.NoError(t, downloader.downloadOnce(false))

	require.Emptyf(t, downloader.retryRanges, "backfill complete = %t", downloader.backfillCompleted.Load())
	require.True(t, downloader.backfillCompleted.Load())
}
