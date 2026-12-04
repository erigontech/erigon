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

package stagedsync

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/shards"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"sync"
	"testing"
	"time"
)

// TestBuildOrDeferE2Indices_LifecycleGateNoOps verifies that when
// SnapshotsCfg.lifecycleDrivenByStorage is set, buildOrDeferE2Indices
// returns nil without calling cfg.blockRetire — proving the storage
// component's lifecycle driver is taking over without the stage
// having to coordinate.
func TestBuildOrDeferE2Indices_LifecycleGateNoOps(t *testing.T) {
	cfg := SnapshotsCfg{
		chainConfig: &chain.Config{},
		blockRetire: nil,
	}
	cfg.SetLifecycleDrivenByStorage(true)

	s := &StageState{}
	require.NoError(t, buildOrDeferE2Indices(context.Background(), s, cfg, 0),
		"flag-on must short-circuit before touching blockRetire")
}

func TestBuildOrDeferE3Accessors_LifecycleGateNoOps(t *testing.T) {
	cfg := SnapshotsCfg{}
	cfg.SetLifecycleDrivenByStorage(true)

	s := &StageState{}
	require.NoError(t, buildOrDeferE3Accessors(context.Background(), s, cfg, nil, 0),
		"flag-on must short-circuit before touching agg")
}

func TestSetLifecycleDrivenByStorage_DefaultsFalse(t *testing.T) {
	cfg := SnapshotsCfg{}
	require.False(t, cfg.lifecycleDrivenByStorage,
		"default must be false — stage drives until production wires the flag on")
	cfg.SetLifecycleDrivenByStorage(true)
	require.True(t, cfg.lifecycleDrivenByStorage)
	cfg.SetLifecycleDrivenByStorage(false)
	require.False(t, cfg.lifecycleDrivenByStorage)
}

// stubPruneReader supplies the frozen tip pruneCanonicalMarkers derives
// its threshold from.
type stubPruneReader struct {
	dbservices.FullBlockReader
	frozen uint64
}

func (s stubPruneReader) FrozenBlocks() uint64                    { return s.frozen }
func (s stubPruneReader) FrozenBorBlocks(bool) uint64             { return s.frozen }
func (s stubPruneReader) BorSnapshots() dbservices.BlockSnapshots { return nil }

// TestPruneCanonicalMarkers_KeepsTotalDifficulty pins that pruning
// canonical markers does not take TD with them.
//
// Mode-B/D unwind to an arbitrary historical target, and the insert of
// the first block after that target reads its parent's TD. TD lives
// only in MDBX — snapshots do not carry it — so deleting it for a block
// in the snapshot range makes any unwind targeting there unrecoverable:
// "parent's total difficulty not found", which no FCU nudge clears.
//
// The seed deliberately writes TD for every frozen header for this
// reason. Pruning it back out of the same range put the two in direct
// contradiction and produced a hole that survived four soak cycles and
// three wrong fixes on the seeding side.
func TestPruneCanonicalMarkers_KeepsTotalDifficulty(t *testing.T) {
	t.Parallel()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	ctx := context.Background()
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	// Markers + TD well below the prune threshold, so the prune walks them.
	const frozen = 5_000_000
	blocks := []uint64{1, 100, 1000}
	for _, bn := range blocks {
		var h common.Hash
		binary.BigEndian.PutUint64(h[:8], bn)
		require.NoError(t, rawdb.WriteCanonicalHash(tx, h, bn))
		require.NoError(t, rawdb.WriteTd(tx, h, bn, *uint256.NewInt(bn)))
	}

	require.NoError(t, pruneCanonicalMarkers(ctx, tx, stubPruneReader{frozen: frozen}))

	for _, bn := range blocks {
		var h common.Hash
		binary.BigEndian.PutUint64(h[:8], bn)
		td, err := rawdb.ReadTd(tx, h, bn)
		require.NoError(t, err)
		require.NotNil(t, td,
			"TD at %d must survive marker pruning — an unwind targeting there needs it as parent TD", bn)
	}
}

// progressDownloader is an in-process downloader: it reports byte progress and
// drops it on reset, like the real one publishing/clearing its stats snapshot.
type progressDownloader struct {
	mu     sync.Mutex
	done   uint64
	total  uint64
	resets int
}

func (d *progressDownloader) set(done, total uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.done, d.total = done, total
}

func (d *progressDownloader) resetCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.resets
}

func (d *progressDownloader) Completed() (uint64, uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.done, d.total
}

func (d *progressDownloader) ResetProgress() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.resets++
	d.done, d.total = 0, 0
}

func (d *progressDownloader) DownloadProgress() dbservices.DownloadProgressReport { return d }

func (d *progressDownloader) Seed(context.Context, []string) error   { return nil }
func (d *progressDownloader) Delete(context.Context, []string) error { return nil }
func (d *progressDownloader) Download(context.Context, *downloaderproto.DownloadRequest) error {
	return nil
}

// plainDownloader lacks the progress capability, like an external downloader
// in another process.
type plainDownloader struct {
	dbservices.DownloaderClient
}

type frozenBlockReader struct {
	dbservices.FullBlockReader
	frozen   uint64
	freezing ethconfig.BlocksFreezing
}

func (r frozenBlockReader) FrozenBlocks() uint64                  { return r.frozen }
func (r frozenBlockReader) FreezingCfg() ethconfig.BlocksFreezing { return r.freezing }

// seedPreverified registers a two-file snapshot set (plus any extra TOML lines)
// so KnownCfg reports a non-zero ExpectBlocks: the registry is empty until a
// chain TOML is loaded at runtime, and the reporter is a no-op without a target.
func seedPreverified(t *testing.T, chainName string, extraLines ...string) uint64 {
	t.Helper()
	empty, _ := snapcfg.KnownCfg(chainName)
	require.Zero(t, empty.ExpectBlocks, "test chain must have no preverified set of its own")
	t.Cleanup(func() { require.NoError(t, snapcfg.SetToml(chainName, []byte{}, false)) })

	toml := `"v1-000000-000500-headers.seg" = "aa"
"v1-000000-000500-bodies.seg" = "bb"
`
	for _, line := range extraLines {
		toml += line + "\n"
	}
	require.NoError(t, snapcfg.SetToml(chainName, []byte(toml), false))

	cfg, known := snapcfg.KnownCfg(chainName)
	require.True(t, known)
	require.NotZero(t, cfg.ExpectBlocks)
	return cfg.ExpectBlocks
}

// A commitment block just below the frozen tip used in the pin tests: the pin
// must report it, not the tip.
const testCommitBlock = 498_377

type reporterHarness struct {
	cfg          SnapshotsCfg
	downloader   *progressDownloader
	expectBlocks uint64
	events       chan *remoteproto.SyncingReply
}

// newReporterHarness wires the reporter to a real Notifications and temporal DB;
// only the downloader and the frozen-block count are faked.
func newReporterHarness(t *testing.T, chainName string, frozen uint64, downloader dbservices.DownloaderClient) *reporterHarness {
	t.Helper()

	snapshotDownloadProgressInterval = 5 * time.Millisecond
	t.Cleanup(func() { snapshotDownloadProgressInterval = 2 * time.Second })

	notifications := shards.NewNotifications(nil)
	events, cancelSubscription := notifications.Events.AddSyncStateSubscription()
	t.Cleanup(cancelSubscription)

	h := &reporterHarness{
		cfg: SnapshotsCfg{
			db:                 temporaltest.NewTestDB(t, datadir.New(t.TempDir())),
			chainConfig:        &chain.Config{ChainName: chainName},
			snapshotDownloader: downloader,
			blockReader:        frozenBlockReader{frozen: frozen},
			notifier:           notifications,
		},
		events: events,
	}
	if d, ok := downloader.(*progressDownloader); ok {
		h.downloader = d
	}
	return h
}

func newSeededReporterHarness(t *testing.T, frozen uint64) *reporterHarness {
	t.Helper()
	h := newReporterHarness(t, networkname.Bloatnet, frozen, &progressDownloader{})
	h.expectBlocks = seedPreverified(t, networkname.Bloatnet)
	return h
}

// currentBlock reads the progress the reporter recorded, independently of event
// dedup.
func (h *reporterHarness) currentBlock(t *testing.T) uint64 {
	t.Helper()
	var reply *remoteproto.SyncingReply
	err := h.cfg.db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		reply, err = h.cfg.notifier.BuildSyncingReply(tx, h.cfg.blockReader.FrozenBlocks())
		return err
	})
	require.NoError(t, err)
	return reply.CurrentBlock
}

func (h *reporterHarness) awaitEvent(t *testing.T) *remoteproto.SyncingReply {
	t.Helper()
	select {
	case reply := <-h.events:
		return reply
	case <-time.After(10 * time.Second):
		t.Fatal("no sync-state event published")
		return nil
	}
}

func (h *reporterHarness) requireNoEvent(t *testing.T) {
	t.Helper()
	select {
	case reply := <-h.events:
		t.Fatalf("unexpected sync-state event: currentBlock=%d", reply.CurrentBlock)
	case <-time.After(20 * snapshotDownloadProgressInterval):
	}
}

// Pins the no-up-front-publish behavior documented on the reporter itself.
func TestSnapshotDownloadProgressReporterPublishesNothingBeforeFirstSample(t *testing.T) {
	h := newSeededReporterHarness(t, 0)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	t.Cleanup(func() { stop(nil, true, 0) })

	h.requireNoEvent(t)
	require.Zero(t, h.currentBlock(t))
}

func TestSnapshotDownloadProgressReporterMapsByteRatioToBlocks(t *testing.T) {
	h := newSeededReporterHarness(t, 0)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	t.Cleanup(func() { stop(nil, true, 0) })
	h.downloader.set(250, 1000)

	reply := h.awaitEvent(t)
	require.True(t, reply.Syncing)
	require.InDelta(t, 0.25*float64(h.expectBlocks), float64(reply.CurrentBlock), 1)
	require.Equal(t, h.expectBlocks, reply.LastNewBlockSeen)
}

func TestSnapshotDownloadProgressReporterResetsStaleProgressAtStart(t *testing.T) {
	h := newSeededReporterHarness(t, 0)

	// A terminal sample left behind by the header-chain phase: publishing it
	// as-is would report the full snapshot set as downloaded.
	h.downloader.set(1000, 1000)
	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	defer func() { stop(nil, true, 0) }()

	require.Equal(t, 1, h.downloader.resetCount())
	require.Zero(t, h.currentBlock(t))
}

// The snapshot set's commitment can lag the headers tip the in-flight samples
// scale to, so the pin steps back from the last mapped height to the block
// execution resumes from. That step is the accepted correction: holding the
// higher number would report a block that is neither committed progress nor the
// resume point.
func TestSnapshotDownloadProgressReporterStopPinsCommitmentBlockBelowLastSample(t *testing.T) {
	const commitBlock = testCommitBlock
	h := newSeededReporterHarness(t, 499_000)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	h.downloader.set(1000, 1000)
	require.Greater(t, h.awaitEvent(t).CurrentBlock, uint64(commitBlock))

	stop(nil, true, commitBlock)

	require.Equal(t, uint64(commitBlock), h.currentBlock(t))
}

func TestSnapshotDownloadProgressReporterSkipsUnknownTotal(t *testing.T) {
	h := newSeededReporterHarness(t, 0)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	t.Cleanup(func() { stop(nil, true, 0) })
	h.downloader.set(400, 0)

	h.requireNoEvent(t)
	require.Zero(t, h.currentBlock(t))
}

// The pin reports the commitment block, where execution resumes; pinning the
// frozen tip would make currentBlock step backwards at the handoff.
func TestSnapshotDownloadProgressReporterStopPinsCommitmentBlockOnSuccess(t *testing.T) {
	const commitBlock = testCommitBlock
	h := newSeededReporterHarness(t, 499_000)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	h.downloader.set(400, 1000)
	h.awaitEvent(t)

	stop(nil, true, commitBlock)

	require.Equal(t, uint64(commitBlock), h.currentBlock(t))
}

// A download that failed at 40% must not report 100%: an operator watching
// eth_syncing through a failing download would see it oscillate real% → 100%.
func TestSnapshotDownloadProgressReporterStopKeepsLastSampleOnDownloadFailure(t *testing.T) {
	h := newSeededReporterHarness(t, 499_000)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	h.downloader.set(400, 1000)
	h.awaitEvent(t)

	stop(errors.New("webseed outage"), false, 0)

	require.InDelta(t, 0.4*float64(h.expectBlocks), float64(h.currentBlock(t)), 1)
}

// A completed download must not leave the Downloading sample behind when a
// later step of the stage fails: the node keeps running and syncs to head, and
// a retained sample would report the download shape forever.
func TestSnapshotDownloadProgressReporterStopClearsSampleWhenTailFailsAfterCompletedDownload(t *testing.T) {
	h := newSeededReporterHarness(t, 499_000)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	h.downloader.set(1000, 1000)
	h.awaitEvent(t)

	stop(errors.New("open folder failed"), true, 0)

	require.Zero(t, h.currentBlock(t))
}

// Same tail failure, but late enough that the commitment block is already
// known: pin it, as on success.
func TestSnapshotDownloadProgressReporterStopPinsCommitmentBlockWhenTailFailsAfterCompletedDownload(t *testing.T) {
	const commitBlock = testCommitBlock
	h := newSeededReporterHarness(t, 499_000)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	h.downloader.set(1000, 1000)
	h.awaitEvent(t)

	stop(errors.New("save stage progress failed"), true, commitBlock)

	require.Equal(t, uint64(commitBlock), h.currentBlock(t))
}

// Shutdown between download completion and the stop publish: the pin is still
// recorded for pollers, but nothing is published — the final db.View on the
// cancelled ctx only fails and logs.
func TestSnapshotDownloadProgressReporterStopOnShutdownPinsWithoutPublishing(t *testing.T) {
	const commitBlock = testCommitBlock
	h := newSeededReporterHarness(t, 499_000)
	ctx, cancel := context.WithCancel(t.Context())

	stop := startSnapshotDownloadProgressReporter(ctx, h.cfg)
	h.downloader.set(400, 1000)
	h.awaitEvent(t)

	cancel()
	stop(nil, true, commitBlock)

	h.requireNoEvent(t)
	require.Equal(t, uint64(commitBlock), h.currentBlock(t))
}

func TestSnapshotDownloadProgressReporterStopWithoutSamplePinsCommitmentBlock(t *testing.T) {
	const commitBlock = testCommitBlock
	h := newSeededReporterHarness(t, 499_000)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	stop(nil, true, commitBlock)

	require.Equal(t, uint64(commitBlock), h.currentBlock(t))
}

// Completion can land inside the last sampling window, where the downloader
// still reports (0, 0): the pin must not depend on downloader state.
func TestSnapshotDownloadProgressReporterStopPinsWhenDownloaderReportsNoProgress(t *testing.T) {
	const commitBlock = testCommitBlock
	h := newSeededReporterHarness(t, 499_000)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	h.downloader.set(400, 1000)
	h.awaitEvent(t)
	h.downloader.set(0, 0)

	stop(nil, true, commitBlock)

	require.Equal(t, uint64(commitBlock), h.currentBlock(t))
}

// Pins the clear-instead-of-pin behavior documented on the stop func itself
// (commitBlock == 0, e.g. --snap.skip-state-snapshot-download).
func TestSnapshotDownloadProgressReporterStopClearsWithoutCommitmentBlock(t *testing.T) {
	h := newSeededReporterHarness(t, 499_000)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	h.downloader.set(400, 1000)
	h.awaitEvent(t)

	stop(nil, true, 0)

	require.Zero(t, h.currentBlock(t))
}

// A capped download retains only the segments whose To is at or below the cap,
// so the target must be the top retained boundary: scaling to the cap itself
// overshoots and snaps backwards at completion.
func TestSnapshotDownloadProgressReporterCapsTargetAtLastBoundaryBelowDownloadToBlock(t *testing.T) {
	// Boundaries at 100k (extra headers file) and 500k (base seed); the cap
	// falls between them, so the retained set tops out at the 100k boundary.
	const retainedBoundaryTip = 100_000 - 1
	h := newReporterHarness(t, networkname.Bloatnet, 0, &progressDownloader{})
	seedPreverified(t, networkname.Bloatnet, `"v1-000000-000100-headers.seg" = "cc"`, `"v1-000000-000100-bodies.seg" = "dd"`)
	h.cfg.syncConfig.SnapshotDownloadToBlock = 250_000

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	t.Cleanup(func() { stop(nil, true, 0) })
	h.downloader.set(500, 1000)

	reply := h.awaitEvent(t)
	require.InDelta(t, 0.5*float64(retainedBoundaryTip), float64(reply.CurrentBlock), 1)
}

func TestSnapshotDownloadProgressReporterNoopWhenDownloadToBlockBelowFirstBoundary(t *testing.T) {
	h := newSeededReporterHarness(t, 0)
	h.cfg.syncConfig.SnapshotDownloadToBlock = 200_000

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	stop(nil, true, 0)

	require.Zero(t, h.downloader.resetCount())
	h.requireNoEvent(t)
	require.Zero(t, h.currentBlock(t))
}

func TestSnapshotDownloadProgressReporterDownloadToBlockAboveTipKeepsTarget(t *testing.T) {
	h := newSeededReporterHarness(t, 0)
	h.cfg.syncConfig.SnapshotDownloadToBlock = 10 * h.expectBlocks

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	t.Cleanup(func() { stop(nil, true, 0) })
	h.downloader.set(500, 1000)

	reply := h.awaitEvent(t)
	require.InDelta(t, 0.5*float64(h.expectBlocks), float64(reply.CurrentBlock), 1)
}

// CL segments (beaconblocks, blobsidecars) are numbered by slot: on chains
// where slots exceed block numbers, a target derived from every .seg would
// report blocks past the EL tip and snap backwards at the success pin.
func TestSnapshotDownloadProgressReporterTargetIgnoresSlotNumberedSegments(t *testing.T) {
	h := newReporterHarness(t, networkname.Bloatnet, 0, &progressDownloader{})
	seedPreverified(t, networkname.Bloatnet, `"v1.1-000000-000800-beaconblocks.seg" = "cc"`)
	const headersTip = 499_999

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	t.Cleanup(func() { stop(nil, true, 0) })
	h.downloader.set(500, 1000)

	reply := h.awaitEvent(t)
	require.InDelta(t, 0.5*float64(headersTip), float64(reply.CurrentBlock), 1)
	require.Equal(t, uint64(headersTip), reply.LastNewBlockSeen)
}

// A successful stop must stay silent too: with no data source there was no
// download shape to bridge, and the pin would fabricate 100%.
func TestSnapshotDownloadProgressReporterNoopWithoutProgressCapability(t *testing.T) {
	h := newReporterHarness(t, networkname.Bloatnet, 499_000, plainDownloader{})
	seedPreverified(t, networkname.Bloatnet)

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	stop(nil, true, testCommitBlock)

	h.requireNoEvent(t)
	require.Zero(t, h.currentBlock(t))
}

// Pins the DisableDownloadE3 no-op documented on the reporter.
func TestSnapshotDownloadProgressReporterNoopWithoutStateSnapshotDownload(t *testing.T) {
	h := newSeededReporterHarness(t, 0)
	br := h.cfg.blockReader.(frozenBlockReader)
	br.freezing = ethconfig.BlocksFreezing{DisableDownloadE3: true}
	h.cfg.blockReader = br

	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	t.Cleanup(func() { stop(nil, true, 0) })
	h.downloader.set(250, 1000)

	require.Zero(t, h.downloader.resetCount())
	h.requireNoEvent(t)
	require.Zero(t, h.currentBlock(t))
}

func TestSnapshotDownloadProgressReporterNoopWithoutKnownTarget(t *testing.T) {
	h := newReporterHarness(t, networkname.Bloatnet, 0, &progressDownloader{})

	h.downloader.set(250, 1000)
	stop := startSnapshotDownloadProgressReporter(t.Context(), h.cfg)
	stop(nil, true, 0)

	require.Zero(t, h.downloader.resetCount())
	h.requireNoEvent(t)
	require.Zero(t, h.currentBlock(t))
}

// In storage-driven mode this stage builds no download requests — the
// orchestrator owns downloads and OtterSync is a wait-and-return. Blocking on
// manifest discovery there holds the stage's RW tx and the exec-module
// semaphore for two minutes and buys nothing, and a deep unwind re-enters the
// stage as a first cycle on every forkchoice, so the wait is paid again each
// time while InsertBlocks starves.
func TestDownloadAndIndexSnapshots_StorageDrivenDoesNotWaitForManifest(t *testing.T) {
	stateReady := make(chan struct{})
	close(stateReady)
	cfg := SnapshotsCfg{
		lifecycleDrivenByStorage: true,
		initialStateReady:        stateReady,
		manifestReady:            make(chan struct{}), // discovery never completes
	}
	s := &StageState{CurrentSyncCycle: CurrentSyncCycleInfo{IsFirstCycle: true}}

	done := make(chan error, 1)
	go func() {
		done <- DownloadAndIndexSnapshotsIfNeed(s, t.Context(), nil, cfg, log.New())
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("stage blocked on manifest discovery although storage owns downloads")
	}
}
func TestSnapshotAdvanceInvalidatesStateChanges(t *testing.T) {
	for _, target := range []uint64{0, 1, 2} {
		t.Run(fmt.Sprint(target), func(t *testing.T) {
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			notifier := shards.NewNotifications(nil)
			cfg := SnapshotsCfg{notifier: notifier}
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, 1))
				require.NoError(t, cfg.advanceExecutionToSnapshot(tx, target))
				progress, err := stages.GetStageProgress(tx, stages.Execution)
				require.NoError(t, err)
				require.Equal(t, max(uint64(1), target), progress)
				return nil
			}))
			batch := notifier.Accumulator.Batch(&types.Header{})
			require.Equal(t, target > 1, batch.StateChangesIncomplete)
		})
	}
}

// The accessor must be rebuilt before the stage saves snapshot hashes and notifies RPC.
func TestDownloadAndIndexSnapshotsRebuildsMissedAccessorBeforeSavingHashes(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	stateDB := temporaltest.NewTestDB(t, dirs)
	tx, sd := temporaltest.NewTestTxSD(t, stateDB)
	addr := common.Address{1}
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, addr[:], accounts.SerialiseV3(&accounts.Account{Nonce: 1}), config3.DefaultStepSize, nil))
	require.NoError(t, sd.Flush(t.Context(), tx))
	require.NoError(t, tx.Commit())
	require.NoError(t, stateDB.(*temporal.DB).BuildFiles(2*config3.DefaultStepSize, math.MaxUint64))
	stateDB.Close()
	accessors, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-accounts.0-1.bt"))
	require.NoError(t, err)
	require.Len(t, accessors, 1)
	require.NoError(t, dir.RemoveFile(accessors[0]))

	db := temporaltest.NewTestDB(t, dirs)
	notADir := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(notADir, nil, 0o600))
	unsavableDirs := dirs
	unsavableDirs.Snap = filepath.Join(notADir, "snapshots")
	cfg := SnapshotsCfg{
		db:          db,
		chainConfig: &chain.Config{ChainName: networkname.Test},
		dirs:        unsavableDirs,
		blockReader: freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles()),
		notifier:    shards.NewNotifications(nil),
	}
	rwTx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()

	s := &StageState{CurrentSyncCycle: CurrentSyncCycleInfo{IsFirstCycle: true}}
	err = DownloadAndIndexSnapshotsIfNeed(s, t.Context(), rwTx, cfg, log.New())
	require.ErrorContains(t, err, "saving snapshot hashes")
	require.FileExists(t, accessors[0])
}
