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
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/shards"
)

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
			blockReader:        frozenBlockReader{frozen: frozen, freezing: ethconfig.BlocksFreezing{ChainName: chainName}},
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
	br.freezing.DisableDownloadE3 = true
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

	seedPreverified(t, networkname.Bloatnet)
	cfg := newManifestStage(t, dirs, ethconfig.BlocksFreezing{ChainName: networkname.Bloatnet}, chainspec.Bloatnet.Config.Copy(), &manifestDownloader{})
	notADir := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(notADir, nil, 0o600))
	cfg.dirs.Snap = filepath.Join(notADir, "snapshots")
	rwTx, err := cfg.db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()

	s := &StageState{CurrentSyncCycle: CurrentSyncCycleInfo{IsFirstCycle: true}}
	err = DownloadAndIndexSnapshotsIfNeed(s, t.Context(), rwTx, cfg, log.New())
	require.ErrorContains(t, err, "saving snapshot hashes")
	require.FileExists(t, accessors[0])
}

func withSnapshotRegistry(t *testing.T, run func(*testing.T)) {
	t.Helper()
	const key = "ERIGON_SNAPSHOT_STAGE_TEST"
	if os.Getenv(key) == t.Name() {
		run(t)
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$", "-test.timeout=90s")
	cmd.Env = append(os.Environ(), key+"="+t.Name(), "TMPDIR="+t.TempDir())
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
}

type stageManifest []dbservices.DownloadRequest

func blockManifest(end, seed int) stageManifest {
	var files stageManifest
	for i, kind := range []string{"headers", "bodies", "transactions"} {
		files = append(files, dbservices.DownloadRequest{
			Path:        fmt.Sprintf("v1.1-000000-%06d-%s.seg", end, kind),
			TorrentHash: fmt.Sprintf("%040x", seed+i),
		})
	}
	return append(files, dbservices.DownloadRequest{
		Path: "history/v2.0-accounts.0-16.v", TorrentHash: fmt.Sprintf("%040x", seed+3),
	})
}

func (m stageManifest) toml() []byte {
	var b strings.Builder
	for _, item := range m {
		fmt.Fprintf(&b, "%q = %q\n", item.Path, item.TorrentHash)
	}
	return []byte(b.String())
}

type manifestDownloader struct {
	progressDownloader
	requests map[string]stageManifest
	onFull   func()
}

func (d *manifestDownloader) Download(_ context.Context, req *downloaderproto.DownloadRequest) error {
	if d.requests == nil {
		d.requests = make(map[string]stageManifest)
	}
	for _, item := range req.Items {
		if item.GetTorrentHash().GetHi() == nil {
			return fmt.Errorf("missing torrent hash for %q", item.GetPath())
		}
		d.requests[req.LogTarget] = append(d.requests[req.LogTarget], dbservices.DownloadRequest{
			Path: item.Path, TorrentHash: fmt.Sprintf("%x", gointerfaces.ConvertH160toAddress(item.TorrentHash)),
		})
	}
	if req.LogTarget == "snapshots" && d.onFull != nil {
		d.onFull()
	}
	return nil
}

func (d *manifestDownloader) checkRequests(t *testing.T, want stageManifest) {
	t.Helper()
	if len(d.requests) != 2 {
		t.Errorf("got %d download phases with items, want 2", len(d.requests))
	}
	byPath := func(a, b dbservices.DownloadRequest) int { return strings.Compare(a.Path, b.Path) }
	for phase, expected := range map[string]stageManifest{"header-chain": want[:2], "snapshots": want} {
		got := d.requests[phase]
		if len(got) != len(expected) {
			t.Errorf("%s request got %d items, want %d", phase, len(got), len(expected))
			continue
		}
		expected = slices.Clone(expected)
		slices.SortFunc(expected, byPath)
		slices.SortFunc(got, byPath)
		for i, item := range expected {
			if got[i] != item {
				t.Errorf("%s request got %v, want %v", phase, got[i], item)
				break
			}
		}
	}
}

func newManifestStage(t *testing.T, dirs datadir.Dirs, freezing ethconfig.BlocksFreezing, cc *chain.Config, downloader dbservices.DownloaderClient) SnapshotsCfg {
	t.Helper()
	logger := log.New()
	blocks := blocksnapshots.NewRoSnapshots(freezing, dirs.Snap, logger)
	t.Cleanup(blocks.Close)
	require.NoError(t, blocks.OpenFolder())
	reader := freezeblocks.NewBlockReader(blocks)
	agg := state.NewTest(dirs).MustOpen(t.Context())
	db, err := temporal.New(mdbxtest.NewChainDB(t, dirs.Chaindata), agg, blocks)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	require.NoError(t, db.OpenStateSnapshots(t.Context()))
	cfg := ethconfig.Defaults
	cfg.Snapshot = freezing
	retire := freezeblocks.NewBlockRetire(t.Context(), 1, dirs, reader, nil, db, cc, &cfg, nil, nil, logger)
	t.Cleanup(retire.Close)
	return StageSnapshotsCfg(db, cc, ethconfig.Sync{}, dirs, retire, downloader, reader,
		shards.NewNotifications(nil), false, false, 0, false, prune.ArchiveMode, nil, nil)
}

func runManifestStage(t *testing.T, cfg SnapshotsCfg) {
	t.Helper()
	s := &StageState{ID: stages.Snapshots, CurrentSyncCycle: CurrentSyncCycleInfo{IsFirstCycle: true}}
	require.False(t, cfg.blockReader.Snapshots().DownloadReady())
	require.NoError(t, cfg.db.Update(t.Context(), func(tx kv.RwTx) error {
		return SpawnStageSnapshots(s, t.Context(), tx, cfg, log.New())
	}))
	require.True(t, cfg.blockReader.Snapshots().DownloadReady())
}

func checkManifestBytes(t *testing.T, source string, got []byte, want stageManifest) {
	t.Helper()
	expected := want.toml()
	if !bytes.Equal(got, expected) {
		first, _, _ := strings.Cut(string(got), "\n")
		wantFirst, _, _ := strings.Cut(string(expected), "\n")
		t.Errorf("%s got %d bytes starting with %q, want %d bytes starting with %q", source, len(got), first, len(expected), wantFirst)
	}
}

func checkSavedManifest(t *testing.T, dirs datadir.Dirs, want stageManifest) {
	t.Helper()
	got, err := os.ReadFile(dirs.PreverifiedPath())
	require.NoError(t, err)
	checkManifestBytes(t, "saved preverified.toml", got, want)
}

func checkNoManifest(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	got, err := os.ReadFile(dirs.PreverifiedPath())
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("unexpected preverified.toml (%d bytes), read error %v", len(got), err)
	}
}

func TestSnapshotStageRequestsAndSavesPublicManifest(t *testing.T) {
	withSnapshotRegistry(t, func(t *testing.T) {
		require.Equal(t, chainspec.Mainnet.GenesisHash, chainspec.Bloatnet.GenesisHash)
		manifests := map[string]stageManifest{
			networkname.Mainnet:  blockManifest(500, 100),
			networkname.Bloatnet: blockManifest(100, 200),
			networkname.Sepolia:  blockManifest(10, 300),
		}
		for name, files := range manifests {
			require.NoError(t, snapcfg.SetToml(name, files.toml(), false))
		}
		override := chainspec.Sepolia.Config.Copy()
		override.ChainName = "private-override"
		unnamed := chainspec.Sepolia.Config.Copy()
		unnamed.ChainName = ""
		for _, tc := range []struct {
			public string
			config *chain.Config
		}{
			{networkname.Mainnet, chainspec.Mainnet.Config},
			{networkname.Mainnet, chainspec.Bloatnet.Config},
			{networkname.Bloatnet, chainspec.Mainnet.Config},
			{networkname.Sepolia, override},
			{networkname.Sepolia, unnamed},
		} {
			t.Run(tc.public+"/"+tc.config.ChainName, func(t *testing.T) {
				d := &manifestDownloader{}
				dirs := datadir.New(t.TempDir())
				cc := tc.config.Copy()
				runManifestStage(t, newManifestStage(t, dirs, ethconfig.BlocksFreezing{ChainName: tc.public}, cc, d))
				assert.Equal(t, tc.config.ChainName, cc.ChainName)
				d.checkRequests(t, manifests[tc.public])
				checkSavedManifest(t, dirs, manifests[tc.public])
			})
		}
	})
}

func TestCustomSnapshotStageRequestsAndSavesNoPublicManifest(t *testing.T) {
	withSnapshotRegistry(t, func(t *testing.T) {
		for i, spec := range []chainspec.Spec{chainspec.Mainnet, chainspec.Sepolia} {
			files := blockManifest(100, 400+10*i)
			require.NoError(t, snapcfg.SetToml(spec.Name, files.toml(), false))
			t.Run(spec.Name, func(t *testing.T) {
				d := &manifestDownloader{}
				dirs := datadir.New(t.TempDir())
				runManifestStage(t, newManifestStage(t, dirs, ethconfig.BlocksFreezing{ChainName: spec.Name}, spec.Config.Copy(), d))
				d.checkRequests(t, files)
				assert.Equal(t, 1, d.resetCount())
				checkSavedManifest(t, dirs, files)
			})
		}
		for _, cc := range []*chain.Config{chainspec.Mainnet.Config, chainspec.Sepolia.Config, {ChainName: "private"}, {}} {
			t.Run("custom/config="+cc.ChainName, func(t *testing.T) {
				d := &manifestDownloader{}
				dirs := datadir.New(t.TempDir())
				runManifestStage(t, newManifestStage(t, dirs, ethconfig.BlocksFreezing{}, cc.Copy(), d))
				assert.Empty(t, d.requests, "custom chain requested public items")
				assert.Zero(t, d.resetCount(), "custom chain started public progress")
				checkNoManifest(t, dirs)
			})
		}
	})
}

type skippedDownload struct {
	mode     string
	spec     *chainspec.Spec
	freezing ethconfig.BlocksFreezing
}

func (tc skippedDownload) run(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	var downloader dbservices.DownloaderClient
	if tc.freezing.NoDownloader || tc.freezing.DisableDownloadE3 {
		downloader = &manifestDownloader{}
	}
	tc.freezing.ChainName = tc.spec.Name
	runManifestStage(t, newManifestStage(t, dirs, tc.freezing, tc.spec.Config.Copy(), downloader))
}

func forSkippedDownloads(t *testing.T, check func(*testing.T, skippedDownload)) {
	t.Helper()
	withSnapshotRegistry(t, func(t *testing.T) {
		for _, tc := range []skippedDownload{
			{"nil", &chainspec.Mainnet, ethconfig.BlocksFreezing{}},
			{"NoDownloader", &chainspec.Sepolia, ethconfig.BlocksFreezing{NoDownloader: true}},
			{"DisableDownloadE3", &chainspec.Bloatnet, ethconfig.BlocksFreezing{DisableDownloadE3: true}},
		} {
			t.Run(tc.mode, func(t *testing.T) { check(t, tc) })
		}
	})
}

func downloadPublishedManifest(t *testing.T, dirs datadir.Dirs, spec chainspec.Spec, files stageManifest) {
	t.Helper()
	source := filepath.Join(t.TempDir(), spec.Name+".toml")
	require.NoError(t, os.WriteFile(source, files.toml(), 0o600))
	t.Setenv(snapcfg.RemotePreverifiedEnvKey, source)
	require.NoError(t, downloadercfg.LoadSnapshotsHashes(t.Context(), dirs, spec.Name, ""))
	checkManifestBytes(t, "loaded manifest", snapcfg.GetToml(spec.Name), files)
	d := &manifestDownloader{}
	runManifestStage(t, newManifestStage(t, dirs, ethconfig.BlocksFreezing{ChainName: spec.Name}, spec.Config.Copy(), d))
	d.checkRequests(t, files)
	checkSavedManifest(t, dirs, files)
}

func TestSkippedSnapshotDownloadDoesNotPinManifestOnRestart(t *testing.T) {
	forSkippedDownloads(t, func(t *testing.T, tc skippedDownload) {
		spec := *tc.spec
		next := blockManifest(500, 600)
		for _, loaded := range []bool{false, true} {
			t.Run(fmt.Sprintf("loaded=%t", loaded), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				if loaded {
					require.NoError(t, snapcfg.SetToml(spec.Name, blockManifest(100, 500).toml(), false))
				} else {
					require.Empty(t, snapcfg.GetToml(spec.Name))
				}
				t.Run("skip", func(t *testing.T) {
					tc.run(t, dirs)
					checkNoManifest(t, dirs)
				})
				t.Run("restart", func(t *testing.T) {
					downloadPublishedManifest(t, dirs, spec, next)
				})
			})
		}
		t.Run("fresh", func(t *testing.T) {
			downloadPublishedManifest(t, datadir.New(t.TempDir()), spec, next)
		})
	})
}

func TestSkippedSnapshotDownloadPreservesExistingManifest(t *testing.T) {
	forSkippedDownloads(t, func(t *testing.T, tc skippedDownload) {
		spec := *tc.spec
		dirs := datadir.New(t.TempDir())
		original := blockManifest(100, 800)
		t.Run("download", func(t *testing.T) {
			downloadPublishedManifest(t, dirs, spec, original)
		})
		require.NoError(t, snapcfg.SetToml(spec.Name, blockManifest(500, 900).toml(), false))
		tc.run(t, dirs)
		checkSavedManifest(t, dirs, original)
	})
}

func TestSnapshotStageProgressUsesPublicHeaderTip(t *testing.T) {
	withSnapshotRegistry(t, func(t *testing.T) {
		snapshotDownloadProgressInterval = 5 * time.Millisecond
		require.NoError(t, snapcfg.SetToml(networkname.Mainnet, blockManifest(500, 100).toml(), false))
		require.NoError(t, snapcfg.SetToml(networkname.Bloatnet, blockManifest(100, 200).toml(), false))
		for _, tc := range []struct {
			public string
			config *chain.Config
			tip    uint64
		}{
			{networkname.Mainnet, chainspec.Mainnet.Config, 499_999},
			{networkname.Mainnet, chainspec.Bloatnet.Config, 499_999},
			{networkname.Bloatnet, chainspec.Mainnet.Config, 99_999},
		} {
			t.Run(tc.public+"/"+tc.config.ChainName, func(t *testing.T) {
				d := &manifestDownloader{}
				cfg := newManifestStage(t, datadir.New(t.TempDir()), ethconfig.BlocksFreezing{ChainName: tc.public}, tc.config.Copy(), d)
				events, cancel := cfg.notifier.Events.AddSyncStateSubscription()
				defer cancel()
				var tip uint64
				d.onFull = func() {
					if d.resetCount() != 0 {
						d.set(1, 2)
						tip = (&reporterHarness{events: events}).awaitEvent(t).LastNewBlockSeen
					}
				}
				runManifestStage(t, cfg)
				require.Equal(t, tc.tip, tip, "public %s progress tip = %d", tc.public, tip)
			})
		}
	})
}

func TestSnapshotStageBlobWindowUsesPublicName(t *testing.T) {
	withSnapshotRegistry(t, func(t *testing.T) {
		el := blockManifest(100, 700)
		blobs := stageManifest{
			{Path: "v1.1-008720-008730-blobsidecars.seg", TorrentHash: strings.Repeat("a", 40)},
			{Path: "v1.1-008730-008740-blobsidecars.seg", TorrentHash: strings.Repeat("b", 40)},
			{Path: "v1.1-008860-008870-blobsidecars.seg", TorrentHash: strings.Repeat("c", 40)},
			{Path: "v1.1-008990-009000-blobsidecars.seg", TorrentHash: strings.Repeat("d", 40)},
		}
		files := slices.Concat(el, blobs)
		for _, name := range []string{networkname.Sepolia, networkname.Gnosis} {
			require.NoError(t, snapcfg.SetToml(name, files.toml(), false))
		}
		for _, tc := range []struct {
			public string
			config *chain.Config
			window uint64
			first  int
		}{
			{networkname.Sepolia, chainspec.Sepolia.Config, 131_104, 2},
			{networkname.Sepolia, chainspec.Gnosis.Config, 131_104, 2},
			{networkname.Gnosis, chainspec.Sepolia.Config, 262_160, 1},
			{"", chainspec.Sepolia.Config, math.MaxUint64, 0},
			{"", chainspec.Gnosis.Config, math.MaxUint64, 0},
		} {
			t.Run(tc.config.ChainName+"/public="+tc.public, func(t *testing.T) {
				d := &manifestDownloader{}
				cfg := newManifestStage(t, datadir.New(t.TempDir()), ethconfig.BlocksFreezing{ChainName: tc.public}, tc.config.Copy(), d)
				cfg.caplin, cfg.blobs, cfg.blobsFromSlot = true, true, 9_000_000
				got := snapshotBlobRetention(cfg).ServeWindowSlots
				assert.Equal(t, tc.window, got, "public %q blob window = %d slots", tc.public, got)
				runManifestStage(t, cfg)
				if tc.public == "" {
					assert.Empty(t, d.requests)
				} else {
					d.checkRequests(t, slices.Concat(el, blobs[tc.first:]))
				}
			})
		}
	})
}

func TestSnapshotStageWithoutLoadedManifestDoesNotSaveHashes(t *testing.T) {
	withSnapshotRegistry(t, func(t *testing.T) {
		for _, spec := range []chainspec.Spec{chainspec.Sepolia, chainspec.Mainnet} {
			t.Run(spec.Name, func(t *testing.T) {
				require.Empty(t, snapcfg.GetToml(spec.Name))
				dirs := datadir.New(t.TempDir())
				d := &manifestDownloader{}
				runManifestStage(t, newManifestStage(t, dirs, ethconfig.BlocksFreezing{ChainName: spec.Name}, spec.Config.Copy(), d))
				assert.Empty(t, d.requests)
				checkNoManifest(t, dirs)
				downloadPublishedManifest(t, datadir.New(t.TempDir()), spec, blockManifest(100, 1200))
			})
		}
	})
}

func TestSnapshotStageDoesNotPinEmptyTOML(t *testing.T) {
	withSnapshotRegistry(t, func(t *testing.T) {
		spec := chainspec.Hoodi
		dirs := datadir.New(t.TempDir())
		source := filepath.Join(t.TempDir(), "hoodi.toml")
		t.Setenv(snapcfg.RemotePreverifiedEnvKey, source)
		require.NoError(t, os.WriteFile(source, []byte("\n"), 0o600))
		require.NoError(t, downloadercfg.LoadSnapshotsHashes(t.Context(), dirs, spec.Name, ""))
		d := &manifestDownloader{}
		runManifestStage(t, newManifestStage(t, dirs, ethconfig.BlocksFreezing{ChainName: spec.Name}, spec.Config.Copy(), d))
		require.Empty(t, d.requests)
		checkNoManifest(t, dirs)

		require.NoError(t, os.WriteFile(source, blockManifest(100, 42).toml(), 0o600))
		require.NoError(t, downloadercfg.LoadSnapshotsHashes(t.Context(), dirs, spec.Name, ""))
		cfg, known := snapcfg.KnownCfg(spec.Name)
		require.True(t, known)
		require.Equal(t, uint64(99_999), cfg.ExpectBlocks, "restart with local=%t", cfg.Local)
	})
}

func TestSnapshotStageReaderSelectsManifestInSyncSnapshots(t *testing.T) {
	withSnapshotRegistry(t, func(t *testing.T) {
		mainnet := blockManifest(100, 1000)
		bloatnet := blockManifest(100, 1100)
		require.NoError(t, snapcfg.SetToml(networkname.Mainnet, mainnet.toml(), false))
		require.NoError(t, snapcfg.SetToml(networkname.Bloatnet, bloatnet.toml(), false))
		for _, tc := range []struct {
			public string
			config *chain.Config
			want   stageManifest
		}{
			{networkname.Mainnet, chainspec.Mainnet.Config, mainnet},
			{networkname.Mainnet, chainspec.Bloatnet.Config, mainnet},
			{networkname.Bloatnet, chainspec.Mainnet.Config, bloatnet},
			{"", chainspec.Mainnet.Config, nil},
			{"", chainspec.Bloatnet.Config, nil},
		} {
			t.Run(tc.config.ChainName+"/public="+tc.public, func(t *testing.T) {
				d := &manifestDownloader{}
				cfg := newManifestStage(t, datadir.New(t.TempDir()), ethconfig.BlocksFreezing{ChainName: tc.public}, tc.config.Copy(), d)
				require.NoError(t, cfg.db.Update(t.Context(), func(tx kv.RwTx) error {
					for _, phase := range []string{"header-chain", "snapshots"} {
						err := snapshotsync.SyncSnapshots(t.Context(), "test", phase, phase == "header-chain",
							false, false, snapshotsync.BlobRetention{}, cfg.prune, snapshotsync.NoCaplin, tx,
							cfg.blockReader, tc.config.Copy(), d, cfg.syncConfig, config3.DefaultStepSize, cfg.dirs)
						if err != nil {
							return err
						}
					}
					return nil
				}))
				if tc.want == nil {
					assert.Empty(t, d.requests, "custom reader requested public items")
				} else {
					d.checkRequests(t, tc.want)
				}
			})
		}
	})
}
