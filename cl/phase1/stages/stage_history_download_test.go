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

package stages

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/envelope_history"
	"github.com/erigontech/erigon/cl/phase1/execution_client/block_collector"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingBlobHistoryDownloader struct {
	mu       sync.Mutex
	headSlot uint64
	notify   *network.BlobBackfilledNotifier
	started  bool
}

func (d *recordingBlobHistoryDownloader) SetHeadSlot(slot uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.headSlot = slot
}

func (d *recordingBlobHistoryDownloader) SetNotifyBlobBackfilled(notify *network.BlobBackfilledNotifier) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.notify = notify
}

func (d *recordingBlobHistoryDownloader) Start() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.started = true
}

func TestBlobHistoryDownloadStartsOnlyAfterBlockHistoryFinishes(t *testing.T) {
	downloader := &recordingBlobHistoryDownloader{}

	startBlobHistoryDownload(false, downloader, 99, func(bool) {})
	require.False(t, downloader.started)
	require.Zero(t, downloader.headSlot)
	require.Nil(t, downloader.notify)

	startBlobHistoryDownload(true, downloader, 99, func(bool) {})
	require.True(t, downloader.started)
	require.Equal(t, uint64(99), downloader.headSlot)
	require.NotNil(t, downloader.notify)
}

func historyAntiquary(t *testing.T, cfg *clparams.BeaconChainConfig, caplin clparams.CaplinConfig, genesis *state.CachingBeaconState) *antiquary.Antiquary {
	t.Helper()
	if genesis == nil {
		genesis = state.New(cfg)
		genesis.SetVersion(cfg.GetCurrentStateVersion(0))
	}
	r := caplin.Retention
	return antiquary.NewAntiquary(t.Context(), nil, genesis, nil, cfg, datadir.Dirs{}, nil, nil, nil, nil, nil, nil, log.New(), r.States, r.Blocks, r.Sidecars.Archive, caplin.SnapshotGenerationEnabled, r.Sidecars.Slot, nil, nil)
}

func TestHistoryDownloadDoesNotEnableBlobSnapshotsForSidecarDistance(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sidecars   clparams.CaplinFloor
		immediate  bool
		wantNotify bool
	}{
		{"distance", clparams.CaplinFloor{Distance: 200_000}, false, false},
		{"immediate", clparams.CaplinFloor{}, true, true},
		{"archive", clparams.CaplinFloor{Archive: true}, false, true},
		{"bounded archive", clparams.CaplinFloor{Archive: true, Slot: 9_000_000}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			beacon := &clparams.MainnetBeaconConfig
			caplin := clparams.CaplinConfig{
				Retention:                 clparams.CaplinRetention{Blocks: true, Sidecars: tc.sidecars},
				ImmediateBlobsBackfilling: tc.immediate,
				SnapshotGenerationEnabled: true,
			}
			blobs := &recordingBlobHistoryDownloader{}
			require.NoError(t, SpawnStageHistoryDownload(StageHistoryReconstructionCfg{
				beaconCfg: beacon, caplinConfig: caplin, antiquary: historyAntiquary(t, beacon, caplin, nil),
				downloader: &failingHistoryDownloader{finished: true}, blobDownloader: blobs, logger: log.New(),
			}, t.Context(), log.New()))
			require.True(t, blobs.started)
			require.Equal(t, tc.wantNotify, blobs.notify != nil)
		})
	}
}

func TestBlobHistoryDownloaderStartsForASidecarDistance(t *testing.T) {
	beacon := &clparams.MainnetBeaconConfig
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, beacon)
	for _, tc := range []struct {
		name      string
		distance  uint64
		immediate bool
		wantStart bool
	}{
		{name: "default"},
		{name: "distance above one window", distance: 300_000, wantStart: true},
		{name: "immediate backfill", immediate: true, wantStart: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caplin := clparams.CaplinConfig{ImmediateBlobsBackfilling: tc.immediate}
			caplin.Retention.Sidecars.Distance = tc.distance
			cfg := ClStagesCfg(t.Context(), nil, nil, clock, beacon, nil, nil, nil, nil, nil, nil,
				datadir.New(t.TempDir()), caplin, nil, nil, nil, nil, nil)
			t.Cleanup(func() { require.NoError(t, cfg.Close()) })

			cfg.blobDownloader.Start()
			require.Equal(t, tc.wantStart, cfg.blobDownloader.Running())
			require.NoError(t, cfg.Close())
			require.False(t, cfg.blobDownloader.Running())
			cfg.blobDownloader.Start()
			require.False(t, cfg.blobDownloader.Running())
		})
	}
}

type blobBackfillBlockReader struct {
	freezeblocks.BeaconSnapshotReader
	slots  []uint64
	blocks map[uint64]*cltypes.SignedBeaconBlock
}

func (r *blobBackfillBlockReader) ReadBeaconBlockBodyBySlot(_ context.Context, _ kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	r.slots = append(r.slots, slot)
	return r.blocks[slot], nil
}

func (r *blobBackfillBlockReader) ReadBlindedBlockBySlot(_ context.Context, _ kv.Tx, slot uint64) (*cltypes.SignedBlindedBeaconBlock, error) {
	return r.blocks[slot].Blinded()
}

func TestSidecarDistanceSkipsEndpointRequestsBelowTheBlobFloor(t *testing.T) {
	const head = uint64(100)
	beacon := clparams.MainnetBeaconConfig
	beacon.AltairForkEpoch, beacon.BellatrixForkEpoch, beacon.CapellaForkEpoch = 0, 0, 0
	beacon.DenebForkEpoch, beacon.ElectraForkEpoch, beacon.FuluForkEpoch = 0, 0, 1
	beacon.MinEpochsForBlobSidecarsRequests = 2
	beacon.MinEpochsForDataColumnSidecarsRequests = 2
	clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix())-head*beacon.SecondsPerSlot, common.Hash{}, &beacon)
	client := rpc.NewBeaconRpcP2P(t.Context(), &statusSentinel{}, &beacon, clock)
	store := &forkchoice.ForkChoiceStore{}
	store.SetSynced(true)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	dirs := datadir.New(t.TempDir())
	snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &beacon, dirs, log.New())
	t.Cleanup(snapshots.Close)
	blobs := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	reader := &blobBackfillBlockReader{blocks: make(map[uint64]*cltypes.SignedBeaconBlock)}
	commitment, err := kzg.Ctx().BlobToKZGCommitment(&goethkzg.Blob{}, 0)
	require.NoError(t, err)
	roots := make(map[uint64]common.Hash)
	for _, slot := range []uint64{31, 32, 63} {
		block := cltypes.NewSignedBeaconBlock(&beacon, beacon.GetCurrentStateVersion(slot/beacon.SlotsPerEpoch))
		block.Block.Slot = slot
		block.Block.Body.ExecutionPayload.BlockHash = common.Hash{1}
		block.GetBlobKzgCommitments().Append((*cltypes.KZGCommitment)(&commitment))
		reader.blocks[slot] = block
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		roots[slot] = root
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.MarkRootCanonical(tx, slot, root)
		}))
	}
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.NotContains(t, r.URL.Path, roots[31].Hex())
		if !strings.Contains(r.URL.Path, "/eth/v1/beacon/blobs/") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		requests.Add(1)
		if err := json.NewEncoder(w).Encode(map[string]any{"data": []*cltypes.Blob{{}}}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(srv.Close)
	caplin := clparams.CaplinConfig{BlobsBackfillEndpoints: []string{srv.URL}}
	caplin.Retention.Sidecars.Distance = 96
	cfg := ClStagesCfg(t.Context(), client, nil, clock, &beacon, nil, nil, store, db, snapshots, reader,
		dirs, caplin, nil, nil, blobs, nil, nil)
	t.Cleanup(func() { require.NoError(t, cfg.Close()) })
	var completed atomic.Bool
	startBlobHistoryDownload(true, cfg.blobDownloader, head, completed.Store)
	require.Eventually(t, completed.Load, 10*time.Second, time.Millisecond)
	require.Equal(t, int32(2), requests.Load(), "backfill completed")
	for slot, root := range roots {
		exists, err := blobs.BlobSidecarExists(t.Context(), slot, root, 0)
		require.NoError(t, err)
		require.Equal(t, slot >= 32, exists, "slot %d", slot)
	}
}

func TestClStagesCfgBackfillsOneWindowForSidecarDistance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const head = uint64(100)
		beacon := clparams.MainnetBeaconConfig
		beacon.DenebForkEpoch = 0
		beacon.MinEpochsForBlobSidecarsRequests = 1
		beacon.MinEpochsForDataColumnSidecarsRequests = 1
		clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix())-head*beacon.SecondsPerSlot, common.Hash{}, &beacon)
		client := rpc.NewBeaconRpcP2P(t.Context(), &statusSentinel{}, &beacon, clock)
		store := &forkchoice.ForkChoiceStore{}
		store.SetSynced(true)
		db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
		dirs := datadir.New(t.TempDir())
		snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &beacon, dirs, log.New())
		t.Cleanup(snapshots.Close)
		reader := &blobBackfillBlockReader{}
		var caplin clparams.CaplinConfig
		caplin.Retention.Sidecars.Distance = 48
		cfg := ClStagesCfg(t.Context(), client, nil, clock, &beacon, nil, nil, store, db, snapshots, reader,
			dirs, caplin, nil, nil, nil, nil, nil)
		t.Cleanup(func() { require.NoError(t, cfg.Close()) })

		cfg.blobDownloader.SetHeadSlot(head)
		cfg.blobDownloader.Start()
		synctest.Wait()

		require.NotEmpty(t, reader.slots)
		require.Equal(t, beacon.BlobSidecarServeRangeStartSlot(head), slices.Min(reader.slots))
	})
}

func TestBlobBackfillStartsAtCurrentHeadWhenAheadOfCheckpoint(t *testing.T) {
	require.Equal(t, uint64(201), blobBackfillStartSlot(100, 200))
	require.Equal(t, uint64(101), blobBackfillStartSlot(100, 50))
}

func TestBlobHistoryDownloadIgnoresNilConfiguredDownloader(t *testing.T) {
	var downloader *network.BlobHistoryDownloader
	require.NotPanics(t, func() {
		startBlobHistoryDownload(true, downloader, 99, func(bool) {})
	})
}

type failingHistoryDownloader struct {
	err                              error
	finished                         bool
	gloasEnvelopeSignatureVerifiable bool
}

func (d *failingHistoryDownloader) Finished() bool                             { return d.finished }
func (*failingHistoryDownloader) Processed() uint64                            { return 0 }
func (*failingHistoryDownloader) Progress() uint64                             { return 1 }
func (d *failingHistoryDownloader) RequestMore(context.Context) error          { return d.err }
func (*failingHistoryDownloader) SetBlockChecker(network.BlockChecker)         {}
func (*failingHistoryDownloader) SetBlockReader(network.BeaconBlockBodyReader) {}
func (*failingHistoryDownloader) SetExpectedRoot(common.Hash)                  {}
func (*failingHistoryDownloader) SetNeverSkip(bool)                            {}
func (*failingHistoryDownloader) SetOnNewBlock(network.OnNewBlock)             {}
func (*failingHistoryDownloader) SetOnInitialGloasBlock(common.Hash, func(*cltypes.SignedBeaconBlock) error) {
}
func (*failingHistoryDownloader) SetSlotToDownload(uint64)                {}
func (*failingHistoryDownloader) SetStoredBlockFloor(uint64, common.Hash) {}
func (*failingHistoryDownloader) IsGenesisChild(common.Hash) bool         { return false }
func (*failingHistoryDownloader) SetThrottle(time.Duration)               {}
func (d *failingHistoryDownloader) GloasEnvelopeSignatureVerifiable(*cltypes.SignedBeaconBlock, *cltypes.SignedExecutionPayloadEnvelope) bool {
	return d.gloasEnvelopeSignatureVerifiable
}

// clampProgress must never report a total below processed nor underflow, even
// when the floor and current counters drift past the frozen highestBlockSeen.
// The last case mirrors the field report where the live EL head advanced past
// the frozen top and previously underflowed the denominator to ~2^64.
func TestClampProgress(t *testing.T) {
	cases := []struct {
		name                     string
		highest, floor, current  uint64
		wantProcessed, wantTotal uint64
	}{
		{"normal", 100, 20, 60, 40, 80},
		{"floor above top", 100, 150, 60, 40, 40},
		{"current above top", 100, 20, 200, 0, 80},
		{"current below floor grows total", 100, 20, 5, 95, 95},
		{"el head past frozen tip", 23_000_000, 23_123_953, 22_983_559, 16_441, 16_441},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			processed, total := clampProgress(tc.highest, tc.floor, tc.current)
			if processed != tc.wantProcessed || total != tc.wantTotal {
				t.Fatalf("clampProgress(%d,%d,%d) = (%d,%d), want (%d,%d)",
					tc.highest, tc.floor, tc.current, processed, total, tc.wantProcessed, tc.wantTotal)
			}
			if processed > total {
				t.Fatalf("processed (%d) exceeds total (%d)", processed, total)
			}
		})
	}
}

type countingHistoryDownloader struct {
	failingHistoryDownloader
	progress, processed uint64
}

func (d *countingHistoryDownloader) Processed() uint64 { return d.processed }
func (d *countingHistoryDownloader) Progress() uint64  { return d.progress }

func TestHistoryDownloadRateIgnoresSkippedSlots(t *testing.T) {
	d := &countingHistoryDownloader{progress: 20, processed: 5}
	start := time.Unix(1000, 0)
	now := start.Add(10 * time.Second)

	d.progress = 9
	speed, nextStart, nextProcessed := historyDownloadRate(d, start, 5, now)
	require.Zero(t, speed, "skipped slots must not count as speed")
	require.Equal(t, start, nextStart)
	require.Equal(t, uint64(5), nextProcessed)

	d.processed = 25
	speed, _, _ = historyDownloadRate(d, start, 5, now)
	require.InDelta(t, 2.0, speed, 1e-9)
}

func TestHistoryDownloadRateRestartsAboveThousandPerSecond(t *testing.T) {
	d := &countingHistoryDownloader{processed: 20_005}
	start := time.Unix(1000, 0)
	now := start.Add(10 * time.Second)

	speed, nextStart, nextProcessed := historyDownloadRate(d, start, 5, now)
	require.Zero(t, speed)
	require.Equal(t, now, nextStart)
	require.Equal(t, uint64(20_005), nextProcessed)
}

// Post-merge the EL block number exceeds the beacon slot, so a snapshot-gap
// floor must be compared against EL block progress, not the slot.
func TestELBackfillFinished_GapUsesBlockNotSlot(t *testing.T) {
	const (
		bellatrixSlot = uint64(4_636_672) // a real beacon-slot floor
		frozenBlock   = uint64(25_073_000)
		headSlot      = uint64(14_460_640)
		headBlock     = uint64(25_224_522)
	)
	destBlock := frozenBlock - 1

	if elBackfillFinished(headSlot, headBlock, bellatrixSlot, destBlock) {
		t.Fatalf("backfill reported finished at the tip (slot=%d block=%d) while gap down to block %d is unfilled",
			headSlot, headBlock, destBlock)
	}

	// Once EL block progress has descended to the frozen tip, it is finished.
	if !elBackfillFinished(headSlot-150_000, destBlock, bellatrixSlot, destBlock) {
		t.Fatalf("backfill should be finished once EL block progress reaches the frozen tip (block %d)", destBlock)
	}
}

// Without a snapshot gap, the EL block floor is unset and completion is driven
// purely by the beacon-slot floor (normal Deneb backfill toward the merge).
func TestELBackfillFinished_NoGapUsesSlotFloor(t *testing.T) {
	const bellatrixSlot = uint64(4_636_672)
	noBlockFloor := uint64(math.MaxUint64)

	if elBackfillFinished(bellatrixSlot+1, 20_000_000, bellatrixSlot, noBlockFloor) {
		t.Fatal("backfill must continue while still above the beacon-slot floor")
	}
	if !elBackfillFinished(bellatrixSlot, 20_000_000, bellatrixSlot, noBlockFloor) {
		t.Fatal("backfill must finish once the beacon-slot floor is reached")
	}
}

func TestSpawnStageHistoryDownloadReturnsDownloaderFailure(t *testing.T) {
	wantErr := errors.New("canonical successor unavailable")
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	err := SpawnStageHistoryDownload(StageHistoryReconstructionCfg{
		beaconCfg:    &clparams.MainnetBeaconConfig,
		downloader:   &failingHistoryDownloader{err: wantErr},
		startingSlot: 1,
	}, ctx, log.Root())
	require.ErrorIs(t, err, wantErr)
}

func TestWaitForHistoryDownloadJoinsFinishedWorker(t *testing.T) {
	wantErr := errors.New("commit history progress")
	historyDone := make(chan error, 1)
	historyDone <- wantErr

	err := waitForHistoryDownload(t.Context(), StageHistoryReconstructionCfg{
		downloader: &failingHistoryDownloader{finished: true},
	}, 0, historyDone)
	require.ErrorIs(t, err, wantErr)
}

type initialGloasHistoryDownloader struct {
	failingHistoryDownloader
	block   *cltypes.SignedBeaconBlock
	persist func(*cltypes.SignedBeaconBlock) error
}

type oneBlockHistoryDownloader struct {
	failingHistoryDownloader
	block    *cltypes.SignedBeaconBlock
	envelope *cltypes.SignedExecutionPayloadEnvelope
	onBlock  network.OnNewBlock
}

func (d *oneBlockHistoryDownloader) SetOnNewBlock(onBlock network.OnNewBlock) {
	d.onBlock = onBlock
}

func (d *oneBlockHistoryDownloader) RequestMore(context.Context) error {
	if d.onBlock == nil {
		return errors.New("new block callback was not configured")
	}
	if _, err := d.onBlock(d.block, d.envelope); err != nil {
		return err
	}
	return d.err
}

func (d *initialGloasHistoryDownloader) SetOnInitialGloasBlock(_ common.Hash, persist func(*cltypes.SignedBeaconBlock) error) {
	d.persist = persist
}

func (d *initialGloasHistoryDownloader) RequestMore(context.Context) error {
	if d.persist == nil {
		return errors.New("initial Gloas callback was not configured")
	}
	if err := d.persist(d.block); err != nil {
		return err
	}
	return d.err
}

func TestHistoryDownloadPersistsInitialGloasBlockWithoutPayloadClassification(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 0
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	block.Block.Slot = 10
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	t.Cleanup(db.Close)
	stop := errors.New("stop after anchor persistence")
	downloader := &initialGloasHistoryDownloader{failingHistoryDownloader: failingHistoryDownloader{err: stop}, block: block}
	err = SpawnStageHistoryDownload(StageHistoryReconstructionCfg{beaconCfg: &cfg, downloader: downloader, startingRoot: root, startingSlot: 10, indiciesDB: db, logger: log.New()}, t.Context(), log.New())
	require.ErrorIs(t, err, stop)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		got, err := beacon_indicies.ReadCanonicalBlockRoot(tx, 10)
		require.NoError(t, err)
		require.Equal(t, common.Hash(root), got)
		executionHash, err := beacon_indicies.ReadExecutionBlockHash(tx, root)
		require.NoError(t, err)
		require.Equal(t, common.Hash{}, executionHash)
		return nil
	}))
}

func TestWriteDownloadedBlockWritesEnvelopeSignature(t *testing.T) {
	stored := common.Bytes96{1}
	for _, test := range []struct {
		name         string
		inSnapshots  bool
		stored       []byte
		verifiable   bool
		wantReceived bool
	}{
		{name: "snapshot block, unverifiable copy is stored", inSnapshots: true, wantReceived: true},
		{name: "snapshot block, verified copy is stored", inSnapshots: true, verifiable: true, wantReceived: true},
		{name: "database block, unverifiable copy keeps it", stored: stored[:]},
		{name: "snapshot block, unverifiable copy keeps it", inSnapshots: true, stored: stored[:]},
		{name: "database block, verified copy replaces it", stored: stored[:], verifiable: true, wantReceived: true},
		{name: "snapshot block, verified copy replaces it", inSnapshots: true, stored: stored[:], verifiable: true, wantReceived: true},
		{name: "database block, unverifiable copy repairs a wrong length", stored: stored[:95], wantReceived: true},
		{name: "snapshot block, unverifiable copy repairs a wrong length", inSnapshots: true, stored: stored[:95], wantReceived: true},
		{name: "database block, verified copy repairs a wrong length", stored: stored[:95], verifiable: true, wantReceived: true},
		{name: "snapshot block, verified copy repairs a wrong length", inSnapshots: true, stored: stored[:95], verifiable: true, wantReceived: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, _, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
			block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
			block.Block.Slot = bid.Slot
			block.Block.Body.GetSignedExecutionPayloadBid().Message = bid
			blockRoot, err := block.Block.HashSSZ()
			require.NoError(t, err)
			envelope.Message.BeaconBlockRoot = blockRoot
			require.NotEqual(t, stored, envelope.Signature)
			want := stored
			if test.wantReceived {
				want = envelope.Signature
			}
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

			if test.stored != nil {
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return tx.Put(kv.ExecutionPayloadEnvelopeSignatures, dbutils.BlockBodyKey(block.Block.Slot, blockRoot), test.stored)
				}))
			}
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return writeDownloadedBlock(tx, block, envelope, test.inSnapshots, test.verifiable, false)
			}))
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				storedBlock, err := tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(block.Block.Slot, blockRoot))
				require.NoError(t, err)
				if test.inSnapshots {
					require.Empty(t, storedBlock)
				} else {
					require.NotEmpty(t, storedBlock)
					executionBlockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, blockRoot)
					require.NoError(t, err)
					require.NotNil(t, executionBlockNumber)
					require.Equal(t, envelope.Message.Payload.BlockNumber, *executionBlockNumber)
					executionHash, err := beacon_indicies.ReadExecutionBlockHash(tx, blockRoot)
					require.NoError(t, err)
					require.Equal(t, envelope.Message.Payload.BlockHash, executionHash)
				}
				signature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, block.Block.Slot, blockRoot)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, want, signature)
				return nil
			}))
		})
	}
}

func TestHistoryDownloadEmptyGloasBlockStoresNoEnvelopeSignature(t *testing.T) {
	cfg, _, bid, _, _ := validAnchorEnvelopeFixture(t, 1)
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	block.Block.Slot = bid.Slot
	block.Block.Body.GetSignedExecutionPayloadBid().Message = bid
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	dirs := datadir.New(t.TempDir())
	snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, dirs, log.New())
	t.Cleanup(snapshots.Close)
	stop := errors.New("stop after downloaded block")
	downloader := &oneBlockHistoryDownloader{
		failingHistoryDownloader: failingHistoryDownloader{err: stop},
		block:                    block,
	}

	err = SpawnStageHistoryDownload(StageHistoryReconstructionCfg{
		beaconCfg:    cfg,
		downloader:   downloader,
		startingRoot: blockRoot,
		startingSlot: block.Block.Slot,
		indiciesDB:   db,
		sn:           snapshots,
		logger:       log.New(),
	}, t.Context(), log.New())
	require.ErrorIs(t, err, stop)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		_, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, block.Block.Slot, blockRoot)
		require.NoError(t, err)
		require.False(t, found)
		return nil
	}))
}

type storedHistoryEngine struct{ testExecutionEngine }

func (*storedHistoryEngine) HasBlock(context.Context, common.Hash) (bool, error) { return true, nil }

func sidecarHistory(t *testing.T, version clparams.StateVersion, denseFrom, head uint64) (*clparams.BeaconChainConfig, []*cltypes.SignedBeaconBlock) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	if version == clparams.FuluVersion {
		cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0
	}
	cfg.MinEpochsForBlobSidecarsRequests = 4
	cfg.MinEpochsForDataColumnSidecarsRequests = 4
	cfg.InitializeForkSchedule()
	blocks := make([]*cltypes.SignedBeaconBlock, head+1)
	var parent common.Hash
	for slot := uint64(0); slot <= head; slot++ {
		if slot < denseFrom && slot%500 != 0 {
			continue
		}
		block := cltypes.NewSignedBeaconBlock(&cfg, version)
		block.Block.Slot, block.Block.ParentRoot = slot, parent
		block.Block.Body.ExecutionPayload.BlockNumber = slot
		block.Block.Body.ExecutionPayload.BlockHash = common.BytesToHash(dbutils.EncodeBlockNumber(slot + 1))
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		parent = root
		blocks[slot] = block
	}
	return &cfg, blocks
}

func runStoredHistory(t *testing.T, cfg *clparams.BeaconChainConfig, caplin clparams.CaplinConfig, db kv.RwDB, sn *freezeblocks.CaplinSnapshots, blocks []*cltypes.SignedBeaconBlock, insert bool) []ancestorRequest {
	t.Helper()
	return runHistoryWithPeer(t, StageHistoryReconstructionCfg{
		beaconCfg: cfg, caplinConfig: caplin, indiciesDB: db, sn: sn,
		engine: &storedHistoryEngine{testExecutionEngine{supportInsertion: insert}}, waitForAllRoutines: true,
	}, blocks, 2*time.Second)
}

func runHistoryWithPeer(t *testing.T, stage StageHistoryReconstructionCfg, blocks []*cltypes.SignedBeaconBlock, timeout time.Duration) []ancestorRequest {
	t.Helper()
	var requests []ancestorRequest
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		cfg := stage.beaconCfg
		clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
		peer := &chainTipAncestorSentinel{t: t, clock: clock, cfg: cfg, serve: servingChain(0, blocks...)}
		client := rpc.NewBeaconRpcP2P(ctx, forwardSyncAncestorSentinel{chainTipAncestorSentinel: peer}, cfg, clock)
		d := network.NewBackwardBeaconDownloader(ctx, client, stage.sn, stage.engine, stage.indiciesDB, cfg)
		head := blocks[len(blocks)-1].Block
		root, err := head.HashSSZ()
		require.NoError(t, err)
		stage.downloader, stage.startingSlot, stage.startingRoot = d, head.Slot, root
		if stage.antiquary == nil {
			stage.antiquary = historyAntiquary(t, cfg, stage.caplinConfig, nil)
		}
		stage.blockReader = freezeblocks.NewBeaconSnapshotReader(stage.sn, nil, cfg)
		stage.logger = log.New()
		stage.backfillingThrottling = time.Second
		err = SpawnStageHistoryDownload(stage, ctx, stage.logger)
		synctest.Wait()
		requests = peer.requests
		assert.NoError(t, err, "progress %d, requests %d", d.Progress(), len(requests))
		assert.True(t, d.Finished(), "progress %d, ranges %v", d.Progress(), requests)
	})
	return requests
}

func TestHistoryDownloadNeedsNoGenesisBlockForSidecars(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.DenebVersion, clparams.FuluVersion} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			cfg, chain := sidecarHistory(t, version, 0, 100)
			require.Zero(t, cfg.BlobSidecarServeRangeStartSlot(100))
			require.Zero(t, cfg.DataColumnSidecarServeRangeStartSlot(100))
			sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
			t.Cleanup(sn.Close)
			var caplin clparams.CaplinConfig
			caplin.Retention.Sidecars.Distance = 128
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for _, block := range chain[1:] {
					if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
						return err
					}
				}
				return nil
			}))
			require.Empty(t, runStoredHistory(t, cfg, caplin, db, sn, chain[1:], true))
		})
	}
}

func TestHistoryDownloadFinishesWhenSlotOneIsEmpty(t *testing.T) {
	cfg, chain := sidecarHistory(t, clparams.DenebVersion, 2, 100)
	genesis := state.New(cfg)
	genesis.SetVersion(clparams.DenebVersion)
	bodyRoot, err := cltypes.NewBeaconBody(cfg, clparams.DenebVersion).HashSSZ()
	require.NoError(t, err)
	genesis.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{BodyRoot: bodyRoot})
	root, err := genesis.BlockRoot()
	require.NoError(t, err)
	for _, block := range chain[2:] {
		block.Block.ParentRoot = root
		root, err = block.Block.HashSSZ()
		require.NoError(t, err)
	}
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
	t.Cleanup(sn.Close)
	for _, tc := range []struct {
		name                                        string
		storedGenesis, immediate, download, collect bool
		want                                        int
	}{
		{name: "stored genesis", storedGenesis: true},
		{name: "absent genesis"},
		{name: "immediate backfill", immediate: true, want: 1},
		{name: "download first block", download: true, want: 1},
		{name: "collect first block", collect: true, want: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			if tc.storedGenesis {
				require.NoError(t, writeGenesisBeaconBlock(t.Context(), &Cfg{state: genesis, beaconCfg: cfg, indiciesDB: db}))
			}
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				require.NoError(t, beacon_indicies.MarkRootCanonical(tx, 1, common.Hash{1}))
				if tc.storedGenesis {
					got, err := beacon_indicies.ReadCanonicalBlockRoot(tx, 0)
					require.NoError(t, err)
					require.Equal(t, chain[2].Block.ParentRoot, got)
				}
				for _, b := range chain[2:] {
					if !tc.download || b.Block.Slot != 2 {
						require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, b, true))
					}
				}
				return nil
			}))
			caplin := clparams.CaplinConfig{ImmediateBlobsBackfilling: tc.immediate}
			if !tc.immediate {
				caplin.Retention.Sidecars.Distance = 128
			}
			stage := StageHistoryReconstructionCfg{
				beaconCfg: cfg, caplinConfig: caplin, indiciesDB: db, sn: sn,
				antiquary: historyAntiquary(t, cfg, caplin, genesis), waitForAllRoutines: false,
				engine: &storedHistoryEngine{testExecutionEngine{supportInsertion: true}},
			}
			if tc.collect {
				stage.engine = &testExecutionEngine{supportInsertion: true}
				collector := block_collector.NewPersistentBlockCollector(t.Context(), log.New(), stage.engine, cfg, t.TempDir())
				require.NotNil(t, collector)
				t.Cleanup(func() { require.NoError(t, collector.Close()) })
				stage.executionBlocksCollector = collector
			}
			requests := runHistoryWithPeer(t, stage, chain[2:], 6*time.Second)
			t.Logf("requests %d", len(requests))
			require.Len(t, requests, tc.want)
			if !tc.immediate {
				require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
					root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, 1)
					require.NoError(t, err)
					require.Zero(t, root)
					return nil
				}))
			}
			if tc.collect {
				require.True(t, stage.executionBlocksCollector.HasBlock(2))
			}
		})
	}
}

func TestHistoryDownloadFinishesAtAnEmptyGloasChildOfGenesis(t *testing.T) {
	cfg, _, _, _, _ := validAnchorEnvelopeFixture(t, 1)
	genesis := state.New(cfg)
	genesis.SetVersion(clparams.GloasVersion)
	root, err := genesis.BlockRoot()
	require.NoError(t, err)
	var blocks []*cltypes.SignedBeaconBlock
	for slot := uint64(2); slot <= 3; slot++ {
		b := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
		b.Block.Slot, b.Block.ParentRoot = slot, root
		b.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{byte(slot)}
		root, err = b.Block.HashSSZ()
		require.NoError(t, err)
		blocks = append(blocks, b)
	}
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
	t.Cleanup(sn.Close)
	var caplin clparams.CaplinConfig
	caplin.Retention.Sidecars.Distance = cfg.MinSlotsForBlobsSidecarsRequest()
	requests := runHistoryWithPeer(t, StageHistoryReconstructionCfg{
		beaconCfg: cfg, caplinConfig: caplin, indiciesDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB), sn: sn,
		antiquary: historyAntiquary(t, cfg, caplin, genesis), engine: &testExecutionEngine{supportInsertion: true},
	}, blocks, 6*time.Second)
	require.Len(t, requests, 1)

	t.Run("deferred anchor", func(t *testing.T) {
		db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.MarkRootCanonical(tx, 1, common.Hash{1})
		}))
		requests := runHistoryWithPeer(t, StageHistoryReconstructionCfg{
			beaconCfg: cfg, caplinConfig: caplin, indiciesDB: db, sn: sn,
			antiquary: historyAntiquary(t, cfg, caplin, genesis), engine: &testExecutionEngine{supportInsertion: true},
		}, blocks[:1], 6*time.Second)
		require.Len(t, requests, 1)
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, 1)
			require.NoError(t, err)
			require.Zero(t, root)
			root, err = beacon_indicies.ReadCanonicalBlockRoot(tx, 2)
			require.NoError(t, err)
			require.Equal(t, blocks[1].Block.ParentRoot, root)
			return nil
		}))
	})
}

func TestHistoryDownloadUsesStoredGenesisWhenTheFirstBlockIsAboveTheFloor(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 1, 1, 1, 1
	cfg.InitializeForkSchedule()
	genesis := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
	root, err := genesis.Block.HashSSZ()
	require.NoError(t, err)
	first := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	first.Block.Slot, first.Block.ParentRoot = 33, root
	first.Block.Body.ExecutionPayload.BlockNumber = 1
	first.Block.Body.ExecutionPayload.BlockHash = common.Hash{1}
	require.Equal(t, uint64(32), cfg.BlobSidecarServeRangeStartSlot(first.Block.Slot))
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &cfg, datadir.New(t.TempDir()), log.New())
	t.Cleanup(sn.Close)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, genesis, true))
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, first, true)
	}))
	var caplin clparams.CaplinConfig
	caplin.Retention.Sidecars.Distance = 131_072
	require.Empty(t, runStoredHistory(t, &cfg, caplin, db, sn, []*cltypes.SignedBeaconBlock{first}, true))
}

func TestHistoryDownloadCollectsMissingExecutionBlocksBelowTheSidecarFloor(t *testing.T) {
	cfg, chain := sidecarHistory(t, clparams.DenebVersion, 0, 160)
	floor := cfg.BlobSidecarServeRangeStartSlot(160)
	require.Equal(t, uint64(32), floor)
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
	t.Cleanup(sn.Close)
	engine := &testExecutionEngine{supportInsertion: true}
	collector := block_collector.NewPersistentBlockCollector(t.Context(), log.New(), engine, cfg, t.TempDir())
	require.NotNil(t, collector)
	t.Cleanup(func() { require.NoError(t, collector.Close()) })
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, block := range chain[floor:] {
			require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
			require.NoError(t, collector.AddBlock(block.Block))
		}
		return nil
	}))
	require.True(t, collector.HasBlock(floor))
	require.False(t, collector.HasBlock(floor-1))
	var caplin clparams.CaplinConfig
	caplin.Retention.Sidecars.Distance = 128
	runHistoryWithPeer(t, StageHistoryReconstructionCfg{
		beaconCfg: cfg, caplinConfig: caplin, indiciesDB: db, sn: sn,
		engine: engine, executionBlocksCollector: collector, waitForAllRoutines: true,
	}, chain, 2*time.Second)
	for slot := uint64(1); slot < floor; slot++ {
		require.True(t, collector.HasBlock(slot), "missing execution block %d", slot)
	}
}

func TestHistoryDownloadReusesCollectedBlocksBelowTheSidecarFloor(t *testing.T) {
	cfg, chain := sidecarHistory(t, clparams.DenebVersion, 0, 960)
	require.Equal(t, uint64(832), cfg.BlobSidecarServeRangeStartSlot(960))
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
	t.Cleanup(sn.Close)
	for _, tc := range []struct {
		distance uint64
		want     int
		other    bool
	}{{0, 2, false}, {128, 1, false}, {128, 2, true}} {
		t.Run(fmt.Sprintf("distance=%d/otherFork=%t", tc.distance, tc.other), func(t *testing.T) {
			engine := &testExecutionEngine{supportInsertion: true}
			collector := block_collector.NewPersistentBlockCollector(t.Context(), log.New(), engine, cfg, t.TempDir())
			require.NotNil(t, collector)
			t.Cleanup(func() { require.NoError(t, collector.Close()) })
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for _, block := range chain[1:] {
					require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
					require.NoError(t, collector.AddBlock(block.Block))
				}
				return nil
			}))
			if tc.other {
				other := cltypes.NewBeaconBlock(cfg, clparams.DenebVersion)
				other.Body.ExecutionPayload.BlockNumber = 832
				other.Body.ExecutionPayload.BlockHash = common.Hash{1}
				require.NoError(t, collector.AddBlock(other))
			}
			var caplin clparams.CaplinConfig
			caplin.Retention.Sidecars.Distance = tc.distance
			requests := runHistoryWithPeer(t, StageHistoryReconstructionCfg{
				beaconCfg: cfg, caplinConfig: caplin, indiciesDB: db, sn: sn,
				engine: engine, executionBlocksCollector: collector, waitForAllRoutines: true,
			}, chain, 6*time.Second)
			t.Logf("requests %d", len(requests))
			require.Len(t, requests, tc.want)
			require.True(t, collector.HasBlock(0))
		})
	}
}

func TestHistoryDownloadRestartsWithStoredBlocks(t *testing.T) {
	cfg, chain := sidecarHistory(t, clparams.DenebVersion, 0, 400)
	require.Equal(t, uint64(256), cfg.BlobSidecarServeRangeStartSlot(400))
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
	t.Cleanup(sn.Close)
	for _, tc := range []struct {
		name               string
		distance           uint64
		immediate, keepAll bool
		peerFrom, missing  int
		wantRequests       int
	}{
		{"default", 0, false, false, 104, 0, 1},
		{"immediate", 0, true, false, 104, 0, 1},
		{"distance", 192, false, false, 104, 0, 0},
		{"distance with full peer", 192, false, false, 0, 0, 0},
		{"missing inside window", 192, false, false, 104, 300, 1},
		{"missing near head", 192, false, false, 104, 360, 1},
		{"block archive", 192, false, true, 0, 0, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for _, block := range chain[100:] {
					if block.Block.Slot != uint64(tc.missing) {
						require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
					}
				}
				return nil
			}))
			caplin := clparams.CaplinConfig{ImmediateBlobsBackfilling: tc.immediate}
			caplin.Retention.Blocks = tc.keepAll
			caplin.Retention.Sidecars.Distance = tc.distance
			requests := runStoredHistory(t, cfg, caplin, db, sn, chain[tc.peerFrom:], true)
			require.Len(t, requests, tc.wantRequests)
			if tc.missing != 0 || tc.keepAll {
				require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
					stored, err := freezeblocks.NewBeaconSnapshotReader(sn, nil, cfg).ReadBeaconBlockBodyBySlot(t.Context(), tx, uint64(tc.missing))
					require.NoError(t, err)
					require.NotNil(t, stored)
					return nil
				}))
			}
		})
	}
}

func TestHistoryDownloadReusesStoredHeadWithoutExecutionHistory(t *testing.T) {
	for _, insert := range []bool{false, true} {
		t.Run(fmt.Sprintf("insertion=%t", insert), func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			block := cltypes.NewSignedBeaconBlock(cfg, clparams.Phase0Version)
			block.Block.Slot = 100
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true)
			}))
			sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
			t.Cleanup(sn.Close)
			var caplin clparams.CaplinConfig
			caplin.Retention.Sidecars.Distance = 200_000
			require.Empty(t, runStoredHistory(t, cfg, caplin, db, sn, []*cltypes.SignedBeaconBlock{block}, insert))
		})
	}
}

func TestHistoryDownloadReusesStoredBlocksBelowTheFirstSegment(t *testing.T) {
	const head = 10_010
	cfg, chain := sidecarHistory(t, clparams.DenebVersion, 9856, head)
	floor := cfg.BlobSidecarServeRangeStartSlot(head)
	require.Equal(t, uint64(9856), floor)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, block := range chain[floor:] {
			require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
		}
		return nil
	}))
	var caplin clparams.CaplinConfig
	caplin.Retention.Sidecars.Distance = 128
	empty := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
	t.Cleanup(empty.Close)
	require.Empty(t, runStoredHistory(t, cfg, caplin, db, empty, chain[floor:], true))
	sn := historySegment(t, cfg, 10_000, func(slot uint64, parent common.Hash) *cltypes.SignedBeaconBlock {
		if slot <= head {
			return chain[slot]
		}
		if slot%500 != 0 {
			return nil
		}
		b := cltypes.NewSignedBeaconBlock(cfg, clparams.DenebVersion)
		b.Block.Slot, b.Block.ParentRoot = slot, parent
		return b
	})
	require.Equal(t, uint64(19_999), sn.SegmentsMax())
	require.Empty(t, runStoredHistory(t, cfg, caplin, db, sn, chain[floor:], true))
}

func TestHistoryDownloadReusesBlocksInSnapshots(t *testing.T) {
	const end = snaptype.CaplinMergeLimit
	const from = end - 160
	cfg, chain := sidecarHistory(t, clparams.DenebVersion, from, end+63)
	sn := historySegment(t, cfg, 0, func(slot uint64, _ common.Hash) *cltypes.SignedBeaconBlock {
		return chain[slot]
	})
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, block := range chain[from:end] {
			header, _, _, err := sn.ReadHeader(block.Block.Slot, tx)
			require.NoError(t, err)
			require.Equal(t, block.SignedBeaconBlockHeader(), header)
			require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
		}
		return beacon_indicies.PruneBlocks(tx, end)
	}))
	var caplin clparams.CaplinConfig
	caplin.Retention.Sidecars.Distance = 192
	for _, head := range []uint64{end + 63, end + 10, end - 1} {
		t.Run(fmt.Sprint(head), func(t *testing.T) {
			blocks := chain[from : head+1]
			runStoredHistory(t, cfg, caplin, db, sn, blocks, true)
			for _, req := range runStoredHistory(t, cfg, caplin, db, sn, blocks, true) {
				require.GreaterOrEqual(t, req.start, uint64(end))
			}
		})
	}
	t.Run("different block at the same slot", func(t *testing.T) {
		other := cltypes.NewSignedBeaconBlock(cfg, clparams.DenebVersion)
		other.Block.Slot = end - 1
		other.Block.ParentRoot = chain[end-1].Block.ParentRoot
		other.Block.Body.ExecutionPayload.BlockNumber = end - 1
		other.Block.Body.ExecutionPayload.BlockHash = common.Hash{1}
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, other, false))
			return beacon_indicies.PruneBlocks(tx, end)
		}))
		requests := runStoredHistory(t, cfg, caplin, db, sn, []*cltypes.SignedBeaconBlock{other}, true)
		require.Len(t, requests, 1)
		require.Equal(t, uint64(end), requests[0].start+requests[0].count)
	})
}

func TestHistoryDownloadReusesAnEmptyGloasBlockInSnapshots(t *testing.T) {
	const head = snaptype.CaplinMergeLimit - 1
	cfg, _, _, _, _ := validAnchorEnvelopeFixture(t, 1)
	cfg.MinEpochsForBlobSidecarsRequests = 1
	floor := cfg.BlobSidecarServeRangeStartSlot(head)
	var blocks []*cltypes.SignedBeaconBlock
	sn := historySegment(t, cfg, 0, func(slot uint64, parent common.Hash) *cltypes.SignedBeaconBlock {
		if slot%500 != 0 && slot != floor && slot != head-1 && slot != head {
			return nil
		}
		b := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
		b.Block.Slot, b.Block.ParentRoot = slot, parent
		bid := b.Block.Body.GetSignedExecutionPayloadBid().Message
		bid.BlockHash = common.BytesToHash(dbutils.EncodeBlockNumber(slot))
		if slot > floor {
			bid.ParentBlockHash = common.BytesToHash(dbutils.EncodeBlockNumber(floor))
		}
		if slot >= floor {
			blocks = append(blocks, b)
		}
		return b
	})
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, b := range blocks {
			require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, b, true))
			if b.Block.Slot != head-1 {
				root, err := b.Block.HashSSZ()
				require.NoError(t, err)
				require.NoError(t, beacon_indicies.WriteExecutionBlockNumber(tx, root, b.Block.Slot))
				require.NoError(t, beacon_indicies.WriteExecutionBlockHash(tx, root, b.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash))
			}
		}
		return beacon_indicies.PruneBlocks(tx, head+1)
	}))
	var caplin clparams.CaplinConfig
	caplin.Retention.Sidecars.Distance = 200_000
	require.Empty(t, runStoredHistory(t, cfg, caplin, db, sn, blocks[len(blocks)-1:], true))
}

type descendingHistoryDownloader struct {
	failingHistoryDownloader
	beaconCfg  *clparams.BeaconChainConfig
	from       uint64
	onBlock    network.OnNewBlock
	finishedAt uint64
}

func (d *descendingHistoryDownloader) SetOnNewBlock(onBlock network.OnNewBlock) {
	d.onBlock = onBlock
}

func (d *descendingHistoryDownloader) RequestMore(context.Context) error {
	for slot := d.from; ; slot-- {
		block := cltypes.NewSignedBeaconBlock(d.beaconCfg, clparams.DenebVersion)
		block.Block.Slot = slot
		finished, err := d.onBlock(block, nil)
		if err != nil {
			return err
		}
		if finished {
			d.finishedAt = slot
			return d.err
		}
	}
}

func TestHistoryDownloadFetchesOneWindowOfBlocksForSidecarDistance(t *testing.T) {
	const start = uint64(100)
	for _, tc := range []struct {
		name                     string
		blobEpochs, columnEpochs uint64
		denebEpoch, fuluEpoch    uint64
		distance, wantFloor      uint64
	}{
		{"equal to one window", 1, 1, 0, 0, 32, 64},
		{"above one window", 1, 1, 0, 0, 90, 64},
		{"longer blob window", 2, 1, 0, 0, 90, 32},
		{"longer column window", 1, 2, 0, 0, 90, 64},
		{"window reaches genesis", 4, 4, 0, 0, 128, 1},
		{"before Fulu", 1, 1, 0, 1_000_000, 90, 64},
		{"before Deneb", 1, 1, 4, 1_000_000, 90, start},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.DenebForkEpoch, cfg.FuluForkEpoch = tc.denebEpoch, tc.fuluEpoch
			cfg.MinEpochsForBlobSidecarsRequests = tc.blobEpochs
			cfg.MinEpochsForDataColumnSidecarsRequests = tc.columnEpochs
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &cfg, datadir.New(t.TempDir()), log.New())
			t.Cleanup(snapshots.Close)
			stop := errors.New("stop after the backfill depth is reached")
			downloader := &descendingHistoryDownloader{failingHistoryDownloader: failingHistoryDownloader{err: stop}, beaconCfg: &cfg, from: start}
			caplin := clparams.CaplinConfig{Retention: clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: tc.distance}}}

			err := SpawnStageHistoryDownload(StageHistoryReconstructionCfg{
				beaconCfg:    &cfg,
				downloader:   downloader,
				startingSlot: start,
				indiciesDB:   db,
				sn:           snapshots,
				logger:       log.New(),
				caplinConfig: caplin,
				antiquary:    historyAntiquary(t, &cfg, caplin, nil),
			}, t.Context(), log.New())

			require.ErrorIs(t, err, stop)
			require.Equal(t, tc.wantFloor, downloader.finishedAt)
		})
	}
}

type keyedHistoryDownloader struct {
	oneBlockHistoryDownloader
	keys *network.BackwardBeaconDownloader
}

func (d *keyedHistoryDownloader) GloasEnvelopeSignatureVerifiable(block *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope) bool {
	return d.keys.GloasEnvelopeSignatureVerifiable(block, envelope)
}

type envelopeHistoryEngine struct {
	header *types.Header
	bal    hexutil.Bytes
}

func (e envelopeHistoryEngine) GetHeaderByHash(context.Context, common.Hash) (*types.Header, error) {
	return e.header, nil
}

func (e envelopeHistoryEngine) GetPayloadBodiesByHash(context.Context, []common.Hash) ([]*engine_types.ExecutionPayloadBodyV2, error) {
	return []*engine_types.ExecutionPayloadBodyV2{{Transactions: []hexutil.Bytes{}, Withdrawals: types.Withdrawals{}, BlockAccessList: &e.bal}}, nil
}

func TestHistoryDownloadServesBackfilledEnvelopeSignature(t *testing.T) {
	stored := common.Bytes96{1}
	signer, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
	require.NoError(t, err)
	for _, test := range []struct {
		name           string
		builderIndex   uint64
		unknownBuilder bool
		stored         []byte
		wantStored     bool
	}{
		{name: "unknown builder, nothing stored", unknownBuilder: true},
		{name: "unknown builder keeps a stored signature", unknownBuilder: true, stored: stored[:], wantStored: true},
		{name: "unknown builder repairs a wrong length", unknownBuilder: true, stored: stored[:95]},
		{name: "known builder, nothing stored"},
		{name: "known builder replaces a stored signature", stored: stored[:]},
		{name: "self build replaces a stored signature", builderIndex: clparams.BuilderIndexSelfBuild, stored: stored[:]},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, anchorState, bid, envelope, _ := validAnchorEnvelopeFixture(t, test.builderIndex)
			block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
			block.Block.Slot = bid.Slot
			block.Block.ParentRoot = bid.ParentBlockRoot
			block.Block.Body.GetSignedExecutionPayloadBid().Message = bid
			if test.unknownBuilder {
				anchorState.SetBuilders(solid.NewStaticListSSZ[*cltypes.Builder](64, new(cltypes.Builder).EncodingSizeSSZ()))
			}
			blockRoot, err := block.Block.HashSSZ()
			require.NoError(t, err)
			envelope.Message.BeaconBlockRoot = blockRoot
			signAnchorEnvelope(t, anchorState, signer, envelope, bid.Slot)

			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			if test.stored != nil {
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return tx.Put(kv.ExecutionPayloadEnvelopeSignatures, dbutils.BlockBodyKey(block.Block.Slot, blockRoot), test.stored)
				}))
			}
			snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
			t.Cleanup(snapshots.Close)
			keys := network.NewBackwardBeaconDownloader(t.Context(), nil, nil, nil, nil, cfg)
			keys.SetGloasEnvelopeSignatureValidator(anchorState)
			stop := errors.New("stop after downloaded block")
			downloader := &keyedHistoryDownloader{
				oneBlockHistoryDownloader: oneBlockHistoryDownloader{failingHistoryDownloader: failingHistoryDownloader{err: stop}, block: block, envelope: envelope},
				keys:                      keys,
			}

			err = SpawnStageHistoryDownload(StageHistoryReconstructionCfg{
				beaconCfg: cfg, downloader: downloader, startingRoot: blockRoot, startingSlot: block.Block.Slot,
				indiciesDB: db, sn: snapshots, logger: log.New(),
			}, t.Context(), log.New())
			require.ErrorIs(t, err, stop)

			child := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
			child.Block.Slot = block.Block.Slot + 1
			child.Block.ParentRoot = blockRoot
			child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = bid.BlockHash
			child.Block.Body.ParentExecutionRequests = envelope.Message.ExecutionRequests
			requestsHash := cltypes.ComputeExecutionRequestHash(cltypes.GetExecutionRequestsList(cfg, envelope.Message.ExecutionRequests))
			header, err := envelope.Message.Payload.RlpHeader(&block.Block.ParentRoot, requestsHash, nil)
			require.NoError(t, err)
			rebuilder := envelope_history.NewRebuilder(cfg, nil, envelopeHistoryEngine{header: header, bal: envelope.Message.Payload.BlockAccessList.Bytes()})
			var prepared *envelope_history.PreparedRebuild
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				storedBlock, err := tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(block.Block.Slot, blockRoot))
				require.NoError(t, err)
				require.NotEmpty(t, storedBlock)
				blockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, blockRoot)
				require.NoError(t, err)
				require.NotNil(t, blockNumber)
				require.Equal(t, envelope.Message.Payload.BlockNumber, *blockNumber)
				blockHash, err := beacon_indicies.ReadExecutionBlockHash(tx, blockRoot)
				require.NoError(t, err)
				require.Equal(t, envelope.Message.Payload.BlockHash, blockHash)
				prepared, err = rebuilder.PrepareFromBlocks(tx, block.Block.Slot, blockRoot, block, child.Block.Slot, child)
				return err
			}))
			require.NotNil(t, prepared, "the envelope cannot be served")
			if !test.unknownBuilder {
				require.NoError(t, verifyAnchorEnvelopeSignature(cfg, anchorState, envelope, bid.Slot))
			}
			served, err := rebuilder.Rebuild(t.Context(), prepared)
			require.NoError(t, err)
			require.NotNil(t, served)

			want := *envelope
			if test.wantStored {
				want.Signature = stored
			}
			require.Equal(t, want.Signature, served.Signature)
			wantSSZ, err := want.EncodeSSZ(nil)
			require.NoError(t, err)
			servedSSZ, err := served.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, wantSSZ, servedSSZ)
		})
	}
}

func TestWaitForHistoryCompletion(t *testing.T) {
	t.Run("asynchronous caller returns immediately", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		require.NoError(t, waitForHistoryCompletion(ctx, make(chan struct{}), false))
	})

	t.Run("synchronous caller waits for completion", func(t *testing.T) {
		finishCh := make(chan struct{})
		close(finishCh)

		require.NoError(t, waitForHistoryCompletion(context.Background(), finishCh, true))
	})

	t.Run("synchronous caller remains owned until cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- waitForHistoryCompletion(ctx, make(chan struct{}), true)
		}()
		cancel()

		require.ErrorIs(t, <-done, context.Canceled)
	})

	t.Run("cancellation wins when completion is also ready", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		finishCh := make(chan struct{})
		close(finishCh)

		require.ErrorIs(t, waitForHistoryCompletion(ctx, finishCh, true), context.Canceled)
	})
}

func historySegment(t *testing.T, cfg *clparams.BeaconChainConfig, from uint64, block func(slot uint64, parent common.Hash) *cltypes.SignedBeaconBlock) *freezeblocks.CaplinSnapshots {
	t.Helper()
	end := from + snaptype.CaplinMergeLimit
	archive := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, archive.Update(t.Context(), func(tx kv.RwTx) error {
		var parent common.Hash
		for s := from; s < end; s++ {
			b := block(s, parent)
			if b == nil {
				continue
			}
			if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, b, true); err != nil {
				return err
			}
			h, err := b.Block.HashSSZ()
			if err != nil {
				return err
			}
			parent = h
		}
		return nil
	}))
	dirs := datadir.New(t.TempDir())
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, freezeblocks.DumpBeaconBlocks(t.Context(), archive, from, end, sn.Salt, dirs, 1, log.LvlDebug, log.New()))
	require.NoError(t, sn.OpenFolder())
	return sn
}

func checkHistoryBlockAtSlot(t *testing.T, from, slot uint64, version clparams.StateVersion, wantBody bool) {
	t.Helper()
	cfg, _, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
	if version == clparams.Phase0Version {
		cfg = &clparams.MainnetBeaconConfig
		envelope = nil
	}
	end := from + snaptype.CaplinMergeLimit
	var block *cltypes.SignedBeaconBlock
	makeDownloadedBlock := func(parent common.Hash) *cltypes.SignedBeaconBlock {
		b := cltypes.NewSignedBeaconBlock(cfg, version)
		b.Block.Slot, b.Block.ParentRoot = slot, parent
		if envelope == nil {
			return b
		}
		payload := envelope.Message.Payload
		payload.BlockNumber, payload.SlotNumber = slot+731, slot
		requestsHash := cltypes.ComputeExecutionRequestHash(cltypes.GetExecutionRequestsList(cfg, envelope.Message.ExecutionRequests))
		payload.BlockHash = anchorPayloadHeaderHash(t, payload, parent, requestsHash)
		bid.Slot, bid.ParentBlockRoot, bid.BlockHash = slot, parent, payload.BlockHash
		b.Block.Body.GetSignedExecutionPayloadBid().Message = bid
		h, err := b.Block.HashSSZ()
		require.NoError(t, err)
		envelope.Message.BeaconBlockRoot, envelope.Message.ParentBeaconBlockRoot = h, parent
		return b
	}
	sn := historySegment(t, cfg, from, func(s uint64, parent common.Hash) *cltypes.SignedBeaconBlock {
		if (s-from)%500 != 0 && s != slot {
			return nil
		}
		if s == slot {
			block = makeDownloadedBlock(parent)
			return block
		}
		b := cltypes.NewSignedBeaconBlock(cfg, version)
		b.Block.Slot, b.Block.ParentRoot = s, parent
		return b
	})
	if block == nil {
		block = makeDownloadedBlock(common.BytesToHash(dbutils.EncodeBlockNumber(slot - 1)))
	}
	view := sn.View()
	defer view.Close()
	segments := view.BeaconBlocks()
	require.Len(t, segments, 1)
	require.Equal(t, from, segments[0].From())
	require.Equal(t, end, segments[0].To())
	require.Equal(t, end-1, sn.BlocksAvailable())

	h, err := block.Block.HashSSZ()
	require.NoError(t, err)
	root := common.Hash(h)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	stop := errors.New("stop after history callback")
	d := &oneBlockHistoryDownloader{
		failingHistoryDownloader: failingHistoryDownloader{err: stop, gloasEnvelopeSignatureVerifiable: true},
		block:                    block,
		envelope:                 envelope,
	}
	err = SpawnStageHistoryDownload(StageHistoryReconstructionCfg{
		beaconCfg: cfg, downloader: d, startingRoot: root, startingSlot: slot,
		indiciesDB: db, sn: sn, logger: log.New(),
	}, t.Context(), log.New())
	require.ErrorIs(t, err, stop)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		if envelope != nil {
			sig, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, slot, root)
			require.NoError(t, err)
			require.True(t, found, "history callback did not store the envelope signature")
			require.Equal(t, envelope.Signature, sig)
		}
		body, err := tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root))
		require.NoError(t, err)
		require.Equalf(t, wantBody, len(body) != 0, "history body at slot %d present=%t", slot, len(body) != 0)
		canonical, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		require.NoError(t, err)
		headerSlot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
		require.NoError(t, err)
		number, err := beacon_indicies.ReadExecutionBlockNumber(tx, root)
		require.NoError(t, err)
		hash, err := beacon_indicies.ReadExecutionBlockHash(tx, root)
		require.NoError(t, err)
		if envelope != nil {
			require.Equal(t, &envelope.Message.Payload.BlockNumber, number, "execution number at slot %d", slot)
			require.Equal(t, envelope.Message.Payload.BlockHash, hash, "execution hash at slot %d", slot)
		}
		if !wantBody {
			require.Zero(t, canonical)
			require.Nil(t, headerSlot)
			return nil
		}
		require.Equal(t, root, canonical)
		require.Equal(t, &slot, headerSlot)
		storedHeader, canonicalHeader, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, root)
		require.NoError(t, err)
		require.True(t, canonicalHeader)
		require.Equal(t, block.SignedBeaconBlockHeader(), storedHeader)
		stored, err := freezeblocks.NewBeaconSnapshotReader(sn, nil, cfg).ReadBeaconBlockBodyBySlot(t.Context(), tx, slot)
		require.NoError(t, err)
		require.NotNil(t, stored)
		storedRoot, err := stored.Block.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, root, common.Hash(storedRoot))
		return nil
	}))
}

func TestHistoryDownloadWritesBelowFirstBeaconSegment(t *testing.T) {
	const from = snaptype.CaplinMergeLimit
	for _, tc := range []struct {
		slot    uint64
		version clparams.StateVersion
	}{{from - 1, clparams.Phase0Version}, {from / 3, clparams.GloasVersion}} {
		t.Run(fmt.Sprintf("slot_%d", tc.slot), func(t *testing.T) {
			checkHistoryBlockAtSlot(t, from, tc.slot, tc.version, true)
		})
	}
}

func TestHistoryDownloadSkipsLastCoveredBeaconSlot(t *testing.T) {
	const L = snaptype.CaplinMergeLimit
	checkHistoryBlockAtSlot(t, L, 2*L-1, clparams.GloasVersion, false)
}

func TestHistoryWriteGateKeepsDownloadStopAtSegmentTip(t *testing.T) {
	const first = snaptype.CaplinMergeLimit
	cfg := &clparams.MainnetBeaconConfig
	sn := historySegment(t, cfg, first, func(slot uint64, parent common.Hash) *cltypes.SignedBeaconBlock {
		if (slot-first)%500 != 0 && slot < 2*first-2 {
			return nil
		}
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.Phase0Version)
		block.Block.Slot, block.Block.ParentRoot = slot, parent
		return block
	})
	slot := sn.BlocksAvailable()
	reader := freezeblocks.NewBeaconSnapshotReader(sn, nil, cfg)
	block, err := reader.ReadBeaconBlockBodyBySlot(t.Context(), nil, slot)
	require.NoError(t, err)
	require.NotNil(t, block)
	stop := errors.New("callback installed")
	d := &oneBlockHistoryDownloader{failingHistoryDownloader: failingHistoryDownloader{err: stop}, block: block}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	err = SpawnStageHistoryDownload(StageHistoryReconstructionCfg{
		beaconCfg: cfg, downloader: d, sn: sn, indiciesDB: db, logger: log.New(),
		caplinConfig: clparams.CaplinConfig{ImmediateBlobsBackfilling: true, Retention: clparams.CaplinRetention{Blocks: true}},
		startingSlot: slot + 2*cfg.MinSlotsForBlobsSidecarsRequest() + 1,
	}, t.Context(), log.New())
	require.ErrorIs(t, err, stop)
	finished, err := d.onBlock(block, nil)
	require.NoError(t, err)
	require.False(t, finished, "history callback at last covered slot %d", slot)
	below, err := reader.ReadBeaconBlockBodyBySlot(t.Context(), nil, slot-1)
	require.NoError(t, err)
	require.NotNil(t, below)
	finished, err = d.onBlock(below, nil)
	require.NoError(t, err)
	require.True(t, finished, "history callback below the segment tip at slot %d", slot-1)
}

type chainHistoryDownloader struct {
	failingHistoryDownloader
	blocks   []*cltypes.SignedBeaconBlock
	onBlock  network.OnNewBlock
	progress uint64
}

func (d *chainHistoryDownloader) SetOnNewBlock(onBlock network.OnNewBlock) { d.onBlock = onBlock }
func (d *chainHistoryDownloader) SetSlotToDownload(slot uint64)            { d.progress = slot }
func (d *chainHistoryDownloader) Progress() uint64                         { return d.progress }

func (d *chainHistoryDownloader) RequestMore(context.Context) error {
	for _, block := range d.blocks {
		if _, err := d.onBlock(block, nil); err != nil {
			return err
		}
		d.progress = block.Block.Slot - 1
	}
	return d.err
}

func TestHistoryDownloadClearsOldCanonicalRootsAtSlotsTheChainSkipped(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	newBlock := func(slot uint64, parentRoot common.Hash) (*cltypes.SignedBeaconBlock, common.Hash) {
		block := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
		block.Block.Slot = slot
		block.Block.ParentRoot = parentRoot
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		return block, root
	}
	grandparent, grandparentRoot := newBlock(9_990, common.Hash{})
	parent, parentRoot := newBlock(9_998, grandparentRoot)
	oldSibling, _ := newBlock(9_995, grandparentRoot)
	oldChild, _ := newBlock(9_999, parentRoot)
	anchor, anchorRoot := newBlock(10_000, parentRoot)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, block := range []*cltypes.SignedBeaconBlock{oldSibling, oldChild} {
			if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
				return err
			}
		}
		return nil
	}))
	snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &cfg, datadir.New(t.TempDir()), log.New())
	t.Cleanup(snapshots.Close)
	stop := errors.New("stop after the backfilled blocks")
	downloader := &chainHistoryDownloader{
		failingHistoryDownloader: failingHistoryDownloader{err: stop},
		blocks:                   []*cltypes.SignedBeaconBlock{anchor, parent, grandparent},
	}

	err := SpawnStageHistoryDownload(StageHistoryReconstructionCfg{
		beaconCfg:    &cfg,
		downloader:   downloader,
		startingRoot: anchorRoot,
		startingSlot: anchor.Block.Slot,
		indiciesDB:   db,
		sn:           snapshots,
		caplinConfig: clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}},
		logger:       log.New(),
	}, t.Context(), log.New())
	require.ErrorIs(t, err, stop)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		want := map[uint64]common.Hash{9_990: grandparentRoot, 9_998: parentRoot, 10_000: anchorRoot}
		for slot := uint64(9_990); slot <= 10_000; slot++ {
			got, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
			require.NoError(t, err)
			require.Equal(t, want[slot], got, "canonical root at slot %d", slot)
		}
		return nil
	}))
}

func TestHistoryDownloadKeepsTheStoredProposerSignature(t *testing.T) {
	for _, test := range []struct {
		name          string
		version       clparams.StateVersion
		initialAnchor bool
	}{
		{name: "downloaded block", version: clparams.DenebVersion},
		{name: "initial Gloas anchor", version: clparams.GloasVersion, initialAnchor: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			block := cltypes.NewSignedBeaconBlock(cfg, test.version)
			block.Block.Slot = 100
			block.Block.Body.SyncAggregate = cltypes.NewSyncAggregate()
			block.Signature = common.Bytes96{1}
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
					return err
				}
				return beacon_indicies.PruneBlocks(tx, block.Block.Slot+1)
			}))

			peerCopy := &cltypes.SignedBeaconBlock{Block: block.Block, Signature: common.Bytes96{2}}
			stop := errors.New("stop after downloaded block")
			failing := failingHistoryDownloader{err: stop}
			var downloader historyDownloader = &oneBlockHistoryDownloader{failingHistoryDownloader: failing, block: peerCopy}
			if test.initialAnchor {
				downloader = &initialGloasHistoryDownloader{failingHistoryDownloader: failing, block: peerCopy}
			}
			snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
			t.Cleanup(snapshots.Close)
			err = SpawnStageHistoryDownload(StageHistoryReconstructionCfg{
				beaconCfg:    cfg,
				downloader:   downloader,
				startingRoot: root,
				startingSlot: block.Block.Slot,
				indiciesDB:   db,
				sn:           snapshots,
				logger:       log.New(),
			}, t.Context(), log.New())
			require.ErrorIs(t, err, stop)

			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				header, _, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, root)
				require.NoError(t, err)
				assert.Equal(t, block.Signature, header.Signature, "header signature")
				stored, err := freezeblocks.NewBeaconSnapshotReader(snapshots, nil, cfg).ReadBeaconBlockBodyBySlot(t.Context(), tx, block.Block.Slot)
				require.NoError(t, err)
				require.NotNil(t, stored)
				assert.Equal(t, block.Signature, stored.Signature, "stored block signature")
				return nil
			}))
		})
	}
}

func TestWriteDownloadedBlockDeletesStaleCanonicalRootsAboveTheParent(t *testing.T) {
	for _, test := range []struct {
		name       string
		parentSlot uint64
	}{
		{name: "parent above slot 0", parentSlot: 5000},
		{name: "parent at slot 0"},
	} {
		t.Run(test.name, func(t *testing.T) {
			newBlock := func(slot uint64, parentRoot common.Hash) (*cltypes.SignedBeaconBlock, common.Hash) {
				block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
				block.Block.Slot = slot
				block.Block.ParentRoot = parentRoot
				block.Block.Body.SyncAggregate = cltypes.NewSyncAggregate()
				root, err := block.Block.HashSSZ()
				require.NoError(t, err)
				return block, root
			}
			orphanSlot, childSlot := test.parentSlot+20, test.parentSlot+50
			parent, parentRoot := newBlock(test.parentSlot, common.Hash{})
			orphan, _ := newBlock(orphanSlot, parentRoot)
			child, childRoot := newBlock(childSlot, parentRoot)

			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for _, block := range []*cltypes.SignedBeaconBlock{parent, orphan, child} {
					if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
						return err
					}
				}
				return beacon_indicies.PruneBlocks(tx, childSlot+1)
			}))
			for _, block := range []*cltypes.SignedBeaconBlock{child, parent} {
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return writeDownloadedBlock(tx, block, nil, false, false, false)
				}))
			}

			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				for slot, want := range map[uint64]common.Hash{test.parentSlot: parentRoot, orphanSlot: {}, childSlot: childRoot} {
					got, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
					require.NoError(t, err)
					require.Equal(t, want, got, "slot %d", slot)
				}
				return nil
			}))
		})
	}
}
