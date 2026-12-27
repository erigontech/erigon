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
	"bytes"
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/envelope_history"
	"github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/common"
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
func (*failingHistoryDownloader) SetSlotToDownload(uint64)  {}
func (*failingHistoryDownloader) SetThrottle(time.Duration) {}
func (d *failingHistoryDownloader) GloasEnvelopeSignatureVerifiable(*cltypes.SignedBeaconBlock, *cltypes.SignedExecutionPayloadEnvelope) (bool, error) {
	return d.gloasEnvelopeSignatureVerifiable, nil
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

func TestHistoryDownloadStoresEnvelopeSignatures(t *testing.T) {
	for _, test := range []struct {
		name       string
		verifiable bool
	}{
		{name: "verifiable signature is stored", verifiable: true},
		{name: "unverifiable signature is stored as received"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, _, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
			block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
			block.Block.Slot = bid.Slot
			block.Block.Body.GetSignedExecutionPayloadBid().Message = bid
			blockRoot, err := block.Block.HashSSZ()
			require.NoError(t, err)
			envelope.Message.BeaconBlockRoot = blockRoot

			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			dirs := datadir.New(t.TempDir())
			snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, dirs, log.New())
			t.Cleanup(snapshots.Close)
			stop := errors.New("stop after downloaded block")
			downloader := &oneBlockHistoryDownloader{
				failingHistoryDownloader: failingHistoryDownloader{err: stop, gloasEnvelopeSignatureVerifiable: test.verifiable},
				block:                    block,
				envelope:                 envelope,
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
				signature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, block.Block.Slot, blockRoot)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, envelope.Signature[:], signature)
				return nil
			}))
		})
	}
}

func TestWriteDownloadedBlockStoresSignaturesForSnapshottedBlock(t *testing.T) {
	for _, test := range []struct {
		name       string
		verifiable bool
	}{
		{name: "verifiable signature is stored", verifiable: true},
		{name: "unverifiable signature is stored as received"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, _, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
			block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
			block.Block.Slot = bid.Slot
			block.Block.Body.GetSignedExecutionPayloadBid().Message = bid
			blockRoot, err := block.Block.HashSSZ()
			require.NoError(t, err)
			envelope.Message.BeaconBlockRoot = blockRoot
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return writeDownloadedBlock(tx, block, envelope, true, test.verifiable)
			}))
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				storedBlock, err := tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(block.Block.Slot, blockRoot))
				require.NoError(t, err)
				require.Empty(t, storedBlock)
				signature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, block.Block.Slot, blockRoot)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, envelope.Signature[:], signature)
				return nil
			}))
		})
	}
}

func TestWriteDownloadedBlockStoresXMSSEnvelopeSignature(t *testing.T) {
	cfg, _, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	block.Block.Slot = bid.Slot
	block.Block.Body.GetSignedExecutionPayloadBid().Message = bid
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	envelope.Message.BeaconBlockRoot = blockRoot
	xmssSignature := bytes.Repeat([]byte{0x90}, clparams.XMSSSignatureSize)
	require.NoError(t, envelope.SetSignatureBytes(xmssSignature))
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return writeDownloadedBlock(tx, block, envelope, true, true)
	}))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		signature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, block.Block.Slot, blockRoot)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, xmssSignature, signature)
		return nil
	}))
}

func TestWriteDownloadedBlockRepairsEnvelopeSignature(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	bls := bytes.Repeat([]byte{1}, len(common.Bytes96{}))
	xmss := bytes.Repeat([]byte{2}, clparams.XMSSSignatureSize)
	for _, tc := range []struct {
		version clparams.StateVersion
		want    []byte
		wrong   []byte
	}{
		{clparams.HezeVersion, bls, xmss},
		{clparams.IzarVersion, xmss, bls},
	} {
		for _, source := range []struct {
			name        string
			inSnapshots bool
			malformed   bool
			verifiable  bool
		}{
			{name: "database", verifiable: true},
			{name: "database, unverifiable"},
			{name: "frozen without header", inSnapshots: true, verifiable: true},
			{name: "frozen without header, unverifiable", inSnapshots: true},
			{name: "frozen with malformed header", inSnapshots: true, malformed: true, verifiable: true},
		} {
			t.Run(tc.version.String()+"/"+source.name, func(t *testing.T) {
				_, tx := mdbxtest.NewTestTx(t)
				block := cltypes.NewSignedBeaconBlock(cfg, tc.version)
				block.Block.Slot = 42
				root, err := block.Block.HashSSZ()
				require.NoError(t, err)
				if source.malformed {
					require.NoError(t, tx.Put(kv.BeaconBlockHeaders, root[:], []byte{1}))
				}
				envelope := cltypes.NewSignedExecutionPayloadEnvelope(cfg, tc.version)
				envelope.Message.BeaconBlockRoot = root
				envelope.Message.Payload.SlotNumber = block.Block.Slot
				require.NoError(t, envelope.SetSignatureBytes(tc.want))
				require.NoError(t, beacon_indicies.WriteExecutionPayloadEnvelopeSignature(tx, block.Block.Slot, root, tc.wrong))
				require.NoError(t, writeDownloadedBlock(tx, block, envelope, source.inSnapshots, source.verifiable))
				require.NoError(t, envelope.SetSignatureBytes(tc.wrong))
				require.NoError(t, writeDownloadedBlock(tx, block, envelope, source.inSnapshots, source.verifiable))
				got, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, block.Block.Slot, root)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, len(tc.want), len(got))
				require.Equal(t, tc.want, got)
			})
		}
	}
}

func TestWriteDownloadedBlockReplacesStoredEnvelopeSignature(t *testing.T) {
	stored := bytes.Repeat([]byte{1}, 96)
	for _, test := range []struct {
		name         string
		inSnapshots  bool
		stored       []byte
		verifiable   bool
		wantReceived bool
	}{
		{name: "database block, unverifiable copy keeps it", stored: stored[:]},
		{name: "snapshot block, unverifiable copy keeps it", inSnapshots: true, stored: stored[:]},
		{name: "database block, verified copy replaces it", stored: stored[:], verifiable: true, wantReceived: true},
		{name: "snapshot block, verified copy replaces it", inSnapshots: true, stored: stored[:], verifiable: true, wantReceived: true},
		{name: "database block, unverifiable copy repairs a wrong length", stored: stored[:95], wantReceived: true},
		{name: "snapshot block, unverifiable copy repairs a wrong length", inSnapshots: true, stored: stored[:95], wantReceived: true},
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
			require.NotEqual(t, stored, envelope.Signature[:])
			want := stored
			if test.wantReceived {
				want = envelope.Signature[:]
			}
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return tx.Put(kv.ExecutionPayloadEnvelopeSignatures, dbutils.BlockBodyKey(block.Block.Slot, blockRoot), test.stored)
			}))
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return writeDownloadedBlock(tx, block, envelope, test.inSnapshots, test.verifiable)
			}))
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				signature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, block.Block.Slot, blockRoot)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, want, signature)
				return nil
			}))
		})
	}
}

func TestWriteDownloadedBlockReplacesMalformedExistingEnvelopeSignature(t *testing.T) {
	cfg, _, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	block.Block.Slot = bid.Slot
	block.Block.Body.GetSignedExecutionPayloadBid().Message = bid
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	envelope.Message.BeaconBlockRoot = blockRoot
	malformedSignature := make([]byte, 95)
	malformedSignature[0] = 1
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.ExecutionPayloadEnvelopeSignatures, dbutils.BlockBodyKey(block.Block.Slot, blockRoot), malformedSignature)
	}))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return writeDownloadedBlock(tx, block, envelope, false, true)
	}))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		storedBlock, err := tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(block.Block.Slot, blockRoot))
		require.NoError(t, err)
		require.NotEmpty(t, storedBlock)
		executionBlockNumber, err := beacon_indicies.ReadExecutionBlockNumber(tx, blockRoot)
		require.NoError(t, err)
		require.NotNil(t, executionBlockNumber)
		require.Equal(t, envelope.Message.Payload.BlockNumber, *executionBlockNumber)
		executionHash, err := beacon_indicies.ReadExecutionBlockHash(tx, blockRoot)
		require.NoError(t, err)
		require.Equal(t, envelope.Message.Payload.BlockHash, executionHash)
		storedSignature, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, block.Block.Slot, blockRoot)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, envelope.Signature[:], storedSignature)
		return nil
	}))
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

type keyedHistoryDownloader struct {
	oneBlockHistoryDownloader
	keys *network.BackwardBeaconDownloader
}

func (d *keyedHistoryDownloader) GloasEnvelopeSignatureVerifiable(block *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope) (bool, error) {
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
	unknownBuilder := func(st *state.CachingBeaconState, _ *cltypes.SignedBeaconBlock) {
		st.SetBuilders(solid.NewStaticListSSZ[*cltypes.Builder](64, new(cltypes.Builder).EncodingSizeSSZ()))
	}
	for _, test := range []struct {
		name         string
		builderIndex uint64
		mutate       func(*state.CachingBeaconState, *cltypes.SignedBeaconBlock)
		stored       []byte
		wantStored   bool
		wantErr      string
	}{
		{name: "unknown builder, nothing stored", mutate: unknownBuilder},
		{name: "unknown builder keeps a stored signature", mutate: unknownBuilder, stored: stored[:], wantStored: true},
		{name: "unknown builder repairs a wrong length", mutate: unknownBuilder, stored: stored[:95]},
		{name: "known builder, nothing stored"},
		{name: "known builder replaces a stored signature", stored: stored[:]},
		{name: "self build replaces a stored signature", builderIndex: clparams.BuilderIndexSelfBuild, stored: stored[:]},
		{
			name:         "signer lookup error stores nothing",
			builderIndex: clparams.BuilderIndexSelfBuild,
			mutate:       func(_ *state.CachingBeaconState, block *cltypes.SignedBeaconBlock) { block.Block.ProposerIndex = 1 },
			wantErr:      "get proposer validator 1",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, anchorState, bid, envelope, _ := validAnchorEnvelopeFixture(t, test.builderIndex)
			block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
			block.Block.Slot = bid.Slot
			block.Block.ParentRoot = bid.ParentBlockRoot
			block.Block.Body.GetSignedExecutionPayloadBid().Message = bid
			if test.mutate != nil {
				test.mutate(anchorState, block)
			}
			blockRoot, err := block.Block.HashSSZ()
			require.NoError(t, err)
			envelope.Message.BeaconBlockRoot = blockRoot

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
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
					_, found, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, block.Block.Slot, blockRoot)
					require.NoError(t, err)
					require.False(t, found)
					return nil
				}))
				return
			}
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
				prepared, err = rebuilder.PrepareFromBlocks(tx, block.Block.Slot, blockRoot, block, child.Block.Slot, child)
				return err
			}))
			require.NotNil(t, prepared, "the envelope cannot be served")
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
