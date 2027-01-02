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

package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/blobfetch"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format/getters"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/checkpoint_sync"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/phase1/stages"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	cliutils "github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/node/debug"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type chainCfg struct {
	Chain string
}

type outputFolder struct {
	Datadir string
}

// lockDatadir takes the lock that a running node holds on the datadir, then creates the datadir's
// directories. Call unlock only after every database in the datadir is closed.
func (o outputFolder) lockDatadir() (dirs datadir.Dirs, unlock func(), err error) {
	unlock, err = tryLockDatadir(datadir.Open(o.Datadir))
	if err != nil {
		return dirs, nil, err
	}
	return datadir.New(o.Datadir), unlock, nil
}

func tryLockDatadir(dirs datadir.Dirs) (func(), error) {
	unlock, err := dirs.TryFlock()
	if errors.Is(err, datadir.ErrDataDirLocked) {
		return nil, fmt.Errorf("stop the node that uses the datadir first: %w", err)
	}
	if err != nil {
		return nil, fmt.Errorf("lock the datadir: %w", err)
	}
	unlockCaplin, err := dirs.TryCaplinFlock()
	if err != nil {
		unlock()
		if errors.Is(err, datadir.ErrDataDirLocked) {
			return nil, fmt.Errorf("stop Caplin before using the datadir: %w", err)
		}
		return nil, fmt.Errorf("lock Caplin datadir: %w", err)
	}
	return func() {
		unlockCaplin()
		unlock()
	}, nil
}

type withSentinel struct {
	Sentinel string
}

type withPPROF struct {
	Pprof bool
}

func (w *withPPROF) withProfile() {
	if w.Pprof {
		debug.StartPProf("localhost:6060", metrics.Setup("localhost:6060", log.Root()))
	}
}

func (w *withSentinel) connectSentinel() (sentinelproto.SentinelClient, error) {
	// YOLO message size
	gconn, err := grpc.Dial(w.Sentinel, grpc.WithInsecure(), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(math.MaxInt)))
	if err != nil {
		return nil, err
	}
	return sentinelproto.NewSentinelClient(gconn), nil
}

type Chain struct {
	chainCfg
	withSentinel
	outputFolder
}

func (c *Chain) Run(ctx context.Context) error {
	_, beaconConfig, networkType, err := clparams.GetConfigsByNetworkName(c.Chain)
	if err != nil {
		return err
	}
	dirs, unlock, err := c.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()

	s, err := c.withSentinel.connectSentinel()
	if err != nil {
		return err
	}
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))
	log.Info("Started chain download", "chain", c.Chain)

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = c.Chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	defer csn.Close()
	genesisValidatorsRoot, err := initial_state.GetGenesisValidatorsRoot(networkType)
	if err != nil {
		return err
	}
	bs, err := checkpoint_sync.NewRemoteCheckpointSync(beaconConfig, networkType, genesisValidatorsRoot).GetLatestBeaconState(ctx)
	if err != nil {
		return err
	}

	ethClock := eth_clock.NewEthereumClock(bs.GenesisTime(), bs.GenesisValidatorsRoot(), beaconConfig)
	db, blobStorage, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()

	beacon := rpc.NewBeaconRpcP2P(ctx, s, beaconConfig, ethClock)

	bRoot, err := bs.BlockRoot()
	if err != nil {
		return err
	}

	if err := db.Update(ctx, func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, bs.Slot())
	}); err != nil {
		return err
	}

	err = beacon.SetStatus(
		ethClock.GenesisValidatorsRoot(),
		beaconConfig.GenesisEpoch,
		ethClock.GenesisValidatorsRoot(),
		beaconConfig.GenesisSlot,
	)
	if err != nil {
		return err
	}

	downloader := network.NewBackwardBeaconDownloader(ctx, beacon, nil, nil, db, beaconConfig)
	downloader.SetCurrentSlotSampler(ethClock.GetCurrentSlot)
	downloader.SetGloasSuccessorValidator(network.NewGloasSuccessorValidator(bs, bRoot, false))
	downloader.SetGloasEnvelopeSignatureValidator(bs)
	if urls := clparams.GetAllCheckpointSyncEndpoints(networkType); len(urls) > 0 {
		downloader.SetHTTPFallbackURL(urls[0])
	}
	cfg := stages.StageHistoryReconstruction(downloader, antiquary.NewAntiquary(ctx, nil, nil, nil, nil, dirs, nil, nil, nil, nil, nil, nil, nil, false, false, false, false, 0, nil, nil), csn, db, nil, beaconConfig, clparams.CaplinConfig{}, true, bRoot, bs.Slot(), "/tmp", 300*time.Millisecond, nil, nil, blobStorage, log.Root(), nil, nil)
	return stages.SpawnStageHistoryDownload(cfg, ctx, log.Root())
}

type ChainEndpoint struct {
	Endpoint string
	Blobs    bool
	chainCfg
	outputFolder
}

func retrieveAndSanitizeBlockFromRemoteEndpoint(ctx context.Context, beaconConfig *clparams.BeaconChainConfig, uri string, expectedBlockRoot *common.Hash) (*cltypes.SignedBeaconBlock, error) {
	log.Debug("[Checkpoint Sync] Requesting beacon block", "endpoint", blobfetch.RedactEndpoint(uri))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil)
	if err != nil {
		return nil, blobfetch.RedactURLError(err)
	}

	req.Header.Set("Accept", "application/octet-stream")
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, blobfetch.RedactURLError(err)
	}
	defer func() {
		err = r.Body.Close()
	}()
	if r.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("checkpoint sync failed, bad status code %d", r.StatusCode)
	}
	marshaled, err := io.ReadAll(blobfetch.RedactBody(r.Body))
	if err != nil {
		return nil, fmt.Errorf("checkpoint sync read failed %w", err)
	}
	if len(marshaled) < 108 {
		return nil, errors.New("read failed, too short")
	}
	currentSlot := binary.LittleEndian.Uint64(marshaled[100:108])
	v := beaconConfig.GetCurrentStateVersion(currentSlot / beaconConfig.SlotsPerEpoch)

	block := cltypes.NewSignedBeaconBlock(beaconConfig, v)
	err = block.DecodeSSZ(marshaled, int(v))
	if err != nil {
		return nil, fmt.Errorf("checkpoint sync decode failed %w", err)
	}
	if expectedBlockRoot != nil {
		has, err := block.Block.HashSSZ()
		if err != nil {
			return nil, fmt.Errorf("checkpoint sync decode failed %w", err)
		}
		if has != *expectedBlockRoot {
			return nil, fmt.Errorf("checkpoint sync decode failed, unexpected block root %s", has)
		}
	}
	return block, nil
}

func (c *ChainEndpoint) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(c.Chain)
	if err != nil {
		return err
	}
	if !blobfetch.ValidEndpoint(c.Endpoint) {
		return errors.New("--endpoint is not an http or https URL with a host")
	}
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))

	dirs, unlock, err := c.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()
	db, blobDB, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()

	// open caplin snapshots too
	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = c.Chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	if err := csn.OpenFolder(); err != nil {
		return err
	}

	snr := freezeblocks.NewBeaconSnapshotReader(csn, nil, beaconConfig)
	defer csn.Close()

	baseUri, err := url.Parse(c.Endpoint)
	if err != nil {
		return err
	}
	blocksUri := baseUri.JoinPath("eth/v2/beacon/blocks")

	log.Info("Hooked", "endpoint", blobfetch.RedactEndpoint(c.Endpoint))
	// Let's fetch the head first
	currentBlock, err := retrieveAndSanitizeBlockFromRemoteEndpoint(ctx, beaconConfig, blocksUri.JoinPath("head").String(), nil)
	if err != nil {
		return fmt.Errorf("failed to retrieve head: %w", err)
	}
	currentRoot, err := currentBlock.Block.HashSSZ()
	if err != nil {
		return err
	}
	tx, err := db.BeginRw(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	log.Info("Starting with", "root", common.Hash(currentRoot), "slot", currentBlock.Block.Slot)
	currentRoot = currentBlock.Block.ParentRoot
	if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, currentBlock, true); err != nil {
		return err
	}
	if err := c.storeBlobsForBlock(ctx, blobDB, beaconConfig, currentBlock, nil); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	child := currentBlock
	previousLogBlock := currentBlock.Block.Slot

	logInterval := time.NewTicker(30 * time.Second)
	defer logInterval.Stop()

	loopStep := func() (bool, error) {
		tx, err := db.BeginRw(ctx)
		if err != nil {
			return false, err
		}
		defer tx.Rollback()

		stringifiedRoot := common.Bytes2Hex(currentRoot[:])

		// Let's fetch the head first
		currentBlock, err := retrieveAndSanitizeBlockFromRemoteEndpoint(ctx, beaconConfig, blocksUri.JoinPath("0x"+stringifiedRoot).String(), (*common.Hash)(&currentRoot))
		if err != nil {
			return false, fmt.Errorf("failed to retrieve block 0x%s: %w", stringifiedRoot, err)
		}
		currentRoot, err = currentBlock.Block.HashSSZ()
		if err != nil {
			return false, err
		}
		if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, currentBlock, true); err != nil {
			return false, err
		}
		if err := c.storeBlobsForBlock(ctx, blobDB, beaconConfig, currentBlock, child); err != nil {
			return false, err
		}
		child = currentBlock

		currentRoot = currentBlock.Block.ParentRoot
		currentSlot := currentBlock.Block.Slot
		// it will stop if we end finding a gap or if we reach the maxIterations
		for {
			// check if the expected root is in db
			slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, currentRoot)
			if err != nil {
				return false, err
			}
			if slot == nil || *slot == 0 {
				break
			}

			if err := beacon_indicies.MarkRootCanonical(tx, *slot, currentRoot); err != nil {
				return false, err
			}
			if c.Blobs {
				block, err := snr.ReadBeaconBlockBodyBySlot(ctx, tx, *slot)
				if errors.Is(err, snapshotsync.ErrMissingWord) {
					log.Warn("Block missing in its segment, downloading it", "slot", *slot, "err", err)
					break
				}
				if err != nil {
					return false, err
				}
				if block == nil {
					break
				}

				// Look the blobs up under the walked root: before Gloas the stored body has no execution
				// transactions or withdrawals, so its own hash is not the block root.
				if n := expectedBlobsForChild(block, child); n > 0 {
					stored, err := blob_storage.BlobsStored(ctx, blobDB, *slot, currentRoot, n)
					if err != nil {
						return false, err
					}
					if !stored {
						break
					}
				}
				child = block
			}
			currentRoot, err = beacon_indicies.ReadParentBlockRoot(tx, currentRoot)
			if err != nil {
				return false, err
			}

		}
		if err := tx.Commit(); err != nil {
			return false, err
		}
		select {
		case <-logInterval.C:
			// up to 2 decimal places
			rate := float64(previousLogBlock-currentSlot) / 30
			log.Info("Successfully processed", "slot", currentSlot, "blk/sec", fmt.Sprintf("%.2f", rate))
			previousLogBlock = currentBlock.Block.Slot
		case <-ctx.Done():
		default:
		}
		return currentSlot != 0, nil
	}
	var keepGoing bool
	for keepGoing, err = loopStep(); keepGoing && err == nil; keepGoing, err = loopStep() {
		if !keepGoing {
			break
		}
	}

	return err
}

type DumpSnapshots struct {
	chainCfg
	outputFolder

	To uint64
}

func (c *DumpSnapshots) Run(ctx context.Context) error {
	if _, _, _, err := clparams.GetConfigsByNetworkName(c.Chain); err != nil {
		return err
	}
	dirs, unlock, err := c.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()

	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started chain download", "chain", c.Chain)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))

	db, _, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()
	var to uint64
	if err := db.View(ctx, func(tx kv.Tx) (err error) {
		if c.To == 0 {
			to, err = beacon_indicies.ReadHighestFinalized(tx)
			return
		}
		to = c.To
		return
	}); err != nil {
		return err
	}

	return freezeblocks.DumpBeaconBlocks(ctx, db, 0, to, 0, dirs, estimate.CompressSnapshot.Workers(), log.LvlInfo, log.Root())
}

type CheckSnapshots struct {
	chainCfg
	outputFolder
	withPPROF
}

func (c *CheckSnapshots) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(c.Chain)
	if err != nil {
		return err
	}
	dirs, unlock, err := c.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()

	c.withProfile()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started the checking process", "chain", c.Chain, "datadir", c.Datadir)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))

	db, _, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()
	var to uint64
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	to, err = beacon_indicies.ReadHighestFinalized(tx)
	if err != nil {
		return err
	}

	to = (to / snaptype.CaplinMergeLimit) * snaptype.CaplinMergeLimit

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = c.Chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	if err := csn.OpenFolder(); err != nil {
		return err
	}
	defer csn.Close()

	genesisHeader, _, _, err := csn.ReadHeader(0, nil)
	if err != nil {
		return err
	}

	if genesisHeader == nil {
		log.Warn("beaconIndices up to", "block", to, "caplinSnapIndexMax", csn.IndicesMax())
		return errors.New("genesis header is nil")
	}
	previousBlockRoot, err := genesisHeader.Header.HashSSZ()
	if err != nil {
		return err
	}
	previousBlockSlot := genesisHeader.Header.Slot
	for i := uint64(1); i < to; i++ {
		if min(0, i-320) > previousBlockSlot {
			return fmt.Errorf("snapshot %d has invalid slot", i)
		}
		// Checking of snapshots is a chain contiguity problem
		currentHeader, _, _, err := csn.ReadHeader(i, nil)
		if err != nil {
			return err
		}
		if currentHeader == nil {
			continue
		}
		if currentHeader.Header.ParentRoot != previousBlockRoot {
			return fmt.Errorf("snapshot %d has invalid parent root", i)
		}
		previousBlockRoot, err = currentHeader.Header.HashSSZ()
		if err != nil {
			return err
		}
		previousBlockSlot = currentHeader.Header.Slot
		if i%2000 == 0 {
			log.Info("Successfully checked", "slot", i)
		}
	}
	return nil
}

type LoopSnapshots struct {
	chainCfg
	outputFolder
	withPPROF

	Slot uint64
}

func (c *LoopSnapshots) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(c.Chain)
	if err != nil {
		return err
	}
	dirs, unlock, err := c.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()

	c.withProfile()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started the checking process", "chain", c.Chain)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))

	db, _, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()
	var to uint64
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	to, err = beacon_indicies.ReadHighestFinalized(tx)
	if err != nil {
		return err
	}

	to = (to / snaptype.CaplinMergeLimit) * snaptype.CaplinMergeLimit

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = c.Chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	if err := csn.OpenFolder(); err != nil {
		return err
	}
	defer csn.Close()

	br := &snapshot_format.MockBlockReader{}
	snReader := freezeblocks.NewBeaconSnapshotReader(csn, br, beaconConfig)
	start := time.Now()
	for i := c.Slot; i < to; i++ {
		if _, err := snReader.ReadBlockBySlot(ctx, tx, i); err != nil {
			return fmt.Errorf("failed to read block at slot %d: %w", i, err)
		}
	}
	log.Info("Successfully checked", "slot", c.Slot, "time", time.Since(start))
	return nil
}

type RetrieveHistoricalState struct {
	chainCfg
	outputFolder
	withPPROF
	CompareFile string
	CompareSlot uint64
	Out         string
}

func (r *RetrieveHistoricalState) Run(ctx context.Context) error {
	vt := state_accessors.NewStaticValidatorTable()
	_, beaconConfig, t, err := clparams.GetConfigsByNetworkName(r.Chain)
	if err != nil {
		return err
	}
	dirs, unlock, err := r.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()
	if _, _, _, err := cliutils.SetCommitmentV3FromFiles(dirs); err != nil {
		return err
	}
	db, _, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))

	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = r.Chain
	allSnapshots := blocksnapshots.NewRoSnapshots(freezingCfg, dirs.Snap, log.Root())
	if err := allSnapshots.OpenFolder(); err != nil {
		return err
	}
	defer allSnapshots.Close()
	if err := state_accessors.ReadValidatorsTable(tx, vt); err != nil {
		return err
	}

	blockReader := freezeblocks.NewBlockReader(allSnapshots)
	// EL bodies live in the chain DB and its block files, not in the Caplin
	// indexing DB. Block reads need a tx that pins a block-files view.
	chainDB, err := mdbx.New(dbcfg.ChainDB, log.Root()).Path(dirs.Chaindata).Accede(true).Open(ctx)
	if err != nil {
		return fmt.Errorf("opening chaindata for EL payload reads: %w", err)
	}
	defer chainDB.Close()
	if err := dbstate.CheckChaindataTrie(ctx, chainDB, dirs); err != nil {
		return err
	}
	erigonDBSettings, err := dbstate.ResolveErigonDBSettings(dirs, log.Root(), false)
	if err != nil {
		return err
	}
	agg, err := dbstate.New(dirs).SanityOldNaming().Logger(log.Root()).WithErigonDBSettings(erigonDBSettings).Open(ctx)
	if err != nil {
		return err
	}
	defer agg.Close()
	elDB, err := temporal.New(chainDB, agg, allSnapshots)
	if err != nil {
		return err
	}
	if err := elDB.OpenStateSnapshots(ctx); err != nil {
		return err
	}
	eth1Getter := getters.NewExecutionSnapshotReader(ctx, blockReader, elDB)
	eth1Getter.SetBeaconChainConfig(beaconConfig)
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	if err := csn.OpenFolder(); err != nil {
		return err
	}
	defer csn.Close()
	snr := freezeblocks.NewBeaconSnapshotReader(csn, eth1Getter, beaconConfig)
	gSpot, err := initial_state.GetGenesisState(ctx, t)
	if err != nil {
		return err
	}

	snTypes := snapshotsync.MakeCaplinStateSnapshotsTypes(db, beaconConfig)
	stateSn := snapshotsync.NewCaplinStateSnapshots(freezingCfg, dirs, snTypes, log.Root())
	if err := stateSn.OpenFolder(); err != nil {
		return err
	}
	defer stateSn.Close()
	if _, err := state_accessors.FillStaticValidatorsTableIfNeeded(ctx, log.Root(), stateSn, vt); err != nil {
		return err
	}

	genesisValidatorsRoot := gSpot.GenesisValidatorsRoot()
	bs, err := checkpoint_sync.NewRemoteCheckpointSync(beaconConfig, t, genesisValidatorsRoot).GetLatestBeaconState(ctx)
	if err != nil {
		return err
	}
	sn := synced_data.NewSyncedDataManager(beaconConfig, true)
	if err := sn.OnHeadState(bs); err != nil {
		return err
	}

	r.withPPROF.withProfile()
	hr := historical_states_reader.NewHistoricalStatesReader(beaconConfig, snr, vt, gSpot, stateSn, sn)
	start := time.Now()
	haveState, err := hr.ReadHistoricalState(ctx, tx, r.CompareSlot)
	if err != nil {
		return err
	}
	endTime := time.Since(start)
	hRoot, err := haveState.HashSSZ()
	if err != nil {
		return err
	}
	log.Info("Got state", "slot", haveState.Slot(), "root", common.Hash(hRoot), "elapsed", endTime)

	if err := haveState.InitBeaconState(); err != nil {
		return err
	}

	v := haveState.Version()
	// encode and decode the state
	enc, err := haveState.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	haveState = state.New(beaconConfig)
	if err := haveState.DecodeSSZ(enc, int(v)); err != nil {
		return err
	}
	if r.Out != "" {
		// create file
		if err := os.WriteFile(r.Out, enc, 0o644); err != nil {
			return err
		}
	}

	hRoot, err = haveState.HashSSZ()
	if err != nil {
		return err
	}
	if r.CompareFile == "" {
		return nil
	}
	// Read the content of CompareFile in a []byte  without afero
	rawBytes, err := os.ReadFile(r.CompareFile)
	if err != nil {
		return err
	}
	// Decode the []byte into a state
	wantState := state.New(beaconConfig)
	if err := wantState.DecodeSSZ(rawBytes, int(haveState.Version())); err != nil {
		return err
	}
	wRoot, err := wantState.HashSSZ()
	if err != nil {
		return err
	}
	if hRoot != wRoot {
		haveState.PrintLeaves()
		wantState.PrintLeaves()
		for i := range min(haveState.ValidatorLength(), wantState.ValidatorLength()) {
			have, want := haveState.ValidatorSet().Get(i), wantState.ValidatorSet().Get(i)
			// Compare each field
			if have.PublicKey() != want.PublicKey() {
				log.Error("PublicKey mismatch", "index", i, "have", have.PublicKey(), "want", want.PublicKey())
			}
			if have.WithdrawalCredentials() != want.WithdrawalCredentials() {
				log.Error("WithdrawalCredentials mismatch", "index", i, "have", have.WithdrawalCredentials(), "want", want.WithdrawalCredentials())
			}
			if have.EffectiveBalance() != want.EffectiveBalance() {
				log.Error("EffectiveBalance mismatch", "index", i, "have", have.EffectiveBalance(), "want", want.EffectiveBalance())
			}
			if have.Slashed() != want.Slashed() {
				log.Error("Slashed mismatch", "index", i, "have", have.Slashed(), "want", want.Slashed())
			}
			if have.ActivationEligibilityEpoch() != want.ActivationEligibilityEpoch() {
				log.Error("ActivationEligibilityEpoch mismatch", "index", i, "have", have.ActivationEligibilityEpoch(), "want", want.ActivationEligibilityEpoch())
			}
			if have.ActivationEpoch() != want.ActivationEpoch() {
				log.Error("ActivationEpoch mismatch", "index", i, "have", have.ActivationEpoch(), "want", want.ActivationEpoch())
			}
			if have.ExitEpoch() != want.ExitEpoch() {
				log.Error("ExitEpoch mismatch", "index", i, "have", have.ExitEpoch(), "want", want.ExitEpoch())
			}
			if have.WithdrawableEpoch() != want.WithdrawableEpoch() {
				log.Error("WithdrawableEpoch mismatch", "index", i, "have", have.WithdrawableEpoch(), "want", want.WithdrawableEpoch())
			}
		}
		return fmt.Errorf("state mismatch: got %s, want %s", common.Hash(hRoot), common.Hash(wRoot))
	}
	return nil
}

type ArchiveSanitizer struct {
	chainCfg
	outputFolder
	BeaconApiURL string
	IntervalSlot uint64 // odd number so that we can test many potential cases.
	StartSlot    uint64
	FaultOut     string
}

func getBeaconJSON(ctx context.Context, beaconApiURL, path string, out any) (int, error) {
	base, err := url.Parse(beaconApiURL)
	if err != nil {
		return 0, fmt.Errorf("beacon %s: %w", path, blobfetch.RedactURLError(err))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base.JoinPath(path).String(), nil)
	if err != nil {
		return 0, fmt.Errorf("beacon %s: %w", path, blobfetch.RedactURLError(err))
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("beacon %s: %w", path, blobfetch.RedactURLError(err))
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, fmt.Errorf("beacon %s: bad status code %d", path, resp.StatusCode)
	}
	if err := json.NewDecoder(blobfetch.RedactBody(resp.Body)).Decode(out); err != nil {
		return resp.StatusCode, fmt.Errorf("beacon %s: %w", path, err)
	}
	return resp.StatusCode, nil
}

func getHead(ctx context.Context, beaconApiURL string) (uint64, error) {
	var headResponse struct {
		Data []struct {
			Slot string `json:"slot"`
		} `json:"data"`
	}
	if _, err := getBeaconJSON(ctx, beaconApiURL, "eth/v2/debug/beacon/heads", &headResponse); err != nil {
		return 0, err
	}
	if len(headResponse.Data) == 0 {
		return 0, errors.New("beacon eth/v2/debug/beacon/heads: no head found")
	}
	slot, err := strconv.ParseUint(headResponse.Data[0].Slot, 10, 64)
	if err != nil {
		return 0, errors.New("beacon eth/v2/debug/beacon/heads: invalid beacon head slot")
	}
	return slot, nil
}

var errNoStateRoot = errors.New("no state root found")

type beaconRoot struct {
	hash common.Hash
}

func (r *beaconRoot) UnmarshalJSON(b []byte) error {
	var s *string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	if s == nil || *s == "" {
		return errNoStateRoot
	}
	if err := r.hash.UnmarshalText([]byte(*s)); err != nil {
		return err
	}
	if r.hash == (common.Hash{}) {
		return errNoStateRoot
	}
	return nil
}

func getStateRootAtSlot(ctx context.Context, beaconApiURL string, slot uint64) (common.Hash, error) {
	var response struct {
		Data struct {
			Root beaconRoot `json:"root"`
		} `json:"data"`
	}
	path := fmt.Sprintf("eth/v1/beacon/states/%d/root", slot)
	status, err := getBeaconJSON(ctx, beaconApiURL, path, &response)
	if status == http.StatusNotFound {
		return common.Hash{}, nil
	}
	if err != nil {
		return common.Hash{}, err
	}
	if response.Data.Root.hash == (common.Hash{}) {
		return common.Hash{}, fmt.Errorf("beacon %s: %w", path, errNoStateRoot)
	}
	return response.Data.Root.hash, nil
}

func getBeaconState(ctx context.Context, beaconConfig *clparams.BeaconChainConfig, uri string, slot uint64) (*state.CachingBeaconState, error) {
	log.Info("[Checkpoint Sync] Requesting beacon state", "endpoint", blobfetch.RedactEndpoint(uri), "slot", slot)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil)
	if err != nil {
		return nil, blobfetch.RedactURLError(err)
	}

	req.Header.Set("Accept", "application/octet-stream")
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, blobfetch.RedactURLError(err)
	}
	defer func() {
		err = r.Body.Close()
	}()
	if r.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("checkpoint sync failed, bad status code %d", r.StatusCode)
	}
	marshaled, err := io.ReadAll(blobfetch.RedactBody(r.Body))
	if err != nil {
		return nil, fmt.Errorf("checkpoint sync read failed %w", err)
	}

	epoch := slot / beaconConfig.SlotsPerEpoch

	beaconState := state.New(beaconConfig)
	err = beaconState.DecodeSSZ(marshaled, int(beaconConfig.GetCurrentStateVersion(epoch)))
	if err != nil {
		return nil, fmt.Errorf("checkpoint sync decode failed %w", err)
	}
	return beaconState, nil
}

func (a *ArchiveSanitizer) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(a.Chain)
	if err != nil {
		return err
	}
	base, err := url.Parse(a.BeaconApiURL)
	if err != nil {
		return blobfetch.RedactURLError(err)
	}
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))

	// retrieve the head slot first through /eth/v2/debug/beacon/heads
	headSlot, err := getHead(ctx, a.BeaconApiURL)
	if err != nil {
		return err
	}
	for i := a.StartSlot; i < headSlot; i += a.IntervalSlot {
		// retrieve the state root at slot i and skip if not found (can happen)
		stateRoot, err := getStateRootAtSlot(ctx, a.BeaconApiURL, i)
		if err != nil {
			return err
		}
		if stateRoot == (common.Hash{}) {
			continue
		}
		state, err := getBeaconState(ctx, beaconConfig, base.JoinPath(fmt.Sprintf("eth/v2/debug/beacon/states/%d", i)).String(), i)
		if err != nil {
			return err
		}
		stateRoot2, err := state.HashSSZ()
		if err != nil {
			return err
		}
		if stateRoot != stateRoot2 {
			if a.FaultOut != "" {
				enc, err := state.EncodeSSZ(nil)
				if err != nil {
					return err
				}
				if err := os.WriteFile(a.FaultOut, enc, 0o644); err != nil {
					return err
				}
			}
			return fmt.Errorf("state mismatch at slot %d: got %x, want %x", i, stateRoot2, stateRoot)
		}
		log.Info("State at slot", "slot", i, "root", stateRoot)
	}
	return nil
}

type CompareRoots struct {
	Ref, Target string
	From, To    uint64
	OutCSV      string
}

func (c *CompareRoots) Run(ctx context.Context) (err error) {
	if c.From >= c.To {
		return errors.New("--from must be less than --to")
	}
	nodes := [...]struct{ name, url string }{{"ref", c.Ref}, {"target", c.Target}}
	for _, node := range nodes {
		if !blobfetch.ValidEndpoint(node.url) {
			return fmt.Errorf("--%s is not an http or https URL with a host", node.name)
		}
	}
	out, err := os.Create(c.OutCSV)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	if _, err := fmt.Fprintln(out, "slot,result,ref_root,target_root,ref_ns,target_ns"); err != nil {
		return err
	}
	order := [2]int{0, 1}
	var mismatched, missing uint64
	for slot := c.From; slot < c.To; slot++ {
		var roots [2]string
		var elapsed [2]time.Duration
		for _, i := range order {
			reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			start := time.Now()
			root, err := getStateRootAtSlot(reqCtx, nodes[i].url, slot)
			elapsed[i] = time.Since(start)
			cancel()
			if err != nil {
				return fmt.Errorf("%s: %w", nodes[i].name, err)
			}
			if root != (common.Hash{}) {
				roots[i] = root.Hex()
			}
		}
		order[0], order[1] = order[1], order[0]
		result := "match"
		switch {
		case roots[0] == "" || roots[1] == "":
			result = "missing"
			missing++
		case roots[0] != roots[1]:
			result = "mismatch"
			mismatched++
		}
		if _, err := fmt.Fprintf(out, "%d,%s,%s,%s,%d,%d\n", slot, result, roots[0], roots[1], elapsed[0].Nanoseconds(), elapsed[1].Nanoseconds()); err != nil {
			return err
		}
	}
	if mismatched != 0 || missing != 0 {
		return fmt.Errorf("state roots: %d mismatched, %d missing", mismatched, missing)
	}
	return nil
}

type BenchmarkNode struct {
	chainCfg
	BaseURL  string
	Endpoint string
	OutCSV   string
	Accept   string
	Head     bool
	Method   string
	Body     string
}

func (b *BenchmarkNode) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(b.Chain)
	if err != nil {
		return err
	}
	base, err := url.Parse(b.BaseURL)
	if err != nil {
		return blobfetch.RedactURLError(err)
	}
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))

	// retrieve the head slot first through /eth/v2/debug/beacon/heads
	headSlot, err := getHead(ctx, b.BaseURL)
	if err != nil {
		return err
	}
	startSlot := 0
	interval := 20_000
	if b.Head {
		startSlot = int(headSlot) - 20
		interval = 1
	}
	// make a csv file
	f, err := os.Create(b.OutCSV)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString("slot,elapsed\n")
	if err != nil {
		return err
	}

	for i := uint64(startSlot); i < headSlot; i += uint64(interval) {
		path := strings.Replace(b.Endpoint, "{slot}", strconv.FormatUint(i, 10), 1)
		path = strings.Replace(path, "{epoch}", strconv.FormatUint(i/beaconConfig.SlotsPerEpoch, 10), 1)
		ref, err := url.Parse(path)
		if err != nil {
			return blobfetch.RedactURLError(err)
		}
		u := base.JoinPath(ref.EscapedPath())
		u.RawQuery = joinRawQueries(base.RawQuery, ref.RawQuery)
		elapsed, err := timeRequest(ctx, u.String(), b.Accept, b.Method, b.Body)
		if err != nil {
			log.Warn("Failed to benchmark", "slot", i, "error", err)
			continue
		}
		_, err = fmt.Fprintf(f, "%d,%d\n", i, elapsed.Milliseconds())
		if err != nil {
			return err
		}
		log.Info("Benchmarked", "slot", i, "elapsed", elapsed)
	}
	return nil
}

func joinRawQueries(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	default:
		return a + "&" + b
	}
}

func timeRequest(ctx context.Context, uri, accept, method, body string) (time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, method, uri, nil)
	if err != nil {
		return 0, blobfetch.RedactURLError(err)
	}
	if method == "POST" {
		req.Body = io.NopCloser(strings.NewReader(body))
	}
	req.Header.Set("Accept", accept)
	start := time.Now()
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, blobfetch.RedactURLError(err)
	}
	defer r.Body.Close()
	if r.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("bad status code %d", r.StatusCode)
	}
	_, err = io.ReadAll(blobfetch.RedactBody(r.Body)) // we wait for the body to be read
	if err != nil {
		return 0, err
	}
	return time.Since(start), nil
}

type BlobArchiveStoreCheck struct {
	// A partial sidecar set is still worth refetching one blob for, so discarding it is opt-in:
	// the audit has to be safe to run on a datadir about to be published from.
	RemoveMismatched bool

	chainCfg
	outputFolder
	FromSlot uint64
	MinSlot  uint64
}

type blobSlotRange struct{ first, last uint64 }

type blobSlotRanges []blobSlotRange

func hotBlobRanges(segments []*snapshotsync.VisibleSegment, first, last uint64) blobSlotRanges {
	var ranges blobSlotRanges
	for _, segment := range segments {
		if segment.From() > last {
			break
		}
		if first < segment.From() {
			ranges = append(ranges, blobSlotRange{first, segment.From() - 1})
		}
		first = max(first, segment.To())
	}
	if first <= last {
		ranges = append(ranges, blobSlotRange{first, last})
	}
	return ranges
}

func (ranges blobSlotRanges) backward(yield func(uint64) bool) {
	for _, slots := range slices.Backward(ranges) {
		for slot := slots.last; slot >= slots.first; slot-- {
			if !yield(slot) {
				return
			}
			if slot == slots.first {
				break
			}
		}
	}
}

func (b *BlobArchiveStoreCheck) storeCheckRanges(cfg *clparams.BeaconChainConfig, segments []*snapshotsync.VisibleSegment) blobSlotRanges {
	return hotBlobRanges(segments, max(cfg.DenebForkEpoch*cfg.SlotsPerEpoch, b.MinSlot), b.FromSlot)
}

func (b *BlobArchiveStoreCheck) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(b.Chain)
	if err != nil {
		return err
	}
	dirs, unlock, err := b.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()

	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))
	log.Info("Started archive node checking", "chain", b.Chain)

	db, blobStorage, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = b.Chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	if err := csn.OpenFolder(); err != nil {
		return err
	}
	defer csn.Close()
	snr := freezeblocks.NewBeaconSnapshotReader(csn, nil, beaconConfig)

	view := csn.View()
	defer view.Close()
	ranges := b.storeCheckRanges(beaconConfig, view.BlobSidecars())
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	mismatched, unresolved, err := checkBlobStore(ctx, tx, snr, blobStorage, ranges, b.RemoveMismatched)
	log.Info("Blob archive store check finished", "mismatchedSlots", mismatched, "unresolvedSlots", unresolved,
		"scannedRanges", ranges, "removed", b.RemoveMismatched)
	return err
}

// checkBlobStore reports how many blob-bearing slots hold a different number of sidecars than
// their block commits to (a Gloas block whose payload was skipped may also hold none), and how many
// could not be checked at all. Unresolved slots are an error:
// an audit that silently skips them reports completeness it never established.
func checkBlobStore(ctx context.Context, tx kv.Tx, snr freezeblocks.BeaconSnapshotReader, blobStorage blob_storage.BlobStorage, ranges blobSlotRanges, removeMismatched bool) (uint64, uint64, error) {
	var mismatched, unresolved uint64
	for i := range ranges.backward {
		blk, err := snr.ReadBeaconBlockBodyBySlot(ctx, tx, i)
		if err != nil {
			return mismatched, unresolved, err
		}
		if blk == nil {
			continue
		}
		if blk.Version() < clparams.DenebVersion {
			continue
		}
		if blk.Block.Slot%10_000 == 0 {
			log.Info("Checking slot", "slot", blk.Block.Slot)
		}
		// Sidecars are keyed by the canonical root, and ReadBeaconBlockBodyBySlot returns a block
		// without its execution payload, so its own hash is not that root.
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, i)
		if err != nil {
			return mismatched, unresolved, err
		}
		if blockRoot == (common.Hash{}) {
			unresolved++
			log.Warn("Slot has no canonical root, cannot be checked", "slot", i)
			continue
		}

		haveBlobs, err := blobStorage.KzgCommitmentsCount(ctx, blockRoot)
		if err != nil {
			return mismatched, unresolved, err
		}
		wantBlobs, payloadUnresolved, err := blobfetch.ExpectedBlobs(ctx, tx, snr, blockRoot, blk)
		if err != nil {
			return mismatched, unresolved, err
		}
		if payloadUnresolved && haveBlobs == 0 {
			unresolved++
			log.Warn("Slot has an unknown payload status, cannot be checked", "slot", i, "blockRoot", fmt.Sprintf("%x", blockRoot))
			continue
		}
		if wantBlobs == 0 && haveBlobs > 0 {
			wantBlobs = blobfetch.BlobCount(blk)
		}
		missingIndex := -1
		if haveBlobs == uint32(wantBlobs) {
			for idx := range wantBlobs {
				present, err := blobStorage.BlobSidecarExists(ctx, i, blockRoot, uint64(idx))
				if err != nil {
					return mismatched, unresolved, err
				}
				if !present {
					missingIndex = idx
					break
				}
			}
		}
		if haveBlobs != uint32(wantBlobs) || missingIndex >= 0 {
			mismatched++
			if removeMismatched {
				if err := blobStorage.RemoveBlobSidecars(ctx, i, blockRoot); err != nil {
					return mismatched, unresolved, err
				}
			}
			log.Warn("Slot", "slot", i, "blockRoot", fmt.Sprintf("%x", blockRoot),
				"have", haveBlobs, "want", wantBlobs, "missingIndex", missingIndex,
				"removed", removeMismatched)
		}
	}
	if unresolved > 0 {
		return mismatched, unresolved, fmt.Errorf("%d slots could not be checked: no canonical block root or unknown payload status, so the audit is incomplete over this range", unresolved)
	}
	return mismatched, unresolved, nil
}

type DumpBlobsSnapshots struct {
	chainCfg
	outputFolder

	From, To  uint64
	Overwrite bool
}

func (c *DumpBlobsSnapshots) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(c.Chain)
	if err != nil {
		return err
	}
	dirs, unlock, err := c.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()

	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started chain download", "chain", c.Chain)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))

	db, blobStorage, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()
	var to uint64
	if err := db.View(ctx, func(tx kv.Tx) (err error) {
		if c.To == 0 {
			to, err = beacon_indicies.ReadHighestFinalized(tx)
			return
		}
		to = c.To
		return
	}); err != nil {
		return err
	}

	csn, frozenBlocks, err := openFrozenBeaconBlocks(beaconConfig, dirs, c.Chain)
	if err != nil {
		return err
	}
	defer csn.Close()

	onDisk, pinned, lockFound, err := frozenBlobSegments(dirs)
	if err != nil {
		return err
	}
	if !lockFound {
		log.Warn("Preverified lock not found, so pinned segment versions are not checked", "path", dirs.PreverifiedPath())
	}
	starts, err := blobDumpPlan(beaconConfig, c.From, to, frozenBlocks, onDisk, pinned, c.Overwrite)
	if err != nil {
		return err
	}
	log.Info("Dumping blob segments", "segments", len(starts), "to", to, "frozenBlocks", frozenBlocks, "overwrite", c.Overwrite)

	blobCount := freezeblocks.BlobCountFromBlocks(ctx, csn, freezeblocks.NewBeaconSnapshotReader(csn, nil, beaconConfig))

	for _, start := range starts {
		if err := dumpBlobSegment(ctx, db, blobStorage, start, 0, dirs, blobCount); err != nil {
			return err
		}
	}
	return nil
}

func openFrozenBeaconBlocks(beaconConfig *clparams.BeaconChainConfig, dirs datadir.Dirs, chain string) (*freezeblocks.CaplinSnapshots, uint64, error) {
	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	if err := csn.OpenBeaconBlocks(); err != nil {
		csn.Close()
		return nil, 0, err
	}
	frozenBlocks := csn.VisibleSegmentsMaxTo(snaptype.BeaconBlocks.Enum())
	return csn, frozenBlocks, nil
}

func dumpBlobSegment(ctx context.Context, db kv.RoDB, blobStorage blob_storage.BlobStorage, start uint64, salt uint32, dirs datadir.Dirs, blobCount freezeblocks.BlobCountBySlotFn) error {
	end := start + snaptype.CaplinMergeLimit
	log.Info("Dumping blobs sidecars", "from", start, "to", end)
	return freezeblocks.DumpBlobSidecarsRange(ctx, db, blobStorage, start, end, salt, dirs, estimate.CompressSnapshot.Workers(), blobCount, log.LvlInfo, log.Root())
}

func blobDumpPlan(beaconConfig *clparams.BeaconChainConfig, from, to, frozenBlocks uint64, onDisk, pinned []snaptype.FileInfo, overwrite bool) ([]uint64, error) {
	denebStart := ((beaconConfig.DenebForkEpoch * beaconConfig.SlotsPerEpoch) / snaptype.CaplinMergeLimit) * snaptype.CaplinMergeLimit
	if from == 0 {
		from = denebStart
	}
	if from%snaptype.CaplinMergeLimit != 0 {
		return nil, fmt.Errorf("--from must be a multiple of %d, got %d", snaptype.CaplinMergeLimit, from)
	}
	if from < denebStart {
		return nil, fmt.Errorf("--from %d is below the Deneb fork boundary %d", from, denebStart)
	}
	to = min(to, frozenBlocks)
	current := snaptype.BlobSidecars.Versions().Current
	var starts []uint64
	for start := from; start < to && to-start >= snaptype.CaplinMergeLimit; start += snaptype.CaplinMergeLimit {
		end := start + snaptype.CaplinMergeLimit
		covers := func(f snaptype.FileInfo) bool { return f.From <= start && end <= f.To }
		if slices.ContainsFunc(onDisk, covers) || slices.ContainsFunc(pinned, covers) {
			if !overwrite {
				continue
			}
			if i := slices.IndexFunc(pinned, covers); i >= 0 {
				return nil, fmt.Errorf("%s pins slots %d-%d in %s; rebuild it with capcli blob-snapshots-repair", pinned[i].Name(), start, end, datadir.PreverifiedFileName)
			}
			if i := slices.IndexFunc(onDisk, func(f snaptype.FileInfo) bool { return covers(f) && f.Version != current }); i >= 0 {
				return nil, fmt.Errorf("%s covers slots %d-%d at a version other than %s, so overwriting it would leave two segments for one range", onDisk[i].Name(), start, end, current)
			}
		}
		starts = append(starts, start)
	}
	return starts, nil
}

func readPreverified(path string) (map[string]string, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	hashes, err := downloader.ParseChainToml(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return hashes, nil
}

func frozenBlobSegments(dirs datadir.Dirs) (onDisk, pinned []snaptype.FileInfo, lockFound bool, err error) {
	onDisk, err = snaptype.Segments(dirs.Snap)
	if err != nil {
		return nil, nil, false, err
	}
	hashes, err := readPreverified(dirs.PreverifiedPath())
	if err != nil {
		return nil, nil, false, err
	}
	lockFound = hashes != nil
	for name := range hashes {
		if f, _, ok := snaptype.ParseFileName(dirs.Snap, name); ok {
			pinned = append(pinned, f)
		}
	}
	notBlobSegment := func(f snaptype.FileInfo) bool {
		return f.Ext != ".seg" || f.Type == nil || f.Type.Enum() != snaptype.CaplinEnums.BlobSidecars
	}
	return slices.DeleteFunc(onDisk, notBlobSegment), slices.DeleteFunc(pinned, notBlobSegment), lockFound, nil
}

type CheckBlobsSnapshots struct {
	chainCfg
	outputFolder
	withPPROF
}

func (c *CheckBlobsSnapshots) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(c.Chain)
	if err != nil {
		return err
	}
	dirs, unlock, err := c.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()

	c.withProfile()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started the checking process", "chain", c.Chain)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))

	db, blobStorage, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = c.Chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	if err := csn.OpenFolder(); err != nil {
		return err
	}
	defer csn.Close()
	to := csn.FrozenBlobs()

	for i := beaconConfig.SlotsPerEpoch*beaconConfig.DenebForkEpoch + 1; i < to; i++ {
		sds, err := csn.ReadBlobSidecars(i)
		if err != nil {
			return err
		}
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, i)
		if err != nil {
			return err
		}

		haveSds, _, err := blobStorage.ReadBlobSidecars(ctx, i, blockRoot)
		if err != nil {
			return err
		}
		for i, sd := range sds {
			if sd.Blob != haveSds[i].Blob {
				return fmt.Errorf("slot %d: blob %d mismatch", i, i)
			}
		}
		if i%2000 == 0 {
			log.Info("Successfully checked", "slot", i)
		}
	}
	return nil
}

type CheckBlobsSnapshotsCount struct {
	chainCfg
	outputFolder
	withPPROF
	From           uint64
	CheckNeedRegen bool
}

func (c *CheckBlobsSnapshotsCount) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(c.Chain)
	if err != nil {
		return err
	}
	dirs, unlock, err := c.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()

	c.withProfile()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started the checking process", "chain", c.Chain)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))

	db, _, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = c.Chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	if err := csn.OpenFolder(); err != nil {
		return err
	}
	defer csn.Close()
	to := csn.FrozenBlobs()
	snr := freezeblocks.NewBeaconSnapshotReader(csn, nil, beaconConfig)
	blobCountFn := freezeblocks.BlobCountFromBlocks(ctx, csn, snr)
	start := max(beaconConfig.SlotsPerEpoch*beaconConfig.DenebForkEpoch+1, c.From)
	slotsToRegen := map[uint64]struct{}{}
	for i := start; i < to; i++ {
		sds, err := csn.ReadBlobSidecars(i)
		if errors.Is(err, snapshotsync.ErrMissingWord) {
			log.Warn("Blob sidecars missing in their segment", "slot", i, "err", err)
		} else if err != nil {
			return err
		}

		bBlock, err := snr.ReadBeaconBlockBodyBySlot(ctx, tx, i)
		if err != nil {
			return err
		}
		if bBlock == nil {
			continue
		}
		wantCommitments := 0
		if c := bBlock.Block.Body.GetBlobKzgCommitments(); c != nil {
			wantCommitments = c.Len()
		}
		if wantCommitments > 0 && len(sds) == 0 {
			count, payloadSkipped, err := blobCountFn(tx, i)
			if err != nil {
				return err
			}
			if payloadSkipped {
				wantCommitments = int(count)
			}
		}
		if len(sds) != wantCommitments {
			if !c.CheckNeedRegen {
				return fmt.Errorf("slot %d: blob count mismatch, have %d, want %d", i, len(sds), wantCommitments)
			}
			log.Warn("Slot", "slot", i, "have", len(sds), "want", wantCommitments)
			slotsToRegen[i] = struct{}{}
		}
		if i%2000 == 0 {
			log.Info("Successfully checked", "slot", i)
		}
	}
	if c.CheckNeedRegen {
		for slot := range slotsToRegen {
			log.Info("The following slot need to be regenerated", "slot", slot)
		}
	}
	return nil
}

type DumpBlobsSnapshotsToStore struct {
	chainCfg
	outputFolder
	withPPROF
}

func (c *DumpBlobsSnapshotsToStore) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(c.Chain)
	if err != nil {
		return err
	}
	dirs, unlock, err := c.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()

	c.withProfile()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started the dumping process", "chain", c.Chain)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))

	db, blobStore, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = c.Chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	if err := csn.OpenFolder(); err != nil {
		return err
	}
	defer csn.Close()
	to := csn.FrozenBlobs()
	start := max(beaconConfig.SlotsPerEpoch * beaconConfig.DenebForkEpoch)
	for i := start; i < to; i++ {
		sds, err := csn.ReadBlobSidecars(i)
		if err != nil {
			return err
		}
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, i)
		if err != nil {
			return err
		}
		if blockRoot == (common.Hash{}) {
			continue
		}
		if err := blobStore.WriteBlobSidecars(ctx, blockRoot, sds); err != nil {
			return err
		}
		if i%2000 == 0 {
			log.Info("Successfully dumped", "slot", i)
		}
	}

	return nil
}

type DumpStateSnapshots struct {
	chainCfg
	outputFolder
	To       uint64
	StepSize uint64
}

func (c *DumpStateSnapshots) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(c.Chain)
	if err != nil {
		return err
	}
	dirs, unlock, err := c.lockDatadir()
	if err != nil {
		return err
	}
	defer unlock()

	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started chain download", "chain", c.Chain)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))

	db, _, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()
	var to uint64
	if err := db.View(ctx, func(tx kv.Tx) (err error) {
		if c.To == 0 {
			to, err = state_accessors.GetStateProcessingProgress(tx)
			return
		}
		to = c.To
		return
	}); err != nil {
		return err
	}

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = c.Chain

	snTypes := snapshotsync.MakeCaplinStateSnapshotsTypes(db, beaconConfig)
	stateSn := snapshotsync.NewCaplinStateSnapshots(freezingCfg, dirs, snTypes, log.Root())
	if err := stateSn.OpenFolder(); err != nil {
		return err
	}
	defer stateSn.Close()
	r, _ := stateSn.Get(kv.BlockRoot, 999424)
	fmt.Printf("%x\n", r)

	if err := stateSn.DumpCaplinState(ctx, to, c.StepSize, 0, dirs, runtime.NumCPU(), log.LvlInfo, log.Root()); err != nil {
		return err
	}
	if err := stateSn.OpenFolder(); err != nil {
		return err
	}
	r, _ = stateSn.Get(kv.BlockRoot, 999424)
	fmt.Printf("%x\n", r)

	return nil
}

type MakeDepositArgs struct {
	PrivateKey         string
	WithdrawalAddress  string
	AmountEth          uint64 // in ETH
	DomainDeposit      string // 0x03000000 for mainnet
	GenesisForkVersion string // 0x00000000 for mainnet
}

func (m *MakeDepositArgs) Run(ctx context.Context) error {
	var privateKeyBls *bls.PrivateKey
	if m.PrivateKey == "" {
		var err error
		privateKeyBls, err = bls.GenerateKey()
		if err != nil {
			return fmt.Errorf("failed to generate private key: %w", err)
		}
	} else {
		var err error
		privateKeyBls, err = bls.NewPrivateKeyFromBytes(common.Hex2Bytes(m.PrivateKey))
		if err != nil {
			return fmt.Errorf("failed to create private key from bytes: %w", err)
		}
	}
	withdrawalAddress := common.HexToAddress(m.WithdrawalAddress)
	if withdrawalAddress == (common.Address{}) {
		return fmt.Errorf("invalid withdrawal address: %s", m.WithdrawalAddress)
	}

	publicKey := privateKeyBls.PublicKey()
	if publicKey == nil {
		return errors.New("failed to get public key from private key")
	}
	// get the public key in compressed bytes format
	publicKey48 := common.Bytes48(bls.CompressPublicKey(publicKey))
	// amount in gwei
	amountGwei := m.AmountEth * 1_000_000_000

	var credentials common.Hash
	credentials[0] = 0x2
	copy(credentials[1:], make([]byte, 11))
	copy(credentials[12:], withdrawalAddress[:])

	var genesisForkVersion clparams.ConfigForkVersion
	var genesisForkVersion4 common.Bytes4

	if err := genesisForkVersion4.UnmarshalText([]byte(m.GenesisForkVersion)); err != nil {
		return fmt.Errorf("failed to parse genesis fork version: %w", err)
	}
	genesisForkVersion = clparams.ConfigForkVersion(utils.Bytes4ToUint32(genesisForkVersion4))

	deposit := &cltypes.DepositData{
		PubKey:                publicKey48,
		WithdrawalCredentials: credentials,
		Amount:                amountGwei,
		// Signature:             nil, // will be set later
	}

	// trim 0x prefix if present
	if len(m.DomainDeposit) > 2 && m.DomainDeposit[:2] == "0x" {
		m.DomainDeposit = m.DomainDeposit[2:]
	}

	domainDeposit := common.Hex2Bytes(m.DomainDeposit)

	domain, err := fork.ComputeDomain(
		domainDeposit,
		utils.Uint32ToBytes4(uint32(genesisForkVersion)),
		[32]byte{},
	)
	if err != nil {
		return fmt.Errorf("failed to compute domain: %w", err)
	}

	depositMessageRootForSigning, err := deposit.MessageHash()
	if err != nil {
		return err
	}

	messageToSign := crypto.Sha256(depositMessageRootForSigning[:], domain)

	signature := privateKeyBls.Sign(messageToSign[:])
	signatureBytes := signature.Bytes()

	var signature96 common.Bytes96
	if len(signatureBytes) != 96 {
		return fmt.Errorf("signature length is not 96 bytes, got %d bytes", len(signatureBytes))
	}
	copy(signature96[:], signatureBytes)
	deposit.Signature = signature96

	depositTreeRoot, err := deposit.HashSSZ()
	if err != nil {
		return fmt.Errorf("failed to compute deposit tree root: %w", err)
	}

	privateKey := privateKeyBls.Bytes()

	// Print all the details in json format
	depositDetails := map[string]any{
		"deposit":           deposit,
		"deposit_tree_root": common.Hash(depositTreeRoot),
		"private_key":       "0x" + common.Bytes2Hex(privateKey),
	}

	depositJSON, err := json.MarshalIndent(depositDetails, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal deposit details to JSON: %w", err)
	}
	fmt.Println(string(depositJSON))
	return nil
}
