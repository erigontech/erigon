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

	"github.com/pelletier/go-toml/v2"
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
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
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
	s, err := c.withSentinel.connectSentinel()
	if err != nil {
		return err
	}

	_, beaconConfig, networkType, err := clparams.GetConfigsByNetworkName(c.Chain)
	if err != nil {
		return err
	}
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))
	log.Info("Started chain download", "chain", c.Chain)

	dirs := datadir.New(c.Datadir)

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = c.Chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	defer csn.Close()
	bs, err := checkpoint_sync.NewRemoteCheckpointSync(beaconConfig, networkType).GetLatestBeaconState(ctx)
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
	downloader.SetGloasSuccessorValidator(network.NewGloasSuccessorValidator(bs, bRoot))
	downloader.SetGloasEnvelopeSignatureValidator(bs)
	if urls := clparams.GetAllCheckpointSyncEndpoints(networkType); len(urls) > 0 {
		downloader.SetHTTPFallbackURL(urls[0])
	}
	cfg := stages.StageHistoryReconstruction(downloader, antiquary.NewAntiquary(ctx, nil, nil, nil, nil, dirs, nil, nil, nil, nil, nil, nil, nil, false, false, false, false, nil), csn, db, nil, beaconConfig, clparams.CaplinConfig{}, true, bRoot, bs.Slot(), "/tmp", 300*time.Millisecond, nil, nil, blobStorage, log.Root(), nil, nil)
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
	marshaled, err := io.ReadAll(r.Body)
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

	dirs := datadir.New(c.Datadir)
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
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started chain download", "chain", c.Chain)

	dirs := datadir.New(c.Datadir)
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

	salt, err := snaptype.GetIndexSalt(dirs.Snap, log.Root())
	if err != nil {
		return err
	}

	return freezeblocks.DumpBeaconBlocks(ctx, db, 0, to, salt, dirs, estimate.CompressSnapshot.Workers(), log.LvlInfo, log.Root())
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
	c.withProfile()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started the checking process", "chain", c.Chain, "datadir", c.Datadir)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))

	dirs := datadir.New(c.Datadir)

	db, _, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = c.Chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	if err := csn.OpenFolder(); err != nil {
		return err
	}
	defer csn.Close()
	return checkSnapshots(ctx, db, csn)
}

var errGenesisHeaderMissing = errors.New("genesis header is nil")

func checkSnapshots(ctx context.Context, db kv.RoDB, csn *freezeblocks.CaplinSnapshots) error {
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	to, err := beacon_indicies.ReadHighestFinalized(tx)
	if err != nil {
		return err
	}
	to = (to / snaptype.CaplinMergeLimit) * snaptype.CaplinMergeLimit
	err = checkSnapshotHeaders(ctx, csn, 0, max(1, to), nil)
	if errors.Is(err, errGenesisHeaderMissing) {
		log.Warn("beaconIndices up to", "block", to, "caplinSnapIndexMax", csn.IndicesMax())
	}
	return err
}

func checkSnapshotHeaders(ctx context.Context, csn *freezeblocks.CaplinSnapshots, from, to uint64, index kv.Tx) error {
	previousBlockRoot, err := frozenBlockRootBefore(ctx, csn, from)
	if err != nil {
		return err
	}
	for slot := from; slot < to; slot++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		header, _, _, err := csn.ReadHeader(slot, nil)
		if err != nil {
			return err
		}
		var root common.Hash
		if header != nil {
			if slot != 0 && header.Header.ParentRoot != previousBlockRoot {
				return fmt.Errorf("snapshot %d has invalid parent root", slot)
			}
			root, err = header.Header.HashSSZ()
			if err != nil {
				return err
			}
			previousBlockRoot = root
		} else if slot == 0 {
			return errGenesisHeaderMissing
		}
		if index != nil {
			canonical, err := beacon_indicies.ReadCanonicalBlockRoot(index, slot)
			if err != nil {
				return err
			}
			if root != canonical {
				return fmt.Errorf("snapshot %d does not match the canonical index", slot)
			}
		}
		if header != nil && slot != 0 && slot%2000 == 0 {
			log.Info("Successfully checked", "slot", slot)
		}
	}
	return nil
}

func frozenBlockRootBefore(ctx context.Context, snapshots *freezeblocks.CaplinSnapshots, slot uint64) (common.Hash, error) {
	for slot > 0 {
		if err := ctx.Err(); err != nil {
			return common.Hash{}, err
		}
		slot--
		header, _, _, err := snapshots.ReadHeader(slot, nil)
		if err != nil {
			return common.Hash{}, err
		}
		if header != nil {
			return header.Header.HashSSZ()
		}
	}
	return common.Hash{}, nil
}

type LoopSnapshots struct {
	chainCfg
	outputFolder
	withPPROF

	Slot uint64
}

func (c *LoopSnapshots) Run(ctx context.Context) error {
	c.withProfile()

	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(c.Chain)
	if err != nil {
		return err
	}
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started the checking process", "chain", c.Chain)

	dirs := datadir.New(c.Datadir)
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
	dirs := datadir.New(r.Datadir)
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
	if _, err := antiquary.FillStaticValidatorsTableIfNeeded(log.Root(), stateSn, vt); err != nil {
		return err
	}

	bs, err := checkpoint_sync.NewRemoteCheckpointSync(beaconConfig, t).GetLatestBeaconState(ctx)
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
		for i := 0; i < haveState.ValidatorLength(); i++ {
			haveState.ValidatorSet().Get(i)
			// Compare each field
			if haveState.ValidatorSet().Get(i).PublicKey() != wantState.ValidatorSet().Get(i).PublicKey() {
				log.Error("PublicKey mismatch", "index", i, "have", haveState.ValidatorSet().Get(i).PublicKey(), "want", wantState.ValidatorSet().Get(i).PublicKey())
			}
			if haveState.ValidatorSet().Get(i).WithdrawalCredentials() != wantState.ValidatorSet().Get(i).WithdrawalCredentials() {
				log.Error("WithdrawalCredentials mismatch", "index", i, "have", haveState.ValidatorSet().Get(i).WithdrawalCredentials(), "want", wantState.ValidatorSet().Get(i).WithdrawalCredentials())
			}
			if haveState.ValidatorSet().Get(i).EffectiveBalance() != wantState.ValidatorSet().Get(i).EffectiveBalance() {
				log.Error("EffectiveBalance mismatch", "index", i, "have", haveState.ValidatorSet().Get(i).EffectiveBalance(), "want", wantState.ValidatorSet().Get(i).EffectiveBalance())
			}
			if haveState.ValidatorSet().Get(i).Slashed() != wantState.ValidatorSet().Get(i).Slashed() {
				log.Error("Slashed mismatch", "index", i, "have", haveState.ValidatorSet().Get(i).Slashed(), "want", wantState.ValidatorSet().Get(i).Slashed())
			}
			if haveState.ValidatorSet().Get(i).ActivationEligibilityEpoch() != wantState.ValidatorSet().Get(i).ActivationEligibilityEpoch() {
				log.Error("ActivationEligibilityEpoch mismatch", "index", i, "have", haveState.ValidatorSet().Get(i).ActivationEligibilityEpoch(), "want", wantState.ValidatorSet().Get(i).ActivationEligibilityEpoch())
			}
			if haveState.ValidatorSet().Get(i).ActivationEpoch() != wantState.ValidatorSet().Get(i).ActivationEpoch() {
				log.Error("ActivationEpoch mismatch", "index", i, "have", haveState.ValidatorSet().Get(i).ActivationEpoch(), "want", wantState.ValidatorSet().Get(i).ActivationEpoch())
			}
			if haveState.ValidatorSet().Get(i).ExitEpoch() != wantState.ValidatorSet().Get(i).ExitEpoch() {
				log.Error("ExitEpoch mismatch", "index", i, "have", haveState.ValidatorSet().Get(i).ExitEpoch(), "want", wantState.ValidatorSet().Get(i).ExitEpoch())
			}
			if haveState.ValidatorSet().Get(i).WithdrawableEpoch() != wantState.ValidatorSet().Get(i).WithdrawableEpoch() {
				log.Error("WithdrawableEpoch mismatch", "index", i, "have", haveState.ValidatorSet().Get(i).WithdrawableEpoch(), "want", wantState.ValidatorSet().Get(i).WithdrawableEpoch())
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
		err = blobfetch.RedactURLError(err)
		if urlErr, ok := errors.AsType[*url.Error](err); ok {
			err = urlErr.Err
		}
		return 0, fmt.Errorf("beacon %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, fmt.Errorf("beacon %s: bad status code %d", path, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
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
	marshaled, err := io.ReadAll(r.Body)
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
	_, err = io.ReadAll(r.Body) // we wait for the body to be read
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
}

func (b *BlobArchiveStoreCheck) Run(ctx context.Context) error {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(b.Chain)
	if err != nil {
		return err
	}
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))
	log.Info("Started archive node checking", "chain", b.Chain)

	dirs := datadir.New(b.Datadir)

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

	targetSlot := storeCheckFloor(beaconConfig, csn.FrozenBlobs())
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	mismatched, unresolved, err := checkBlobStore(ctx, tx, snr, blobStorage, b.FromSlot, targetSlot, b.RemoveMismatched)
	log.Info("Blob archive store check finished", "mismatchedSlots", mismatched, "unresolvedSlots", unresolved,
		"scannedFrom", b.FromSlot, "scannedTo", targetSlot, "removed", b.RemoveMismatched)
	return err
}

// storeCheckFloor is the lowest slot the store check scans. Below the frozen blob frontier the API
// serves sidecars from segments and the store holds none by design, so a slot there could only be
// reported as a false mismatch, and --remove-mismatched would delete what the store holds.
func storeCheckFloor(beaconConfig *clparams.BeaconChainConfig, frozenBlobs uint64) uint64 {
	return max(beaconConfig.DenebForkEpoch*beaconConfig.SlotsPerEpoch, frozenBlobs)
}

// checkBlobStore reports how many blob-bearing slots hold a different number of sidecars than
// their block commits to (a Gloas block whose payload was skipped may also hold none), and how many
// could not be checked at all. Unresolved slots are an error:
// an audit that silently skips them reports completeness it never established.
func checkBlobStore(ctx context.Context, tx kv.Tx, snr freezeblocks.BeaconSnapshotReader, blobStorage blob_storage.BlobStorage, fromSlot, targetSlot uint64, removeMismatched bool) (uint64, uint64, error) {
	var mismatched, unresolved uint64
	// done is set from the slot just checked, so the countdown neither wraps below a floor of 0 (a
	// chain with Deneb at genesis) nor overflows at the largest fromSlot.
	for i, done := fromSlot, fromSlot < targetSlot; !done; i, done = i-1, i == targetSlot {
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
		// A count row does not prove its sidecar files are on disk, so a matching count is not
		// evidence the store can still serve the slot. Stat each expected file rather than reading
		// it back: the scan runs to the Deneb fork, so decoding every blob is not affordable, and
		// an absent file is the failure this has to catch.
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
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started chain download", "chain", c.Chain)

	dirs := datadir.New(c.Datadir)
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

	salt, err := snaptype.GetIndexSalt(dirs.Snap, log.Root())
	if err != nil {
		return err
	}

	blobCount := freezeblocks.BlobCountFromBlocks(ctx, csn, freezeblocks.NewBeaconSnapshotReader(csn, nil, beaconConfig))

	for _, start := range starts {
		if err := dumpBlobSegment(ctx, db, blobStorage, start, salt, dirs, blobCount); err != nil {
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
				return nil, fmt.Errorf("%s pins slots %d-%d in %s, so it is repaired by downloading it again, not by overwriting it", pinned[i].Name(), start, end, datadir.PreverifiedFileName)
			}
			if i := slices.IndexFunc(onDisk, func(f snaptype.FileInfo) bool { return covers(f) && f.Version != current }); i >= 0 {
				return nil, fmt.Errorf("%s covers slots %d-%d at a version other than %s, so overwriting it would leave two segments for one range", onDisk[i].Name(), start, end, current)
			}
		}
		starts = append(starts, start)
	}
	return starts, nil
}

func frozenBlobSegments(dirs datadir.Dirs) (onDisk, pinned []snaptype.FileInfo, lockFound bool, err error) {
	onDisk, err = snaptype.Segments(dirs.Snap)
	if err != nil {
		return nil, nil, false, err
	}
	lock, err := os.ReadFile(dirs.PreverifiedPath())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, nil, false, err
	}
	lockFound = err == nil
	var hashes map[string]string
	if err := toml.Unmarshal(lock, &hashes); err != nil {
		return nil, nil, false, fmt.Errorf("%s: %w", dirs.PreverifiedPath(), err)
	}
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
	c.withProfile()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started the checking process", "chain", c.Chain)
	dirs := datadir.New(c.Datadir)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))

	db, blobStorage, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	if err != nil {
		return err
	}
	defer closeDBs()

	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = c.Chain
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	if err := csn.OpenFolder(); err != nil {
		return err
	}
	defer csn.Close()
	return checkBlobsSnapshots(ctx, db, blobStorage, csn, beaconConfig)
}

func checkBlobsSnapshots(ctx context.Context, db kv.RoDB, blobStorage blob_storage.BlobStorage, csn *freezeblocks.CaplinSnapshots, beaconConfig *clparams.BeaconChainConfig) error {
	from := beaconConfig.SlotsPerEpoch*beaconConfig.DenebForkEpoch + 1
	return checkBlobSnapshotRange(ctx, db, blobStorage, csn, from, csn.FrozenBlobs())
}

func checkBlobSnapshotRange(ctx context.Context, db kv.RoDB, blobStorage blob_storage.BlobStorage, csn *freezeblocks.CaplinSnapshots, from, to uint64) error {
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for i := from; i < to; i++ {
		sds, err := csn.ReadBlobSidecars(i)
		if err != nil {
			return err
		}
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, i)
		if err != nil {
			return err
		}

		haveSds, found, err := blobStorage.ReadBlobSidecars(ctx, i, blockRoot)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		for index, sd := range sds {
			if index >= len(haveSds) {
				return fmt.Errorf("slot %d: blob %d missing", i, index)
			}
			if sd.Blob != haveSds[index].Blob {
				return fmt.Errorf("slot %d: blob %d mismatch", i, index)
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
	c.withProfile()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started the checking process", "chain", c.Chain)
	dirs := datadir.New(c.Datadir)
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
		if err != nil {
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
	c.withProfile()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started the dumping process", "chain", c.Chain)
	dirs := datadir.New(c.Datadir)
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
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StderrHandler))
	log.Info("Started chain download", "chain", c.Chain)

	dirs := datadir.New(c.Datadir)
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

	salt, err := snaptype.GetIndexSalt(dirs.Snap, log.Root())
	if err != nil {
		return err
	}
	snTypes := snapshotsync.MakeCaplinStateSnapshotsTypes(db, beaconConfig)
	stateSn := snapshotsync.NewCaplinStateSnapshots(freezingCfg, dirs, snTypes, log.Root())
	if err := stateSn.OpenFolder(); err != nil {
		return err
	}
	defer stateSn.Close()
	r, _ := stateSn.Get(kv.BlockRoot, 999424)
	fmt.Printf("%x\n", r)

	if err := stateSn.DumpCaplinState(ctx, to, c.StepSize, salt, dirs, runtime.NumCPU(), log.LvlInfo, log.Root()); err != nil {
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
