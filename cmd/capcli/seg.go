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

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"github.com/spf13/afero"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	cliutils "github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	datadirreset "github.com/erigontech/erigon/db/datadir/reset"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/backup"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/ethconfig"
)

var errCaplinDuUnknownChain = errors.New("caplin data found but chain is unknown; pass --chain")

func segCommand() *cli.Command {
	return &cli.Command{
		Name:        "seg",
		Usage:       "inspect and manage snapshot segments",
		Description: "Read and manage Caplin snapshot files and retention metadata. Read-only commands do not take the datadir lock; commands that write segments, the index, or the stored regime take it.",
		Commands:    []*cli.Command{caplinDuCommand(), caplinRetireCommand(), caplinResetCommand(), caplinRegimeCommand(), caplinCheckManifestCommand()},
	}
}

func caplinRegimeCommand() *cli.Command {
	chainFlag := cli.StringFlag{Name: cliutils.ChainFlag.Name, Usage: cliutils.ChainFlag.Usage}
	return &cli.Command{
		Name:        "regime",
		Usage:       "show or set the Caplin retention regime; show reads without a lock, set writes with the datadir lock",
		Description: "Show reads the stored Caplin regime, oldest stored data, and local sidecar files without writing or taking the datadir lock. Set validates and writes a regime while holding the datadir lock.",
		Commands: []*cli.Command{
			{
				Name:        "show",
				Usage:       "show the stored Caplin retention regime; reads the index and local files without the datadir lock",
				Description: "Reads the stored regime, floors, oldest stored data, and matching legacy flags. It does not write the datadir or take its lock.",
				Flags:       []cli.Flag{&chainFlag, &cliutils.DataDirFlag},
				Action:      runCaplinRegimeShow,
			},
			{
				Name:        "set",
				Usage:       "set the Caplin retention regime; writes the index with the datadir lock",
				Description: "Validates and writes the requested Caplin regime and takes the datadir lock for the full operation.",
				ArgsUsage:   "<mode>",
				Flags: []cli.Flag{
					&chainFlag,
					&cliutils.DataDirFlag,
					&cli.StringFlag{Name: "distance", Usage: "block distance in epochs or all"},
					&cli.StringFlag{Name: "sidecars", Usage: "sidecar distance in epochs, all or slot:N"},
					&cli.StringFlag{Name: "states", Usage: "state distance in epochs or all"},
				},
				Action: runCaplinRegimeSet,
			},
		},
	}
}

func caplinResetCommand() *cli.Command {
	chainFlag := cli.StringFlag{Name: cliutils.ChainFlag.Name, Usage: cliutils.ChainFlag.Usage}
	return &cli.Command{
		Name:        "reset",
		Usage:       "reset Caplin snapshot segments; reads and writes files and the index with the datadir lock",
		Description: "Prints or applies a Caplin reset plan. Both dry runs and writes take the datadir lock; only a write changes files or index rows.",
		Flags: []cli.Flag{
			&chainFlag,
			&cliutils.DataDirFlag,
			&cli.BoolFlag{Name: "dry-run", Usage: "print the Caplin reset plan without changing the datadir"},
			&cli.BoolFlag{Name: "force", Usage: "delete Caplin files that have no preverified replacement"},
		},
		Action: runCaplinReset,
	}
}

func runCaplinReset(ctx context.Context, cmd *cli.Command) error {
	folder := outputFolder{}
	if err := folder.fromCmd(cmd); err != nil {
		return err
	}
	dirs, unlock, err := lockCaplinDirs(folder.Datadir)
	if err != nil {
		return err
	}
	defer unlock()

	chainName, _, err := caplinDuChainConfig(ctx, cmd, dirs)
	if err != nil {
		return err
	}
	items, err := datadirreset.CaplinResetManifest(ctx, dirs, chainName)
	if err != nil {
		return err
	}
	db, err := datadirreset.OpenCaplinDB(ctx, dirs.CaplinIndexing, log.Root(), cmd.Bool("dry-run"))
	if err != nil {
		return err
	}
	if db != nil {
		defer db.Close()
	}
	plan, err := datadirreset.BuildCaplinResetPlan(ctx, dirs, items, db, true, log.Root())
	if err != nil {
		return err
	}
	writer := cmd.Writer
	validErr := plan.Validate(cmd.Bool("force"))
	if !cmd.Bool("dry-run") && validErr != nil {
		return validErr
	}
	if validErr == nil && len(plan.Files) != 0 && fileExists(dirs.PreverifiedPath()) {
		fmt.Fprintln(writer, "Run erigon snapshots reset --caplin before the next Erigon start, or Erigon will not download the Caplin files this reset removes.")
	}
	if cmd.Bool("dry-run") {
		plan.Format(writer)
	} else {
		if err := plan.Apply(ctx, db, caplinResetRemove, cmd.Bool("force")); err != nil {
			return err
		}
		for _, file := range plan.Files {
			fmt.Fprintf(writer, "deleted %s %s\n", file.Family, file.ReportName())
		}
		for _, rows := range plan.DBRows {
			fmt.Fprintf(writer, "deleted db rows %s %d..%d %d\n", rows.Table, rows.From, rows.To, rows.Rows)
		}
		if plan.Progress != plan.ProgressAfter {
			fmt.Fprintf(writer, "progress %d -> %d\n", plan.Progress, plan.ProgressAfter)
		}
		fmt.Fprintln(writer, "stored regime kept")
	}
	return nil
}

func caplinOldestStored(ctx context.Context, dirs datadir.Dirs, chainName string, beaconConfig *clparams.BeaconChainConfig, db kv.RoDB) (clparams.OldestStoredResult, error) {
	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = chainName
	var snapshots *freezeblocks.CaplinSnapshots
	if info, err := os.Stat(dirs.Snap); err == nil && info.IsDir() {
		snapshots = freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
		if err := snapshots.OpenFolder(); err != nil {
			return clparams.OldestStoredResult{}, err
		}
		defer snapshots.Close()
	}
	var stateSnapshots *snapshotsync.CaplinStateSnapshots
	if info, err := os.Stat(dirs.SnapCaplin); err == nil && info.IsDir() {
		stateSnapshots = snapshotsync.NewCaplinStateSnapshots(freezingCfg, dirs, snapshotsync.MakeCaplinStateSnapshotsTypes(db, beaconConfig), log.Root())
		if err := stateSnapshots.OpenFolder(); err != nil {
			return clparams.OldestStoredResult{}, err
		}
		defer stateSnapshots.Close()
	}
	var blobStorage blob_storage.BlobStorage
	blobPath := filepath.Join(dirs.CaplinBlobs, "chaindata")
	if fileExists(filepath.Join(blobPath, "mdbx.dat")) {
		blobDB, err := datadirreset.OpenCaplinDB(ctx, blobPath, log.Root(), true)
		if err != nil {
			return clparams.OldestStoredResult{}, err
		}
		defer blobDB.Close()
		blobStorage = blob_storage.NewBlobStore(blobDB, afero.NewBasePathFs(afero.NewOsFs(), dirs.CaplinBlobs))
	}
	var columnStorage blob_storage.DataColumnStorage
	if info, err := os.Stat(dirs.CaplinColumnData); err == nil && info.IsDir() {
		columnStorage = blob_storage.NewDataColumnStore(afero.NewBasePathFs(afero.NewOsFs(), dirs.CaplinColumnData), beaconConfig, beaconevents.NewEventEmitter())
	}
	oldest, err := antiquary.OldestStored(ctx, db, snapshots, stateSnapshots, blobStorage, columnStorage)
	if err != nil {
		return clparams.OldestStoredResult{}, err
	}
	return oldest, nil
}

var errGenesisDownload = errors.New("genesis state needs a download")

func caplinGenesisState(ctx context.Context, dirs datadir.Dirs, chainName string, beaconConfig *clparams.BeaconChainConfig, download bool) (*state.CachingBeaconState, error) {
	genesis := genesisdb.NewGenesisDB(beaconConfig, dirs.CaplinGenesis)
	initialized, err := genesis.IsInitialized()
	if err != nil {
		return nil, err
	}
	if initialized {
		return genesis.ReadGenesisState()
	}
	if chainName == networkname.Dev {
		data, err := os.ReadFile(filepath.Join(dirs.DataDir, "dev-beacon", "genesis.ssz"))
		if err != nil {
			return nil, err
		}
		genesisState := state.New(beaconConfig)
		version := beaconConfig.GetCurrentStateVersion(beaconConfig.GenesisEpoch)
		if err := genesisState.DecodeSSZ(data, int(version)); err != nil {
			return nil, err
		}
		return genesisState, nil
	}
	_, _, networkID, err := clparams.GetConfigsByNetworkName(chainName)
	if err != nil {
		return nil, err
	}
	if chainName == networkname.Bloatnet {
		networkID = chainspec.BloatnetNetworkID
	}
	if !initial_state.IsGenesisStateSupported(networkID) {
		return nil, fmt.Errorf("no genesis state for chain %s", chainName)
	}
	if networkID == chainspec.HoodiChainID && !download {
		return nil, errGenesisDownload
	}
	return initial_state.GetGenesisState(ctx, networkID)
}

func caplinCurrentSlotForDatadir(ctx context.Context, dirs datadir.Dirs, chainName string, beaconConfig *clparams.BeaconChainConfig, download bool) (uint64, error) {
	genesisState, err := caplinGenesisState(ctx, dirs, chainName, beaconConfig, download)
	if err != nil {
		return 0, err
	}
	return eth_clock.NewEthereumClock(genesisState.GenesisTime(), genesisState.GenesisValidatorsRoot(), beaconConfig).GetCurrentSlot(), nil
}

func caplinRetentionBinary(dirs datadir.Dirs) string {
	if fileExists(filepath.Join(dirs.Chaindata, "mdbx.dat")) {
		return "erigon"
	}
	return "caplin"
}

func caplinRetentionStored(ctx context.Context, db kv.RoDB) (clparams.CaplinRetention, bool, error) {
	if db == nil {
		return clparams.CaplinRetention{}, false, nil
	}
	var stored clparams.CaplinRetention
	var found bool
	err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		stored, found, err = beacon_indicies.ReadCaplinRetention(tx)
		return err
	})
	return stored, found, err
}

func runCaplinRegimeShow(ctx context.Context, cmd *cli.Command) error {
	folder := outputFolder{}
	if err := folder.fromCmd(cmd); err != nil {
		return err
	}
	dirs := datadir.Open(folder.Datadir)
	chainName, beaconConfig, err := caplinDuChainConfig(ctx, cmd, dirs)
	if err != nil {
		return err
	}
	indexDB, err := datadirreset.OpenCaplinDB(ctx, dirs.CaplinIndexing, log.Root(), true)
	if err != nil {
		return err
	}
	if indexDB != nil {
		defer indexDB.Close()
	}
	stored, found, err := caplinRetentionStored(ctx, indexDB)
	if err != nil {
		return err
	}
	writer := cmd.Writer
	fmt.Fprintf(writer, "chain %s\n", chainName)
	if !found {
		fmt.Fprintln(writer, "stored regime none stored")
	} else {
		if beaconConfig == nil {
			return errors.New("caplin retention needs a beacon config; pass --chain")
		}
		stored, err = stored.Normalize(beaconConfig)
		if err != nil {
			return err
		}
		currentSlot, err := caplinCurrentSlotForDatadir(ctx, dirs, chainName, beaconConfig, false)
		fmt.Fprintf(writer, "stored regime %s\n", stored.Mode)
		switch {
		case errors.Is(err, errGenesisDownload):
			fmt.Fprintln(writer, "current slot unavailable")
		case err != nil:
			return err
		default:
			floors, err := stored.Floors(beaconConfig, currentSlot)
			if err != nil {
				return err
			}
			fmt.Fprintf(writer, "current slot %d\n", currentSlot)
			fmt.Fprintf(writer, "floor blocks %s at slot %d\n", stored.Blocks, floors.Blocks)
			fmt.Fprintf(writer, "floor sidecars %s at slot %d\n", stored.Sidecars, floors.Sidecars)
			fmt.Fprintf(writer, "floor states %s at slot %d\n", stored.States, floors.States)
		}
		flags, exact, err := clparams.LegacyRetentionFlags(stored, beaconConfig)
		if err != nil {
			return err
		}
		if !exact || len(flags) == 0 {
			fmt.Fprintln(writer, "legacy flags none")
		} else {
			fmt.Fprintf(writer, "legacy flags %s\n", strings.Join(flags, " "))
		}
	}
	if beaconConfig == nil {
		fmt.Fprintln(writer, "current slot unavailable")
		fmt.Fprintln(writer, "oldest blocks none")
		fmt.Fprintln(writer, "oldest sidecars none")
		fmt.Fprintln(writer, "oldest states none")
		return nil
	}
	oldest, err := caplinOldestStored(ctx, dirs, chainName, beaconConfig, indexDB)
	if err != nil {
		return err
	}
	fmt.Fprintf(writer, "oldest blocks %s\n", caplinStoredSlotText(oldest.Blocks))
	fmt.Fprintf(writer, "oldest sidecars %s\n", caplinStoredSlotText(oldest.Sidecars))
	fmt.Fprintf(writer, "oldest states %s\n", caplinStoredSlotText(oldest.States))
	return nil
}

func caplinStoredSlotText(slot clparams.StoredSlot) string {
	if !slot.Holds {
		return "none"
	}
	return strconv.FormatUint(slot.Slot, 10)
}

func runCaplinRegimeSet(ctx context.Context, cmd *cli.Command) error {
	folder := outputFolder{}
	if err := folder.fromCmd(cmd); err != nil {
		return err
	}
	if cmd.Args().Len() != 1 {
		return errors.New("caplin seg regime set requires one mode")
	}
	dirs, unlock, err := lockCaplinDirs(folder.Datadir)
	if err != nil {
		return err
	}
	defer unlock()
	chainName, beaconConfig, err := caplinDuChainConfig(ctx, cmd, dirs)
	if err != nil {
		return err
	}
	if beaconConfig == nil {
		return errors.New("caplin retention needs a beacon config; pass --chain")
	}
	requested, err := clparams.ParseCaplinRetentionWithSlots(
		cmd.Args().First(),
		cmd.String("distance"),
		cmd.String("sidecars"),
		cmd.String("states"),
		clparams.CaplinRetentionFlagSet{
			Distance: cmd.IsSet("distance"),
			Sidecars: cmd.IsSet("sidecars"),
			States:   cmd.IsSet("states"),
		},
	)
	if err != nil {
		return err
	}
	requested, err = requested.Normalize(beaconConfig)
	if err != nil {
		return err
	}
	currentSlot, err := caplinCurrentSlotForDatadir(ctx, dirs, chainName, beaconConfig, true)
	if err != nil {
		return err
	}
	requestedFloors, err := requested.Floors(beaconConfig, currentSlot)
	if err != nil {
		return err
	}
	if err := clparams.ApplyRetention(requested, beaconConfig, &clparams.CaplinConfig{}); err != nil {
		return err
	}
	db, err := caplin1.OpenCaplinIndexDb(ctx, dirs.CaplinIndexing)
	if err != nil {
		return err
	}
	defer db.Close()
	stored, found, err := caplinRetentionStored(ctx, db)
	if err != nil {
		return err
	}
	oldest, err := caplinOldestStored(ctx, dirs, chainName, beaconConfig, db)
	if err != nil {
		return err
	}
	var away bool
	if found {
		stored, err = stored.Normalize(beaconConfig)
		if err != nil {
			return err
		}
		if stored != requested {
			storedFloors, storedErr := stored.Floors(beaconConfig, currentSlot)
			away = storedErr != nil || clparams.CaplinRetentionMovesAwayFromTip(requestedFloors, storedFloors)
		}
	} else {
		away = (oldest.HoldsData() || oldest.States.Slot > 0) &&
			clparams.CaplinRetentionNeedsReset(requested, oldest, currentSlot, beaconConfig)
	}
	if err := db.Update(ctx, func(tx kv.RwTx) error { return beacon_indicies.WriteCaplinRetention(tx, requested) }); err != nil {
		return err
	}
	writer := cmd.Writer
	if away {
		fmt.Fprintln(writer, clparams.CaplinRetentionHint(requested, oldest, currentSlot, beaconConfig, caplinRetentionBinary(dirs), dirs.DataDir))
		return nil
	}
	fmt.Fprintf(writer, "stored regime %s\n", requested.Mode)
	return nil
}

func caplinRetireCommand() *cli.Command {
	chainFlag := cli.StringFlag{Name: cliutils.ChainFlag.Name, Usage: cliutils.ChainFlag.Usage}
	return &cli.Command{
		Name:        "retire",
		Usage:       "retire Caplin snapshots; reads and writes files and the index with the datadir lock",
		Description: "Retires Caplin block, blob, and state data and may compact the Caplin index. It takes the datadir lock for the full operation.",
		Flags: []cli.Flag{
			&chainFlag,
			&cliutils.DataDirFlag,
			&cli.BoolFlag{Name: "no-compact", Usage: "skip Caplin database compaction"},
		},
		Action: runCaplinRetire,
	}
}

func runCaplinRetire(ctx context.Context, cmd *cli.Command) error {
	folder := outputFolder{}
	if err := folder.fromCmd(cmd); err != nil {
		return err
	}
	dirs, unlock, err := lockCaplinDirs(folder.Datadir)
	if err != nil {
		return err
	}
	defer unlock()

	chainName, beaconConfig, err := caplinDuChainConfig(ctx, cmd, dirs)
	if err != nil {
		return err
	}
	if cmd.IsSet(cliutils.ChainFlag.Name) {
		storedChain, err := caplinDuChainName(ctx, dirs)
		if err != nil && !errors.Is(err, errCaplinDuUnknownChain) {
			return err
		}
		if storedChain != "" && storedChain != chainName {
			return fmt.Errorf("datadir holds chain %s, not %s", storedChain, chainName)
		}
	}
	if beaconConfig == nil {
		return nil
	}
	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = chainName
	if _, err := os.Stat(filepath.Join(dirs.CaplinIndexing, "mdbx.dat")); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	dir.MustExist(dirs.Snap, dirs.Tmp)
	index := mdbx.New(dbcfg.CaplinDB, log.Root()).Path(dirs.CaplinIndexing).Exclusive(true)
	probe, err := index.Accede(true).Readonly(true).WithTableCfg(func(kv.TableCfg) kv.TableCfg {
		return kv.TableCfg{kv.BeaconBlocks: {}, kv.CanonicalBlockRoots: {}, kv.HighestFinalized: {}, kv.LastBeaconSnapshot: {}, kv.StatesProcessingProgress: {}}
	}).Open(ctx)
	if err != nil {
		return fmt.Errorf("open Caplin index exclusively: %w", err)
	}
	defer probe.Close()
	snapshots := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	defer snapshots.Close()
	if err := snapshots.OpenFolder(); err != nil {
		return err
	}
	needsWrite, err := caplinRetireNeedsWrite(ctx, probe, snapshots)
	if err != nil {
		return err
	}
	if !needsWrite {
		needsWrite, err = caplinBlobDataPresent(ctx, dirs)
		if err != nil {
			return err
		}
	}
	probe.Close()
	writer := cmd.Writer
	if !needsWrite {
		if err := mergeCaplinBlocks(ctx, snapshots, dirs, writer); err != nil {
			return err
		}
		return compactCaplinDatabase(ctx, dirs, writer, cmd.Bool("no-compact"), false)
	}
	db, err := index.Open(ctx)
	if err != nil {
		return fmt.Errorf("open Caplin index exclusively: %w", err)
	}
	defer db.Close()
	if err := snapshots.OpenFolder(); err != nil {
		return err
	}
	if err := recoverCaplinSnapshotProgress(ctx, db, snapshots); err != nil {
		return err
	}
	retirementStore, closeBlobStorage, err := openCaplinRetirementBlobStore(ctx, dirs)
	if err != nil {
		return err
	}
	defer closeBlobStorage()
	var blobStorage blob_storage.BlobStorage = emptyBlobStore{}
	if retirementStore != nil {
		blobStorage = retirementStore
	}

	databaseChanged := false
	blockFrom := snapshots.VisibleSegmentsMaxTo(snaptype.CaplinEnums.BeaconBlocks)
	canRetireBlocks := blockFrom != 0
	if !canRetireBlocks {
		var firstSlot uint64
		var found bool
		err = db.View(ctx, func(tx kv.Tx) error {
			var err error
			firstSlot, found, err = antiquary.CaplinBeaconBlocksFirstSlot(tx)
			return err
		})
		if err != nil {
			return err
		}
		if !found || firstSlot != 0 {
			if found {
				fmt.Fprintf(writer, "skip blocks: hot beacon blocks start at %d, frozen range starts at 0\n", firstSlot)
			} else {
				fmt.Fprintln(writer, "skip blocks: no hot beacon blocks at frozen range start 0")
			}
		} else {
			canRetireBlocks = true
		}
	}
	for canRetireBlocks {
		linked, gap, err := caplinFrozenBlockLink(ctx, db, snapshots)
		if err != nil {
			return err
		}
		if !linked {
			fmt.Fprintf(writer, "skip blocks: backfill gap at %d after frozen range ending %d\n", gap, snapshots.BlocksAvailable())
			break
		}
		result, err := antiquary.RetireBeaconBlocks(ctx, db, snapshots, dirs, log.Root(), nil, nil)
		if err != nil {
			return err
		}
		databaseChanged = databaseChanged || result.RowsPruned != 0
		if result.Files == 0 {
			break
		}
		fmt.Fprintf(writer, "freeze blocks %d..%d %d files\n", result.From, result.To, result.Files)
		if err := recoverCaplinSnapshotProgress(ctx, db, snapshots); err != nil {
			return err
		}
	}
	if err := mergeCaplinBlocks(ctx, snapshots, dirs, writer); err != nil {
		return err
	}
	if retirementStore != nil {
		if err := antiquary.PrunePublishedBlobSidecars(ctx, db, retirementStore, snapshots); err != nil {
			return err
		}
	}
	reader := freezeblocks.NewBeaconSnapshotReader(snapshots, nil, beaconConfig)
	var checkedTo uint64
	for {
		result, err := antiquary.RetireBlobSidecars(ctx, db, blobStorage, snapshots, reader, beaconConfig, dirs, snapshots.Salt, log.Root(), antiquary.BlobRetireHooks{CheckedTo: &checkedTo})
		if err != nil {
			return err
		}
		if result.Blocked {
			fmt.Fprintf(writer, "blob gap slot %d\n", result.Gap)
			break
		}
		if result.From == result.To {
			break
		}
		if err := checkBlobSnapshotRange(ctx, db, blobStorage, snapshots, result.From, result.To); err != nil {
			return err
		}
		fmt.Fprintf(writer, "retire blob sidecars %d..%d %d files\n", result.From, result.To, result.Files)
	}
	if blockTo := snapshots.VisibleSegmentsMaxTo(snaptype.CaplinEnums.BeaconBlocks); blockFrom < blockTo {
		if err := checkSnapshotHeaders(ctx, snapshots, blockFrom, blockTo, nil); err != nil {
			return err
		}
	}
	var stateProgress uint64
	if err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		stateProgress, err = state_accessors.GetStateProcessingProgress(tx)
		return err
	}); err != nil {
		return err
	}
	if stateProgress != 0 {
		stateTypes := snapshotsync.MakeCaplinStateSnapshotsTypes(db, beaconConfig)
		stateSnapshots := snapshotsync.NewCaplinStateSnapshots(freezingCfg, dirs, stateTypes, log.Root())
		if err := stateSnapshots.OpenFolder(); err != nil {
			return err
		}
		defer stateSnapshots.Close()
		for {
			result, err := antiquary.RetireCaplinState(ctx, stateSnapshots, stateProgress, snapshots.Salt, dirs, runtime.NumCPU(), log.Root())
			if err != nil {
				return err
			}
			deleted, err := antiquary.PruneCaplinStateTables(ctx, db, stateSnapshots, stateProgress, log.Root())
			if err != nil {
				return err
			}
			databaseChanged = databaseChanged || deleted
			if err := stateSnapshots.RemoveOverlaps(nil); err != nil {
				log.Warn("[Antiquary] Failed to remove overlaps", "err", err)
			}
			if result.IncompleteTable != "" {
				fmt.Fprintf(writer, "incomplete state table %s at slot %d\n", result.IncompleteTable, result.IncompleteSlot)
				break
			}
			if result.From == result.To {
				break
			}
			fmt.Fprintf(writer, "retire state %d..%d %d files\n", result.From, result.To, len(stateSnapshots.SegFileNames(result.From, result.To))*2)
		}
	}
	db.Close()
	return compactCaplinDatabase(ctx, dirs, writer, cmd.Bool("no-compact"), databaseChanged)
}

func compactCaplinDatabase(ctx context.Context, dirs datadir.Dirs, writer io.Writer, noCompact, databaseChanged bool) error {
	if noCompact {
		return nil
	}
	if !databaseChanged {
		compact, err := caplinNeedsCompaction(dirs.CaplinIndexing)
		if err != nil {
			return err
		}
		if !compact {
			return nil
		}
	}
	dataPath := filepath.Join(dirs.CaplinIndexing, "mdbx.dat")
	before, err := os.Stat(dataPath)
	if err != nil {
		return err
	}
	if err := backup.CompactInPlace(ctx, dirs.CaplinIndexing, dbcfg.CaplinDB, log.Root()); err != nil {
		return err
	}
	after, err := os.Stat(dataPath)
	if err != nil {
		return err
	}
	reclaimed := int64(before.Size()) - int64(after.Size())
	fmt.Fprintf(writer, "compact caplin mdbx %d -> %d bytes, %d bytes reclaimed\n", before.Size(), after.Size(), reclaimed)
	return nil
}

var caplinNeedsCompaction = backup.NeedsCompaction

var caplinResetRemove = dir.RemoveFile

func recoverCaplinSnapshotProgress(ctx context.Context, db kv.RwDB, snapshots *freezeblocks.CaplinSnapshots) error {
	coveredTo := snapshots.BlocksAvailable()
	var progress uint64
	if err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		progress, err = beacon_indicies.ReadLastBeaconSnapshot(tx)
		if err != nil || progress >= coveredTo {
			return err
		}
		if err := checkSnapshotHeaders(ctx, snapshots, progress, coveredTo+1, tx); err != nil {
			return fmt.Errorf("snapshot index progress %d is below snapshot coverage %d; start the node until its index pass completes: %w", progress, coveredTo, err)
		}
		return nil
	}); err != nil || progress >= coveredTo {
		return err
	}
	return db.Update(ctx, func(tx kv.RwTx) error {
		return beacon_indicies.WriteLastBeaconSnapshot(tx, coveredTo)
	})
}

func caplinFrozenBlockLink(ctx context.Context, db kv.RoDB, snapshots *freezeblocks.CaplinSnapshots) (bool, uint64, error) {
	var linked bool
	var gap uint64
	err := db.View(ctx, func(tx kv.Tx) error {
		from, to, err := antiquary.CaplinBlockRetireRange(tx, snapshots)
		if err != nil {
			return err
		}
		if from == to {
			linked = true
			return nil
		}
		gap = from
		previous, err := frozenBlockRootBefore(ctx, snapshots, from)
		if err != nil {
			return err
		}
		if from != 0 && previous == (common.Hash{}) {
			return nil
		}
		hasPrevious := from != 0
		cursor, err := tx.Cursor(kv.CanonicalBlockRoots)
		if err != nil {
			return err
		}
		defer cursor.Close()
		key, value, err := cursor.Seek(base_encoding.Encode64ToBytes4(from))
		for ; ; key, value, err = cursor.Next() {
			if err != nil {
				return err
			}
			if key == nil {
				break
			}
			if len(key) != 4 {
				continue
			}
			slot := base_encoding.Decode64FromBytes4(key)
			root := common.BytesToHash(value)
			if !hasPrevious {
				if slot != 0 {
					gap = slot
					return nil
				}
				previous = root
				hasPrevious = true
				continue
			}
			parent, err := beacon_indicies.ReadParentBlockRoot(tx, root)
			if err != nil {
				return err
			}
			if parent != previous {
				gap = slot
				return nil
			}
			if slot >= to {
				break
			}
			previous = root
		}
		linked = true
		return nil
	})
	return linked, gap, err
}

func caplinRetireNeedsWrite(ctx context.Context, db kv.RoDB, snapshots *freezeblocks.CaplinSnapshots) (bool, error) {
	needsWrite := false
	err := db.View(ctx, func(tx kv.Tx) error {
		indexProgress, err := beacon_indicies.ReadLastBeaconSnapshot(tx)
		if err != nil {
			return err
		}
		if indexProgress < snapshots.BlocksAvailable() {
			needsWrite = true
			return nil
		}
		from, to, err := antiquary.CaplinBlockRetireRange(tx, snapshots)
		if err != nil {
			return err
		}
		needsWrite = from != to
		if needsWrite {
			return nil
		}
		coveredTo := snapshots.BlocksAvailable()
		firstSlot, found, err := antiquary.CaplinBeaconBlocksFirstSlot(tx)
		needsWrite = found && firstSlot <= coveredTo
		if err != nil || needsWrite {
			return err
		}
		progress, err := state_accessors.GetStateProcessingProgress(tx)
		needsWrite = progress != 0
		return err
	})
	if err != nil || needsWrite {
		return needsWrite, err
	}
	view := snapshots.View()
	needsWrite = len(view.BlobSidecars()) != 0
	view.Close()
	return needsWrite, nil
}

func mergeCaplinBlocks(ctx context.Context, snapshots *freezeblocks.CaplinSnapshots, dirs datadir.Dirs, writer io.Writer) error {
	for {
		result, err := antiquary.MergeBeaconBlocks(ctx, snapshots, dirs.Tmp, log.Root(), nil, nil, nil)
		if err != nil {
			return err
		}
		if result.From == result.To {
			break
		}
		fmt.Fprintf(writer, "merge blocks %d..%d %d files\n", result.From, result.To, result.Files)
	}
	return snapshots.RemoveOverlaps(nil)
}

func caplinBlobDataPresent(ctx context.Context, dirs datadir.Dirs) (bool, error) {
	path := filepath.Join(dirs.CaplinBlobs, "chaindata")
	if !fileExists(filepath.Join(path, "mdbx.dat")) {
		return false, nil
	}
	db, err := datadirreset.OpenCaplinDB(ctx, path, log.Root(), true)
	if err != nil || db == nil {
		return false, err
	}
	defer db.Close()
	var present bool
	err = db.View(ctx, func(tx kv.Tx) error {
		names, err := tx.ListTables()
		if err != nil {
			return err
		}
		if slices.Contains(names, kv.BlockRootToKzgCommitments) {
			key, err := kv.FirstKey(tx, kv.BlockRootToKzgCommitments)
			if err != nil {
				return err
			}
			present = key != nil
		}
		return nil
	})
	return present, err
}

func caplinDuCommand() *cli.Command {
	chainFlag := cli.StringFlag{Name: cliutils.ChainFlag.Name, Usage: cliutils.ChainFlag.Usage}
	return &cli.Command{
		Name:        "du",
		Usage:       "show Caplin disk usage; reads files and the index without the datadir lock",
		Description: "Reads local Caplin files, hot stores, the Caplin index, and a manifest when supplied. It opens the Caplin index read-only without taking the Erigon datadir lock.",
		Flags: []cli.Flag{
			&chainFlag,
			&cliutils.DataDirFlag,
			&cli.BoolFlag{Name: "json", Usage: "write JSON"},
			&cli.BoolFlag{Name: "v", Usage: "show every Caplin MDBX table"},
			&cli.StringFlag{Name: "manifest", Usage: "snapshot manifest TOML"},
		},
		Action: runCaplinDu,
	}
}

func runCaplinDu(ctx context.Context, cmd *cli.Command) error {
	folder := outputFolder{}
	if err := folder.fromCmd(cmd); err != nil {
		return err
	}
	dirs := datadir.Open(folder.Datadir)
	chainName, beaconConfig, err := caplinDuChainConfig(ctx, cmd, dirs)
	if err != nil {
		return err
	}
	indexDB, err := datadirreset.OpenCaplinDB(ctx, dirs.CaplinIndexing, log.Root(), true)
	if err != nil {
		return err
	}
	if indexDB != nil {
		defer indexDB.Close()
	}

	manifestPath := cmd.String("manifest")
	var manifest snapcfg.PreverifiedItems
	if manifestPath != "" {
		data, err := os.ReadFile(manifestPath)
		if err != nil {
			return fmt.Errorf("read manifest: %w", err)
		}
		manifest, err = snapcfg.ParseToml(data)
		if err != nil {
			return fmt.Errorf("parse manifest: %w", err)
		}
	}
	result, err := antiquary.CollectCaplinDu(ctx, antiquary.CaplinDuRequest{
		Chain:        chainName,
		Dirs:         dirs,
		BeaconConfig: beaconConfig,
		IndexDB:      indexDB,
		Manifest:     manifest,
		Verbose:      cmd.Bool("v"),
	})
	if err != nil {
		return err
	}
	if chainName == "" {
		if result.HasData() {
			return errCaplinDuUnknownChain
		}
		result.Chain = "unknown"
	}
	writer := cmd.Writer
	if cmd.Bool("json") {
		return antiquary.FormatCaplinDuJSON(writer, result)
	}
	antiquary.FormatCaplinDu(writer, result)
	return nil
}

func caplinDuChainConfig(ctx context.Context, cmd *cli.Command, dirs datadir.Dirs) (string, *clparams.BeaconChainConfig, error) {
	chainName := cmd.String(cliutils.ChainFlag.Name)
	explicit := cmd.IsSet(cliutils.ChainFlag.Name)
	if !explicit {
		var err error
		chainName, err = caplinDuChainName(ctx, dirs)
		if err != nil || chainName == "" {
			return chainName, nil, err
		}
	}
	var beaconConfig *clparams.BeaconChainConfig
	var err error
	if chainName == networkname.Dev {
		path := filepath.Join(dirs.DataDir, "dev-beacon", "config.yaml")
		var config clparams.BeaconChainConfig
		config, _, err = clparams.CustomConfig(path)
		if err == nil {
			beaconConfig = &config
		}
	} else {
		_, beaconConfig, _, err = clparams.GetConfigsByNetworkName(chainName)
	}
	if explicit && err != nil {
		return chainName, nil, err
	}
	return chainName, beaconConfig, nil
}

func caplinDuChainName(ctx context.Context, dirs datadir.Dirs) (string, error) {
	if _, err := os.Stat(filepath.Join(dirs.Chaindata, "mdbx.dat")); errors.Is(err, fs.ErrNotExist) {
		return "", nil
	} else if err != nil {
		return "", err
	}
	db, err := mdbx.New(dbcfg.ChainDB, log.Root()).Path(dirs.Chaindata).Accede(true).Readonly(true).
		WithTableCfg(func(tables kv.TableCfg) kv.TableCfg {
			return kv.TableCfg{kv.HeaderCanonical: tables[kv.HeaderCanonical], kv.ConfigTable: tables[kv.ConfigTable]}
		}).Open(ctx)
	if err != nil {
		return "", err
	}
	defer db.Close()
	var name string
	err = db.View(ctx, func(tx kv.Tx) error {
		genesis, err := rawdb.ReadCanonicalHash(tx, 0)
		if err != nil {
			return err
		}
		cfg, err := rawdb.ReadChainConfig(tx, genesis)
		if err != nil {
			return err
		}
		if cfg == nil || cfg.ChainName == "" {
			return errCaplinDuUnknownChain
		}
		name = cfg.ChainName
		return nil
	})
	return name, err
}

func lockCaplinDirs(path string) (datadir.Dirs, func(), error) {
	dirs := datadir.Open(path)
	unlock, err := dirs.TryFlock()
	return dirs, unlock, err
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
