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

package app

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/fromdb"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/node/ethconfig"
)

type Sqeeze string

var (
	SqeezeCommitment Sqeeze = "commitment"
	SqeezeStorage    Sqeeze = "storage"
	SqeezeCode       Sqeeze = "code"
	SqeezeBlocks     Sqeeze = "blocks"
)

func doSqueeze(ctx context.Context, cliCtx *cli.Command) error {
	dirs, l, err := datadir.New(cliCtx.String(utils.DataDirFlag.Name)).MustFlock()
	if err != nil {
		return err
	}
	defer unlockDatadir(log.Root(), l)
	logger := log.Root()
	logEvery := time.NewTicker(10 * time.Second)
	defer logEvery.Stop()

	t := Sqeeze(cliCtx.String("type"))

	start := time.Now()
	log.Info("[squeeze] start", "t", t)
	defer func() { logger.Info("[squeeze] done", "t", t, "took", time.Since(start)) }()

	switch {
	case t == SqeezeCommitment:
		return squeezeCommitment(ctx, dirs, logger)
	case t == SqeezeStorage:
		return squeezeStorage(ctx, dirs, logger)
	case t == SqeezeCode:
		return squeezeCode(ctx, dirs, logger)
	case t == SqeezeBlocks:
		return squeezeBlocks(ctx, dirs, logger)
	default:

		return fmt.Errorf("unknown type: %s", t)
	}
}

func squeezeCommitment(ctx context.Context, dirs datadir.Dirs, logger log.Logger) error {
	db := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer db.Close()
	cfg := ethconfig.NewSnapCfg(false, true, true, fromdb.ChainConfig(db).ChainName)

	res, clean, err := openSnaps(ctx, cfg, dirs, db, logger)
	agg := res.Aggregator
	if err != nil {
		return err
	}
	defer clean()
	agg.PresetOfflineMerge()
	if err := res.TemporalDB.OpenStateSnapshots(ctx); err != nil {
		return err
	}
	if err := res.TemporalDB.BuildMissedAccessors(ctx, estimate.IndexSnapshot.Workers()); err != nil {
		return err
	}
	ac := agg.BeginFilesRo()
	defer ac.Close()
	if err := state.SqueezeCommitmentFiles(ctx, ac, logger); err != nil {
		return err
	}
	ac.Close()
	if err := agg.ReloadFiles(); err != nil {
		return err
	}
	if err := res.TemporalDB.BuildMissedAccessors(ctx, estimate.IndexSnapshot.Workers()); err != nil {
		return err
	}
	return nil
}

func squeezeStorage(ctx context.Context, dirs datadir.Dirs, logger log.Logger) error {
	db := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer db.Close()
	cfg := ethconfig.NewSnapCfg(false, true, true, fromdb.ChainConfig(db).ChainName)
	res, clean, err := openSnaps(ctx, cfg, dirs, db, logger)
	agg := res.Aggregator
	if err != nil {
		return err
	}
	defer clean()
	agg.PresetOfflineMerge()
	dirsOld := dirs
	dirsOld.SnapDomain += "_old"
	dir.MustExist(dirsOld.SnapDomain, dirs.SnapDomain+"_backup")
	if err := agg.Sqeeze(ctx, kv.StorageDomain); err != nil {
		return err
	}
	if err := res.TemporalDB.OpenStateSnapshots(ctx); err != nil {
		return err
	}
	if err := res.TemporalDB.BuildMissedAccessors(ctx, estimate.IndexSnapshot.Workers()); err != nil {
		return err
	}
	ac := agg.BeginFilesRo()
	defer ac.Close()

	erigonDBSettingsOld, err := state.ResolveErigonDBSettings(dirsOld, logger, false)
	if err != nil {
		panic(err)
	}
	aggOld, err := state.New(dirsOld).Logger(logger).WithErigonDBSettings(erigonDBSettingsOld).Open(ctx)
	if err != nil {
		panic(err)
	}
	defer aggOld.Close()
	oldTemporalDB, err := temporal.New(db, aggOld, nil)
	if err != nil {
		return err
	}
	if err = oldTemporalDB.OpenStateSnapshots(ctx); err != nil {
		panic(err)
	}
	aggOld.PresetOfflineMerge()
	if err := oldTemporalDB.BuildMissedAccessors(ctx, estimate.IndexSnapshot.Workers()); err != nil {
		return err
	}
	if err := res.TemporalDB.BuildMissedAccessors(ctx, estimate.IndexSnapshot.Workers()); err != nil {
		return err
	}

	acOld := aggOld.BeginFilesRo()
	defer acOld.Close()

	if err := state.SqueezeCommitmentFiles(ctx, acOld, logger); err != nil {
		return err
	}
	acOld.Close()
	ac.Close()
	if err := res.TemporalDB.BuildMissedAccessors(ctx, estimate.IndexSnapshot.Workers()); err != nil {
		return err
	}
	// TODO: aggOld.reload files?
	if err := oldTemporalDB.BuildMissedAccessors(ctx, estimate.IndexSnapshot.Workers()); err != nil {
		return err
	}
	agg.Close()
	aggOld.Close()

	log.Info("[squeeze] removing", "dir", dirsOld.SnapDomain)
	_ = dir.RemoveAll(dirsOld.SnapDomain)
	log.Info("[squeeze] success", "please_remove", dirs.SnapDomain+"_backup")
	return nil
}

func squeezeCode(ctx context.Context, dirs datadir.Dirs, logger log.Logger) error {
	db := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer db.Close()
	if _, _, _, err := utils.SetCommitmentV3FromFiles(dirs); err != nil {
		return err
	}
	if err := state.CheckChaindataTrie(ctx, db, dirs); err != nil {
		return err
	}
	erigonDBSettings, err := state.ResolveErigonDBSettings(dirs, logger, false)
	if err != nil {
		return err
	}
	agg := state.New(dirs).Logger(logger).WithErigonDBSettings(erigonDBSettings).MustOpen(ctx)
	defer agg.Close()
	agg.PresetOfflineMerge()
	temporalDB, err := temporal.New(db, agg, nil)
	if err != nil {
		return err
	}

	log.Info("[squeeze] start")
	if err := agg.Sqeeze(ctx, kv.CodeDomain); err != nil {
		return err
	}
	if err := temporalDB.OpenStateSnapshots(ctx); err != nil {
		return err
	}
	if err := temporalDB.BuildMissedAccessors(ctx, estimate.IndexSnapshot.Workers()); err != nil {
		return err
	}
	return nil
}

func squeezeBlocks(ctx context.Context, dirs datadir.Dirs, logger log.Logger) error {
	db := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer db.Close()
	if _, _, _, err := utils.SetCommitmentV3FromFiles(dirs); err != nil {
		return err
	}
	if err := state.CheckChaindataTrie(ctx, db, dirs); err != nil {
		return err
	}
	for _, f := range ls(dirs.Snap, ".seg") {
		good := strings.Contains(f, snaptype2.Transactions.Name()) ||
			strings.Contains(f, snaptype2.Headers.Name())
		if !good {
			continue
		}
		_, name := filepath.Split(f)
		in, _, ok := snaptype.ParseFileName(dirs.Snap, name)
		if !ok {
			continue
		}
		good = in.To-in.From == snaptype.Erigon2OldMergeLimit || in.To-in.From == snaptype.Erigon2MergeLimit
		if !good {
			continue
		}
		if err := freezeblocks.Sqeeze(ctx, dirs, f, f, logger); err != nil {
			return err
		}
		_ = dir.RemoveFile(strings.ReplaceAll(f, ".seg", ".seg.torrent"))
		_ = dir.RemoveFile(strings.ReplaceAll(f, ".seg", ".idx"))
		_ = dir.RemoveFile(strings.ReplaceAll(f, ".seg", ".idx.torrent"))
	}

	chainConfig := fromdb.ChainConfig(db)
	cfg := ethconfig.NewSnapCfg(false, true, true, chainConfig.ChainName)

	res, clean, err := openSnaps(ctx, cfg, dirs, db, logger)
	br := res.BlockRetire
	if err != nil {
		return err
	}
	defer clean()

	if err := br.BuildMissedIndicesIfNeed(ctx, "retire", nil); err != nil {
		return err
	}
	return nil
}

func ls(dirPath string, ext string) []string {
	res, err := dir.ListFiles(dirPath, ext)
	if err != nil {
		panic(err)
	}
	return res
}
