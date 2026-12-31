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

package commands

import (
	"context"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/backup"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	dbtemporal "github.com/erigontech/erigon/db/kv/temporal"
	dbstate "github.com/erigontech/erigon/db/state"
)

func openPBTChaindata(ctx context.Context, path string, readonly bool) (kv.RwDB, error) {
	db, err := backup.OpenExisting(ctx, dbCfg(dbcfg.ChainDB, path), readonly)
	if err != nil {
		return nil, err
	}
	if err := dbstate.CheckChaindataSchema(db); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func openPBTState(ctx context.Context, dirs datadir.Dirs, settings *dbstate.ErigonDBSettings, rawDB kv.RwDB, logger log.Logger) (*dbstate.Aggregator, error) {
	agg, err := dbstate.NewPBTStateAggregator(dirs, settings, logger).Open(ctx)
	if err != nil {
		return nil, err
	}
	if err := agg.OpenFolder(rawDB); err != nil {
		agg.Close()
		return nil, err
	}
	return agg, nil
}

func verifyPBTRows(ctx context.Context, rawDB, folderDB kv.RwDB, dirs datadir.Dirs, settings *dbstate.ErigonDBSettings, domain kv.Domain, what string, workers int, logger log.Logger) (common.Hash, error) {
	agg, err := openPBTState(ctx, dirs, settings, folderDB, logger)
	if err != nil {
		return common.Hash{}, err
	}
	defer agg.Close()
	db, err := dbtemporal.New(rawDB, agg, nil)
	if err != nil {
		return common.Hash{}, err
	}
	defer db.Close()
	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return common.Hash{}, err
	}
	defer tx.Rollback()
	root, err := dbstate.VerifyPBinDomainRoot(ctx, tx, agg, domain, workers)
	if err != nil {
		return common.Hash{}, fmt.Errorf("%s: %w", what, err)
	}
	return root, nil
}
