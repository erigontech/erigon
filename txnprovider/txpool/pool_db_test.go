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

package txpool

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func writeCoreChainConfig(t *testing.T, db kv.RwDB) {
	t.Helper()
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		genesis, head := common.Hash{1}, common.Hash{2}
		if err := rawdb.WriteCanonicalHash(tx, genesis, 0); err != nil {
			return err
		}
		if err := rawdb.WriteChainConfig(tx, genesis, &chain.Config{ChainID: uint256.NewInt(1337)}); err != nil {
			return err
		}
		if err := rawdb.WriteHeadHeaderHash(tx, head); err != nil {
			return err
		}
		return rawdb.WriteHeaderNumber(tx, head, 7)
	}))
}

func TestSaveChainConfigIfNeedStopsWaitingOnCancel(t *testing.T) {
	coreDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	poolDB := mdbxtest.NewTestPoolDB(t)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		db := &startupReadDB{RwDB: coreDB, beforeRead: func() error {
			require.NoError(t, ctx.Err(), "SaveChainConfigIfNeed still waits after the context is cancelled")
			return nil
		}}

		_, _, err := SaveChainConfigIfNeed(ctx, db, poolDB, log.New())
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestSaveChainConfigIfNeedWaitsForConfig(t *testing.T) {
	coreDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	poolDB := mdbxtest.NewTestPoolDB(t)

	synctest.Test(t, func(t *testing.T) {
		db := &startupReadDB{RwDB: coreDB}
		db.beforeRead = func() error {
			switch db.reads {
			case 1:
				return errors.New("core db unavailable")
			case 3:
				writeCoreChainConfig(t, coreDB)
			}
			return nil
		}

		cc, blockNum, err := SaveChainConfigIfNeed(t.Context(), db, poolDB, log.New())
		require.NoError(t, err)
		require.Equal(t, uint256.NewInt(1337), cc.ChainID)
		require.Equal(t, uint64(7), blockNum)
		require.Equal(t, 3, db.reads)
	})
}

func TestAssembleClosesPoolDBWithoutChainConfig(t *testing.T) {
	poolDB := mdbxtest.NewTestPoolDB(t)
	initPoolDB := func(context.Context, txpoolcfg.Config, log.Logger) (kv.RwDB, error) { return poolDB, nil }
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, _, err := Assemble(ctx, txpoolcfg.Config{}, nil, nil, nil, nil, nil, log.New(), nil, WithPoolDBInitializer(initPoolDB))
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, poolDB.View(t.Context(), func(kv.Tx) error { return nil }), "closed")
}

func TestAssembleClosesPoolDBOnBadConfig(t *testing.T) {
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	writeCoreChainConfig(t, coreDB)
	poolDB := mdbxtest.NewTestPoolDB(t)
	initPoolDB := func(context.Context, txpoolcfg.Config, log.Logger) (kv.RwDB, error) { return poolDB, nil }

	_, _, err := Assemble(t.Context(), txpoolcfg.Config{PendingSubPoolLimit: -1}, coreDB, nil, nil, nil, nil, log.New(), nil, WithPoolDBInitializer(initPoolDB))
	require.ErrorContains(t, err, "must not be negative")
	require.ErrorContains(t, poolDB.View(t.Context(), func(kv.Tx) error { return nil }), "closed")
}
