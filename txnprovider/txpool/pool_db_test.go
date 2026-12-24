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
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
)

type viewFuncDB struct {
	kv.RoDB
	view func(context.Context, func(kv.Tx) error) error
}

func (db viewFuncDB) View(ctx context.Context, f func(kv.Tx) error) error { return db.view(ctx, f) }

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
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var release atomic.Bool
		db := viewFuncDB{coreDB, func(ctx context.Context, f func(kv.Tx) error) error {
			if release.Load() {
				ctx = context.Background()
			}
			return coreDB.View(ctx, f)
		}}

		done := make(chan error, 1)
		go func() {
			_, _, err := SaveChainConfigIfNeed(ctx, db, poolDB, log.New())
			done <- err
		}()

		synctest.Wait()
		cancel()
		synctest.Wait()

		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		default:
			t.Error("SaveChainConfigIfNeed still waits after the context is cancelled")
			writeCoreChainConfig(t, coreDB)
			release.Store(true)
			<-done
		}
	})
}

func TestSaveChainConfigIfNeedReturnsInvalidConfig(t *testing.T) {
	for _, tc := range []struct{ name, stored, wantErr string }{
		{"broken JSON", `{"chainId":`, "invalid chain config JSON"},
		{"bor section", `{"chainId":137,"bor":{}}`, "'bor' section"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coreDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			poolDB := mdbxtest.NewTestPoolDB(t)
			require.NoError(t, coreDB.Update(t.Context(), func(tx kv.RwTx) error {
				genesis := common.Hash{1}
				if err := rawdb.WriteCanonicalHash(tx, genesis, 0); err != nil {
					return err
				}
				return tx.Put(kv.ConfigTable, genesis[:], []byte(tc.stored))
			}))

			synctest.Test(t, func(t *testing.T) {
				done := make(chan error, 1)
				go func() {
					_, _, err := SaveChainConfigIfNeed(t.Context(), coreDB, poolDB, log.New())
					done <- err
				}()

				synctest.Wait()
				select {
				case err := <-done:
					require.ErrorContains(t, err, tc.wantErr)
				default:
					t.Error("SaveChainConfigIfNeed retries a stored config that cannot load")
					writeCoreChainConfig(t, coreDB)
					<-done
				}
			})
		})
	}
}

func TestSaveChainConfigIfNeedWaitsForConfig(t *testing.T) {
	coreDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	poolDB := mdbxtest.NewTestPoolDB(t)

	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		db := viewFuncDB{coreDB, func(ctx context.Context, f func(kv.Tx) error) error {
			switch attempts.Add(1) {
			case 1:
				return errors.New("core db unavailable")
			case 3:
				writeCoreChainConfig(t, coreDB)
			}
			return coreDB.View(ctx, f)
		}}

		cc, blockNum, err := SaveChainConfigIfNeed(t.Context(), db, poolDB, log.New())
		require.NoError(t, err)
		require.Equal(t, uint256.NewInt(1337), cc.ChainID)
		require.Equal(t, uint64(7), blockNum)
		require.Equal(t, int32(3), attempts.Load())
	})
}

func TestSaveChainConfigIfNeedReadsCoreDB(t *testing.T) {
	coreDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	writeCoreChainConfig(t, coreDB)

	cc, blockNum, err := SaveChainConfigIfNeed(t.Context(), coreDB, mdbxtest.NewTestPoolDB(t), log.New())
	require.NoError(t, err)
	require.Equal(t, uint256.NewInt(1337), cc.ChainID)
	require.Equal(t, uint64(7), blockNum)
}
