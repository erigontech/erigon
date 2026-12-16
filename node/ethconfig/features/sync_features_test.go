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

package features

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/node/ethconfig"
)

// An unwind turns a namespace off because nothing could bring its invalidated
// range back, and a restart must not undo that decision: the range is no more
// recoverable on the next boot than it was on this one. The configuration that
// asked for the namespace is still there and still says yes, so the stored
// refusal has to outrank it.
func TestARestartDoesNotReEnableADisabledNamespace(t *testing.T) {
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		if err := kvcfg.PersistReceipts.ForceWrite(tx, true); err != nil {
			return err
		}
		return kvcfg.SnapNamespaceOff("rcache").ForceWrite(tx, true)
	}))

	got, err := EnableSyncCfg(db, ethconfig.Sync{})
	require.NoError(t, err)
	require.False(t, got.PersistReceiptsCacheV2,
		"the namespace stays off however the node is configured")
}

// With nothing turned off the stored configuration decides as before.
func TestAnEnabledNamespaceIsStillEnabled(t *testing.T) {
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		return kvcfg.PersistReceipts.ForceWrite(tx, true)
	}))

	got, err := EnableSyncCfg(db, ethconfig.Sync{})
	require.NoError(t, err)
	require.True(t, got.PersistReceiptsCacheV2)
}
