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

package stagedsync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/types"
)

func TestWriteDeferredSendersLeavesTheRecoveryToTheRunRelease(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	hash := common.Hash{1}
	require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, 1))
	readAheader := exec.NewBlockReadAheader()
	recovery := exec.StartSendersRecovery(t.Context(), nil, nil, types.Transactions{})
	readAheader.DeferSenders(hash, recovery)

	require.NoError(t, writeDeferredSenders(t.Context(), tx, readAheader, 1, 1))
	require.Same(t, recovery, readAheader.DeferredSenders(hash), "only ReleaseDeferredSenders removes a deferred recovery, after it ends")
	readAheader.ReleaseDeferredSenders()
	require.Nil(t, readAheader.DeferredSenders(hash))
}
