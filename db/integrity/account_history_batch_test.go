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

package integrity

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestWalkLatestStopsWithinPrefix(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, domains := temporaltest.NewTestTxSD(t, db)
	for _, addr := range []common.Address{{0, 1}, {0, 2}} {
		require.NoError(t, domains.DomainPut(kv.CodeDomain, tx, addr[:], []byte{1}, 1, nil))
	}
	require.NoError(t, domains.Flush(t.Context(), tx))
	require.NoError(t, tx.Commit())

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	visited := 0
	err := walkLatest(ctx, SamplerCfg{SampleRatio: 1}, db, kv.CodeDomain, log.New(), CodeHash, func(kv.TemporalTx, []byte, []byte) error {
		visited++
		cancel()
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, visited)
}

// A hot account with more changes than a batch holds is split across batches, so one account
// cannot make a batch grow without bound.
func TestScanAccountHistoryFileSplitsHotAccount(t *testing.T) {
	ctx := t.Context()
	const stepSize, hotChanges = 8 * batchChanges, 3*batchChanges + 5
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(stepSize))
	tx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	domains, err := execctx.NewSharedDomains(ctx, tx, log.New())
	require.NoError(t, err)
	defer domains.Close()
	hot, other := common.HexToAddress("0xa0"), common.HexToAddress("0xb0")
	account := func(nonce uint64) []byte {
		return accounts.SerialiseV3(&accounts.Account{Nonce: nonce, Balance: *uint256.NewInt(1), CodeHash: accounts.EmptyCodeHash})
	}
	for txNum := uint64(1); txNum <= hotChanges; txNum++ {
		require.NoError(t, domains.DomainPut(kv.AccountsDomain, tx, hot[:], account(txNum), txNum, nil))
	}
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, tx, other[:], account(1), 1, nil))
	for txNum := uint64(stepSize); txNum < 2*stepSize; txNum += 100 {
		require.NoError(t, domains.DomainPut(kv.AccountsDomain, tx, other[:], account(txNum), txNum, nil))
	}
	require.NoError(t, domains.Flush(ctx, tx))
	require.NoError(t, tx.Commit())
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	require.NoError(t, agg.BuildFiles(db, 2*stepSize, math.MaxUint64))

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	var file kv.VisibleFile
	for _, f := range roTx.Debug().DomainFiles(kv.AccountsDomain) {
		if strings.HasSuffix(f.Fullpath(), ".ef") && f.StartRootNum() == 0 {
			file = f
		}
	}
	require.NotNil(t, file)

	work := make(chan []accountChanges, 64)
	sc := SamplerCfg{SampleRatio: 1}
	require.NoError(t, scanAccountHistoryFile(ctx, sc.NewWindowSampler(0), db, file, work, func() {}))
	close(work)
	var hotSeen []uint64
	for batch := range work {
		n := 0
		for _, acc := range batch {
			n += len(acc.txNums)
			if common.Address(acc.addr) == hot {
				hotSeen = append(hotSeen, acc.txNums...)
			}
		}
		require.LessOrEqual(t, n, batchChanges)
	}
	require.Len(t, hotSeen, hotChanges)
	for i, txNum := range hotSeen {
		require.Equal(t, uint64(i+1), txNum)
	}
}
