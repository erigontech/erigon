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
	"bytes"
	"fmt"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

const minedBlockBenchmarkTxnCount = 300

func BenchmarkMinedBlockSenders(b *testing.B) {
	for _, pooledPercent := range []int{0, 50, 100} {
		b.Run(fmt.Sprintf("pooled=%d", pooledPercent), func(b *testing.B) {
			b.ReportAllocs()
			b.StopTimer()
			pool, fetch, batch, txns, senders := newMinedBlockBenchmark(b)
			pooledCount := minedBlockBenchmarkTxnCount * pooledPercent / 100
			var pooled TxnSlots
			for i, txn := range txns[:pooledCount] {
				pooled.Append(txn, senders[i][:], false)
			}

			for i := 0; i < b.N; i++ {
				if pooledCount != 0 {
					reasons, err := pool.AddLocalTxns(b.Context(), pooled)
					require.NoError(b, err)
					require.Len(b, reasons, pooledCount)
					for j, reason := range reasons {
						require.Equal(b, txpoolcfg.Success, reason, "transaction %d", j)
					}
				}

				b.StartTimer()
				err := fetch.handleStateChangesRequest(b.Context(), batch)
				b.StopTimer()
				require.NoError(b, err)
				require.Empty(b, pool.byHash)
				require.Empty(b, fetch.pendingTxnChanges)
			}
		})
	}
}

func newMinedBlockBenchmark(b *testing.B) (*TxPool, *Fetch, *remoteproto.StateChangeBatch, []*TxnSlot, []common.Address) {
	b.Helper()
	ctx := b.Context()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	db := temporaltest.NewTestDB(b, datadir.New(b.TempDir()))
	pool, err := New(ctx, make(chan Announcements, 1), mdbxtest.NewTestPoolDB(b), db, txpoolcfg.DefaultConfig, kvcache.NewLatestBatchCache(),
		chain.TestChainOsakaConfig, nil, nil, func() {}, nil, nil, logger)
	require.NoError(b, err)
	pool.started.Store(true)

	senders := make([]common.Address, minedBlockBenchmarkTxnCount)
	txns := make([]*TxnSlot, minedBlockBenchmarkTxnCount)
	batch := newBlockChangeForAccounts(common.Hash{1}, 0)
	batch.BlockGasLimit = 60_000_000
	batch.ChangeBatch[0].BlockHeight = 1
	batch.ChangeBatch[0].Direction = remoteproto.Direction_FORWARD
	for i := range txns {
		key, generateErr := crypto.GenerateKey()
		require.NoError(b, generateErr)
		senders[i] = crypto.PubkeyToAddress(key.PublicKey)
		txn, signErr := types.SignTx(
			types.NewTransaction(0, common.Address{2}, uint256.NewInt(0), 21_000, uint256.NewInt(2), nil),
			*types.LatestSignerForChainID(&pool.chainID), key,
		)
		require.NoError(b, signErr)
		var encoded bytes.Buffer
		require.NoError(b, txn.MarshalBinary(&encoded))
		txns[i] = &TxnSlot{
			Txn:    txn,
			Rlp:    encoded.Bytes(),
			Nonce:  txn.GetNonce(),
			IDHash: txn.Hash(),
			Size:   uint32(encoded.Len()),
		}
		batch.ChangeBatch[0].Txs = append(batch.ChangeBatch[0].Txs, txns[i].Rlp)
	}

	account := accounts.Account{Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
	accountData := accounts.SerialiseV3(&account)
	require.NoError(b, db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
		sd, openErr := execctx.NewSharedDomains(ctx, tx, logger)
		require.NoError(b, openErr)
		defer sd.Close()
		for _, sender := range senders {
			require.NoError(b, sd.DomainPut(kv.AccountsDomain, tx, sender[:], accountData, 1, nil))
		}
		return sd.Flush(ctx, tx)
	}))

	require.NoError(b, db.View(ctx, func(tx kv.Tx) error {
		batch.StateVersionId, err = rawdb.GetStateVersion(tx)
		return err
	}))
	require.NoError(b, pool.OnNewBlock(ctx, batch, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	return pool, pool.p2pFetcher, batch, txns, senders
}
