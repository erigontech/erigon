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

package freezeblocks_test

import (
	"bytes"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/types"
)

func BenchmarkDumpTxs(b *testing.B) {
	const chainSize = 100

	m := createDumpBenchmarkKV(b, chainSize)
	var collected int
	logger := log.New()
	collect := func([]byte) error {
		collected++
		return nil
	}
	b.ReportAllocs()
	for b.Loop() {
		collected = 0
		if _, err := freezeblocks.DumpTxs(m.Ctx, m.DB, m.ChainConfig, 0, chainSize+1, nil, collect, 1, log.LvlError, logger); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(collected), "collects/op")
}

func createDumpBenchmarkKV(b *testing.B, chainSize int) *execmoduletester.ExecModuleTester {
	m := createDumpTestKV(b, chain.AllProtocolChanges, chainSize, 1)
	key := m.Key
	addr := m.Address
	signer := types.LatestSigner(m.ChainConfig)
	to := common.Address{2}
	feeCap := *uint256.NewInt(100_000_000_000)
	tipCap := *uint256.NewInt(1_000_000_000)
	authorization, err := types.SignAuthorization(key, *m.ChainConfig.ChainID, to, 0)
	if err != nil {
		b.Fatal(err)
	}
	txns := []types.Transaction{
		types.NewTransaction(0, to, uint256.NewInt(0), 100_000, feeCap.Clone(), nil),
		&types.AccessListTx{
			LegacyTx:   types.LegacyTx{CommonTx: types.CommonTx{Nonce: 0, To: &to, GasLimit: 100_000}, GasPrice: feeCap},
			ChainID:    *m.ChainConfig.ChainID,
			AccessList: types.AccessList{{Address: to, StorageKeys: []common.Hash{{1}}}},
		},
		&types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: 0, To: &to, GasLimit: 100_000},
			ChainID:  *m.ChainConfig.ChainID,
			TipCap:   tipCap,
			FeeCap:   feeCap,
		},
		&types.BlobTx{
			DynamicFeeTransaction: types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: 0, To: &to, GasLimit: 100_000},
				ChainID:  *m.ChainConfig.ChainID,
				TipCap:   tipCap,
				FeeCap:   feeCap,
			},
			MaxFeePerBlobGas:    feeCap,
			BlobVersionedHashes: []common.Hash{{1}},
		},
		&types.SetCodeTransaction{
			DynamicFeeTransaction: types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: 0, To: &to, GasLimit: 100_000},
				ChainID:  *m.ChainConfig.ChainID,
				TipCap:   tipCap,
				FeeCap:   feeCap,
			},
			Authorizations: []types.Authorization{authorization},
		},
	}
	encodings := make([][]byte, len(txns))
	for i, txn := range txns {
		signed, signErr := types.SignTx(txn, *signer, key)
		if signErr != nil {
			b.Fatal(signErr)
		}
		var buf bytes.Buffer
		if marshalErr := signed.MarshalBinary(&buf); marshalErr != nil {
			b.Fatal(marshalErr)
		}
		encodings[i] = buf.Bytes()
	}
	blockTxs := slices.Repeat(encodings, 200/len(encodings))
	senders := make([]common.Address, len(blockTxs))
	for i := range senders {
		senders[i] = addr
	}

	rwTx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(b, err)
	defer rwTx.Rollback()
	for blockNum := uint64(1); blockNum <= uint64(chainSize); blockNum++ {
		hash, err := rawdb.ReadCanonicalHash(rwTx, blockNum)
		require.NoError(b, err)
		_, err = rawdb.WriteRawBody(rwTx, hash, blockNum, &types.RawBody{Transactions: blockTxs})
		require.NoError(b, err)
		require.NoError(b, rawdb.WriteSenders(rwTx, hash, blockNum, senders))
	}
	require.NoError(b, rwTx.Commit())
	return m
}
