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
	"math"
	"path/filepath"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
)

// TestTxnLookupInFiles finds the block and txNum of a transaction that only the block files hold,
// with only the transactions .idx built.
func TestTxnLookupInFiles(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}

	m := execmoduletester.New(t, execmoduletester.WithChainConfig(chain.AllProtocolChanges))
	segSize := int(snaptype.Erigon2MinSegmentSize)
	to := common.HexToAddress("0xBB")
	gasPrice := *uint256.NewInt(m.Genesis.BaseFee().Uint64() * 2)
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	chainPack, err := m.GenerateChain(segSize+10, func(i int, b *blockgen.BlockGen) {
		if i%7 != 0 { // most blocks are empty
			return
		}
		for range i%3 + 1 {
			txn := &types.LegacyTx{CommonTx: types.CommonTx{Nonce: b.TxNonce(m.Address), To: &to, GasLimit: params.TxGas, Value: *uint256.NewInt(1)}, GasPrice: gasPrice}
			signed, err := types.SignTx(txn, *signer, m.Key)
			require.NoError(t, err)
			b.AddTx(signed)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chainPack))

	type location struct{ blockNum, txNum uint64 }
	want := map[common.Hash]location{}
	require.NoError(t, m.DB.View(m.Ctx, func(tx kv.Tx) error {
		for _, block := range chainPack.Blocks {
			if block.NumberU64() >= uint64(segSize) {
				break
			}
			for _, txn := range block.Transactions() {
				blockNum, txNum, lookupErr := rawdb.ReadTxLookupEntry(tx, txn.Hash())
				require.NoError(t, lookupErr)
				require.NotNil(t, blockNum)
				require.Equal(t, block.NumberU64(), *blockNum)
				want[txn.Hash()] = location{*blockNum, *txNum}
			}
		}
		return nil
	}))
	require.Greater(t, len(want), 100)

	knownCfg, _ := snapcfg.KnownCfg(networkname.Mainnet)
	snCfg := *knownCfg
	snCfg.ExpectBlocks = math.MaxUint64
	require.NoError(t, freezeblocks.DumpBlocks(m.Ctx, 0, uint64(segSize), m.ChainConfig, m.Dirs.Tmp, m.Dirs.Snap,
		m.DB, 1, log.LvlInfo, log.New(), m.BlockReader, &snCfg, nil))
	toBlockIdx, err := filepath.Glob(filepath.Join(m.Dirs.Snap, "*transactions-to-block.idx"))
	require.NoError(t, err)
	require.NotEmpty(t, toBlockIdx)
	require.NoError(t, m.BlockSnapshots.OpenFolder())

	rwTx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	require.NoError(t, rwTx.ClearTable(kv.TxLookup))
	require.NoError(t, rwTx.Commit())

	tx, err := m.DB.BeginRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	for hash, loc := range want {
		blockNum, txNum, ok, lookupErr := m.BlockReader.TxnLookup(m.Ctx, tx, hash)
		require.NoError(t, lookupErr)
		require.True(t, ok, "txn %x", hash)
		require.Equal(t, loc, location{blockNum, txNum}, "txn %x", hash)
	}
	_, _, ok, err := m.BlockReader.TxnLookup(m.Ctx, tx, common.Hash{1})
	require.NoError(t, err)
	require.False(t, ok)
}
