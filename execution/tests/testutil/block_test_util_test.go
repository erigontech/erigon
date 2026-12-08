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

package testutil

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

// runEditedBlockTest runs the single-block Osaka fixture through RunCLI after
// edit changes its JSON.
func runEditedBlockTest(t *testing.T, edit func(fixture, block map[string]any)) error {
	t.Helper()
	return loadEditedBlockTest(t, edit).RunCLI()
}

func loadEditedBlockTest(t *testing.T, edit func(fixture, block map[string]any)) *BlockTest {
	t.Helper()
	data, err := os.ReadFile("../testdata/coinbase_selfdestruct.json")
	require.NoError(t, err)
	var fixtures map[string]map[string]any
	require.NoError(t, json.Unmarshal(data, &fixtures))
	for _, fixture := range fixtures {
		blocks := fixture["blocks"].([]any)
		edit(fixture, blocks[len(blocks)-1].(map[string]any))
	}
	data, err = json.Marshal(fixtures)
	require.NoError(t, err)
	var tests map[string]*BlockTest
	require.NoError(t, json.Unmarshal(data, &tests))
	require.Len(t, tests, 1)
	for _, bt := range tests {
		return bt
	}
	return nil
}

func TestBlockTestChecksDecodedHeadHash(t *testing.T) {
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		wrong := common.HexToHash("0x11").Hex()
		block["blockHeader"].(map[string]any)["hash"] = wrong
		fixture["lastblockhash"] = wrong
	})
	require.ErrorContains(t, err, "hash")
}

func setWrongTransactionsRoot(t *testing.T, fixture, block map[string]any) {
	t.Helper()
	raw, err := hexutil.Decode(block["rlp"].(string))
	require.NoError(t, err)
	var b types.Block
	require.NoError(t, rlp.DecodeBytes(raw, &b))
	h := b.HeaderNoCopy()
	h.TxHash = common.HexToHash("0x22")
	raw, err = rlp.EncodeToBytes(&b)
	require.NoError(t, err)
	hash := h.Hash().Hex()
	block["rlp"] = hexutil.Encode(raw)
	header := block["blockHeader"].(map[string]any)
	header["transactionsTrie"] = h.TxHash.Hex()
	header["hash"] = hash
	fixture["lastblockhash"] = hash
}

func TestBlockTestChecksFinalTransactionsRoot(t *testing.T) {
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		setWrongTransactionsRoot(t, fixture, block)
	})
	require.ErrorContains(t, err, "body has invalid transaction hash")
}

func TestReviewBlockTestReportsInvalidBodyWithMissingDifficulty(t *testing.T) {
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		setWrongTransactionsRoot(t, fixture, block)
		delete(block["blockHeader"].(map[string]any), "difficulty")
	})
	require.Error(t, err)
}

func TestBlockTestAcceptsValidHeadAtConfiguredReorgLimit(t *testing.T) {
	depth := ethconfig.Defaults.Sync.MaxReorgDepth
	t.Cleanup(func() { ethconfig.Defaults.Sync.MaxReorgDepth = depth })
	ethconfig.Defaults.Sync.MaxReorgDepth = 1
	require.NoError(t, runEditedBlockTest(t, func(fixture, block map[string]any) {}))
}

func TestBlockTestAcceptsGenesisAsOnlyBlock(t *testing.T) {
	require.NoError(t, runEditedBlockTest(t, func(fixture, block map[string]any) {
		genesis := fixture["genesisBlockHeader"].(map[string]any)
		fixture["blocks"] = []any{map[string]any{"rlp": fixture["genesisRLP"], "blockHeader": genesis}}
		fixture["lastblockhash"] = genesis["hash"]
		fixture["postState"] = fixture["pre"]
	}))
}

func TestBlockTestRejectsWrongStateRootWithoutPostState(t *testing.T) {
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		raw, err := hexutil.Decode(block["rlp"].(string))
		require.NoError(t, err)
		var b types.Block
		require.NoError(t, rlp.DecodeBytes(raw, &b))
		h := b.HeaderNoCopy()
		h.Root = common.HexToHash("0x33")
		raw, err = rlp.EncodeToBytes(&b)
		require.NoError(t, err)
		hash := h.Hash().Hex()
		block["rlp"] = hexutil.Encode(raw)
		header := block["blockHeader"].(map[string]any)
		header["stateRoot"] = h.Root.Hex()
		header["hash"] = hash
		fixture["lastblockhash"] = hash
		delete(fixture, "postState")
	})
	require.ErrorContains(t, err, "insertion into chain failed")
}

type tipGasLimitReader struct {
	dbservices.FullBlockReader
	tip common.Hash
}

func (r tipGasLimitReader) Header(ctx context.Context, tx kv.Getter, hash common.Hash, number uint64) (*types.Header, error) {
	h, err := r.FullBlockReader.Header(ctx, tx, hash, number)
	if h != nil && hash == r.tip {
		h = types.CopyHeader(h)
		h.GasLimit++
	}
	return h, err
}

func TestBlockTestChecksTipHeaderWithoutPostState(t *testing.T) {
	bt := loadEditedBlockTest(t, func(fixture, block map[string]any) {
		delete(fixture, "postState")
	})
	bt.wrapBlockReader = func(br dbservices.FullBlockReader) dbservices.FullBlockReader {
		return tipGasLimitReader{br, common.Hash(bt.json.BestBlock)}
	}
	require.ErrorContains(t, bt.RunCLI(), "gasLimit")
}

func TestReviewBlockTestMalformedHeadReturnsError(t *testing.T) {
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		delete(block["blockHeader"].(map[string]any), "number")
		block["rlp"] = "0x00"
	})
	require.ErrorContains(t, err, "block RLP decoding failed")
}
