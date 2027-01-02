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

package jsonrpc

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

const (
	pruneGatingChainLen    = 20
	pruneGatingDistance    = prune.Distance(10)
	pruneGatingOldBlockIdx = 3
	// pruneGatingEmptyBlockIdx is left without transactions: the receipts of such a
	// block are answerable from its body alone, whatever the receipt retention is.
	pruneGatingEmptyBlockIdx = 4
	// pruneGatingMergeHeight is a merge point inside the test chain, distinct from
	// the prune distance so the two boundaries cannot be confused.
	pruneGatingMergeHeight = uint64(8)
	// pruneGatingByzantiumHeight puts the fork above the history window, so the
	// blocks that only history can answer for are also the pre-Byzantium ones.
	pruneGatingByzantiumHeight = uint64(12)
)

// pruneGateBoundary declares which prune boundary an endpoint must gate its
// availability on. This is the contract the table pins: an endpoint gating on
// the wrong boundary rejects data that is physically present.
type pruneGateBoundary int

const (
	gatedByBlocks        pruneGateBoundary = iota // Mode.Blocks via checkPruneBlocks
	gatedByHistory                                // Mode.History
	gatedByReceipts                               // Mode.Receipts-unless-following-history via checkReceiptsAvailable
	gatedByBlockReceipts                          // both of the above via checkBlockReceiptsAvailable
	gatedByBlockHistory                           // Mode.Blocks and Mode.History via checkBlockHistoryAvailable
	notGated                                      // no retention shape can take the data away
)

// pruneGatingAPIs holds the implementations the table drives. They share a
// chain and a prune mode; only the entry points differ.
type pruneGatingAPIs struct {
	eth     *APIImpl
	debug   *DebugAPIImpl
	erigon  *ErigonImpl
	graphql *GraphQLAPIImpl
	ots     *OtterscanAPIImpl
	overlay *OverlayAPIImpl
	trace   *TraceAPIImpl
	// rwDB lets a test remove data the stored prune mode only claims is gone.
	rwDB kv.TemporalRwDB
	// tester builds more APIs over the same node, with empty caches.
	tester *execmoduletester.ExecModuleTester
}

type pruneGatingRef struct {
	num    uint64
	hash   common.Hash
	txHash common.Hash
	time   uint64
}

type pruneGatingChain struct {
	head               uint64
	old, recent, empty pruneGatingRef
}

type pruneGatingEndpoint struct {
	name     string
	boundary pruneGateBoundary
	call     func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error)
}

var pruneGatingEndpoints = []pruneGatingEndpoint{
	{"eth_getBlockByNumber", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetBlockByNumber(ctx, rpc.BlockNumber(ref.num), false)
	}},
	{"eth_getBlockByHash", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetBlockByHash(ctx, rpc.BlockNumberOrHashWithHash(ref.hash, false), false)
	}},
	{"eth_getBlockTransactionCountByNumber", notGated, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetBlockTransactionCountByNumber(ctx, rpc.BlockNumber(ref.num))
	}},
	{"eth_getBlockTransactionCountByHash", notGated, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetBlockTransactionCountByHash(ctx, ref.hash)
	}},
	{"eth_getTransactionByHash", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetTransactionByHash(ctx, ref.txHash)
	}},
	{"eth_getRawTransactionByHash", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetRawTransactionByHash(ctx, ref.txHash)
	}},
	{"eth_getTransactionByBlockHashAndIndex", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetTransactionByBlockHashAndIndex(ctx, ref.hash, 0)
	}},
	{"eth_getRawTransactionByBlockHashAndIndex", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetRawTransactionByBlockHashAndIndex(ctx, ref.hash, 0)
	}},
	{"eth_getTransactionByBlockNumberAndIndex", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetTransactionByBlockNumberAndIndex(ctx, rpc.BlockNumber(ref.num), 0)
	}},
	{"eth_getRawTransactionByBlockNumberAndIndex", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetRawTransactionByBlockNumberAndIndex(ctx, rpc.BlockNumber(ref.num), 0)
	}},
	{"eth_getUncleByBlockNumberAndIndex", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetUncleByBlockNumberAndIndex(ctx, rpc.BlockNumber(ref.num), 0)
	}},
	{"eth_getUncleByBlockHashAndIndex", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetUncleByBlockHashAndIndex(ctx, ref.hash, 0)
	}},
	{"eth_getUncleCountByBlockNumber", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetUncleCountByBlockNumber(ctx, rpc.BlockNumber(ref.num))
	}},
	{"eth_getUncleCountByBlockHash", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetUncleCountByBlockHash(ctx, ref.hash)
	}},
	{"eth_getBalance", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		return apis.eth.GetBalance(ctx, testAddr, &bnh)
	}},
	{"eth_getCode", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		return ethGetCode(apis.eth, ctx, testAddr, &bnh)
	}},
	{"eth_getTransactionCount", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		return apis.eth.GetTransactionCount(ctx, testAddr, &bnh)
	}},
	{"eth_getStorageAt", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		return apis.eth.GetStorageAt(ctx, testAddr, "0x0", &bnh)
	}},
	{"eth_getStorageValues", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		return apis.eth.GetStorageValues(ctx, map[common.Address]StorageKeys{testAddr: {{}}}, &bnh)
	}},
	{"eth_getAccountInfo", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		info, err := apis.eth.GetAccountInfo(ctx, testAddr, &bnh)
		// It reads the same state as eth_getBalance, so it must fail with the same error.
		if _, balanceErr := apis.eth.GetBalance(ctx, testAddr, &bnh); fmt.Sprint(err) != fmt.Sprint(balanceErr) {
			return nil, fmt.Errorf("eth_getAccountInfo error %q, eth_getBalance error %q", fmt.Sprint(err), fmt.Sprint(balanceErr))
		}
		return info, err
	}},
	{"eth_exist", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.Exist(ctx, testAddr, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)))
	}},
	{"graphql_getAccountInfo", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		balance, nonce, code, err := apis.graphql.GetAccountInfo(ctx, testAddr, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)))
		return []any{balance, nonce, code}, err
	}},
	{"graphql_getAccountStorage", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.graphql.GetAccountStorage(ctx, testAddr, "0x0", rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)))
	}},
	{"debug_accountAt", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.debug.AccountAt(ctx, ref.hash, 0, testAddr)
	}},
	{"debug_accountInfoAt", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.debug.AccountInfoAt(ctx, rpc.BlockNumberOrHashWithHash(ref.hash, true), 0, testAddr)
	}},
	{"debug_accountRange", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		return apis.debug.AccountRange(ctx, bnh, testAddr[:], 1, true, true, nil)
	}},
	{"debug_storageRangeAt", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.debug.StorageRangeAt(ctx, ref.hash, 0, testAddr, nil, 1)
	}},
	{"debug_getModifiedAccountsByNumber", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.debug.GetModifiedAccountsByNumber(ctx, rpc.BlockNumber(ref.num), nil)
	}},
	{"debug_getModifiedAccountsByHash", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.debug.GetModifiedAccountsByHash(ctx, ref.hash, nil)
	}},
	// A query that searches no index is served from the receipts, which are derived
	// from the block's transactions. Filtering by address or topic adds a search
	// over the standalone log indices, retired at the history cutoff whatever the
	// receipt retention is, so both boundaries apply. A topic position that is empty
	// matches any topic and searches nothing, so it stays on the first path.
	{"eth_getLogs", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetLogs(ctx, blockFilter(ref.num))
	}},
	{"eth_getLogs_emptyTopicPosition", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetLogs(ctx, emptyTopicFilter(ref.num))
	}},
	{"eth_getLogs_byAddress", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetLogs(ctx, addressFilter(ref.num))
	}},
	{"erigon_getLogs", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.erigon.GetLogs(ctx, blockFilter(ref.num))
	}},
	{"erigon_getLogs_emptyTopicPosition", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.erigon.GetLogs(ctx, emptyTopicFilter(ref.num))
	}},
	{"erigon_getLogs_byAddress", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.erigon.GetLogs(ctx, addressFilter(ref.num))
	}},
	// These two re-execute the range, so they read every transaction of a block on
	// top of the state history the replay starts from.
	{"erigon_getLatestLogs", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.erigon.GetLatestLogs(ctx, blockFilter(ref.num), filters.LogFilterOptions{LogCount: 10})
	}},
	{"overlay_getLogs", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.overlay.GetLogs(ctx, blockFilter(ref.num), nil, nil)
	}},
	// These two serve the receipts of one block and can take either path.
	{"eth_getTransactionReceipt", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetTransactionReceipt(ctx, ref.txHash)
	}},
	{"eth_getBlockReceipts", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetBlockReceipts(ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)))
	}},
	{"debug_getRawReceipts", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.debug.GetRawReceipts(ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)))
	}},
	{"erigon_getLogsByHash", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.erigon.GetLogsByHash(ctx, ref.hash)
	}},
	{"erigon_getBlockReceiptsByBlockHash", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.erigon.GetBlockReceiptsByBlockHash(ctx, ref.hash)
	}},
	{"ots_getBlockDetails", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.ots.GetBlockDetails(ctx, rpc.BlockNumber(ref.num))
	}},
	{"ots_getBlockDetailsByHash", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.ots.GetBlockDetailsByHash(ctx, ref.hash)
	}},
	{"ots_getBlockTransactions", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.ots.GetBlockTransactions(ctx, rpc.BlockNumber(ref.num), 0, 10)
	}},
	{"graphql_getBlockDetails", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.graphql.GetBlockDetails(ctx, rpc.BlockNumber(ref.num), nil)
	}},
	{"graphql_getBlockDetailsByHash", gatedByBlockReceipts, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.graphql.GetBlockDetailsByHash(ctx, ref.hash, nil)
	}},
	// Header endpoints read the header alone: a retention window takes away
	// transactions and state history, never headers.
	{"eth_getHeaderByNumber", notGated, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetHeaderByNumber(ctx, rpc.BlockNumber(ref.num))
	}},
	{"eth_getHeaderByHash", notGated, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.GetHeaderByHash(ctx, ref.hash)
	}},
	{"erigon_getHeaderByNumber", notGated, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.erigon.GetHeaderByNumber(ctx, rpc.BlockNumber(ref.num))
	}},
	{"erigon_getHeaderByHash", notGated, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.erigon.GetHeaderByHash(ctx, ref.hash)
	}},
	{"debug_getRawHeader", notGated, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.debug.GetRawHeader(ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)))
	}},
	// These serve a block or one of its transactions without reading state or receipts.
	{"debug_getRawBlock", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.debug.GetRawBlock(ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)))
	}},
	{"debug_getRawTransactions", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.debug.GetRawTransactions(ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)))
	}},
	{"debug_getRawTransaction", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.debug.GetRawTransaction(ctx, ref.txHash)
	}},
	{"erigon_getBlockByTimestamp", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.erigon.GetBlockByTimestamp(ctx, rpc.Timestamp(ref.time), false)
	}},
	{"erigon_getBalanceChangesInBlock", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.erigon.GetBalanceChangesInBlock(ctx, rpc.BlockNumberOrHashWithHash(ref.hash, true))
	}},
	// The base-fee and gas-used series come from headers alone. Reward percentiles are
	// computed from the transactions of each block weighted by the gas used their
	// receipts report, which is read from the tiny-receipt history rather than the
	// receipt cache, so asking for them adds the blocks and the history boundary.
	{"eth_feeHistory", notGated, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.FeeHistory(ctx, 1, rpc.BlockNumber(ref.num), nil)
	}},
	{"eth_feeHistory_rewards", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.FeeHistory(ctx, 1, rpc.BlockNumber(ref.num), []float64{50})
	}},
	// Replaying a block reads its transactions and starts from the state history
	// preceding it.
	{"debug_traceBlockByNumber", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return streamedResult(func(stream *jsonstream.Stream) error {
			return apis.debug.TraceBlockByNumber(ctx, rpc.BlockNumber(ref.num), &tracersConfig.TraceConfig{}, stream)
		})
	}},
	{"debug_traceBlockByHash", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return streamedResult(func(stream *jsonstream.Stream) error {
			return apis.debug.TraceBlockByHash(ctx, ref.hash, &tracersConfig.TraceConfig{}, stream)
		})
	}},
	// A supplied block is traced on its parent's end state, which only the state history keeps.
	{"debug_traceBlock", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		rawParent, err := apis.debug.GetRawHeader(ctx, rpc.BlockNumberOrHashWithHash(ref.hash, true))
		if err != nil {
			return nil, err
		}
		var parent types.Header
		if err := rlp.DecodeBytes(rawParent, &parent); err != nil {
			return nil, err
		}
		tx, err := apis.debug.db.BeginTemporalRo(ctx)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		chainConfig, err := apis.debug.chainConfig(ctx, tx)
		if err != nil {
			return nil, err
		}
		header := &types.Header{ParentHash: ref.hash, UncleHash: empty.UncleHash, Number: *uint256.NewInt(ref.num + 1), GasLimit: parent.GasLimit, Time: parent.Time + 1, Difficulty: parent.Difficulty}
		// The parent is before London, so the header has no base fee, but past the merge height it must pass the
		// proof-of-stake header rules, which want one and difficulty 0.
		if chainConfig.IsPostMerge(ref.num+1, header.Time) {
			header.BaseFee = uint256.NewInt(params.InitialBaseFee)
			header.Difficulty.Clear()
		}
		raw, err := rlp.EncodeToBytes(types.NewBlockWithHeader(header, nil))
		if err != nil {
			return nil, err
		}
		return streamedResult(func(stream *jsonstream.Stream) error {
			return apis.debug.TraceBlock(ctx, raw, &tracersConfig.TraceConfig{}, stream)
		})
	}},
	{"debug_traceTransaction", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return streamedResult(func(stream *jsonstream.Stream) error {
			return apis.debug.TraceTransaction(ctx, ref.txHash, &tracersConfig.TraceConfig{}, stream)
		})
	}},
	{"trace_block", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.trace.Block(ctx, rpc.BlockNumber(ref.num), nil)
	}},
	{"trace_transaction", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.trace.Transaction(ctx, ref.txHash, nil)
	}},
	{"trace_get", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.trace.Get(ctx, ref.txHash, nil, nil)
	}},
	{"trace_filter", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return streamedResult(func(stream *jsonstream.Stream) error {
			return apis.trace.Filter(ctx, blockTraceFilter(ref.num), nil, stream)
		})
	}},
	{"trace_replayTransaction", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.trace.ReplayTransaction(ctx, ref.txHash, []string{TraceTypeTrace}, nil)
	}},
	{"trace_replayBlockTransactions", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.trace.ReplayBlockTransactions(ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)), []string{TraceTypeTrace}, nil)
	}},
	// A call is executed on the state a block leaves behind, which the body it came
	// from is not needed for.
	{"trace_call", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		return apis.trace.Call(ctx, TraceCallParam{From: &testAddr, To: &common.Address{}}, []string{TraceTypeTrace}, &bnh, nil, nil)
	}},
	{"debug_traceCall", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		return streamedResult(func(stream *jsonstream.Stream) error {
			return apis.debug.TraceCall(ctx, ethapi.CallArgs{From: &testAddr, To: &common.Address{}}, &bnh, &DebugTraceCallConfig{}, stream)
		})
	}},
	// A witness re-executes the block, so it reads the body and the state history
	// preceding it. The table drives the resolution step, the only part of the
	// endpoint the gate sits in.
	{"debug_executionWitness", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		tx, err := apis.debug.db.BeginTemporalRo(ctx)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		return apis.debug.resolveWitnessBlock(ctx, tx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)))
	}},
	{"eth_call", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		res, err := ethCall(apis.eth, ctx, pruneGatingCallArgs(), &bnh, nil, nil)
		return []any{res}, err
	}},
	{"eth_estimateGas", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		args := pruneGatingCallArgs()
		return apis.eth.EstimateGas(ctx, &args, &bnh, nil, nil)
	}},
	{"eth_createAccessList", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		return apis.eth.CreateAccessList(ctx, pruneGatingCallArgs(), &bnh, nil, nil)
	}},
	// The bundles run on top of the block's own transactions, so the body has to be there.
	{"eth_callMany", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bundles, simulate := pruneGatingBundle(ref.num)
		return apis.eth.CallMany(ctx, bundles, simulate, nil, nil)
	}},
	{"eth_callBundle", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.eth.CallBundle(ctx, []common.Hash{ref.txHash}, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)), nil)
	}},
	{"eth_simulateV1", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		req := SimulationRequest{BlockStateCalls: []SimulatedBlock{{Calls: []ethapi.CallArgs{pruneGatingCallArgs()}}}}
		return apis.eth.SimulateV1(ctx, req, new(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))))
	}},
	{"graphql_call", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.graphql.Call(ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)), pruneGatingCallArgs())
	}},
	{"trace_callMany", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bnh := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num))
		return apis.trace.CallMany(ctx, traceCallManyRequest(), &bnh, nil, nil)
	}},
	{"debug_traceCallMany", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		bundles, simulate := pruneGatingBundle(ref.num)
		return streamedResult(func(stream *jsonstream.Stream) error {
			return apis.debug.TraceCallMany(ctx, bundles, simulate, &tracersConfig.TraceConfig{}, stream)
		})
	}},
	// An Otterscan search walks the trace indices, retired at the history cutoff, and
	// reads the transactions and receipts of every block it lands on.
	{"ots_searchTransactionsBefore", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.ots.SearchTransactionsBefore(ctx, testAddr, ref.num, 10)
	}},
	{"ots_searchTransactionsAfter", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.ots.SearchTransactionsAfter(ctx, testAddr, ref.num, 10)
	}},
	// These two replay one transaction, which is read from the block it belongs to.
	{"ots_getInternalOperations", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.ots.GetInternalOperations(ctx, ref.txHash)
	}},
	{"ots_traceTransaction", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.ots.TraceTransaction(ctx, ref.txHash)
	}},
	{"ots_getTransactionError", gatedByBlockHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		revert, err := apis.ots.GetTransactionError(ctx, ref.txHash)
		return []any{revert}, err
	}},
	{"ots_hasCode", gatedByHistory, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		return apis.ots.HasCode(ctx, testAddr, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(ref.num)))
	}},
	{"ots_getTransactionBySenderAndNonce", gatedByBlocks, func(ctx context.Context, apis pruneGatingAPIs, ref pruneGatingRef) (any, error) {
		// Every block but the empty one holds one transaction of testAddr.
		nonce := ref.num - 1
		if ref.num > pruneGatingEmptyBlockIdx+1 {
			nonce--
		}
		return apis.ots.GetTransactionBySenderAndNonce(ctx, testAddr, nonce)
	}},
}

// pruneGatingCallArgs is a plain transfer, the cheapest call that still reads the
// state of the block it is executed against.
func pruneGatingCallArgs() ethapi.CallArgs {
	gas := hexutil.Uint64(params.TxGas)
	return ethapi.CallArgs{From: &testAddr, To: &common.Address{}, Gas: &gas}
}

// pruneGatingBundle is that same call as the bundle the callMany endpoints take.
func pruneGatingBundle(block uint64) ([]Bundle, StateContext) {
	return []Bundle{{Transactions: []ethapi.CallArgs{pruneGatingCallArgs()}}},
		StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(block))}
}

// traceCallManyRequest is a single call with one trace type, in the
// [[callparam, tracetypes]] shape trace_callMany decodes.
func traceCallManyRequest() json.RawMessage {
	return json.RawMessage(`[[{"from":"` + testAddr.Hex() + `","to":"` + (common.Address{}).Hex() + `"},["trace"]]]`)
}

// blockTraceFilter matches every trace of a single block.
func blockTraceFilter(block uint64) TraceFilterRequest {
	n := rpc.BlockNumber(block)
	return TraceFilterRequest{
		FromBlock: &n,
		ToBlock:   &n,
	}
}

// streamedResult runs an endpoint that writes its answer to a JSON stream and
// returns the bytes it produced, so the table asserts on a real result.
func streamedResult(call func(stream *jsonstream.Stream) error) (any, error) {
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	if err := call(stream); err != nil {
		return nil, err
	}
	if err := stream.Flush(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// blockFilter matches every log of a single block, with no index lookup.
func blockFilter(block uint64) filters.FilterCriteria {
	n := new(big.Int).SetUint64(block)
	return filters.FilterCriteria{FromBlock: n, ToBlock: n}
}

// addressFilter narrows the same block by address, which forces the log index search.
func addressFilter(block uint64) filters.FilterCriteria {
	c := blockFilter(block)
	c.Addresses = []common.Address{testAddr}
	return c
}

// emptyTopicFilter carries a topic position that matches any topic, the shape a
// caller writes as "topics": [null]. It narrows nothing and reads no index.
func emptyTopicFilter(block uint64) filters.FilterCriteria {
	c := blockFilter(block)
	c.Topics = [][]common.Hash{{}}
	return c
}

// pruneGatingConfigs mirrors the shapes of the named presets in
// db/kv/prune/storage_mode.go with the finite distances scaled down so the
// prune window falls inside the short test chain; full and minimal share one
// row because they only differ in distance. The legacy full shape
// (KeepPostMergeBlocksPruneMode) is kept as its own row since it is still a
// recognized production configuration.
type pruneGatingConfig struct {
	name            string
	mode            prune.Mode
	persistReceipts bool
	// chainConfig defaults to TestChainBerlinConfig; set it to declare a merge
	// point or another chain property a gate reads.
	chainConfig *chain.Config
	// dropPreMergeTxs gives the fixture the shape of a node that followed chain
	// history expiry: pre-merge headers and bodies are kept, their transactions
	// were never downloaded.
	dropPreMergeTxs bool
}

var pruneGatingConfigs = []pruneGatingConfig{
	{name: "archive", mode: prune.ArchiveMode},
	{name: "blocks", mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: prune.KeepAllBlocksPruneMode}},
	{name: "full_minimal", mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: pruneGatingDistance}},
	{name: "full_legacy", mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: prune.KeepPostMergeBlocksPruneMode}},
	// The same shape on a chain that declares a merge point: there the blocks
	// sentinel is chain history expiry rather than a no-op.
	{
		name: "full_legacy_merge_chain", mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: prune.KeepPostMergeBlocksPruneMode},
		chainConfig: mergeHeightChainConfig(pruneGatingMergeHeight), dropPreMergeTxs: true,
	},
	// Both retentions carry the chain-history-expiry sentinel, the pair a legacy
	// archive datadir and an operator asking for expiry on top of archive persist
	// alike. This fixture holds every body, so it is the archive one.
	{
		name: "legacy_archive_sentinel_pair", mode: prune.Mode{Initialised: true, History: prune.KeepPostMergeBlocksPruneMode, Blocks: prune.KeepPostMergeBlocksPruneMode},
		chainConfig: mergeHeightChainConfig(pruneGatingMergeHeight),
	},
	// State history in full while block bodies follow a window, the shape an operator
	// asks for with --prune.mode=archive --prune.distance.blocks=N. It is the only row
	// where the blocks boundary is stricter than the history one.
	{name: "archive_blocks_window", mode: prune.Mode{Initialised: true, History: prune.ArchiveMode.History, Blocks: pruneGatingDistance}},
	{name: "blocks_receipts_follow_history", mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: prune.KeepAllBlocksPruneMode}, persistReceipts: true},
	{name: "blocks_receipts_keep_all", mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: prune.KeepAllBlocksPruneMode, Receipts: prune.KeepAllReceiptsPruneMode}, persistReceipts: true},
	{name: "minimal_receipts_keep_all", mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: pruneGatingDistance, Receipts: prune.KeepAllReceiptsPruneMode}, persistReceipts: true},
	// A receipts retention that is a sentinel rather than a window: the cache is
	// retired at the history cutoff, like the follow-history default.
	{name: "blocks_receipts_sentinel", mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: prune.KeepAllBlocksPruneMode, Receipts: prune.KeepPostMergeBlocksPruneMode}, persistReceipts: true},
}

// TestPruneModeEndpointGating pins, for every prune mode shape, that block-data
// endpoints serve old blocks whenever blocks are retained and that
// state-reading endpoints return state.ErrPruned outside the history window.
// The chain is inserted without physical pruning and the prune mode is stored
// afterwards, so every cell observes only the RPC-layer gate.
func TestPruneModeEndpointGating(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()

	for _, cfg := range pruneGatingConfigs {
		t.Run(cfg.name, func(t *testing.T) {
			t.Parallel()
			require.False(t, cfg.mode.ReceiptsAmount().Enabled(),
				"pruneGateFires does not resolve a receipt window of its own; pin that shape in TestReceiptsGateFollowsRetention")
			apis, chainInfo := setupPruneGating(t, cfg)
			legs := []struct {
				name string
				ref  pruneGatingRef
			}{{"old", chainInfo.old}, {"recent", chainInfo.recent}}
			for _, ep := range pruneGatingEndpoints {
				for _, leg := range legs {
					t.Run(ep.name+"/"+leg.name, func(t *testing.T) {
						res, err := ep.call(t.Context(), apis, leg.ref)
						pruned := pruneGateFires(ep.boundary, cfg, leg.ref.num, chainInfo.head)
						if feeHistory, ok := res.(*feeHistoryResult); ok {
							require.NoError(t, err)
							require.NotNil(t, feeHistory)
							blocks := 1
							if pruned {
								blocks = 0
							}
							require.Len(t, feeHistory.GasUsedRatio, blocks)
						} else if pruned {
							require.ErrorIs(t, err, state.ErrPruned)
							// The witness entry calls the resolution step, not the endpoint that
							// sets the code; TestExecutionWitnessReportsPrunedHistoryCode covers it.
							if strings.HasPrefix(ep.name, "eth_") || strings.HasPrefix(ep.name, "erigon_") || strings.HasPrefix(ep.name, "ots_") || strings.HasPrefix(ep.name, "trace_") || (strings.HasPrefix(ep.name, "debug_") && ep.name != "debug_executionWitness") {
								requirePrunedHistoryCode(t, err)
							}
						} else {
							require.NoError(t, err)
							require.NotNil(t, res)
						}
					})
				}
			}
		})
	}
}

// requirePrunedHistoryCode checks that a pruned-history rejection reaches the client
// as 4444, with the "Pruned history unavailable" prefix before the original message.
func requirePrunedHistoryCode(t *testing.T, err error) {
	t.Helper()
	coded, ok := errors.AsType[rpc.Error](err)
	require.True(t, ok, "error carries no RPC code: %v", err)
	require.Equal(t, 4444, coded.ErrorCode())
	require.True(t, strings.HasPrefix(coded.Error(), "Pruned history unavailable: "+state.ErrPruned.Error()), coded.Error())
}

func TestExecutionWitnessReportsPrunedHistoryCode(t *testing.T) {
	t.Parallel()

	apis, chainInfo := setupPruneGating(t, pruneGatingConfig{
		mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: prune.KeepAllBlocksPruneMode},
	})
	require.NoError(t, apis.rwDB.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	_, err := apis.debug.ExecutionWitness(t.Context(), rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(chainInfo.old.num)), nil)
	require.ErrorIs(t, err, state.ErrPruned)
	requirePrunedHistoryCode(t, err)
}

func TestSetHeadReportsPrunedHistoryCode(t *testing.T) {
	t.Parallel()

	apis, chainInfo := setupPruneGating(t, pruneGatingConfig{
		mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: prune.KeepAllBlocksPruneMode},
	})
	err := apis.debug.SetHead(t.Context(), hexutil.Uint64(chainInfo.old.num))
	require.ErrorIs(t, err, state.ErrPruned)
	requirePrunedHistoryCode(t, err)
}

// TestEthMethodsReportPrunedHistoryCode covers the eth_* entry points missing from pruneGatingEndpoints.
func TestEthMethodsReportPrunedHistoryCode(t *testing.T) {
	t.Parallel()

	apis, chainInfo := setupPruneGating(t, pruneGatingConfig{
		mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: pruneGatingDistance},
	})
	old := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(chainInfo.old.num))
	for name, call := range map[string]func() error{
		"eth_getBlockByHash_withNumber": func() error {
			_, err := apis.eth.GetBlockByHash(t.Context(), old, false)
			return err
		},
		"eth_getWitness": func() error {
			_, err := apis.eth.GetWitness(t.Context(), old)
			return err
		},
		"eth_getTxWitness": func() error {
			_, err := apis.eth.GetTxWitness(t.Context(), old, 0)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := call()
			require.ErrorIs(t, err, state.ErrPruned)
			requirePrunedHistoryCode(t, err)
		})
	}
}

func pruneGateFires(boundary pruneGateBoundary, cfg pruneGatingConfig, blockNum, head uint64) bool {
	var amount prune.BlockAmount
	switch boundary {
	case gatedByBlocks:
		// Not amount-based: the blocks distance also carries the chain-history-expiry
		// sentinel, whose cutoff comes from the chain's merge point.
		if cfg.mode.Blocks == prune.KeepPostMergeBlocksPruneMode && cfg.mode.History != prune.KeepPostMergeBlocksPruneMode {
			// Chain history expiry: the cutoff is the merge point, not a window.
			if cfg.chainConfig == nil || cfg.chainConfig.MergeHeight == nil {
				return false
			}
			return blockNum < *cfg.chainConfig.MergeHeight
		}
		amount = cfg.mode.Blocks
	case gatedByHistory:
		amount = cfg.mode.History
	case gatedByReceipts:
		// The cache widens availability only where it outlives history. A window
		// of its own is a boundary question that TestReceiptsGateFollowsRetention
		// owns; this table stays on the two shapes an endpoint can tell apart.
		if cfg.persistReceipts && cfg.mode.ReceiptsAmount() == prune.KeepAllReceiptsPruneMode {
			return false
		}
		amount = cfg.mode.History
	case gatedByBlockReceipts:
		return pruneGateFires(gatedByBlocks, cfg, blockNum, head) ||
			pruneGateFires(gatedByReceipts, cfg, blockNum, head)
	case gatedByBlockHistory:
		return pruneGateFires(gatedByBlocks, cfg, blockNum, head) ||
			pruneGateFires(gatedByHistory, cfg, blockNum, head)
	case notGated:
		return false
	}
	return amount.Enabled() && blockNum < amount.PruneTo(head)
}

func setupPruneGating(t *testing.T, cfg pruneGatingConfig) (pruneGatingAPIs, pruneGatingChain) {
	t.Helper()
	chainConfig := cfg.chainConfig
	if chainConfig == nil {
		chainConfig = chain.TestChainBerlinConfig
	}
	opts := []execmoduletester.Option{
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chainConfig,
			Alloc:  types.GenesisAlloc{testAddr: {Balance: big.NewInt(1_000_000_000)}},
			// The stored genesis is read back by the commitment replay, whose decoder
			// requires a difficulty: a spec without one writes a record it cannot read.
			Difficulty: uint256.NewInt(1),
		}),
		execmoduletester.WithKey(testKey),
	}
	if cfg.persistReceipts {
		// A disabled domain drops the writes execution makes, so the cache has to
		// be enabled before the chain runs, not when the prune mode is stored.
		opts = append(opts, execmoduletester.WithEnableDomain(kv.RCacheDomain))
	}
	m := execmoduletester.New(t, opts...)

	signer := types.LatestSignerForChainID(nil)
	c, err := m.GenerateChain(pruneGatingChainLen, func(i int, block *blockgen.BlockGen) {
		if i != pruneGatingEmptyBlockIdx {
			txn, err := types.SignTx(types.NewTransaction(block.TxNonce(testAddr), common.Address{}, uint256.NewInt(1), 21000, nil, nil), *signer, testKey)
			if err != nil {
				panic(err)
			}
			block.AddTx(txn)
		}
		// Both legs need an ommer so the uncle endpoints assert on a real
		// result instead of passing vacuously on nil.
		switch i {
		case pruneGatingOldBlockIdx:
			u := block.PrevBlock(1).Header()
			u.Extra = []byte("uncle-old")
			block.AddUncle(u)
		case pruneGatingChainLen - 1:
			u := block.PrevBlock(pruneGatingChainLen - 3).Header()
			u.Extra = []byte("uncle-recent")
			block.AddUncle(u)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))

	ctx := t.Context()
	tx, err := m.DB.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = prune.EnsureNotChanged(tx, cfg.mode)
	require.NoError(t, err)
	if cfg.persistReceipts {
		require.NoError(t, kvcfg.PersistReceipts.ForceWrite(tx, true))
	}
	require.NoError(t, tx.Commit())

	if cfg.dropPreMergeTxs {
		require.NotNil(t, chainConfig.MergeHeight, "dropPreMergeTxs needs a chain that declares a merge point")
		dropTransactions(t, m.DB, 1, *chainConfig.MergeHeight)
	}

	ref := func(idx int) pruneGatingRef {
		b := c.Blocks[idx]
		return pruneGatingRef{num: b.NumberU64(), hash: b.Hash(), txHash: b.Transactions()[0].Hash(), time: b.Time()}
	}
	apis := newPruneGatingAPIs(m)
	empty := c.Blocks[pruneGatingEmptyBlockIdx]
	require.Empty(t, empty.Transactions(), "the empty-block leg needs a block without transactions")
	if cfg.persistReceipts {
		requirePersistedReceipts(t, m, c.Blocks[pruneGatingOldBlockIdx])
	}
	return apis, pruneGatingChain{
		head:   pruneGatingChainLen,
		old:    ref(pruneGatingOldBlockIdx),
		recent: ref(pruneGatingChainLen - 1),
		empty:  pruneGatingRef{num: empty.NumberU64(), hash: empty.Hash()},
	}
}

func newPruneGatingAPIs(m *execmoduletester.ExecModuleTester) pruneGatingAPIs {
	apis := pruneGatingAPIs{
		eth:    newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil),
		erigon: NewErigonAPI(newBaseApiForTest(m), m.DB, nil),
	}
	apis.debug = NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	apis.graphql = NewGraphQLAPI(newBaseApiForTest(m), m.DB, apis.eth, nil, &rpccfg.GraphQLApiConfig{})
	otsBase := newBaseApiForTest(m)
	apis.ots = NewOtterscanAPI(otsBase, m.DB, 25)
	apis.overlay = NewOverlayAPI(otsBase, m.DB, &rpccfg.OverlayApiConfig{GasCap: 1_000_000}, apis.ots)
	apis.trace = NewTraceAPI(newBaseApiForTest(m), m.DB, &rpccfg.TraceApiConfig{})
	apis.rwDB = m.DB
	apis.tester = m
	return apis
}

// requirePersistedReceipts asserts the fixture holds on disk what a receipt retention
// promises. Without it a cell asserting availability passes by re-execution, which the
// retention says nothing about, and a regression in the cache path goes unnoticed.
func requirePersistedReceipts(t *testing.T, m *execmoduletester.ExecModuleTester, block *types.Block) {
	t.Helper()
	tx, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	got, err := rawdb.ReadReceiptsCacheV2(tx, block, m.BlockReader.TxnumReader())
	require.NoError(t, err)
	require.Len(t, got, len(block.Transactions()))
}

const (
	// With the default one user transaction per block, a step holds one block.
	prunedHistoryStepSize      = 3
	prunedHistoryMaxReorgDepth = 2
	prunedHistoryChainLen      = 24
	prunedHistoryDistance      = prune.Distance(6)
	prunedHistoryOldBlockIdx   = 3
)

type prunedHistoryConfig struct {
	mode                 prune.Mode
	transactionsPerBlock int
	generateBlock        func(*execmoduletester.ExecModuleTester, *blockgen.BlockGen)
	// receiptCache runs the chain with the receipt cache enabled and persisted, the only
	// source of receipts left once history is retired.
	receiptCache bool
}

// setupPhysicallyPrunedHistory retires history files on disk instead of only storing the
// prune mode, which setupPruneGating deliberately does not do. A mode that keeps all state
// history must retire the receipt cache. Files are built as finality advances, so the
// chain is PoS and the forkchoice is driven block by block.
func setupPhysicallyPrunedHistory(t *testing.T, cfg prunedHistoryConfig) (pruneGatingAPIs, pruneGatingChain) {
	t.Helper()
	ctx := t.Context()
	opts := []execmoduletester.Option{
		execmoduletester.WithChainConfig(chain.AllProtocolChanges),
		execmoduletester.WithMaxReorgDepth(prunedHistoryMaxReorgDepth),
		execmoduletester.WithStepSize(prunedHistoryStepSize),
		execmoduletester.WithPruneMode(cfg.mode),
	}
	if cfg.receiptCache {
		opts = append(opts, execmoduletester.WithEnableDomain(kv.RCacheDomain))
	}
	m := execmoduletester.New(t, opts...)
	require.NoError(t, m.WaitForBlockRetirement(ctx))
	require.NoError(t, m.WaitForStateRetirement(ctx))

	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	c, err := m.GenerateChain(prunedHistoryChainLen, func(_ int, block *blockgen.BlockGen) {
		if cfg.generateBlock != nil {
			cfg.generateBlock(m, block)
			return
		}
		for range max(1, cfg.transactionsPerBlock) {
			txn, err := types.SignTx(types.NewTransaction(block.TxNonce(m.Address), common.Address{1},
				uint256.NewInt(10_000), params.TxGas, uint256.NewInt(m.Genesis.BaseFee().Uint64()), nil), *signer, m.Key)
			require.NoError(t, err)
			block.AddTx(txn)
		}
	})
	require.NoError(t, err)

	fcuOpts := make([][]execmoduletester.UFCOpt, len(c.Blocks))
	for i := range c.Blocks {
		if i < prunedHistoryMaxReorgDepth {
			continue
		}
		finalised := c.Headers[i-prunedHistoryMaxReorgDepth].Hash()
		fcuOpts[i] = []execmoduletester.UFCOpt{
			execmoduletester.WithSafeHash(finalised),
			execmoduletester.WithFinalisedHash(finalised),
		}
	}
	require.NoError(t, m.InsertValidateAndUfc1By1(ctx, c.Blocks,
		execmoduletester.WithFcuOptSeq(fcuOpts),
		execmoduletester.WithWaitForStateFiles()))

	tx, err := m.DB.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = prune.EnsureNotChanged(tx, cfg.mode)
	require.NoError(t, err)
	require.NoError(t, kvcfg.PersistReceipts.ForceWrite(tx, cfg.receiptCache))
	require.NoError(t, tx.Commit())

	old := c.Blocks[prunedHistoryOldBlockIdx]
	if cfg.mode.History.PruneTo(prunedHistoryChainLen) > 0 {
		requireRetiredAbove(t, m, kv.AccountsDomain, old.NumberU64())
		if cfg.receiptCache {
			requirePersistedReceipts(t, m, old)
		}
	} else {
		requireRetiredAbove(t, m, kv.RCacheDomain, old.NumberU64())
	}

	ref := func(b *types.Block) pruneGatingRef {
		return pruneGatingRef{num: b.NumberU64(), hash: b.Hash(), txHash: b.Transactions()[0].Hash(), time: b.Time()}
	}
	return newPruneGatingAPIs(m), pruneGatingChain{
		head:   prunedHistoryChainLen,
		old:    ref(old),
		recent: ref(c.Blocks[prunedHistoryChainLen-1]),
	}
}

// requireRetiredAbove asserts the domain holds nothing for the block any more, so what an
// endpoint answers for it comes from somewhere else and a refusal is not just a gate.
func requireRetiredAbove(t *testing.T, m *execmoduletester.ExecModuleTester, domain kv.Domain, blockNum uint64) {
	t.Helper()
	tx, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	maxTxNum, err := m.BlockReader.TxnumReader().Max(t.Context(), tx, blockNum)
	require.NoError(t, err)
	historyStart, err := tx.Debug().HistoryStartFrom(domain)
	require.NoError(t, err)
	require.Greater(t, historyStart, maxTxNum,
		"%s must be retired above block %d for the fixture to mean anything", domain, blockNum)
}

// receiptGatedEndpoints are the endpoints whose availability a receipt retention can widen.
func receiptGatedEndpoints() []pruneGatingEndpoint {
	out := make([]pruneGatingEndpoint, 0, len(pruneGatingEndpoints))
	for _, ep := range pruneGatingEndpoints {
		if ep.boundary == gatedByBlockReceipts {
			out = append(out, ep)
		}
	}
	return out
}

// dropTransactions removes the transactions of every block in [from, to), leaving the
// headers and bodies in place. That is what chain history expiry looks like on disk.
func dropTransactions(t *testing.T, db kv.TemporalRwDB, from, to uint64) {
	t.Helper()
	ctx := context.Background()
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	for num := from; num < to; num++ {
		hash, err := rawdb.ReadCanonicalHash(rwTx, num)
		require.NoError(t, err)
		body, err := rawdb.ReadBodyForStorageByKey(rwTx, dbutils.BlockBodyKey(num, hash))
		require.NoError(t, err)
		if body == nil {
			continue
		}
		txID := make([]byte, 8)
		for id := body.BaseTxnID.U64(); id <= body.BaseTxnID.LastSystemTx(body.TxCount); id++ {
			binary.BigEndian.PutUint64(txID, id)
			require.NoError(t, rwTx.Delete(kv.EthTx, txID))
		}
	}
	require.NoError(t, rwTx.Commit())
}

func dropBodies(t *testing.T, db kv.TemporalRwDB, from, to uint64) {
	t.Helper()
	ctx := context.Background()
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	for num := from; num < to; num++ {
		hash, err := rawdb.ReadCanonicalHash(rwTx, num)
		require.NoError(t, err)
		rawdb.DeleteBody(rwTx, hash, num)
	}
	require.NoError(t, rwTx.Commit())
}

func writeHistoryStart(tx kv.RwTx, startTxNum uint64) error {
	key := hexutil.EncodeTs(startTxNum)
	for _, table := range []string{kv.TblAccountHistoryKeys, kv.TblStorageHistoryKeys, kv.TblCodeHistoryKeys} {
		if err := tx.ClearTable(table); err != nil {
			return err
		}
		if err := tx.Put(table, key, []byte{1}); err != nil {
			return err
		}
	}
	return nil
}

type historyFloorDB struct {
	kv.TemporalRoDB
	startTxNum uint64
	starts     map[kv.Domain]uint64
}

func (db historyFloorDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	tx, err := db.TemporalRoDB.BeginTemporalRo(ctx) //nolint:gocritic // Ownership passes to the caller.
	if err != nil {
		return nil, err
	}
	return historyFloorTx{TemporalTx: tx, startTxNum: db.startTxNum, starts: db.starts}, nil
}

type historyFloorTx struct {
	kv.TemporalTx
	startTxNum uint64
	starts     map[kv.Domain]uint64
	errs       map[kv.Domain]error
}

func (tx historyFloorTx) BlockFilesRoTx() *blocksnapshots.View {
	return tx.TemporalTx.(freezeblocks.HasBlockFilesRoTx).BlockFilesRoTx()
}

func (tx historyFloorTx) Debug() kv.TemporalDebugTx {
	return historyFloorDebugTx{TemporalDebugTx: tx.TemporalTx.Debug(), startTxNum: tx.startTxNum, starts: tx.starts, errs: tx.errs}
}

type historyFloorDebugTx struct {
	kv.TemporalDebugTx
	startTxNum uint64
	starts     map[kv.Domain]uint64
	errs       map[kv.Domain]error
}

func (tx historyFloorDebugTx) HistoryStartFrom(domain kv.Domain) (uint64, error) {
	start, ok := tx.starts[domain]
	if !ok {
		start = tx.startTxNum
	}
	return start, tx.errs[domain]
}

// TestGetBlockByTimestampGatesGenesisBranch pins the gate on the branch that answers
// a timestamp at or before the genesis one: the block it resolves is block 0, which a
// blocks window prunes away.
func TestGetBlockByTimestampGatesGenesisBranch(t *testing.T) {
	t.Parallel()

	apis, _ := setupPruneGating(t, pruneGatingConfig{
		mode: prune.Mode{Initialised: true, History: pruneGatingDistance, Blocks: pruneGatingDistance},
	})
	_, err := apis.erigon.GetBlockByTimestamp(t.Context(), 0, false)
	require.ErrorIs(t, err, state.ErrPruned)
}

// archiveBlocksWindowMode keeps every state history while block bodies follow a
// window, the only shape where the blocks boundary is stricter than the history one.
func archiveBlocksWindowMode() prune.Mode {
	return prune.Mode{Initialised: true, History: prune.ArchiveMode.History, Blocks: pruneGatingDistance}
}

// TestSearchTransactionsBeforeGatesScannedBlocks pins the newest-page sentinel against
// the blocks cutoff: it is not read as a request for genesis, so a page that stays above
// the cutoff is served, while one whose backward scan crosses it is rejected instead of
// answered from bodies the prune mode claims are gone.
func TestSearchTransactionsBeforeGatesScannedBlocks(t *testing.T) {
	t.Parallel()

	apis, _ := setupPruneGating(t, pruneGatingConfig{mode: archiveBlocksWindowMode()})

	res, err := apis.ots.SearchTransactionsBefore(t.Context(), testAddr, 0, 3)
	require.NoError(t, err)
	require.NotEmpty(t, res.Txs)

	_, err = apis.ots.SearchTransactionsBefore(t.Context(), testAddr, 0, 25)
	require.ErrorIs(t, err, state.ErrPruned)
}
