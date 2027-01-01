// Copyright 2024 The Erigon Authors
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
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/holiman/uint256"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/longop"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
	"github.com/erigontech/erigon/txnprovider/txpool"
)

// AccountRangeMaxResults is the maximum number of results to be returned
const AccountRangeMaxResults = 8192

// AccountRangeMaxResultsWithStorage is the maximum number of results to be returned
// if storage is asked to be enclosed. Contract storage is usually huge and we should
// be careful not overwhelming our clients or being stuck in db.
const AccountRangeMaxResultsWithStorage = 256

// PrivateDebugAPI Exposed RPC endpoints for debugging use
type PrivateDebugAPI interface {
	StorageRangeAt(ctx context.Context, blockHash common.Hash, txIndex uint64, contractAddress common.Address, keyStart hexutil.Bytes, maxResult int) (StorageRangeResult, error)
	TraceTransaction(ctx context.Context, hash common.Hash, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error
	TraceBlockByHash(ctx context.Context, hash common.Hash, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error
	TraceBlockByNumber(ctx context.Context, number rpc.BlockNumber, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error
	TraceBlock(ctx context.Context, encodedBlock hexutil.Bytes, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error
	AccountRange(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, start any, maxResults int, nocode, nostorage bool, incompletes *bool) (state.IteratorDump, error)
	GetModifiedAccountsByNumber(ctx context.Context, startNum rpc.BlockNumber, endNum *rpc.BlockNumber) ([]common.Address, error)
	GetModifiedAccountsByHash(ctx context.Context, startHash common.Hash, endHash *common.Hash) ([]common.Address, error)
	TraceCall(ctx context.Context, args ethapi.CallArgs, blockNrOrHash *rpc.BlockNumberOrHash, config *DebugTraceCallConfig, stream *jsonstream.Stream) error
	AccountAt(ctx context.Context, blockHash common.Hash, txIndex uint64, account common.Address) (*AccountResult, error)
	AccountInfoAt(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, txIndex rpc.DecimalOrHex, address common.Address) (*AccountInfo, error)
	GetRawHeader(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) (hexutil.Bytes, error)
	GetRawBlock(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) (hexutil.Bytes, error)
	GetRawBlockAccessList(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) (hexutil.Bytes, error)
	GetRawReceipts(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) ([]hexutil.Bytes, error)
	GetBadBlocks(ctx context.Context) ([]map[string]any, error)
	GetRawTransaction(ctx context.Context, hash common.Hash) (hexutil.Bytes, error)
	GetRawTransactions(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) ([]hexutil.Bytes, error)
	ExecutionWitness(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, mode *string) (*ExecutionWitnessResult, error)
	ExecutionWitnesses(ctx context.Context, opts *WitnessSubscriptionOpts) (*rpc.Subscription, error)
	SetHead(ctx context.Context, number hexutil.Uint64, operationID *string, leaseSeconds *hexutil.Uint64) error
	SetFork(ctx context.Context, chainName string, authorityUCAN string, operationID *string, leaseSeconds *hexutil.Uint64) (*rpchelper.SetForkResult, error)
	FreeOSMemory()
	SetGCPercent(v int) int
	SetMemoryLimit(limit int64) int64
	GcStats() *debug.GCStats
	MemStats() *runtime.MemStats
	IntermediateRoots(ctx context.Context, hash common.Hash, config *tracersConfig.TraceConfig) ([]common.Hash, error)
}

// PrivateDebugAPIImpl is implementation of the PrivateDebugAPI interface based on remote Db access
type DebugAPIImpl struct {
	*BaseAPI
	db                kv.TemporalRoDB
	ethBackend        rpchelper.ApiBackend
	forkController    rpchelper.ForkController // optional; set by SetForkController when the in-process Ethereum backend is reachable
	GasCap            uint64
	gethCompatibility bool // Geth-compatible storage iteration order for debug_storageRangeAt
	// witnessCache serves recent legacy-mode debug_executionWitness results from
	// memory, keyed by block hash; nil disables it (only the embedded node wires one).
	witnessCache *witnessResultCache
	// longOps owns the operations that outlive the request asking for them.
	// APIList replaces it with one bound to the node's lifetime.
	longOps    *longop.Registry
	attachWait time.Duration
	txPool     txpoolproto.TxpoolClient
}

// NewPrivateDebugAPI returns PrivateDebugAPIImpl instance
func NewPrivateDebugAPI(base *BaseAPI, db kv.TemporalRoDB, ethBackend rpchelper.ApiBackend, cfg *rpccfg.DebugApiConfig) *DebugAPIImpl {
	return &DebugAPIImpl{
		BaseAPI:           base,
		db:                db,
		ethBackend:        ethBackend,
		GasCap:            cfg.GasCap,
		gethCompatibility: cfg.GethCompatibility,
		longOps:           longop.NewRegistry(context.Background()),
		attachWait:        longOpAttachWait,
	}
}

// SetForkController wires an in-process ForkController for debug_setFork.
// The RPC's ethBackend is a gRPC-style client that can't reach Ethereum's
// SetFork method directly; this hook is the escape hatch that lets the
// same in-process erigon serve the fork RPC.
func (api *DebugAPIImpl) SetForkController(fc rpchelper.ForkController) {
	api.forkController = fc
}

// GetRawBlockAccessList returns the RLP-encoded block access list for a given block (EIP-7928).
func (api *DebugAPIImpl) GetRawBlockAccessList(ctx context.Context, numberOrHash rpc.BlockNumberOrHash) (hexutil.Bytes, error) {
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	data, err := api.blockAccessListBytes(ctx, tx, numberOrHash)
	if errors.Is(err, errBlockAccessListNotFound) {
		return nil, blockAccessListResourceNotFoundError()
	}
	if err != nil {
		return nil, err
	}
	// Stored BALs may reference transaction-scoped mmap memory, so detach before rollback.
	return bytes.Clone(data), nil
}

// longOpAttachWait bounds how long a call that supplied an operation id waits
// before telling the caller to ask again. The operation is unaffected either way.
const longOpAttachWait = 2 * time.Minute

// leaseAttachment turns the caller's declared lease into the terms the
// operation is held under. A lease is what the caller promises to renew, so it
// needs an id to renew it with; without one the caller's connection is the only
// sign of interest there is and nothing can be held past it.
func leaseAttachment(attachWait time.Duration, operationID *string, leaseSeconds *hexutil.Uint64) (longop.Attachment, error) {
	if operationID == nil {
		if leaseSeconds != nil {
			return longop.Attachment{}, errors.New("a lease needs an operation id to renew it with")
		}
		return longop.Attachment{}, nil
	}
	at := longop.Attachment{Wait: attachWait}
	if leaseSeconds != nil {
		at.Lease = time.Duration(leaseSeconds.Uint64()) * time.Second
	}
	return at, nil
}

// SetHead implements debug_setHead. Rewinds the local chain to the specified block number.
//
// The unwind can take far longer than the caller's connection survives, so it
// runs on the node's context rather than the request's: a caller that goes away
// loses its reply, never the unwind. Passing operationID makes the call
// resumable — repeat it with the same id to wait for the same unwind again, and
// see ErrCodeOperationInProgress while it is still going.
//
// leaseSeconds is how long the node holds the unwind without hearing from the
// caller again. Each repeat renews it; a caller that stops asking has the
// unwind dropped rather than run on for nobody.
func (api *DebugAPIImpl) SetHead(ctx context.Context, number hexutil.Uint64, operationID *string, leaseSeconds *hexutil.Uint64) error {
	blockNum := number.Uint64()

	attachment, err := leaseAttachment(api.attachWait, operationID, leaseSeconds)
	if err != nil {
		return err
	}

	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	currentHead, err := rpchelper.GetLatestBlockNumber(api.filters.WithOverlay(tx))
	if err != nil {
		return err
	}
	if blockNum > currentHead {
		return fmt.Errorf("block number %d is in the future: current head is %d", blockNum, currentHead)
	}

	// No checkPruneHistory gate here: the backend's SetHead routes deep
	// unwinds through the mode-B path, which sources the walked history
	// from preverified files on demand (Provider.Unwind's
	// ensureHistoryForUnwindWalk) — MDBX-pruned range is not a
	// showstopper. WS-window and gap-past-snapshot-tip constraints are
	// enforced downstream in execmodule.setHead.

	tx.Rollback() // release read tx before the backend opens write tx

	unwind := func(opCtx context.Context) error {
		_, err := api.ethBackend.SetHead(opCtx, &remoteproto.SetHeadRequest{BlockNumber: blockNum})
		return err
	}
	if operationID == nil {
		return api.longOps.Await(ctx, "", fmt.Sprintf("setHead to %d", blockNum), attachment, unwind)
	}
	return api.longOps.Await(ctx, *operationID, fmt.Sprintf("setHead to %d", blockNum), attachment, unwind)
}

// SetFork implements debug_setFork. Transitions this node onto a
// different chain (parent → fork or fork → parent) by unwinding to
// the CutBlock and returning RestartRequired=true. Requires the
// in-process backend to implement rpchelper.ForkController;
// unavailable via standalone rpcdaemon.
//
// authorityUCAN is the caller's proof of authority — a base64-encoded
// CBOR UCAN carrying fork:transition:<chainName>. See
// rpchelper.ForkController.
func (api *DebugAPIImpl) SetFork(ctx context.Context, chainName string, authorityUCAN string, operationID *string, leaseSeconds *hexutil.Uint64) (*rpchelper.SetForkResult, error) {
	attachment, err := leaseAttachment(api.attachWait, operationID, leaseSeconds)
	if err != nil {
		return nil, err
	}

	fc := api.forkController
	if fc == nil {
		backendFC, ok := api.ethBackend.(rpchelper.ForkController)
		if !ok {
			return nil, errors.New("debug_setFork is not available in this deployment (requires in-process erigon backend)")
		}
		fc = backendFC
	}

	transition := func(opCtx context.Context) (*rpchelper.SetForkResult, error) {
		return fc.SetFork(opCtx, chainName, authorityUCAN)
	}
	op := fmt.Sprintf("setFork to %s", chainName)
	if operationID == nil {
		return longop.AwaitValue(api.longOps, ctx, "", op, attachment, transition)
	}
	return longop.AwaitValue(api.longOps, ctx, *operationID, op, attachment, transition)
}

// StorageRangeAt implements debug_storageRangeAt. Returns information about a range of storage locations (if any) for the given address.
func (api *DebugAPIImpl) StorageRangeAt(ctx context.Context, blockHash common.Hash, txIndex uint64, contractAddress common.Address, keyStart hexutil.Bytes, maxResult int) (_ StorageRangeResult, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return StorageRangeResult{}, err
	}
	defer tx.Rollback()

	return readWithStableTxView(ctx, tx, func() (StorageRangeResult, error) {
		return api.storageRangeAt(ctx, tx, blockHash, txIndex, contractAddress, keyStart, maxResult)
	})
}

// Remote cursor operations can renew the database view even on Close.
// ViewID is always checked; history generation is also checked when the backend
// provides it, because file retirement need not change MDBX's ViewID.
// The callback must be safe to repeat and must close its cursors before returning.
// Results and errors from reads that cross either change are discarded.
func readWithStableTxView[T any](ctx context.Context, tx kv.TemporalTx, read func() (T, error)) (T, error) {
	for range 3 {
		if err := ctx.Err(); err != nil {
			var zero T
			return zero, err
		}
		view := currentTxView(tx)
		result, err := read()
		if currentTxView(tx) == view {
			return result, err
		}
	}
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return zero, errors.New("database view changed repeatedly during read; retry the request")
}

func (api *DebugAPIImpl) storageRangeAt(ctx context.Context, tx kv.TemporalTx, blockHash common.Hash, txIndex uint64, contractAddress common.Address, keyStart hexutil.Bytes, maxResult int) (StorageRangeResult, error) {
	if maxResult < 0 {
		maxResult = 0
	}

	blockNrOrHash := rpc.BlockNumberOrHashWithHash(blockHash, true)
	blockNumber, err := api.resolveCommittedBlockNumber(ctx, tx, blockNrOrHash)
	if err != nil {
		if errors.As(err, &rpc.BlockNotFoundErr{}) {
			return StorageRangeResult{}, nil
		}
		return StorageRangeResult{}, err
	}
	if err := rpchelper.CheckBlockExecuted(tx, blockNumber); err != nil {
		return StorageRangeResult{}, err
	}
	minTxNum, _, err := checkTxIndexInBlock(ctx, api.BaseAPI, tx, blockNumber, txIndex)
	if err != nil {
		return StorageRangeResult{}, err
	}

	err = api.BaseAPI.checkPruneTransactionHistoryAtIndex(ctx, tx, blockNumber, txIndex)
	if err != nil {
		return StorageRangeResult{}, err
	}

	fromTxNum := minTxNum + txIndex + 1 //+1 for system txn in the beginning of block
	return storageRangeAt(tx, contractAddress, keyStart, fromTxNum, maxResult, api.gethCompatibility)
}

// AccountRange implements debug_accountRange. Returns a paginated list of all accounts present in the state at the given block.
// To ensure compatibility, we've temporarily added support for the start parameter in two formats:
// - string (e.g., "0x..."), which is used by Geth and other APIs (i.e debug_storageRangeAt).
// - []byte, which was used in Erigon.
// Deprecation of []byte format: The []byte format is now deprecated and will be removed in a future release.
//
// The incompletes parameter is accepted but ignored: Erigon always returns complete accounts.
//
// Note: Geth returns all accounts at the given block starting from `start`, where `start` is a
// keccak256(address) hash. Geth can seek directly to that position in the Merkle Patricia Trie
// since the trie is natively indexed by keccak256. In Erigon, accounts are stored by raw address
// (flat storage), so to match Geth's behaviour we would need to compute keccak256 for every account
// in order to find the one matching `start` — which is too expensive for production use.
// As a result, Erigon treats `start` as a raw address (20 bytes) or address prefix (1–19 bytes).
func (api *DebugAPIImpl) AccountRange(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, start any, maxResults int, excludeCode, excludeStorage bool, optional_incompletes *bool) (_ state.IteratorDump, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	var startBytes []byte

	switch v := start.(type) {
	case string:
		var err error
		startBytes, err = hexutil.Decode(v)
		if err != nil {
			return state.IteratorDump{}, fmt.Errorf("invalid hex string for start parameter: %w", err)
		}

	case []byte:
		startBytes = v

	case []any:
		for _, val := range v {
			b, ok := val.(float64)
			if !ok {
				return state.IteratorDump{}, fmt.Errorf("invalid byte value in array: %T", val)
			}
			// byte(b) would wrap 339 to 0x53 and truncate 83.5 to 0x53
			if float64(byte(b)) != b {
				return state.IteratorDump{}, fmt.Errorf("invalid byte value in array: %v", b)
			}
			startBytes = append(startBytes, byte(b))
		}
	default:
		return state.IteratorDump{}, fmt.Errorf("invalid type for start parameter: %T", v)
	}

	switch {
	case len(startBytes) == 0:
		return state.IteratorDump{}, fmt.Errorf("empty start key is not supported: pass a 20-byte address or an address prefix (1–19 bytes)")
	case len(startBytes) == length.Hash:
		return state.IteratorDump{}, fmt.Errorf("32-byte start key is not supported: Geth treats this as a keccak256 address hash; Erigon iterates by raw address — pass a 20-byte address or an address prefix (1–19 bytes)")
	case len(startBytes) > length.Addr:
		return state.IteratorDump{}, fmt.Errorf("start key must be at most 20 bytes; got %d", len(startBytes))
	}

	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return state.IteratorDump{}, err
	}
	defer tx.Rollback()

	if number, ok := blockNrOrHash.Number(); ok {
		switch number {
		case rpc.PendingBlockNumber:
			return state.IteratorDump{}, errors.New("accountRange for pending block not supported")
		case rpc.LatestBlockNumber:
			blockNrOrHash = rpc.BlockNumberOrHashWithNumber(rpc.LatestExecutedBlockNumber)
		}
	}
	blockNumber, _, _, err := rpchelper.ResolveExecutedBlock(ctx, true, blockNrOrHash, tx, api._blockReader)
	if err != nil {
		return state.IteratorDump{}, err
	}

	err = api.BaseAPI.checkPruneState(ctx, tx, blockNumber)
	if err != nil {
		return state.IteratorDump{}, err
	}

	// Determine how many results we will dump
	if excludeStorage {
		// Plain addresses
		if maxResults > AccountRangeMaxResults || maxResults <= 0 {
			maxResults = AccountRangeMaxResults
		}
	} else {
		// With storage
		if maxResults > AccountRangeMaxResultsWithStorage || maxResults <= 0 {
			maxResults = AccountRangeMaxResultsWithStorage
		}
	}

	var startAddr common.Address
	copy(startAddr[:], startBytes)
	dumper := state.NewDumper(tx, api._blockReader.TxnumReader(), blockNumber)
	res, err := dumper.IteratorDump(excludeCode, excludeStorage, startAddr, maxResults)
	if err != nil {
		return state.IteratorDump{}, err
	}

	header, err := api._blockReader.HeaderByNumber(ctx, tx, blockNumber)
	if err != nil {
		return state.IteratorDump{}, err
	}
	if header != nil {
		res.Root = fmt.Sprintf("%x", header.Root)
	}

	return res, nil
}

// GetModifiedAccountsByNumber implements debug_getModifiedAccountsByNumber.
//
// Geth semantics:
//   - single param N:     returns accounts modified in block N
//     (equivalent to comparing state root of N-1 vs N)
//   - two params (S, E]:  returns accounts modified in blocks S+1 … E
//     (equivalent to comparing state root of S vs E)
func (api *DebugAPIImpl) GetModifiedAccountsByNumber(ctx context.Context, startNumber rpc.BlockNumber, endNumber *rpc.BlockNumber) (_ []common.Address, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	latestBlock, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return nil, err
	}

	startNum, _, _, err := rpchelper.GetBlockNumber(ctx, rpc.BlockNumberOrHashWithNumber(startNumber), tx, api._blockReader)
	if err != nil {
		return nil, err
	}
	if startNum > latestBlock {
		return nil, fmt.Errorf("start block (%d) is later than the latest block (%d)", startNum, latestBlock)
	}

	if endNumber == nil {
		// Single param: cover exactly block startNum.
		if err := api.BaseAPI.checkPruneHistory(ctx, tx, startNum); err != nil {
			return nil, err
		}
		startTxNum, err := api._txNumReader.Min(ctx, tx, startNum)
		if err != nil {
			return nil, err
		}
		endTxNum, err := api._txNumReader.Max(ctx, tx, startNum)
		if err != nil {
			return nil, err
		}
		return getModifiedAccounts(tx, startTxNum, endTxNum+1)
	}

	// Two params: Geth compares state at startNum vs endNum → blocks (startNum, endNum].
	endNum, _, _, err := rpchelper.GetBlockNumber(ctx, rpc.BlockNumberOrHashWithNumber(*endNumber), tx, api._blockReader)
	if err != nil {
		return nil, err
	}
	if endNum > latestBlock {
		return nil, fmt.Errorf("end block (%d) is later than the latest block (%d)", endNum, latestBlock)
	}
	if startNum >= endNum {
		return nil, fmt.Errorf("start block (%d) must be less than end block (%d)", startNum, endNum)
	}

	// Checking startNum+1 is sufficient under sequential-pruning semantics: if block N is
	// available, all blocks > N are too. If pruning semantics ever change this would need
	// to also check endNum.
	if err := api.BaseAPI.checkPruneHistory(ctx, tx, startNum+1); err != nil {
		return nil, err
	}

	// startNum is the exclusive lower bound: first txNum is Max(startNum)+1.
	startTxNum, err := api._txNumReader.Max(ctx, tx, startNum)
	if err != nil {
		return nil, err
	}
	startTxNum++ // exclusive: first txNum belonging to startNum+1
	endTxNum, err := api._txNumReader.Max(ctx, tx, endNum)
	if err != nil {
		return nil, err
	}
	return getModifiedAccounts(tx, startTxNum, endTxNum+1)
}

// getModifiedAccounts returns addresses modified in [startTxNum, endTxNum).
//
// Erigon splits state across AccountsDomain (balance/nonce/code) and
// StorageDomain (slots), so a contract that only writes storage produces
// no AccountsDomain history. We union both passes to match geth's
// trie-diff output. Filters drop touched-but-unchanged precompiles
// (preVal == postVal) and SELFDESTRUCTed accounts (postVal empty); slot
// entries from destroyed accounts are dropped via deletedAddrs.
func getModifiedAccounts(tx kv.TemporalTx, startTxNum, endTxNum uint64) ([]common.Address, error) {
	saw := make(map[common.Address]struct{})
	var result []common.Address

	const addrLen = len(common.Address{})
	addAddr := func(k []byte) {
		addr := common.BytesToAddress(k[:addrLen])
		if _, ok := saw[addr]; !ok {
			saw[addr] = struct{}{}
			result = append(result, addr)
		}
	}

	// Pass 1 – AccountsDomain.
	// HistoryRange returns one entry per unique key: (key, value_before_first_change_in_range).
	// Because the first change's pre-value equals the state at startTxNum-1 (no intervening
	// change), this IS the pre-range value. GetAsOf(key, endTxNum) gives the post-range value.
	// Comparing the two detects net changes regardless of intermediate modifications.
	//   • preVal == postVal  → no net change (e.g. precompile touched but not modified): skip.
	//   • len(postVal) == 0  → account deleted (SELFDESTRUCT / EIP-161): record in deletedAddrs.
	// Geth compares two state roots by trie walk, so deleted accounts never appear in its output.
	deletedAddrs := make(map[common.Address]struct{})
	accIt, err := tx.HistoryRange(kv.AccountsDomain, int(startTxNum), int(endTxNum), order.Asc, kv.Unlim)
	if err != nil {
		return nil, err
	}
	defer accIt.Close()
	for accIt.HasNext() {
		k, preVal, err := accIt.Next()
		if err != nil {
			return nil, err
		}
		// ok==false (key not found at endTxNum) yields postVal==nil, so len(postVal)==0.
		// That correctly maps to "deleted" — a key absent from the end state was removed.
		postVal, _, err := tx.GetAsOf(kv.AccountsDomain, k, endTxNum)
		if err != nil {
			return nil, err
		}
		if bytes.Equal(preVal, postVal) {
			continue // no net change
		}
		if len(postVal) == 0 {
			deletedAddrs[common.BytesToAddress(k[:addrLen])] = struct{}{}
			continue // deleted: Geth excludes these
		}
		addAddr(k)
	}

	// Pass 2 – StorageDomain (key = address 20B + slot 32B).
	// In Geth, every storage write changes storageRoot in the account record, so storage-only
	// modified contracts appear automatically in the trie diff. In Erigon's flat model we must
	// check StorageDomain separately.
	//
	// Filters (in cheapest-first order to minimise GetAsOf calls):
	//   1. Already in result → skip immediately (no I/O).
	//   2. In deletedAddrs  → skip immediately (no I/O).
	//   3. GetAsOf(Storage) to detect net no-change slots (the only remaining I/O per slot).
	//
	// We do NOT need GetAsOf(Account) here: a destroyed account cannot execute code, so it
	// cannot produce storage history entries. The only exception — CREATE2 re-deployment at
	// the same address — causes an AccountsDomain entry (code hash changes) and thus the
	// address would already be in `saw` (filter 1).
	storIt, err := tx.HistoryRange(kv.StorageDomain, int(startTxNum), int(endTxNum), order.Asc, kv.Unlim)
	if err != nil {
		return nil, err
	}
	defer storIt.Close()
	for storIt.HasNext() {
		k, preVal, err := storIt.Next()
		if err != nil {
			return nil, err
		}
		if len(k) < addrLen {
			continue
		}
		addr := common.BytesToAddress(k[:addrLen])
		if _, ok := saw[addr]; ok {
			continue // already in result
		}
		if _, ok := deletedAddrs[addr]; ok {
			continue // account deleted within range
		}
		postVal, _, err := tx.GetAsOf(kv.StorageDomain, k, endTxNum)
		if err != nil {
			return nil, err
		}
		if bytes.Equal(preVal, postVal) {
			continue // no net change for this slot
		}
		addAddr(k)
	}

	return result, nil
}

// GetModifiedAccountsByHash implements debug_getModifiedAccountsByHash.
// Same Geth semantics as GetModifiedAccountsByNumber: single hash = block N,
// two hashes = accounts modified in (startHash, endHash].
func (api *DebugAPIImpl) GetModifiedAccountsByHash(ctx context.Context, startHash common.Hash, endHash *common.Hash) (_ []common.Address, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	latestBlock, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return nil, err
	}

	startNum, _, _, err := rpchelper.GetCanonicalBlockNumber(ctx, rpc.BlockNumberOrHashWithHash(startHash, true), tx, api._blockReader)
	if err != nil {
		return nil, fmt.Errorf("start block: %w", err)
	}
	if startNum > latestBlock {
		return nil, fmt.Errorf("start block (%d) is later than the latest block (%d)", startNum, latestBlock)
	}

	if endHash == nil {
		// Single param: cover exactly block startNum.
		if err := api.BaseAPI.checkPruneHistory(ctx, tx, startNum); err != nil {
			return nil, err
		}
		startTxNum, err := api._txNumReader.Min(ctx, tx, startNum)
		if err != nil {
			return nil, err
		}
		endTxNum, err := api._txNumReader.Max(ctx, tx, startNum)
		if err != nil {
			return nil, err
		}
		return getModifiedAccounts(tx, startTxNum, endTxNum+1)
	}

	// Two params: Geth compares state at startNum vs endNum → blocks (startNum, endNum].
	endNum, _, _, err := rpchelper.GetCanonicalBlockNumber(ctx, rpc.BlockNumberOrHashWithHash(*endHash, true), tx, api._blockReader)
	if err != nil {
		return nil, fmt.Errorf("end block: %w", err)
	}
	if endNum > latestBlock {
		return nil, fmt.Errorf("end block (%d) is later than the latest block (%d)", endNum, latestBlock)
	}
	if startNum >= endNum {
		return nil, fmt.Errorf("start block (%d) must be less than end block (%d)", startNum, endNum)
	}

	// Checking startNum+1 is sufficient under sequential-pruning semantics: if block N is
	// available, all blocks > N are too. If pruning semantics ever change this would need
	// to also check endNum.
	if err := api.BaseAPI.checkPruneHistory(ctx, tx, startNum+1); err != nil {
		return nil, err
	}

	startTxNum, err := api._txNumReader.Max(ctx, tx, startNum)
	if err != nil {
		return nil, err
	}
	startTxNum++ // exclusive: first txNum belonging to startNum+1
	endTxNum, err := api._txNumReader.Max(ctx, tx, endNum)
	if err != nil {
		return nil, err
	}
	return getModifiedAccounts(tx, startTxNum, endTxNum+1)
}

func (api *DebugAPIImpl) AccountAt(ctx context.Context, blockHash common.Hash, txIndex uint64, address common.Address) (_ *AccountResult, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	return readWithStableTxView(ctx, tx, func() (*AccountResult, error) {
		return api.accountAt(ctx, tx, blockHash, txIndex, address)
	})
}

func (api *DebugAPIImpl) accountAt(ctx context.Context, tx kv.TemporalTx, blockHash common.Hash, txIndex uint64, address common.Address) (*AccountResult, error) {
	// The requested hash and the indexed state must belong to the same canonical view.
	blockNumber, known, canonical, err := rpchelper.CanonicalBlockNumberByHash(ctx, blockHash, tx, api.viewReader())
	if err != nil {
		return nil, err
	}
	if !known {
		return nil, nil // not error, see https://github.com/erigontech/erigon/issues/1645
	}
	if !canonical {
		return nil, errors.New("block hash is not canonical")
	}
	if err := rpchelper.CheckBlockExecuted(tx, blockNumber); err != nil {
		return nil, err
	}
	minTxNum, _, err := checkTxIndexInBlock(ctx, api.BaseAPI, tx, blockNumber, txIndex)
	if err != nil {
		return nil, err
	}

	err = api.BaseAPI.checkPruneTransactionHistoryAtIndex(ctx, tx, blockNumber, txIndex)
	if err != nil {
		return nil, err
	}

	asOfTxNum := minTxNum + txIndex + 1
	v, ok, err := tx.GetAsOf(kv.AccountsDomain, address[:], asOfTxNum)
	if err != nil {
		return nil, err
	}
	if !ok || len(v) == 0 {
		return &AccountResult{}, nil
	}

	var a accounts.Account
	if err := accounts.DeserialiseV3(&a, v); err != nil {
		return nil, err
	}
	result := &AccountResult{}
	result.Balance = hexutil.U256(a.Balance)
	result.Nonce = hexutil.Uint64(a.Nonce)
	result.CodeHash = a.CodeHash.Value()

	code, _, err := tx.GetAsOf(kv.CodeDomain, address[:], asOfTxNum)
	if err != nil {
		return nil, err
	}
	// The code may reference transaction-scoped mmap memory, so detach before rollback.
	result.Code = bytes.Clone(code)
	return result, nil
}

type AccountResult struct {
	Balance  hexutil.U256   `json:"balance"`
	Nonce    hexutil.Uint64 `json:"nonce"`
	Code     hexutil.Bytes  `json:"code"`
	CodeHash common.Hash    `json:"codeHash"`
}

// AccountInfoAt returns the account after the indexed transaction. AccountAt reads its pre-state.
func (api *DebugAPIImpl) AccountInfoAt(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, txIndex rpc.DecimalOrHex, address common.Address) (_ *AccountInfo, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if err := requireBlockSelector(blockNrOrHash); err != nil {
		return nil, err
	}
	if err := rejectPendingState(blockNrOrHash); err != nil {
		return nil, err
	}
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	return readWithStableTxView(ctx, tx, func() (*AccountInfo, error) {
		blockNum, _, _, err := rpchelper.ResolveExecutedBlock(ctx, true, blockNrOrHash, tx, api.viewReader())
		if err != nil {
			return nil, err
		}
		minTxNum, maxTxNum, ok, err := api.readBlockTxNumBounds(ctx, tx, blockNum)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("%w: transaction bounds are unavailable for block %d", state.ErrPruned, blockNum)
		}
		// The bounds are the initial and final system transactions. Only user transactions have an index.
		if uint64(txIndex) >= maxTxNum-minTxNum-1 {
			return nil, &rpc.InvalidParamsError{Message: fmt.Sprintf("transaction index %d out of range for block %d", txIndex, blockNum)}
		}
		nextIndex := uint64(txIndex) + 1
		if err := api.checkPruneTransactionHistoryAtIndex(ctx, tx, blockNum, nextIndex); err != nil {
			return nil, err
		}
		return readAccountInfo(state.NewHistoryReaderV3(tx, minTxNum+1+nextIndex), address)
	})
}

// GetRawHeader implements debug_getRawHeader and returns an RLP-encoded header for a block number or hash.
func (api *DebugAPIImpl) GetRawHeader(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) (hexutil.Bytes, error) {
	if blockNrOrHash.IsPending() {
		if api.pendingBlock() != nil {
			return nil, nil
		}
	}
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	n, h, _, err := rpchelper.GetBlockNumber(ctx, blockNrOrHash, tx, api._blockReader)
	if err != nil {
		if errors.As(err, &rpc.BlockNotFoundErr{}) {
			return nil, nil // waiting for spec: not error, see Geth and https://github.com/erigontech/erigon/issues/1645
		}
		return nil, err
	}
	header, err := api._blockReader.Header(ctx, tx, h, n)
	if err != nil {
		return nil, err
	}
	if header == nil {
		return nil, nil
	}
	return rlp.EncodeToBytes(header)
}

// Implements debug_getRawBlock - Returns an RLP-encoded block
func (api *DebugAPIImpl) GetRawBlock(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) (_ hexutil.Bytes, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if blockNrOrHash.IsPending() {
		if api.pendingBlock() != nil {
			return nil, nil
		}
	}
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	n, h, _, err := rpchelper.GetBlockNumber(ctx, blockNrOrHash, tx, api._blockReader)
	if err != nil {
		if errors.As(err, &rpc.BlockNotFoundErr{}) {
			return nil, nil // waiting for spec: not error, see Geth and https://github.com/erigontech/erigon/issues/1645
		}
		return nil, err
	}

	err = api.BaseAPI.checkPruneBlocks(ctx, tx, n)
	if err != nil {
		return nil, err
	}

	block, err := api.blockWithSenders(ctx, tx, h, n)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return rlp.EncodeToBytes(block)
}

// GetRawReceipts implements debug_getRawReceipts - retrieves and returns an array of EIP-2718 binary-encoded receipts of a single block
func (api *DebugAPIImpl) GetRawReceipts(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) (_ []hexutil.Bytes, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if blockNrOrHash.IsPending() {
		if api.pendingBlock() != nil {
			return nil, nil
		}
	}
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockNum, blockHash, _, err := rpchelper.GetBlockNumber(ctx, blockNrOrHash, tx, api._blockReader)
	if err != nil {
		if errors.As(err, &rpc.BlockNotFoundErr{}) {
			return nil, nil // waiting for spec: not error, see Geth and https://github.com/erigontech/erigon/issues/1645
		}
		return nil, err
	}

	err = api.BaseAPI.checkBlockReceiptsAvailable(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}

	block, err := api.blockWithSenders(ctx, tx, blockHash, blockNum)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	receipts, err := api.getReceipts(ctx, tx, block)
	if err != nil {
		return nil, err
	}

	result := make([]hexutil.Bytes, len(receipts))
	for i, receipt := range receipts {
		b, err := receipt.MarshalBinary()
		if err != nil {
			return nil, err
		}
		result[i] = b
	}
	return result, nil
}

// GetBadBlocks implements debug_getBadBlocks - Returns an array of recent bad blocks that the client has seen on the network
func (api *DebugAPIImpl) GetBadBlocks(ctx context.Context) ([]map[string]any, error) {
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blocks, err := rawdb.GetLatestBadBlocks(tx)
	if err != nil || len(blocks) == 0 {
		// Return empty array if no bad blocks found to align with other clients and spec
		return []map[string]any{}, err
	}

	results := make([]map[string]any, 0, len(blocks))
	for _, block := range blocks {
		response, err := api.marshalBlock(ctx, tx, block, true, false)
		if err != nil {
			return nil, err
		}
		var blockRlp string
		if rlpBytes, err := rlp.EncodeToBytes(block); err != nil {
			blockRlp = err.Error() // hack
		} else {
			blockRlp = fmt.Sprintf("%#x", rlpBytes)
		}

		results = append(results, map[string]any{
			"hash":  block.Hash(),
			"block": response,
			"rlp":   blockRlp,
		})
	}

	return results, nil
}

// GetRawTransaction implements debug_getRawTransaction - Returns an array of EIP-2718 binary-encoded transactions
func (api *DebugAPIImpl) GetRawTransaction(ctx context.Context, txnHash common.Hash) (_ hexutil.Bytes, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	blockNum, txNum, ok, err := api.txnLookup(ctx, tx, txnHash)
	if err != nil {
		return nil, err
	}

	if !ok {
		return poolRawTransaction(ctx, api.txPool, txnHash)
	}

	err = api.BaseAPI.checkPruneBlocks(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}

	txnIndex, err := api.txnIndexInBlock(ctx, tx, blockNum, txNum)
	if err != nil {
		return nil, err
	}

	txn, ok, err := api._txnReader.TxnByIdxInBlock(ctx, tx, blockNum, txnIndex)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}

	var buf bytes.Buffer
	err = txn.MarshalBinary(&buf)
	return buf.Bytes(), err
}

// GetRawTransactions implements debug_getRawTransactions - returns the EIP-2718 binary-encoded transactions of a block
func (api *DebugAPIImpl) GetRawTransactions(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) (_ []hexutil.Bytes, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if blockNrOrHash.IsPending() {
		if api.pendingBlock() != nil {
			return nil, nil
		}
	}
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	n, h, _, err := rpchelper.GetBlockNumber(ctx, blockNrOrHash, tx, api._blockReader)
	if err != nil {
		if errors.As(err, &rpc.BlockNotFoundErr{}) {
			return nil, nil
		}
		return nil, err
	}

	err = api.BaseAPI.checkPruneBlocks(ctx, tx, n)
	if err != nil {
		return nil, err
	}

	block, err := api.blockWithSenders(ctx, tx, h, n)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	txs := block.Transactions()
	result := make([]hexutil.Bytes, len(txs))
	var buf bytes.Buffer
	for i, txn := range txs {
		buf.Reset()
		if err := txn.MarshalBinary(&buf); err != nil {
			return nil, err
		}
		result[i] = bytes.Clone(buf.Bytes())
	}
	return result, nil
}

// poolRawTransaction returns the encoded pool transaction with this hash, or nil
// when it is not in the pool. A disabled or unreachable pool holds no transactions.
func poolRawTransaction(ctx context.Context, txPool txpoolproto.TxpoolClient, txnHash common.Hash) (hexutil.Bytes, error) {
	if txPool == nil {
		return nil, nil
	}
	reply, err := txPool.Transactions(ctx, &txpoolproto.TransactionsRequest{Hashes: []*typesproto.H256{gointerfaces.ConvertHashToH256(txnHash)}})
	if err != nil {
		if grpcutil.ErrIs(err, txpool.ErrPoolDisabled) || status.Code(err) == codes.Unavailable {
			return nil, nil
		}
		return nil, err
	}
	if len(reply.RlpTxs) == 0 || len(reply.RlpTxs[0]) == 0 {
		return nil, nil
	}
	return reply.RlpTxs[0], nil
}

// MemStats returns detailed runtime memory statistics.
func (api *DebugAPIImpl) MemStats() *runtime.MemStats {
	s := new(runtime.MemStats)
	runtime.ReadMemStats(s) //nolint:forbidigo // The debug RPC returns the full runtime snapshot.
	return s
}

// GcStats returns GC statistics.
func (api *DebugAPIImpl) GcStats() *debug.GCStats {
	s := new(debug.GCStats)
	debug.ReadGCStats(s)
	return s
}

// FreeOSMemory forces a garbage collection.
func (api *DebugAPIImpl) FreeOSMemory() {
	debug.FreeOSMemory()
}

// SetGCPercent sets the garbage collection target percentage. It returns the previous
// setting. A negative value disables GC.
func (api *DebugAPIImpl) SetGCPercent(v int) int {
	return debug.SetGCPercent(v)
}

// SetMemoryLimit sets the GOMEMLIMIT for the process. It returns the previous limit.
// Note:
//
//   - The input limit is provided as bytes. A negative input does not adjust the limit
//
//   - A zero limit or a limit that's lower than the amount of memory used by the Go
//     runtime may cause the garbage collector to run nearly continuously. However,
//     the application may still make progress.
//
//   - Setting the limit too low will cause Geth to become unresponsive.
//
//   - Geth also allocates memory off-heap, particularly for fastCache and Pebble,
//     which can be non-trivial (a few gigabytes by default).
func (api *DebugAPIImpl) SetMemoryLimit(limit int64) int64 {
	log.Info("Setting memory limit", "size", common.StorageSize(limit))
	return debug.SetMemoryLimit(limit)
}

// IntermediateRoots implements debug_intermediateRoots: the state root after each transaction of a
// canonical block. Every root includes the block's initial system call. The trace config is
// accepted for compatibility and ignored.
func (api *DebugAPIImpl) IntermediateRoots(ctx context.Context, hash common.Hash, _ *tracersConfig.TraceConfig) (_ []common.Hash, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	view := currentTxView(tx)

	blockNum, _, _, err := rpchelper.ResolveExecutedBlock(ctx, true, rpc.BlockNumberOrHashWithHash(hash, true), tx, api.viewReader())
	if err != nil {
		return nil, err
	}
	if blockNum == 0 {
		return nil, errors.New("genesis is not traceable")
	}
	commitmentHistory, err := api.commitmentHistoryEnabled(tx)
	if err != nil {
		return nil, err
	}
	if !commitmentHistory {
		return nil, fmt.Errorf("%w: debug_intermediateRoots requires commitment history, which this node does not keep: sync the node with --prune.include-commitment-history", state.ErrPruned)
	}
	if err := api.checkPruneBlocks(ctx, tx, blockNum); err != nil {
		return nil, err
	}
	if err := api.checkPruneHistory(ctx, tx, blockNum); err != nil {
		return nil, err
	}
	minTxNum, maxTxNum, ok, err := api.readBlockTxNumBounds(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: transaction bounds are unavailable for block %d", state.ErrPruned, blockNum)
	}
	commitmentStart, err := tx.Debug().HistoryStartFrom(kv.CommitmentDomain)
	if err != nil {
		return nil, err
	}
	if minTxNum < commitmentStart {
		return nil, fmt.Errorf("%w: commitment history starts at txNum %d, block %d starts at %d", state.ErrPruned, commitmentStart, blockNum, minTxNum)
	}

	block, err := api.blockWithSenders(ctx, tx, hash, blockNum)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, fmt.Errorf("block %d not found", blockNum)
	}
	if txCount := maxTxNum - minTxNum - 1; txCount != uint64(len(block.Transactions())) {
		return nil, fmt.Errorf("block %d has %d transactions, its txNum bounds hold %d", blockNum, len(block.Transactions()), txCount)
	}
	if len(block.Transactions()) == 0 {
		if err := api.requireCanonicalInView(ctx, tx, view, blockNum, hash); err != nil {
			return nil, err
		}
		return []common.Hash{}, nil
	}
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}
	engine := api.engine()
	header := block.HeaderNoCopy()
	ts, blockCtx, reader, chainRules, signer, err := transactions.ComputeBlockContext(ctx, engine, header, chainConfig, api.viewReader(), nil, api._txNumReader, tx, -1)
	if err != nil {
		return nil, err
	}
	defer ts.Close()
	// Each phase runs in its own state over the block's shared store, where FinalizeCallTxTo publishes its writes.
	bs := ts.BlockState()

	domains, err := newSnapshotCommitmentDomains(ctx, tx, log.Root())
	if err != nil {
		return nil, err
	}
	defer domains.Close()
	// History keeps the block-start trie until the block's last txNum, so each root folds only
	// the keys its transaction wrote into the branches the previous folds wrote in memory.
	sdCtx := domains.GetCommitmentContext()
	sdCtx.SetStateReader(newHistoryCommitmentOnlyReader(tx, domains, minTxNum, minTxNum))
	latestTxNum, seekBlockNum, err := domains.SeekCommitment(ctx, tx)
	if err != nil {
		return nil, err
	}
	if seekBlockNum != blockNum-1 {
		return nil, fmt.Errorf("%w: commitment trie for block %d is at block %d", state.ErrPruned, blockNum-1, seekBlockNum)
	}
	if err := api.requireCanonicalInView(ctx, tx, view, blockNum, hash); err != nil {
		return nil, err
	}

	ctx, storeEVM, stopEVMTimeout := setupEVMTimeout(ctx, api.evmCallTimeout)
	defer stopEVMTimeout()
	// The timeout also stops a fold, which then fails with the context's error: report it as a timed-out replay.
	defer func() {
		if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			err = fmt.Errorf("execution aborted (timeout = %v)", api.evmCallTimeout)
		}
	}()
	// The copy rebuilds its epochs within the timeout.
	fullEngine, ok := api.engineForReplay(ctx, tx, chainConfig).(rules.Engine)
	if !ok {
		return nil, errors.New("engine does not support full rules.Engine interface")
	}
	// The block is replayed only to learn which keys each transaction wrote; their values are
	// read from history. The first root also folds the block's initial system call.
	written := writtenKeys{keys: map[string]struct{}{}}
	if err := func() error {
		start := state.AcquireExec(reader, bs, blockNum, -1)
		defer state.ReleasePooled(start)
		if err := protocol.InitializeBlockExecution(fullEngine, consensuschain.NewReader(chainConfig, tx, api._blockReader, log.Root()), header, chainConfig, start, log.Root(), nil); err != nil {
			return err
		}
		return ethapi.FinalizeCallTxTo(start, chainRules, &written)
	}(); err != nil {
		return nil, err
	}
	roots := make([]common.Hash, 0, len(block.Transactions()))
	for i, txn := range block.Transactions() {
		msg, err := txn.AsMessage(*signer, header.BaseFee, chainRules)
		if err != nil {
			return nil, err
		}
		if err := func() error {
			cur := state.AcquireExec(reader, bs, blockNum, i)
			defer state.ReleasePooled(cur)
			evm := vm.NewEVM(blockCtx, protocol.NewEVMTxContext(msg), cur, chainConfig, vm.Config{})
			storeEVM(evm)
			gp := new(protocol.GasPool).AddGas(header.GasLimit).AddBlobGas(chainConfig.GetMaxBlobGasPerBlock(header.Time))
			if _, err := protocol.ApplyMessage(evm, msg, gp, true /* refunds */, false /* gasBailout */, engine); err != nil {
				return err
			}
			if evm.Cancelled() {
				return ctx.Err()
			}
			return ethapi.FinalizeCallTxTo(cur, chainRules, &written)
		}(); err != nil {
			return nil, err
		}
		txNum := minTxNum + 1 + uint64(i)
		sdCtx.SetStateReader(newHistoryCommitmentOnlyReader(tx, domains, minTxNum, txNum+1))
		for _, addr := range written.created {
			// The executor clears the old storage of a created contract; fold those slots as well. Deleting an
			// account deletes its storage, so an address without an account before the transaction has none.
			acc, _, err := tx.GetAsOf(kv.AccountsDomain, addr[:], txNum)
			if err == nil && len(acc) > 0 {
				err = visitStorageSlotsAsOf(ctx, tx, addr[:], txNum, func(k []byte) bool {
					written.keys[string(k)] = struct{}{}
					return true
				})
			}
			if err != nil {
				return nil, err
			}
		}
		for k := range written.keys {
			if err := sdCtx.TouchKeyFromState(tx, []byte(k)); err != nil {
				return nil, err
			}
		}
		clear(written.keys)
		written.created = written.created[:0]
		root, err := domains.ComputeCommitment(ctx, tx, false, blockNum, latestTxNum, "intermediateRoots", nil)
		if err != nil {
			return nil, err
		}
		roots = append(roots, common.BytesToHash(root))
	}
	return roots, nil
}

// writtenKeys records the account and storage keys a replayed transaction writes, and the contracts it creates, whose
// old storage the executor clears. Every written account ends in UpdateAccountData or DeleteAccount, so code adds no
// key, and the trie drops a deleted account's storage with it.
type writtenKeys struct {
	state.NoopWriter
	keys    map[string]struct{}
	created []common.Address
}

func (w *writtenKeys) UpdateAccountData(address accounts.Address, _, _ *accounts.Account) error {
	addr := address.Value()
	w.keys[string(addr[:])] = struct{}{}
	return nil
}

func (w *writtenKeys) DeleteAccount(address accounts.Address, _ *accounts.Account) error {
	return w.UpdateAccountData(address, nil, nil)
}

func (w *writtenKeys) WriteAccountStorage(address accounts.Address, _ uint64, key accounts.StorageKey, _, _ uint256.Int) error {
	addr, slot := address.Value(), key.Value()
	w.keys[string(addr[:])+string(slot[:])] = struct{}{}
	return nil
}

func (w *writtenKeys) CreateContract(address accounts.Address) error {
	w.created = append(w.created, address.Value())
	return nil
}
