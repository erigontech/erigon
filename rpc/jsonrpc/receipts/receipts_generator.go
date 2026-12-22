package receipts

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"runtime"
	"sync"
	"time"

	"github.com/c2h5oh/datasize"
	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/erigontech/erigon/db/datadir"
	sharedreceipts "github.com/erigontech/erigon/execution/receipts"
	"github.com/erigontech/erigon/rpc/rpchelper"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/p2p/protocols/eth"
	"github.com/erigontech/erigon/rpc/transactions"
)

type Generator struct {
	stateCache      kvcache.Cache
	receiptsCache   *lru.Cache[common.Hash, types.Receipts]
	receiptCache    *cache.ByteLRU[*types.Receipt]  // keyed by txNum: avoids TxnByIdxInBlock (snapshot read) on cache hit
	frozenCanonical *lru.Cache[uint64, common.Hash] // a remote block reader asks the backend for each frozen height

	// blockExecMutex ensuring that only 1 block with given hash
	// executed at a time - all parallel requests for same hash will wait for results
	// "Requesting near-chain-tip block receipts" - is very common RPC request, means we're facing many similar parallel requests
	blockExecMutex *loaderMutex[common.Hash]
	txnExecMutex   *loaderMutex[common.Hash] // only 1 txn with current hash executed at a time - same parallel requests are waiting for results

	execSem chan struct{} // limits concurrent block executions to bound memory usage

	receiptsCacheTrace bool
	receiptCacheTrace  bool
	evmTimeout         time.Duration

	blockReader dbservices.FullBlockReader
	txNumReader rawdbv3.TxNumsReader
	engine      rules.EngineReader

	commitmentReplay *rpchelper.CommitmentReplay
	filters          *rpchelper.Filters
}

type ReceiptEnv struct {
	ts        *state.TransactionState
	gasUsed   *protocol.GasUsed
	gp        *protocol.GasPool
	getHeader func(hash common.Hash, number uint64) (*types.Header, error)
	header    *types.Header
}

var (
	receiptsCacheLimit      = dbg.EnvInt("R_LRU", 1024) // ethmainnet: 1K receipts is ~200mb RAM
	receiptsCacheTrace      = dbg.EnvBool("R_LRU_TRACE", false)
	receiptsExecConcurrency = dbg.EnvInt("R_EXEC_CONCURRENCY", max(1, runtime.GOMAXPROCS(0)/2))
)

func NewGenerator(dirs datadir.Dirs, blockReader dbservices.FullBlockReader, engine rules.EngineReader, stateCache kvcache.Cache, evmTimeout time.Duration, filters ...*rpchelper.Filters) *Generator {
	receiptsCache, err := lru.New[common.Hash, types.Receipts](receiptsCacheLimit) // TODO: is handling both of them a good idea though...?
	if err != nil {
		panic(err)
	}

	frozenCanonical, err := lru.New[uint64, common.Hash](receiptsCacheLimit)
	if err != nil {
		panic(err)
	}

	txNumReader := blockReader.TxnumReader()

	var f *rpchelper.Filters
	if len(filters) > 0 {
		f = filters[0]
	}

	return &Generator{
		stateCache:         stateCache,
		receiptsCache:      receiptsCache,
		frozenCanonical:    frozenCanonical,
		blockReader:        blockReader,
		txNumReader:        txNumReader,
		engine:             engine,
		receiptsCacheTrace: receiptsCacheTrace,
		receiptCacheTrace:  receiptsCacheTrace,
		receiptCache:       newReceiptCache(datasize.ByteSize(receiptsCacheLimit*100) * datasize.KB),
		evmTimeout:         evmTimeout,

		blockExecMutex: &loaderMutex[common.Hash]{},
		txnExecMutex:   &loaderMutex[common.Hash]{},
		execSem:        make(chan struct{}, receiptsExecConcurrency),

		commitmentReplay: rpchelper.NewCommitmentReplay(dirs, txNumReader, log.Root()),
		filters:          f,
	}
}

func (g *Generator) LogStats() {
	if g == nil || !g.receiptsCacheTrace {
		return
	}
}

func (g *Generator) GetCachedReceipts(ctx context.Context, blockHash common.Hash) (types.Receipts, bool) {
	return g.receiptsCache.Get(blockHash)
}

// TryGetCachedReceipt is a fast path that avoids calling TxnByIdxInBlock.
// TxnByIdxInBlock opens snapshot segments (Bodies + Transactions) or reads MDBX just to obtain
// the txnHash, which is then used only to key the execution mutex in GetReceipt. When the receipt
// is already cached, that I/O and decode are unnecessary — TryGetCachedReceipt short-circuits them.
//
// Only safe for callers that do not require postState (i.e. pass postState=nil to GetReceipt).
// receiptCache (per-tx, keyed by txNum) is checked first because it is populated by every
// eth_getLogs / eth_getTransactionReceipt call. receiptsCache (block-level) is only populated
// by eth_getBlockReceipts, so it is checked second to avoid an unnecessary lookup in the common case.
func (g *Generator) TryGetCachedReceipt(blockHash common.Hash, txNum uint64, txIndex int) (*types.Receipt, bool) {
	if receipt, ok := g.receiptCache.Get(txNum); ok {
		if receipt.BlockHash == blockHash && len(receipt.PostState) == 0 {
			return receipt, true
		}
		// stale or postState mismatch — let GetReceipt evict under its mutex
	}
	if txIndex >= 0 {
		if receipts, ok := g.receiptsCache.Get(blockHash); ok && len(receipts) > txIndex {
			return receipts[txIndex], true
		}
	}
	return nil, false
}

var rpcDisableRCache = dbg.EnvBool("RPC_DISABLE_RCACHE", false)

// PersistedReceiptsServed reports whether a receipt found in the persistent cache is
// returned as the answer. Where it is not, the block is re-executed instead and reaches
// only as far back as state history, whatever the receipt retention is.
func PersistedReceiptsServed() bool { return !rpcDisableRCache && !dbg.AssertEnabled }

var rpcDisableRLRU = dbg.EnvBool("RPC_DISABLE_RLRU", false)

// ReceiptCacheable reports whether receipts of header read through tx may be cached. The answer
// holds for every receipt of the block, so a caller reading many asks once per block; tx must
// carry a pinned view (rpchelper.PinToOverlay), or a later read may wrap it in a newer overlay.
func (g *Generator) ReceiptCacheable(ctx context.Context, tx kv.TemporalTx, header *types.Header) bool {
	return !rpcDisableRLRU && g.canonicalInView(ctx, g.filters.WithTemporalOverlay(tx), header)
}

// PersistedReceipt returns the receipt from the persistent cache without generating it; ok is false
// when the receipt is not served from there. A zero txnHash is read from the block. cacheable is
// ReceiptCacheable for header and tx.
func (g *Generator) PersistedReceipt(ctx context.Context, tx kv.TemporalTx, header *types.Header, txIndex int, txNum uint64, txnHash common.Hash, cacheable bool) (*types.Receipt, bool, error) {
	if !PersistedReceiptsServed() {
		return nil, false, nil
	}
	if txnHash == (common.Hash{}) {
		h, ok, err := g.blockReader.TxnHashByIdxInBlock(ctx, tx, header.Number.Uint64(), txNum, txIndex)
		if err != nil || !ok {
			return nil, false, err
		}
		txnHash = h
	}
	view := g.filters.WithTemporalOverlay(tx)
	receipt, ok, err := readPersistedReceipt(view, header.Number.Uint64(), header.Hash(), txnHash, txNum, txIndex)
	if err != nil || !ok {
		return nil, false, err
	}
	if cacheable {
		g.cacheReceipt(header, txNum, receipt)
	}
	return receipt, true, nil
}

func readPersistedReceipt(tx kv.TemporalTx, blockNum uint64, blockHash, txnHash common.Hash, txNum uint64, txIndex int) (*types.Receipt, bool, error) {
	return rawdb.ReadReceiptCacheV2(tx, rawdb.RCacheV2Query{
		TxNum:     txNum,
		BlockNum:  blockNum,
		BlockHash: blockHash,
		TxnHash:   txnHash,
		// Receipts served from this cache carry no Bloom; the consumers that return one derive it lazily.
		DontCalcBloom: true,
	}, txIndex)
}

func (g *Generator) PrepareEnv(ctx context.Context, header *types.Header, cfg *chain.Config, tx kv.TemporalTx, txIndex int) (*ReceiptEnv, error) {
	txNumsReader := g.blockReader.TxnumReader()
	ts, _, _, _, _, err := transactions.ComputeBlockContext(ctx, g.engine, header, cfg, g.blockReader, g.stateCache, txNumsReader, tx, txIndex)
	if err != nil {
		return nil, fmt.Errorf("ReceiptsGen: PrepareEnv: bn=%d, %w", header.Number.Uint64(), err)
	}

	gasUsed := new(protocol.GasUsed)
	gp := new(protocol.GasPool).AddGas(header.GasLimit).AddBlobGas(cfg.GetMaxBlobGasPerBlock(header.Time))

	getHeader := func(hash common.Hash, number uint64) (*types.Header, error) {
		h, e := g.blockReader.Header(ctx, tx, hash, number)
		if e != nil {
			log.Error("getHeader error", "number", number, "hash", hash, "err", e)
		}
		return h, e
	}
	return &ReceiptEnv{
		ts:        ts,
		gasUsed:   gasUsed,
		gp:        gp,
		getHeader: getHeader,
		header:    header,
	}, nil
}

// canonicalInView reports whether header is canonical in view, the view its receipts were read from;
// when it is not, view holds another fork at this height and its receipts must not be cached under header.
func (g *Generator) canonicalInView(ctx context.Context, view kv.TemporalTx, header *types.Header) bool {
	n := header.Number.Uint64()
	// Read the mapping from view: RemoteBlockReader.CanonicalHash ignores the tx and asks the live backend.
	hash, err := rawdb.ReadCanonicalHash(view, n)
	if err != nil {
		return false
	}
	if hash == (common.Hash{}) { // frozen blocks have their mapping only in snapshots
		var ok bool
		if hash, ok = g.frozenCanonical.Get(n); !ok {
			if hash, ok, err = g.blockReader.CanonicalHash(ctx, view, n); err != nil || !ok {
				return false
			}
			if n < g.blockReader.FrozenBlocks() {
				g.frozenCanonical.Add(n, hash)
			}
		}
	}
	return hash == header.Hash()
}

func (g *Generator) addToCacheReceipts(ctx context.Context, tx kv.TemporalTx, header *types.Header, receipts types.Receipts) {
	if rpcDisableRLRU || !g.canonicalInView(ctx, tx, header) {
		return
	}
	for _, r := range receipts {
		r.Logs.SetBlockTimestamp(header.Time)
	}
	//g.receiptsCache.Add(header.Hash(), receipts.Copy()) // .Copy() helps pprof to attribute memory to cache - instead of evm (where it was allocated). but 5% perf
	g.receiptsCache.Add(header.Hash(), receipts)
}

func newReceiptCache(maxBytes datasize.ByteSize) *cache.ByteLRU[*types.Receipt] {
	return cache.NewByteLRU(maxBytes, func(_ uint64, r *types.Receipt) int64 { return int64(r.Size()) + cache.ByteLRUEntryOverheadBytes })
}

func (g *Generator) addToCacheReceipt(ctx context.Context, tx kv.TemporalTx, header *types.Header, txNum uint64, receipt *types.Receipt) {
	if rpcDisableRLRU || !g.canonicalInView(ctx, tx, header) {
		return
	}
	g.cacheReceipt(header, txNum, receipt)
}

func (g *Generator) cacheReceipt(header *types.Header, txNum uint64, receipt *types.Receipt) {
	receipt.Logs.SetBlockTimestamp(header.Time)
	g.receiptCache.Add(txNum, receipt)
}

type PostStateInfo struct {
	Txns              types.Transactions
	CommitmentHistory bool
}

func (g *Generator) GetReceipt(ctx context.Context, cfg *chain.Config, tx kv.TemporalTx, header *types.Header, txn types.Transaction, index int, txNum uint64, postState *PostStateInfo) (_ *types.Receipt, err error) {
	tx = g.filters.WithTemporalOverlay(tx)
	blockHash := header.Hash()
	blockNum := header.Number.Uint64()
	txnHash := txn.Hash()

	calculatePostState := postState != nil

	// if can find in DB - then don't need store in `receiptsCache` - because DB it's already kind-of cache (small, mmaped, hot file)
	var receiptFromDB, receipt *types.Receipt
	var firstLogIndex, logIdxAfterTx uint32
	var cumGasUsed uint64

	defer func() {
		if dbg.Enabled(ctx) {
			log.Info("[dbg] ReceiptGenerator.GetReceipt",
				"txNum", txNum,
				"txHash", txnHash.String(),
				"blockNum", blockNum,
				"firstLogIndex", firstLogIndex,
				"logIdxAfterTx", logIdxAfterTx,
				"nilReceiptInDB", receiptFromDB == nil,
				"err", err)
		}
	}()

	if receipts, ok := g.receiptsCache.Get(blockHash); ok && len(receipts) > index {
		return receipts[index], nil
	}

	mu := g.txnExecMutex.lock(txnHash)
	defer g.txnExecMutex.unlock(mu, txnHash)
	if receipt, ok := g.receiptCache.Get(txNum); ok {
		if receipt.BlockHash == blockHash && // elegant way to handle reorgs
			calculatePostState == (len(receipt.PostState) != 0) { // verify if the expected postState matches the actual postState on cache. Otherwise re-calculate it
			return receipt, nil
		}

		g.receiptCache.Remove(txNum) // remove old receipt with same txNum, but different blockHash OR different postState
	}

	// Now the snapshot have not the `postState` field. Therefore, for pre-Byzantium blocks,
	// we must skip persistent receipts and re-calculate
	// If/when receipts are saved to the DB *with* the `postState` field,
	// this check on `calculatePostState` should be removed to utilize the stored receipt.
	if !rpcDisableRCache && !calculatePostState {
		var ok bool
		var err error
		receiptFromDB, ok, err = readPersistedReceipt(tx, blockNum, blockHash, txnHash, txNum, index)
		if err != nil {
			return nil, err
		}
		if ok && PersistedReceiptsServed() {
			g.addToCacheReceipt(ctx, tx, header, txNum, receiptFromDB)
			return receiptFromDB, nil
		}
	}

	var evm *vm.EVM
	var genEnv *ReceiptEnv
	defer func() {
		if genEnv != nil {
			genEnv.ts.Close()
		}
	}()

	err = rpchelper.CheckBlockExecuted(g.filters.WithOverlay(tx), blockNum)
	if err != nil {
		return nil, err
	}

	cumGasUsed, _, logIdxAfterTx, err = rawtemporaldb.ReceiptAsOf(tx, txNum+1)
	if err != nil {
		return nil, err
	}

	firstLogIndex, err = rawtemporaldb.FirstLogIndex(tx, txNum, index)
	if err != nil {
		return nil, err
	}

	var sharedDomains *execctx.SharedDomains
	defer func() {
		if sharedDomains != nil {
			sharedDomains.Close()
		}
	}()

	var stateWriter state.StateWriter
	var written *blockWrites

	if calculatePostState && postState.CommitmentHistory {
		sharedDomains, err = execctx.NewSharedDomains(ctx, tx, log.Root(), execctx.WithoutDeferredBranchUpdates(), execctx.WithSequentialCommitment())
		if err != nil {
			return nil, err
		}

		genEnv, err = g.PrepareEnv(ctx, header, cfg, tx, 0)
		if err != nil {
			return nil, err
		}

		minTxNum, err := g.txNumReader.Min(ctx, tx, blockNum)
		if err != nil {
			return nil, err
		}

		// commitment is indexed by txNum of the first tx (system-tx) of the block
		sharedDomains.GetCommitmentContext().SetHistoryStateReader(tx, minTxNum)
		latestTxNum, _, err := sharedDomains.SeekCommitment(ctx, tx)
		if err != nil {
			return nil, err
		}
		written = &blockWrites{TemporalPutDel: sharedDomains.AsPutDel(tx), sd: sharedDomains, tx: tx, blockStart: minTxNum}
		stateWriter = state.NewWriter(written, nil, latestTxNum)

		reader := genEnv.ts.StateReader()
		bs := genEnv.ts.BlockState()
		evm = protocol.CreateEVM(cfg, protocol.GetHashFn(genEnv.header, genEnv.getHeader), g.engine, accounts.NilAddress, genEnv.ts, genEnv.header, vm.Config{})
		ctx, cancel := context.WithTimeout(ctx, g.evmTimeout)
		defer cancel()
		defer context.AfterFunc(ctx, evm.Cancel)()

		// re-run previous txs of the block, each on its own state over the shared store
		for txnIndex := range index {
			if testHookBeforeReplayTx != nil {
				testHookBeforeReplayTx(txnIndex)
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
			}
			currTxn := postState.Txns[txnIndex]

			cur := state.AcquireExec(reader, bs, blockNum, txnIndex)
			_, err := protocol.ApplyTransactionWithEVMPostProcessed(cfg, g.engine, genEnv.gp, cur, genEnv.header, currTxn, genEnv.gasUsed, vm.Config{}, evm,
				protocol.TxPostProcess(g.engine, cfg, cur, postState.Txns, txnIndex))
			if err != nil {
				state.ReleasePooled(cur)
				return nil, fmt.Errorf("ReceiptGen.GetReceipts: bn=%d, txnIdx=%d, %w", blockNum, txnIndex, err)
			}
			// EVM.Reset clears a cancellation that fired before it, so check the context too
			if evm.Cancelled() || ctx.Err() != nil {
				state.ReleasePooled(cur)
				return nil, fmt.Errorf("execution aborted (timeout = %v)", g.evmTimeout)
			}

			if err := sharedreceipts.EndTx(cur, evm.ChainRules(), stateWriter); err != nil {
				state.ReleasePooled(cur)
				return nil, fmt.Errorf("ReceiptGen.GetReceipt: bn=%d, txnIdx=%d, %w", blockNum, txnIndex, err)
			}
			state.ReleasePooled(cur)
		}
	} else {
		genEnv, err = g.PrepareEnv(ctx, header, cfg, tx, index)
		if err != nil {
			return nil, err
		}
		genEnv.ts.SetNoConflictDetection()
	}

	// In the commitment branch the earlier transactions ran on their own states, so
	// the target tx reads their writes through the shared version map at its own index;
	// otherwise it runs on the env's state as prepared.
	targetState := genEnv.ts
	if calculatePostState && postState.CommitmentHistory {
		targetState = state.AcquireExec(genEnv.ts.StateReader(), genEnv.ts.BlockState(), blockNum, index)
		defer state.ReleasePooled(targetState)
	}

	evm = protocol.CreateEVM(cfg, protocol.GetHashFn(genEnv.header, genEnv.getHeader), g.engine, accounts.NilAddress, targetState, genEnv.header, vm.Config{})
	if !calculatePostState && index > 0 && !evm.ChainRules().IsAmsterdam {
		// The earlier transactions did not run: a message that takes its gas
		// from the block runs with what the receipt domain says they left. From
		// Amsterdam it does not hold what a block counts, and the messages taking
		// gas from the block there encode all they get.
		msg, err := txn.AsMessage(*types.MakeSigner(cfg, blockNum, header.Time), header.BaseFee, evm.ChainRules())
		if err != nil {
			return nil, err
		}
		if protocol.TakesGasFromBlock(msg) {
			gasBefore, _, ok, err := rawtemporaldb.ReceiptGasAsOf(tx, txNum, index)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, fmt.Errorf("block %d: no receipt for the gas used before tx %d", blockNum, index)
			}
			genEnv.gp = protocol.NewGasPool(header.GasLimit-min(header.GasLimit, gasBefore), cfg.GetMaxBlobGasPerBlock(header.Time))
		}
	}
	ctx, cancel := context.WithTimeout(ctx, g.evmTimeout)
	defer cancel()
	defer context.AfterFunc(ctx, evm.Cancel)()

	receipt, err = protocol.ApplyTransactionWithEVM(cfg, g.engine, genEnv.gp, targetState, genEnv.header, txn, genEnv.gasUsed, vm.Config{}, evm)
	if err != nil {
		return nil, fmt.Errorf("ReceiptGen.GetReceipt: bn=%d, txnIdx=%d, %w", blockNum, index, err)
	}

	if calculatePostState {
		if err := sharedreceipts.EndTx(targetState, evm.ChainRules(), stateWriter); err != nil {
			return nil, fmt.Errorf("ReceiptGen.GetReceipt: bn=%d, txnIdx=%d, %w", blockNum, index, err)
		}

		// calculate state root after tx identified by txNum (txNim+1)
		var stateRoot []byte
		if postState.CommitmentHistory {
			sharedDomains.GetCommitmentContext().SetHistoryStateReader(tx, txNum+1)
			latestTxNum, _, err := sharedDomains.SeekCommitment(ctx, tx)
			if err != nil {
				return nil, err
			}
			if err := written.touchAll(); err != nil {
				return nil, err
			}
			stateRoot, err = sharedDomains.ComputeCommitment(ctx, tx, false, blockNum, latestTxNum, "getReceipt", nil)
			if err != nil {
				return nil, err
			}
		} else { // use state history to compute commitment
			stateRoot, err = g.computeCommitmentFromStateHistory(ctx, tx, blockNum, txNum)
			if err != nil {
				return nil, err
			}
		}
		receipt.PostState = stateRoot
	}

	if evm.Cancelled() {
		return nil, fmt.Errorf("execution aborted (timeout = %v)", g.evmTimeout)
	}

	receipt.BlockHash = blockHash
	receipt.CumulativeGasUsed = cumGasUsed
	receipt.TransactionIndex = uint(index)
	receipt.FirstLogIndexWithinBlock = firstLogIndex

	for i := range receipt.Logs {
		receipt.Logs[i].TxIndex = hexutil.Uint(index)
		receipt.Logs[i].Index = hexutil.Uint(firstLogIndex + uint32(i))
	}

	if dbg.AssertEnabled && receiptFromDB != nil {
		g.assertEqualReceipts(receipt, receiptFromDB, txn)
	}

	g.addToCacheReceipt(ctx, tx, header, txNum, receipt)
	return receipt, nil
}

// PostStateCalculated reports whether the receipts of this block carry a post state
// that has to be computed. The persistent cache does not store that field, so those
// receipts need state history and, when enabled, commitment history to be re-executed.
// The fork check comes first: FrozenBlocks is a backend call on a remote rpcdaemon,
// and every receipt request reaches this.
func PostStateCalculated(cfg *chain.Config, blockNum uint64, commitmentHistoryEnabled bool, blockReader dbservices.FullBlockReader) bool {
	if cfg.IsByzantium(blockNum) {
		return false
	}
	if commitmentHistoryEnabled {
		return true
	}
	frozen, observed := blockReader.FrozenBlocksObserved()
	return observed && frozen == 0
}

func (g *Generator) GetReceipts(ctx context.Context, cfg *chain.Config, tx kv.TemporalTx, block *types.Block, opts eth.ReceiptsOpts) (types.Receipts, error) {
	return g.GetReceiptsPrefetched(ctx, cfg, tx, block, opts, nil)
}

// GetReceiptsPrefetched is GetReceipts that takes the persisted receipts from prefetch when it has them.
func (g *Generator) GetReceiptsPrefetched(ctx context.Context, cfg *chain.Config, tx kv.TemporalTx, block *types.Block, opts eth.ReceiptsOpts, prefetch *ReceiptsPrefetch) (_ types.Receipts, err error) {
	tx = g.filters.WithTemporalOverlay(tx)
	blockHash := block.Hash()
	blockNum := block.NumberU64()

	// if can find in DB - then don't need store in `receiptsCache` - because DB it's already kind-of cache (small, mmaped, hot file)
	var receiptsFromDB types.Receipts
	receipts := make(types.Receipts, len(block.Transactions()))
	defer func() {
		if dbg.Enabled(ctx) {
			log.Info("[dbg] ReceiptGenerator.GetReceipts",
				"blockNum", blockNum,
				"nilReceiptsInDB", receiptsFromDB == nil)
		}
	}()

	mu := g.blockExecMutex.lock(blockHash) // parallel requests of same blockNum will executed only once
	defer g.blockExecMutex.unlock(mu, blockHash)
	if receipts, ok := g.receiptsCache.Get(blockHash); ok {
		return receipts, nil
	}

	err = rpchelper.CheckBlockExecuted(g.filters.WithOverlay(tx), blockNum)
	if err != nil {
		return nil, err
	}

	// A block with no transactions has no receipts to derive, and preparing an
	// execution environment for it would need state history that may be pruned.
	if len(block.Transactions()) == 0 {
		g.addToCacheReceipts(ctx, tx, block.HeaderNoCopy(), receipts)
		return receipts, nil
	}

	calculatePostState := PostStateCalculated(cfg, blockNum, opts.CommitmentHistoryEnabled, g.blockReader)

	// Now the snapshot have not the `postState` field. Therefore, for pre-Byzantium blocks,
	// we must skip persistent receipts and re-calculate
	// If/when receipts are saved to the DB *with* the `postState` field,
	// this check on `calculatePostState` should be removed to utilize the stored receipt.
	if !rpcDisableRCache && !calculatePostState {
		receiptsFromDB = prefetch.Receipts(block)
		if len(receiptsFromDB) == 0 {
			receiptsFromDB, err = rawdb.ReadReceiptsCacheV2(tx, block, g.txNumReader)
		}
		if err != nil {
			return nil, err
		}
		if len(receiptsFromDB) > 0 && PersistedReceiptsServed() {
			g.addToCacheReceipts(ctx, tx, block.HeaderNoCopy(), receiptsFromDB)
			return receiptsFromDB, nil
		}
	}

	select {
	case g.execSem <- struct{}{}:
		defer func() { <-g.execSem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	var genEnv *ReceiptEnv
	genEnv, err = g.PrepareEnv(ctx, block.HeaderNoCopy(), cfg, tx, 0)
	if err != nil {
		return nil, err
	}
	defer genEnv.ts.Close()

	ctx, cancel := context.WithTimeout(ctx, g.evmTimeout)
	defer cancel()

	if !calculatePostState {
		// Fast path (post-Byzantium): use the shared derivation package.
		// DeriveBlockReceipts sets BlockHash and FirstLogIndexWithinBlock.
		receipts, err = sharedreceipts.DeriveBlockReceipts(ctx, cfg, g.engine, block.HeaderNoCopy(), block.Transactions(), genEnv.ts, genEnv.gp, genEnv.getHeader)
		if err != nil {
			return nil, err
		}
		sharedreceipts.DeriveFields(receipts, blockHash)
		if dbg.AssertEnabled && receiptsFromDB != nil {
			for i, receipt := range receipts {
				if i < len(receiptsFromDB) {
					g.assertEqualReceipts(receipt, receiptsFromDB[i], block.Transactions()[i])
				}
			}
		}
	} else {
		// Slow path (pre-Byzantium): need to compute post-state root per transaction.
		vmCfg := vm.Config{}
		hashFn := protocol.GetHashFn(genEnv.header, genEnv.getHeader)

		var sharedDomains *execctx.SharedDomains
		defer func() {
			if sharedDomains != nil {
				sharedDomains.Close()
			}
		}()

		minTxNum, err := g.txNumReader.Min(ctx, tx, blockNum)
		if err != nil {
			return nil, err
		}

		var stateWriter state.StateWriter
		var written *blockWrites
		if opts.CommitmentHistoryEnabled {
			sharedDomains, err = execctx.NewSharedDomains(ctx, tx, log.Root(), execctx.WithoutDeferredBranchUpdates(), execctx.WithSequentialCommitment())
			if err != nil {
				return nil, err
			}
			sharedDomains.GetCommitmentContext().SetHistoryStateReader(tx, minTxNum)
			latestTxNum, _, err := sharedDomains.SeekCommitment(ctx, tx)
			if err != nil {
				return nil, err
			}
			written = &blockWrites{TemporalPutDel: sharedDomains.AsPutDel(tx), sd: sharedDomains, tx: tx, blockStart: minTxNum}
			stateWriter = state.NewWriter(written, nil, latestTxNum)
		}

		reader := genEnv.ts.StateReader()
		bs := genEnv.ts.BlockState()
		for i, txn := range block.Transactions() {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
			}

			cur := state.AcquireExec(reader, bs, blockNum, i)
			evm := protocol.CreateEVM(cfg, hashFn, g.engine, accounts.NilAddress, cur, genEnv.header, vmCfg)
			receipt, err := applyCancellable(ctx, evm, func() (*types.Receipt, error) {
				return protocol.ApplyTransactionWithEVMPostProcessed(cfg, g.engine, genEnv.gp, cur, genEnv.header, txn, genEnv.gasUsed, vmCfg, evm,
					protocol.TxPostProcess(g.engine, cfg, cur, block.Transactions(), i))
			})
			if err != nil {
				state.ReleasePooled(cur)
				return nil, fmt.Errorf("ReceiptGen.GetReceipts: bn=%d, txnIdx=%d, %w", block.NumberU64(), i, err)
			}
			if evm.Cancelled() {
				state.ReleasePooled(cur)
				return nil, fmt.Errorf("execution aborted (timeout = %v)", g.evmTimeout)
			}

			txNum := minTxNum + 1 + uint64(i)

			if err := sharedreceipts.EndTx(cur, evm.ChainRules(), stateWriter); err != nil {
				state.ReleasePooled(cur)
				return nil, fmt.Errorf("ReceiptGen.GetReceipts: bn=%d, txnIdx=%d, %w", blockNum, i, err)
			}
			state.ReleasePooled(cur)

			var stateRoot []byte
			if opts.CommitmentHistoryEnabled {
				sharedDomains.GetCommitmentContext().SetHistoryStateReader(tx, txNum+1)
				latestTxNum, _, err := sharedDomains.SeekCommitment(ctx, tx)
				if err != nil {
					return nil, err
				}
				if err := written.touchAll(); err != nil {
					return nil, err
				}
				stateRoot, err = sharedDomains.ComputeCommitment(ctx, tx, false, blockNum, latestTxNum, "getReceipts", nil)
				if err != nil {
					return nil, err
				}
			} else {
				stateRoot, err = g.computeCommitmentFromStateHistory(ctx, tx, blockNum, txNum)
				if err != nil {
					return nil, err
				}
			}
			receipt.PostState = stateRoot
			receipts[i] = receipt
		}
		sharedreceipts.DeriveFields(receipts, blockHash)
		if dbg.AssertEnabled && receiptsFromDB != nil {
			for i, receipt := range receipts {
				if i < len(receiptsFromDB) {
					g.assertEqualReceipts(receipt, receiptsFromDB[i], block.Transactions()[i])
				}
			}
		}
	}

	// When assertions are enabled, receipts are *always* computed (i.e. receipt cache V2 is skipped)
	// Hence, we need commitment history to correctly compute the `root` field for pre-Byzantium receipts
	if dbg.AssertEnabled && (opts.CommitmentHistoryEnabled || cfg.IsByzantium(blockNum)) {
		computedReceiptsRoot := types.DeriveSha(receipts)
		blockReceiptsRoot := block.ReceiptHash()
		if computedReceiptsRoot != blockReceiptsRoot {
			panic(fmt.Sprintf("assert: computedReceiptsRoot=%s, blockReceiptsRoot=%s", computedReceiptsRoot.Hex(), blockReceiptsRoot.Hex()))
		}
	}

	g.addToCacheReceipts(ctx, tx, block.HeaderNoCopy(), receipts)
	return receipts, nil
}

func (g *Generator) assertEqualReceipts(fromExecution, fromDB *types.Receipt, txn types.Transaction) {
	toJson := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			panic(err)
		}
		return string(b)
	}

	generated := fromExecution.Copy()
	// Blob gas is derived from the transaction and is not stored in the receipt cache.
	fromDB.BlobGasUsed = txn.GetBlobGas()
	if generated.FirstLogIndexWithinBlock != fromDB.FirstLogIndexWithinBlock {
		panic(fmt.Sprintf("assert: first log index mismatch: %d, %d", generated.FirstLogIndexWithinBlock, fromDB.FirstLogIndexWithinBlock))
	}
	if len(generated.Logs) != len(fromDB.Logs) {
		panic(fmt.Sprintf("assert: logs length mismatch: generated=%d, fromDB=%d, bn=%d, txnIdx=%d",
			len(generated.Logs), len(fromDB.Logs), generated.BlockNumber.Uint64(), generated.TransactionIndex))
	}

	for i := range generated.Logs {
		a := toJson(generated.Logs[i])
		b := toJson(fromDB.Logs[i])
		if a != b {
			panic(fmt.Sprintf("assert: generated=%s, fromDB=%s, bn=%d, txnIdx=%d", a, b, generated.BlockNumber.Uint64(), generated.TransactionIndex))
		}
	}
	fromDB.Logs, generated.Logs = nil, nil
	fromDB.Bloom, generated.Bloom = types.Bloom{}, types.Bloom{}
	a := toJson(generated)
	b := toJson(fromDB)
	if a != b {
		panic(fmt.Sprintf("assert: generated=%s, fromDB=%s, bn=%d, txnIdx=%d", a, b, generated.BlockNumber.Uint64(), generated.TransactionIndex))
	}
}

// GetReceiptGasUsed requires the canonical header and its transaction at index.
// It returns the gas used by that transaction, or zero if the block is ahead
// of execution or the gas usage is no longer retained.
func (g *Generator) GetReceiptGasUsed(ctx context.Context, tx kv.TemporalTx, header *types.Header, txn types.Transaction, index int) (uint64, error) {
	receipts, err := g.receiptGasUsedForRange(ctx, tx, header, index, types.Transactions{txn})
	if err != nil || len(receipts) == 0 || receipts[0] == nil {
		return 0, err
	}
	return receipts[0].GasUsed, nil
}

// GetReceiptsGasUsed requires a canonical block. It returns nil if the block is
// ahead of execution. Otherwise it returns one entry per transaction, with nil
// entries where gas usage is unavailable. Only GasUsed is guaranteed in each
// non-nil receipt.
func (g *Generator) GetReceiptsGasUsed(ctx context.Context, tx kv.TemporalTx, block *types.Block) (types.Receipts, error) {
	return g.receiptGasUsedForRange(ctx, tx, block.HeaderNoCopy(), 0, block.Transactions())
}

func (g *Generator) receiptGasUsedForRange(ctx context.Context, tx kv.TemporalTx, header *types.Header, firstIndex int, txns types.Transactions) (types.Receipts, error) {
	tx = g.filters.WithTemporalOverlay(tx)
	blockNum := header.Number.Uint64()
	executed, err := rpchelper.GetLatestExecutedBlockNumber(tx)
	if err != nil || blockNum > executed {
		return nil, err
	}
	if len(txns) == 0 {
		return types.Receipts{}, nil
	}
	if receipts, ok := g.receiptsCache.Get(header.Hash()); ok {
		return receipts[firstIndex : firstIndex+len(txns)], nil
	}
	startTxNum, err := g.txNumReader.Min(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}
	historyStart, err := receiptGasHistoryStart(tx, startTxNum)
	if err != nil {
		return nil, err
	}
	reader := receiptGasReader{historyStart: historyStart}
	receipts := make(types.Receipts, len(txns))
	for i, txn := range txns {
		index := firstIndex + i
		txNum := startTxNum + 1 + uint64(index)
		receipts[i], err = reader.read(g, tx, header, txn, txNum, index)
		if err != nil {
			return nil, fmt.Errorf("read gas used for block %d transaction %d: %w", blockNum, index, err)
		}
	}
	return receipts, nil
}

type receiptGasReader struct {
	historyStart uint64
	// The block lookup reads transactions in order, so the last cumulative
	// total is the starting value for the next transaction.
	cumulative    uint64
	hasCumulative bool
}

func receiptGasHistoryStart(tx kv.TemporalTx, blockStartTxNum uint64) (uint64, error) {
	start, err := tx.Debug().HistoryStartFrom(kv.ReceiptDomain)
	if err != nil {
		return 0, err
	}
	// A retained creation record (empty previous value) covers the key from
	// the start. Otherwise, other receipt fields can have older history.
	key := rawtemporaldb.CumulativeGasUsedInBlockKey
	first, ok, err := tx.HistorySeek(kv.ReceiptDomain, key, start)
	if err != nil {
		return 0, err
	}
	if !ok {
		// The first receipts can still be in the execution overlay. Its
		// after-values are visible only after the transaction that wrote them.
		afterFirstTx := blockStartTxNum + 2
		if afterFirstTx >= start {
			if _, ok, err := tx.HistorySeek(kv.ReceiptDomain, key, afterFirstTx); ok || err != nil {
				return afterFirstTx, err
			}
		}
		return math.MaxUint64, nil
	}
	if len(first) == 0 {
		return start, nil
	}
	return firstHistoryChange(tx, kv.ReceiptHistoryIdx, key, start)
}

func firstHistoryChange(tx kv.TemporalTx, index kv.InvertedIdx, key []byte, from uint64) (uint64, error) {
	changes, err := tx.IndexRange(index, key, int(from), -1, order.Asc, 1)
	if err != nil {
		return 0, err
	}
	defer changes.Close()
	if !changes.HasNext() {
		return math.MaxUint64, nil
	}
	return changes.Next()
}

func (r *receiptGasReader) read(g *Generator, tx kv.TemporalTx, header *types.Header, txn types.Transaction, txNum uint64, index int) (*types.Receipt, error) {
	firstRead := txNum
	if index == 0 {
		firstRead++ // the previous total is zero at the start of the block
	}
	if firstRead < r.historyStart {
		// A cached or persisted receipt can still supply the exact gas used.
		return g.readRetainedReceipt(tx, header, txn, txNum, index)
	}
	previous := r.cumulative
	if index > 0 && !r.hasCumulative {
		var err error
		previous, err = rawtemporaldb.CumulativeGasUsedAsOf(tx, txNum)
		if err != nil {
			return nil, err
		}
	}
	cumulative, err := rawtemporaldb.CumulativeGasUsedAsOf(tx, txNum+1)
	if err != nil {
		return nil, err
	}
	r.cumulative, r.hasCumulative = cumulative, true
	return &types.Receipt{GasUsed: cumulative - previous}, nil
}

func (g *Generator) readRetainedReceipt(tx kv.TemporalTx, header *types.Header, txn types.Transaction, txNum uint64, index int) (*types.Receipt, error) {
	hash := header.Hash()
	if receipt, ok := g.TryGetCachedReceipt(hash, txNum, index); ok {
		return receipt, nil
	}
	if !PersistedReceiptsServed() {
		return nil, nil
	}
	// Each cache write records the previous receipt. A seek past the
	// following transaction could return a receipt from a later block.
	afterTx := txNum + 1
	start, err := tx.Debug().HistoryStartFrom(kv.RCacheDomain)
	if err != nil || afterTx < start {
		return nil, err
	}
	next, err := firstHistoryChange(tx, kv.RCacheHistoryIdx, rawtemporaldb.ReceiptCacheKey, afterTx)
	if err != nil || next != afterTx {
		return nil, err
	}
	receipt, _, err := readPersistedReceipt(tx, header.Number.Uint64(), hash, txn.Hash(), txNum, index)
	return receipt, err
}

type loaderMutex[K comparable] struct {
	sync.Map
}

func (m *loaderMutex[K]) lock(key K) *sync.Mutex {
	value, _ := m.LoadOrStore(key, &sync.Mutex{})
	mu := value.(*sync.Mutex)
	mu.Lock()
	return mu
}

func (m *loaderMutex[K]) unlock(mu *sync.Mutex, key K) {
	mu.Unlock()
	m.Delete(key)
}

func (g *Generator) computeCommitmentFromStateHistory(ctx context.Context, tx kv.TemporalTx, blockNum uint64, txNum uint64) ([]byte, error) {
	receiptComputeCommitment := func(ctx context.Context, ttx kv.TemporalTx, tsd *execctx.SharedDomains) ([]byte, error) {
		tsd.GetCommitmentCtx().SetStateReader(commitmentdb.NewCommitmentReplayStateReader(ttx, tx, tsd, txNum+1))
		minTxNum, err := g.txNumReader.Min(ctx, tx, blockNum)
		if err != nil {
			return nil, err
		}
		log.Debug("Touch historical keys", "fromTxNum", minTxNum, "toTxNum", txNum+1)
		_, _, err = tsd.TouchChangedKeysFromHistory(tx, minTxNum, txNum+1)
		if err != nil {
			return nil, err
		}
		root, err := tsd.ComputeCommitment(ctx, ttx, false, blockNum, txNum, "commitment-from-history", nil)
		if err != nil {
			return nil, err
		}
		log.Debug("Historical state", "blockNum", blockNum, "txNum", txNum, "root", common.Bytes2Hex(root))
		return root, nil
	}
	if dbg.AssertEnabled && blockNum == 0 {
		panic("assert: blockNum=0 in computeCommitmentFromStateHistory")
	}
	baseBlockNum := blockNum - 1
	return g.commitmentReplay.ComputeCustomCommitmentFromStateHistory(ctx, tx, baseBlockNum, receiptComputeCommitment)
}

// blockWrites records the keys a replay writes. Each per-tx root starts again from the
// block-start trie, so it must fold the keys of the block's earlier txs too.
type blockWrites struct {
	kv.TemporalPutDel
	sd         *execctx.SharedDomains
	tx         kv.TemporalTx
	blockStart uint64
	keys       map[string]struct{}
	scanned    map[string]struct{}
}

func (w *blockWrites) DomainPut(domain kv.Domain, k, v []byte, txNum uint64, prevVal []byte) error {
	w.record(k)
	return w.TemporalPutDel.DomainPut(domain, k, v, txNum, prevVal)
}

func (w *blockWrites) DomainDel(domain kv.Domain, k []byte, txNum uint64, prevVal []byte) error {
	w.record(k)
	if domain == kv.AccountsDomain {
		if err := w.recordStorageDeleted(k); err != nil {
			return err
		}
	}
	return w.TemporalPutDel.DomainDel(domain, k, txNum, prevVal)
}

func (w *blockWrites) DomainDelPrefix(domain kv.Domain, prefix []byte, txNum uint64) error {
	if err := w.recordStorageDeleted(prefix); err != nil {
		return err
	}
	return w.TemporalPutDel.DomainDelPrefix(domain, prefix, txNum)
}

// recordStorageDeleted records the account's block-start slots: the shared domains' own storage
// cascade reads latest state, which misses them.
func (w *blockWrites) recordStorageDeleted(addr []byte) error {
	if _, ok := w.scanned[string(addr)]; ok {
		return nil
	}
	if w.scanned == nil {
		w.scanned = map[string]struct{}{}
	}
	w.scanned[string(addr)] = struct{}{}
	if acc, _, err := w.tx.GetAsOf(kv.AccountsDomain, addr, w.blockStart); err != nil || len(acc) == 0 {
		return err // no account at block start, no block-start slots: skip scanning its later history
	}
	to, ok := kv.NextSubtree(addr)
	if !ok {
		to = nil
	}
	it, err := w.tx.RangeAsOf(kv.StorageDomain, addr, to, w.blockStart, order.Asc, kv.Unlim)
	if err != nil {
		return err
	}
	defer it.Close()
	for it.HasNext() {
		k, v, err := it.Next()
		if err != nil {
			return err
		}
		if len(v) > 0 {
			w.record(k)
		}
	}
	return nil
}

func (w *blockWrites) record(k []byte) {
	if w.keys == nil {
		w.keys = map[string]struct{}{}
	}
	w.keys[string(k)] = struct{}{}
}

func (w *blockWrites) touchAll() error {
	for k := range w.keys {
		if err := w.sd.GetCommitmentContext().TouchKeyFromState(w.tx, []byte(k)); err != nil {
			return err
		}
	}
	return nil
}

// applyCancellable runs apply with the EVM wired to ctx: a cancelled context aborts it
// mid-opcode, so a gas-heavy transaction does not run on after the caller has given up. The
// callback is deregistered when apply returns, which a defer in the caller's loop would not do.
// testHookBeforeReplayTx, when set by a test, runs before each transaction of the
// commitment-history replay in GetReceipt.
var testHookBeforeReplayTx func(txnIndex int)

func applyCancellable(ctx context.Context, evm *vm.EVM, apply func() (*types.Receipt, error)) (*types.Receipt, error) {
	defer context.AfterFunc(ctx, evm.Cancel)()
	return apply()
}
