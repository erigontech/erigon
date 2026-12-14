package exec

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"

	"github.com/erigontech/erigon/db/dbservices"
)

type AssemblerCfg struct {
	ChainConfig            *chain.Config
	Engine                 rules.Engine
	BlockReader            dbservices.FullBlockReader
	RequireAllTransactions bool
}

type AssembledBlock struct {
	PayloadId        uint64
	ParentHeaderTime uint64
	Header           *types.Header
	Uncles           []*types.Header
	Txns             types.Transactions
	Receipts         types.Receipts
	Withdrawals      []*types.Withdrawal
	Requests         types.FlatRequests
	BlockAccessList  types.BlockAccessList

	headerRlpSize         *int
	withdrawalsRlpSize    *int
	unclesRlpSize         *int
	txnsRlpSize           int
	txnsRlpSizeCalculated int
}

func (mb *AssembledBlock) AddTxn(txn types.Transaction) {
	mb.Txns = append(mb.Txns, txn)
	s := txn.EncodingSize()
	s += rlp.ListPrefixLen(s)
	mb.txnsRlpSize += s
	mb.txnsRlpSizeCalculated++
}

func (mb *AssembledBlock) AvailableRlpSpace(chainConfig *chain.Config, withAdditional ...types.Transaction) int {
	if mb.headerRlpSize == nil {
		h := types.CopyHeader(mb.Header)
		h.GasUsed = h.GasLimit
		if h.BlobGasUsed != nil {
			maxBlobGas := chainConfig.GetMaxBlobGasPerBlock(h.Time)
			h.BlobGasUsed = &maxBlobGas
		}
		if h.WithdrawalsHash == nil && mb.Withdrawals != nil {
			h.WithdrawalsHash = &common.Hash{}
		}
		if h.RequestsHash == nil && chainConfig.IsPrague(h.Time) {
			h.RequestsHash = &common.Hash{}
		}
		if h.BlockAccessListHash == nil && chainConfig.IsEIPEnabled(7928, h.Time) {
			h.BlockAccessListHash = &common.Hash{}
		}
		s := h.EncodingSize()
		s += rlp.ListPrefixLen(s)
		mb.headerRlpSize = &s
	}
	if mb.withdrawalsRlpSize == nil {
		var s int
		if mb.Withdrawals != nil {
			s = types.EncodingSizeGenericList(mb.Withdrawals)
			s += rlp.ListPrefixLen(s)
		}
		mb.withdrawalsRlpSize = &s
	}
	if mb.unclesRlpSize == nil {
		s := types.EncodingSizeGenericList(mb.Uncles)
		s += rlp.ListPrefixLen(s)
		mb.unclesRlpSize = &s
	}

	blockSize := *mb.headerRlpSize
	blockSize += *mb.unclesRlpSize
	blockSize += *mb.withdrawalsRlpSize
	blockSize += mb.TxnsRlpSize(withAdditional...)
	blockSize += rlp.ListPrefixLen(blockSize)
	maxSize := chainConfig.GetMaxRlpBlockSize(mb.Header.Time)
	return maxSize - blockSize
}

func (mb *AssembledBlock) TxnsRlpSize(withAdditional ...types.Transaction) int {
	if len(mb.Txns) != mb.txnsRlpSizeCalculated {
		panic("mismatch between mb.Txns and mb.txnsRlpSizeCalculated - did you forget to use mb.AddTxn()?")
	}
	s := mb.txnsRlpSize
	s += types.EncodingSizeGenericList(withAdditional) // what size would be if we add additional txns
	s += rlp.ListPrefixLen(s)
	return s
}

type BlockAssembler struct {
	*AssembledBlock
	cfg            AssemblerCfg
	balBuilder     *state.BlockAccessListBuilder
	balRejectedGas uint64
	interruptedAt  time.Time
	writeSets      []*state.WriteSet // per-phase writes, applied by the builder in order
	blockRules     *chain.Rules
	gasUsed        protocol.GasUsed // EIP-8037: cumulative per-dimension gas across AddTransactions calls
}

func (ba *BlockAssembler) CumulativeGasUsed() protocol.GasUsed { return ba.gasUsed }

func (ba *BlockAssembler) BALRejectedGas() uint64 { return ba.balRejectedGas }

func NewBlockAssembler(cfg AssemblerCfg, block *AssembledBlock) *BlockAssembler {
	ba := &BlockAssembler{AssembledBlock: block, cfg: cfg}
	blockContext := protocol.NewEVMBlockContext(
		block.Header, protocol.GetHashFn(block.Header, nil), cfg.Engine, accounts.NilAddress, cfg.ChainConfig,
	)
	ba.blockRules = blockContext.Rules(cfg.ChainConfig)
	return ba
}

// HasBAL reports whether the assembled block carries a block access list.
func (ba *BlockAssembler) HasBAL() bool {
	return ba.cfg.ChainConfig.IsAmsterdam(ba.Header.Time)
}

func (ba *BlockAssembler) WriteSets() []*state.WriteSet {
	return ba.writeSets
}

func (ba *BlockAssembler) recordPhase(ts *state.TransactionState, writes *state.WriteSet) {
	ba.writeSets = append(ba.writeSets, writes)
	if ba.balBuilder != nil {
		ba.balBuilder.Add(ts.TxnIndex(), ts.Reads(), writes)
	}
}

// The reservation assumes the standard queue layouts and dequeue limits even
// at overridden addresses, with no extra account or storage accesses.
// Only requests from earlier blocks need a reservation for their data slots.
// Enqueuing a request already adds those slots to the current block's BAL.
func (ba *BlockAssembler) reserveFinalizationBAL(reader state.StateReader) error {
	for _, w := range ba.Withdrawals {
		ba.balBuilder.Reserve(accounts.InternAddress(w.Address), uint256.Int{}, 0)
	}
	cfg := ba.cfg.ChainConfig
	queues := [...]struct {
		address                      accounts.Address
		maxRequests, slotsPerRequest uint64
	}{
		{cfg.GetWithdrawalRequestContract(), 16, 3},
		{cfg.GetConsolidationRequestContract(), 2, 4},
		{cfg.GetBuilderDepositContract(), 64, 6},
		{cfg.GetBuilderExitContract(), 16, 3},
		{cfg.GetValidatorPQRegistrationContract(), 1024, 5},
		{cfg.GetBuilderPQRegistrationContract(), 1024, 4},
	}
	// The first four slots hold excess, count, head and tail. Queue records
	// follow in order, starting at slot 4 for request index zero.
	const dataStart = 4
	headKey := accounts.InternKey(common.Hash{31: 2})
	tailKey := accounts.InternKey(common.Hash{31: 3})
	for _, q := range queues {
		ba.balBuilder.Reserve(q.address, uint256.Int{}, dataStart)
		tail, _, err := reader.ReadAccountStorage(q.address, tailKey)
		if err != nil {
			return err
		}
		if tail.IsZero() {
			continue
		}
		head, _, err := reader.ReadAccountStorage(q.address, headKey)
		if err != nil {
			return err
		}
		pending := tail.Sub(&tail, &head)
		count := q.maxRequests
		if pending.LtUint64(count) {
			count = pending.Uint64()
		}
		var first uint256.Int
		first.Mul(&head, uint256.NewInt(q.slotsPerRequest))
		first.AddUint64(&first, dataStart)
		ba.balBuilder.Reserve(q.address, first, count*q.slotsPerRequest)
	}
	return nil
}

func (ba *BlockAssembler) Initialize(ts *state.TransactionState, tx kv.TemporalTx, logger log.Logger) error {
	cur := state.AcquireExec(ts.StateReader(), ts.BlockState(), ba.Header.Number.Uint64(), -1)
	defer state.ReleaseExec(cur)
	if err := protocol.InitializeBlockExecution(ba.cfg.Engine,
		NewChainReader(ba.cfg.ChainConfig, tx, ba.cfg.BlockReader, logger), ba.Header, ba.cfg.ChainConfig, cur, logger, nil); err != nil {
		return err
	}
	writes, err := cur.FinalizedWrites(ba.blockRules)
	if err != nil {
		return err
	}
	if ba.HasBAL() {
		ba.balBuilder = state.NewBlockAccessListBuilder()
	}
	// Explicit lists must be included in full and are checked against the final BAL.
	if ba.blockRules.IsBogota && ba.blockRules.IsEIPEnabled(7928) && !ba.cfg.RequireAllTransactions {
		if err := ba.reserveFinalizationBAL(ts.StateReader()); err != nil {
			return err
		}
	}
	ba.recordPhase(cur, writes)
	// Publish block-init writes (EIP-4788, etc.) to the versionMap so the first tx observes them.
	cur.FlushWritesToVersionMap(writes)
	return nil
}

// Only accepted transactions contribute to the cumulative gas counters. Use
// them to restore all three gas budgets after a failed or rejected transaction.
func (ba *BlockAssembler) remainingGasPool() *protocol.GasPool {
	header := ba.Header
	var blobBudget uint64
	if header.BlobGasUsed != nil {
		blobBudget = ba.cfg.ChainConfig.GetMaxBlobGasPerBlock(header.Time) - *header.BlobGasUsed
	}
	return protocol.NewBlockGasPool(
		header.GasLimit-ba.gasUsed.BlockExecution,
		header.GasLimit-ba.gasUsed.BlockState,
		blobBudget,
	)
}

func (ba *BlockAssembler) interruptGraceExpired() bool {
	return !ba.interruptedAt.IsZero() && time.Since(ba.interruptedAt) >= 500*time.Millisecond
}

func (ba *BlockAssembler) AddTransactions(
	ctx context.Context,
	getHeader func(hash common.Hash, number uint64) (*types.Header, error),
	txns types.Transactions,
	coinbase accounts.Address,
	vmConfig *vm.Config,
	ts *state.TransactionState,
	interrupt *atomic.Bool,
	logPrefix string,
	logger log.Logger,
) (types.Logs, bool, error) {
	// Number transactions by their included-count position so the BAL access index
	// is gap-free (a rejected tx advances nothing), matching the validator's parallel
	// executor, which assigns txIndex from position in the block's transaction list.
	txnIdx := len(ba.Txns)
	inclusionError := func(txn types.Transaction, err error) error {
		return fmt.Errorf("transaction %d (%s): %w", txnIdx, txn.Hash(), err)
	}
	header := ba.AssembledBlock.Header
	maxItems := header.GasLimit / types.BalItemCost
	var reservedItems uint64
	if ba.balBuilder != nil {
		reservedItems = ba.balBuilder.ReservedItems()
	}
	if reservedItems > maxItems {
		logger.Debug(
			fmt.Sprintf("[%s] Stopping transaction selection because the BAL reservation exceeds the limit", logPrefix),
			"block", header.Number.Uint64(), "reservedItems", reservedItems, "maxItems", maxItems,
		)
		return nil, true, nil
	}
	gasPool := ba.remainingGasPool()
	signer := types.MakeSigner(ba.cfg.ChainConfig, header.Number.Uint64(), header.Time)

	var coalescedLogs types.Logs
	minTxGas := mdgas.MinTxGas(ba.cfg.ChainConfig.IsAmsterdam(header.Time))
	for _, txn := range txns {
		if err := common.Stopped(ctx.Done()); err != nil {
			return nil, true, err
		}

		// All batches share one grace period after getPayload. Explicit lists
		// must finish unless the build context is cancelled.
		if ba.interruptGraceExpired() {
			return coalescedLogs, true, nil
		}
		if !ba.cfg.RequireAllTransactions && interrupt != nil && interrupt.Load() && ba.interruptedAt.IsZero() {
			logger.Debug("Transaction adding was requested to stop", "payload", ba.PayloadId)
			ba.interruptedAt = time.Now()
		}
		// Transactions can have a zero state gas limit, so only the execution
		// pool bounds this early exit.
		if gasPool.Gas() < minTxGas {
			if ba.cfg.RequireAllTransactions {
				return coalescedLogs, true, inclusionError(txn, protocol.ErrGasLimitReached)
			}
			logger.Debug(fmt.Sprintf("[%s] Not enough gas for further transactions", logPrefix), "have", gasPool, "want", minTxGas)
			return coalescedLogs, true, nil
		}

		rlpSpacePostTxn := ba.AvailableRlpSpace(ba.cfg.ChainConfig, txn)
		if rlpSpacePostTxn < 0 {
			if ba.cfg.RequireAllTransactions {
				return coalescedLogs, true, inclusionError(txn, errors.New("exceeds block RLP size limit"))
			}
			rlpSpacePreTxn := ba.AvailableRlpSpace(ba.cfg.ChainConfig)
			logger.Debug(
				fmt.Sprintf("[%s] Skipping transaction since it does not fit in available rlp space", logPrefix),
				"hash", txn.Hash(),
				"pre", rlpSpacePreTxn,
				"post", rlpSpacePostTxn,
			)
			continue
		}

		// We use the eip155 signer regardless of the env hf.
		from, err := txn.Sender(*signer)
		if err != nil {
			if ba.cfg.RequireAllTransactions {
				return coalescedLogs, true, inclusionError(txn, err)
			}
			logger.Warn(fmt.Sprintf("[%s] Could not recover transaction sender", logPrefix), "hash", txn.Hash(), "err", err)
			continue
		}

		// Check whether the txn is replay protected. If we're not in the EIP155 (Spurious Dragon) hf
		// phase, start ignoring the sender until we do.
		if txn.Protected() && !ba.cfg.ChainConfig.IsSpuriousDragon(header.Number.Uint64()) {
			if ba.cfg.RequireAllTransactions {
				return coalescedLogs, true, inclusionError(txn, errors.New("replay protection is not active"))
			}
			logger.Debug(fmt.Sprintf("[%s] Ignoring replay protected transaction", logPrefix), "hash", txn.Hash(), "eip155", ba.cfg.ChainConfig.SpuriousDragonBlock)
			continue
		}

		// Keep writes and cumulative gas local until the candidate fits.
		cur := state.AcquireExec(ts.StateReader(), ts.BlockState(), header.Number.Uint64(), txnIdx)
		gasUsed := ba.gasUsed
		receipt, err := protocol.ApplyTransaction(ba.cfg.ChainConfig, protocol.GetHashFn(header, getHeader),
			ba.cfg.Engine, coinbase, gasPool, cur, header, txn, &gasUsed, *vmConfig)
		if err != nil {
			state.ReleaseExec(cur)
			if ba.cfg.RequireAllTransactions {
				return coalescedLogs, true, inclusionError(txn, err)
			}
			gasPool = ba.remainingGasPool()
			switch {
			case errors.Is(err, protocol.ErrGasLimitReached):
				logger.Debug(fmt.Sprintf("[%s] Gas limit exceeded for env block", logPrefix), "hash", txn.Hash(), "sender", from)
			case errors.Is(err, protocol.ErrNonceTooLow):
				logger.Debug(fmt.Sprintf("[%s] Skipping transaction with low nonce", logPrefix), "hash", txn.Hash(), "sender", from, "nonce", txn.GetNonce(), "err", err)
			case errors.Is(err, protocol.ErrNonceTooHigh):
				logger.Debug(fmt.Sprintf("[%s] Skipping transaction with high nonce", logPrefix), "hash", txn.Hash(), "sender", from, "nonce", txn.GetNonce())
			default:
				logger.Debug(fmt.Sprintf("[%s] Skipping transaction", logPrefix), "hash", txn.Hash(), "sender", from, "err", err)
			}
			continue
		}

		writes, err := cur.FinalizedWrites(ba.blockRules)
		if err != nil {
			state.ReleaseExec(cur)
			return coalescedLogs, true, err
		}
		if reservedItems != 0 && !ba.balBuilder.CanAdd(cur.Reads(), writes, maxItems) {
			// Bound the work spent on BAL rejections across batches without charging the block.
			ba.balRejectedGas += gasUsed.BlockExecution - ba.gasUsed.BlockExecution
			logger.Debug(
				fmt.Sprintf("[%s] Skipping transaction that exceeds the remaining BAL budget", logPrefix),
				"block", header.Number.Uint64(), "hash", txn.Hash(),
				"currentItems", ba.balBuilder.ItemCount(), "reservedItems", reservedItems, "maxItems", maxItems,
				"rejectedExecutionGas", ba.balRejectedGas,
			)
			cur.BlockState().Receipts().TruncateLogs(int(receipt.FirstLogIndexWithinBlock))
			state.ReleaseExec(cur)
			if ba.balRejectedGas >= header.GasLimit {
				return coalescedLogs, true, nil
			}
			gasPool = ba.remainingGasPool()
			continue
		}
		ba.recordPhase(cur, writes)
		cur.FlushWritesToVersionMap(writes)
		state.ReleaseExec(cur)
		ba.gasUsed = gasUsed
		protocol.SetGasUsed(header, &ba.gasUsed)
		ba.AddTxn(txn)
		ba.Receipts = append(ba.Receipts, receipt)
		logger.Trace(fmt.Sprintf("[%s] Added transaction", logPrefix), "hash", txn.Hash(), "sender", from, "nonce", txn.GetNonce(), "payload", ba.PayloadId)
		coalescedLogs = append(coalescedLogs, receipt.Logs...)
		txnIdx++
	}

	return coalescedLogs, ba.interruptGraceExpired(), nil
}

func (ba *BlockAssembler) AssembleBlock(ts *state.TransactionState, tx kv.TemporalTx, logger log.Logger) (block *types.Block, err error) {
	chainReader := NewChainReader(ba.cfg.ChainConfig, tx, ba.cfg.BlockReader, logger)

	if err := ba.cfg.Engine.Prepare(chainReader, ba.Header); err != nil {
		return nil, err
	}

	// Set block-end tx context so that system-call I/O (withdrawals, EIP-7002,
	// EIP-7251, etc.) is recorded at TxIndex = len(userTxns), matching the
	// validator path (exec3_parallel.go: ts.WithTxContext(finalVersion.BlockNum, finalVersion.TxIndex)).
	cur := state.AcquireExec(ts.StateReader(), ts.BlockState(), ba.Header.Number.Uint64(), len(ba.Txns))
	defer state.ReleaseExec(cur)
	block, ba.Requests, err = protocol.FinalizeBlockExecution(ba.cfg.Engine, ba.Header, ba.Txns, ba.Uncles,
		ba.cfg.ChainConfig, cur, ba.Receipts, ba.Withdrawals, chainReader, true, logger)
	if err != nil {
		return nil, fmt.Errorf("cannot finalize block execution: %w", err)
	}

	// Note: NewBlock (called by FinalizeBlockExecution) copies the header,
	// so we must modify the block's header directly, not ba.Header.
	header := block.HeaderNoCopy()
	writes, err := cur.FinalizedWrites(ba.blockRules)
	if err != nil {
		return nil, err
	}
	// Record finalize system call I/O (EIP-7002, EIP-7251, etc.)
	ba.recordPhase(cur, writes)
	// Publish finalize-phase writes to the versionMap, mirroring the init and
	// per-tx phases: the versioned commit loop normalizes each phase against the
	// map and prefers the map value, so a finalize update to an address already
	// written earlier in the block (fee recipient, withdrawal target) must be
	// visible there or the commit reuses the stale pre-finalize value.
	cur.FlushWritesToVersionMap(writes)
	if ba.balBuilder != nil {
		ba.BlockAccessList = ba.balBuilder.Build()
		if ba.cfg.ChainConfig.IsEIPEnabled(7928, header.Time) {
			balHash := ba.BlockAccessList.Hash()
			header.BlockAccessListHash = &balHash
		}
	}

	return block, nil
}
