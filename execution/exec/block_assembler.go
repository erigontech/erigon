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

// ErrTxnNotIncluded reports a transaction an assembly with
// RequireAllTransactions could not include.
var ErrTxnNotIncluded = errors.New("transaction not included")

// txnNotIncludedError matches ErrTxnNotIncluded without changing the message
// of the error it wraps.
type txnNotIncludedError struct{ error }

func (e txnNotIncludedError) Is(target error) bool { return target == ErrTxnNotIncluded }
func (e txnNotIncludedError) Unwrap() error        { return e.error }

type AssemblerCfg struct {
	ChainConfig            *chain.Config
	Engine                 rules.Engine
	BlockReader            dbservices.FullBlockReader
	RequireAllTransactions bool
	RunToCompletion        bool
	// A transaction can pass the nonce filter but lose its predecessor during execution.
	OnNonceTooHigh func(types.Transaction)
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
	// Budget, when set, bounds the block's transactions beside its RLP size.
	Budget *TxnsBudget

	headerRlpSize         *int
	withdrawalsRlpSize    *int
	unclesRlpSize         *int
	txnsRlpSize           int
	txnsRlpSizeCalculated int
	budgetUsed            int
}

// TxnsBudget bounds a block's transactions by a measure of the caller's,
// Size, which must be set: their Size summed stays within Limit.
type TxnsBudget struct {
	Size  func(types.Transaction) int
	Limit int
}

func (mb *AssembledBlock) AddTxn(txn types.Transaction) {
	mb.Txns = append(mb.Txns, txn)
	s := txn.EncodingSize()
	s += rlp.ListPrefixLen(s)
	mb.txnsRlpSize += s
	mb.txnsRlpSizeCalculated++
	if mb.Budget != nil {
		mb.budgetUsed += mb.Budget.Size(txn)
	}
}

// AvailableRlpSpace returns the bytes left for transactions once
// withAdditional are added: within the block's RLP size limit and, when set,
// its Budget.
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
	space := maxSize - blockSize
	if mb.Budget != nil {
		left := mb.Budget.Limit - mb.budgetUsed
		for _, txn := range withAdditional {
			left -= mb.Budget.Size(txn)
		}
		space = min(space, left)
	}
	return space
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
	// Keep the version map current even when finalization updates an account
	// that an earlier transaction already wrote.
	ts.FlushWritesToVersionMap(writes)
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
		{address: cfg.GetWithdrawalRequestContract(), maxRequests: 16, slotsPerRequest: 3},
		{address: cfg.GetConsolidationRequestContract(), maxRequests: 2, slotsPerRequest: 4},
		{address: cfg.GetBuilderDepositContract(), maxRequests: 64, slotsPerRequest: 6},
		{address: cfg.GetBuilderExitContract(), maxRequests: 16, slotsPerRequest: 3},
		{address: cfg.GetValidatorPQRegistrationContract(), maxRequests: 1024, slotsPerRequest: 5},
		{address: cfg.GetBuilderPQRegistrationContract(), maxRequests: 1024, slotsPerRequest: 4},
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
		var pending uint256.Int
		pending.Sub(&tail, &head)
		dequeueCount := q.maxRequests
		if pending.LtUint64(dequeueCount) {
			dequeueCount = pending.Uint64()
		}
		var firstSlot uint256.Int
		firstSlot.Mul(&head, uint256.NewInt(q.slotsPerRequest))
		firstSlot.AddUint64(&firstSlot, dataStart)
		ba.balBuilder.Reserve(q.address, firstSlot, dequeueCount*q.slotsPerRequest)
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
	return nil
}

// A rejected transaction may have already drawn gas from the pool. Rebuild
// the execution, state and blob gas budgets independently from the cumulative
// counters. These count only included transactions, even if they revert.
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
	inclusionError := func(txn types.Transaction, err error) error {
		return txnNotIncludedError{fmt.Errorf("transaction %d (%s): %w", len(ba.Txns), txn.Hash(), err)}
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

		// All batches share one execution grace period after getPayload.
		// The grace period does not apply to explicit transaction lists or
		// builds run to completion.
		if ba.interruptGraceExpired() {
			return coalescedLogs, true, nil
		}
		if !ba.cfg.RequireAllTransactions && !ba.cfg.RunToCompletion && interrupt != nil && interrupt.Load() && ba.interruptedAt.IsZero() {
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

		bound, err := protocol.BindTxGas(ba.cfg.Engine, ba.cfg.ChainConfig.IsAmsterdam(header.Time), txn, gasPool)
		if err != nil {
			if ba.cfg.RequireAllTransactions {
				return coalescedLogs, true, inclusionError(txn, err)
			}
			logger.Debug(fmt.Sprintf("[%s] Could not bind transaction gas", logPrefix), "hash", txn.Hash(), "err", err)
			continue
		}
		txn = bound

		rlpSpacePostTxn := ba.AvailableRlpSpace(ba.cfg.ChainConfig, txn)
		if rlpSpacePostTxn < 0 {
			if ba.cfg.RequireAllTransactions {
				return coalescedLogs, true, inclusionError(txn, errors.New("exceeds block RLP size limit"))
			}
			rlpSpacePreTxn := ba.AvailableRlpSpace(ba.cfg.ChainConfig)
			logger.Debug(
				fmt.Sprintf("[%s] Skipping transaction since it does not fit in the space left", logPrefix),
				"hash", txn.Hash(),
				"pre", rlpSpacePreTxn,
				"post", rlpSpacePostTxn,
			)
			continue
		}

		from, err := txn.Sender(*signer)
		if err != nil {
			if ba.cfg.RequireAllTransactions {
				return coalescedLogs, true, inclusionError(txn, err)
			}
			logger.Warn(fmt.Sprintf("[%s] Could not recover transaction sender", logPrefix), "hash", txn.Hash(), "err", err)
			continue
		}

		if txn.Protected() && !ba.cfg.ChainConfig.IsSpuriousDragon(header.Number.Uint64()) {
			if ba.cfg.RequireAllTransactions {
				return coalescedLogs, true, inclusionError(txn, errors.New("replay protection is not active"))
			}
			logger.Debug(fmt.Sprintf("[%s] Ignoring replay protected transaction", logPrefix), "hash", txn.Hash(), "eip155", ba.cfg.ChainConfig.SpuriousDragonBlock)
			continue
		}

		// Only included transactions advance the BAL index. Keep writes and
		// cumulative gas local until the candidate fits.
		cur := state.AcquireExec(ts.StateReader(), ts.BlockState(), header.Number.Uint64(), len(ba.Txns))
		gasAfterTxn := ba.gasUsed
		var postProcess func() error
		if p, ok := ba.cfg.Engine.(rules.TxPostProcessor); ok {
			postProcess = func() error {
				// txn takes the spare slot AddTxn fills next; Txns is the assembler's own.
				return p.PostProcessTx(ba.cfg.ChainConfig, cur, append(ba.Txns, txn), len(ba.Txns))
			}
		}
		receipt, err := protocol.ApplyTransactionPostProcessed(ba.cfg.ChainConfig, protocol.GetHashFn(header, getHeader),
			ba.cfg.Engine, coinbase, gasPool, cur, header, txn, &gasAfterTxn, *vmConfig, postProcess)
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
				if ba.cfg.OnNonceTooHigh != nil {
					ba.cfg.OnNonceTooHigh(txn)
				}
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
			ba.balRejectedGas += gasAfterTxn.BlockExecution - ba.gasUsed.BlockExecution
			logger.Debug(
				fmt.Sprintf("[%s] Skipping transaction that exceeds the remaining BAL budget", logPrefix),
				"block", header.Number.Uint64(), "hash", txn.Hash(),
				"currentItems", ba.balBuilder.ItemCount(), "reservedItems", reservedItems, "maxItems", maxItems,
				"rejectedExecutionGas", ba.balRejectedGas,
			)
			// EndTransaction already copied the logs into the shared block state.
			// Releasing the candidate's state leaves those copies behind, so remove
			// them explicitly to preserve the next transaction's log indices.
			cur.BlockState().Receipts().TruncateLogs(int(receipt.FirstLogIndexWithinBlock))
			state.ReleaseExec(cur)
			if ba.balRejectedGas >= header.GasLimit {
				return coalescedLogs, true, nil
			}
			gasPool = ba.remainingGasPool()
			continue
		}
		ba.recordPhase(cur, writes)
		state.ReleaseExec(cur)
		ba.gasUsed = gasAfterTxn
		protocol.SetGasUsed(header, &ba.gasUsed)
		ba.AddTxn(txn)
		ba.Receipts = append(ba.Receipts, receipt)
		logger.Trace(fmt.Sprintf("[%s] Added transaction", logPrefix), "hash", txn.Hash(), "sender", from, "nonce", txn.GetNonce(), "payload", ba.PayloadId)
		coalescedLogs = append(coalescedLogs, receipt.Logs...)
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
	ba.recordPhase(cur, writes)
	if ba.balBuilder != nil {
		ba.BlockAccessList = ba.balBuilder.Build()
		if ba.cfg.ChainConfig.IsEIPEnabled(7928, header.Time) {
			balHash := ba.BlockAccessList.Hash()
			header.BlockAccessListHash = &balHash
		}
	}

	return block, nil
}
