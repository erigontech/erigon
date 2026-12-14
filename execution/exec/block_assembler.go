package exec

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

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
	cfg        AssemblerCfg
	balIO      *state.VersionedIO // nil when the block carries no access list
	balBuilder *state.BlockAccessListBuilder
	balReserve uint64
	writeSets  []*state.WriteSet // per-phase writes, applied by the builder in order
	blockRules *chain.Rules
	gasUsed    protocol.GasUsed // EIP-8037: cumulative per-dimension gas across AddTransactions calls
}

func (ba *BlockAssembler) CumulativeGasUsed() protocol.GasUsed { return ba.gasUsed }

func NewBlockAssembler(cfg AssemblerCfg, block *AssembledBlock) *BlockAssembler {
	ba := &BlockAssembler{AssembledBlock: block, cfg: cfg}
	if ba.HasBAL() {
		ba.balIO = &state.VersionedIO{}
	}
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

// recordPhase keeps a finished phase's writes for the builder and, for a block with an access list, its I/O.
func (ba *BlockAssembler) recordPhase(ts *state.TransactionState, writes *state.WriteSet) {
	ba.writeSets = append(ba.writeSets, writes)
	if ba.balIO != nil {
		ts.MergeTxIOInto(ba.balIO, writes)
	}
}

// Only the parent backlog needs a reservation. Requests added by transactions
// in this block already put their data slots in the BAL when they are enqueued.
func (ba *BlockAssembler) finalizationBALReserve(reader state.StateReader) (uint64, error) {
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
	// Each queue touches its address and four slots (excess, count, head, tail).
	headKey := accounts.InternKey(common.Hash{31: 2})
	tailKey := accounts.InternKey(common.Hash{31: 3})
	items := uint64(len(ba.Withdrawals) + 5*len(queues))
	for _, q := range queues {
		tail, _, err := reader.ReadAccountStorage(q.address, tailKey)
		if err != nil {
			return 0, err
		}
		if tail.IsZero() {
			continue
		}
		head, _, err := reader.ReadAccountStorage(q.address, headKey)
		if err != nil {
			return 0, err
		}
		pending := tail.Sub(&tail, &head)
		count := q.maxRequests
		if pending.LtUint64(count) {
			count = pending.Uint64()
		}
		items += count * q.slotsPerRequest
	}
	return items, nil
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
	ba.recordPhase(cur, writes)
	// Explicit lists must be included in full and are checked against the final BAL.
	if ba.blockRules.IsBogota && ba.blockRules.IsEIPEnabled(7928) && !ba.cfg.RequireAllTransactions {
		ba.balReserve, err = ba.finalizationBALReserve(ts.StateReader())
		if err != nil {
			return err
		}
		ba.balBuilder = state.NewBlockAccessListBuilder()
		ba.balBuilder.Add(cur.TxnIndex(), cur.Reads(), writes)
	}
	// Publish block-init writes (EIP-4788, etc.) to the versionMap so the first tx observes them.
	cur.FlushWritesToVersionMap(writes)
	return nil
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
	// EIP-8037: execution and state gas pools deplete independently. The
	// builder calls AddTransactions repeatedly with batches from the txpool,
	// so each call must initialise both dimensions from their own cumulative
	// usage. Seeding both from BlockExecution only would over-inflate the
	// state pool whenever state gas has run ahead of execution gas.
	blobBudget := uint64(0)
	if header.BlobGasUsed != nil {
		blobBudget = ba.cfg.ChainConfig.GetMaxBlobGasPerBlock(header.Time) - *header.BlobGasUsed
	}
	gasPool := protocol.NewBlockGasPool(
		header.GasLimit-ba.gasUsed.BlockExecution,
		header.GasLimit-ba.gasUsed.BlockState,
		blobBudget,
	)
	signer := types.MakeSigner(ba.cfg.ChainConfig, header.Number.Uint64(), header.Time)

	var coalescedLogs types.Logs
	applyTx := func(txn types.Transaction, cur *state.TransactionState, gasUsed *protocol.GasUsed) (*types.Receipt, error) {
		// EIP-8037: execution and state gas pool dimensions can deplete
		// independently — execution-time state-gas (e.g. CREATE code deposit)
		// is not visible to the txpool's intrinsic-state-gas filter and may
		// drain the state pool faster than the execution pool. Snapshot both
		// dimensions so a failed-inclusion restore puts each one back.
		executionGasSnap := gasPool.ExecutionGasAvailable()
		stateGasSnap := gasPool.StateGasAvailable()
		blobGasSnap := gasPool.BlobGas()

		receipt, err := protocol.ApplyTransaction(ba.cfg.ChainConfig, protocol.GetHashFn(header, getHeader),
			ba.cfg.Engine, coinbase, gasPool, cur, header, txn, gasUsed, *vmConfig)
		if err != nil {
			gasPool = protocol.NewBlockGasPool(executionGasSnap, stateGasSnap, blobGasSnap)
		}
		return receipt, err
	}

	var stopped *time.Ticker
	defer func() {
		if stopped != nil {
			stopped.Stop()
		}
	}()

	minTxGas := mdgas.MinTxGas(ba.cfg.ChainConfig.IsAmsterdam(header.Time))

	done := false

LOOP:
	for _, txn := range txns {
		// see if we need to stop now
		if stopped != nil {
			select {
			case <-stopped.C:
				done = true
				break LOOP
			default:
			}
		}

		if err := common.Stopped(ctx.Done()); err != nil {
			return nil, true, err
		}

		// Explicit lists must finish before a result can be returned. Their build
		// context still handles cancellation and the build timeout.
		if !ba.cfg.RequireAllTransactions && interrupt != nil && interrupt.Load() && stopped == nil {
			logger.Debug("Transaction adding was requested to stop", "payload", ba.PayloadId)
			// ensure we run for at least 500ms after the request to stop comes in from GetPayload
			stopped = time.NewTicker(500 * time.Millisecond)
		}
		// Transactions can have a zero state gas limit, so only the execution
		// pool bounds this early exit.
		if gasPool.Gas() < minTxGas {
			if ba.cfg.RequireAllTransactions {
				return coalescedLogs, true, inclusionError(txn, protocol.ErrGasLimitReached)
			}
			logger.Debug(fmt.Sprintf("[%s] Not enough gas for further transactions", logPrefix), "have", gasPool, "want", minTxGas)
			done = true
			break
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

		// Execute the transaction on its own per-transaction state over the shared
		// block store; a rejected tx is dropped simply by releasing it.
		cur := state.AcquireExec(ts.StateReader(), ts.BlockState(), header.Number.Uint64(), txnIdx)
		gasUsed := ba.gasUsed
		receipt, err := applyTx(txn, cur, &gasUsed)
		if err == nil {
			writes, ioErr := cur.FinalizedWrites(ba.blockRules)
			if ioErr != nil {
				state.ReleaseExec(cur)
				return coalescedLogs, true, ioErr
			}
			if ba.balBuilder != nil {
				ba.balBuilder.Add(txnIdx, cur.Reads(), writes)
				if ba.balBuilder.ItemCount()+ba.balReserve > header.GasLimit/types.BalItemCost {
					// The incremental list includes this candidate. Rebuild from
					// accepted phases only when we hit the limit.
					ba.balBuilder = nil
					cur.BlockState().Receipts().TruncateLogs(int(receipt.FirstLogIndexWithinBlock))
					state.ReleaseExec(cur)
					return coalescedLogs, true, nil
				}
			}
			ba.recordPhase(cur, writes)
			cur.FlushWritesToVersionMap(writes)
			ba.gasUsed = gasUsed
			protocol.SetGasUsed(header, &ba.gasUsed)
			ba.AddTxn(txn)
			ba.Receipts = append(ba.Receipts, receipt)
		} else if ba.cfg.RequireAllTransactions {
			state.ReleaseExec(cur)
			return coalescedLogs, true, inclusionError(txn, err)
		}
		state.ReleaseExec(cur)
		switch {
		case errors.Is(err, protocol.ErrGasLimitReached):
			logger.Debug(fmt.Sprintf("[%s] Gas limit exceeded for env block", logPrefix), "hash", txn.Hash(), "sender", from)
		case errors.Is(err, protocol.ErrNonceTooLow):
			logger.Debug(fmt.Sprintf("[%s] Skipping transaction with low nonce", logPrefix), "hash", txn.Hash(), "sender", from, "nonce", txn.GetNonce(), "err", err)
		case errors.Is(err, protocol.ErrNonceTooHigh):
			logger.Debug(fmt.Sprintf("[%s] Skipping transaction with high nonce", logPrefix), "hash", txn.Hash(), "sender", from, "nonce", txn.GetNonce())
		case err == nil:
			logger.Trace(fmt.Sprintf("[%s] Added transaction", logPrefix), "hash", txn.Hash(), "sender", from, "nonce", txn.GetNonce(), "payload", ba.PayloadId)
			coalescedLogs = append(coalescedLogs, receipt.Logs...)
			txnIdx++
		default:
			logger.Debug(fmt.Sprintf("[%s] Skipping transaction", logPrefix), "hash", txn.Hash(), "sender", from, "err", err)
		}
	}

	return coalescedLogs, done, nil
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
	if ba.HasBAL() {
		if ba.balBuilder == nil {
			ba.balBuilder = state.NewBlockAccessListBuilder()
		}
		ba.balBuilder.AddRemaining(ba.balIO)
		ba.BlockAccessList = ba.balBuilder.Build()
		if ba.cfg.ChainConfig.IsEIPEnabled(7928, header.Time) {
			balHash := ba.BlockAccessList.Hash()
			header.BlockAccessListHash = &balHash
		}
	}

	return block, nil
}
