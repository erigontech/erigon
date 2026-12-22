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

package exec

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// TxResult is the ouput of the task execute process
type TxResult struct {
	*TxTask
	ExecutionResult evmtypes.ExecutionResult
	Err             error
	// Operational reports that Err is an execution infrastructure failure, not a block-validity verdict.
	Operational bool
	Coinbase    accounts.Address
	TxIn        state.ReadSet
	TxOut       *state.WriteSet

	Receipt *types.Receipt
	Logs    []*types.Log

	TraceFroms map[accounts.Address]struct{}
	TraceTos   map[accounts.Address]struct{}

	// Dep is the highest predecessor TxIndex this tx read as an in-flight or
	// mid-execution-changed value (state.TransactionState.dep). >= 0 means the
	// tx's reads were not against a single settled snapshot — an intra-tx
	// read-consistency failure the version-set validator can't express — so the
	// tx must re-execute once that predecessor commits. It is a validation
	// verdict (a blocker to wait for), not an execution error. UnknownDep (< 0)
	// means every read was settled.
	Dep int

	// Duration is the wall-clock time the worker spent in Execute, for the
	// parallel executor's occupancy accounting and per-tx profiling.
	Duration time.Duration
}

func (r *TxResult) compare(other *TxResult) int {
	return r.TxTask.compare(other.TxTask)
}

func (r *TxResult) isNil() bool {
	return r == nil
}

func (r *TxResult) CreateNextReceipt(prev *types.Receipt) (*types.Receipt, error) {
	txIndex := r.Version().TxIndex

	if txIndex < 0 || r.IsBlockEnd() {
		return nil, nil
	}

	var cumulativeGasUsed uint64
	var firstLogIndex uint32
	if txIndex > 0 {
		if prev != nil {
			cumulativeGasUsed = prev.CumulativeGasUsed
			firstLogIndex = prev.FirstLogIndexWithinBlock + uint32(len(prev.Logs))
		}
	}

	cumulativeGasUsed += r.ExecutionResult.ReceiptGasUsed

	var err error
	r.Receipt, err = r.CreateReceipt(txIndex, cumulativeGasUsed, firstLogIndex)
	return r.Receipt, err
}

func (r *TxResult) CreateReceipt(txIndex int, cumulativeGasUsed uint64, firstLogIndex uint32) (*types.Receipt, error) {
	types.Logs(r.Logs).Reindex(firstLogIndex)

	blockNum := r.Version().BlockNum
	receipt := &types.Receipt{
		BlockNumber:              uint256.NewInt(blockNum),
		BlockHash:                r.BlockHash(),
		TransactionIndex:         uint(txIndex),
		Type:                     r.TxType(),
		GasUsed:                  r.ExecutionResult.ReceiptGasUsed,
		BlobGasUsed:              r.Tx().GetBlobGas(),
		CumulativeGasUsed:        cumulativeGasUsed,
		TxHash:                   r.TxHash(),
		Payer:                    r.ExecutionResult.Payer,
		FrameReceipts:            r.ExecutionResult.FrameReceipts,
		FirstLogIndexWithinBlock: firstLogIndex,
	}
	receipt.SetLogs(r.Logs)

	for _, l := range receipt.Logs {
		l.TxHash = receipt.TxHash
		l.BlockNumber = hexutil.Uint64(blockNum)
		l.BlockHash = receipt.BlockHash
	}
	if r.ExecutionResult.Failed() {
		receipt.Status = types.ReceiptStatusFailed
	} else {
		receipt.Status = types.ReceiptStatusSuccessful
	}

	// if the transaction created a contract, store the creation address in the receipt.
	txMessage, err := r.TxMessage()
	if err != nil {
		return nil, err
	}

	if txMessage != nil && r.Tx().IsContractDeploy() {
		txSender, err := r.TxSender()
		if err != nil {
			return nil, err
		}
		receipt.ContractAddress = types.CreateAddress(txSender.Value(), r.Tx().GetNonce())
	}

	return receipt, nil
}

type BlockResult struct {
	Complete bool
	Receipts types.Receipts
}

type ApplyMessage func(evm *vm.EVM, msg protocol.Message, gp *protocol.GasPool, refunds bool, gasBailout bool) (*evmtypes.ExecutionResult, error)

// BlockContext is the per-block configuration shared by every task of a block: the
// immutable block inputs, the execution mode, and the block's shared store. It is
// built once and embedded (by pointer) into each TxTask, and so into each TxResult,
// giving a config -> task -> result flow without copying the block fields per tx.
type BlockContext struct {
	Header          *types.Header
	Txs             types.Transactions
	Uncles          []*types.Header
	Withdrawals     types.Withdrawals
	EvmBlockContext evmtypes.BlockContext
	// HistoryExecution routes reads through the history reader (catch-up before the
	// committed txNum) instead of the state reader.
	HistoryExecution bool

	Hooks  *tracing.Hooks
	Config *chain.Config
	Engine rules.Engine
	Logger log.Logger

	// BlockState is the block's shared store the per-run state is constructed over,
	// or nil for a standalone run that uses a private store. A non-nil BlockState
	// selects the parallel execution mode: fee calculation and PostApplyMessage are
	// deferred to the apply loop and the read-dependency verdict is carried out of Execute.
	BlockState *state.BlockState

	rules *chain.Rules
}

// TxTask is one transaction, or the init or end of a block, run by an execution worker.
type TxTask struct {
	*BlockContext
	TxNum   uint64
	TxIndex int // -1 for block initialisation

	Trace bool

	// Index and Incarnation are the parallel executor's per-dispatch fields; zero on
	// serial, historical and standalone runs.
	Index       int
	Incarnation state.Incarnation

	message      *types.Message
	signer       *types.Signer
	dependencies []int
	// blockGas is the gas the block has left before a message that takes its
	// gas from the block, once BindBlockGas knows it. Boxed so that a TxTask
	// stays copyable.
	blockGas *atomic.Pointer[uint64]
}

// NewTask builds the per-transaction task the executor runs: the shared block config
// plus this tx's position. The executor constructs tasks this way as it initializes a
// block, so TxTask is never assembled field-by-field outside the exec package.
func (bc *BlockContext) NewTask(txNum uint64, txIndex int) *TxTask {
	// Workers share bc, so the rules are cached here, before any task is published.
	if bc.rules == nil {
		bc.rules = bc.EvmBlockContext.Rules(bc.Config)
	}
	return &TxTask{BlockContext: bc, TxNum: txNum, TxIndex: txIndex, blockGas: new(atomic.Pointer[uint64])}
}

func (t *TxTask) compare(other *TxTask) int {
	switch {
	case t.Version().TxNum > other.Version().TxNum:
		return 1
	case t.Version().TxNum < other.Version().TxNum:
		return -1
	default:
		return 0
	}
}

func (t *TxTask) isNil() bool {
	return t == nil
}

func (t *TxTask) Tx() types.Transaction {
	if t.TxIndex < 0 || t.TxIndex >= len(t.Txs) {
		return nil
	}
	return t.Txs[t.TxIndex]
}

func (t *TxTask) TxType() uint8 {
	return t.Tx().Type()
}

func (t *TxTask) TxHash() common.Hash {
	if t.TxIndex < 0 || t.TxIndex >= len(t.Txs) {
		return common.Hash{}
	}
	return t.Tx().Hash()
}

func (t *TxTask) TxSender() (accounts.Address, error) {
	if t.TxIndex < 0 || t.TxIndex >= len(t.Txs) {
		return accounts.NilAddress, nil
	}
	if sender, ok := t.Tx().GetSender(); ok {
		return sender, nil
	}
	if t.signer == nil {
		t.signer = types.MakeSigner(t.Config, t.BlockNumber(), t.Header.Time)
	}
	sender, err := t.Tx().Sender(*t.signer)
	if err != nil {
		return accounts.NilAddress, fmt.Errorf("%w: error recovering sender for tx=%x, %w", rules.ErrInvalidBlock, t.TxHash(), err)
	}
	log.Warn("[Execution] expensive lazy sender recovery", "blockNum", t.BlockNumber(), "txIdx", t.TxIndex)
	return sender, nil
}

// ChargesSenderAtValidation reports whether this run skips the sender charge (nonce, gas, value) and validation applies it.
func (t *TxTask) ChargesSenderAtValidation(incarnation int) bool {
	if incarnation != 0 || t.Config.Aura != nil || t.Rules().IsAmsterdam {
		return false
	}
	txn := t.Tx()
	// Registered types may define their own sender rules, such as minting
	// their value, which the deferred charge does not model.
	isPlain := txn != nil && len(txn.GetAuthorizations()) == 0 &&
		len(txn.GetBlobHashes()) == 0 && txn.Type() != types.FrameTxType && !types.IsRegisteredTxType(txn.Type())
	if !isPlain {
		return false
	}
	sender, err := t.TxSender()
	senderOnlyPays := err == nil && !sender.IsNil() && sender.Value() != t.Header.Coinbase && (txn.GetTo() == nil || sender.Value() != *txn.GetTo())
	return senderOnlyPays
}

func (t *TxTask) TxMessage() (*types.Message, error) {
	if t.message == nil {
		if tx := t.Tx(); tx != nil {
			if _, err := t.TxSender(); err != nil {
				return nil, err
			}
			if t.signer == nil {
				t.signer = types.MakeSigner(t.Config, t.BlockNumber(), t.Header.Time)
			}
			message, err := tx.AsMessage(*t.signer, t.Header.BaseFee, t.Rules())
			if err != nil {
				return nil, err
			}

			t.message = message
		}
	}

	return t.message, nil
}

func (t *TxTask) TracingHooks() *tracing.Hooks {
	return t.Hooks
}

func (t *TxTask) BlockNumber() uint64 {
	if t.Header == nil {
		return 0
	}
	return t.Header.Number.Uint64()
}

func (t *TxTask) BlockHash() common.Hash {
	if t.Header == nil {
		return common.Hash{}
	}
	return t.Header.Hash()
}

func (t *TxTask) ParentHash() common.Hash {
	if t.Header == nil {
		return common.Hash{}
	}
	return t.Header.ParentHash
}

func (t *TxTask) BlockRoot() common.Hash {
	if t.Header == nil {
		return common.Hash{}
	}
	return t.Header.Root
}

func (t *TxTask) BlockHeader() *types.Header {
	return t.Header
}

func (t *TxTask) BlockTime() uint64 {
	if t.Header == nil {
		return 0
	}
	return t.Header.Time
}

func (t *TxTask) BlockGasLimit() uint64 {
	if t.Header == nil {
		return 0
	}
	return t.Header.GasLimit
}

func (t *TxTask) Rules() *chain.Rules {
	if t.rules != nil {
		return t.rules
	}
	return t.EvmBlockContext.Rules(t.Config)
}

func (t *TxTask) ResetTx(txNum uint64, txIndex int) {
	t.TxNum = txNum
	t.TxIndex = txIndex
	t.message = nil
	t.signer = nil
	t.dependencies = nil
	if t.blockGas != nil {
		t.blockGas.Store(nil)
	}
}

func (t *TxTask) GasPool() *protocol.GasPool {
	// Workers can't share the block gas pool (SubGas races on speculative
	// depletion), so hand out a fresh per-invocation pool sized to the block
	// limit. Returning nil would make preCheck's CheckBlockGasInclusion no-op,
	// letting a tx that alone exceeds the block limit slip past and fail later
	// with the wrong error variant. Cross-tx
	// depletion is still caught post-execution against the shared pool.
	if t.Header == nil || t.Config == nil {
		return nil
	}
	gasLimit := t.Header.GasLimit
	if left := t.boundGas(); left != nil {
		gasLimit = *left
	}
	return protocol.NewGasPool(gasLimit, t.Config.GetMaxBlobGasPerBlock(t.Header.Time))
}

// BindBlockGas records the gas the block's pool gp leaves before the task, the
// largest limit gp admits, when the task's message takes its gas from the
// block; later executions get a pool of that gas. It reports whether the last
// execution ran with other gas, which the per-invocation pool of the block
// limit gives before binding.
func (t *TxTask) BindBlockGas(gp *protocol.GasPool) (stale bool, err error) {
	msg, err := t.TxMessage()
	if err != nil || msg == nil || !msg.GasFromBlock() {
		return false, err
	}
	left := protocol.MaxInclusionGas(gp, t.Rules().IsAmsterdam, false)
	executed := t.BlockGasLimit()
	if prev := t.blockGas.Swap(&left); prev != nil {
		executed = *prev
	}
	return min(msg.Gas(), executed) != min(msg.Gas(), left), nil
}

// InclusionGas is the gas the task's transaction reserves in its block: its
// gas limit or, once bound by BindBlockGas, the gas its message executes with.
func (t *TxTask) InclusionGas() uint64 {
	gas := t.Tx().GetGasLimit()
	if left := t.boundGas(); left != nil {
		gas = min(gas, *left)
	}
	return gas
}

func (t *TxTask) boundGas() *uint64 {
	if t.blockGas == nil {
		return nil
	}
	return t.blockGas.Load()
}

func (t *TxTask) Version() state.Version {
	return state.Version{BlockNum: t.BlockNumber(), TxNum: t.TxNum, TxIndex: t.TxIndex, Incarnation: t.Incarnation}
}

// BlockStartTxNum reads only the task's stable identity, so the coordinator can
// call it on an in-flight task without racing the worker's Incarnation bumps.
func (t *TxTask) BlockStartTxNum() uint64 {
	return state.Version{TxNum: t.TxNum, TxIndex: t.TxIndex}.BlockStartTxNum()
}

func (t *TxTask) Dependencies() []int {
	if dbg.UseTxDependencies {
		if t.dependencies == nil && t.Engine != nil {
			t.dependencies = []int{}

			blockDependencies := t.Engine.TxDependencies(t.Header)

			if t.TxIndex > 0 && len(blockDependencies) > t.TxIndex {
				t.dependencies = append(t.dependencies, blockDependencies[t.TxIndex]...)
			}
		}
	}

	return t.dependencies
}

func (t *TxTask) IsBlockEnd() bool {
	return t.TxIndex == len(t.Txs)
}

func (t *TxTask) IsHistoric() bool {
	return t.HistoryExecution
}

func (t *TxTask) Reads(ts *state.TransactionState) state.ReadSet {
	return ts.Reads()
}

// Reset configures evm/ts for this task. The per-run state is acquired already bound to
// this task's (blockNum, txIndex) context, so Reset only does the EVM block/tx setup.
func (t *TxTask) Reset(evm *vm.EVM, ts *state.TransactionState) error {
	if t.TxIndex == -1 {
		evm.Context.GetHash = t.EvmBlockContext.GetHash
	}
	if t.TxIndex != -1 && !t.IsBlockEnd() {
		vmCfg := vm.Config{Tracer: t.TracingHooks()}
		msg, err := t.TxMessage()
		if err != nil {
			return err
		}

		var txContext evmtypes.TxContext
		if msg != nil {
			txContext = protocol.NewEVMTxContext(msg)
		}
		evm.ResetBetweenBlocks(t.EvmBlockContext, txContext, ts, vmCfg, t.Rules())
		evm.RecordTraceAddresses()
	}

	if t.BlockState != nil {
		// Point the per-task reader at this task's block: it reads finished-but-uncommitted
		// blocks < this one in front of the raw base.
		if r, ok := ts.StateReader().(*state.PrevBlockReader); ok {
			r.SetBlock(t.BlockNumber())
		}
		// A history reader at the task's own txNum already holds the writes of the block's earlier
		// tasks, which the version map supplies; reading where the block's first task starts keeps
		// the origins it seeds the same for every task.
		if h, ok := state.HistoryReaderOf(ts.StateReader()); ok {
			h.SetTxNum(t.TxNum - uint64(t.Index))
		}
		ts.SetVersion(t.Incarnation)
	}

	return nil
}

func (t *TxTask) Execute(evm *vm.EVM,
	engine rules.Engine,
	genesis *types.Genesis,
	ts *state.TransactionState,
	chainConfig *chain.Config,
	chainReader rules.ChainReader,
	dirs datadir.Dirs,
) *TxResult {
	var result TxResult

	if t.BlockState != nil {
		// Don't run PostApplyMessage during the state transition; the apply loop
		// handles it in finalize.
		postApplyMessage := evm.Context.PostApplyMessage
		evm.Context.PostApplyMessage = nil
		defer func() { evm.Context.PostApplyMessage = postApplyMessage }()
	}

	ts.SetTrace(t.Trace)

	rules := t.Rules()

	var err error
	header := t.Header
	//fmt.Printf("txNum=%d blockNum=%d history=%t\n", t.TxNum, t.BlockNum, t.HistoryExecution)

	switch {
	case t.TxIndex == -1:
		if t.BlockNumber() == 0 {

			//fmt.Printf("txNum=%d, blockNum=%d, Genesis\n", t.TxNum, t.BlockNum)
			if genesis != nil {
				var genesisTs *state.TransactionState
				_, genesisTs, err = genesiswrite.GenesisToBlock(genesis)
				if err != nil {
					panic(err)
				}
				// Deferred, not closed here: the result's read/write sets are taken
				// from this state after the switch.
				defer genesisTs.Close()
				ts = genesisTs
			}
			// For Genesis, rules should be empty, so that empty accounts can be included
			rules = &chain.Rules{}
			break
		}

		getHash := evm.Context.GetHash
		if getHash == nil {
			getHash = protocol.GetHashFnFromChain(header, chainReader)
		}
		// Block initialisation
		// fmt.Printf("txNum=%d, blockNum=%d, initialisation of the block\n", t.TxNum, t.BlockNum)
		syscall := func(contract accounts.Address, data []byte, ts *state.TransactionState, header *types.Header, constCall bool) ([]byte, error) {
			// Block initialisation runs between transactions, so the worker's EVM is
			// free: reuse it instead of building one per system call.
			ret, err := protocol.SysCallContractWithEVM(evm, contract, data, chainConfig, ts, header, engine, constCall /* constCall */, evm.Config(), getHash)
			return ret, err
		}
		result.Err = engine.Initialize(chainConfig, chainReader, header, ts, syscall, t.Logger, nil)
	case t.IsBlockEnd():
		if t.BlockNumber() == 0 {
			break
		}

		result.TraceTos = map[accounts.Address]struct{}{}
		result.TraceTos[accounts.InternAddress(t.Header.Coinbase)] = struct{}{}
		for _, uncle := range t.Uncles {
			result.TraceTos[accounts.InternAddress(uncle.Coinbase)] = struct{}{}
		}
	default:

		result.Coinbase = evm.Context.Coinbase

		// MA applytx
		result.ExecutionResult, result.Err = func() (evmtypes.ExecutionResult, error) {
			message, err := t.TxMessage()
			if err != nil {
				return evmtypes.ExecutionResult{}, err
			}

			// Apply the transaction to the current state (included in the env).
			var applyRes *evmtypes.ExecutionResult
			var applyErr error

			switch {
			case t.BlockState != nil && t.ChargesSenderAtValidation(ts.Incarnation()):
				applyRes, applyErr = protocol.ApplyMessageChargeSenderAtValidation(evm, message, t.GasPool(), engine)
			case t.BlockState != nil:
				applyRes, applyErr = protocol.ApplyMessageNoFeeBurnOrTip(evm, message, t.GasPool(), true, false, engine)
			default:
				applyRes, applyErr = protocol.ApplyMessage(evm, message, t.GasPool(), true, false, engine)
			}

			if applyErr != nil {
				return evmtypes.ExecutionResult{}, applyErr
			}

			if applyRes == nil {
				return evmtypes.ExecutionResult{}, errors.New("apply returned nil execution result")
			}

			return *applyRes, err
		}()

		// With fees deferred, finalize post-processes once it credits them.
		if result.Err == nil && t.BlockState == nil {
			result.Err = protocol.PostProcessTx(engine, chainConfig, ts, t.Txs, t.TxIndex)
		}
		if result.Err == nil {
			result.Logs = ts.GetLogs(t.TxIndex, t.TxHash(), t.BlockNumber(), t.BlockHash())
		}

	}
	// A panic recovered inside versioned transition execution is an infrastructure
	// failure, not a block-validity verdict; route it operationally like a state-read
	// error rather than letting it condemn the block as invalid.
	if result.Err != nil && errors.Is(result.Err, protocol.ErrExecPanic) && t.TxIndex >= 0 && !t.IsBlockEnd() {
		result.Operational = true
	}
	if stateErr := ts.StateReadError(); stateErr != nil && !t.IsBlockEnd() {
		result.Operational = true
		result.Err = stateErr
	}
	// Prepare the read and write sets.
	if result.Err == nil {
		// FinalizedWrites composes pre-tx state to decide EIP-161 removals and can
		// hit a read failure of its own; surface it operationally and drop the
		// write-set built from it rather than committing a wrong deletion.
		var stateErr error
		result.TxOut, stateErr = ts.FinalizedWrites(rules)
		if stateErr != nil && !t.IsBlockEnd() {
			result.Operational = true
			result.Err = stateErr
			result.TxOut = nil
		} else {
			result.TxIn = ts.Reads()
		}
	}

	if t.BlockState != nil {
		// Carry the read-dependency verdict: >= 0 means the tx read an in-flight or
		// mid-execution-changed value and must re-execute once that predecessor commits
		// — a scheduler verdict, not an execution error.
		result.Dep = ts.DepTxIndex()
	}

	return &result
}

// TxTaskQueue non-thread-safe priority-queue
type queueable[T any] interface {
	compare(other T) int
	isNil() bool
}

type Queue[T queueable[T]] []T

func (h Queue[T]) Len() int {
	return len(h)
}

func (h Queue[T]) Less(i, j int) bool {
	return h[i].compare(h[j]) < 0
}

func (h Queue[T]) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *Queue[T]) Push(a any) {
	*h = append(*h, a.(T))
}

func (h *Queue[T]) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	var none T
	old[n-1] = none
	*h = old[:n-1]
	return x
}

// QueueWithRetry is trhead-safe priority-queue of tasks - which attempt to minimize conflict-rate (retry-rate).
// Tasks may conflict and return to queue for re-try/re-exec.
// Tasks added by method `ReTry` have higher priority than tasks added by `Add`.
// Method `Add` expecting already-ordered (by priority) tasks - doesn't do any additional sorting of new tasks.
type QueueWithRetry struct {
	closed   bool
	newTasks chan *TxTask
	retires  Queue[*TxTask]
	lock     sync.Mutex
}

func NewQueueWithRetry(capacity int) *QueueWithRetry {
	return &QueueWithRetry{newTasks: make(chan *TxTask, capacity)}
}

func (q *QueueWithRetry) NewTasksLen() int {
	q.lock.Lock()
	defer q.lock.Unlock()
	return len(q.newTasks)
}

func (q *QueueWithRetry) RetriesLen() (l int) {
	q.lock.Lock()
	l = q.retires.Len()
	q.lock.Unlock()
	return l
}

func (q *QueueWithRetry) Len() (l int) { return q.RetriesLen() + q.NewTasksLen() }

// Add "new task" (which was never executed yet). May block if internal channel is full.
// Expecting already-ordered tasks.
func (q *QueueWithRetry) Add(ctx context.Context, t *TxTask) {
	q.lock.Lock()
	closed := q.closed
	newTasks := q.newTasks
	q.lock.Unlock()

	if !closed {
		select {
		case <-ctx.Done():
			return
		case newTasks <- t:
		}
	}
}

// ReTry returns failed (conflicted) task. It's non-blocking method.
// All failed tasks have higher priority than new one.
// No limit on amount of txs added by this method.
func (q *QueueWithRetry) ReTry(t *TxTask) {
	q.lock.Lock()
	if q.closed {
		q.lock.Unlock()
		return
	}
	heap.Push(&q.retires, t)
	newTasks := q.newTasks
	q.lock.Unlock()
	select {
	case newTasks <- nil:
	default:
	}
}

// Next - blocks until new task available
func (q *QueueWithRetry) Next(ctx context.Context) (*TxTask, bool) {
	task, ok := q.popNoWait()
	if ok {
		return task, true
	}
	return q.popWait(ctx)
}

func (q *QueueWithRetry) popWait(ctx context.Context) (task *TxTask, ok bool) {
	for {
		select {
		case inTask, ok := <-q.newTasks:
			if !ok {
				return q.popNoWait()
			}

			q.lock.Lock()
			if inTask != nil {
				heap.Push(&q.retires, inTask)
			}
			if q.retires.Len() > 0 {
				task = heap.Pop(&q.retires).(*TxTask)
			}
			q.lock.Unlock()
			if task != nil {
				return task, true
			}
		case <-ctx.Done():
			return q.popNoWait()
		}
	}
}

func (q *QueueWithRetry) popNoWait() (task *TxTask, ok bool) {
	q.lock.Lock()
	has := q.retires.Len() > 0
	if has { // means have conflicts to re-exec: it has higher priority than new tasks
		task = heap.Pop(&q.retires).(*TxTask)
	}
	newTasks := q.newTasks
	q.lock.Unlock()

	if has {
		return task, task != nil
	}

	// otherwise get some new task. non-blocking way. without adding to queue.
	for task == nil && len(newTasks) > 0 {
		select {
		case task, ok = <-newTasks:
			if !ok {
				return nil, false
			}
		default:
			return nil, false
		}
	}
	return task, task != nil
}

// Close safe to call multiple times
func (q *QueueWithRetry) Close() {
	q.lock.Lock()
	defer q.lock.Unlock()

	if q.closed {
		return
	}
	q.closed = true
	close(q.newTasks)
}

// ResultsQueue thread-safe priority-queue of execution results

type ResultsQueue struct {
	*PriorityQueue[*TxResult]
}

func NewResultsQueue(channelLimit, heapLimit int) *ResultsQueue {
	return &ResultsQueue{NewPriorityQueue[*TxResult](channelLimit, heapLimit)}
}

func (q ResultsQueue) FirstTxNumLocked() uint64 { return (*q.results)[0].Version().TxNum }

type ResultsQueueIter struct {
	*PriorityQueueIter[*TxResult]
}

func (q ResultsQueue) Iter() *ResultsQueueIter {
	return &ResultsQueueIter{&PriorityQueueIter[*TxResult]{q: q.PriorityQueue}}
}

func (q *ResultsQueueIter) Has(outputTxNum uint64) bool {
	q.q.RLock()
	defer q.q.RUnlock()
	return len(*q.q.results) > 0 && (*q.q.results)[0].Version().TxNum == outputTxNum
}

type PriorityQueue[T queueable[T]] struct {
	limit      int
	closed     bool
	resultCh   chan T
	addWaiters chan any
	sync.RWMutex
	results *Queue[T]
}

func NewPriorityQueue[T queueable[T]](channelLimit, heapLimit int) *PriorityQueue[T] {
	r := &PriorityQueue[T]{
		results:  &Queue[T]{},
		limit:    heapLimit,
		resultCh: make(chan T, channelLimit),
	}
	heap.Init(r.results)
	return r
}

// Add result of execution. May block when internal channel is full
func (q *PriorityQueue[T]) Add(ctx context.Context, item T) error {
	q.Lock()
	closed := q.closed
	resultCh := q.resultCh
	addWaiters := q.addWaiters
	q.addWaiters = nil
	q.Unlock()

	if addWaiters != nil {
		close(addWaiters)
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if closed {
		return errors.New("can't add to closed queue")
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case resultCh <- item: // Needs to have outside of the lock
	}

	return nil
}

func (q *PriorityQueue[T]) AwaitDrain(ctx context.Context, waitTime time.Duration) (bool, error) {
	q.Lock()
	resultCh := q.resultCh
	q.Unlock()

	if resultCh == nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var none T
		return q.Drain(ctx, none)
	}

	var waitTimer *time.Timer
	var waitChan <-chan time.Time

	if waitTime > 0 {
		waitTimer = time.NewTimer(waitTime)
		waitChan = waitTimer.C
		defer waitTimer.Stop()
	}

	select {
	case <-ctx.Done():
		return q.results.Len() == 0, ctx.Err()
	case next := <-resultCh:
		return q.Drain(ctx, next)
	case <-waitChan:
		var none T
		return q.Drain(ctx, none)
	}
}

func (q *PriorityQueue[T]) Drain(ctx context.Context, item T) (bool, error) {
	q.Lock()
	defer q.Unlock()

	if !item.isNil() {
		heap.Push(q.results, item)
	}

	if q.resultCh == nil {
		return q.results.Len() == 0, nil
	} else if q.closed && len(q.resultCh) == 0 {
		// Don't close(resultCh) — Add() may be sending on it outside the lock.
		// Nil the reference so consumers know we're done; the channel is GC'd.
		q.resultCh = nil
		return q.results.Len() == 0, nil
	}

	for {
		select {
		case <-ctx.Done():
			return q.resultCh == nil && q.results.Len() == 0, ctx.Err()
		case next, ok := <-q.resultCh:
			if !ok {
				return q.results.Len() == 0, nil
			}
			if next.isNil() {
				if q.closed && len(q.resultCh) == 0 {
					q.resultCh = nil
					return q.results.Len() == 0, nil
				}
				continue
			}
			heap.Push(q.results, next)
			if q.closed && len(q.resultCh) == 0 {
				q.resultCh = nil
				return false, nil
			}
			if q.results.Len() > q.limit {
				return false, nil
			}
		default: // we are inside mutex section, can't block here
			return q.resultCh == nil && q.results.Len() == 0, nil
		}
	}
}

func (q *PriorityQueue[T]) Iter() *PriorityQueueIter[T] {
	return &PriorityQueueIter[T]{q: q}
}

type PriorityQueueIter[T queueable[T]] struct {
	q *PriorityQueue[T]
}

func (q *PriorityQueueIter[T]) HasNext() bool {
	q.q.RLock()
	defer q.q.RUnlock()
	return len(*q.q.results) > 0
}

func (q *PriorityQueueIter[T]) PopNext() T {
	q.q.Lock()
	defer q.q.Unlock()
	return heap.Pop(q.q.results).(T)
}

func (q *PriorityQueue[T]) ResultCh() chan T {
	q.Lock()
	defer q.Unlock()
	return q.resultCh
}

func (q *PriorityQueue[T]) Close() {
	q.Lock()
	defer q.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	// Don't close resultCh here — Add() may be concurrently sending on it
	// outside the lock.  Drain() will nil the reference when it detects
	// closed && empty, and the channel will be GC'd.
}

func (q *PriorityQueue[T]) Len() (l int) {
	q.Lock()
	l = len(q.resultCh) + q.results.Len()
	q.Unlock()
	return l
}

func (q *ResultsQueue) Peek() (t *TxResult) {
	if len(*q.results) > 0 {
		return (*q.results)[0]
	}
	return nil
}

func (q *ResultsQueue) AddWaiter(lock bool) chan any {
	if lock {
		q.Lock()
		defer q.Unlock()
	}

	if q.addWaiters == nil {
		q.addWaiters = make(chan any)
	}

	return q.addWaiters
}
