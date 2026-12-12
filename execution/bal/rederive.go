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

package bal

import (
	"context"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// GetHeaderFunc returns a header by hash+number. Used for BLOCKHASH resolution.
type GetHeaderFunc = func(hash common.Hash, number uint64) (*types.Header, error)

// RederiveBlockAccessList replays the whole block — init system calls, every
// transaction, and finalize — and returns the versioned I/O its Block Access
// List is built from.
//
// The caller provides an ts whose state reader is positioned before the
// block's init system call (history reader at txIndex -1) and which has a
// VersionMap set so reads are recorded, mirroring the block builder. A failure
// of the block wraps rules.ErrInvalidBlock; any other error is the node's.
func RederiveBlockAccessList(
	ctx context.Context,
	cfg *chain.Config,
	engine rules.Engine,
	chainReader rules.ChainReader,
	getHeader GetHeaderFunc,
	header *types.Header,
	txns types.Transactions,
	uncles []*types.Header,
	withdrawals types.Withdrawals,
	ts *state.TransactionState,
	logger log.Logger,
) (*state.BlockAccessListBuilder, error) {
	blockNum := header.Number.Uint64()
	balBuilder := state.NewBlockAccessListBuilder()
	var hashFn func(uint64) (common.Hash, error)
	if getHeader != nil {
		hashFn = protocol.GetHashFn(header, getHeader)
	} else {
		hashFn = protocol.GetHashFnFromChain(header, chainReader)
	}
	// phaseErr returns the error of the phase that just ran. The node's own
	// failures come first: the EVM folds failed state reads and header lookups
	// into failed calls, and the executor recovers panics into errors.
	phaseErr := func(cur *state.TransactionState, err error) error {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if readErr := cur.StateReadError(); readErr != nil {
			return readErr
		}
		if errors.Is(err, protocol.ErrExecPanic) {
			return err
		}
		if err != nil {
			return fmt.Errorf("%w: %w", rules.ErrInvalidBlock, err)
		}
		return nil
	}
	blockContext := protocol.NewEVMBlockContext(header, hashFn, engine, accounts.NilAddress, cfg)
	blockRules := blockContext.Rules(cfg)
	// record folds the phase that just ran into the block access list and publishes
	// its writes to the versionMap so the next phase observes them across the reset —
	// the cross-tx carrier the parallel executor and block builder also use. Without
	// it a later tx's balance write (e.g. the accumulating coinbase fee) can't
	// see the running value and the per-tx BAL change is lost.
	record := func(cur *state.TransactionState) error {
		writes, err := cur.FinalizedWrites(blockRules)
		if err != nil {
			return err
		}
		balBuilder.Add(balBuilder.Next(), *cur.Reads(), writes)
		cur.FlushWritesToVersionMap(writes)
		cur.ResetIO()
		return nil
	}
	// Each phase runs in a fresh per-transaction state over the one shared block store,
	// not a single reused state re-pointed across the block; record() publishes each
	// phase's writes to that store so the next phase reads them.
	bs, reader := ts.BlockState(), ts.StateReader()
	runPhase := func(txIndex int, run func(cur *state.TransactionState) error) error {
		cur := state.AcquireExec(reader, bs, blockNum, txIndex)
		defer state.ReleaseExec(cur)
		if err := phaseErr(cur, run(cur)); err != nil {
			return err
		}
		return record(cur)
	}

	if err := runPhase(-1, func(cur *state.TransactionState) error {
		return protocol.InitializeBlockExecutionWithHash(engine, chainReader, header, cfg, cur, logger, nil, hashFn)
	}); err != nil {
		return nil, fmt.Errorf("bal.RederiveBlockAccessList: initialize block %d: %w", blockNum, err)
	}
	gasUsed := new(protocol.GasUsed)
	gp := new(protocol.GasPool).AddGas(header.GasLimit).AddBlobGas(cfg.GetMaxBlobGasPerBlock(header.Time))
	vmCfg := vm.Config{}
	receipts := make(types.Receipts, 0, len(txns))
	for i, txn := range txns {
		var receipt *types.Receipt
		if err := runPhase(i, func(cur *state.TransactionState) error {
			evm := protocol.CreateEVM(cfg, hashFn, engine, accounts.NilAddress, cur, header, vmCfg)
			stopCancelWatch := context.AfterFunc(ctx, evm.Cancel)
			var err error
			receipt, err = protocol.ApplyTransactionWithEVM(cfg, engine, gp, cur, header, txn, gasUsed, vmCfg, evm)
			stopCancelWatch()
			return err
		}); err != nil {
			return nil, fmt.Errorf("bal.RederiveBlockAccessList: replay tx %d of block %d: %w", i, blockNum, err)
		}
		receipts = append(receipts, receipt)
	}
	finState := state.AcquireExec(reader, bs, blockNum, len(txns))
	defer state.ReleaseExec(finState)
	_, _, err := protocol.FinalizeBlockExecutionWithHash(engine, header, txns, uncles, cfg, finState, receipts, withdrawals, chainReader, false, logger, hashFn)
	if err = phaseErr(finState, err); err != nil {
		return nil, fmt.Errorf("bal.RederiveBlockAccessList: finalize block %d: %w", blockNum, err)
	}
	finalWrites, err := finState.FinalizedWrites(blockRules)
	if err != nil {
		return nil, fmt.Errorf("bal.RederiveBlockAccessList: finalize block %d: %w", blockNum, err)
	}
	balBuilder.Add(balBuilder.Next(), *finState.Reads(), finalWrites)
	return balBuilder, nil
}
