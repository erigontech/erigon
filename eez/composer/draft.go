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

package composer

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/chain"
	core "github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/receipts"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// ErrStateRead reports a failed state read: the node's failure, not the
// transaction's, so the transaction waits.
var ErrStateRead = errors.New("state read failed")

// transient reports a failure of the node, not of the transaction: a failed
// state read or a run its context cut.
func transient(err error) bool {
	return errors.Is(err, ErrStateRead) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// PreState is what a block executes on: its parent's state, the header
// chain the engine reads, and the hashes BLOCKHASH serves.
type PreState struct {
	Reader    state.StateReader
	Headers   rules.ChainHeaderReader
	BlockHash func(uint64) (common.Hash, error)
}

// Draft is a block under construction: its transactions executed on the
// parent's state, nothing committed. A transaction is final once applied,
// so a fork replays the draft's transactions on a fresh state.
type Draft struct {
	config     *chain.Config
	engine     rules.Engine
	header     *types.Header
	pre        PreState
	reads      *reads
	blockHash  func(uint64) (common.Hash, error)
	chainRules *chain.Rules
	ibs        *state.TransactionState
	gp         *core.GasPool
	gasUsed    core.GasUsed
	txs        []types.Transaction
	receipts   types.Receipts
	// ctx, when set, ends the draft's runs: a run it ends fails with its
	// error.
	ctx context.Context
}

// NewDraft opens the block of header, running the engine's opening system
// calls on pre.
func NewDraft(config *chain.Config, engine rules.Engine, header *types.Header, pre PreState) (*Draft, error) {
	r := &reads{StateReader: pre.Reader}
	d := &Draft{config: config, engine: engine, header: types.CopyHeader(header), pre: pre, reads: r, blockHash: r.blockHash(pre.BlockHash), ibs: state.New(r)}
	blockCtx := core.NewEVMBlockContext(d.header, d.blockHash, engine, accounts.InternAddress(d.header.Coinbase), config)
	d.chainRules = blockCtx.Rules(config)
	d.gp = new(core.GasPool).AddGas(header.GasLimit).AddBlobGas(config.GetMaxBlobGasPerBlock(header.Time))
	d.ibs.WithTxContext(d.header.Number.Uint64(), -1)
	err := core.InitializeBlockExecutionWithHash(engine, pre.Headers, d.header, config, d.ibs, log.Root(), nil, d.blockHash)
	// A system call that failed to read is not reported by the engine.
	if err = errors.Join(r.failed(), err); err != nil {
		return nil, fmt.Errorf("open block %d: %w", header.Number.Uint64(), err)
	}
	if err := endTx(d.ibs, d.chainRules); err != nil {
		return nil, err
	}
	return d, nil
}

// endTx ends the transaction ibs ran, publishing its writes to the version
// map, and moves ibs to the next transaction, which reads them.
func endTx(ibs *state.TransactionState, rules *chain.Rules) error {
	ibs.EndTransaction()
	if err := receipts.EndTx(ibs, rules, nil); err != nil {
		return err
	}
	ibs.WithTxContext(ibs.BlockNumber(), ibs.TxnIndex()+1)
	return nil
}

// Apply executes tx at the end of the draft, observed by tracer when set.
// A transaction the block cannot hold fails Apply and leaves the draft as
// it was. A failed state read fails it with ErrStateRead, and the end of
// the draft's context with the context's error; either leaves the draft
// unusable.
func (d *Draft) Apply(tx types.Transaction, tracer *tracing.Hooks) (*types.Receipt, error) {
	tx, err := d.Bind(tx)
	if err != nil {
		return nil, err
	}
	i := len(d.txs)
	evm := core.CreateEVM(d.config, d.blockHash, d.engine, accounts.InternAddress(d.header.Coinbase), d.ibs, d.header, vm.Config{Tracer: tracer})
	if d.ctx != nil {
		if err := d.ctx.Err(); err != nil {
			return nil, err
		}
		defer context.AfterFunc(d.ctx, evm.Cancel)()
	}
	txs := append(slices.Clone(d.txs), tx)
	receipt, err := core.ApplyTransactionWithEVMPostProcessed(d.config, d.engine, d.gp, d.ibs, d.header, tx, &d.gasUsed,
		vm.Config{Tracer: tracer}, evm, core.TxPostProcess(d.engine, d.config, d.ibs, txs, i))
	// A cancelled EVM stops as if at a STOP: the context tells a cut-short run.
	if d.ctx != nil && d.ctx.Err() != nil {
		return nil, d.ctx.Err()
	}
	if failed := d.reads.failed(); failed != nil {
		return nil, failed
	}
	if err != nil {
		d.ibs.ResetIO()
		return nil, err
	}
	if err := endTx(d.ibs, d.chainRules); err != nil {
		return nil, err
	}
	d.txs, d.receipts = txs, append(d.receipts, receipt)
	return receipt, nil
}

// Bind returns tx with the gas the engine binds it to at the end of the
// draft: a native transaction's, what its position leaves.
func (d *Draft) Bind(tx types.Transaction) (types.Transaction, error) {
	return core.BindTxGas(d.engine, d.config.IsAmsterdam(d.header.Time), tx, d.gp)
}

// ApplyFull is Apply with the most gas a native transaction of the block
// gets, NativeTxGasLimit of its gas limit, whatever the draft's end leaves:
// the run a native transaction with less must reproduce. The draft is then
// fit only for reading that run's state.
func (d *Draft) ApplyFull(tx types.Transaction, tracer *tracing.Hooks) (*types.Receipt, error) {
	if full := protocol.NativeTxGasLimit(d.header.GasLimit); d.gp.Gas() < full {
		d.gp = new(core.GasPool).AddGas(full)
	}
	// At the cap, the binding gives it the full budget.
	if native, ok := tx.(*systemtx.NativeTransaction); ok {
		body := native.Body()
		body.GasLimit = protocol.NativeTxGasCap
		var err error
		if tx, err = systemtx.NewNative(body); err != nil {
			return nil, err
		}
	}
	return d.Apply(tx, tracer)
}

// fullNative reports whether a native transaction at the end of the draft
// has the full budget, the one it has at the start of an empty block. A
// Sync block's groups precede its other transactions, so a group with less
// follows another; it waits for the next block rather than run on less gas
// than it was composed for, unless it is a later delivery of the same L1
// transaction (Deliveries.Dispatch).
func (d *Draft) fullNative() bool {
	return d.gp.Gas() >= protocol.NativeTxGasLimit(d.header.GasLimit)
}

// Fork returns a draft with the same transactions, on a fresh state, ended
// by the same context.
func (d *Draft) Fork() (*Draft, error) {
	f, err := NewDraft(d.config, d.engine, d.header, d.pre)
	if err != nil {
		return nil, err
	}
	f.ctx = d.ctx
	for i, tx := range d.txs {
		if _, err := f.Apply(tx, nil); err != nil {
			return nil, fmt.Errorf("replay transaction %d: %w", i, err)
		}
	}
	return f, nil
}

// simulation returns a simulation of the draft's chain on the draft's
// state, whose proxies manager registers; rollup is the chain's rollup id.
// Its runs probe the draft and must be refused: a run it kept would take the
// index of the draft's next transaction.
func (d *Draft) simulation(manager common.Address, rollup uint64) *Source {
	return &Source{
		config: d.config, header: d.header, ibs: d.ibs, reads: d.reads, blockHash: d.blockHash,
		manager: accounts.InternAddress(manager), rollup: rollup, rules: d.chainRules,
	}
}

// Nonce returns addr's nonce in the draft.
func (d *Draft) Nonce(addr common.Address) (uint64, error) {
	n, err := d.ibs.GetNonce(accounts.InternAddress(addr))
	if failed := d.reads.failed(); failed != nil {
		return 0, failed
	}
	return n, err
}

// native decodes enc, a type-0x45 transaction protocol lowered with err. An
// entry that cannot lower is poison.
func native(enc []byte, err error) (types.Transaction, error) {
	switch {
	case err != nil:
		return nil, Poison(err)
	case enc == nil:
		return nil, errors.New("another rollup's sidecar lowers to no transaction")
	}
	return types.DecodeTransaction(enc)
}

// Txs returns the draft's transactions.
func (d *Draft) Txs() []types.Transaction { return slices.Clone(d.txs) }

// Receipts returns the receipts of the draft's transactions.
func (d *Draft) Receipts() types.Receipts { return slices.Clone(d.receipts) }

// GasUsed is the gas the draft's transactions used.
func (d *Draft) GasUsed() uint64 { return d.gasUsed.BlockGasUsed() }
