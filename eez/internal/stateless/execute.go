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
// Package stateless executes EEZ blocks on reth-shaped execution witnesses.
package stateless

import (
	"cmp"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/receipts"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

var (
	// ErrWitnessHeaders reports witness headers that do not chain to the
	// block's parent.
	ErrWitnessHeaders = errors.New("witness headers do not chain to the parent")
	// ErrStateRoot reports a post-state root other than the header's.
	ErrStateRoot = fmt.Errorf("%w: post-state root mismatch", rules.ErrInvalidBlock)
	// ErrBodyMismatch reports a body other than the one the header commits to.
	ErrBodyMismatch = fmt.Errorf("%w: body does not match the header", rules.ErrInvalidBlock)
)

// Witness is an execution witness in the shape of reth's
// debug_executionWitness: trie nodes and bytecodes in any order, and RLP
// headers from the oldest BLOCKHASH target to the parent.
type Witness struct {
	State   [][]byte
	Codes   [][]byte
	Headers [][]byte
}

// Result is the outcome of executing a block on its witness.
type Result struct {
	StateRoot common.Hash
	// PrefixRoots are the state roots after the prefixes of
	// WithPrefixRoots, in its order.
	PrefixRoots []common.Hash
	Receipts    types.Receipts
}

// Option configures Execute.
type Option func(*options)

type options struct {
	prefixes []int
	maxNodes int
}

// WithPrefixRoots records, for each n of prefixes, the state root after the
// block's initialization and its first n transactions, before finalization.
// Each is the root their writes give the witness's state, as a block of
// those transactions alone would give: it needs the nodes that block's root
// needs, no other.
func WithPrefixRoots(prefixes []int) Option {
	return func(o *options) { o.prefixes = prefixes }
}

// WithNodeLimit bounds at n the trie nodes the block's execution decodes,
// embedded ones included, a node being decoded on each path that reaches it:
// a witness from an untrusted source can repeat one at little cost.
func WithNodeLimit(n int) Option {
	return func(o *options) { o.maxNodes = n }
}

// Verify executes block on its witness and requires the header's state root.
func Verify(chainConfig *chain.Config, engine rules.Engine, block *types.Block, w *Witness, opts ...Option) (*Result, error) {
	res, err := Execute(chainConfig, engine, block, w, opts...)
	if err != nil {
		return nil, err
	}
	if res.StateRoot != block.Root() {
		return res, fmt.Errorf("%w: block %d: got %x, header %x", ErrStateRoot, block.NumberU64(), res.StateRoot, block.Root())
	}
	return res, nil
}

// Prefix verifies block on its witness and builds, on the same parent state,
// the block of its header inputs and first n transactions: the Sync block a
// settlement left for a later one to append to.
func Prefix(chainConfig *chain.Config, engine rules.Engine, block *types.Block, w *Witness, n int) (*types.Block, *Result, error) {
	txs := block.Transactions()
	if n < 0 || n > len(txs) {
		return nil, nil, fmt.Errorf("block %d: prefix of %d of %d transactions", block.NumberU64(), n, len(txs))
	}
	full, err := Verify(chainConfig, engine, block, w)
	if err != nil {
		return nil, nil, err
	}
	// The prefix's receipts are the block's first n; its execution refuses
	// the header otherwise.
	receipts := full.Receipts[:n]
	h := types.CopyHeader(block.HeaderNoCopy())
	h.TxHash, h.ReceiptHash, h.Bloom, h.GasUsed = types.DeriveSha(txs[:n]), types.DeriveSha(receipts), types.CreateBloom(receipts), 0
	if n > 0 {
		h.GasUsed = receipts[n-1].CumulativeGasUsed
	}
	prefix := types.NewBlockFromNetwork(h, &types.Body{Transactions: txs[:n], Uncles: block.Uncles(), Withdrawals: block.Withdrawals()}, nil)
	res, err := Execute(chainConfig, engine, prefix, w)
	if err != nil {
		return nil, nil, err
	}
	h.Root = res.StateRoot
	return prefix.WithSeal(h), res, nil
}

// Execute runs block on the parent state its witness proves: header
// verification, block initialization, the transactions, the post-execution
// checks and finalization. It returns the post-state root.
func Execute(chainConfig *chain.Config, engine rules.Engine, block *types.Block, w *Witness, opts ...Option) (*Result, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	header := block.HeaderNoCopy()
	headers, err := newHeaderReader(chainConfig, block, w.Headers)
	if err != nil {
		return nil, err
	}
	if err := engine.VerifyHeader(headers, header, true); err != nil {
		return nil, err
	}
	if err := block.Body().MatchesHeader(header); err != nil {
		return nil, fmt.Errorf("%w: block %d: %w", ErrBodyMismatch, block.NumberU64(), err)
	}
	ws, err := newWitnessState(w.State, w.Codes, headers.parent.Root, o.maxNodes)
	if err != nil {
		return nil, err
	}
	ibs := state.New(ws)
	defer ibs.Close()
	txs := block.Transactions()
	at := make(map[int][]int, len(o.prefixes))
	for i, n := range o.prefixes {
		if n < 0 || n > len(txs) {
			return nil, fmt.Errorf("block %d: prefix of %d of %d transactions", block.NumberU64(), n, len(txs))
		}
		at[n] = append(at[n], i)
	}
	res := &Result{PrefixRoots: make([]common.Hash, len(o.prefixes))}
	record := func(n int) error {
		if len(at[n]) == 0 {
			return nil
		}
		root, err := ws.root()
		if err != nil {
			return fmt.Errorf("block %d: prefix of %d: %w", block.NumberU64(), n, err)
		}
		for _, i := range at[n] {
			res.PrefixRoots[i] = root
		}
		return nil
	}

	logger := log.Root()
	evm := protocol.CreateEVM(chainConfig, headers.blockHash, engine, accounts.InternAddress(header.Coinbase), ibs, header, vm.Config{})
	chainRules := evm.ChainRules()
	ibs.WithTxContext(block.NumberU64(), -1)
	if err := protocol.InitializeBlockExecutionWithHash(engine, headers, header, chainConfig, ibs, logger, nil, headers.blockHash); err != nil {
		return nil, fmt.Errorf("block %d: initialize: %w", block.NumberU64(), err)
	}
	// EndTx returns the read a phase swallowed: Merge.Initialize only logs a
	// failed history storage call.
	if err := receipts.EndTx(ibs, chainRules, ws); err != nil {
		return nil, fmt.Errorf("block %d: initialize: %w", block.NumberU64(), err)
	}
	if err := record(0); err != nil {
		return nil, err
	}

	gp := new(protocol.GasPool).AddGas(header.GasLimit).AddBlobGas(chainConfig.GetMaxBlobGasPerBlock(header.Time))
	var gasUsed protocol.GasUsed
	for i, txn := range txs {
		ibs.WithTxContext(block.NumberU64(), i)
		if err := protocol.CheckTxGas(engine, chainRules.IsAmsterdam, txn, gp); err != nil {
			return nil, fmt.Errorf("block %d: transaction %d: %w", block.NumberU64(), i, err)
		}
		receipt, err := protocol.ApplyTransactionWithEVMPostProcessed(chainConfig, engine, gp, ibs, header, txn, &gasUsed, vm.Config{}, evm,
			protocol.TxPostProcess(engine, chainConfig, ibs, block.Transactions(), i))
		if err == nil {
			err = receipts.EndTx(ibs, chainRules, ws)
		}
		if err != nil {
			return nil, fmt.Errorf("block %d: transaction %d: %w", block.NumberU64(), i, err)
		}
		res.Receipts = append(res.Receipts, receipt)
		if err := record(i + 1); err != nil {
			return nil, err
		}
	}
	// A BLOCKHASH the witness headers miss, which a caller frame absorbs, is
	// reported as such, not as a mismatch it caused.
	if err := headers.incompleteErr; err != nil {
		return nil, fmt.Errorf("block %d: %w", block.NumberU64(), err)
	}
	if err := engine.ValidateBlockPostExecution(chainConfig, header, gasUsed.BlockGasUsed(), gasUsed.Blob, true, true,
		res.Receipts, block.Transactions(), logger); err != nil {
		return nil, err
	}

	syscall := func(contract accounts.Address, data []byte) ([]byte, error) {
		return protocol.SysCallContract(contract, data, chainConfig, ibs, header, engine, false, vm.Config{}, headers.blockHash)
	}
	ibs.WithTxContext(block.NumberU64(), len(block.Transactions()))
	_, err = engine.Finalize(chainConfig, types.CopyHeader(header), ibs, block.Uncles(), res.Receipts, block.Withdrawals(),
		nil, syscall, false, logger)
	// A witness miss is reported before the error it caused.
	if err := cmp.Or(ibs.StateReadError(), headers.incompleteErr); err != nil {
		return nil, fmt.Errorf("block %d: %w", block.NumberU64(), err)
	}
	if err != nil {
		return nil, fmt.Errorf("block %d: finalize: %w", block.NumberU64(), err)
	}
	if err := receipts.EndTx(ibs, chainRules, ws); err != nil {
		return nil, fmt.Errorf("block %d: finalize: %w", block.NumberU64(), err)
	}
	if res.StateRoot, err = ws.root(); err != nil {
		return nil, err
	}
	return res, nil
}

// PreState returns what block executes on, taken from w: a reader of its
// parent's state, the header chain the engine reads, and the hashes BLOCKHASH
// serves.
func PreState(chainConfig *chain.Config, block *types.Block, w *Witness) (state.StateReader, rules.ChainHeaderReader, func(uint64) (common.Hash, error), error) {
	headers, err := newHeaderReader(chainConfig, block, w.Headers)
	if err != nil {
		return nil, nil, nil, err
	}
	ws, err := newWitnessState(w.State, w.Codes, headers.parent.Root, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	return ws, headers, headers.blockHash, nil
}

// headerReader serves the witness headers, the BLOCKHASH sources of a block.
type headerReader struct {
	rules.ChainHeaderReader
	config        *chain.Config
	parent        *types.Header
	byHash        map[common.Hash]*types.Header
	byNumber      map[uint64]*types.Header
	incompleteErr error
}

func newHeaderReader(chainConfig *chain.Config, block *types.Block, encoded [][]byte) (*headerReader, error) {
	r := &headerReader{config: chainConfig, byHash: map[common.Hash]*types.Header{}, byNumber: map[uint64]*types.Header{}}
	for _, enc := range encoded {
		h := new(types.Header)
		if err := rlp.DecodeBytes(enc, h); err != nil {
			return nil, fmt.Errorf("witness header: %w", err)
		}
		if r.parent != nil && h.ParentHash != r.parent.Hash() {
			return nil, fmt.Errorf("%w: header %d", ErrWitnessHeaders, h.Number.Uint64())
		}
		r.parent = h
		r.byHash[h.Hash()] = h
		r.byNumber[h.Number.Uint64()] = h
	}
	if r.parent == nil || r.parent.Hash() != block.ParentHash() {
		return nil, fmt.Errorf("%w: block %d", ErrWitnessHeaders, block.NumberU64())
	}
	return r, nil
}

func (r *headerReader) Config() *chain.Config { return r.config }

func (r *headerReader) GetHeader(hash common.Hash, number uint64) *types.Header {
	if h := r.byHash[hash]; h != nil && h.Number.Uint64() == number {
		return h
	}
	return nil
}

func (r *headerReader) GetHeaderByNumber(number uint64) *types.Header { return r.byNumber[number] }

func (r *headerReader) GetHeaderByHash(hash common.Hash) *types.Header { return r.byHash[hash] }

func (r *headerReader) blockHash(number uint64) (common.Hash, error) {
	if h := r.byNumber[number]; h != nil {
		return h.Hash(), nil
	}
	err := fmt.Errorf("%w: no header %d for BLOCKHASH", ErrIncompleteWitness, number)
	if r.incompleteErr == nil {
		r.incompleteErr = err
	}
	return common.Hash{}, err
}
