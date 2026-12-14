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

package sequencer

import (
	"context"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/txnprovider"
)

// ProposeChain builds a block on its head without committing it.
type ProposeChain interface {
	Propose(ctx context.Context, in deriver.HeaderInputs, txs txnprovider.TxnProvider) (*types.BlockWithReceipts, error)
}

// ProposerConfig tunes a Proposer.
type ProposerConfig struct {
	// FeeRecipient is the beneficiary of the blocks; zero selects the
	// chain's fee collector.
	FeeRecipient common.Address
	// DABudget bounds the bytes one block's transactions add to a span.
	DABudget int
	// Held and Refused are Config's.
	Held    func(common.Hash) bool
	Refused func(hash common.Hash, parent uint64) bool
}

// Proposer builds the blocks a composer process answers a remote
// sequencer's block tickets with: from its pool, on its head, uncommitted.
// The sequencer commits the block it takes, and the composer adopts it from
// the sequencer's signed head.
type Proposer struct {
	cfg         ProposerConfig
	gasLimit    uint64
	beneficiary common.Address
	chain       ProposeChain
	pool        txnprovider.TxnProvider
	logger      log.Logger
}

// NewProposer returns the proposer of the chain of cc's blocks on chain,
// from pool.
func NewProposer(cc *chain.Config, cfg ProposerConfig, chain ProposeChain, pool txnprovider.TxnProvider, logger log.Logger) (*Proposer, error) {
	l2, ok := cc.L2.(*config.L2Config)
	if !ok {
		return nil, fmt.Errorf("chain %s is not an EEZ chain", cc.ChainName)
	}
	return &Proposer{cfg: cfg, gasLimit: l2.BlockGasLimit, beneficiary: beneficiaryOf(cc, cfg.FeeRecipient), chain: chain, pool: pool, logger: logger}, nil
}

// beneficiaryOf is fee recipient r of the blocks of the chain of cc, its fee
// collector when r is zero.
func beneficiaryOf(cc *chain.Config, r common.Address) common.Address {
	if r == (common.Address{}) && cc.FeeCollector != nil {
		return *cc.FeeCollector
	}
	return r
}

// Propose builds the child of parent, the head, at ts.
func (p *Proposer) Propose(ctx context.Context, parent *types.Header, ts uint64) (*types.Block, error) {
	txs := newPoolTxns(p.pool, parent.Hash(), p.cfg.DABudget, p.logger)
	txs.held, txs.refused, txs.number = p.cfg.Held, p.cfg.Refused, parent.Number.Uint64()
	if err := txs.await(ctx, parent.Number.Uint64()); err != nil {
		return nil, err
	}
	built, err := p.chain.Propose(ctx, deriver.HeaderInputs{
		Number:     parent.Number.Uint64() + 1,
		ParentHash: parent.Hash(),
		Time:       ts,
		Coinbase:   p.beneficiary,
		Extra:      []byte{},
		GasLimit:   p.gasLimit,
	}, txs)
	if err != nil {
		return nil, err
	}
	return built.Block, nil
}
