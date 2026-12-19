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
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// richBlock returns fx sealed as block in compose.v1's rich Sync block. Each
// held inbound transaction's deliveries form one composition: on L1, the
// deferred entries its trigger consumes; on the rollup, their sidecars.
// anchor and per_effect are left to prefixes.
func (fx *effects) richBlock(block *types.Block, rollupID uint64) (*composepb.RichSyncBlock, error) {
	enc, err := rlp.EncodeToBytes(block)
	if err != nil {
		return nil, err
	}
	targetGas, l1Time, mainnet := fx.targetGas, block.Time(), uint64(protocol.MainnetRollupID)
	r := &composepb.RichSyncBlock{
		Block:             enc,
		OutboundTargetGas: &targetGas,
		L1Context:         &composepb.SettlementContext{ParentHash: fx.anchor[:], Timestamp: &l1Time},
	}
	for i := range fx.outbound {
		e, err := protocol.EncodeExecutionEntries(fx.outbound[i])
		if err != nil {
			return nil, fmt.Errorf("outbound group %d: %w", i, err)
		}
		r.OutboundEntries = append(r.OutboundEntries, e)
	}
	for _, tx := range block.Transactions() {
		if systemtx.IsSystem(tx) {
			continue
		}
		var b bytes.Buffer
		if err := tx.MarshalBinary(&b); err != nil {
			return nil, err
		}
		r.OutboundUserTxs = append(r.OutboundUserTxs, b.Bytes())
	}
	for i := 0; i < len(fx.deliveries); {
		owner := fx.owners[i]
		var source, target []protocol.ExecutionEntry
		for ; i < len(fx.deliveries) && fx.owners[i] == owner; i++ {
			source = append(source, inboundEntry(fx.deliveries[i].Sidecar))
			target = append(target, *fx.deliveries[i].Sidecar)
		}
		s, err := protocol.EncodeBatch(entriesBatch(source))
		if err != nil {
			return nil, fmt.Errorf("composition of %x: %w", owner.Hash, err)
		}
		t, err := protocol.EncodeBatch(entriesBatch(target))
		if err != nil {
			return nil, fmt.Errorf("composition of %x: %w", owner.Hash, err)
		}
		r.Compositions = append(r.Compositions, &composepb.Composition{
			SourceRollup: &mainnet, SourceBatch: s,
			Targets: []*composepb.TargetBatch{{RollupId: &rollupID, Batch: t}},
			HeldTx:  owner.Hash[:],
		})
	}
	for _, h := range fx.held {
		nonce, direction := h.Nonce, composepb.Direction_DIRECTION_OUTBOUND
		if h.Direction == Inbound {
			direction = composepb.Direction_DIRECTION_INBOUND
			r.InboundL1Txs = append(r.InboundL1Txs, h.Raw)
		}
		r.Txs = append(r.Txs, &composepb.BatchTx{Hash: h.Hash[:], Sender: h.Sender[:], Direction: direction, Nonce: &nonce})
	}
	return r, nil
}

// prefixes fills r's anchor and per_effect: the hashes of the siblings of
// sync, the Sync block of txs on parent, that carry no transaction and each
// prefix ending an effect, the blocks a batch's entries settle.
func (c *Composer) prefixes(ctx context.Context, r *composepb.RichSyncBlock, parent *types.Header, txs []types.Transaction, sync *types.Block) error {
	for _, n := range append([]int{0}, systemtx.GroupEnds(txs)...) {
		hash := sync.Hash()
		if n < len(txs) {
			b, err := c.x.Assemble(ctx, parent, txs[:n])
			if err != nil {
				return fmt.Errorf("prefix of %d transactions: %w", n, err)
			}
			hash = b.Block.Hash()
		}
		if n == 0 {
			r.Anchor = hash[:]
		} else {
			r.PerEffect = append(r.PerEffect, hash[:])
		}
	}
	return nil
}

// entriesBatch is a batch of entries alone, as a composition carries them.
func entriesBatch(entries []protocol.ExecutionEntry) *protocol.ProofSystemBatch {
	return &protocol.ProofSystemBatch{
		ExpectedRootPerRollup:     []protocol.ExpectedRootPerRollup{},
		Entries:                   entries,
		StaticEntries:             []protocol.StaticExecutionEntry{},
		ImmediateEntryCount:       new(big.Int),
		ImmediateStaticEntryCount: new(big.Int),
		ProofSystems:              []common.Address{},
		RollupIDsWithProofSystems: []protocol.RollupIDWithProofSystems{},
		BlobIndices:               []*big.Int{},
		CallData:                  []byte{},
		Proofs:                    [][]byte{},
	}
}

// richEffects is a rich Sync block as the settlement reads it.
type richEffects struct {
	block *types.Block
	fx    Effects
	// inboundOf names the held transaction of each inbound effect.
	inboundOf []common.Hash
	// triggers are the held inbound transactions, the bundle's tail.
	triggers []types.Transaction
	txs      []*composepb.BatchTx
	// l1Parent and l1Time are the L1 context the block was composed in.
	l1Parent  common.Hash
	l1Time    uint64
	targetGas uint64
}

// richHash returns the hash of r's block, the keccak of its header's
// encoding, the block's first item; zero when the block holds no item.
func richHash(r *composepb.RichSyncBlock) common.Hash {
	content, _, err := rlp.SplitList(r.GetBlock())
	if err != nil {
		return common.Hash{}
	}
	_, _, rest, err := rlp.Split(content)
	if err != nil {
		return common.Hash{}
	}
	return crypto.Keccak256Hash(content[:len(content)-len(rest)])
}

// readRich reads r, a rich Sync block of rollupID.
func readRich(r *composepb.RichSyncBlock, rollupID uint64) (*richEffects, error) {
	re := &richEffects{block: new(types.Block), txs: r.GetTxs(), targetGas: r.GetOutboundTargetGas()}
	if err := rlp.DecodeBytes(r.GetBlock(), re.block); err != nil {
		return nil, fmt.Errorf("block: %w", err)
	}
	ctx := r.GetL1Context()
	if len(ctx.GetParentHash()) != length.Hash || ctx.Timestamp == nil {
		return nil, errors.New("no L1 context")
	}
	re.l1Parent, re.l1Time = common.BytesToHash(ctx.GetParentHash()), ctx.GetTimestamp()
	for i, enc := range r.GetOutboundEntries() {
		group, err := protocol.DecodeCanonicalExecutionEntries(enc)
		if err != nil {
			return nil, fmt.Errorf("outbound group %d: %w", i, err)
		}
		re.fx.Outbound = append(re.fx.Outbound, group)
	}
	inbound := map[common.Hash]bool{}
	for _, tx := range r.GetTxs() {
		if tx.GetDirection() == composepb.Direction_DIRECTION_INBOUND {
			inbound[common.BytesToHash(tx.GetHash())] = true
		}
	}
	for i, c := range r.GetCompositions() {
		if len(c.GetHeldTx()) != length.Hash {
			return nil, fmt.Errorf("composition %d: no held transaction", i)
		}
		if !inbound[common.BytesToHash(c.GetHeldTx())] {
			return nil, fmt.Errorf("composition %d: held transaction %x is none of the block's inbound ones", i, c.GetHeldTx())
		}
		var sidecars []protocol.ExecutionEntry
		for _, t := range c.GetTargets() {
			if t.GetRollupId() != rollupID {
				continue
			}
			b, err := protocol.DecodeCanonicalBatch(t.GetBatch())
			if err != nil {
				return nil, fmt.Errorf("composition %d: %w", i, err)
			}
			sidecars = append(sidecars, b.Entries...)
		}
		if len(sidecars) == 0 {
			return nil, fmt.Errorf("composition %d: nothing for rollup %d", i, rollupID)
		}
		re.fx.Inbound = append(re.fx.Inbound, sidecars...)
		for range sidecars {
			re.inboundOf = append(re.inboundOf, common.BytesToHash(c.GetHeldTx()))
		}
	}
	for i, raw := range r.GetInboundL1Txs() {
		tx, err := types.DecodeTransaction(raw)
		if err != nil {
			return nil, fmt.Errorf("inbound transaction %d: %w", i, err)
		}
		re.triggers = append(re.triggers, tx)
	}
	return re, nil
}
