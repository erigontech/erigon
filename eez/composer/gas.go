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
	"slices"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/execution/types"
)

const (
	// MaxPostBatchGas is the EIP-7825 cap on a transaction's gas, the
	// default ceiling of a posting.
	MaxPostBatchGas = 16_777_216
	// A batch's execution, calldata aside, is projected at postBatchBaseGas
	// and postBatchEntryGas an entry: postAndVerifyBatch's measured cost with
	// 10% over.
	postBatchBaseGas  = 160_000
	postBatchEntryGas = 370_000
	// Each call past an outbound entry's first costs its hashing and the
	// inline call, postBatchCallGas; each distinct source past its first may
	// deploy its proxy, postBatchProxyGas. The reference's pins.
	postBatchCallGas  = 17_000
	postBatchProxyGas = 317_000
	// drainMargin leaves room for the framing a drain of held transactions
	// cannot price.
	drainMargin = 600_000
	// MinPostBatchGas is the lowest ceiling taken: a batch of two entries
	// and the drain margin.
	MinPostBatchGas = txGas + postBatchBaseGas + 2*postBatchEntryGas + drainMargin

	txGas = 21_000
)

// proofSystemGas is the execution of each proof system's verification past
// the first, which postBatchBaseGas covers.
const proofSystemGas = 14_000

// proofSystemPlaceholder stands for a proof system composition does not
// know: no zero byte, the costliest calldata.
var proofSystemPlaceholder = common.BytesToAddress(bytes.Repeat([]byte{0xff}, 20))

// proofPlaceholder stands for the proof of a batch not yet proven: longer
// than a 65-byte ECDSA attestation and all non-zero, so it prices above it.
var proofPlaceholder = bytes.Repeat([]byte{0xff}, 128)

// PostBatchGas projects the gas of posting b with a proof of
// proofPlaceholder: the larger of its execution and calldata at the standard
// rate and its EIP-7623 floor.
func PostBatchGas(b *protocol.ProofSystemBatch) (uint64, error) { return postingGas(b, 0) }

// postingGas projects the gas of posting b as PostBatchGas does, its L1
// calls taking target: execution, which the floor does not add to.
func postingGas(b *protocol.ProofSystemBatch, target uint64) (uint64, error) {
	standard, tokens, err := postBatchGas(b)
	if err != nil {
		return 0, err
	}
	return floored(standard+target, tokens), nil
}

// floored is the gas of a posting executing execution, its L1 calls
// included, with calldata of tokens: the larger of the two and its EIP-7623
// floor.
func floored(execution, tokens uint64) uint64 { return max(execution, floorGas(tokens)) }

// postBatchGas projects the gas of posting b with a proof of
// proofPlaceholder at the standard rate, and returns its calldata's EIP-7623
// tokens.
func postBatchGas(b *protocol.ProofSystemBatch) (standard, tokens uint64, err error) {
	sized := *b
	sized.Proofs = slices.Repeat([][]byte{proofPlaceholder}, max(len(b.ProofSystems), 1))
	input, err := protocol.EncodePostAndVerifyBatch(&sized)
	if err != nil {
		return 0, 0, err
	}
	return txGas + postBatchBaseGas + postBatchEntryGas*uint64(len(b.Entries)) + extraCallGas(b.Entries) + proofSystemGas*uint64(max(len(b.ProofSystems), 1)-1) + calldataGas(input), floorTokens(input), nil
}

// extraCallGas is what the calls of outbound entries add past each entry's
// first, which postBatchEntryGas covers with its source's proxy.
func extraCallGas(entries []protocol.ExecutionEntry) uint64 {
	var gas uint64
	for i := range entries {
		e := &entries[i]
		if e.ProxyEntryHash != (common.Hash{}) || len(e.L2ToL1Calls) < 2 {
			continue
		}
		sources := map[common.Address]bool{}
		for _, c := range e.L2ToL1Calls {
			sources[c.SourceAddress] = true
		}
		gas += postBatchCallGas*uint64(len(e.L2ToL1Calls)-1) + postBatchProxyGas*uint64(len(sources)-1)
	}
	return gas
}

// FloorGas is the EIP-7623 floor of a transaction with input.
func FloorGas(input []byte) uint64 { return floorGas(floorTokens(input)) }

// floorGas is the EIP-7623 floor of calldata of tokens.
func floorGas(tokens uint64) uint64 { return txGas + 10*tokens }

// floorTokens are the EIP-7623 tokens of input: 1 a zero byte, 4 any other.
func floorTokens(input []byte) uint64 {
	zero := uint64(bytes.Count(input, []byte{0}))
	return zero + 4*(uint64(len(input))-zero)
}

// calldataGas is the standard price of input: 4 a zero byte, 16 any other.
func calldataGas(input []byte) uint64 {
	zero := uint64(bytes.Count(input, []byte{0}))
	return 4*zero + 16*(uint64(len(input))-zero)
}

// PostBatchGasCeiling returns requested as the ceiling of a posting's gas
// when it lies between MinPostBatchGas and MaxPostBatchGas, else
// MaxPostBatchGas and false.
func PostBatchGasCeiling(requested uint64) (uint64, bool) {
	if requested < MinPostBatchGas || requested > MaxPostBatchGas {
		return MaxPostBatchGas, false
	}
	return requested, true
}

// l1Cost is what a held transaction adds to its batch's posting: entries,
// calldata at the standard rate and in EIP-7623 tokens, and the gas of the
// L1 calls the posting makes for it; and to its bundle, trigger, its gas
// limit as a trigger.
type l1Cost struct{ entries, calls, calldata, tokens, target, trigger uint64 }

// budget projects the gas of a batch's posting as held transactions join
// it, from the anchor entry every batch leads with, at the standard rate
// and on the EIP-7623 floor of the calldata it prices, against a cap
// leaving the drain margin under the ceiling; target is the gas of the L1
// calls it makes. Its bundle takes the L1 block's gas, block, zero for any:
// the posting's, margin included, and triggers, the gas limits of its
// triggers.
type budget struct{ cap, projected, tokens, target, block, triggers uint64 }

// newBudget returns the budget of a batch of the anchor entry alone, posted
// in a bundle of an L1 block of blockGas.
func newBudget(maxGas, blockGas uint64) *budget {
	b := &budget{projected: txGas + postBatchBaseGas + postBatchEntryGas, block: blockGas}
	if maxGas > drainMargin {
		b.cap = maxGas - drainMargin
	}
	return b
}

// windowBudget returns the budget of a batch settling blocks, the chain from
// the cursor's child to an empty Sync block, from its anchor-only batch.
// Only the number of attesters is known to composition, each proof system
// priced as the costliest address.
func windowBudget(batcher *Batcher, attesters int, maxGas, blockGas uint64, blocks []*types.Block) (*budget, error) {
	sizing := &Batcher{RollupID: batcher.RollupID, ProofSystems: slices.Repeat([]common.Address{proofSystemPlaceholder}, attesters), Signer: batcher.Signer}
	batch, err := sizing.AnchorBatch(blocks[0].ParentHash(), blocks)
	if err != nil {
		return nil, err
	}
	b := newBudget(maxGas, blockGas)
	if b.projected, b.tokens, err = postBatchGas(batch); err != nil {
		return nil, err
	}
	return b, nil
}

func (b *budget) after(c l1Cost) uint64 {
	return b.projected + postBatchEntryGas*c.entries + c.calls + c.calldata + c.target
}

// floor is the EIP-7623 floor of the calldata priced so far.
func (b *budget) floor() uint64 { return floorGas(b.tokens) }

// fits reports whether c keeps the projection and the floor within the cap,
// and the bundle within the block.
func (b *budget) fits(c l1Cost) bool {
	gas := floored(b.after(c), b.tokens+c.tokens)
	return gas <= b.cap && (b.block == 0 || gas+drainMargin+b.triggers+c.trigger <= b.block)
}

// take charges c.
func (b *budget) take(c l1Cost) {
	b.projected, b.tokens, b.target, b.triggers = b.after(c), b.tokens+c.tokens, b.target+c.target, b.triggers+c.trigger
}

// inboundCost is what deliveries add: each a deferred entry in the batch
// and a sidecar in its DA.
func inboundCost(ds []*Delivery) (l1Cost, error) {
	c := l1Cost{entries: uint64(len(ds))}
	for _, d := range ds {
		deferred := inboundEntry(d.Sidecar)
		for _, e := range []*protocol.ExecutionEntry{d.Sidecar, &deferred} {
			enc, err := protocol.EncodeExecutionEntry(e)
			if err != nil {
				return l1Cost{}, err
			}
			c.calldata += calldataGas(enc)
			c.tokens += floorTokens(enc)
		}
	}
	return c, nil
}

// outboundCost is what an outbound group adds: its merged entry in the
// batch, its calls and its transaction in the DA, its extra calls' gas, and
// its target calls' gas.
func outboundCost(group []protocol.ExecutionEntry, raw []byte, target uint64) (l1Cost, error) {
	merged := group[0]
	merged.L2ToL1Calls = nil
	c := l1Cost{entries: 1, target: target, calldata: calldataGas(raw), tokens: floorTokens(raw)}
	for i := range group {
		enc, err := protocol.EncodeExecutionEntry(&group[i])
		if err != nil {
			return l1Cost{}, err
		}
		c.calldata, c.tokens = c.calldata+calldataGas(enc), c.tokens+floorTokens(enc)
		merged.L2ToL1Calls = append(merged.L2ToL1Calls, group[i].L2ToL1Calls...)
	}
	enc, err := protocol.EncodeExecutionEntry(&merged)
	if err != nil {
		return l1Cost{}, err
	}
	c.calldata, c.tokens = c.calldata+calldataGas(enc), c.tokens+floorTokens(enc)
	c.calls = extraCallGas([]protocol.ExecutionEntry{merged})
	return c, nil
}
