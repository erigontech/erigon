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

package attester

import (
	"bytes"
	"fmt"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/execution/types"
)

// checkDA binds the batch's DA payload to the executed window: each block
// has its beneficiary and extra data, each before the terminal one exactly
// its transactions; the terminal
// block, less each outbound effect's load and each delivery, exactly its
// own; one action per effect, in order, describes it; and with effects, the
// terminal block is the Sync block the authorized effects rebuild, byte for
// byte (proof-signer SPEC §11). An outbound entry's rolling hash completes
// with its action's return data (§10).
func (s *settlement) checkDA(cands []candidate, out []outbound, in []*protocol.IncomingCall) error {
	rid := s.profile.rollupID
	p, err := deriver.DecodePayload(s.batch, rid)
	if err != nil {
		return refuse(codes.InvalidArgument, "DA payload: %w", err)
	}
	if p == nil {
		return refuse(codes.FailedPrecondition, "DA payload of another rollup")
	}
	if p.Blocks() != uint64(len(s.window)) {
		return refuse(codes.FailedPrecondition, "DA payload of %d blocks for a window of %d", p.Blocks(), len(s.window))
	}
	for i, c := range s.window {
		if p.Span.Beneficiaries[i] != c.block.Coinbase() || !bytes.Equal(p.Span.ExtraData[i], c.block.Extra()) {
			return refuse(codes.FailedPrecondition, "block %d: beneficiary or extra data differs from the DA payload's", c.block.NumberU64())
		}
	}
	last := len(s.window) - 1
	for i, c := range s.window[:last] {
		if err := sameTxs(p.BlockTxs(i), c.block.Transactions(), nil); err != nil {
			return refuse(codes.FailedPrecondition, "block %d: %w", c.block.NumberU64(), err)
		}
	}
	t := s.terminal()
	omitted := map[int]bool{}
	for _, o := range out {
		omitted[o.tx-1] = true
	}
	for _, c := range cands {
		if c.inbound {
			omitted[c.end] = true
		}
	}
	if err := sameTxs(p.BlockTxs(last), t.block.Transactions(), omitted); err != nil {
		return refuse(codes.FailedPrecondition, "terminal block %d: %w", t.block.NumberU64(), err)
	}
	if len(p.Brackets) != len(cands) {
		return refuse(codes.FailedPrecondition, "%d actions for %d effects", len(p.Brackets), len(cands))
	}
	type group struct {
		entries []protocol.ExecutionEntry
		user    []byte
	}
	var (
		groups   []group
		sidecars []protocol.ExecutionEntry
		o, d     int
	)
	for k, c := range cands {
		index, bracket := k+1, p.Brackets[k]
		if c.inbound {
			if len(bracket) != 1 {
				return refuse(codes.FailedPrecondition, "action %d: a delivery of %d calls", k, len(bracket))
			}
			got, err := protocol.EntryFromAction(&bracket[0], rid)
			if err != nil {
				return refuse(codes.FailedPrecondition, "action %d: %w", k, err)
			}
			want, err := protocol.NewInboundSidecar(in[d])
			if err != nil {
				return refuse(codes.Internal, "entry %d: %w", index, err)
			}
			if err := sameEntry(got, want); err != nil {
				return refuse(codes.FailedPrecondition, "action %d: %w", k, err)
			}
			sidecars = append(sidecars, *want)
			d++
			continue
		}
		// The entry settles the bracket's calls, each with its own result.
		e := s.batch.Entries[out[o].index]
		if len(bracket) != len(e.L2ToL1Calls) {
			return refuse(codes.FailedPrecondition, "action %d: %d calls for an entry of %d", k, len(bracket), len(e.L2ToL1Calls))
		}
		g := group{entries: make([]protocol.ExecutionEntry, len(bracket))}
		results := make([][]byte, len(bracket))
		for j := range bracket {
			got, err := protocol.EntryFromAction(&bracket[j], rid)
			if err != nil {
				return refuse(codes.FailedPrecondition, "action %d call %d: %w", k, j, err)
			}
			want := e
			want.L2ToL1Calls = e.L2ToL1Calls[j : j+1 : j+1]
			want.RollupUpdates, want.RollingHash, want.ReturnData = []protocol.RollupUpdate{}, common.Hash{}, bracket[j].ReturnData
			if err := sameEntry(got, &want); err != nil {
				return refuse(codes.FailedPrecondition, "action %d call %d: %w", k, j, err)
			}
			g.entries[j], results[j] = want, bracket[j].ReturnData
		}
		if err := s.completes(index, results); err != nil {
			return err
		}
		user, err := encodeTx(t.block.Transactions()[out[o].tx])
		if err != nil {
			return refuse(codes.Internal, "entry %d: %w", index, err)
		}
		g.user = user
		groups = append(groups, g)
		o++
	}
	if len(cands) == 0 {
		return nil
	}
	ctx := protocol.SyncTxContext{ChainID: s.profile.chainID, RollupID: rid, EEZL2: protocol.EEZL2Address}
	var rebuilt [][]byte
	for k, g := range groups {
		load, err := protocol.NativeLoad(g.entries, g.user, ctx, s.parent, uint64(k))
		if err != nil {
			return refuse(codes.FailedPrecondition, "Sync block: outbound entry %d: %w", k, err)
		}
		rebuilt = append(rebuilt, load, g.user)
	}
	for j := range sidecars {
		delivery, err := protocol.NativeDelivery(&sidecars[j], ctx, s.parent, uint64(len(groups)+j))
		if err != nil {
			return refuse(codes.FailedPrecondition, "Sync block: inbound entry %d: %w", j, err)
		}
		if delivery != nil {
			rebuilt = append(rebuilt, delivery)
		}
	}
	// A native transaction has the gas its block left at its position.
	for i, enc := range rebuilt {
		if enc[0] != protocol.NativeTxType || i > len(t.receipts) {
			continue
		}
		var cumulative uint64
		if i > 0 {
			cumulative = t.receipts[i-1].CumulativeGasUsed
		}
		tx, err := protocol.DecodeNativeTx(enc)
		if err != nil {
			return refuse(codes.Internal, "Sync block: %w", err)
		}
		tx.GasLimit = protocol.NativeTxGasLimit(t.block.GasLimit() - min(cumulative, t.block.GasLimit()))
		if rebuilt[i], err = tx.MarshalBinary(); err != nil {
			return refuse(codes.Internal, "Sync block: %w", err)
		}
	}
	if err := sameTxs(rebuilt, t.block.Transactions(), nil); err != nil {
		return refuse(codes.FailedPrecondition, "terminal block %d is not the Sync block its effects rebuild: %w", t.block.NumberU64(), err)
	}
	return nil
}

// completes requires entry index's rolling hash to be the L1 seed over its
// update, then each of its L2-to-L1 calls, which succeeded returning its
// result.
func (s *settlement) completes(index int, results [][]byte) error {
	e := &s.batch.Entries[index]
	r := protocol.L1EntrySeed(e.RollupUpdates, common.Hash{})
	for j, call := range e.L2ToL1Calls {
		hash, err := protocol.CrossChainCallHash(&protocol.CallHashInput{
			SourceAddress:  call.SourceAddress,
			SourceRollupID: call.SourceRollupID,
			TargetAddress:  call.TargetAddress,
			TargetRollupID: protocol.MainnetRollupID,
			Value:          call.Value,
			Data:           call.Data,
		})
		if err != nil {
			return refuse(codes.FailedPrecondition, "entry %d: %w", index, err)
		}
		r.CallBegin(hash)
		r.CallEnd(true, results[j])
	}
	if r.Sum() != e.RollingHash {
		return refuse(codes.FailedPrecondition, "entry %d: rolling hash %x, not %x", index, e.RollingHash, r.Sum())
	}
	return nil
}

// sameTxs requires enc to be the EIP-2718 encodings of txs, less those
// omitted, in order.
func sameTxs(enc [][]byte, txs types.Transactions, omitted map[int]bool) error {
	j := 0
	for i, tx := range txs {
		if omitted[i] {
			continue
		}
		if j == len(enc) {
			return fmt.Errorf("%d transactions where %d are", len(enc), len(txs)-len(omitted))
		}
		want, err := encodeTx(tx)
		if err != nil {
			return err
		}
		if !bytes.Equal(enc[j], want) {
			return fmt.Errorf("transaction %d differs", i)
		}
		j++
	}
	if j != len(enc) {
		return fmt.Errorf("%d transactions where %d are", len(enc), j)
	}
	return nil
}

// sameEntry compares two entries by their canonical ABI encoding.
func sameEntry(got, want *protocol.ExecutionEntry) error {
	g, err := protocol.EncodeExecutionEntry(got)
	if err != nil {
		return err
	}
	w, err := protocol.EncodeExecutionEntry(want)
	if err != nil {
		return err
	}
	if !bytes.Equal(g, w) {
		return fmt.Errorf("the action is not its effect's sidecar")
	}
	return nil
}

func encodeTx(tx types.Transaction) ([]byte, error) {
	var buf bytes.Buffer
	if err := tx.MarshalBinary(&buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
