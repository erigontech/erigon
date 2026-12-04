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
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/protocol/da"
)

// daGates admits r and runs the gates through the DA one.
func (r *request) daGates() error {
	s, err := r.admit()
	if err != nil {
		return err
	}
	cands, err := s.checkFraming()
	if err != nil {
		return err
	}
	if err := s.checkBinding(context.Background(), cands); err != nil {
		return err
	}
	in, err := s.checkInbound(cands)
	if err != nil {
		return err
	}
	out, err := s.checkOutbound(cands)
	if err != nil {
		return err
	}
	return s.checkDA(cands, out, in)
}

// rewriteDA re-encodes b's DA payload after mutate.
func rewriteDA(t *testing.T, b *protocol.ProofSystemBatch, mutate func(p *da.Payload, span *da.Span)) {
	t.Helper()
	msgs, err := da.Decode(nil, b.CallData)
	require.NoError(t, err)
	p, err := da.ParsePayload(msgs)
	require.NoError(t, err)
	span, err := da.DecodeSpan(p.Operations)
	require.NoError(t, err)
	mutate(p, span)
	p.Operations = span.Encode()
	b.CallData = da.Encode(p.Messages()...)
}

func TestDAMatchesRecordedWindows(t *testing.T) {
	for _, name := range settledWindows {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, newRequest(t, loadWindow(t, name)).daGates())
		})
	}
}

// TestDARewriteIsIdentity guards the tamper helper: an untouched payload
// re-encodes to the recorded bytes.
func TestDARewriteIsIdentity(t *testing.T) {
	b := loadWindow(t, "captured-devnet-mixed-774").batch(t)
	orig := append([]byte{}, b.CallData...)
	rewriteDA(t, b, func(*da.Payload, *da.Span) {})
	require.Equal(t, orig, b.CallData)
}

func TestDARefuses(t *testing.T) {
	w := loadWindow(t, "captured-devnet-mixed-774")
	for _, c := range []struct {
		name    string
		batch   func(t *testing.T, b *protocol.ProofSystemBatch)
		code    codes.Code
		message string
	}{
		{name: "trailing DA bytes", batch: func(_ *testing.T, b *protocol.ProofSystemBatch) { b.CallData = append(b.CallData, 0) }, code: codes.InvalidArgument, message: "DA payload"},
		{name: "another rollup's DA", batch: func(t *testing.T, b *protocol.ProofSystemBatch) {
			rewriteDA(t, b, func(p *da.Payload, _ *da.Span) { p.RollupID = 2 })
		}, code: codes.FailedPrecondition, message: "another rollup"},
		{name: "a block fewer", batch: func(t *testing.T, b *protocol.ProofSystemBatch) {
			rewriteDA(t, b, func(_ *da.Payload, s *da.Span) { dropBlock(s) })
		}, code: codes.FailedPrecondition, message: "5 blocks for a window of 6"},
		{name: "another beneficiary", batch: func(t *testing.T, b *protocol.ProofSystemBatch) {
			rewriteDA(t, b, func(_ *da.Payload, s *da.Span) { s.Beneficiaries[2][0] ^= 1 })
		}, code: codes.FailedPrecondition, message: "block 771: beneficiary or extra data"},
		{name: "other extra data", batch: func(t *testing.T, b *protocol.ProofSystemBatch) {
			rewriteDA(t, b, func(_ *da.Payload, s *da.Span) { s.ExtraData[5] = []byte{1} })
		}, code: codes.FailedPrecondition, message: "block 774: beneficiary or extra data"},
		{name: "a terminal transaction more", batch: func(t *testing.T, b *protocol.ProofSystemBatch) {
			rewriteDA(t, b, func(_ *da.Payload, s *da.Span) {
				s.Transactions = append(s.Transactions, s.Transactions[len(s.Transactions)-1])
				s.TxCounts[len(s.TxCounts)-1]++
			})
		}, code: codes.FailedPrecondition, message: "terminal block 774"},
		{name: "another terminal transaction", batch: func(t *testing.T, b *protocol.ProofSystemBatch) {
			rewriteDA(t, b, func(_ *da.Payload, s *da.Span) {
				s.Transactions[len(s.Transactions)-1] = append([]byte{}, s.Transactions[0]...)
			})
		}, code: codes.FailedPrecondition, message: "terminal block 774"},
		{name: "an action fewer", batch: func(t *testing.T, b *protocol.ProofSystemBatch) {
			rewriteDA(t, b, func(p *da.Payload, _ *da.Span) { p.Actions = p.Actions[:len(p.Actions)-1] })
		}, code: codes.FailedPrecondition, message: "7 actions for 8 effects"},
		{name: "another outbound return", batch: func(t *testing.T, b *protocol.ProofSystemBatch) {
			rewriteDA(t, b, func(p *da.Payload, _ *da.Span) { p.Actions[0].ReturnData = []byte{1} })
		}, code: codes.FailedPrecondition, message: "entry 1: rolling hash"},
		{name: "another outbound call", batch: func(t *testing.T, b *protocol.ProofSystemBatch) {
			rewriteDA(t, b, func(p *da.Payload, _ *da.Span) { p.Actions[1].Data = []byte{1} })
		}, code: codes.FailedPrecondition, message: "action 1: the action is not"},
		{name: "another inbound return", batch: func(t *testing.T, b *protocol.ProofSystemBatch) {
			rewriteDA(t, b, func(p *da.Payload, _ *da.Span) { p.Actions[5].ReturnData = []byte{1} })
		}, code: codes.FailedPrecondition, message: "action 5: the action is not"},
		{name: "swapped deliveries", batch: func(t *testing.T, b *protocol.ProofSystemBatch) {
			rewriteDA(t, b, func(p *da.Payload, _ *da.Span) { p.Actions[4], p.Actions[5] = p.Actions[5], p.Actions[4] })
		}, code: codes.FailedPrecondition, message: "action 4: the action is not"},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := w.batch(t)
			c.batch(t, b)
			err := newRequest(t, w).withBatch(t, b).daGates()
			require.Equal(t, c.code, refusalOf(err).code, "%v", err)
			require.ErrorContains(t, err, c.message)
		})
	}
}

// dropBlock removes the span's first block, which carries no transaction.
func dropBlock(s *da.Span) {
	if s.TxCounts[0] != 0 {
		panic("first block carries transactions")
	}
	s.TxCounts, s.Beneficiaries, s.ExtraData = s.TxCounts[1:], s.Beneficiaries[1:], s.ExtraData[1:]
}
