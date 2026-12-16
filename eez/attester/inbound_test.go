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
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/types"
)

// inboundGates admits r and runs the gates through the inbound one.
func (r *request) inboundGates() ([]*protocol.IncomingCall, error) {
	s, err := r.admit()
	if err != nil {
		return nil, err
	}
	cands, err := s.checkFraming()
	if err != nil {
		return nil, err
	}
	if err := s.checkBinding(cands); err != nil {
		return nil, err
	}
	return s.checkInbound(cands)
}

func TestInboundAuthorizesRecordedDeliveries(t *testing.T) {
	for name, n := range map[string]int{"native-devnet-inbound-204": 3, "native-devnet-mixed-210": 1, "native-devnet-outbound-216": 0} {
		t.Run(name, func(t *testing.T) {
			w := loadWindow(t, name)
			calls, err := newRequest(t, w).inboundGates()
			require.NoError(t, err)
			require.Len(t, calls, n)
			b := w.batch(t)
			k := 0
			for _, e := range b.Entries[1:] {
				if e.ProxyEntryHash != ([32]byte{}) {
					require.Zero(t, e.RollupUpdates[0].EtherDelta.Cmp(calls[k].Value), "entry ether delta %v, delivered %v", e.RollupUpdates[0].EtherDelta, calls[k].Value)
					k++
				}
			}
		})
	}
}

func TestInboundRefuses(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	// Entry 5 is the first delivery, transaction 8 of the terminal block.
	for _, c := range []struct {
		name    string
		batch   func(b *protocol.ProofSystemBatch)
		message string
	}{
		{name: "another proxy hash", batch: func(b *protocol.ProofSystemBatch) { b.Entries[3].ProxyEntryHash[0] ^= 1 }, message: "entry 3: proxy entry hash"},
		{name: "other return data", batch: func(b *protocol.ProofSystemBatch) { b.Entries[3].ReturnData = []byte{1} }, message: "entry 3: return data"},
		{name: "another ether delta", batch: func(b *protocol.ProofSystemBatch) {
			b.Entries[3].RollupUpdates[0].EtherDelta = new(big.Int).Add(b.Entries[3].RollupUpdates[0].EtherDelta, big.NewInt(1))
		}, message: "entry 3: ether delta"},
		{name: "another rolling hash", batch: func(b *protocol.ProofSystemBatch) { b.Entries[3].RollingHash[0] ^= 1 }, message: "entry 3: rolling hash"},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := w.batch(t)
			c.batch(b)
			_, err := newRequest(t, w).withBatch(t, b).inboundGates()
			require.Equal(t, codes.FailedPrecondition, refusalOf(err).code, "%v", err)
			require.ErrorContains(t, err, c.message)
			rf := (*refusal)(nil)
			require.ErrorAs(t, err, &rf)
			require.Nil(t, rf.detail, "a claim mismatch is not actionable")
		})
	}
}

// TestRevertedDeliveryNamesItsEntry: a delivery that reverted is refused
// with its entry's index and hash, for the composer to evict.
func TestRevertedDeliveryNamesItsEntry(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	r := newRequest(t, w)
	r.window[len(r.window)-1].receipts[4] = &types.Receipt{Status: types.ReceiptStatusFailed}
	_, err := r.inboundGates()
	require.ErrorContains(t, err, "entry 3: its delivery reverted")
	rf := (*refusal)(nil)
	require.ErrorAs(t, err, &rf)
	in := rf.detail.GetInbound()
	require.NotNil(t, in)
	require.Equal(t, uint32(3), in.EntryIndex)
	hash, err := protocol.ExecutionEntryHash(&w.batch(t).Entries[3])
	require.NoError(t, err)
	require.Equal(t, hash[:], in.EntryHash)
}

func TestDeliveredRefuses(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	r := newRequest(t, w)
	s, err := r.admit()
	require.NoError(t, err)
	orig := s.terminal().block.Transactions()[4].(*systemtx.NativeTransaction)
	_, err = s.delivered(orig)
	require.NoError(t, err)
	table := func(mutate func(tb *protocol.L2ExecutionTable)) func(body *protocol.NativeTx) {
		return func(body *protocol.NativeTx) {
			tb, err := protocol.DecodeExecuteIncomingCrossChainCall(body.Input)
			require.NoError(t, err)
			mutate(tb)
			body.Input, err = protocol.EncodeExecuteIncomingCrossChainCall(tb)
			require.NoError(t, err)
		}
	}
	for _, c := range []struct {
		name    string
		mutate  func(body *protocol.NativeTx)
		message string
	}{
		{name: "trailing calldata", mutate: func(body *protocol.NativeTx) { body.Input = append(append([]byte{}, body.Input...), 0) }, message: "not canonical"},
		{name: "another value", mutate: func(body *protocol.NativeTx) { body.Value = *new(uint256.Int).AddUint64(&body.Value, 1) }, message: "transaction value"},
		{name: "two entries", mutate: table(func(tb *protocol.L2ExecutionTable) { tb.Entries = append(tb.Entries, tb.Entries[0]) }), message: "not one entry"},
		{name: "two calls", mutate: table(func(tb *protocol.L2ExecutionTable) {
			tb.Entries[0].IncomingCalls = append(tb.Entries[0].IncomingCalls, tb.Entries[0].IncomingCalls[0])
		}), message: "2 calls"},
		{name: "a call from a rollup", mutate: table(func(tb *protocol.L2ExecutionTable) { tb.Entries[0].IncomingCalls[0].SourceRollupID = 2 }), message: "from rollup 2"},
		{name: "a call with gas", mutate: table(func(tb *protocol.L2ExecutionTable) { tb.Entries[0].IncomingCalls[0].Gas = 1 }), message: "gas-bound"},
		{name: "a failed entry", mutate: table(func(tb *protocol.L2ExecutionTable) { tb.Entries[0].Success = false }), message: "not a successful one"},
		{name: "an outgoing call", mutate: table(func(tb *protocol.L2ExecutionTable) {
			tb.Entries[0].ExpectedOutgoingCalls = []protocol.ExpectedCall{{}}
		}), message: "without outgoing calls"},
		{name: "another proxy hash", mutate: table(func(tb *protocol.L2ExecutionTable) { tb.Entries[0].ProxyEntryHash[0] ^= 1 }), message: "proxy hash"},
		{name: "another rolling hash", mutate: table(func(tb *protocol.L2ExecutionTable) { tb.Entries[0].RollingHash[0] ^= 1 }), message: "rolling hash"},
	} {
		t.Run(c.name, func(t *testing.T) {
			body := orig.Body()
			body.Input = append([]byte{}, body.Input...)
			c.mutate(&body)
			tx, err := systemtx.NewNative(body)
			require.NoError(t, err)
			_, err = s.delivered(tx)
			require.ErrorContains(t, err, c.message)
		})
	}
}
