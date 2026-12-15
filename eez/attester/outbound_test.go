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

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/eez/protocol"
)

// outboundGates admits r and runs the gates through the outbound one.
func (r *request) outboundGates() ([]outbound, error) {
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
	return s.checkOutbound(cands)
}

func TestOutboundAuthorizesRecordedCalls(t *testing.T) {
	for name, n := range map[string]int{
		"native-devnet-mixed-210": 2, "native-devnet-outbound-216": 2, "native-devnet-inbound-204": 0,
	} {
		t.Run(name, func(t *testing.T) {
			out, err := newRequest(t, loadWindow(t, name)).outboundGates()
			require.NoError(t, err)
			require.Len(t, out, n)
		})
	}
}

func TestOutboundRefuses(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	// Entries 1 and 2 are the outbound pairs, users at transactions 1 and 3.
	for _, c := range []struct {
		name     string
		evidence func(r *request)
		batch    func(b *protocol.ProofSystemBatch)
		message  string
		// poisoned is the user transaction the refusal names, -1 for none.
		poisoned int
	}{
		{name: "no event", evidence: func(r *request) { terminal(r).outbound = terminal(r).outbound[1:] }, message: "transaction 1 emits no outbound event", poisoned: 1},
		{name: "a malformed event", evidence: func(r *request) { terminal(r).outbound[0].event = nil }, message: "malformed", poisoned: 1},
		{name: "call gas", evidence: func(r *request) {
			ev := *terminal(r).outbound[1].event
			ev.CallGas = 1
			terminal(r).outbound[1].event = &ev
		}, message: "call gas 1", poisoned: 3},
		{name: "two events", evidence: func(r *request) {
			terminal(r).outbound = append(terminal(r).outbound, terminal(r).outbound[0])
		}, message: "emits 2 outbound events", poisoned: -1},
		{name: "an event no effect claims", evidence: func(r *request) {
			terminal(r).outbound = append(terminal(r).outbound, observation{tx: 8, event: terminal(r).outbound[0].event})
		}, message: "transaction 8: an outbound event no effect claims", poisoned: -1},
		{name: "no preceding system transaction", evidence: func(r *request) { terminal(r).system[2] = false }, message: "transaction 3 does not follow a system transaction", poisoned: -1},
		{name: "a call from another rollup", batch: func(b *protocol.ProofSystemBatch) { b.Entries[2].L2ToL1Calls[0].SourceRollupID = 2 }, message: "entry 2: a call from rollup 2", poisoned: -1},
		{name: "a call from the system address", batch: func(b *protocol.ProofSystemBatch) {
			b.Entries[2].L2ToL1Calls[0].SourceAddress = protocol.SystemAddress
		}, message: "entry 2: a call from the system address", poisoned: -1},
		{name: "return data", batch: func(b *protocol.ProofSystemBatch) { b.Entries[2].ReturnData = []byte{1} }, message: "entry 2: return data", poisoned: -1},
		{name: "another ether delta", batch: func(b *protocol.ProofSystemBatch) { b.Entries[2].RollupUpdates[0].EtherDelta = big.NewInt(1) }, message: "entry 2: ether delta", poisoned: -1},
		{name: "another call", batch: func(b *protocol.ProofSystemBatch) { b.Entries[2].L2ToL1Calls[0].Data = []byte{1} }, message: "entry 2: call hash", poisoned: -1},
		{name: "a call no event claims", batch: func(b *protocol.ProofSystemBatch) {
			b.Entries[1].L2ToL1Calls = append(b.Entries[1].L2ToL1Calls, b.Entries[1].L2ToL1Calls[0])
		}, message: "transaction 1 emits 1 outbound events for 2 calls", poisoned: -1},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRequest(t, w)
			if c.batch != nil {
				b := w.batch(t)
				c.batch(b)
				r = r.withBatch(t, b)
			}
			if c.evidence != nil {
				c.evidence(r)
			}
			_, err := r.outboundGates()
			require.Equal(t, codes.FailedPrecondition, refusalOf(err).code, "%v", err)
			require.ErrorContains(t, err, c.message)
			rf := (*refusal)(nil)
			require.ErrorAs(t, err, &rf)
			if c.poisoned < 0 {
				require.Nil(t, rf.detail)
				return
			}
			out := rf.detail.GetOutbound()
			require.NotNil(t, out)
			require.Equal(t, uint32(c.poisoned), out.TransactionIndex)
			hash := terminal(r).block.Transactions()[c.poisoned].Hash()
			require.Equal(t, hash[:], out.TransactionHash)
		})
	}
}

func TestOutboundAfterInbound(t *testing.T) {
	r := newRequest(t, loadWindow(t, "native-devnet-mixed-210"))
	s, err := r.admit()
	require.NoError(t, err)
	cands, err := s.checkFraming()
	require.NoError(t, err)
	cands[0], cands[2] = cands[2], cands[0]
	_, err = s.checkOutbound(cands)
	require.ErrorContains(t, err, "an outbound effect after an inbound one")
}

func terminal(r *request) *checked { return r.window[len(r.window)-1] }
