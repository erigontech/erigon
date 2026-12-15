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

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/execution/types"
)

// effectGates admits r and runs the framing and binding gates.
func (r *request) effectGates() ([]candidate, error) {
	s, err := r.admit()
	if err != nil {
		return nil, err
	}
	cands, err := s.checkFraming()
	if err != nil {
		return nil, err
	}
	return cands, s.checkBinding(cands)
}

func TestEffectGatesBindRecordedBatches(t *testing.T) {
	for _, c := range []struct {
		name              string
		outbound, inbound int
	}{
		{name: "captured-devnet-window-84"},
		{name: "captured-devnet-anchor-402"},
		{name: "native-devnet-inbound-204", inbound: 3},
		{name: "native-devnet-mixed-210", outbound: 2, inbound: 1},
		{name: "native-devnet-outbound-216", outbound: 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			cands, err := newRequest(t, loadWindow(t, c.name)).effectGates()
			require.NoError(t, err)
			var in, out int
			for _, cand := range cands {
				if cand.inbound {
					in++
				} else {
					out++
				}
			}
			require.Equal(t, c.outbound, out)
			require.Equal(t, c.inbound, in)
		})
	}
}

func TestEffectGatesRefuse(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	for _, c := range []struct {
		name     string
		evidence func(r *request)
		batch    func(b *protocol.ProofSystemBatch)
		message  string
		detail   func(t *testing.T, r *request, err error)
	}{
		{name: "an outbound event before the terminal block", evidence: func(r *request) {
			r.window[1].outbound = []observation{{tx: 0}}
		}, message: "an outbound event before"},
		{name: "the system address calling another target", evidence: func(r *request) {
			t := r.window[len(r.window)-1]
			t.system[1] = true // the first user transaction
		}, message: "calls another target"},
		{name: "a reverted load names its user transaction", evidence: func(r *request) {
			t := r.window[len(r.window)-1]
			t.receipts[2] = &types.Receipt{Status: types.ReceiptStatusFailed}
		}, message: "transaction 2 reverted", detail: func(t *testing.T, r *request, err error) {
			terminal := r.window[len(r.window)-1]
			rf := (*refusal)(nil)
			require.ErrorAs(t, err, &rf)
			require.NotNil(t, rf.detail)
			out := rf.detail.GetOutbound()
			require.NotNil(t, out)
			require.Equal(t, uint32(3), out.TransactionIndex)
			hash := terminal.block.Transactions()[3].Hash()
			require.Equal(t, hash[:], out.TransactionHash)
		}},
		{name: "a short candidate list", batch: func(b *protocol.ProofSystemBatch) { b.Entries = b.Entries[:len(b.Entries)-1] }, message: "2 effects for 3 candidates"},
		{name: "a failed entry", batch: func(b *protocol.ProofSystemBatch) { b.Entries[3].Success = false }, message: "entry 3: not a successful"},
		{name: "an expected call", batch: func(b *protocol.ProofSystemBatch) {
			b.Entries[3].ExpectedL1ToL2Calls = []protocol.ExpectedCall{{}}
		}, message: "entry 3: not a successful"},
		{name: "another candidate root", batch: func(b *protocol.ProofSystemBatch) { b.Entries[2].RollupUpdates[0].NewRoot[0] ^= 1 }, message: "entry 2: new root"},
		{name: "an anchor with return data", batch: func(b *protocol.ProofSystemBatch) { b.Entries[0].ReturnData = []byte{1} }, message: "not an anchor"},
		{name: "an anchor moving ether", batch: func(b *protocol.ProofSystemBatch) { b.Entries[0].RollupUpdates[0].EtherDelta = big.NewInt(1) }, message: "anchor ether delta"},
		{name: "an anchor rolling hash", batch: func(b *protocol.ProofSystemBatch) { b.Entries[0].RollingHash[0] ^= 1 }, message: "anchor rolling hash"},
		{name: "an outbound claimed inbound", batch: func(b *protocol.ProofSystemBatch) { b.Entries[1].ProxyEntryHash = common.Hash{1} }, message: "claimed inbound true"},
		{name: "an inbound claimed outbound", batch: func(b *protocol.ProofSystemBatch) { b.Entries[3].ProxyEntryHash = common.Hash{} }, message: "claimed inbound false"},
		{name: "an inbound entry with calls", batch: func(b *protocol.ProofSystemBatch) {
			b.Entries[3].L2ToL1Calls = b.Entries[1].L2ToL1Calls
		}, message: "inbound entry with L2-to-L1 calls"},
		{name: "an outbound call with gas", batch: func(b *protocol.ProofSystemBatch) { b.Entries[1].L2ToL1Calls[0].Gas = 1 }, message: "not plain outbound calls"},
		{name: "a static outbound call", batch: func(b *protocol.ProofSystemBatch) { b.Entries[1].L2ToL1Calls[0].IsStatic = true }, message: "not plain outbound calls"},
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
			_, err := r.effectGates()
			require.Error(t, err)
			require.Equal(t, codes.FailedPrecondition, refusalOf(err).code, "%v", err)
			require.ErrorContains(t, err, c.message)
			rf := (*refusal)(nil)
			require.ErrorAs(t, err, &rf)
			if c.detail != nil {
				c.detail(t, r, err)
			} else {
				require.Nil(t, rf.detail, "not actionable")
			}
		})
	}
}

// TestRevertedSiblingLoadNamesItsUser: a reverted load of a transaction's
// sibling calls names its user transaction, as a load of one call does.
func TestRevertedSiblingLoadNamesItsUser(t *testing.T) {
	r := newRequest(t, loadWindow(t, "native-devnet-siblings-1128"))
	terminal := r.window[len(r.window)-1]
	txs := terminal.block.Transactions()
	table, err := protocol.DecodeCanonicalLoadExecutionTable(txs[0].GetData())
	require.NoError(t, err)
	require.Len(t, table.Entries, 2, "a load of two calls")
	terminal.receipts[0] = &types.Receipt{Status: types.ReceiptStatusFailed}
	_, err = r.effectGates()
	rf := (*refusal)(nil)
	require.ErrorAs(t, err, &rf)
	require.NotNil(t, rf.detail, "%v", err)
	require.Equal(t, uint32(1), rf.detail.GetOutbound().GetTransactionIndex())
	hash := txs[1].Hash()
	require.Equal(t, hash[:], rf.detail.GetOutbound().GetTransactionHash())
}

// TestSystemTransactionBeforeTheTerminalBlock: block 1059 carries one
// transaction; recovered from the system address it is refused.
func TestSystemTransactionBeforeTheTerminalBlock(t *testing.T) {
	r := newRequest(t, loadWindow(t, "native-devnet-pure-1062"))
	require.Len(t, r.window[2].block.Transactions(), 1)
	r.window[2].system = []bool{true}
	_, err := r.effectGates()
	require.ErrorContains(t, err, "block 1059 transaction 0: a system or reserved transaction before the terminal block")
}

// TestRevertedDeliveryStaysACandidate: framing leaves a reverted delivery
// to the inbound gate, which names its entry.
func TestRevertedDeliveryStaysACandidate(t *testing.T) {
	r := newRequest(t, loadWindow(t, "native-devnet-mixed-210"))
	r.window[len(r.window)-1].receipts[4] = &types.Receipt{Status: types.ReceiptStatusFailed}
	cands, err := r.effectGates()
	require.NoError(t, err)
	require.True(t, cands[2].inbound)
	require.Equal(t, 4, cands[2].end)
}
