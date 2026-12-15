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
package deriver

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/protocol/da"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// appliedAll is the settlement of every entry of b, roles assigned as the
// attribution assigns them.
func appliedAll(b *protocol.ProofSystemBatch) *protocol.Settlement {
	s := &protocol.Settlement{}
	var outbound, inbound int
	for i := range b.Entries {
		e := &b.Entries[i]
		a := protocol.AppliedEntry{Index: i}
		switch {
		case e.ProxyEntryHash != (common.Hash{}):
			a.Role, a.Ordinal = protocol.RoleInbound, inbound
			inbound++
		case len(e.L2ToL1Calls) == 0:
			a.Role = protocol.RoleAnchor
		default:
			a.Role, a.Ordinal = protocol.RoleOutbound, outbound
			outbound++
		}
		s.Applied = append(s.Applied, a)
	}
	return s
}

type window468 struct {
	batch   *protocol.ProofSystemBatch
	payload *Payload
	txs     [][]byte
}

// loadWindow468 loads the recorded Sync block with system transactions, of
// type 0x76: their calls are the calls of the type-0x45 transactions that
// replace them.
func loadWindow468(t *testing.T) *window468 {
	t.Helper()
	systemtx.Register()
	w, err := testfixtures.LoadWindow("captured-devnet-window-468")
	require.NoError(t, err)
	r := &window468{}
	r.batch, err = protocol.DecodePostAndVerifyBatch(w.PostBatch)
	require.NoError(t, err)
	r.payload, err = DecodePayload(r.batch, 1)
	require.NoError(t, err)
	block := new(types.Block)
	require.NoError(t, rlp.DecodeBytes(w.Blocks[len(w.Blocks)-1].RLP, block))
	for _, tx := range block.Transactions() {
		var buf bytes.Buffer
		require.NoError(t, tx.MarshalBinary(&buf))
		r.txs = append(r.txs, buf.Bytes())
	}
	return r
}

var (
	ctx468    = protocol.SyncTxContext{ChainID: 6290, RollupID: 1, EEZL2: protocol.EEZL2Address}
	parent468 = common.Hash{0x99}
)

// native is the type-0x45 transaction of group index that makes the call
// of the recorded type-0x76 transaction legacy.
func native(t *testing.T, legacy []byte, index uint64) []byte {
	t.Helper()
	body, err := protocol.DecodeSystemTx(legacy)
	require.NoError(t, err)
	enc, err := (&protocol.NativeTx{
		ChainID:    body.ChainID,
		SourceHash: protocol.SourceHash(body.ChainID, parent468, index),
		GasLimit:   protocol.NativeTxGasCap,
		To:         body.To,
		Value:      body.Value,
		Input:      body.Input,
	}).MarshalBinary()
	require.NoError(t, err)
	return enc
}

// TestSyncBlockWindow468 rebuilds the recorded Sync block with system
// transactions, two outbound pairs and a delivery, with type-0x45
// transactions in place of type 0x76: the groups at indexes 0 to 2.
func TestSyncBlockWindow468(t *testing.T) {
	w := loadWindow468(t)
	sb, err := BuildSyncBlock(w.payload, appliedAll(w.batch), ctx468, parent468)
	require.NoError(t, err)
	want := [][]byte{native(t, w.txs[0], 0), w.txs[1], native(t, w.txs[2], 1), w.txs[3], native(t, w.txs[4], 2)}
	require.Equal(t, append(want, w.txs[5:]...), sb.Txs)
	require.Len(t, sb.Outbound, 2)
}

// TestSyncBlockPartialAndResumed: a group keeps its index whatever L1 applied
// before it, and applied entries need a live batch's L1 parent.
func TestSyncBlockPartialAndResumed(t *testing.T) {
	w := loadWindow468(t)
	all := appliedAll(w.batch).Applied
	user0, user1 := w.txs[1], w.txs[3]

	for _, tc := range []struct {
		name    string
		applied []protocol.AppliedEntry
		want    [][]byte
	}{
		{"anchor only", all[:1], nil},
		{"anchor and first outbound", all[:2], [][]byte{native(t, w.txs[0], 0), user0}},
		{"second outbound only", all[2:3], [][]byte{native(t, w.txs[2], 1), user1}},
		{"delivery only", all[3:], [][]byte{native(t, w.txs[4], 2)}},
		{"first outbound and delivery", []protocol.AppliedEntry{all[1], all[3]}, [][]byte{native(t, w.txs[0], 0), user0, native(t, w.txs[4], 2)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sb, err := BuildSyncBlock(w.payload, &protocol.Settlement{Applied: tc.applied}, ctx468, parent468)
			require.NoError(t, err)
			require.Equal(t, append(tc.want, w.txs[5:]...), sb.Txs)
		})
	}

	_, err := BuildSyncBlock(w.payload, appliedAll(w.batch), ctx468, common.Hash{})
	require.ErrorIs(t, err, ErrSyncBlock, "a timeless batch")
	beyond := protocol.AppliedEntry{Index: 9, Role: protocol.RoleOutbound, Ordinal: 2}
	_, err = BuildSyncBlock(w.payload, &protocol.Settlement{Applied: []protocol.AppliedEntry{beyond}}, ctx468, parent468)
	require.ErrorIs(t, err, ErrSyncBlock)
	beyond.Role = protocol.RoleInbound
	_, err = BuildSyncBlock(w.payload, &protocol.Settlement{Applied: []protocol.AppliedEntry{beyond}}, ctx468, parent468)
	require.ErrorIs(t, err, ErrSyncBlock)

	short := *w.payload
	spanCopy := *w.payload.Span
	spanCopy.TxCounts = append([]uint32(nil), spanCopy.TxCounts...)
	spanCopy.TxCounts[len(spanCopy.TxCounts)-1] = 1
	spanCopy.Transactions = spanCopy.Transactions[:1]
	short.Span = &spanCopy
	_, err = BuildSyncBlock(&short, appliedAll(w.batch), ctx468, parent468)
	require.ErrorIs(t, err, ErrSyncBlock)
}

func TestResumeTxs(t *testing.T) {
	a, b, c := []byte{1}, []byte{2}, []byte{3}
	settled, other := common.Hash{1}, common.Hash{2}

	_, replay := ResumeTxs(settled, settled, [][]byte{a}, [][]byte{b})
	require.False(t, replay, "local is the settled block")

	txs, replay := ResumeTxs(other, settled, [][]byte{a}, [][]byte{b, c})
	require.True(t, replay)
	require.Equal(t, [][]byte{a, b, c}, txs)

	txs, _ = ResumeTxs(other, settled, [][]byte{a, b, c}, [][]byte{b, c})
	require.Equal(t, [][]byte{a, b, c}, txs, "content the block ends with is not appended twice")

	txs, replay = ResumeTxs(other, settled, [][]byte{a}, nil)
	require.True(t, replay, "a differing block is rebuilt even without new content")
	require.Equal(t, [][]byte{a}, txs)
}

func TestResumeNativeTxs(t *testing.T) {
	native := func(gas uint64) []byte {
		enc, err := (&protocol.NativeTx{ChainID: 699169, SourceHash: common.Hash{7}, GasLimit: gas, To: protocol.RollupXEEZL2Address, Input: []byte{1}}).MarshalBinary()
		require.NoError(t, err)
		return enc
	}
	user := []byte{2}
	entry, final, other := common.Hash{1}, common.Hash{2}, common.Hash{3}
	s := &protocol.Settlement{EntryState: entry, FinalState: final}
	suffix := [][]byte{native(protocol.NativeTxGasCap), user}

	_, replay, err := ResumeNativeTxs(final, s, [][]byte{user, native(1_000), user}, suffix)
	require.NoError(t, err)
	require.False(t, replay, "the settled block, its native gas limit bound to its position")

	txs, replay, err := ResumeNativeTxs(entry, s, [][]byte{user}, suffix)
	require.NoError(t, err)
	require.True(t, replay)
	require.Equal(t, append([][]byte{user}, suffix...), txs)

	_, _, err = ResumeNativeTxs(final, s, [][]byte{user, user, user}, suffix)
	require.ErrorIs(t, err, ErrResume, "the settled block ends with other transactions")
	_, _, err = ResumeNativeTxs(final, s, [][]byte{user}, suffix)
	require.ErrorIs(t, err, ErrResume, "the settled block is shorter than its suffix")
	_, _, err = ResumeNativeTxs(other, s, [][]byte{user}, suffix)
	require.ErrorIs(t, err, ErrResume)
}

// TestSyncBlockSiblingCalls: a bracket of calls to L1 is one group, one load
// with a row per call before its user transaction; a bracket of calls into
// the rollup is one delivery, and diverges with two.
func TestSyncBlockSiblingCalls(t *testing.T) {
	toL1 := func(to byte) da.Action {
		return da.Action{SourceRollupID: 1, TargetRollupID: protocol.MainnetRollupID, SourceAddress: common.Address{0xa}, TargetAddress: common.Address{to}, Data: []byte{}, Success: true, ReturnData: []byte{}}
	}
	fromL1 := da.Action{SourceRollupID: protocol.MainnetRollupID, TargetRollupID: 1, SourceAddress: common.Address{0xb}, TargetAddress: common.Address{0xc}, Data: []byte{}, Success: true, ReturnData: []byte{}}
	span := &da.Span{TxCounts: []uint32{2}, Beneficiaries: []common.Address{{}}, ExtraData: [][]byte{{}}, Transactions: [][]byte{{0xf0}, {0xf1}}}
	p := &Payload{Span: span, Brackets: [][]da.Action{{toL1(1), toL1(2)}, {fromL1}}}
	applied := &protocol.Settlement{Applied: []protocol.AppliedEntry{
		{Index: 1, Role: protocol.RoleOutbound, Ordinal: 0},
		{Index: 2, Role: protocol.RoleInbound, Ordinal: 0},
	}}

	sb, err := BuildSyncBlock(p, applied, ctx468, parent468)
	require.NoError(t, err)
	require.Len(t, sb.Txs, 4)
	require.Equal(t, [][]byte{{0xf0}, {0xf1}}, [][]byte{sb.Txs[1], sb.Txs[3]})
	load, err := protocol.DecodeNativeTx(sb.Txs[0])
	require.NoError(t, err)
	require.Equal(t, protocol.SourceHash(ctx468.ChainID, parent468, 0), load.SourceHash)
	table, err := protocol.DecodeLoadExecutionTable(load.Input)
	require.NoError(t, err)
	require.Len(t, table.Entries, 2, "a row per sibling call")
	delivery, err := protocol.DecodeNativeTx(sb.Txs[2])
	require.NoError(t, err)
	require.Equal(t, protocol.SourceHash(ctx468.ChainID, parent468, 1), delivery.SourceHash, "after the one outbound group")
	require.Len(t, sb.Outbound, 2)

	p.Brackets = [][]da.Action{{fromL1, fromL1}}
	_, err = BuildSyncBlock(p, &protocol.Settlement{Applied: applied.Applied[1:]}, ctx468, parent468)
	require.ErrorIs(t, err, ErrSyncBlock)
}
