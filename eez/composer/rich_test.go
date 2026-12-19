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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/execution/types"
)

// TestRichBlockRoundTrip: a composition read back from its rich Sync block
// settles in the batch its own effects make, byte for byte, with its L1
// context, outbound gas, triggers and held transactions.
func TestRichBlockRoundTrip(t *testing.T) {
	f := newCrossFixture(t)
	trigger := f.hold(t, 0, f.call.Source, f.call.Data)
	first, second := f.holdOutbound(t, 0), f.holdOutbound(t, 1)
	fx := f.compose(t)
	require.NotNil(t, fx)
	sync := f.sealed(t, fx.txs)
	rich, err := fx.richBlock(sync, 1)
	require.NoError(t, err)
	require.Len(t, rich.Compositions, 1)
	require.Len(t, rich.OutboundUserTxs, 2)
	// L1 consumes the deferred entry, which the sidecar's delivery answers.
	c := rich.Compositions[0]
	require.Zero(t, c.GetSourceRollup())
	source, err := protocol.DecodeCanonicalBatch(c.GetSourceBatch())
	require.NoError(t, err)
	require.Len(t, source.Entries, 1)
	deferred := inboundEntry(fx.deliveries[0].Sidecar)
	want, err := protocol.ExecutionEntryHash(&deferred)
	require.NoError(t, err)
	got, err := protocol.ExecutionEntryHash(&source.Entries[0])
	require.NoError(t, err)
	require.Equal(t, want, got)
	re, err := readRich(rich, 1)
	require.NoError(t, err)

	require.Equal(t, sync.Hash(), re.block.Hash())
	require.Equal(t, fx.anchor, re.l1Parent)
	require.Equal(t, sync.Time(), re.l1Time)
	require.Equal(t, fx.targetGas, re.targetGas)
	require.Len(t, re.triggers, 1)
	require.Equal(t, trigger.Hash, re.triggers[0].Hash())
	var txs []common.Hash
	for _, tx := range re.txs {
		txs = append(txs, common.BytesToHash(tx.GetHash()))
	}
	require.Equal(t, []common.Hash{first.Hash, second.Hash, trigger.Hash}, txs)
	require.Equal(t, composepb.Direction_DIRECTION_INBOUND, re.txs[2].GetDirection())

	direct := Effects{Outbound: fx.outbound}
	for _, d := range fx.deliveries {
		direct.Inbound = append(direct.Inbound, *d.Sidecar)
	}
	candidates := []common.Hash{{1}, {2}, {3}, sync.Hash()}
	encode := func(fx Effects) []byte {
		b, err := f.c.batcher.Batch(sync.ParentHash(), []*types.Block{sync}, fx, candidates, true)
		require.NoError(t, err)
		enc, err := protocol.EncodePostAndVerifyBatch(b)
		require.NoError(t, err)
		return enc
	}
	require.Equal(t, encode(direct), encode(re.fx))
}

// TestPrefixesOfNativeWindow: the prefixes named for window 210's Sync block
// are the blocks its recorded batch's entries settle, the block itself last
// and not assembled again.
func TestPrefixesOfNativeWindow(t *testing.T) {
	f := newCrossFixture(t)
	sync := f.w.sync
	assembled := 0
	f.onAssemble = func() { assembled++ }
	r := &composepb.RichSyncBlock{}
	require.NoError(t, f.c.prefixes(t.Context(), r, nil, sync.Transactions(), sync))
	var roots [][]byte
	for _, e := range f.w.batch.Entries {
		roots = append(roots, e.RollupUpdates[0].NewRoot[:])
	}
	require.Equal(t, roots, append([][]byte{r.Anchor}, r.PerEffect...))
	require.Equal(t, len(roots)-1, assembled)
}

// TestRichHash: a rich Sync block's block is named by its header alone,
// whether or not the rest reads; a block holding no item names none.
func TestRichHash(t *testing.T) {
	f := newCrossFixture(t)
	f.hold(t, 0, f.call.Source, f.call.Data)
	fx := f.compose(t)
	require.NotNil(t, fx)
	sync := f.sealed(t, fx.txs)
	rich, err := fx.richBlock(sync, 1)
	require.NoError(t, err)
	require.Equal(t, sync.Hash(), richHash(rich))
	rich.L1Context = nil
	require.Equal(t, sync.Hash(), richHash(rich))
	for _, block := range [][]byte{nil, {0x80}, {0xc0}} {
		rich.Block = block
		require.Zero(t, richHash(rich), "%x", block)
	}
}

// TestReadRichRefuses: a rich Sync block missing what the settlement reads
// is refused.
func TestReadRichRefuses(t *testing.T) {
	f := newCrossFixture(t)
	f.hold(t, 0, f.call.Source, f.call.Data)
	fx := f.compose(t)
	require.NotNil(t, fx)
	sync := f.sealed(t, fx.txs)
	for name, edit := range map[string]func(*composepb.RichSyncBlock){
		"no block":            func(r *composepb.RichSyncBlock) { r.Block = nil },
		"no L1 context":       func(r *composepb.RichSyncBlock) { r.L1Context = nil },
		"no held transaction": func(r *composepb.RichSyncBlock) { r.Compositions[0].HeldTx = nil },
		"a held transaction not inbound": func(r *composepb.RichSyncBlock) {
			r.Compositions[0].HeldTx = bytes.Repeat([]byte{0xe}, 32)
		},
		"another rollup": func(r *composepb.RichSyncBlock) { r.Compositions[0].Targets[0].RollupId = new(uint64) },
		"non-canonical batch": func(r *composepb.RichSyncBlock) {
			r.Compositions[0].Targets[0].Batch = append(r.Compositions[0].Targets[0].Batch, 0)
		},
		"undecodable trigger":    func(r *composepb.RichSyncBlock) { r.InboundL1Txs[0] = []byte{0xff} },
		"non-canonical outbound": func(r *composepb.RichSyncBlock) { r.OutboundEntries = [][]byte{{0}} },
	} {
		t.Run(name, func(t *testing.T) {
			rich, err := fx.richBlock(sync, 1)
			require.NoError(t, err)
			edit(rich)
			_, err = readRich(rich, 1)
			require.Error(t, err)
		})
	}
}
