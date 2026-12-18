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

package protocol

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/protocol/da"
)

// replayBatch returns batch i of the eez.dev replay and its native payload.
func replayBatch(t *testing.T, i int) (*ProofSystemBatch, *da.NativePayload) {
	t.Helper()
	r, err := testfixtures.LoadEEZDevReplay()
	require.NoError(t, err)
	b := r.Batches[i]
	require.Len(t, b.SlotBlobs, 1)
	p, err := da.DecodeNative(b.Blobs(), r.RollupID)
	require.NoError(t, err)
	batch, err := DecodePostAndVerifyBatch(b.Transaction.Input)
	require.NoError(t, err)
	return batch, p
}

// TestRollupXDeposit rebuilds the Sync block of eez.dev L2 block 1950: the
// delivery of a 0.01 ETH deposit, whose system transaction the reference
// client mined as 0x4fb4890f…2678.
func TestRollupXDeposit(t *testing.T) {
	batch, p := replayBatch(t, 11)
	e, err := NewRollupXReconstruction(p.Txs, 1, 699069)
	require.NoError(t, err)
	require.Empty(t, e.Outbound)
	require.Len(t, e.Inbound, 1)
	inbound, err := e.BindSettlement(batch)
	require.NoError(t, err)
	require.Equal(t, 1, inbound)

	ctx := SyncTxContext{ChainID: 699069, RollupID: 1, EEZL2: RollupXEEZL2Address}
	txs, err := e.SyncSuffix(ctx, nil, []int{0}, 0)
	require.NoError(t, err)
	require.Len(t, txs, 1)
	require.Equal(t, common.HexToHash("0x4fb4890fd715062e52da029a1c3398fda4c97f47b9b0a8d95178f853cfa02678"), crypto.Keccak256Hash(txs[0]))
	tx, err := DecodeSystemTx(txs[0])
	require.NoError(t, err)
	require.Equal(t, uint64(10_000_000_000_000_000), tx.Value.Uint64())
	require.Len(t, tx.Input, 772)

	// Every settlement field binds.
	tampered := *batch
	tampered.Entries = append([]ExecutionEntry(nil), batch.Entries...)
	tampered.Entries[1].ReturnData = []byte{1}
	_, err = e.BindSettlement(&tampered)
	require.ErrorIs(t, err, ErrBinding)
	tampered.Entries = batch.Entries[:1]
	_, err = e.BindSettlement(&tampered)
	require.ErrorIs(t, err, ErrBinding)
	tampered = *batch
	for immediate, ok := range map[int64]bool{0: false, 1: true, 2: true, 3: false} {
		tampered.ImmediateEntryCount = big.NewInt(immediate)
		inbound, err := e.BindSettlement(&tampered)
		if ok {
			require.NoError(t, err, "immediate count %d", immediate)
			require.Equal(t, 1, inbound)
		} else {
			require.ErrorIs(t, err, ErrBinding, "immediate count %d", immediate)
		}
	}

	calls, err := VerifyInbound(&batch.Entries[1], &e.Inbound[0].Entry, 1)
	require.NoError(t, err)
	require.Empty(t, calls, "the deposit makes no call back to L1")
}

func TestRollupXAnchorOnly(t *testing.T) {
	batch, p := replayBatch(t, 12)
	e, err := NewRollupXReconstruction(p.Txs, 1, 699069)
	require.NoError(t, err)
	_, err = e.BindSettlement(batch)
	require.NoError(t, err)
	txs, err := e.SyncSuffix(SyncTxContext{ChainID: 699069, RollupID: 1, EEZL2: RollupXEEZL2Address}, nil, nil, 0)
	require.NoError(t, err)
	require.Empty(t, txs)
}

func TestRollupXSemanticsRejects(t *testing.T) {
	call := func(src, dst uint64) da.SemanticAction {
		return da.SemanticAction{Parent: -1, SourceRollupID: src, TargetRollupID: dst, Success: true}
	}
	for name, txs := range map[string][]da.SemanticTx{
		"no call":          {{Origin: 0}},
		"foreign origin":   {{Origin: 2, Actions: []da.SemanticAction{call(2, 1)}}},
		"foreign target":   {{Origin: 0, Actions: []da.SemanticAction{call(0, 2)}}},
		"unsigned origin":  {{Origin: 1, Actions: []da.SemanticAction{call(1, 0)}}},
		"outbound inbound": {{Origin: 0, Actions: []da.SemanticAction{call(0, 1)}}, {Origin: 1, Actions: []da.SemanticAction{call(1, 0)}}},
	} {
		_, err := NewRollupXReconstruction(txs, 1, 699069)
		require.ErrorIs(t, err, ErrSemantics, name)
	}
	// A failed L1 root keeps its callbacks and delivers nothing; a reverted
	// successful one cannot have any.
	failed := []da.SemanticTx{{Origin: 0, Actions: []da.SemanticAction{{Parent: -1, SourceRollupID: 0, TargetRollupID: 1}, {Parent: 0, SourceRollupID: 1, Success: true}}}}
	e, err := NewRollupXReconstruction(failed, 1, 699069)
	require.NoError(t, err)
	require.Empty(t, e.Inbound)
	failed[0].Actions[0].Success, failed[0].Actions[0].RevertSpans = true, []int{2}
	_, err = NewRollupXReconstruction(failed, 1, 699069)
	require.ErrorIs(t, err, ErrMaterialize)
}

// boundBatch returns the batch settling txs, a transaction of rollup 1 and
// chain 1 per entry, with immediate counts at the outbound boundary.
func boundBatch(t *testing.T, txs []da.SemanticTx) *ProofSystemBatch {
	t.Helper()
	update := func(marker byte) []RollupUpdate {
		return []RollupUpdate{{RollupID: 1, EtherDelta: new(big.Int), CurrentRoot: common.Hash{31: marker}, NewRoot: common.Hash{31: marker + 1}}}
	}
	anchor := ExecutionEntry{RollupUpdates: update(1), DestinationRollupID: 1, Success: true}
	seed := L1EntrySeed(anchor.RollupUpdates, common.Hash{})
	anchor.RollingHash = seed.Sum()
	b := &ProofSystemBatch{Entries: []ExecutionEntry{anchor}, ImmediateEntryCount: big.NewInt(1), ImmediateStaticEntryCount: new(big.Int)}
	for i := range txs {
		batches, err := materializeBatches(txs[i].Actions, txs[i].Origin)
		require.NoError(t, err)
		l1 := batches[MainnetRollupID]
		for j := range l1.entries {
			l1.entries[j].RollupUpdates = update(byte(len(b.Entries) + 1))
		}
		require.NoError(t, finalizeL1EntryTraces(l1.entries, l1.traces))
		b.Entries = append(b.Entries, l1.entries...)
		for j := range l1.staticEntries {
			l1.staticEntries[j].ExpectedRoots = []ExpectedRootPerRollup{{RollupID: 1, Root: common.Hash{0x42}}}
		}
		b.StaticEntries = append(b.StaticEntries, l1.staticEntries...)
		if txs[i].Origin != MainnetRollupID {
			b.ImmediateEntryCount.Add(b.ImmediateEntryCount, big.NewInt(1))
		}
	}
	return b
}

// TestRollupXRetunedDispatch: the cross-chain transactions, not the
// batch's immediate counts, tell outbound hosts from inbound entries.
func TestRollupXRetunedDispatch(t *testing.T) {
	txs := []da.SemanticTx{
		{Origin: 1, TxData: baselineTx(t), Actions: []da.SemanticAction{rootRetryAction(-1, 1, 0, 1)}},
		{Origin: 0, Actions: []da.SemanticAction{rootRetryAction(-1, 0, 1, 2), static(rootRetryAction(-1, 0, 1, 3))}},
	}
	e, err := NewRollupXReconstruction(txs, 1, 1)
	require.NoError(t, err)
	b := boundBatch(t, txs)
	require.Len(t, b.Entries, 3)
	require.Len(t, b.StaticEntries, 1)
	for _, immediate := range []int64{2, 3} {
		for _, statics := range []int64{0, 1} {
			b.ImmediateEntryCount, b.ImmediateStaticEntryCount = big.NewInt(immediate), big.NewInt(statics)
			inbound, err := e.BindSettlement(b)
			if immediate == 2 && statics != 0 {
				require.ErrorIs(t, err, ErrBinding)
				continue
			}
			require.NoError(t, err, "immediate %d, static %d", immediate, statics)
			require.Equal(t, 2, inbound)
		}
	}
	for _, counts := range [][2]int64{{0, 0}, {1, 0}, {4, 0}, {3, 2}} {
		b.ImmediateEntryCount, b.ImmediateStaticEntryCount = big.NewInt(counts[0]), big.NewInt(counts[1])
		_, err := e.BindSettlement(b)
		require.ErrorIs(t, err, ErrBinding, "counts %v", counts)
	}
}
