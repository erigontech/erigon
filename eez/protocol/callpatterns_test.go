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
	"bytes"
	"math/big"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/protocol/da"
	"github.com/erigontech/erigon/execution/types"
)

// The cases port the call-pattern tests of eez-rollupX 8ca0bf2346:
// crates/eez-protocol/tests/call_patterns.rs and call_patterns/, and the unit
// tests of entries/materialize.rs and entries/verify.rs.

// readCall is a successful static read from src to dst.
func readCall(parent int, src, dst uint64) da.SemanticAction {
	return da.SemanticAction{
		Parent:         parent,
		Static:         true,
		SourceRollupID: src,
		SourceAddress:  common.Address{19: byte(src + 1)},
		TargetRollupID: dst,
		TargetAddress:  common.Address{19: byte(dst + 1)},
		Data:           []byte{0x12, 0x34, 0x56, 0x78},
		Success:        true,
		ReturnData:     []byte{0x77},
	}
}

// writeCall is readCall as a mutable call.
func writeCall(parent int, src, dst uint64) da.SemanticAction {
	a := readCall(parent, src, dst)
	a.Static = false
	return a
}

// recursiveRead is a static read whose calldata carries its remaining depth,
// so the reads of a chain differ.
func recursiveRead(parent int, src, dst uint64, depth byte) da.SemanticAction {
	a := readCall(parent, src, dst)
	a.Data = append(append([]byte{0x48, 0x54, 0x3e, 0x5e}, make([]byte, 31)...), depth)
	return a
}

func outcome(a da.SemanticAction, success bool, returnData ...byte) da.SemanticAction {
	a.Success, a.ReturnData = success, returnData
	return a
}

func withData(a da.SemanticAction, data ...byte) da.SemanticAction {
	a.Data = data
	return a
}

func withSpans(a da.SemanticAction, spans ...int) da.SemanticAction {
	a.RevertSpans = spans
	return a
}

// materializeSettled materializes calls starting on origin and settles the
// L1 tables.
func materializeSettled(t *testing.T, calls []da.SemanticAction, origin uint64) (l1, l2 *materializedBatch) {
	t.Helper()
	batches, err := materializeBatches(calls, origin)
	require.NoError(t, err)
	l1, l2 = batches[MainnetRollupID], batches[matRollup]
	require.NotNil(t, l1)
	settle(t, l1)
	return l1, l2
}

// outboundFacts verifies the settled host of an L2 transaction against its
// sources.
func outboundFacts(l1, l2 *materializedBatch) (*facts, error) {
	return verifyOutbound(&l1.entries[0], l2.entries, l2.l2StaticEntries, matRollup)
}

// netToL2 is the value verification saw cross to the rollup, net of the
// value leaving it.
func netToL2(f *facts) *big.Int { return new(big.Int).Sub(&f.toL2, &f.toL1) }

func callHash(t *testing.T, a *da.SemanticAction) common.Hash {
	t.Helper()
	h, err := destinationCallHash(a)
	require.NoError(t, err)
	return h
}

func TestStaticFailedCallback(t *testing.T) {
	r := matRollup
	for _, sourceSuccess := range []bool{true, false} {
		calls := []da.SemanticAction{
			outcome(readCall(-1, r, l1), sourceSuccess, 0x77),
			outcome(readCall(0, l1, r), false, 0xde, 0xad),
		}
		host, source := materializeSettled(t, calls, r)
		s := source.l2StaticEntries[0]
		require.Equal(t, crypto.Keccak256Hash(append(make([]byte, 33), 0xde, 0xad)), s.RollingHash)
		require.Equal(t, sourceSuccess, s.Success)
		require.Empty(t, source.entries)
		_, err := outboundFacts(host, source)
		require.NoError(t, err)

		forged := deepEntry(&host.entries[0])
		forged.ExpectedL1ToL2Calls[0].Success = true
		_, err = VerifyOutbound(&forged, nil, source.l2StaticEntries, r)
		require.ErrorContains(t, err, "static")
	}
}

func TestNestedRollbackRootsScanForward(t *testing.T) {
	r := matRollup
	calls := []da.SemanticAction{
		withSpans(withData(writeCall(-1, r, l1), 0), 2, 1),
		withData(writeCall(-1, r, l1), 1),
		withData(writeCall(-1, r, l1), 2),
	}
	host, source := materializeSettled(t, calls, r)
	require.Len(t, source.entries, 3)
	var spans []uint16
	for _, c := range host.entries[0].L2ToL1Calls {
		spans = append(spans, c.RevertNextNCalls)
	}
	require.Equal(t, []uint16{1, 1, 0}, spans)
	counts, err := OutboundRootCounts(host.entries)
	require.NoError(t, err)
	require.Equal(t, []int{3}, counts)
	_, err = outboundFacts(host, source)
	require.NoError(t, err)
	omitted := []ExecutionEntry{source.entries[0], source.entries[2]}
	_, err = VerifyOutbound(&host.entries[0], omitted, nil, r)
	require.Error(t, err)
}

// TestRollbackClosesAfterSubtree: the whole nested frame, NESTED_END
// included, rolls back before the root ends.
func TestRollbackClosesAfterSubtree(t *testing.T) {
	r := matRollup
	calls := []da.SemanticAction{writeCall(-1, l1, r), withSpans(writeCall(0, r, l1), 2), writeCall(1, l1, r)}
	h := callHash(t, &calls[0])
	want := L2EntrySeed(h)
	want.CallBegin(h)
	want.CallEnd(true, []byte{0x77})
	_, delivery := materializeSettled(t, calls, l1)
	require.Equal(t, want.Sum(), delivery.entries[0].RollingHash)
}

func TestReentrantLookupScansPastRowsAfterRollback(t *testing.T) {
	r := matRollup
	for _, failSecond := range []bool{false, true} {
		calls := []da.SemanticAction{
			writeCall(-1, l1, r),
			withSpans(writeCall(0, r, l1), 1),
			withData(writeCall(0, r, l1), 0x99),
		}
		if failSecond {
			calls[2] = outcome(calls[2], false, 0xde, 0xad)
			calls = append(calls, withSpans(calls[1]))
		}
		source, target := materializeSettled(t, calls, l1)
		require.Len(t, target.entries[0].ExpectedL1ToL2Calls, 2)
		_, err := VerifyInbound(&source.entries[0], &target.entries[0], r)
		require.NoError(t, err)
		forged := deepEntry(&target.entries[0])
		forged.ExpectedL1ToL2Calls[0].Hash = common.Hash{0x99}
		_, err = VerifyInbound(&source.entries[0], &forged, r)
		require.Error(t, err)
	}
}

func TestStaticReadKeepsFailedRetryRow(t *testing.T) {
	r := matRollup
	failedCall := outcome(writeCall(0, r, l1), false, 0xde, 0xad)
	calls := []da.SemanticAction{writeCall(-1, l1, r), failedCall, readCall(0, r, l1), failedCall}
	source, target := materializeSettled(t, calls, l1)
	require.Len(t, target.entries[0].ExpectedL1ToL2Calls, 2, "the read cannot move the mutable cursor past the failed row")
	_, err := VerifyInbound(&source.entries[0], &target.entries[0], r)
	require.NoError(t, err)

	calls[3] = outcome(failedCall, false, 0xff)
	_, err = materializeBatches(calls, l1)
	require.ErrorIs(t, err, ErrMaterialize, "a read in between cannot authorize a conflicting retry")
}

func TestFailedFrameBindsDescendants(t *testing.T) {
	r := matRollup
	for _, depth := range []int{3, 4, 5} {
		var calls []da.SemanticAction
		for i := range depth {
			src, dst := l1, r
			if i%2 == 1 {
				src, dst = r, l1
			}
			calls = append(calls, withData(writeCall(i-1, src, dst), byte(i)))
		}
		calls[1] = outcome(calls[1], false, 0xde, 0xad)
		source, target := materializeSettled(t, calls, l1)
		_, err := VerifyInbound(&source.entries[0], &target.entries[0], r)
		require.NoError(t, err, "depth %d", depth)
		forged := deepEntry(&target.entries[0])
		forged.ExpectedL1ToL2Calls[0].RevertedOrStaticRollingHash = common.Hash{}
		_, err = VerifyInbound(&source.entries[0], &forged, r)
		require.ErrorContains(t, err, "reverted rolling hash", "depth %d", depth)
	}
}

func TestNestedRollbackWindows(t *testing.T) {
	r := matRollup
	calls := []da.SemanticAction{
		writeCall(-1, l1, r),
		withSpans(withData(writeCall(0, r, l1), 1), 3),
		withSpans(withData(writeCall(0, r, l1), 2), 1),
		withData(writeCall(0, r, l1), 3),
	}
	source, target := materializeSettled(t, calls, l1)
	var spans []uint16
	for _, c := range source.entries[0].L2ToL1Calls {
		spans = append(spans, c.RevertNextNCalls)
	}
	require.Equal(t, []uint16{3, 1, 0}, spans)
	_, err := VerifyInbound(&source.entries[0], &target.entries[0], r)
	require.NoError(t, err)
}

// TestNestedRollbacksKeepEffects commits call 1, rolls back 2, 3 and 4,
// then commits 5 and 6.
func TestNestedRollbacksKeepEffects(t *testing.T) {
	r := matRollup
	root := writeCall(-1, l1, r)
	root.Value = *uint256.NewInt(20)
	calls := []da.SemanticAction{root}
	for i := 1; i <= 6; i++ {
		c := withData(writeCall(0, r, l1), byte(i))
		c.Value = *uint256.NewInt(uint64(i))
		calls = append(calls, c)
	}
	calls[2] = withSpans(calls[2], 3)
	calls[3] = withSpans(calls[3], 1)
	source, target := materializeSettled(t, calls, l1)
	f, err := verifyInbound(&source.entries[0], &target.entries[0], r)
	require.NoError(t, err)
	require.Equal(t, []common.Hash{callHash(t, &calls[1]), callHash(t, &calls[5]), callHash(t, &calls[6])}, f.outbound)
	require.Equal(t, big.NewInt(20-1-5-6), netToL2(f))
	require.Len(t, target.entries[0].ExpectedL1ToL2Calls, 6, "rollback keeps the rows checked")

	forged := deepEntry(&target.entries[0])
	forged.ExpectedL1ToL2Calls[2].ReturnData = []byte("forged rollback result")
	_, err = VerifyInbound(&source.entries[0], &forged, r)
	require.ErrorContains(t, err, "rolling hash")
}

func TestRollbackStartsWithRead(t *testing.T) {
	r := matRollup
	for _, failedWrite := range []bool{false, true} {
		read := withSpans(readCall(-1, r, l1), 2)
		write := writeCall(-1, r, l1)
		if failedWrite {
			read = readCall(-1, r, l1)
			write = outcome(write, false, 0x77)
		}
		host, source := materializeSettled(t, []da.SemanticAction{read, write, readCall(-1, r, l1)}, r)
		f, err := outboundFacts(host, source)
		require.NoError(t, err)
		require.Empty(t, f.outbound)
		statics := source.l2StaticEntries
		require.Zero(t, statics[len(statics)-1].ExpectedEntryIndex.Sign())
		statics[len(statics)-1].ExpectedEntryIndex = big.NewInt(1)
		_, err = outboundFacts(host, source)
		require.Error(t, err)
	}
}

func TestFailedRootRetrySlots(t *testing.T) {
	r := matRollup
	c := outcome(writeCall(-1, r, l1), false, 0xde, 0xad)
	host, source := materializeSettled(t, []da.SemanticAction{c, c}, r)
	require.Len(t, source.entries, 2)
	f, err := outboundFacts(host, source)
	require.NoError(t, err)
	require.Empty(t, f.outbound)
	counts, err := OutboundSourceCounts(host.entries, []SourceShape{{Entries: 2}})
	require.NoError(t, err)
	require.Equal(t, []int{2}, counts)
}

// TestRecursiveStaticReads: each pending read keeps its own frame; the third
// read is a second pool lookup whose callback is its own.
func TestRecursiveStaticReads(t *testing.T) {
	r := matRollup
	calls := []da.SemanticAction{
		recursiveRead(-1, r, l1, 3),
		recursiveRead(0, l1, r, 2),
		recursiveRead(1, r, l1, 1),
		recursiveRead(2, l1, r, 0),
	}
	host, source := materializeSettled(t, calls, r)
	require.Len(t, source.l2StaticEntries, 2)
	require.Len(t, source.l2StaticEntries[0].IncomingCalls, 1)
	require.Len(t, source.l2StaticEntries[1].IncomingCalls, 1)
	h := &host.entries[0]
	require.Len(t, h.L2ToL1Calls, 1)
	require.Len(t, h.ExpectedL1ToL2Calls, 2)
	require.Len(t, h.ExpectedL1ToL2Calls[0].Calls, 1)
	require.Empty(t, h.ExpectedL1ToL2Calls[1].Calls)
	_, err := outboundFacts(host, source)
	require.NoError(t, err)
	counts, err := OutboundSourceCounts(host.entries, []SourceShape{{Entries: 2, Static: true}})
	require.NoError(t, err)
	require.Equal(t, []int{2}, counts, "both pool entries belong to the one host")

	forged := deepEntry(h)
	forged.ExpectedL1ToL2Calls[0].RevertedOrStaticRollingHash = common.Hash{}
	_, err = VerifyOutbound(&forged, nil, source.l2StaticEntries, r)
	require.ErrorContains(t, err, "static row callback commitment")
}

func TestStaticDepthBound(t *testing.T) {
	r := matRollup
	var calls []da.SemanticAction
	for i := range 1026 {
		src, dst := r, l1
		if i%2 == 1 {
			src, dst = l1, r
		}
		calls = append(calls, readCall(i-1, src, dst))
	}
	_, err := materializeBatches(calls, r)
	require.ErrorIs(t, err, ErrMaterialize)
	require.ErrorContains(t, err, "deeper than")
}

func TestInboundRecursiveReads(t *testing.T) {
	r := matRollup
	calls := []da.SemanticAction{
		recursiveRead(-1, l1, r, 3),
		recursiveRead(0, r, l1, 2),
		recursiveRead(1, l1, r, 1),
		recursiveRead(2, r, l1, 0),
	}
	batches, err := materializeBatches(calls, l1)
	require.NoError(t, err)
	require.Len(t, batches, 1, "reads deliver nothing")
	require.Len(t, batches[l1].staticEntries, 2)
}

func TestStaticCallbacksInMutableHost(t *testing.T) {
	r := matRollup
	for _, readSuccess := range []bool{true, false} {
		calls := []da.SemanticAction{
			writeCall(-1, r, l1),
			outcome(recursiveRead(0, l1, r, 2), readSuccess, 0x77),
			recursiveRead(1, r, l1, 1),
			recursiveRead(2, l1, r, 0),
		}
		host, source := materializeSettled(t, calls, r)
		require.Empty(t, source.l2StaticEntries)
		_, err := outboundFacts(host, source)
		require.NoError(t, err)
		forged := deepEntry(&host.entries[0])
		forged.ExpectedL1ToL2Calls[0].RevertedOrStaticRollingHash = common.Hash{0x99}
		_, err = VerifyOutbound(&forged, source.entries, nil, r)
		require.ErrorContains(t, err, "nested static callback results")
	}
}

func TestStaticCandidatesByCallbackCommitment(t *testing.T) {
	r := matRollup
	var calls []da.SemanticAction
	for _, v := range []byte{1, 2, 1} {
		root := len(calls)
		calls = append(calls, outcome(readCall(-1, r, l1), true, v), outcome(readCall(root, l1, r), true, v))
	}
	host, source := materializeSettled(t, calls, r)
	_, err := outboundFacts(host, source)
	require.NoError(t, err, "the callback commitment tells equal keys apart")
	source.l2StaticEntries[2].ReturnData = []byte{9}
	_, err = outboundFacts(host, source)
	require.ErrorContains(t, err, "conflicting results")
}

func TestStaticReadsWithoutCallbacksAgree(t *testing.T) {
	r := matRollup
	host, source := materializeSettled(t, []da.SemanticAction{readCall(-1, r, l1), readCall(-1, r, l1)}, r)
	_, err := outboundFacts(host, source)
	require.NoError(t, err)
	source.l2StaticEntries[1].ReturnData = []byte("different gas-dependent output")
	_, err = outboundFacts(host, source)
	require.ErrorContains(t, err, "conflicting results")
}

// TestMixedStaticResults binds each read's result to the mutable cursor it
// reads at.
func TestMixedStaticResults(t *testing.T) {
	r := matRollup
	read := readCall(-1, r, l1)
	changed := outcome(read, true, 0x41)
	write := withData(writeCall(-1, r, l1), 1)
	for _, hasWrite := range []bool{true, false} {
		calls := []da.SemanticAction{read, changed}
		want := []int64{0, 0}
		if hasWrite {
			calls = []da.SemanticAction{read, read, write, changed, changed}
			want = []int64{0, 0, 1, 1}
		}
		host, source := materializeSettled(t, calls, r)
		var got []int64
		for _, s := range source.l2StaticEntries {
			got = append(got, s.ExpectedEntryIndex.Int64())
		}
		require.Equal(t, want, got)
		_, err := outboundFacts(host, source)
		if hasWrite {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "conflicting results")
		}
	}
}

func TestMixedOutboundSources(t *testing.T) {
	r := matRollup
	base := []da.SemanticAction{readCall(-1, r, l1), withData(writeCall(-1, r, l1), 1)}
	nested := append(slicesClone(base), withData(writeCall(1, l1, r), 2))
	failedWrite := slicesClone(base)
	failedWrite[1] = outcome(failedWrite[1], false, 0x41)
	rollback := slicesClone(base)
	rollback[1] = withSpans(rollback[1], 1)
	for name, calls := range map[string][]da.SemanticAction{"flat": base, "nested": nested, "failed": failedWrite, "rollback": rollback} {
		host, source := materializeSettled(t, calls, r)
		_, err := outboundFacts(host, source)
		require.NoError(t, err, name)
	}
}

func slicesClone(calls []da.SemanticAction) []da.SemanticAction {
	return append([]da.SemanticAction(nil), calls...)
}

func TestRepeatedStaticCallbacksAgree(t *testing.T) {
	r := matRollup
	for _, version := range []byte{da.SpanVersionV0, da.SpanVersionV1} {
		for _, tc := range []struct {
			result   byte
			accepted bool
		}{{0x77, true}, {0x42, false}} {
			calls := []da.SemanticAction{readCall(-1, r, l1), readCall(0, l1, r), outcome(readCall(0, l1, r), true, tc.result)}
			batches, err := materializeBatchesWithVersion(calls, r, version)
			require.NoError(t, err)
			host, source := batches[l1], batches[r]
			settle(t, host)
			rows := host.entries[0].ExpectedL1ToL2Calls
			if tc.accepted && version == da.SpanVersionV1 {
				require.Len(t, rows, 1, "the equal completed row is reused")
			} else {
				require.Len(t, rows, 2)
				require.Equal(t, rows[0].Hash, rows[1].Hash)
			}
			_, err = outboundFacts(host, source)
			if tc.accepted {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "callback results differ")
			}
		}
	}
}

// TestStaticLocalWriteCandidates reads a value back around local writes:
// under span version 1 a read reuses the completed row of an equal earlier
// one, under version 0 each keeps its own; both verify the same way.
func TestStaticLocalWriteCandidates(t *testing.T) {
	r := matRollup
	for _, dir := range [][2]uint64{{l1, r}, {r, l1}} {
		origin, reader := dir[0], dir[1]
		for _, values := range [][]byte{{1, 2, 1}, {1, 1, 2, 1}, {1, 2, 2, 1}} {
			for _, version := range []byte{da.SpanVersionV0, da.SpanVersionV1} {
				root := act(0, -1, origin, reader)
				root.Value = uint256.Int{}
				calls := []da.SemanticAction{root}
				for _, v := range values {
					quote := len(calls)
					calls = append(calls, outcome(static(act(1, 0, reader, origin)), true, v), outcome(static(act(2, quote, origin, reader)), true, v))
				}
				batches, err := materializeBatchesWithVersion(calls, origin, version)
				require.NoError(t, err)
				rows := batches[reader].entries[0].ExpectedL1ToL2Calls
				second := byte(2)
				if version == da.SpanVersionV0 {
					require.Len(t, rows, len(values))
					second = values[1]
				} else {
					require.Len(t, rows, 2)
				}
				require.Equal(t, []byte{1}, rows[0].ReturnData)
				require.Equal(t, []byte{second}, rows[1].ReturnData)
				i := slices.IndexFunc(rows, func(row ExpectedCall) bool { return bytes.Equal(row.ReturnData, []byte{2}) })
				require.NotEqual(t, rows[0].RevertedOrStaticRollingHash, rows[i].RevertedOrStaticRollingHash)
				require.Equal(t, rows[0].Hash, rows[1].Hash)
				require.Len(t, batches[origin].entries[0].ExpectedL1ToL2Calls, len(values))

				l1Table, l2Table := batches[l1], batches[r]
				settle(t, l1Table)
				verify := func(l1Entry ExecutionEntry, l2Entries []ExecutionEntry) error {
					if origin == l1 {
						_, err := VerifyInbound(&l1Entry, &l2Entries[0], r)
						return err
					}
					_, err := VerifyOutbound(&l1Entry, l2Entries, nil, r)
					return err
				}
				require.NoError(t, verify(l1Table.entries[0], l2Table.entries))
				for mutation := range 5 {
					forgedL1 := deepEntry(&l1Table.entries[0])
					forgedL2 := []ExecutionEntry{deepEntry(&l2Table.entries[0])}
					rows := forgedL1.ExpectedL1ToL2Calls
					if reader != l1 {
						rows = forgedL2[0].ExpectedL1ToL2Calls
					}
					switch mutation {
					case 0:
						rows[0].ReturnData = []byte{0xff}
					case 1:
						rows[0].RevertedOrStaticRollingHash = common.Hash{0xff}
					case 2:
						rows[0].Calls[0].Data = []byte{0xff}
					case 3:
						rows[0].Success = false
					case 4:
						rows[0].Calls[0].IsStatic = false
					}
					require.ErrorIs(t, verify(forgedL1, forgedL2), ErrTables, "mutation %d", mutation)
				}
			}
		}
	}
}

// TestStaticPoolCallbacksReuse: under span version 1 the equal callbacks of
// one read share a row, while reads around local writes keep their own host
// positions although the mutable cursor stays at zero.
func TestStaticPoolCallbacksReuse(t *testing.T) {
	r := matRollup
	var calls []da.SemanticAction
	for _, v := range []byte{1, 2, 1} {
		root := len(calls)
		callback := outcome(readCall(root, l1, r), true, v)
		calls = append(calls, outcome(readCall(-1, r, l1), true, v), callback, callback)
	}
	batches, err := materializeBatchesWithVersion(calls, r, da.SpanVersionV1)
	require.NoError(t, err)
	host, source := batches[l1], batches[r]
	settle(t, host)
	rows := host.entries[0].ExpectedL1ToL2Calls
	require.Len(t, rows, 3)
	keys := map[common.Hash]bool{}
	for _, row := range rows {
		keys[row.Hash] = true
	}
	require.Len(t, keys, 3, "a read cannot reuse another read's host position")
	require.Len(t, source.l2StaticEntries, 3)
	for _, s := range source.l2StaticEntries {
		require.Zero(t, s.ExpectedEntryIndex.Sign())
		require.Len(t, s.IncomingCalls, 2)
	}
	_, err = outboundFacts(host, source)
	require.NoError(t, err)
	forged := deepEntry(&host.entries[0])
	forged.ExpectedL1ToL2Calls[2].Hash = forged.ExpectedL1ToL2Calls[0].Hash
	_, err = VerifyOutbound(&forged, nil, source.l2StaticEntries, r)
	require.ErrorContains(t, err, "does not match its host row")
}

// TestStaticCompactionNeedsVersion: the L1 tables of an L1 call read twice
// from the rollup are the same under both versions; only the version tells
// the delivery's rows.
func TestStaticCompactionNeedsVersion(t *testing.T) {
	tx := da.SemanticTx{Origin: l1, Actions: []da.SemanticAction{
		baselineCall(-1, 0, 1, false),
		baselineCall(0, 1, 0, true),
		baselineCall(0, 1, 0, true),
	}}
	legacy, err := materializeBatchesWithVersion(tx.Actions, l1, da.SpanVersionV0)
	require.NoError(t, err)
	compact, err := materializeBatchesWithVersion(tx.Actions, l1, da.SpanVersionV1)
	require.NoError(t, err)
	require.True(t, equalEntry(&legacy[l1].entries[0], &compact[l1].entries[0]))
	require.Len(t, legacy[1].entries[0].ExpectedL1ToL2Calls, 2)
	require.Len(t, compact[1].entries[0].ExpectedL1ToL2Calls, 1)

	legacyRec, err := NewRollupXReconstruction([]da.SemanticTx{tx}, 1, 1)
	require.NoError(t, err)
	tx.Version = da.SpanVersionV1
	compactRec, err := NewRollupXReconstruction([]da.SemanticTx{tx}, 1, 1)
	require.NoError(t, err)
	require.False(t, equalEntry(&legacyRec.Inbound[0].Entry, &compactRec.Inbound[0].Entry))
}

func TestNestedSourceRevertRegions(t *testing.T) {
	r := matRollup
	calls := []da.SemanticAction{withSpans(act(0, -1, l1, r), 2), act(1, -1, l1, r)}
	_, err := materializeBatches(calls, l1)
	require.NoError(t, err)
	calls[1] = withSpans(calls[1], 1)
	batches, err := materializeBatches(calls, l1)
	require.NoError(t, err)
	require.Len(t, batches, 1, "reverted roots deliver nothing")
	require.Empty(t, batches[l1].sourceOutboundHashes)

	// A failed root runs its callbacks on L1 before it reverts.
	calls = []da.SemanticAction{withSpans(outcome(act(0, -1, l1, r), false), 2), act(1, 0, r, l1)}
	_, err = materializeBatches(calls, l1)
	require.NoError(t, err)
	calls[1] = withSpans(calls[1], 1)
	batches, err = materializeBatches(calls, l1)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Empty(t, batches[l1].sourceOutboundHashes)

	crossing := []da.SemanticAction{withSpans(act(0, -1, l1, r), 2), withSpans(act(1, -1, l1, r), 2), act(2, -1, l1, r)}
	_, err = materializeBatches(crossing, l1)
	require.ErrorContains(t, err, "crossing")
}

func TestRootRevertRegionSpan(t *testing.T) {
	r := matRollup
	calls := []da.SemanticAction{act(0, -1, r, l1), withSpans(act(1, -1, r, l1), 2), act(2, -1, r, l1)}
	host, source := materializeSettled(t, calls, r)
	require.Len(t, source.entries, 3)
	var spans []uint16
	for _, c := range host.entries[0].L2ToL1Calls {
		spans = append(spans, c.RevertNextNCalls)
	}
	require.Equal(t, []uint16{0, 2, 0}, spans)
	counts, err := OutboundRootCounts(host.entries)
	require.NoError(t, err)
	require.Equal(t, []int{3}, counts)
	f, err := outboundFacts(host, source)
	require.NoError(t, err)
	require.Equal(t, []common.Hash{callHash(t, &calls[0])}, f.outbound)
	require.Zero(t, netToL2(f).Sign(), "call 0 carries no value")

	overlapping := deepEntry(&host.entries[0])
	overlapping.L2ToL1Calls = append(overlapping.L2ToL1Calls, overlapping.L2ToL1Calls[0])
	overlapping.L2ToL1Calls[2].RevertNextNCalls = 2
	_, err = VerifyOutbound(&overlapping, source.entries, nil, r)
	require.ErrorContains(t, err, "crossing revert span")
}

func TestRootCursorRestoresNestedScopes(t *testing.T) {
	r := matRollup
	first := act(0, -1, r, l1)
	second := act(1, -1, r, l1)
	second.Value = uint256.Int{}
	read := static(act(2, -1, r, l1))
	calls := []da.SemanticAction{withSpans(first, 4), read, withSpans(second, 1), read, read, first, read}
	host, source := materializeSettled(t, calls, r)
	require.Equal(t, 2, source.sourceEntryCount)
	var indexes []int64
	for _, s := range source.l2StaticEntries {
		indexes = append(indexes, s.ExpectedEntryIndex.Int64())
	}
	require.Equal(t, []int64{1, 1, 0, 1}, indexes)
	f, err := outboundFacts(host, source)
	require.NoError(t, err)
	require.Equal(t, []common.Hash{callHash(t, &calls[5])}, f.outbound)
	require.Zero(t, netToL2(f).Sign())
}

func TestNestedRevertRetryReusesRow(t *testing.T) {
	r := matRollup
	calls := []da.SemanticAction{act(0, -1, l1, r), withSpans(act(1, 0, r, l1), 1), act(1, 0, r, l1)}
	source, target := materializeSettled(t, calls, l1)
	require.Equal(t, []common.Hash{callHash(t, &calls[2])}, source.sourceOutboundHashes)
	e := &source.entries[0]
	require.Len(t, e.L2ToL1Calls, 2)
	require.Equal(t, uint16(1), e.L2ToL1Calls[0].RevertNextNCalls)
	require.Zero(t, e.L2ToL1Calls[1].RevertNextNCalls)
	require.Len(t, target.entries[0].ExpectedL1ToL2Calls, 1)
	f, err := verifyInbound(e, &target.entries[0], r)
	require.NoError(t, err)
	require.Equal(t, []common.Hash{callHash(t, &calls[2])}, f.outbound)
	require.Equal(t, big.NewInt(-1), netToL2(f))
}

func TestRevertedRowRetryReusesCallbacks(t *testing.T) {
	r := matRollup
	for _, targetFails := range []bool{false, true} {
		calls := []da.SemanticAction{
			act(0, -1, l1, r),
			act(1, 0, r, l1),
			act(2, 1, l1, r),
			act(1, 0, r, l1),
			act(2, 3, l1, r),
		}
		if targetFails {
			calls[1] = outcome(calls[1], false, 0xde, 0xad)
			calls[3] = outcome(calls[3], false, 0xde, 0xad)
		} else {
			calls[1] = withSpans(calls[1], 2)
		}
		batches, err := materializeBatches(calls, l1)
		require.NoError(t, err)
		source, target := batches[l1], batches[r]
		settle(t, source)
		rows := target.entries[0].ExpectedL1ToL2Calls
		require.Len(t, rows, 1)
		require.Len(t, rows[0].Calls, 1)
		_, err = VerifyInbound(&source.entries[0], &target.entries[0], r)
		require.NoError(t, err)

		if targetFails {
			// The retry's callback returned something else under the same row.
			trace := entryTrace{events: slicesCloneEvents(target.traces[0].events)}
			for i := len(trace.events) - 1; i >= 0; i-- {
				if e := &trace.events[i]; e.kind == traceCallEnd && bytes.Equal(e.returnData, []byte{0x42}) {
					e.returnData = []byte{0x43}
					break
				}
			}
			e := deepEntry(&target.entries[0])
			require.ErrorContains(t, finalizeTrace(&e, &trace, L2EntrySeed(e.ProxyEntryHash)), "execution commitment")
		}
		forged := slicesClone(calls)
		forged[4] = withData(forged[4], []byte("different callback")...)
		_, err = materializeBatches(forged, l1)
		require.ErrorContains(t, err, "callback array")
	}
}

func slicesCloneEvents(events []traceEvent) []traceEvent {
	return append([]traceEvent(nil), events...)
}

// TestNaturalRollbackNotForced: a failed target's descendants roll back with
// its frame; the region the frame also records adds no marker.
func TestNaturalRollbackNotForced(t *testing.T) {
	r := matRollup
	for _, origin := range []uint64{l1, r} {
		remote := r
		if origin == r {
			remote = l1
		}
		for _, failedAt := range []int{0, 1} {
			calls := []da.SemanticAction{act(0, -1, origin, remote), act(1, 0, remote, origin), act(2, 1, origin, remote)}
			calls[failedAt] = outcome(calls[failedAt], false, 0xde, 0xad)
			natural, err := materializeBatches(calls, origin)
			require.NoError(t, err)
			calls[failedAt+1] = withSpans(calls[failedAt+1], 2-failedAt)
			annotated, err := materializeBatches(calls, origin)
			require.NoError(t, err)
			require.Len(t, annotated, len(natural))
			for chain, want := range natural {
				got := annotated[chain]
				require.Len(t, got.entries, len(want.entries))
				for i := range want.entries {
					require.True(t, equalEntry(&want.entries[i], &got.entries[i]), "origin %d, failed %d, chain %d", origin, failedAt, chain)
				}
				require.Equal(t, want.sourceOutboundHashes, got.sourceOutboundHashes)
			}
		}
	}
}

// TestNaturalRollbackKeepsPartialRollback: the second callback rolls back
// before the third runs.
func TestNaturalRollbackKeepsPartialRollback(t *testing.T) {
	r := matRollup
	for _, origin := range []uint64{l1, r} {
		remote := r
		if origin == r {
			remote = l1
		}
		calls := []da.SemanticAction{
			outcome(act(0, -1, origin, remote), false, 0xde, 0xad),
			withSpans(act(1, 0, remote, origin), 3),
			withSpans(act(2, 0, remote, origin), 1),
			act(3, 0, remote, origin),
		}
		batches, err := materializeBatches(calls, origin)
		require.NoError(t, err)
		var spans []uint16
		for _, c := range batches[origin].entries[0].L2ToL1Calls {
			spans = append(spans, c.RevertNextNCalls)
		}
		require.Equal(t, []uint16{0, 1, 0}, spans)
	}
}

func TestFailedNestedRowSubhash(t *testing.T) {
	r := matRollup
	calls := []da.SemanticAction{act(0, -1, l1, r), act(1, 0, r, l1), outcome(act(2, 1, l1, r), false, []byte("inner reverts")...)}
	source, target := materializeSettled(t, calls, l1)
	e := &source.entries[0]
	require.Len(t, e.L2ToL1Calls, 1)
	require.Len(t, e.ExpectedL1ToL2Calls, 1)
	row := e.ExpectedL1ToL2Calls[0]
	require.False(t, row.Success)

	want := L1EntrySeed(e.RollupUpdates, callHash(t, &calls[0]))
	want.CallBegin(callHash(t, &calls[1]))
	require.Equal(t, positionKey(callHash(t, &calls[2]), want.Sum()), row.Hash)
	reverted := want
	reverted.NestedBegin(callHash(t, &calls[2]))
	require.Equal(t, reverted.Sum(), row.RevertedOrStaticRollingHash)
	want.CallEnd(true, calls[1].ReturnData)
	require.Equal(t, want.Sum(), e.RollingHash)

	f, err := verifyInbound(e, &target.entries[0], r)
	require.NoError(t, err)
	require.Equal(t, big.NewInt(-1), netToL2(f), "the parent's value commits, the failed row's rolls back")
	tampered := deepEntry(e)
	tampered.ExpectedL1ToL2Calls[0].RevertedOrStaticRollingHash = common.Hash{0xee}
	_, err = VerifyInbound(&tampered, &target.entries[0], r)
	require.Error(t, err)
}

func TestNaturallyFailedOutboundRoot(t *testing.T) {
	r := matRollup
	root := outcome(act(0, -1, r, l1), false, []byte("L1 target reverted")...)
	root.Value = *uint256.NewInt(7)
	host, source := materializeSettled(t, []da.SemanticAction{root}, r)
	require.Empty(t, source.sourceOutboundHashes, "the reverting proxy frame rolls its event back")
	f, err := outboundFacts(host, source)
	require.NoError(t, err)
	require.Empty(t, f.outbound)
	require.Zero(t, netToL2(f).Sign())
}

func TestRejectsMutableCallbackUnderRead(t *testing.T) {
	r := matRollup
	_, err := materializeBatches([]da.SemanticAction{readCall(-1, l1, r), writeCall(0, r, l1)}, l1)
	require.ErrorContains(t, err, "mutable callback")
}

// TestFailedAncestorDiscardsDescendantValue: the root catches call 1's
// revert, and the last transfer, inside call 1's frame, disappears.
func TestFailedAncestorDiscardsDescendantValue(t *testing.T) {
	r := matRollup
	for _, depth := range []int{4, 5} {
		var calls []da.SemanticAction
		for i := range depth {
			src, dst := l1, r
			if i%2 == 1 {
				src, dst = r, l1
			}
			c := withData(writeCall(i-1, src, dst), byte(i))
			if i == depth-1 {
				c.Value = *uint256.NewInt(7)
			}
			if i == 1 {
				c = outcome(c, false, 0xde, 0xad)
			}
			calls = append(calls, c)
		}
		source, target := materializeSettled(t, calls, l1)
		f, err := verifyInbound(&source.entries[0], &target.entries[0], r)
		require.NoError(t, err)
		require.Zero(t, netToL2(f).Sign(), "depth %d", depth)
	}
}

func rootRetryAction(parent int, src, dst uint64, suffix byte) da.SemanticAction {
	return da.SemanticAction{
		Parent:         parent,
		SourceRollupID: src,
		SourceAddress:  common.Address{19: 0x10 + suffix},
		TargetRollupID: dst,
		TargetAddress:  common.Address{19: 0x20 + suffix},
		Data:           []byte{0x30 + suffix},
		Success:        true,
		ReturnData:     []byte{0x40 + suffix},
	}
}

// TestRootRetryCallbacks: a restored source cursor reuses one complete
// callback program instead of concatenating both attempts.
func TestRootRetryCallbacks(t *testing.T) {
	r := matRollup
	for name, tc := range map[string]struct{ natural, retry bool }{
		"no retry": {false, false}, "reverted retry": {false, true}, "failed retry": {true, true},
	} {
		calls := []da.SemanticAction{
			rootRetryAction(-1, r, l1, 0),
			rootRetryAction(0, l1, r, 1),
			rootRetryAction(-1, r, l1, 0),
			rootRetryAction(2, l1, r, 1),
		}
		if tc.natural {
			calls[0] = outcome(calls[0], false, 0xde, 0xad)
			calls[2] = outcome(calls[2], false, 0xde, 0xad)
		} else {
			calls[0] = withSpans(calls[0], 2)
		}
		if !tc.retry {
			calls = calls[:2]
		}
		host, source := materializeSettled(t, calls, r)
		_, err := outboundFacts(host, source)
		require.NoError(t, err, name)
		require.Len(t, source.entries, 1, name)
		require.Len(t, source.entries[0].L2ToL1Calls, 1, name)
	}

	root := outcome(rootRetryAction(-1, r, l1, 0), false, 0xde, 0xad)
	callback := rootRetryAction(0, l1, r, 1)
	retryCallback := callback
	retryCallback.Parent = 2
	host, repeated := materializeSettled(t, []da.SemanticAction{root, callback, root, retryCallback}, r)
	batches, err := materializeBatches([]da.SemanticAction{root, callback}, r)
	require.NoError(t, err)
	single := batches[r]
	require.Len(t, host.entries[0].L2ToL1Calls, 2)
	require.Len(t, repeated.entries[0].L2ToL1Calls, 1)
	f, err := verifyOutbound(&host.entries[0], single.entries, nil, r)
	require.NoError(t, err, "both failed attempts run the one callback program")
	require.Empty(t, f.outbound)
	require.Zero(t, netToL2(f).Sign())
}

func TestRetryKeepsCallbackProgram(t *testing.T) {
	r := matRollup
	root := outcome(rootRetryAction(-1, r, l1, 0), false)
	changed := rootRetryAction(2, l1, r, 2)
	_, err := materializeBatches([]da.SemanticAction{root, rootRetryAction(0, l1, r, 1), root, changed}, r)
	require.ErrorContains(t, err, "callback program")
	changed.Parent = 1
	_, err = materializeBatches([]da.SemanticAction{root, root, changed}, r)
	require.ErrorContains(t, err, "callback program")
}

func TestRetrySequencesVerify(t *testing.T) {
	r := matRollup
	failedAction := func(a da.SemanticAction) da.SemanticAction { return outcome(a, false, 0xde, 0xad) }
	verify := func(name string, calls []da.SemanticAction) {
		host, source := materializeSettled(t, calls, r)
		_, err := outboundFacts(host, source)
		require.NoError(t, err, name)
	}
	for _, natural := range []bool{false, true} {
		root := rootRetryAction(-1, r, l1, 0)
		retry := root
		if natural {
			root = failedAction(root)
			retry = root
		} else {
			root = withSpans(root, 2)
		}
		verify("terminal failure between reused programs", []da.SemanticAction{
			root,
			rootRetryAction(0, l1, r, 1),
			failedAction(rootRetryAction(-1, r, l1, 2)),
			retry,
			rootRetryAction(3, l1, r, 1),
		})
	}
	a := rootRetryAction(-1, r, l1, 0)
	b := withSpans(rootRetryAction(-1, r, l1, 1), 2)
	verify("terminal retry after a same-hash program", []da.SemanticAction{failedAction(a), b, a, failedAction(a)})
}

// baselineTx is the signed L2 transaction of the upstream historical replay
// cases: legacy, chain id 1, to 0x…01, signature (1, 1).
func baselineTx(t *testing.T) []byte {
	t.Helper()
	tx := &types.LegacyTx{CommonTx: types.CommonTx{
		GasLimit: 100_000,
		To:       &common.Address{19: 1},
		V:        *uint256.NewInt(37),
		R:        *uint256.NewInt(1),
		S:        *uint256.NewInt(1),
	}, GasPrice: *uint256.NewInt(1)}
	var buf bytes.Buffer
	require.NoError(t, tx.MarshalBinary(&buf))
	return buf.Bytes()
}

// baselineCall is the call of the upstream historical replay cases.
func baselineCall(parent int, src, dst uint64, static bool) da.SemanticAction {
	return da.SemanticAction{
		Parent:         parent,
		Static:         static,
		SourceRollupID: src,
		SourceAddress:  common.Address{19: 0x10 + byte(src)},
		TargetRollupID: dst,
		TargetAddress:  common.Address{19: 0x20 + byte(dst)},
		Data:           []byte{0x42},
		Success:        true,
		ReturnData:     []byte{0x77},
	}
}

// baselineBatch is a batch of the anchor and the host of an outbound
// transaction, settled with the upstream cases' roots.
func baselineBatch(host ExecutionEntry) *ProofSystemBatch {
	update := func(marker byte) RollupUpdate {
		return RollupUpdate{RollupID: 1, EtherDelta: new(big.Int), CurrentRoot: common.Hash{31: marker}, NewRoot: common.Hash{31: marker + 1}}
	}
	anchor := update(1)
	seed := L1EntrySeed([]RollupUpdate{anchor}, common.Hash{})
	host.RollupUpdates = []RollupUpdate{update(2)}
	return &ProofSystemBatch{
		Entries: []ExecutionEntry{{
			RollupUpdates:       []RollupUpdate{anchor},
			RollingHash:         seed.Sum(),
			DestinationRollupID: 1,
			Success:             true,
		}, host},
		ImmediateEntryCount:       big.NewInt(2),
		ImmediateStaticEntryCount: new(big.Int),
	}
}

func loadBaselineBatch(t *testing.T, name string) *ProofSystemBatch {
	t.Helper()
	data, err := os.ReadFile(testfixtures.Path("rollupx", "tables", name))
	require.NoError(t, err)
	b, err := DecodeCanonicalBatch(hexutil.MustDecode("0x" + strings.TrimSpace(string(data))))
	require.NoError(t, err)
	return b
}

// TestTerminalRetriesKeepBaselineSlots: each failed attempt of an L2 root
// keeps its own source slot, as the networks' first tables do.
func TestTerminalRetriesKeepBaselineSlots(t *testing.T) {
	root := outcome(baselineCall(-1, 1, 0, false), false, 0x77)
	tx := da.SemanticTx{Origin: 1, TxData: baselineTx(t), Actions: []da.SemanticAction{root, root}}
	batches, err := materializeBatches(tx.Actions, 1)
	require.NoError(t, err)
	host, source := batches[l1], batches[1]
	batch := baselineBatch(host.entries[0])
	require.NoError(t, finalizeL1EntryTraces(batch.Entries[1:], host.traces))
	_, err = VerifyOutbound(&batch.Entries[1], source.entries, nil, 1)
	require.NoError(t, err)
	rec, err := NewRollupXReconstruction([]da.SemanticTx{tx}, 1, 1)
	require.NoError(t, err)
	_, err = rec.BindSettlement(batch)
	require.NoError(t, err)

	frozen := loadBaselineBatch(t, "baseline_terminal_source.hex")
	require.Len(t, source.entries, len(frozen.Entries))
	for i := range frozen.Entries {
		require.True(t, equalEntry(&frozen.Entries[i], &source.entries[i]), "source entry %d", i)
	}
	extra := append(slicesCloneEntries(source.entries), source.entries[0])
	_, err = VerifyOutbound(&batch.Entries[1], extra, nil, 1)
	require.Error(t, err, "a duplicate slot without its attempt stays unchecked")
}

func slicesCloneEntries(entries []ExecutionEntry) []ExecutionEntry {
	return append([]ExecutionEntry(nil), entries...)
}

// TestRepeatedStaticReplay binds the tables the networks built for two equal
// reads from an L1 host: one row per read.
func TestRepeatedStaticReplay(t *testing.T) {
	tx := da.SemanticTx{Origin: 1, TxData: baselineTx(t), Actions: []da.SemanticAction{
		baselineCall(-1, 1, 0, false),
		baselineCall(0, 0, 1, true),
		baselineCall(0, 0, 1, true),
	}}
	bound := func(tx da.SemanticTx, rows int) (*RollupXReconstruction, *ProofSystemBatch) {
		batches, err := materializeBatchesWithVersion(tx.Actions, 1, tx.Version)
		require.NoError(t, err)
		host, source := batches[l1], batches[1]
		require.Len(t, host.entries[0].ExpectedL1ToL2Calls, rows)
		batch := baselineBatch(host.entries[0])
		require.NoError(t, finalizeL1EntryTraces(batch.Entries[1:], host.traces))
		_, err = VerifyOutbound(&batch.Entries[1], source.entries, nil, 1)
		require.NoError(t, err)
		rec, err := NewRollupXReconstruction([]da.SemanticTx{tx}, 1, 1)
		require.NoError(t, err)
		_, err = rec.BindSettlement(batch)
		require.NoError(t, err)
		return rec, batch
	}
	legacy, _ := bound(tx, 2)
	frozen := loadBaselineBatch(t, "baseline_static_batch.hex")
	_, err := legacy.BindSettlement(frozen)
	require.NoError(t, err)

	tx.Version = da.SpanVersionV1
	compact, compactBatch := bound(tx, 1)
	_, err = compact.BindSettlement(frozen)
	require.ErrorIs(t, err, ErrBinding, "version 1 cannot accept version 0 tables")
	_, err = legacy.BindSettlement(compactBatch)
	require.ErrorIs(t, err, ErrBinding, "version 0 cannot accept version 1 tables")
}

func staticCallback(level byte) CrossChainCall {
	return CrossChainCall{IsStatic: true, SourceRollupID: uint64(level % 2), Value: new(big.Int), Data: []byte{level}}
}

func callbackKey(t *testing.T, level byte) common.Hash {
	t.Helper()
	c := staticCallback(level)
	h, err := chainCallHash(&c, uint64(level%2), uint64(1-level%2))
	require.NoError(t, err)
	return positionKey(h, common.Hash{})
}

func newTestResolver(entries *[2]ExecutionEntry) *staticResolver {
	return &staticResolver{
		entries:     [2]*ExecutionEntry{&entries[0], &entries[1]},
		chains:      [2]uint64{MainnetRollupID, 1},
		resolutions: map[resolverKey]resolution{},
		children:    map[[2]int][]int{},
	}
}

// TestStaticResolverMemoizes resolves a callback graph whose tree expansion
// has more than 2^40 frames.
func TestStaticResolverMemoizes(t *testing.T) {
	var entries [2]ExecutionEntry
	const depth = 40
	for level := byte(0); level <= depth; level++ {
		var callbacks []CrossChainCall
		var results common.Hash
		if level < depth {
			callbacks = []CrossChainCall{staticCallback(level + 1), staticCallback(level + 1)}
			results = StaticResult(StaticResult(results, true, []byte{level + 1}), true, []byte{level + 1})
		}
		entries[level%2].ExpectedL1ToL2Calls = append(entries[level%2].ExpectedL1ToL2Calls, ExpectedCall{
			Hash:                        callbackKey(t, level),
			Calls:                       callbacks,
			RevertedOrStaticRollingHash: results,
			Success:                     true,
			ReturnData:                  []byte{level},
		})
	}
	r := newTestResolver(&entries)
	got, ok, err := r.resolve(0, callbackKey(t, 0), 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, resolvedRow{row: 0, height: depth}, got)
	require.Len(t, r.resolutions, depth+1)
	require.Len(t, r.children, depth+1)
}

func TestStaticResolverRejectsCycles(t *testing.T) {
	var entries [2]ExecutionEntry
	for side := range byte(2) {
		entries[side].ExpectedL1ToL2Calls = []ExpectedCall{{
			Hash:    callbackKey(t, side),
			Calls:   []CrossChainCall{staticCallback(1 - side)},
			Success: true,
		}}
	}
	r := newTestResolver(&entries)
	_, _, err := r.resolve(0, callbackKey(t, 0), 0)
	require.ErrorContains(t, err, "cycle")
	require.Empty(t, r.children, "no callback graph was checked")
}

// TestStaticResolverCachedDepth reaches a cached suffix through a longer
// prefix: the cache must not hide the depth.
func TestStaticResolverCachedDepth(t *testing.T) {
	callback := func(level int) CrossChainCall {
		c := staticCallback(byte(level % 2))
		c.Data = big.NewInt(int64(level)).FillBytes(make([]byte, 8))
		return c
	}
	key := func(level int) common.Hash {
		c := callback(level)
		h, err := chainCallHash(&c, uint64(level%2), uint64(1-level%2))
		require.NoError(t, err)
		return positionKey(h, common.Hash{})
	}
	var entries [2]ExecutionEntry
	for level := 0; level <= maxNestingDepth+1; level++ {
		var next []int
		switch {
		case level == 0:
			next = []int{3, 1}
		case level < maxNestingDepth+1:
			next = []int{level + 1}
		}
		var results common.Hash
		var calls []CrossChainCall
		for _, child := range next {
			results = StaticResult(results, true, big.NewInt(int64(child)).FillBytes(make([]byte, 8)))
			calls = append(calls, callback(child))
		}
		entries[level%2].ExpectedL1ToL2Calls = append(entries[level%2].ExpectedL1ToL2Calls, ExpectedCall{
			Hash:                        key(level),
			Calls:                       calls,
			RevertedOrStaticRollingHash: results,
			Success:                     true,
			ReturnData:                  big.NewInt(int64(level)).FillBytes(make([]byte, 8)),
		})
	}
	r := newTestResolver(&entries)
	_, _, err := r.resolve(0, key(0), 0)
	require.ErrorContains(t, err, "deeper than")
	require.NotContains(t, r.children, [2]int{0, 0})
}

// TestFailedInboundRootKeepsCallbacks: the source resolver runs the callback
// and its nested call before the root's revert; nothing is delivered.
func TestFailedInboundRootKeepsCallbacks(t *testing.T) {
	r := matRollup
	calls := []da.SemanticAction{outcome(writeCall(-1, l1, r), false, 0xde, 0xad), writeCall(0, r, l1), writeCall(1, l1, r)}
	batches, err := materializeBatches(calls, l1)
	require.NoError(t, err)
	require.Len(t, batches, 1, "a failed root delivers nothing")
	source := batches[l1]
	e := &source.entries[0]
	require.False(t, e.Success)
	require.Len(t, e.L2ToL1Calls, 1)
	require.Len(t, e.ExpectedL1ToL2Calls, 1)
	e.RollupUpdates = []RollupUpdate{{RollupID: r, EtherDelta: new(big.Int), CurrentRoot: common.Hash{7}, NewRoot: common.Hash{7}}}
	require.NoError(t, finalizeL1EntryTraces(source.entries, source.traces))
	require.True(t, IsLookupOnly(e, r))

	_, err = materializeBatches([]da.SemanticAction{withSpans(writeCall(-1, l1, r), 2), writeCall(0, r, l1)}, l1)
	require.ErrorContains(t, err, "callbacks", "a successful root that does not apply cannot run callbacks")
}

func TestLookupOnlyShape(t *testing.T) {
	const rollupID = 7
	root, proxy := common.Hash{0x11}, common.Hash{0x22}
	update := RollupUpdate{RollupID: rollupID, EtherDelta: new(big.Int), CurrentRoot: root, NewRoot: root}
	seed := L1EntrySeed([]RollupUpdate{update}, proxy)
	e := ExecutionEntry{RollupUpdates: []RollupUpdate{update}, ProxyEntryHash: proxy, DestinationRollupID: rollupID, ReturnData: []byte{0xde, 0xad}, RollingHash: seed.Sum()}
	require.True(t, IsLookupOnly(&e, rollupID))
	e.RollupUpdates[0].NewRoot = common.Hash{0x33}
	require.False(t, IsLookupOnly(&e, rollupID))
	e.RollupUpdates[0].NewRoot = root
	// A failed lookup may keep a callback table, which binding checks.
	e.ExpectedL1ToL2Calls = []ExpectedCall{{Success: true}}
	require.True(t, IsLookupOnly(&e, rollupID))
	e.RollingHash = common.Hash{}
	require.True(t, IsLookupOnly(&e, rollupID))
	e.Success = true
	require.False(t, IsLookupOnly(&e, rollupID), "a successful lookup runs nothing")
	e.Success = false
	e.RollupUpdates[0].EtherDelta = big.NewInt(1)
	require.False(t, IsLookupOnly(&e, rollupID))
}

// TestOutboundSourceCounts partitions a batch's outbound sources by host:
// one complete group per host when they pair up, else by the cursor slots
// each host's roots take.
func TestOutboundSourceCounts(t *testing.T) {
	root := CrossChainCall{SourceRollupID: 1, SourceAddress: common.Address{1}, TargetAddress: common.Address{2}, Value: new(big.Int), Data: []byte{3}}
	host := ExecutionEntry{L2ToL1Calls: []CrossChainCall{root, root}, ExpectedL1ToL2Calls: []ExpectedCall{{Hash: common.Hash{0x31}, Success: true}}}
	counts, err := OutboundRootCounts([]ExecutionEntry{host})
	require.NoError(t, err)
	require.Equal(t, []int{2}, counts)
	counts, err = OutboundSourceCounts([]ExecutionEntry{host, host}, []SourceShape{{Entries: 4}})
	require.NoError(t, err)
	require.Equal(t, []int{2, 2}, counts)
	_, err = OutboundSourceCounts([]ExecutionEntry{host, host}, []SourceShape{{Entries: 3}})
	require.ErrorContains(t, err, "splits")
	_, err = OutboundSourceCounts([]ExecutionEntry{host, host}, []SourceShape{{Entries: 2, Static: true}})
	require.ErrorContains(t, err, "exceed")
	// A reverted attempt and its retry share a slot.
	host.L2ToL1Calls[0].RevertNextNCalls = 1
	counts, err = OutboundRootCounts([]ExecutionEntry{host})
	require.NoError(t, err)
	require.Equal(t, []int{1}, counts)

	hosts := []ExecutionEntry{{L2ToL1Calls: []CrossChainCall{root}}, {L2ToL1Calls: []CrossChainCall{root}}}
	pairs := []SourceShape{{Entries: 1}, {Entries: 1}}
	counts, err = OutboundSourceCounts(hosts, pairs)
	require.NoError(t, err)
	require.Equal(t, []int{1, 1}, counts)
	for name, tamper := range map[string]func(h *ExecutionEntry){
		"call gas":           func(h *ExecutionEntry) { h.L2ToL1Calls[0].Gas = 1 },
		"static with value":  func(h *ExecutionEntry) { h.L2ToL1Calls[0].IsStatic, h.L2ToL1Calls[0].Value = true, big.NewInt(1) },
		"span past the host": func(h *ExecutionEntry) { h.L2ToL1Calls[0].RevertNextNCalls = 2 },
		"proxy hash":         func(h *ExecutionEntry) { h.ProxyEntryHash = common.Hash{1} },
		"no root":            func(h *ExecutionEntry) { h.L2ToL1Calls = nil },
	} {
		bad := []ExecutionEntry{hosts[0], deepEntry(&hosts[1])}
		tamper(&bad[1])
		_, err := OutboundSourceCounts(bad, pairs)
		require.ErrorIs(t, err, ErrBinding, name)
	}
	_, err = OutboundSourceCounts(hosts, []SourceShape{{Entries: 0}, {Entries: 2}})
	require.ErrorContains(t, err, "empty")
}

// Value bounds: each direction's surviving total fits I256, and the gross
// value sent to L1, rolled-back frames included, fits U256.
func TestValueBounds(t *testing.T) {
	r := matRollup
	half := *new(uint256.Int).Lsh(uint256.NewInt(1), 255)

	in := writeCall(-1, l1, r)
	in.Value = half
	host, target := materializeSettled(t, []da.SemanticAction{in}, l1)
	_, err := verifyInbound(&host.entries[0], &target.entries[0], r)
	require.ErrorIs(t, err, ErrTables, "L1-to-L2 value of 2^255")

	// Two failed sends of 2^255 each: none survives, their gross sum is 2^256.
	out := outcome(writeCall(-1, r, l1), false, 0xde)
	out.Value = half
	host, source := materializeSettled(t, []da.SemanticAction{out, out}, r)
	_, err = outboundFacts(host, source)
	require.ErrorIs(t, err, ErrTables, "gross L2-to-L1 value of 2^256")

	out.Value = *new(uint256.Int).Rsh(&half, 1)
	host, source = materializeSettled(t, []da.SemanticAction{out, out}, r)
	_, err = outboundFacts(host, source)
	require.NoError(t, err)
}
