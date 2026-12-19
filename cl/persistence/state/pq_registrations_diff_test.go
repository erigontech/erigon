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

package state_accessors

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"runtime"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/common"
)

func pqValidator(index uint64, data byte) *solid.ValidatorPQRegistration {
	r := &solid.ValidatorPQRegistration{ValidatorIndex: index}
	r.PQData[0] = data
	return r
}

func pqBuilder(pubkey, data byte) *solid.BuilderPQRegistration {
	r := &solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{pubkey}}
	r.PQData[0] = data
	return r
}

func pqLists(validators []*solid.ValidatorPQRegistration, builders []*solid.BuilderPQRegistration) *solid.PQRegistrations {
	l := solid.NewPQRegistrations(1<<20, 1<<20)
	for _, v := range validators {
		l.Validators.Append(v)
	}
	for _, b := range builders {
		l.Builders.Append(b)
	}
	return l
}

func pqStoredRow(payload []byte) []byte {
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		panic(err)
	}
	return append([]byte{base_encoding.PQRegistrationsRowDiff}, enc.EncodeAll(payload, nil)...)
}

func applyPQDiff(row []byte, lists *solid.PQRegistrations) error {
	full, err := lists.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	return ApplyPQRegistrationsRows(full, []PQRegistrationsDiff{{Payload: pqStoredRow(row)}}, lists)
}

func requirePQListsEqual(t *testing.T, want, got *solid.PQRegistrations) {
	t.Helper()
	wantRaw, err := want.EncodeSSZ(nil)
	require.NoError(t, err)
	gotRaw, err := got.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, wantRaw, gotRaw)
}

func TestPQRegistrationsDiffRoundTrip(t *testing.T) {
	v := func(ids ...uint64) []*solid.ValidatorPQRegistration {
		out := make([]*solid.ValidatorPQRegistration, len(ids))
		for i, id := range ids {
			out[i] = pqValidator(id, 1)
		}
		return out
	}
	b1, b2 := []*solid.BuilderPQRegistration{pqBuilder(1, 1)}, []*solid.BuilderPQRegistration{pqBuilder(1, 1), pqBuilder(2, 1)}
	pre := func() *solid.PQRegistrations { return pqLists(v(1, 2, 3, 4), b2) }
	cases := map[string]*solid.PQRegistrations{
		"append":                pqLists(v(1, 2, 3, 4, 9), b2),
		"overwrite in place":    pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 7), pqValidator(3, 1), pqValidator(4, 1)}, b2),
		"swap and pop":          pqLists(v(1, 4, 3), b2),
		"remove the last":       pqLists(v(1, 2, 3), b1),
		"remove several":        pqLists(v(4), b2),
		"both lists change":     pqLists(v(1, 2, 3, 4, 5), []*solid.BuilderPQRegistration{pqBuilder(2, 1), pqBuilder(5, 5)}),
		"swap, overwrite, grow": pqLists([]*solid.ValidatorPQRegistration{pqValidator(4, 3), pqValidator(2, 1), pqValidator(3, 1), pqValidator(8, 1)}, b2),
		"appended entry moves into a removed slot": pqLists(v(9, 2, 3, 4), b2),
		"list emptied":      pqLists(nil, nil),
		"growth from empty": pqLists(v(1, 2, 3), b2),
	}
	for name, post := range cases {
		t.Run(name, func(t *testing.T) {
			start := pre()
			if name == "growth from empty" {
				start = pqLists(nil, nil)
			}
			diff, err := EncodePQRegistrationsDiff(start, post)
			require.NoError(t, err)
			got := start
			require.NoError(t, applyPQDiff(diff, got))
			requirePQListsEqual(t, post, got)
		})
	}
}

func TestPQRegistrationsDiffSwapAndPopIsOneEntry(t *testing.T) {
	const n = 1_000_000
	pre := solid.NewPQRegistrations(n, 1024)
	for i := range n {
		pre.Validators.Append(pqValidator(uint64(i), 1))
	}
	post := solid.NewPQRegistrations(n, 1024)
	for i := range n - 1 {
		post.Validators.Append(pqValidator(uint64(i), 1))
	}
	post.Validators.Set(n/2, pqValidator(n-1, 1))
	diff, err := EncodePQRegistrationsDiff(pre, post)
	require.NoError(t, err)
	require.Equal(t, 4+4+4+solid.SizeValidatorPQRegistration+8, len(diff))
	require.NoError(t, applyPQDiff(diff, pre))
	requirePQListsEqual(t, post, pre)
}

func pqListPart(newLen uint32, positions []uint32, entry []byte) []byte {
	row := binary.LittleEndian.AppendUint32(nil, newLen)
	row = binary.LittleEndian.AppendUint32(row, uint32(len(positions)))
	for _, p := range positions {
		row = binary.LittleEndian.AppendUint32(row, p)
		row = append(row, entry...)
	}
	return row
}

func TestPQRegistrationsDiffRejectsMalformedRows(t *testing.T) {
	pre := func() *solid.PQRegistrations {
		return pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 1)}, []*solid.BuilderPQRegistration{pqBuilder(1, 1)})
	}
	post := pqLists([]*solid.ValidatorPQRegistration{pqValidator(2, 1), pqValidator(7, 1)}, nil)
	valid, err := EncodePQRegistrationsDiff(pre(), post)
	require.NoError(t, err)

	hugeCount := append([]byte(nil), valid...)
	copy(hugeCount[4:], []byte{0xFF, 0xFF, 0xFF, 0xFF})

	vEntry := make([]byte, solid.SizeValidatorPQRegistration)
	noBuilders := pqListPart(0, nil, nil)
	cases := map[string][]byte{
		"empty":                  nil,
		"truncated":              valid[:len(valid)-1],
		"trailing bytes":         append(append([]byte(nil), valid...), 0),
		"count 0xFFFFFFFF":       hugeCount,
		"position beyond length": append(pqListPart(3, []uint32{3}, vEntry), noBuilders...),
		"positions repeat":       append(pqListPart(2, []uint32{1, 1}, vEntry), noBuilders...),
		"positions decrease":     append(pqListPart(2, []uint32{1, 0}, vEntry), noBuilders...),
		"hole in the grown list": append(pqListPart(4, []uint32{0, 3}, vEntry), noBuilders...),
		"grown list not written": append(pqListPart(3, nil, nil), noBuilders...),
		"length over the limit":  append(pqListPart(1<<30, nil, nil), noBuilders...),
		"entry cut short":        append(pqListPart(2, []uint32{0}, nil), noBuilders...),
	}
	for name, row := range cases {
		t.Run(name, func(t *testing.T) {
			got, want := pre(), pre()
			require.ErrorIs(t, applyPQDiff(row, got), ErrHistoryRebuildRequired)
			requirePQListsEqual(t, want, got)
		})
	}
}

func TestPQRegistrationsDiffRejectsHugeGrowthWithoutAllocating(t *testing.T) {
	const newLen = 1 << 23
	lists := func() *solid.PQRegistrations {
		l := solid.NewPQRegistrations(1<<30, 1<<20)
		l.Validators.Append(pqValidator(1, 1))
		return l
	}
	row := append(pqListPart(newLen, nil, nil), pqListPart(0, nil, nil)...)
	got, want := lists(), lists()
	full, err := got.EncodeSSZ(nil)
	require.NoError(t, err)
	stored := []PQRegistrationsDiff{{Payload: pqStoredRow(row)}}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	err = ApplyPQRegistrationsRows(full, stored, got)
	runtime.ReadMemStats(&after)

	require.ErrorIs(t, err, ErrHistoryRebuildRequired)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(newLen))
	requirePQListsEqual(t, want, got)
}

func TestPQRegistrationsDiffRandomChain(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			cur := pqLists(nil, nil)
			first, err := cur.EncodeSSZ(nil)
			require.NoError(t, err)
			prev := &solid.PQRegistrations{Validators: cur.Validators.ShallowCopy(), Builders: cur.Builders.ShallowCopy()}
			var diffs []PQRegistrationsDiff
			next := uint64(0)
			for range 200 {
				for range rng.Intn(5) {
					vs, bs := cur.Validators, cur.Builders
					switch op := rng.Intn(6); {
					case op == 0:
						vs.Append(pqValidator(next, byte(rng.Intn(3))))
						next++
					case op == 1:
						bs.Append(pqBuilder(byte(next), byte(rng.Intn(3))))
						next++
					case op == 2 && vs.Len() > 0:
						vs.Set(rng.Intn(vs.Len()), pqValidator(next, byte(rng.Intn(3))))
						next++
					case op == 3 && bs.Len() > 0:
						bs.Set(rng.Intn(bs.Len()), pqBuilder(byte(next), byte(rng.Intn(3))))
						next++
					case op == 4 && vs.Len() > 0:
						i, last := rng.Intn(vs.Len()), vs.Len()-1
						vs.Set(i, vs.Get(last))
						vs.Truncate(last)
					case op == 5 && bs.Len() > 0:
						i, last := rng.Intn(bs.Len()), bs.Len()-1
						bs.Set(i, bs.Get(last))
						bs.Truncate(last)
					}
				}
				diff, err := EncodePQRegistrationsDiff(prev, cur)
				require.NoError(t, err)
				diffs = append(diffs, PQRegistrationsDiff{Payload: pqStoredRow(diff)})
				prev = &solid.PQRegistrations{Validators: cur.Validators.ShallowCopy(), Builders: cur.Builders.ShallowCopy()}
			}
			got := pqLists(nil, nil)
			require.NoError(t, ApplyPQRegistrationsRows(first, diffs, got))
			requirePQListsEqual(t, cur, got)
		})
	}
}

func TestApplyPQRegistrationsDiffRejectsResultOverLimit(t *testing.T) {
	pre := solid.NewPQRegistrations(2, 2)
	pre.Validators.Append(pqValidator(1, 1))
	pre.Validators.Append(pqValidator(2, 1))
	post := pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 1), pqValidator(3, 1)}, nil)
	row, err := EncodePQRegistrationsDiff(pre, post)
	require.NoError(t, err)

	require.ErrorIs(t, applyPQDiff(row, pre), ErrHistoryRebuildRequired)
	require.Equal(t, 2, pre.Validators.Len())
}

func TestApplyPQRegistrationsDiffLeavesListsUnchangedOnError(t *testing.T) {
	pre := pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1)}, []*solid.BuilderPQRegistration{pqBuilder(1, 1)})
	post := pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 2)}, []*solid.BuilderPQRegistration{pqBuilder(1, 1), pqBuilder(2, 1)})
	row, err := EncodePQRegistrationsDiff(pre, post)
	require.NoError(t, err)

	newLimited := func() *solid.PQRegistrations {
		l := solid.NewPQRegistrations(10, 1)
		l.Validators.Append(pqValidator(1, 1))
		l.Builders.Append(pqBuilder(1, 1))
		return l
	}
	limited, wantLimited := newLimited(), newLimited()
	require.ErrorIs(t, applyPQDiff(row, limited), ErrHistoryRebuildRequired)
	requirePQListsEqual(t, wantLimited, limited)
}

func TestApplyPQRegistrationsDiffsSequence(t *testing.T) {
	steps := []*solid.PQRegistrations{
		pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 1), pqValidator(3, 1)}, nil),
		pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(3, 1)}, []*solid.BuilderPQRegistration{pqBuilder(1, 1)}),
		pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 5), pqValidator(3, 1), pqValidator(4, 1)}, []*solid.BuilderPQRegistration{pqBuilder(1, 1)}),
		pqLists([]*solid.ValidatorPQRegistration{pqValidator(3, 1), pqValidator(4, 1)}, nil),
		pqLists([]*solid.ValidatorPQRegistration{pqValidator(4, 1)}, nil),
		pqLists([]*solid.ValidatorPQRegistration{pqValidator(4, 1), pqValidator(3, 2)}, nil),
	}
	var diffs []PQRegistrationsDiff
	for i := 1; i < len(steps); i++ {
		diff, err := EncodePQRegistrationsDiff(steps[i-1], steps[i])
		require.NoError(t, err)
		diffs = append(diffs, PQRegistrationsDiff{Payload: pqStoredRow(diff)})
	}
	full, err := steps[0].EncodeSSZ(nil)
	require.NoError(t, err)
	got := solid.NewPQRegistrations(1<<20, 1<<20)
	require.NoError(t, ApplyPQRegistrationsRows(full, diffs, got))
	requirePQListsEqual(t, steps[len(steps)-1], got)
}

func TestApplyPQRegistrationsDiffsRejectsOversizedFullRow(t *testing.T) {
	base := pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 1)}, nil)
	post := pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1)}, nil)
	row, err := EncodePQRegistrationsDiff(base, post)
	require.NoError(t, err)
	full, err := base.EncodeSSZ(nil)
	require.NoError(t, err)

	out := solid.NewPQRegistrations(1, 1)
	out.Validators.Append(pqValidator(9, 9))
	want := solid.NewPQRegistrations(1, 1)
	want.Validators.Append(pqValidator(9, 9))
	require.ErrorIs(t, ApplyPQRegistrationsRows(full, []PQRegistrationsDiff{{Payload: pqStoredRow(row)}}, out), ErrHistoryRebuildRequired)
	requirePQListsEqual(t, want, out)
}
