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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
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

func encodePQDiff(pre, post *solid.PQRegistrations) ([]byte, bool, error) {
	preSSZ, err := pre.EncodeSSZ(nil)
	if err != nil {
		return nil, false, err
	}
	postSSZ, err := post.EncodeSSZ(nil)
	if err != nil {
		return nil, false, err
	}
	return EncodePQRegistrationsDiff(preSSZ, postSSZ)
}

func applyPQDiff(row []byte, lists *solid.PQRegistrations) error {
	full, err := lists.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	return ApplyPQRegistrationsDiffs(full, [][]byte{row}, lists)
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
	pre := func() *solid.PQRegistrations {
		return pqLists(
			[]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 1), pqValidator(3, 1)},
			[]*solid.BuilderPQRegistration{pqBuilder(1, 1), pqBuilder(2, 1)},
		)
	}
	cases := map[string]*solid.PQRegistrations{
		"append": pqLists(
			[]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 1), pqValidator(3, 1), pqValidator(9, 1)},
			[]*solid.BuilderPQRegistration{pqBuilder(1, 1), pqBuilder(2, 1)}),
		"overwrite in place": pqLists(
			[]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 7), pqValidator(3, 1)},
			[]*solid.BuilderPQRegistration{pqBuilder(1, 1), pqBuilder(2, 1)}),
		"remove from the middle": pqLists(
			[]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(3, 1)},
			[]*solid.BuilderPQRegistration{pqBuilder(1, 1), pqBuilder(2, 1)}),
		"both lists change": pqLists(
			[]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 1), pqValidator(3, 2)},
			[]*solid.BuilderPQRegistration{pqBuilder(2, 1), pqBuilder(5, 5)}),
		"remove, overwrite and append": pqLists(
			[]*solid.ValidatorPQRegistration{pqValidator(2, 4), pqValidator(3, 1), pqValidator(8, 1)},
			[]*solid.BuilderPQRegistration{pqBuilder(1, 1), pqBuilder(2, 1)}),
		"remove all": pqLists(nil, nil),
	}
	for name, post := range cases {
		t.Run(name, func(t *testing.T) {
			diff, ok, err := encodePQDiff(pre(), post)
			require.NoError(t, err)
			require.True(t, ok)
			got := pre()
			require.NoError(t, applyPQDiff(diff, got))
			requirePQListsEqual(t, post, got)
		})
	}
}

func TestPQRegistrationsDiffRefusesWhenOrderMoves(t *testing.T) {
	pre := pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 1), pqValidator(3, 1)}, nil)
	post := pqLists([]*solid.ValidatorPQRegistration{pqValidator(2, 1), pqValidator(3, 1), pqValidator(1, 2)}, nil)
	_, ok, err := encodePQDiff(pre, post)
	require.NoError(t, err)
	require.False(t, ok, "an entry removed and re-added at the end cannot be a diff")
}

func TestPQRegistrationsDiffRejectsMalformedRows(t *testing.T) {
	pre := func() *solid.PQRegistrations {
		return pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 1)}, []*solid.BuilderPQRegistration{pqBuilder(1, 1)})
	}
	post := pqLists([]*solid.ValidatorPQRegistration{pqValidator(2, 1), pqValidator(7, 1)}, nil)
	valid, ok, err := encodePQDiff(pre(), post)
	require.NoError(t, err)
	require.True(t, ok)

	missingRemoved, ok, err := encodePQDiff(
		pqLists([]*solid.ValidatorPQRegistration{pqValidator(5, 1)}, nil), pqLists(nil, nil))
	require.NoError(t, err)
	require.True(t, ok)

	badCount := append([]byte(nil), valid...)
	badCount[0] = 9

	hugeCount := append([]byte(nil), valid...)
	copy(hugeCount, []byte{0xFF, 0xFF, 0xFF, 0xFF})

	setTwice := pqLists([]*solid.ValidatorPQRegistration{pqValidator(5, 1), pqValidator(5, 2)}, nil)
	dupSet := binary.LittleEndian.AppendUint32(nil, 0)
	dupSet = binary.LittleEndian.AppendUint32(dupSet, 2)
	dupSSZ, err := setTwice.EncodeSSZ(nil)
	require.NoError(t, err)
	dupSet = append(dupSet, dupSSZ[8:]...)
	dupSet = append(dupSet, make([]byte, 8)...)

	cases := map[string][]byte{
		"count 0xFFFFFFFF":      hugeCount,
		"key set twice":         dupSet,
		"empty":                 nil,
		"truncated":             valid[:len(valid)-1],
		"trailing bytes":        append(append([]byte(nil), valid...), 0),
		"wrong count":           badCount,
		"removed key is absent": missingRemoved,
	}
	for name, row := range cases {
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, applyPQDiff(row, pre()), ErrHistoryRebuildRequired)
		})
	}
}

func TestApplyPQRegistrationsDiffRejectsResultOverLimit(t *testing.T) {
	pre := solid.NewPQRegistrations(2, 2)
	pre.Validators.Append(pqValidator(1, 1))
	pre.Validators.Append(pqValidator(2, 1))
	post := pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 1), pqValidator(3, 1)}, nil)
	row, ok, err := encodePQDiff(pre, post)
	require.NoError(t, err)
	require.True(t, ok)

	require.ErrorIs(t, applyPQDiff(row, pre), ErrHistoryRebuildRequired)
	require.Equal(t, 2, pre.Validators.Len())
}

func TestApplyPQRegistrationsDiffLeavesListsUnchangedOnError(t *testing.T) {
	pre := pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1)}, []*solid.BuilderPQRegistration{pqBuilder(1, 1)})
	post := pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 2)}, []*solid.BuilderPQRegistration{pqBuilder(1, 1), pqBuilder(2, 1)})
	row, ok, err := encodePQDiff(pre, post)
	require.NoError(t, err)
	require.True(t, ok)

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
	var diffs [][]byte
	for i := 1; i < len(steps); i++ {
		diff, ok, err := encodePQDiff(steps[i-1], steps[i])
		require.NoError(t, err)
		require.True(t, ok)
		diffs = append(diffs, diff)
	}
	full, err := steps[0].EncodeSSZ(nil)
	require.NoError(t, err)
	got := solid.NewPQRegistrations(1<<20, 1<<20)
	require.NoError(t, ApplyPQRegistrationsDiffs(full, diffs, got))
	requirePQListsEqual(t, steps[len(steps)-1], got)
}

func TestApplyPQRegistrationsDiffsRejectsOversizedFullRow(t *testing.T) {
	base := pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1), pqValidator(2, 1)}, nil)
	post := pqLists([]*solid.ValidatorPQRegistration{pqValidator(1, 1)}, nil)
	row, ok, err := encodePQDiff(base, post)
	require.NoError(t, err)
	require.True(t, ok)
	full, err := base.EncodeSSZ(nil)
	require.NoError(t, err)

	out := solid.NewPQRegistrations(1, 1)
	out.Validators.Append(pqValidator(9, 9))
	want := solid.NewPQRegistrations(1, 1)
	want.Validators.Append(pqValidator(9, 9))
	require.ErrorIs(t, ApplyPQRegistrationsDiffs(full, [][]byte{row}, out), ErrHistoryRebuildRequired)
	requirePQListsEqual(t, want, out)
}
