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

package downloader

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Walking the optionality the format allows, rather than one case per
// requirement. Where a permitted combination left the meaning undefined, the
// spec was wrong and now forbids it - so each case here is a resolved spec
// hole, and an implementation that quietly picked a meaning would hide it.
func TestResidencyRejectsUndefinedStates(t *testing.T) {
	t.Parallel()

	at := time.Unix(1_000_000, 0).UTC()
	lease := at.Add(time.Hour)

	entry := func(mut func(*ResidencyEntry)) ResidencyEntry {
		e := ResidencyEntry{
			Name:    "domain/v2.0-accounts.256-384.kv",
			Root:    "root-a",
			Data:    [][2]uint64{{0, 64}},
			Expires: lease,
		}
		mut(&e)
		return e
	}

	for _, tc := range []struct {
		why     string
		entries []ResidencyEntry
		seq     uint64
		want    string
	}{{
		why:     "no lease: renewal is the proof of life, so an unexpiring claim is not a claim",
		entries: []ResidencyEntry{entry(func(e *ResidencyEntry) { e.Expires = time.Time{} })},
		seq:     1,
		want:    "lease",
	}, {
		why:     "claims nothing: neither data nor parity pieces",
		entries: []ResidencyEntry{entry(func(e *ResidencyEntry) { e.Data = nil })},
		seq:     1,
		want:    "no pieces",
	}, {
		why:     "empty range: half-open, so from == to covers nothing",
		entries: []ResidencyEntry{entry(func(e *ResidencyEntry) { e.Data = [][2]uint64{{5, 5}} })},
		seq:     1,
		want:    "range",
	}, {
		why:     "inverted range",
		entries: []ResidencyEntry{entry(func(e *ResidencyEntry) { e.Data = [][2]uint64{{5, 3}} })},
		seq:     1,
		want:    "range",
	}, {
		why:     "unsorted ranges: the UCAN binds bytes, so one claim must have one serialisation",
		entries: []ResidencyEntry{entry(func(e *ResidencyEntry) { e.Data = [][2]uint64{{10, 20}, {0, 5}} })},
		seq:     1,
		want:    "sorted",
	}, {
		why:     "overlapping ranges: redundant, and two equivalent claims would differ in bytes",
		entries: []ResidencyEntry{entry(func(e *ResidencyEntry) { e.Data = [][2]uint64{{0, 10}, {5, 20}} })},
		seq:     1,
		want:    "overlap",
	}, {
		why: "two entries for one generation: the claim would be an implicit union",
		entries: []ResidencyEntry{
			entry(func(e *ResidencyEntry) {}),
			entry(func(e *ResidencyEntry) { e.Data = [][2]uint64{{64, 70}} }),
		},
		seq:  1,
		want: "duplicate",
	}, {
		why:     "no root: which generation of the name is being claimed",
		entries: []ResidencyEntry{entry(func(e *ResidencyEntry) { e.Root = "" })},
		seq:     1,
		want:    "root",
	}, {
		why:     "no name",
		entries: []ResidencyEntry{entry(func(e *ResidencyEntry) { e.Name = "" })},
		seq:     1,
		want:    "name",
	}, {
		why:     "seq zero: a consumer orders an issuer's documents by seq, so it must be set",
		entries: []ResidencyEntry{entry(func(e *ResidencyEntry) {})},
		seq:     0,
		want:    "seq",
	}} {
		t.Run(tc.why, func(t *testing.T) {
			doc := &ResidencyDoc{Version: ResidencyVersion, Seq: tc.seq, Issuer: "0xabc", Entries: tc.entries}
			err := doc.Validate()
			require.Error(t, err, "the spec forbids this, so it must not parse")
			require.Contains(t, err.Error(), tc.want)

			enc, mErr := MarshalResidency(doc)
			require.NoError(t, mErr)
			_, pErr := ParseResidency(enc)
			require.Error(t, pErr, "and parsing must refuse it too, not only Validate")
		})
	}
}

// The combinations the spec does allow must all work, including the ones that
// look degenerate.
func TestResidencyAcceptsEveryPermittedShape(t *testing.T) {
	t.Parallel()

	at := time.Unix(1_000_000, 0).UTC()
	lease := at.Add(time.Hour)
	base := ResidencyEntry{Name: "a.kv", Root: "r", Expires: lease}

	for _, tc := range []struct {
		why   string
		entry ResidencyEntry
	}{
		{"data only", ResidencyEntry{Name: "a.kv", Root: "r", Data: [][2]uint64{{0, 1}}, Expires: lease}},
		{"parity only - a carrier may hold no data at all", ResidencyEntry{Name: "a.kv", Root: "r", Parity: [][2]uint64{{0, 1}}, Expires: lease}},
		{"both", ResidencyEntry{Name: "a.kv", Root: "r", Data: [][2]uint64{{0, 1}}, Parity: [][2]uint64{{0, 1}}, Expires: lease}},
		{"a whole file as one range", ResidencyEntry{Name: "a.kv", Root: "r", Data: [][2]uint64{{0, 512}}, Expires: lease}},
		{"adjacent ranges are not overlapping", ResidencyEntry{Name: "a.kv", Root: "r", Data: [][2]uint64{{0, 10}, {10, 20}}, Expires: lease}},
		{"a single piece", ResidencyEntry{Name: "a.kv", Root: "r", Data: [][2]uint64{{41, 42}}, Expires: lease}},
	} {
		t.Run(tc.why, func(t *testing.T) {
			doc := &ResidencyDoc{Version: ResidencyVersion, Seq: 1, Issuer: "0xabc", Entries: []ResidencyEntry{tc.entry}}
			require.NoError(t, doc.Validate(), "the spec permits this shape")
			enc, err := MarshalResidency(doc)
			require.NoError(t, err)
			_, err = ParseResidency(enc)
			require.NoError(t, err)
		})
	}

	t.Run("an empty document claims nothing and is valid", func(t *testing.T) {
		doc := &ResidencyDoc{Version: ResidencyVersion, Seq: 1, Issuer: "0xabc"}
		require.NoError(t, doc.Validate())
	})

	t.Run("the same name under two roots is two artefacts", func(t *testing.T) {
		a, b := base, base
		a.Root, b.Root = "r1", "r2"
		a.Data, b.Data = [][2]uint64{{0, 1}}, [][2]uint64{{0, 1}}
		doc := &ResidencyDoc{Version: ResidencyVersion, Seq: 1, Issuer: "0xabc", Entries: []ResidencyEntry{a, b}}
		require.NoError(t, doc.Validate(), "two roots are two artefacts, not a duplicate")
	})
}
