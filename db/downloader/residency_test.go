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

func sampleResidency(expires time.Time) *ResidencyDoc {
	return &ResidencyDoc{
		Version: ResidencyVersion,
		Seq:     7,
		Issuer:  "0xabc",
		Entries: []ResidencyEntry{{
			Name:    "domain/v2.0-accounts.256-384.kv",
			Root:    "root-a",
			Data:    [][2]uint64{{0, 64}, {128, 130}},
			Parity:  [][2]uint64{{0, 8}},
			Expires: expires,
		}},
	}
}

// R-A2: residency is per piece. A carrier holds a subset, so a claim has to be
// able to describe one - a whole-file holder being the case where the subset is
// everything.
func TestResidencyIsPerPiece(t *testing.T) {
	t.Parallel()
	at := time.Unix(1_000_000, 0).UTC()
	doc := sampleResidency(at.Add(time.Hour))

	const name, root = "domain/v2.0-accounts.256-384.kv", "root-a"
	require.True(t, doc.HoldsPiece(name, root, 0, at))
	require.True(t, doc.HoldsPiece(name, root, 63, at))
	require.False(t, doc.HoldsPiece(name, root, 64, at), "ranges are half-open")
	require.False(t, doc.HoldsPiece(name, root, 100, at), "a gap is not held")
	require.True(t, doc.HoldsPiece(name, root, 129, at))

	require.False(t, doc.HoldsPiece(name, "another-root", 0, at),
		"a claim is about one generation, not a name")
	require.False(t, doc.HoldsPiece("other.kv", root, 0, at))
}

// R-A3: a claim says what a challenger may ask for. Parity pieces are claimed
// separately from data, because a carrier may hold only parity.
func TestResidencyClaimsParitySeparately(t *testing.T) {
	t.Parallel()
	at := time.Unix(1_000_000, 0).UTC()
	doc := sampleResidency(at.Add(time.Hour))

	const name, root = "domain/v2.0-accounts.256-384.kv", "root-a"
	require.True(t, doc.HoldsParityPiece(name, root, 7, at))
	require.False(t, doc.HoldsParityPiece(name, root, 8, at))
	require.False(t, doc.HoldsPiece(name, root, 200, at),
		"a parity claim is not a data claim")
}

// The lease: a holder that stops renewing stops counting, with nobody judging
// it. This is what lets the failure mechanism stay a follow-up.
func TestResidencyLeaseExpires(t *testing.T) {
	t.Parallel()
	at := time.Unix(1_000_000, 0).UTC()
	doc := sampleResidency(at.Add(-time.Second))

	const name, root = "domain/v2.0-accounts.256-384.kv", "root-a"
	require.False(t, doc.HoldsPiece(name, root, 0, at), "an expired claim holds nothing")
	require.False(t, doc.HoldsParityPiece(name, root, 0, at))
	require.True(t, doc.Entries[0].Expired(at))
	require.False(t, doc.Entries[0].Expired(at.Add(-time.Minute)))
}

// R-A5: absence of a claim is neutral, never dissent. An empty document says
// only that this node is offering nothing.
func TestResidencyAbsenceIsNeutral(t *testing.T) {
	t.Parallel()
	at := time.Unix(1_000_000, 0).UTC()
	var empty ResidencyDoc
	require.False(t, empty.HoldsPiece("any", "root", 0, at))
	require.Empty(t, empty.Entries)

	var nilDoc *ResidencyDoc
	require.False(t, nilDoc.HoldsPiece("any", "root", 0, at), "a missing document must not panic")
}

// R-A1: the claims stand alone - a residency document is its own document, and
// carries no belief. Strict parsing applies for the same reason it does to a
// manifest: every document is ours.
func TestResidencyRoundTripsAndParsesStrictly(t *testing.T) {
	t.Parallel()
	at := time.Unix(1_000_000, 0).UTC()

	enc, err := MarshalResidency(sampleResidency(at.Add(time.Hour)))
	require.NoError(t, err)

	got, err := ParseResidency(enc)
	require.NoError(t, err)
	require.Equal(t, uint64(7), got.Seq)
	require.Equal(t, "0xabc", got.Issuer)
	require.Len(t, got.Entries, 1)
	require.Equal(t, [][2]uint64{{0, 64}, {128, 130}}, got.Entries[0].Data)
	require.Equal(t, [][2]uint64{{0, 8}}, got.Entries[0].Parity)

	t.Run("an unknown key is a fault", func(t *testing.T) {
		_, err := ParseResidency(append(enc, []byte("\nnot_a_field = 1\n")...))
		require.Error(t, err)
	})

	t.Run("a wrong version is diagnosed as such", func(t *testing.T) {
		_, err := ParseResidency([]byte("version = 99\n"))
		require.Error(t, err)
		require.Contains(t, err.Error(), "version")
	})
}
