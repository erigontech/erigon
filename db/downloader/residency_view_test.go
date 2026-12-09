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

func residencyDoc(seq uint64, expires time.Time, entries ...ResidencyEntry) *ResidencyDoc {
	return &ResidencyDoc{
		Version: ResidencyVersion,
		Seq:     seq,
		Entries: entries,
	}
}

func heldWhole(name, root string, pieces uint64, expires time.Time) ResidencyEntry {
	return ResidencyEntry{Name: name, Root: root, Data: [][2]uint64{{0, pieces}}, Expires: expires}
}

func TestResidencyViewReportsHoldersOfAPiece(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	lease := now.Add(time.Hour)
	v := NewResidencyView()

	v.Observe("peer-a", residencyDoc(1, lease, heldWhole("a.kv", "r1", 4, lease)))
	v.Observe("peer-b", residencyDoc(1, lease, ResidencyEntry{
		Name: "a.kv", Root: "r1", Data: [][2]uint64{{2, 4}}, Expires: lease,
	}))

	require.Equal(t, []string{"peer-a", "peer-b"}, v.Holders("a.kv", "r1", 3, now))
	require.Equal(t, []string{"peer-a"}, v.Holders("a.kv", "r1", 1, now))
	require.Empty(t, v.Holders("a.kv", "r1", 4, now), "a half-open range ends before its upper bound")
}

// A root is the generation. A peer holding the previous generation of a name
// cannot serve this one.
func TestResidencyViewDistinguishesGenerations(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	lease := now.Add(time.Hour)
	v := NewResidencyView()
	v.Observe("peer-a", residencyDoc(1, lease, heldWhole("a.kv", "old-root", 4, lease)))
	require.Empty(t, v.Holders("a.kv", "new-root", 0, now))
	require.Equal(t, []string{"peer-a"}, v.Holders("a.kv", "old-root", 0, now))
}

// Renewal is the proof of life: a holder that stops renewing stops counting,
// without anyone having to judge it.
func TestResidencyViewDropsALapsedLease(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	lease := now.Add(time.Hour)
	v := NewResidencyView()
	v.Observe("peer-a", residencyDoc(1, lease, heldWhole("a.kv", "r1", 4, lease)))
	require.Equal(t, []string{"peer-a"}, v.Holders("a.kv", "r1", 0, now))
	require.Empty(t, v.Holders("a.kv", "r1", 0, lease), "the lease ends at its expiry")
	require.Empty(t, v.Holders("a.kv", "r1", 0, lease.Add(time.Second)))
}

// A consumer keeps the highest sequence it has seen from an issuer, so a
// document that arrives late cannot reinstate holdings its issuer has dropped.
func TestResidencyViewKeepsTheHighestSequence(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	lease := now.Add(time.Hour)
	v := NewResidencyView()

	v.Observe("peer-a", residencyDoc(2, lease, heldWhole("b.kv", "r2", 4, lease)))
	v.Observe("peer-a", residencyDoc(1, lease, heldWhole("a.kv", "r1", 4, lease)))

	require.Equal(t, []string{"peer-a"}, v.Holders("b.kv", "r2", 0, now))
	require.Empty(t, v.Holders("a.kv", "r1", 0, now), "an older document does not replace a newer one")

	v.Observe("peer-a", residencyDoc(3, lease, heldWhole("a.kv", "r1", 4, lease)))
	require.Equal(t, []string{"peer-a"}, v.Holders("a.kv", "r1", 0, now))
	require.Empty(t, v.Holders("b.kv", "r2", 0, now), "a newer document replaces the claim whole")
}

func TestResidencyViewForgetsADepartedPeer(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	lease := now.Add(time.Hour)
	v := NewResidencyView()
	v.Observe("peer-a", residencyDoc(1, lease, heldWhole("a.kv", "r1", 4, lease)))
	v.Forget("peer-a")
	require.Empty(t, v.Holders("a.kv", "r1", 0, now))
}

// Parity pieces are held for the same artefact and count as a holding of it,
// but not of a data piece at that index.
func TestResidencyViewSeparatesParityFromData(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	lease := now.Add(time.Hour)
	v := NewResidencyView()
	v.Observe("peer-a", residencyDoc(1, lease, ResidencyEntry{
		Name: "a.kv", Root: "r1", Parity: [][2]uint64{{0, 2}}, Expires: lease,
	}))
	require.Empty(t, v.Holders("a.kv", "r1", 0, now))
	require.Equal(t, []string{"peer-a"}, v.ParityHolders("a.kv", "r1", 0, now))
}
