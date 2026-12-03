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

package enode

import (
	"crypto/ecdsa"
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/p2p/enr"
)

// A record carrying everything a publishing, tracker-running node advertises
// has to sign, which is where the 300-byte limit is enforced. Every entry
// competes for the same budget, so a new one earns its place or does not go in.
func TestRecordBudget_PublisherWithTracker(t *testing.T) {
	var r enr.Record
	r.Set(enr.IPv4(net.IPv4(203, 0, 113, 7).To4()))
	r.Set(enr.TCP(30303))
	r.Set(enr.UDP(30303))
	r.Set(enr.BT(42069))
	r.Set(enr.Tracker(42070))
	r.Set(enr.SCID([32]byte{0xab}))
	r.Set(enr.Manifest{
		AuthoritativeBlocks: 4_137_675,
		KnownBlocks:         4_137_675,
		InfoHash:            [20]byte{0x01},
		DomainSteps:         397,
		MergeDepth:          64,
		MinStep:             0,
		AttestationHash:     [20]byte{0x02},
	})

	require.NoError(t, SignV4(&r, mustKey(t)), "full publisher record must fit the 300-byte budget")

	encoded, err := rlp.EncodeToBytes(&r)
	require.NoError(t, err)
	t.Logf("signed record: %d bytes, %d spare of %d", len(encoded), enr.SizeLimit-len(encoded), enr.SizeLimit)
	require.LessOrEqual(t, len(encoded), enr.SizeLimit)
}

// The tracker entry must be cheap enough that it is not the thing that pushes
// a full record over: measured, not assumed.
func TestRecordBudget_TrackerEntryCost(t *testing.T) {
	build := func(withTracker bool) int {
		var r enr.Record
		r.Set(enr.IPv4(net.IPv4(203, 0, 113, 7).To4()))
		r.Set(enr.TCP(30303))
		r.Set(enr.UDP(30303))
		r.Set(enr.BT(42069))
		if withTracker {
			r.Set(enr.Tracker(42070))
		}
		require.NoError(t, SignV4(&r, mustKey(t)))
		encoded, err := rlp.EncodeToBytes(&r)
		require.NoError(t, err)
		return len(encoded)
	}
	cost := build(true) - build(false)
	t.Logf("tracker entry costs %d bytes", cost)
	require.LessOrEqual(t, cost, 10)
}

func mustKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	return key
}
