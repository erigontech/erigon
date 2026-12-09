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
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// The sequence is what tells a consumer which document is newer. A per-round
// publisher starts it at zero, so every round would renumber an unchanged
// claim and make each renewal look like news. The Downloader holds it.
func TestDownloaderCarriesTheResidencySequenceAcrossRounds(t *testing.T) {
	snapDir := t.TempDir()
	d := &Downloader{}
	d.ctx = context.Background()

	first, err := NewRollingV2Publisher(snapDir, NewAtomicTorrentFS(snapDir), nil)
	require.NoError(t, err)
	first.residencySeq = 4
	first.residencyRev = "deadbeef"
	first.residencyHash = [20]byte{9}
	d.takeResidencyCarry(first)

	second, err := NewRollingV2Publisher(snapDir, NewAtomicTorrentFS(snapDir), nil)
	require.NoError(t, err)
	require.Zero(t, second.residencySeq, "precondition: a fresh publisher knows nothing")

	d.giveResidencyCarry(second)
	require.Equal(t, uint64(4), second.residencySeq)
	require.Equal(t, "deadbeef", second.residencyRev)
	require.Equal(t, [20]byte{9}, second.residencyHash)
}

// The renewal loop must not live on a publisher that the next round discards:
// the discarded one keeps ticking on a claim nobody updates any more.
func TestDownloaderStartsOneResidencyLoop(t *testing.T) {
	d := &Downloader{}
	d.ctx = t.Context()

	require.True(t, d.startResidencyLoop(), "first call starts it")
	require.False(t, d.startResidencyLoop(), "a later round must not start a second")
}
