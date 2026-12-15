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

	"github.com/stretchr/testify/require"

	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
)

// Holding a type and offering it are separate decisions, so the published
// manifest follows the advertise horizon rather than the presence of a torrent
// hash. An advertise horizon of zero is the private case: held, readable here,
// offered to nobody — and raising it again is configuration, not code.
func TestGenerateV2_APrivateNamespaceIsNotPublished(t *testing.T) {
	inv := seedInventory(t)
	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Domain:      snapshotinv.DomainRCache,
		FromStep:    0,
		ToStep:      2048,
		Name:        "v1.0-rcache.0-2048.kv",
		TorrentHash: [20]byte{0x55, 0x66},
		Local:       true,
		Trust:       snapshotinv.TrustVerified,
	}))

	require.Contains(t, GenerateV2(inv).Domains, "rcache",
		"the default disposition advertises what is held, so core behaviour is unchanged")

	d := inv.Disposition("rcache")
	d.Advertise = snapshotinv.NoHorizon
	inv.SetDisposition("rcache", d)

	require.NotContains(t, GenerateV2(inv).Domains, "rcache",
		"a type held with an advertise horizon of zero must not be published")
	require.Contains(t, GenerateV2(inv).Domains, "accounts",
		"withholding one type must not withhold another")
}

// A standalone inverted index names no domain, so the disposition is keyed by
// the namespace the file's type belongs to — `logaddrs` is the `addrs` type of
// the `logs` namespace, and withholding the namespace withholds the file.
func TestGenerateV2_APrivateStandaloneIndexIsNotPublished(t *testing.T) {
	inv := seedInventory(t)
	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		FromStep:    0,
		ToStep:      2048,
		Name:        "v1.0-logaddrs.0-2048.ef",
		TorrentHash: [20]byte{0x77, 0x88},
		Local:       true,
		Trust:       snapshotinv.TrustVerified,
	}))

	published := func() bool {
		for _, b := range GenerateV2(inv).Blocks {
			if b.Name == "v1.0-logaddrs.0-2048.ef" {
				return true
			}
		}
		return false
	}
	require.True(t, published(), "a held index is advertised by default")

	d := inv.Disposition("logs")
	d.Advertise = snapshotinv.NoHorizon
	inv.SetDisposition("logs", d)

	require.False(t, published(), "a private index must not be published")
}

// The default has to reproduce today's behaviour exactly: produce and hold in
// full, and offer what is held.
func TestDisposition_DefaultsToAdvertisingWhatIsHeld(t *testing.T) {
	inv := snapshotinv.NewInventory()
	d := inv.Disposition("accounts")

	require.Equal(t, snapshotinv.FullHorizon, d.Hold, "a type is held in full by default")
	require.Equal(t, snapshotinv.FullHorizon, d.Advertise, "and offered as far as it is held")
	require.Equal(t, snapshotinv.FullHorizon, d.Produce, "and produced in full")
	require.False(t, d.Accumulates, "accumulation is declared per type, not assumed")
	require.False(t, d.RequireAttested, "requiring a vouching is the consumer's choice, off by default")
}
