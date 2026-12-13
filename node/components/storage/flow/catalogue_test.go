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

package flow

import (
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

func keysOf(m map[string]*snapshot.FileEntry) []string {
	out := make([]string, 0, len(m))
	for name := range m {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

func catalogueItem(name string, hashSeed byte) snapcfg.PreverifiedItem {
	var h [20]byte
	for i := range h {
		h[i] = hashSeed
	}
	return snapcfg.PreverifiedItem{Name: name, Hash: hex.EncodeToString(h[:])}
}

// The oracle answers about a name already in hand; it cannot say what else
// exists. Without a listing of its own, a node that needs a coordinate no
// connected peer is advertising has nothing left to ask.
func TestOrchestrator_CatalogueNamesWhatTheLedgerHolds(t *testing.T) {
	o, _ := canonicalTestOrch(t, 20*time.Millisecond)

	require.Empty(t, o.CatalogueEntries(), "no catalogue installed names nothing")

	o.SetCatalogue(func() snapcfg.PreverifiedItems {
		return snapcfg.PreverifiedItems{
			catalogueItem("history/v2.1-accounts.403-404.v", 0xab),
			catalogueItem("v3.1-accounts.403-404.ef", 0xcd),
		}
	})

	entries := o.CatalogueEntries()
	require.Len(t, entries, 2)

	v := entries["history/v2.1-accounts.403-404.v"]
	require.NotNil(t, v, "a coordinate the ledger names is available whether or not a peer is offering it")
	require.Equal(t, strings.Repeat("ab", 20), hex.EncodeToString(v.TorrentHash[:]),
		"the hash the name is bound to is what makes it fetchable")
	require.NotNil(t, entries["v3.1-accounts.403-404.ef"])
}

// A listing whose hash cannot be read names nothing fetchable: requesting it
// would send a zero infohash, which matches no torrent.
func TestOrchestrator_CatalogueSkipsAnUnreadableHash(t *testing.T) {
	o, _ := canonicalTestOrch(t, 20*time.Millisecond)

	o.SetCatalogue(func() snapcfg.PreverifiedItems {
		return snapcfg.PreverifiedItems{
			{Name: "history/v2.1-accounts.403-404.v", Hash: "not-hex"},
			{Name: "history/v2.1-storage.403-404.v", Hash: ""},
			catalogueItem("history/v2.1-code.403-404.v", 0x11),
		}
	})

	require.Equal(t,
		[]string{"history/v2.1-code.403-404.v"},
		keysOf(o.CatalogueEntries()))
}
