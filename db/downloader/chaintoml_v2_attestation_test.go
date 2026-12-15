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

func requiringAttestation(t *testing.T, namespaces ...string) *snapshotinv.Inventory {
	t.Helper()
	inv := snapshotinv.NewInventory()
	for _, ns := range namespaces {
		d := snapshotinv.DefaultDisposition()
		d.RequireAttested = true
		inv.SetDisposition(ns, d)
	}
	return inv
}

// A consumer that requires a content check refuses an entry silent about one.
// Reading silence as assent would let an unchecked file pass as a checked one.
func TestRefuseUnattested_AnEntrySilentAboutTheContentCheckIsRefused(t *testing.T) {
	t.Parallel()

	m := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Domains: map[string]*DomainManifest{
			"rcache": {Files: []DomainFileEntry{
				{Name: "v1.0-rcache.0-2048.kv", Hash: "a1"},
				{
					Name: "v1.0-rcache.2048-4096.kv", Hash: "a2",
					ContentDeclaration: ContentDeclaration{Attestation: "vouched"},
				},
				{
					Name: "v1.0-rcache.4096-6144.kv", Hash: "a3",
					ContentDeclaration: ContentDeclaration{Attestation: "unvouched"},
				},
			}},
		},
	}

	refused := m.RefuseUnattested(requiringAttestation(t, "rcache"))

	require.ElementsMatch(t,
		[]string{"v1.0-rcache.0-2048.kv", "v1.0-rcache.4096-6144.kv"}, refused,
		"both silence and an explicit refusal to vouch are refused")
	require.Len(t, m.Domains["rcache"].Files, 1)
	require.Equal(t, "v1.0-rcache.2048-4096.kv", m.Domains["rcache"].Files[0].Name)
}

// Requiring a vouching is per namespace, so a namespace that asks for none keeps an
// entry that declares none.
func TestRefuseUnattested_ANamespaceThatDidNotAskKeepsAnUnvouchedEntry(t *testing.T) {
	t.Parallel()

	m := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Domains: map[string]*DomainManifest{
			"rcache":   {Files: []DomainFileEntry{{Name: "v1.0-rcache.0-2048.kv", Hash: "a1"}}},
			"accounts": {Files: []DomainFileEntry{{Name: "v1.0-accounts.0-2048.kv", Hash: "b1"}}},
		},
	}

	refused := m.RefuseUnattested(requiringAttestation(t, "rcache"))

	require.Equal(t, []string{"v1.0-rcache.0-2048.kv"}, refused)
	require.Len(t, m.Domains["accounts"].Files, 1, "accounts asked for no vouching")
}

// The declaration has to survive the real parse path, or a consumer
// downstream of it cannot act on what the producer said.
func TestParseV2PreservesTheAttestation(t *testing.T) {
	t.Parallel()

	data := []byte("version = 2\n\n[[blocks]]\nname = \"v1.1-000000-000100-headers.seg\"\n" +
		"hash = \"b1\"\nattestation = \"vouched\"\n")

	m, err := ParseV2(data)
	require.NoError(t, err)
	require.Len(t, m.Blocks, 1)
	require.Equal(t, "vouched", m.Blocks[0].Attestation)
}

// What the producer validated has to reach the manifest, or a consumer can only
// see silence where this node did check and chose not to vouch.
func TestGenerateV2_DeclaresWhatTheInventoryRecorded(t *testing.T) {
	t.Parallel()

	inv := seedInventory(t)
	require.True(t, inv.RecordAttestation("v1.0-accounts.0-2048.kv", snapshotinv.AttestationUnvouched))
	require.True(t, inv.RecordAttestation("v1.0-000000-000500-headers.seg", snapshotinv.AttestationVouched))

	m := GenerateV2(inv)

	var block *BlockFileEntry
	for i := range m.Blocks {
		if m.Blocks[i].Name == "v1.0-000000-000500-headers.seg" {
			block = &m.Blocks[i]
		}
	}
	require.NotNil(t, block)
	require.Equal(t, "vouched", block.Attestation)

	require.NotNil(t, m.Domains["accounts"])
	require.NotEmpty(t, m.Domains["accounts"].Files)
	require.Equal(t, "unvouched", m.Domains["accounts"].Files[0].Attestation)
}

// A peer-advertised entry carries its supplier's torrent hash, so a hash alone
// does not mean this node has the bytes. Publishing one would offer a file the
// node cannot serve.
func TestGenerateV2_DoesNotPublishAFileThisNodeOnlyHeardAbout(t *testing.T) {
	t.Parallel()

	inv := seedInventory(t)
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Name:      "v1.0-000500-001000-headers.seg",
		FromBlock: 500, ToBlock: 1000,
		TorrentHash: [20]byte{0xcc, 0xdd},
		Trust:       snapshotinv.TrustConsensus,
	})
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Name:        "caplin/v1.0-000000-000100-beaconblocks.seg",
		TorrentHash: [20]byte{0xee, 0xff},
		Trust:       snapshotinv.TrustConsensus,
	})

	m := GenerateV2(inv)

	for _, b := range m.Blocks {
		require.NotEqual(t, "v1.0-000500-001000-headers.seg", b.Name,
			"the node holds no copy of this file")
	}
	require.Empty(t, m.Caplin, "the node holds no copy of the caplin file either")
	require.Len(t, m.Blocks, 1, "the held block file is still published")
}
