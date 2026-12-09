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

func TestBuildResidencyClaimsEveryRootedFileWhole(t *testing.T) {
	m := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Blocks: []BlockFileEntry{
			{Name: "v1.0-000000-000500-headers.seg", Hash: "aa", FileIdentity: FileIdentity{Root: "11", Size: 100}},
		},
		Caplin: []CaplinFileEntry{
			{Name: "v1.0-000000-000100-beaconblocks.seg", Hash: "bb", FileIdentity: FileIdentity{Root: "22", Size: 200}},
		},
		Domains: map[string]*DomainManifest{
			"accounts": {Files: []DomainFileEntry{
				{Name: "v2.0-accounts.0-64.kv", Hash: "cc", FileIdentity: FileIdentity{Root: "33", Size: 300}},
			}},
		},
	}
	pieces := map[string]uint64{
		"v1.0-000000-000500-headers.seg":      4,
		"v1.0-000000-000100-beaconblocks.seg": 1,
		"v2.0-accounts.0-64.kv":               9,
	}
	now := time.Unix(1_700_000_000, 0).UTC()

	doc := BuildResidency(m, pieces, 5, "issuer-1", time.Hour, now)
	require.NoError(t, doc.Validate())
	require.Equal(t, ResidencyVersion, doc.Version)
	require.Equal(t, uint64(5), doc.Seq)
	require.Equal(t, "issuer-1", doc.Issuer)
	require.Len(t, doc.Entries, 3)

	byName := map[string]ResidencyEntry{}
	for _, e := range doc.Entries {
		byName[e.Name] = e
	}
	acc := byName["v2.0-accounts.0-64.kv"]
	require.Equal(t, "33", acc.Root)
	require.Equal(t, [][2]uint64{{0, 9}}, acc.Data)
	require.Empty(t, acc.Parity)
	require.Equal(t, now.Add(time.Hour), acc.Expires)
}

// A root is the generation a claim is about, so an entry without one has
// nothing to claim. Validate refuses such an entry, and the builder must not
// produce a document that cannot be published.
func TestBuildResidencySkipsEntriesWithoutARoot(t *testing.T) {
	m := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Blocks: []BlockFileEntry{
			{Name: "rooted.seg", Hash: "aa", FileIdentity: FileIdentity{Root: "11", Size: 100}},
			{Name: "unrooted.seg", Hash: "bb", FileIdentity: FileIdentity{Size: 100}},
		},
	}
	doc := BuildResidency(m, map[string]uint64{"rooted.seg": 2, "unrooted.seg": 2}, 1, "", time.Hour, time.Now())
	require.NoError(t, doc.Validate())
	require.Len(t, doc.Entries, 1)
	require.Equal(t, "rooted.seg", doc.Entries[0].Name)
}

// Pieces are the unit of residency. A file whose piece count this node does
// not know cannot be claimed in those terms at all.
func TestBuildResidencySkipsFilesWithNoKnownPieceCount(t *testing.T) {
	m := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Blocks:  []BlockFileEntry{{Name: "a.seg", Hash: "aa", FileIdentity: FileIdentity{Root: "11", Size: 100}}},
	}
	require.Empty(t, BuildResidency(m, nil, 1, "", time.Hour, time.Now()).Entries)
	require.Empty(t, BuildResidency(m, map[string]uint64{"a.seg": 0}, 1, "", time.Hour, time.Now()).Entries)
}

// Ordering is part of the document: a Content UCAN binds its bytes, so the
// same holdings have to serialise the same way.
func TestBuildResidencyIsDeterministic(t *testing.T) {
	m := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Blocks: []BlockFileEntry{
			{Name: "b.seg", Hash: "aa", FileIdentity: FileIdentity{Root: "11", Size: 100}},
			{Name: "a.seg", Hash: "bb", FileIdentity: FileIdentity{Root: "22", Size: 100}},
		},
		Domains: map[string]*DomainManifest{
			"storage":  {Files: []DomainFileEntry{{Name: "s.kv", Hash: "cc", FileIdentity: FileIdentity{Root: "33", Size: 1}}}},
			"accounts": {Files: []DomainFileEntry{{Name: "c.kv", Hash: "dd", FileIdentity: FileIdentity{Root: "44", Size: 1}}}},
		},
	}
	pieces := map[string]uint64{"a.seg": 1, "b.seg": 1, "s.kv": 1, "c.kv": 1}
	now := time.Unix(1_700_000_000, 0).UTC()

	first, err := MarshalResidency(BuildResidency(m, pieces, 1, "me", time.Hour, now))
	require.NoError(t, err)
	for range 5 {
		again, err := MarshalResidency(BuildResidency(m, pieces, 1, "me", time.Hour, now))
		require.NoError(t, err)
		require.Equal(t, string(first), string(again))
	}
	names := []string{}
	for _, e := range BuildResidency(m, pieces, 1, "me", time.Hour, now).Entries {
		names = append(names, e.Name)
	}
	require.Equal(t, []string{"a.seg", "b.seg", "c.kv", "s.kv"}, names)
}
