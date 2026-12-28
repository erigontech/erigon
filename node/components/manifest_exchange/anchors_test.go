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

package manifest_exchange

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

func anchoredManifest(proofRoot string) *downloader.ChainTomlV2 {
	return &downloader.ChainTomlV2{
		Version: downloader.ChainTomlV2Version,
		Domains: map[string]*downloader.DomainManifest{
			"commitment": {Files: []downloader.DomainFileEntry{{
				Name:           "v2.0-commitment.0-64.kv",
				Range:          [2]uint64{0, 64},
				Kind:           "kv",
				Hash:           "aa00000000000000000000000000000000000000",
				Trust:          "verified",
				ProofRoot:      proofRoot,
				AtBlock:        100,
				AtTxNum:        2000,
				IsPartialBlock: true,
			}}},
		},
	}
}

// A step boundary rarely lands on a block's edge, so a block-aligned entry is
// the uncommon one — and the only one a header can speak to.
func alignedManifest(proofRoot string) *downloader.ChainTomlV2 {
	m := anchoredManifest(proofRoot)
	m.Domains["commitment"].Files[0].IsPartialBlock = false
	return m
}

// Without the anchor on the peer entry, the download-time re-verification
// hook never fires on this path: it runs only for an entry that carries one.
func TestV2ToPeerManifestCarriesAnchors(t *testing.T) {
	root := "11" + "00000000000000000000000000000000000000000000000000000000000000"[:62]
	got := v2ToPeerManifest("peer-a", "ff", anchoredManifest(root))

	entries := got.Domains[snapshot.DomainCommitment]
	require.Len(t, entries, 1)
	a := entries[0].Anchors
	require.False(t, a.IsZero(), "a manifest anchor must reach the peer entry")
	require.Equal(t, uint64(100), a.AtBlock)
	require.Equal(t, uint64(2000), a.AtTxNum)
	require.True(t, a.IsPartialBlock)
	require.Equal(t, byte(0x11), a.Root[0])
}

func TestV2ToPeerManifestLeavesAnchorsZeroWhenNoneIsClaimed(t *testing.T) {
	got := v2ToPeerManifest("peer-a", "ff", anchoredManifest(""))
	require.True(t, got.Domains[snapshot.DomainCommitment][0].Anchors.IsZero())
}

// A claim that contradicts the chain is a fault in the publisher, and it can
// be seen without downloading anything.
func TestAnchorValidatorDropsAnEntryContradictingTheChain(t *testing.T) {
	var chainRoot [32]byte
	chainRoot[0] = 0x22
	headerRoot := func(uint64) ([32]byte, error) { return chainRoot, nil }

	claimed := "11" + "00000000000000000000000000000000000000000000000000000000000000"[:62]
	validate := AnchorValidator(headerRoot, log.New())
	got := validate(alignedManifest(claimed))
	require.NotNil(t, got)
	require.Empty(t, got.Domains["commitment"].Files)

	matching := "22" + "00000000000000000000000000000000000000000000000000000000000000"[:62]
	got = validate(alignedManifest(matching))
	require.Len(t, got.Domains["commitment"].Files, 1)
}

// A header records the state after a whole block, so it says nothing about a
// root taken part-way through one. Reading that silence as a contradiction
// withholds every commitment file a step boundary cut mid-block, which is
// nearly all of them.
func TestAnchorValidatorKeepsAPartialBlockEntryAHeaderCannotRecord(t *testing.T) {
	var chainRoot [32]byte
	chainRoot[0] = 0x22
	headerRoot := func(uint64) ([32]byte, error) { return chainRoot, nil }

	claimed := "11" + "00000000000000000000000000000000000000000000000000000000000000"[:62]
	got := AnchorValidator(headerRoot, log.New())(anchoredManifest(claimed))
	require.Len(t, got.Domains["commitment"].Files, 1)
}

// A consumer behind the claim's block cannot judge it. Not knowing is not the
// same as knowing it is wrong.
func TestAnchorValidatorKeepsAnEntryItCannotCheckYet(t *testing.T) {
	headerRoot := func(uint64) ([32]byte, error) { return [32]byte{}, errNoHeaderForTest }
	claimed := "11" + "00000000000000000000000000000000000000000000000000000000000000"[:62]
	got := AnchorValidator(headerRoot, log.New())(anchoredManifest(claimed))
	require.Len(t, got.Domains["commitment"].Files, 1)
}

var errNoHeaderForTest = errNoHeader{}

type errNoHeader struct{}

func (errNoHeader) Error() string { return "no header" }
