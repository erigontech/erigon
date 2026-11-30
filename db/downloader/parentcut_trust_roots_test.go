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

	"github.com/erigontech/erigon/common"
)

func TestParentSectionFromCut_PropagatesTrustRoots(t *testing.T) {
	cut := &ParentCut{
		Schema:             1,
		ParentChain:        "mainnet",
		ParentChainID:      1,
		CutBlock:           20_000_000,
		CutBlockHash:       common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111"),
		CutBlockTimestamp:  1_700_000_000,
		CutBlockParentHash: common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222"),
		ParentManifestName: "chain.v2.deadbeef.somegen.toml",
		ParentManifestHash: "1234567890abcdef1234567890abcdef12345678",
		Source:             "live",
		SourceRef:          "https://mainnet.example/rpc",
		CapturedAt:         1_700_000_001,
	}
	clValidatorsRoot := [32]byte{0xaa}
	clForkVersion := [32]byte{0xbb}
	trustRoots := []string{
		"did:scid:vh:1:5s1UFpk7nvwX47HGTFTVuKzksHW2h41QtBZujdcEw9Bb",
		"did:scid:vh:1:2b3Ljd9QwKpYv7rNxTcFmHs4GaZeU6XoWiBvRnMkTqLd",
	}

	section, err := ParentSectionFromCut(cut, ParentSectionOpts{
		NetworkID:               23760000,
		CLGenesisValidatorsRoot: clValidatorsRoot,
		CLForkVersion:           clForkVersion,
		CLConfigName:            "msf-0",
		ValidParentTrustRoots:   trustRoots,
	})
	require.NoError(t, err)
	require.NotNil(t, section)

	require.Equal(t, trustRoots, section.ValidParentTrustRoots)
}

func TestParentSectionFromCut_NilTrustRootsOmitField(t *testing.T) {
	// Operator that doesn't supply --valid-parent-trust-roots passes
	// nil; the generated section emits no field (optional TOML).
	cut := &ParentCut{
		Schema:             1,
		ParentChain:        "mainnet",
		ParentChainID:      1,
		CutBlock:           20_000_000,
		CutBlockHash:       common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111"),
		CutBlockTimestamp:  1_700_000_000,
		CutBlockParentHash: common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222"),
		ParentManifestName: "chain.v2.deadbeef.somegen.toml",
		ParentManifestHash: "1234567890abcdef1234567890abcdef12345678",
		Source:             "live",
		SourceRef:          "https://mainnet.example/rpc",
		CapturedAt:         1_700_000_001,
	}
	section, err := ParentSectionFromCut(cut, ParentSectionOpts{NetworkID: 23760000})
	require.NoError(t, err)
	require.Nil(t, section.ValidParentTrustRoots,
		"nil trust roots → nil field → TOML omits the section")
}

func TestParentSectionFromCut_PopulatesParentGenesisAndForks(t *testing.T) {
	cut := &ParentCut{
		Schema:             1,
		ParentChain:        "mainnet",
		ParentChainID:      1,
		CutBlock:           20_000_000,
		CutBlockHash:       common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111"),
		CutBlockTimestamp:  1_700_000_000,
		CutBlockParentHash: common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222"),
		ParentManifestHash: "1234567890abcdef1234567890abcdef12345678",
		Source:             "file",
		CapturedAt:         1_700_000_001,
	}
	genesis := common.HexToHash("0xd4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3")
	forks := []ForkActivation{
		{Name: "Byzantium", Block: 4_370_000},
		{Name: "ShanghaiTime", Time: 1_681_338_455},
	}
	section, err := ParentSectionFromCut(cut, ParentSectionOpts{
		NetworkID:         23760000,
		ParentGenesisHash: genesis,
		ParentForks:       forks,
	})
	require.NoError(t, err)
	require.Equal(t, "d4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3", section.ParentGenesisHash)
	require.Equal(t, forks, section.ParentForks)
}

func TestParentSectionFromCut_ZeroGenesisOmitsField(t *testing.T) {
	// Zero-value ParentGenesisHash produces empty string on the
	// section, which round-trips as an omitted TOML field.
	cut := &ParentCut{
		Schema:             1,
		ParentChain:        "mainnet",
		ParentChainID:      1,
		CutBlock:           20_000_000,
		CutBlockHash:       common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111"),
		CutBlockTimestamp:  1_700_000_000,
		CutBlockParentHash: common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222"),
		Source:             "file",
		CapturedAt:         1_700_000_001,
	}
	section, err := ParentSectionFromCut(cut, ParentSectionOpts{NetworkID: 1})
	require.NoError(t, err)
	require.Empty(t, section.ParentGenesisHash)
	require.Empty(t, section.ParentForks)
}
