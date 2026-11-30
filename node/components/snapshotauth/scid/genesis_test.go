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

package scid

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
)

func hoodiParams() GenesisParams {
	return GenesisParams{
		Chain: ChainRef{
			Name:        "hoodi",
			GenesisHash: common.HexToHash("0xbbe312868b376a3001692a646dd2d7d1e4406380dfd86b98aa8a34d1557c971b"),
		},
		UpdateKeys:    [][]byte{make([]byte, 33)},
		NextKeyHashes: [][]byte{make([]byte, 32)},
		Time:          time.Unix(1764500000, 0).UTC(),
	}
}

// The identifier is the hash of the document that names the authority, so
// putting the placeholder back must reproduce it. Nothing else makes the
// document self-certifying.
func TestChainGenesis_SCIDIsTheHashOfItsOwnDocument(t *testing.T) {
	g, err := NewChainGenesis(hoodiParams())
	require.NoError(t, err)
	require.NotEmpty(t, g.SCID)

	require.NoError(t, VerifyChainGenesis(g.Doc))
}

func TestChainGenesis_NamesTheChainItIsFor(t *testing.T) {
	p := hoodiParams()
	g, err := NewChainGenesis(p)
	require.NoError(t, err)

	require.Equal(t, "did:scid:vh:1:"+g.SCID, g.DID)
	require.Equal(t, p.Chain.GenesisHash.Hex(), g.ChainRef().GenesisHash.Hex(),
		"a node must be able to check the document is for the chain it validated")
	require.Equal(t, "hoodi", g.ChainRef().Name)
}

func TestChainGenesis_DifferentChainsGetDifferentIdentifiers(t *testing.T) {
	a, err := NewChainGenesis(hoodiParams())
	require.NoError(t, err)

	p := hoodiParams()
	p.Chain.Name = "sepolia"
	p.Chain.GenesisHash = common.HexToHash("0x25a5cc106eea7138acab33231d7160d69cb777ee0c2c553fcddf5138993e6dd9")
	b, err := NewChainGenesis(p)
	require.NoError(t, err)

	require.NotEqual(t, a.SCID, b.SCID)
}

// A fork shares history with its parent, so their catalogues overlap. Distinct
// identifiers are what stops one being presented as the other.
func TestChainGenesis_AForkGetsAFreshIdentifierAndRecordsItsParent(t *testing.T) {
	parent, err := NewChainGenesis(hoodiParams())
	require.NoError(t, err)

	p := hoodiParams()
	p.Chain.Name = "hoodi-fork-1"
	p.Chain.ForkedFrom = &ForkRef{
		SCID:       parent.SCID,
		AtBlock:    4118658,
		ParentHash: common.HexToHash("0x3ed866aa00000000000000000000000000000000000000000000000000000000"),
	}
	fork, err := NewChainGenesis(p)
	require.NoError(t, err)

	require.NotEqual(t, parent.SCID, fork.SCID, "a fork is a different chain")
	require.NoError(t, VerifyChainGenesis(fork.Doc))

	got := fork.ChainRef().ForkedFrom
	require.NotNil(t, got)
	require.Equal(t, parent.SCID, got.SCID)
	require.Equal(t, uint64(4118658), got.AtBlock)
}

func TestChainGenesis_TamperingIsDetected(t *testing.T) {
	g, err := NewChainGenesis(hoodiParams())
	require.NoError(t, err)

	state, _ := g.Doc["state"].(map[string]any)
	chain, _ := state["chain"].(map[string]any)
	chain["name"] = "mainnet"

	require.Error(t, VerifyChainGenesis(g.Doc))
}

func TestChainGenesis_PreRotationIsRequired(t *testing.T) {
	p := hoodiParams()
	p.NextKeyHashes = nil
	_, err := NewChainGenesis(p)
	require.Error(t, err, "our reader is the offline one pre-rotation exists to protect")
}

func TestChainGenesis_NeedsAnAuthority(t *testing.T) {
	p := hoodiParams()
	p.UpdateKeys = nil
	_, err := NewChainGenesis(p)
	require.Error(t, err)
}

// Verification has to work on a document that arrived as bytes, which is the
// only way it is ever seen in production. Decoding JSON numbers as float64
// would make a received fork document unverifiable.
func TestChainGenesis_SurvivesARoundTripThroughBytes(t *testing.T) {
	p := hoodiParams()
	p.Chain.Name = "hoodi-fork-1"
	p.Chain.ForkedFrom = &ForkRef{
		SCID:       "parentSCID",
		AtBlock:    4118658,
		ParentHash: common.HexToHash("0x3ed866"),
	}
	g, err := NewChainGenesis(p)
	require.NoError(t, err)

	raw, err := Canonical(g.Doc)
	require.NoError(t, err)

	parsed, err := ParseGenesis(raw)
	require.NoError(t, err)
	require.Equal(t, g.SCID, parsed.SCID)
	require.NoError(t, VerifyChainGenesis(parsed.Doc))
	require.Equal(t, uint64(4118658), parsed.ChainRef().ForkedFrom.AtBlock)
}

// Quantities follow the convention the chain's own genesis files use: a
// 0x-prefixed hex string, never a bare JSON number.
func TestChainGenesis_QuantitiesAreHexStrings(t *testing.T) {
	p := hoodiParams()
	p.Chain.ForkedFrom = &ForkRef{SCID: "parent", AtBlock: 4118658}
	g, err := NewChainGenesis(p)
	require.NoError(t, err)

	raw, err := Canonical(g.Doc)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"atBlock":"0x3ed882"`)
}

// A bare JSON number cannot be re-serialised to the bytes it arrived as - 1e3
// and 1000 are the same value and different documents - so a digest over our
// rendering of it would be a digest over something nobody else produced.
func TestChainGenesis_RefusesADocumentCarryingBareNumbers(t *testing.T) {
	_, err := ParseGenesis([]byte(`{"parameters":{"scid":"x"},"state":{"n":1000}}`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "hex")
}
