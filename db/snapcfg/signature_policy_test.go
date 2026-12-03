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

package snapcfg

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every chain that says nothing keeps the suite it already uses. A default
// that introduced a new one would change what existing identities verify as.
func TestSignaturePolicyFor_DefaultsToWhatChainsAlreadyUse(t *testing.T) {
	p := SignaturePolicyFor("mainnet")
	assert.Equal(t, DefaultSignaturePolicy, p)
	assert.Equal(t, "secp256k1", p.Mint)
	assert.Equal(t, []string{"secp256k1"}, p.Accept)
}

// A fork is a chain in the tree, and its parent's policy is the floor: a fork
// that silently fell back to the default would undo its parent's move to a
// stronger suite just by being created.
func TestSignaturePolicyFor_AForkInheritsItsParent(t *testing.T) {
	hybrid := SignaturePolicy{Mint: "secp256k1+ml-dsa-44", Accept: []string{"secp256k1", "secp256k1+ml-dsa-44"}}
	EmbeddedSignaturePolicy["pqchain"] = hybrid
	t.Cleanup(func() { delete(EmbeddedSignaturePolicy, "pqchain") })

	assert.Equal(t, hybrid, SignaturePolicyFor("pqchain-fork-7", "pqchain"))
}

// A fork may state its own, and then it is not asking its parent.
func TestSignaturePolicyFor_AForkMayStateItsOwn(t *testing.T) {
	own := SignaturePolicy{Mint: "ml-dsa-44", Accept: []string{"ml-dsa-44"}}
	EmbeddedSignaturePolicy["pqchain"] = SignaturePolicy{Mint: "secp256k1", Accept: []string{"secp256k1"}}
	EmbeddedSignaturePolicy["pqchain-fork-7"] = own
	t.Cleanup(func() {
		delete(EmbeddedSignaturePolicy, "pqchain")
		delete(EmbeddedSignaturePolicy, "pqchain-fork-7")
	})

	assert.Equal(t, own, SignaturePolicyFor("pqchain-fork-7", "pqchain"))
}

// A node has to verify what it signs, so minting outside the accepted set is
// a configuration that could never work.
func TestSignaturePolicy_MintMustBeAccepted(t *testing.T) {
	err := SignaturePolicy{Mint: "ml-dsa-44", Accept: []string{"secp256k1"}}.Validate()
	require.ErrorContains(t, err, "ml-dsa-44")

	require.NoError(t, SignaturePolicy{Mint: "ml-dsa-44", Accept: []string{"secp256k1", "ml-dsa-44"}}.Validate())
}

func TestSignaturePolicy_RefusesAnEmptyPolicy(t *testing.T) {
	require.Error(t, SignaturePolicy{}.Validate())
	require.Error(t, SignaturePolicy{Mint: "secp256k1"}.Validate())
}

// The mint suite comes first and is accepted by writing it, so the flag
// cannot express a policy a node could not verify what it signs under.
func TestParseSignaturePolicy_MintFirstThenWhatElseIsAccepted(t *testing.T) {
	p, err := ParseSignaturePolicy("secp256k1+ml-dsa-44,secp256k1")
	require.NoError(t, err)
	assert.Equal(t, "secp256k1+ml-dsa-44", p.Mint)
	assert.Equal(t, []string{"secp256k1+ml-dsa-44", "secp256k1"}, p.Accept)
}

func TestParseSignaturePolicy_OneSuiteAcceptsOnlyItself(t *testing.T) {
	p, err := ParseSignaturePolicy(" secp256k1 ")
	require.NoError(t, err)
	assert.Equal(t, SignaturePolicy{Mint: "secp256k1", Accept: []string{"secp256k1"}}, p)
}

func TestParseSignaturePolicy_RefusesAnEmptySpec(t *testing.T) {
	_, err := ParseSignaturePolicy(" , ")
	require.ErrorContains(t, err, "names no suite")
}

// The override wins over the chain's policy, which is what lets a fork or a
// test swarm run a suite its parent has not adopted.
func TestResolveSignaturePolicy_OverrideWins(t *testing.T) {
	EmbeddedSignaturePolicy["pqchain"] = SignaturePolicy{Mint: "secp256k1", Accept: []string{"secp256k1"}}
	t.Cleanup(func() { delete(EmbeddedSignaturePolicy, "pqchain") })

	p, err := ResolveSignaturePolicy("pqchain", "ml-dsa-44")
	require.NoError(t, err)
	assert.Equal(t, "ml-dsa-44", p.Mint)
}

func TestResolveSignaturePolicy_FallsBackThroughAncestry(t *testing.T) {
	EmbeddedSignaturePolicy["pqchain"] = SignaturePolicy{Mint: "ml-dsa-44", Accept: []string{"ml-dsa-44"}}
	t.Cleanup(func() { delete(EmbeddedSignaturePolicy, "pqchain") })

	p, err := ResolveSignaturePolicy("pqchain-fork-7", "", "pqchain")
	require.NoError(t, err)
	assert.Equal(t, "ml-dsa-44", p.Mint)
}
