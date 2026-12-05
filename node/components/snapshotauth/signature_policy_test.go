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

package snapshotauth

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// mldsaRoot mints a chain identity whose authority keys are post-quantum.
func mldsaRoot(t *testing.T) (*scid.Genesis, scid.Signer) {
	t.Helper()
	seed := bytes.Repeat([]byte{7}, scid.MinSeedLen)
	cur, err := scid.AuthoritySignerAt(seed, 0, scid.MLDSA44)
	require.NoError(t, err)
	next, err := scid.AuthoritySignerAt(seed, 1, scid.MLDSA44)
	require.NoError(t, err)
	g, err := scid.NewChainGenesis(scid.GenesisParams{
		Chain:         scid.ChainRef{Name: "pqchain", GenesisHash: common.HexToHash("0x9000")},
		UpdateKeys:    [][]byte{cur.PublicKey()},
		NextKeyHashes: [][]byte{scid.KeyHash(next.PublicKey())},
		Time:          time.Unix(1700000000, 0).UTC(),
	})
	require.NoError(t, err)
	return g, cur
}

// A chain that has not adopted a suite must not verify an identity built from
// it. Otherwise minting stronger keys buys nothing: an attacker presents an
// identity in whichever suite the binary happens to know.
func TestSignaturePolicy_AnUnadoptedSuiteVerifiesNothing(t *testing.T) {
	root, signer := mldsaRoot(t)
	at := time.Unix(1700000000, 0).Add(time.Hour)

	grant, err := MintSelfAuthority(t.Context(), root.DID, signer, CommandAdvertise, at.Add(time.Hour))
	require.NoError(t, err)

	// Adopted: the chain accepts the suite its identity is built from.
	scid.AcceptOnly(scid.MLDSA44)
	t.Cleanup(func() { scid.AcceptOnly() })
	_, err = AcceptBundle([][]byte{grant}, []string{root.DID}, root.DID,
		CommandAdvertise, at, logsOf(root), nil)
	require.NoError(t, err, "a chain that adopted ml-dsa-44 verifies an ml-dsa-44 identity")

	// Not adopted: the same bundle, the same binary, and nothing verifies.
	scid.AcceptOnly(scid.Secp256k1)
	_, err = AcceptBundle([][]byte{grant}, []string{root.DID}, root.DID,
		CommandAdvertise, at, logsOf(root), nil)
	require.Error(t, err, "a chain that accepts only secp256k1 must refuse an ml-dsa-44 identity")
}
