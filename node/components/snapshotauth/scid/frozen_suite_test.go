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
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
)

func TestFrozenKey_TakesAPostQuantumKey(t *testing.T) {
	signer, err := AuthoritySignerAt(bytes.Repeat([]byte{4}, MinSeedLen), 0, Hybrid)
	require.NoError(t, err)
	g, err := FrozenKey(signer.PublicKey())
	require.NoError(t, err)
	state, err := VerifyLog([]map[string]any{g.Doc})
	require.NoError(t, err)
	require.Equal(t, g.SCID, state.SCID)
}

func TestFrozenKey_RefusesASuiteTheChainDoesNotAccept(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	AcceptOnly(Hybrid)
	t.Cleanup(func() { AcceptOnly() })

	_, err = FrozenKey(crypto.CompressPubkey(&key.PublicKey))
	require.Error(t, err)
}

func TestVerifyLog_SaysWhenItsSuiteIsNotAccepted(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	g, err := FrozenKey(crypto.CompressPubkey(&key.PublicKey))
	require.NoError(t, err)
	AcceptOnly(Hybrid)
	t.Cleanup(func() { AcceptOnly() })

	_, err = VerifyLog([]map[string]any{g.Doc})
	require.ErrorIs(t, err, ErrSuiteNotAccepted)
}
