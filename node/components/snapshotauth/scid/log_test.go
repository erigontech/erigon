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
	"crypto/ecdsa"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

func keyPair(t *testing.T) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	k, err := crypto.GenerateKey()
	require.NoError(t, err)
	return k, crypto.CompressPubkey(&k.PublicKey)
}

// genesisSignedBy builds a one-entry log whose authority is `now` and whose
// only permitted successor is `next`.
func genesisSignedBy(t *testing.T, nowPub, nextPub []byte) *Genesis {
	t.Helper()
	g, err := NewChainGenesis(GenesisParams{
		Chain:         ChainRef{Name: "hoodi", GenesisHash: common.HexToHash("0xbbe3")},
		UpdateKeys:    [][]byte{nowPub},
		NextKeyHashes: [][]byte{KeyHash(nextPub)},
		Time:          time.Unix(1764500000, 0).UTC(),
	})
	require.NoError(t, err)
	return g
}

func TestLog_GenesisAloneIsAValidLog(t *testing.T) {
	_, pub := keyPair(t)
	_, nextPub := keyPair(t)
	g := genesisSignedBy(t, pub, nextPub)

	state, err := VerifyLog([]map[string]any{g.Doc})
	require.NoError(t, err)
	require.Equal(t, g.SCID, state.SCID)
	require.Equal(t, [][]byte{pub}, state.Authorities)
}

// A rotation must not move the identity. That is the whole reason the log
// exists: the SCID is what everything downstream was issued against.
func TestLog_RotationKeepsTheIdentityAndMovesTheAuthority(t *testing.T) {
	_, pub := keyPair(t)
	nextKey, nextPub := keyPair(t)
	_, thirdPub := keyPair(t)
	g := genesisSignedBy(t, pub, nextPub)

	rotated, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys:    [][]byte{nextPub},
		NextKeyHashes: [][]byte{KeyHash(thirdPub)},
		Time:          time.Unix(1764600000, 0).UTC(),
	}, LocalSigner(nextKey))
	require.NoError(t, err)

	state, err := VerifyLog([]map[string]any{g.Doc, rotated})
	require.NoError(t, err)
	require.Equal(t, g.SCID, state.SCID, "a rotation is not a new identity")
	require.Equal(t, [][]byte{nextPub}, state.Authorities)
}

// Pre-rotation is the only thing standing between a stolen update key and the
// log, because nothing gates our writes.
func TestLog_AnEntryNamingAKeyThatWasNotPreCommittedIsRefused(t *testing.T) {
	_, pub := keyPair(t)
	_, nextPub := keyPair(t)
	thiefKey, thiefPub := keyPair(t)
	g := genesisSignedBy(t, pub, nextPub)

	forged, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys:    [][]byte{thiefPub},
		NextKeyHashes: [][]byte{KeyHash(thiefPub)},
		Time:          time.Unix(1764600000, 0).UTC(),
	}, LocalSigner(thiefKey))
	require.NoError(t, err, "minting it is possible; accepting it must not be")

	_, err = VerifyLog([]map[string]any{g.Doc, forged})
	require.Error(t, err)
}

func TestLog_AnEntrySignedByTheWrongKeyIsRefused(t *testing.T) {
	_, pub := keyPair(t)
	_, nextPub := keyPair(t)
	otherKey, _ := keyPair(t)
	g := genesisSignedBy(t, pub, nextPub)

	entry, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys:    [][]byte{nextPub},
		NextKeyHashes: [][]byte{KeyHash(nextPub)},
		Time:          time.Unix(1764600000, 0).UTC(),
	}, LocalSigner(otherKey))
	require.NoError(t, err)

	_, err = VerifyLog([]map[string]any{g.Doc, entry})
	require.Error(t, err)
}

func TestLog_ATamperedEntryIsRefused(t *testing.T) {
	_, pub := keyPair(t)
	nextKey, nextPub := keyPair(t)
	g := genesisSignedBy(t, pub, nextPub)

	entry, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys:    [][]byte{nextPub},
		NextKeyHashes: [][]byte{KeyHash(nextPub)},
		Time:          time.Unix(1764600000, 0).UTC(),
	}, LocalSigner(nextKey))
	require.NoError(t, err)
	entry["versionTime"] = "2026-12-25T00:00:00Z"

	_, err = VerifyLog([]map[string]any{g.Doc, entry})
	require.Error(t, err)
}

// Dropping an entry must not yield a shorter log that still verifies, or a
// withholding distributor could roll an identity back to a revoked key.
func TestLog_DroppingAnEntryBreaksTheChain(t *testing.T) {
	_, pub := keyPair(t)
	k2, pub2 := keyPair(t)
	k3, pub3 := keyPair(t)
	_, pub4 := keyPair(t)
	g := genesisSignedBy(t, pub, pub2)

	second, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys: [][]byte{pub2}, NextKeyHashes: [][]byte{KeyHash(pub3)},
		Time: time.Unix(1764600000, 0).UTC(),
	}, LocalSigner(k2))
	require.NoError(t, err)
	third, err := AppendEntry(t.Context(), second, EntryParams{
		UpdateKeys: [][]byte{pub3}, NextKeyHashes: [][]byte{KeyHash(pub4)},
		Time: time.Unix(1764700000, 0).UTC(),
	}, LocalSigner(k3))
	require.NoError(t, err)

	_, err = VerifyLog([]map[string]any{g.Doc, third})
	require.Error(t, err)
}

// Resolution time is split by what is being asked: present-facing authority at
// HEAD, past-facing claims at issuance.
func TestLog_AuthoritiesAreAnsweredAtTheTimeAsked(t *testing.T) {
	_, pub := keyPair(t)
	nextKey, nextPub := keyPair(t)
	_, thirdPub := keyPair(t)
	g := genesisSignedBy(t, pub, nextPub)

	rotated, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys: [][]byte{nextPub}, NextKeyHashes: [][]byte{KeyHash(thirdPub)},
		Time: time.Unix(1764600000, 0).UTC(),
	}, LocalSigner(nextKey))
	require.NoError(t, err)

	state, err := VerifyLog([]map[string]any{g.Doc, rotated})
	require.NoError(t, err)

	require.Equal(t, [][]byte{pub}, state.AuthoritiesAt(time.Unix(1764550000, 0)),
		"a token issued before the rotation is still judged by the key that signed it")
	require.Equal(t, [][]byte{nextPub}, state.AuthoritiesAt(time.Unix(1764650000, 0)))
}
