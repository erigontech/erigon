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

	"github.com/erigontech/erigon/common/crypto"
)

func twoEntryLog(t *testing.T) []map[string]any {
	t.Helper()
	seed := seed32(0x5a)
	gen0, err := AuthorityKeyAt(seed, 0)
	require.NoError(t, err)
	gen1, err := AuthorityKeyAt(seed, 1)
	require.NoError(t, err)
	gen2, err := AuthorityKeyAt(seed, 2)
	require.NoError(t, err)

	g, err := NewNodeGenesis(NodeParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&gen0.PublicKey)},
		NextKeyHashes: [][]byte{KeyHash(crypto.CompressPubkey(&gen1.PublicKey))},
		NodeKeys:      [][]byte{bytesOf(33, 0x03)},
		Time:          time.Unix(1764500000, 0).UTC(),
	})
	require.NoError(t, err)

	rotated, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&gen1.PublicKey)},
		NextKeyHashes: [][]byte{KeyHash(crypto.CompressPubkey(&gen2.PublicKey))},
		Time:          time.Unix(1764600000, 0).UTC(),
	}, LocalSigner(gen1))
	require.NoError(t, err)
	return []map[string]any{g.Doc, rotated}
}

// A log is only worth storing if what comes back still verifies — the
// digests are over the document's own rendering.
func TestLogFile_RoundTripStillVerifies(t *testing.T) {
	entries := twoEntryLog(t)
	before, err := VerifyLog(entries)
	require.NoError(t, err)

	raw, err := MarshalLog(entries)
	require.NoError(t, err)
	back, err := ParseLog(raw)
	require.NoError(t, err)

	after, err := VerifyLog(back)
	require.NoError(t, err)
	require.Equal(t, before.SCID, after.SCID)
	require.Equal(t, before.Authorities, after.Authorities)
	require.Equal(t, before.BindingAt(time.Unix(1764600001, 0)), after.BindingAt(time.Unix(1764600001, 0)))
}

func TestLogFile_RefusesBareNumbers(t *testing.T) {
	_, err := ParseLog([]byte(`[{"versionTime":"x","parameters":{"scid":"a","depth":3}}]`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "bare number")
}

func TestLogFile_RefusesSomethingThatIsNotAList(t *testing.T) {
	_, err := ParseLog([]byte(`{"versionId":"a"}`))
	require.Error(t, err)
}

func TestLogFile_RefusesAnEmptyLog(t *testing.T) {
	_, err := ParseLog([]byte(`[]`))
	require.Error(t, err)
}

// Tampering must not read as a fresh identity; it has to be an error the
// caller sees.
func TestLogFile_TamperedEntryIsRefusedByVerify(t *testing.T) {
	entries := twoEntryLog(t)
	raw, err := MarshalLog(entries)
	require.NoError(t, err)
	back, err := ParseLog(raw)
	require.NoError(t, err)

	state := back[1]["state"].(map[string]any)
	network := state["network"].(map[string]any)
	network["nodeKeys"] = []any{"0404040404"}

	_, err = VerifyLog(back)
	require.Error(t, err, "a rewritten binding breaks the entry digest")
}
