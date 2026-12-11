// Copyright 2026 The go-ethereum Authors
// (original work)
// Copyright 2026 The Erigon Authors
// (modifications)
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

package leansphincs

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// The test vectors come from ethereum/lean-sphincs at commit 164608f, whose
// scheme is unchanged at e03316d: python_vectors.json are the test_python_*
// cases of evm/test/LeanSphincs.t.sol, and python_known_answer.json is
// evm/sphincs.py's key of the zero seed with the standard profile signing the
// message 0x00..0x23.

func loadJSON(t testing.TB, file string, v any) {
	t.Helper()
	data, err := os.ReadFile("testdata/" + file)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, v))
}

func unhex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

func knownAnswer(t testing.TB) (pub, msg, sig []byte) {
	var kat struct{ Pk, Msg, Sig string }
	loadJSON(t, "python_known_answer.json", &kat)
	return unhex(t, kat.Pk), unhex(t, kat.Msg), unhex(t, kat.Sig)
}

func TestPythonVectors(t *testing.T) {
	var vectors []struct {
		Name, Pub, Msg, Sig string
		Valid               bool
	}
	loadJSON(t, "python_vectors.json", &vectors)
	for _, v := range vectors {
		require.Equal(t, v.Valid, Verify(unhex(t, v.Pub), unhex(t, v.Msg), unhex(t, v.Sig)), v.Name)
	}
}

func TestKnownAnswer(t *testing.T) {
	pub, msg, sig := knownAnswer(t)
	require.True(t, Verify(pub, msg, sig))
	for _, offset := range []int{0, n, n + forsSigSize, len(sig) - 1} {
		changed := bytes.Clone(sig)
		changed[offset] ^= 1
		require.False(t, Verify(pub, msg, changed), "signature byte %d", offset)
	}
	for name, in := range map[string][3][]byte{
		"short key":       {pub[1:], msg, sig},
		"long message":    {pub, append(bytes.Clone(msg), 0), sig},
		"short signature": {pub, msg, sig[1:]},
		"long signature":  {pub, msg, append(bytes.Clone(sig), 0)},
	} {
		require.False(t, Verify(in[0], in[1], in[2]), name)
	}
	require.LessOrEqual(t, testing.AllocsPerRun(10, func() { Verify(pub, msg, sig) }), 1.0)
}

func BenchmarkVerify(b *testing.B) {
	pub, msg, sig := knownAnswer(b)
	for b.Loop() {
		Verify(pub, msg, sig)
	}
}
