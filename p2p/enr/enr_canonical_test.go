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

package enr_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

// signedRecordWithValue returns a v4-signed record that holds value, unchanged, under the key "zz".
func signedRecordWithValue(t *testing.T, value rlp.RawValue) []byte {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	var r enr.Record
	r.Set(enr.IPv4{1, 2, 3, 4})
	r.Set(enr.UDP(30303))
	r.Set(enr.WithEntry("zz", value))
	require.NoError(t, enode.SignV4(&r, key))
	blob, err := rlp.EncodeToBytes(&r)
	require.NoError(t, err)
	return blob
}

// TestDecodeNonCanonicalValue checks that a record whose value is not canonical RLP is rejected.
func TestDecodeNonCanonicalValue(t *testing.T) {
	for name, value := range map[string]rlp.RawValue{
		// The byte 0x05 written as a 1-byte string; its canonical encoding is 05.
		"single byte as string": {0x81, 0x05},
		// A list whose payload announces a long list with missing length bytes.
		"list with malformed payload": {0xc3, 0xff, 0xff, 0xff},
		// A list holding a non-canonical item.
		"list with non-canonical item": {0xc2, 0x81, 0x05},
	} {
		t.Run(name, func(t *testing.T) {
			blob := signedRecordWithValue(t, value)
			var r enr.Record
			require.ErrorContains(t, rlp.DecodeBytes(blob, &r), `record value of key "zz"`)
		})
	}
}

// TestDecodeUnknownCanonicalValue checks that a canonical value under an unknown key still decodes and verifies.
func TestDecodeUnknownCanonicalValue(t *testing.T) {
	value := rlp.RawValue{0xc4, 0x05, 0x82, 0x01, 0x02}
	blob := signedRecordWithValue(t, value)
	var r enr.Record
	require.NoError(t, rlp.DecodeBytes(blob, &r))
	_, err := enode.New(enode.ValidSchemes, &r)
	require.NoError(t, err)
	var got rlp.RawValue
	require.NoError(t, r.Load(enr.WithEntry("zz", &got)))
	require.Equal(t, value, got)
}
