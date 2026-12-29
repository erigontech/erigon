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
// It signs the record by hand, because SignV4 refuses a value that is not canonical RLP.
func signedRecordWithValue(t *testing.T, value rlp.RawValue) []byte {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	var r enr.Record
	r.Set(enr.ID("v4"))
	r.Set(enr.IPv4{1, 2, 3, 4})
	r.Set(enode.Secp256k1(key.PublicKey))
	r.Set(enr.UDP(30303))
	// "zz" sorts last, so its value is the last element of the content list.
	r.Set(enr.WithEntry("zz", uint(0)))
	content := r.AppendElements(nil)
	content[len(content)-1] = value
	contentBlob, err := rlp.EncodeToBytes(content)
	require.NoError(t, err)
	sig, err := crypto.Sign(crypto.Keccak256(contentBlob), key)
	require.NoError(t, err)
	// Drop the recovery id, as SignV4 does.
	blob, err := rlp.EncodeToBytes(append([]any{sig[:len(sig)-1]}, content...))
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

// TestSignNonCanonicalValue checks that a record whose value is not canonical RLP cannot be signed.
func TestSignNonCanonicalValue(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	for name, value := range map[string]rlp.RawValue{
		"non-canonical size": {0x81, 0x05},
		"two items":          {0x01, 0x02},
		"empty":              {},
	} {
		t.Run(name, func(t *testing.T) {
			var r enr.Record
			r.Set(enr.WithEntry("zz", value))
			require.ErrorContains(t, enode.SignV4(&r, key), `record value of key "zz"`)
			_, err := rlp.EncodeToBytes(&r)
			require.Error(t, err)
		})
	}
}
