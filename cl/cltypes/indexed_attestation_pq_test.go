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

package cltypes

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// Vectors are computed by an independent Python SSZ reference from the Izar spec containers.
const (
	pqAttestationDataHex          = "0x09000000000000000000000000000000101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f0100000000000000303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f0200000000000000505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f"
	pqIndexedAttestationSSZSHA256 = "0x21bf13de4acee03e496bc478f5aedee9952a4c8039a5f0c40fe1fc55754aa5ea"
	pqIndexedAttestationRoot      = "0xf7bd7d2614a27e576b7a0dc52fc715315b07deb0daca747b6860c2903b211439"
	pqAttesterSlashingSSZSHA256   = "0x4ca10df0ae515af93125eec47fa2716f1b86c2e52e8320070c965d04b220264c"
	pqAttesterSlashingRoot        = "0x9b62b0080dac259cbe2ba7ff83c6341b848b7ac9144061aaa4dcf188184dbd64"
)

func pqIndexedAttestationBytes(indices []uint64, sigStarts []byte) []byte {
	data := hexutil.MustDecode(pqAttestationDataHex)
	var idxBytes []byte
	for _, idx := range indices {
		idxBytes = binary.LittleEndian.AppendUint64(idxBytes, idx)
	}
	idxOffset := uint32(4 + len(data) + 4)
	sigOffset := idxOffset + uint32(len(idxBytes))
	enc := binary.LittleEndian.AppendUint32(nil, idxOffset)
	enc = append(enc, data...)
	enc = binary.LittleEndian.AppendUint32(enc, sigOffset)
	enc = append(enc, idxBytes...)
	for _, start := range sigStarts {
		enc = append(enc, pqFill(clparams.XMSSSignatureSize, start)...)
	}
	return enc
}

func pqAttesterSlashingBytes() []byte {
	ia1 := pqIndexedAttestationBytes([]uint64{3, 17, 400}, []byte{0x31, 0x32, 0x33})
	ia2 := pqIndexedAttestationBytes([]uint64{5}, []byte{0x51})
	enc := binary.LittleEndian.AppendUint32(nil, 8)
	enc = binary.LittleEndian.AppendUint32(enc, uint32(8+len(ia1)))
	enc = append(enc, ia1...)
	return append(enc, ia2...)
}

func TestIndexedAttestationPQSSZ(t *testing.T) {
	enc := pqIndexedAttestationBytes([]uint64{3, 17, 400}, []byte{0x31, 0x32, 0x33})
	require.Len(t, enc, 6952)
	sum := sha256.Sum256(enc)
	require.Equal(t, pqIndexedAttestationSSZSHA256, hexutil.Encode(sum[:]))

	ia := NewIndexedAttestation(clparams.IzarVersion)
	require.NoError(t, ia.DecodeSSZStrict(enc, int(clparams.IzarVersion)))
	require.Equal(t, []uint64{3, 17, 400}, []uint64{ia.AttestingIndices.Get(0), ia.AttestingIndices.Get(1), ia.AttestingIndices.Get(2)})
	require.Equal(t, 3, ia.XMSSSignatures.Len())
	require.Equal(t, len(enc), ia.EncodingSizeSSZ())

	out, err := ia.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)

	root, err := ia.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(pqIndexedAttestationRoot), common.Hash(root))

	jsonBytes, err := json.Marshal(ia)
	require.NoError(t, err)
	decoded := NewIndexedAttestation(clparams.IzarVersion)
	require.NoError(t, json.Unmarshal(jsonBytes, decoded))
	decodedRoot, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.Hash(root), common.Hash(decodedRoot))
}

func TestAttesterSlashingPQSSZ(t *testing.T) {
	enc := pqAttesterSlashingBytes()
	require.Len(t, enc, 9368)
	sum := sha256.Sum256(enc)
	require.Equal(t, pqAttesterSlashingSSZSHA256, hexutil.Encode(sum[:]))

	s := &AttesterSlashing{}
	require.NoError(t, s.DecodeSSZStrict(enc, int(clparams.IzarVersion)))
	require.Equal(t, len(enc), s.EncodingSizeSSZ())
	require.Equal(t, 3, s.Attestation_1.XMSSSignatures.Len())
	require.Equal(t, 1, s.Attestation_2.XMSSSignatures.Len())

	out, err := s.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)

	root, err := s.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(pqAttesterSlashingRoot), common.Hash(root))
}
