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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// Vectors are computed by an SSZ reference written in Python from the PQ spec containers.
const (
	pqIndexedAttestationSSZ   = "0x8800000009000000000000000000000000000000101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f0100000000000000303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f0200000000000000505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6fa0000000030000000000000011000000000000009001000000000000707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f9091929394"
	pqIndexedAttestationRoot  = "0xec26505d614e46b5e3d2e4b1428fba5553630ca59f104f3c3e4466277f56db82"
	pqAttesterSlashingSSZ     = "0x08000000cd0000008800000009000000000000000000000000000000101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f0100000000000000303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f0200000000000000505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6fa0000000030000000000000011000000000000009001000000000000707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f90919293948800000009000000000000000000000000000000101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f0100000000000000303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f0200000000000000505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f900000000500000000000000"
	pqAttesterSlashingRoot    = "0x4a82e82e472982ae6fc32da2a7ee0c30320bf034fd0837828b91a3cb60caef27"
	pqIndexedAttestationProof = 37
)

func TestIndexedAttestationPQSSZ(t *testing.T) {
	enc := hexutil.MustDecode(pqIndexedAttestationSSZ)
	ia := NewIndexedAttestation(clparams.IzarVersion)
	require.NoError(t, ia.DecodeSSZStrict(enc, int(clparams.IzarVersion)))
	require.Equal(t, []uint64{3, 17, 400}, []uint64{ia.AttestingIndices.Get(0), ia.AttestingIndices.Get(1), ia.AttestingIndices.Get(2)})
	require.Equal(t, pqIndexedAttestationProof, ia.Proof.Len())
	require.Equal(t, len(enc), ia.EncodingSizeSSZ())

	out, err := ia.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)

	root, err := ia.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(pqIndexedAttestationRoot), common.Hash(root))
}

func TestIndexedAttestationPQRejectsOversizedProof(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxStarkProofSize = pqIndexedAttestationProof - 1
	ia := &IndexedAttestation{}
	require.Error(t, ia.DecodeSSZWithConfig(hexutil.MustDecode(pqIndexedAttestationSSZ), int(clparams.IzarVersion), &cfg))
}

func TestIndexedAttestationPQJSONKeepsProof(t *testing.T) {
	ia := &IndexedAttestation{}
	require.NoError(t, ia.UnmarshalJSON([]byte(`{"attesting_indices":["1"],"data":{},"proof":"0x0102"}`)))
	require.Equal(t, []byte{1, 2}, ia.Proof.Bytes())

	ia = NewIndexedAttestation(clparams.IzarVersion)
	tooBig := `{"attesting_indices":[],"data":{},"proof":"0x` + strings.Repeat("00", int(clparams.MainnetBeaconConfig.MaxStarkProofSize)+1) + `"}`
	require.Error(t, ia.UnmarshalJSON([]byte(tooBig)))
}

func TestAttesterSlashingPQSSZ(t *testing.T) {
	enc := hexutil.MustDecode(pqAttesterSlashingSSZ)
	s := &AttesterSlashing{}
	require.NoError(t, s.DecodeSSZStrict(enc, int(clparams.IzarVersion)))
	require.Equal(t, len(enc), s.EncodingSizeSSZ())

	out, err := s.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)

	root, err := s.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(pqAttesterSlashingRoot), common.Hash(root))
}
