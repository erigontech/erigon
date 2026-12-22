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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// Vectors are computed by an SSZ reference written in Python from the Izar spec containers.
const (
	pqIndexedAttestationSSZ  = "0x8400000009000000000000000000000000000000101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f0100000000000000303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f0200000000000000505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f030000000000000011000000000000009001000000000000"
	pqIndexedAttestationRoot = "0xf37002eda47968c0e7ddd2499ae9002d48e9d30ecfe9274da8ae3af3dad1b35f"
	pqAttesterSlashingSSZ    = "0x08000000a40000008400000009000000000000000000000000000000101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f0100000000000000303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f0200000000000000505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f0300000000000000110000000000000090010000000000008400000009000000000000000000000000000000101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f0100000000000000303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f0200000000000000505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f0500000000000000"
	pqAttesterSlashingRoot   = "0xa6ea7330ff80ef90be68b7d6bc71c35b21e86928c67b355af217d05a05a013bf"
)

func TestIndexedAttestationPQSSZ(t *testing.T) {
	enc := hexutil.MustDecode(pqIndexedAttestationSSZ)
	ia := NewIndexedAttestation(clparams.IzarVersion)
	require.NoError(t, ia.DecodeSSZStrict(enc, int(clparams.IzarVersion)))
	require.Equal(t, []uint64{3, 17, 400}, []uint64{ia.AttestingIndices.Get(0), ia.AttestingIndices.Get(1), ia.AttestingIndices.Get(2)})
	require.Equal(t, len(enc), ia.EncodingSizeSSZ())

	out, err := ia.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)

	root, err := ia.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(pqIndexedAttestationRoot), common.Hash(root))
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
