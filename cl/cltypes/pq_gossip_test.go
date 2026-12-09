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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// Vectors are computed by an SSZ reference written in Python from the PQ spec containers.
// The encodings hold a 2,404-byte signature, so the tests build them and pin their sha256.
const pqAttestationSSZ = "0x8600000009000000000000000000000000000000101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f0100000000000000303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f0200000000000000505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f08008204"

func pqFill(n int, start byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = start + byte(i)
	}
	return b
}

func pqAggregateAndProofSSZ() []byte {
	att := hexutil.MustDecode(pqAttestationSSZ)
	enc := binary.LittleEndian.AppendUint64(nil, 77)
	enc = binary.LittleEndian.AppendUint32(enc, 16)
	enc = binary.LittleEndian.AppendUint32(enc, uint32(16+len(att)))
	return append(append(enc, att...), pqFill(300, 0x33)...)
}

type pqSSZ interface {
	EncodeSSZ([]byte) ([]byte, error)
	DecodeSSZ([]byte, int) error
	EncodingSizeSSZ() int
	HashSSZ() ([32]byte, error)
}

func checkPQSSZ(t *testing.T, obj pqSSZ, enc []byte, sha, root string) {
	t.Helper()
	require.Equal(t, sha, fmt.Sprintf("%x", sha256.Sum256(enc)))
	require.NoError(t, obj.DecodeSSZ(enc, int(clparams.PQVersion)))
	require.Equal(t, len(enc), obj.EncodingSizeSSZ())
	out, err := obj.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)
	got, err := obj.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(root), common.Hash(got))
}

func TestAggregateAndProofPQSSZ(t *testing.T) {
	a := &AggregateAndProof{}
	checkPQSSZ(t, a, pqAggregateAndProofSSZ(),
		"6c3563305bcc000f596e89783b944dfee4f79c832f6f15ef87e8caa5bcf3e4a5",
		"0xbc1c547f8d394dedea19532d1e74e01375dcb53662bf8552b81f042b25f1a5cb")
	require.Equal(t, uint64(77), a.AggregatorIndex)
	require.Equal(t, []int{3}, a.Aggregate.CommitteeBits.GetOnIndices())
	require.Equal(t, pqFill(300, 0x33), a.Proof.Bytes())

	built := &AggregateAndProof{Aggregate: a.Aggregate}
	built.SetVersion(clparams.PQVersion)
	_, err := built.HashSSZ()
	require.NoError(t, err)
}

func TestSignedAggregateAndProofPQSSZ(t *testing.T) {
	enc := binary.LittleEndian.AppendUint32(nil, 4+clparams.XMSSSignatureSize)
	enc = append(append(enc, pqFill(clparams.XMSSSignatureSize, 0x90)...), pqAggregateAndProofSSZ()...)
	s := &SignedAggregateAndProof{}
	checkPQSSZ(t, s, enc,
		"1b9f8ef77baea2ef37654460ff8bf788c059b5d25624781738e43693769f3c6a",
		"0xcc75db4c8d20fb255f2e4c884de7fef1004afd82272359e99c91c7b0493d0695")
	require.Equal(t, uint64(77), s.Message.AggregatorIndex)
}

func TestPayloadAttestationMessagePQSSZ(t *testing.T) {
	enc := binary.LittleEndian.AppendUint64(nil, 42)
	enc = binary.LittleEndian.AppendUint64(append(enc, pqFill(32, 0xA0)...), 11)
	enc = append(append(enc, 1, 0), pqFill(clparams.XMSSSignatureSize, 0x90)...)
	p := &PayloadAttestationMessage{}
	checkPQSSZ(t, p, enc,
		"1cd6bcf1a14c5f41bc709e2e9958b0e46d76b7b9409b8b8ac7bd47ec115fc75d",
		"0x2fbae76c8467a6db67782c76057151ec6d23fd24649fa09f8e73cec817247544")
	require.Equal(t, uint64(42), p.ValidatorIndex)
	require.True(t, p.Data.PayloadPresent)
	require.NoError(t, p.Clone().(*PayloadAttestationMessage).DecodeSSZStrict(enc, int(clparams.PQVersion)))
}

func TestSignedProposerPreferencesPQSSZ(t *testing.T) {
	enc := binary.LittleEndian.AppendUint64(pqFill(32, 0xB0), 100)
	enc = binary.LittleEndian.AppendUint64(enc, 7)
	enc = binary.LittleEndian.AppendUint64(append(enc, pqFill(20, 0xC0)...), 60_000_000)
	enc = append(enc, pqFill(clparams.XMSSSignatureSize, 0x90)...)
	s := &SignedProposerPreferences{}
	checkPQSSZ(t, s, enc,
		"3e8baf85c75fec41f5dcf2ef323c34b8354d8325f47c7f637cffa422da66f9a0",
		"0x05b75d38f2d439c05df43b0ed1b7295fe032f074f7bc6bb7c2af95c2f84fac86")
	require.Equal(t, uint64(7), s.Message.ValidatorIndex)
	require.Equal(t, pqFill(clparams.XMSSSignatureSize, 0x90), s.XMSSSignature)

	clone := s.Clone().(*SignedProposerPreferences)
	out, err := clone.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)
	require.NoError(t, clone.DecodeSSZStrict(enc, int(clparams.PQVersion)))
}
