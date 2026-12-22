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
// The encodings hold a 2,264-byte signature, so the tests build them and pin their sha256.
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
	require.NoError(t, obj.DecodeSSZ(enc, int(clparams.IzarVersion)))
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
	built.SetVersion(clparams.IzarVersion)
	_, err := built.HashSSZ()
	require.NoError(t, err)
}

func TestSignedAggregateAndProofPQSSZ(t *testing.T) {
	enc := binary.LittleEndian.AppendUint32(nil, 4+clparams.XMSSSignatureSize)
	enc = append(append(enc, pqFill(clparams.XMSSSignatureSize, 0x90)...), pqAggregateAndProofSSZ()...)
	s := &SignedAggregateAndProof{}
	checkPQSSZ(t, s, enc,
		"bb0ab7678b4642848f6cb2dc8da11fb96603e8e93575b7b87edd058850820832",
		"0x79f41402b9c80e30f05489af44eff4cd73060ade46104da8bdf3660dc1d606e3")
	require.Equal(t, uint64(77), s.Message.AggregatorIndex)
}

func TestPayloadAttestationMessagePQSSZ(t *testing.T) {
	enc := binary.LittleEndian.AppendUint64(nil, 42)
	enc = binary.LittleEndian.AppendUint64(append(enc, pqFill(32, 0xA0)...), 11)
	enc = append(append(enc, 1, 0), pqFill(clparams.XMSSSignatureSize, 0x90)...)
	p := &PayloadAttestationMessage{}
	checkPQSSZ(t, p, enc,
		"be088ef33ce411632c80d934e7a8354a47dd233a16b364c19e0b810eea80a512",
		"0x0c8b215144a956c6c5379a04246bbf93488ac7b6894623950eeff5046dd63ff1")
	require.Equal(t, uint64(42), p.ValidatorIndex)
	require.True(t, p.Data.PayloadPresent)
	require.NoError(t, p.Clone().(*PayloadAttestationMessage).DecodeSSZStrict(enc, int(clparams.IzarVersion)))
}

func TestSignedProposerPreferencesPQSSZ(t *testing.T) {
	enc := binary.LittleEndian.AppendUint64(pqFill(32, 0xB0), 100)
	enc = binary.LittleEndian.AppendUint64(enc, 7)
	enc = binary.LittleEndian.AppendUint64(append(enc, pqFill(20, 0xC0)...), 60_000_000)
	enc = append(enc, pqFill(clparams.XMSSSignatureSize, 0x90)...)
	s := &SignedProposerPreferences{}
	checkPQSSZ(t, s, enc,
		"65792a485aea17ac7b169de43fadaf1a703bc5e5e5f9ccd6f0ee342aaa717d02",
		"0x6c84272386fb5555ae36613262df9ecdd816d41aa69b9f91bc777cc5f6775eeb")
	require.Equal(t, uint64(7), s.Message.ValidatorIndex)
	require.Equal(t, pqFill(clparams.XMSSSignatureSize, 0x90), s.XMSSSignature)

	clone := s.Clone().(*SignedProposerPreferences)
	out, err := clone.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)
	require.NoError(t, clone.DecodeSSZStrict(enc, int(clparams.IzarVersion)))
}
