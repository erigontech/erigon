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
)

func pqFill(n int, start byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = start + byte(i)
	}
	return b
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
