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
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// Vectors are computed by an SSZ reference written in Python from the PQ spec containers.
const (
	builderPQSSZ  = "0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20212223242526272803b0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c30080b2e60e0000000500000000000000ffffffffffffffff"
	builderPQRoot = "0x05c41f0402d434359e401b2d2b5475ef89fe202b6dffb066f21f4a0eb5f39493"
)

func TestBuilderPQSSZ(t *testing.T) {
	enc := hexutil.MustDecode(builderPQSSZ)
	require.Len(t, enc, BuilderEncodingSize(clparams.IzarVersion))

	b := &Builder{}
	require.NoError(t, b.DecodeSSZ(enc, int(clparams.IzarVersion)))
	require.Equal(t, common.Bytes48(append(make([]byte, 8), enc[:40]...)), b.Pubkey)
	require.Equal(t, uint8(3), b.Version)
	require.Equal(t, uint64(5), b.DepositEpoch)
	require.Equal(t, len(enc), b.EncodingSizeSSZ())

	out, err := b.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)

	root, err := b.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(builderPQRoot), common.Hash(root))
}

func TestBuilderPQList(t *testing.T) {
	enc := hexutil.MustDecode(builderPQSSZ)
	list := solid.NewStaticListSSZ[*Builder](16, BuilderEncodingSize(clparams.IzarVersion))
	require.NoError(t, list.DecodeSSZ(append(append([]byte{}, enc...), enc...), int(clparams.IzarVersion)))
	require.Equal(t, 2, list.Len())
	out, err := list.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, append(append([]byte{}, enc...), enc...), out)
}
