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

package types

import (
	"encoding/hex"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
)

// Vectors produced by the reference frame_tx_hashes.py (see frame_ssz_spec.md).
func hx(c sszChunk) string { return hex.EncodeToString(c[:]) }

func repByte(b byte) common.Address {
	var a common.Address
	for i := range a {
		a[i] = b
	}
	return a
}

func TestFrameSSZPrimitives(t *testing.T) {
	require.Equal(t, "b807065bb97bd85bd7504893cafb57bd8dfce2611d64587d37336189db6b4c30a20f8cfe7dc97d2a",
		hx(hashNodes(leafBytes(bytesRepeat(0x01, 40)), leafBytes(bytesRepeat(0x02, 40)))))
	require.Equal(t, "dda2720dd4bdf20eb3c9ac56569bcb8f6974acb1fb69505d936cb2137cec79f30fbd57a8705e0336",
		hx(hashNodes(leafBytes([]byte{0xaa}), sszChunk{})))
	require.Equal(t, "4587a785a47008631b319ab26539a3ca7d74e4c946f7f7b5a4f21254d60ec2412c4bc29566dae0c2",
		hx(compatibleUnionRoot(leafBytes(bytesRepeat(0x07, 40)), 0x01)))
	require.Equal(t, "42d307e513b07f7f6a0a15e0171d886a4020156192a766efb54a7bf02bd8975cab2be6692f2e04be",
		hx(progressiveContainerRoot([]sszChunk{leafUint64(21000), leafUint64(0)})))
	require.Equal(t, "e23705e003f45d695b63c3e87ab8fdc8226b493e61c42df923cc0f03b553aaafeb3e73f6eebbc399",
		hx(progressiveListRoot(nil)))
	require.Equal(t, "36bf1f3abc51ee1211698f8184b3c7fdd0a972dce61965fc28a1527cb32c96465a549973a381ef4f",
		hx(progressiveByteListRoot([]byte("abc"))))
}

func bytesRepeat(b byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}
	return out
}

func TestFrameSSZSigningHash(t *testing.T) {
	t1 := repByte(0x22)
	tx1 := &FrameTransaction{
		ChainID:       *uint256.NewInt(1),
		Nonce:         5,
		SenderAddress: repByte(0x11),
		Frames: []Frame{{
			Mode: 0, Flags: 3, Target: &t1,
			Limits: mdgas.MdGas{Execution: 21000, State: 0},
			Value:  *uint256.NewInt(1000),
		}},
		Fees: FrameFees{MaxFee: *uint256.NewInt(2000000000), TipCap: *uint256.NewInt(1000000000)},
	}
	require.Equal(t, "92e58d6f48526b26e8b7950f80fea38e0a4e75632015883b5ae4f8c044019d4b4499a06acfff9ce9", hx(frameRoot(&tx1.Frames[0], tx1.SenderAddress)))
	require.Equal(t, "899ca2e7ce68fb8c8851de4362d084f9630fb6c42f195bce5c8a889086cf1c36bb416609540e740b", hx(tx1.sszPayloadRoot()))
	require.Equal(t, "1fd007009e607b6b1a9013dad4db4c117c92645b4479f1a1d5dfc130f8e71f06", tx1.sszSigningHash().Hex()[2:])

	pdata := append([]byte{64, 32}, bytesRepeat(0x01, 64)...)
	pdata = append(pdata, bytesRepeat(0x02, 32)...)
	pdata = append(pdata, bytesRepeat(0x03, 100)...)
	t2 := repByte(0x33)
	tx2 := &FrameTransaction{
		ChainID:       *uint256.NewInt(1),
		SenderAddress: repByte(0xaa),
		Frames: []Frame{{
			Mode: FrameProof, Flags: 0, Target: &t2,
			Limits: mdgas.MdGas{Execution: 50000}, Data: pdata,
		}},
		Fees: FrameFees{MaxFee: *uint256.NewInt(1), TipCap: *uint256.NewInt(1)},
	}
	require.Equal(t, 98, frameClaimLength(pdata))
	require.Equal(t, "7f2b2ce0691d30d544abb9a151fc96ef75e107006a0f6a477e460a18ce31d4f227a3c72cde9a17ce", hx(frameRoot(&tx2.Frames[0], tx2.SenderAddress)))
	require.Equal(t, "86de04c655fc665004b9f67398f0e1181b12807d473771dc44e7f6f20056e59e", tx2.sszSigningHash().Hex()[2:])
}
