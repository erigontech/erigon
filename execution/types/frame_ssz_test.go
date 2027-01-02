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
	"bytes"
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

func TestFrameSSZMarshalRoundTrip(t *testing.T) {
	t1, t2 := repByte(0x22), repByte(0x33)
	// A proof frame's data is a length-prefixed claim followed by its proof.
	proofData := append([]byte{64, 32}, bytesRepeat(0x01, 64)...)
	proofData = append(proofData, bytesRepeat(0x02, 32)...)
	proofData = append(proofData, bytesRepeat(0x03, 100)...)
	original := &FrameTransaction{
		ChainID:       *uint256.NewInt(1),
		Nonce:         5,
		SenderAddress: repByte(0x11),
		Frames: []Frame{
			{Mode: 0, Flags: 3, Target: &t1, Limits: mdgas.MdGas{Execution: 21000, State: 1000}, Value: *uint256.NewInt(1000), Data: []byte{0xde, 0xad, 0xbe, 0xef}},
			{Mode: FrameProof, Flags: 0, Target: &t2, Limits: mdgas.MdGas{Execution: 50000}, Data: proofData},
		},
		Fees:                FrameFees{MaxFee: *uint256.NewInt(2000000000), TipCap: *uint256.NewInt(1000000000)},
		BlobVersionedHashes: []common.Hash{common.HexToHash("0x01aabbcc"), common.HexToHash("0x01ddeeff")},
	}

	enc := original.MarshalSSZ()
	require.Equal(t, byte(FrameTxType), enc[0], "type prefix")
	require.Equal(t, byte(sszUnionSelectorV1), enc[1], "union selector")

	var decoded FrameTransaction
	require.NoError(t, decoded.UnmarshalSSZ(enc))

	require.Equal(t, original.ChainID, decoded.ChainID)
	require.Equal(t, original.Nonce, decoded.Nonce)
	require.Equal(t, original.SenderAddress, decoded.SenderAddress)
	require.Equal(t, original.Fees, decoded.Fees)
	require.Equal(t, original.BlobVersionedHashes, decoded.BlobVersionedHashes)
	require.Len(t, decoded.Frames, len(original.Frames))
	for i := range original.Frames {
		require.Equal(t, original.Frames[i].Mode, decoded.Frames[i].Mode, "frame %d mode", i)
		require.Equal(t, original.Frames[i].Flags, decoded.Frames[i].Flags, "frame %d flags", i)
		require.Equal(t, *original.Frames[i].Target, *decoded.Frames[i].Target, "frame %d target", i)
		require.Equal(t, original.Frames[i].Limits, decoded.Frames[i].Limits, "frame %d limits", i)
		require.Equal(t, original.Frames[i].Value, decoded.Frames[i].Value, "frame %d value", i)
		require.Equal(t, original.Frames[i].Data, decoded.Frames[i].Data, "frame %d data", i)
	}

	// Re-encoding the decoded transaction is byte-identical (canonical).
	require.Equal(t, enc, decoded.MarshalSSZ())
	// Serialization preserves the tree-hash signing identity.
	require.Equal(t, original.sszSigningHash(), decoded.sszSigningHash())
}

func TestFrameSSZMarshalResolvesNilTarget(t *testing.T) {
	sender := repByte(0x11)
	tx := &FrameTransaction{
		ChainID:       *uint256.NewInt(1),
		SenderAddress: sender,
		Frames:        []Frame{{Mode: 0, Flags: 0, Target: nil, Limits: mdgas.MdGas{Execution: 21000}}},
		Fees:          FrameFees{MaxFee: *uint256.NewInt(1), TipCap: *uint256.NewInt(1)},
	}
	var decoded FrameTransaction
	require.NoError(t, decoded.UnmarshalSSZ(tx.MarshalSSZ()))
	// A nil sender target serializes as the resolved (sender) address.
	require.Equal(t, sender, *decoded.Frames[0].Target)
	require.Equal(t, tx.sszSigningHash(), decoded.sszSigningHash())
}

func TestFrameSSZUnmarshalRejectsMalformed(t *testing.T) {
	good := (&FrameTransaction{
		ChainID:       *uint256.NewInt(1),
		SenderAddress: repByte(0x11),
		Frames:        []Frame{{Limits: mdgas.MdGas{Execution: 21000}}},
		Fees:          FrameFees{MaxFee: *uint256.NewInt(1), TipCap: *uint256.NewInt(1)},
	}).MarshalSSZ()
	for _, tc := range []struct {
		name string
		in   []byte
	}{
		{"empty", nil},
		{"wrong type", append([]byte{0x05}, good[1:]...)},
		{"wrong union", append([]byte{FrameTxType, 0x02}, good[2:]...)},
		{"truncated payload", good[:len(good)-5]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tx FrameTransaction
			require.Error(t, tx.UnmarshalSSZ(tc.in))
		})
	}
}

func TestFrameSSZTreeHashToggle(t *testing.T) {
	t1 := repByte(0x22)
	mk := func() *FrameTransaction {
		return &FrameTransaction{
			ChainID: *uint256.NewInt(1), Nonce: 5, SenderAddress: repByte(0x11),
			Frames: []Frame{{Mode: 0, Flags: 3, Target: &t1, Limits: mdgas.MdGas{Execution: 21000}, Value: *uint256.NewInt(1000), Data: []byte{0xaa}}},
			Fees:   FrameFees{MaxFee: *uint256.NewInt(2), TipCap: *uint256.NewInt(1)},
		}
	}
	defer setFrameSSZTreeHash(true) // restore the devnet-2 default
	setFrameSSZTreeHash(false)
	rlpHash := mk().SigHash40()

	setFrameSSZTreeHash(true)
	ssz := mk()
	require.Equal(t, ssz.sszSigHash40(), ssz.SigHash40(), "treehash on: SigHash40 uses the SSZ tree root")
	require.NotEqual(t, rlpHash, ssz.SigHash40(), "SSZ and RLP signature hashes differ")
	setFrameSSZTreeHash(false)
	require.Equal(t, rlpHash, mk().SigHash40(), "treehash off: back to the RLP path")
}

func TestFrameSSZWireToggle(t *testing.T) {
	tx := &FrameTransaction{
		ChainID: *uint256.NewInt(1), Nonce: 7, SenderAddress: repByte(0x11),
		Frames: []Frame{{Limits: mdgas.MdGas{Execution: 21000}, Data: []byte{0xde, 0xad}}},
		Fees:   FrameFees{MaxFee: *uint256.NewInt(2), TipCap: *uint256.NewInt(1)},
	}
	SetFrameSSZWire(true)
	defer SetFrameSSZWire(false)

	var buf bytes.Buffer
	require.NoError(t, tx.MarshalBinary(&buf))
	require.Equal(t, tx.MarshalSSZ(), buf.Bytes(), "wire on: MarshalBinary emits SSZ")
	require.Equal(t, tx.sszSigHash40(), tx.SigHash40(), "wire on implies the SSZ tree hash")

	decoded, err := UnmarshalTransactionFromBinary(buf.Bytes(), false)
	require.NoError(t, err)
	ftx, ok := decoded.(*FrameTransaction)
	require.True(t, ok)
	require.Equal(t, tx.Nonce, ftx.Nonce)
	require.Equal(t, tx.SenderAddress, ftx.SenderAddress)
	require.Equal(t, tx.sszSigningHash(), ftx.sszSigningHash())
}

func mustChunk(s string) sszChunk {
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != bytesPerChunk {
		panic("bad chunk hex")
	}
	var c sszChunk
	copy(c[:], b)
	return c
}

func TestFrameSSZTransactionRoot(t *testing.T) {
	t1 := repByte(0x22)
	// Same fields as tx1 in TestFrameSSZSigningHash, so its payload root is the
	// known vector; with no proof frames the proofs root is the empty
	// progressive-list root (also a known vector). The transaction root is
	// hashNodes of the two, anchoring it to external vectors.
	tx := &FrameTransaction{
		ChainID: *uint256.NewInt(1), Nonce: 5, SenderAddress: repByte(0x11),
		Frames: []Frame{{Mode: 0, Flags: 3, Target: &t1, Limits: mdgas.MdGas{Execution: 21000}, Value: *uint256.NewInt(1000)}},
		Fees:   FrameFees{MaxFee: *uint256.NewInt(2000000000), TipCap: *uint256.NewInt(1000000000)},
	}
	payloadRoot := mustChunk("899ca2e7ce68fb8c8851de4362d084f9630fb6c42f195bce5c8a889086cf1c36bb416609540e740b")
	emptyProofs := mustChunk("e23705e003f45d695b63c3e87ab8fdc8226b493e61c42df923cc0f03b553aaafeb3e73f6eebbc399")
	require.Equal(t, payloadRoot, tx.sszPayloadRoot())
	require.Equal(t, hashNodes(payloadRoot, emptyProofs), tx.sszTransactionRoot())

	tv := tx.sszTxTrieValue()
	require.Equal(t, byte(FrameTxType), tv[0])
	require.Len(t, tv, 1+bytesPerChunk)
	root := tx.sszTransactionRoot()
	require.Equal(t, root[:], tv[1:])
}

func TestFrameSSZEncodeIndexSwitch(t *testing.T) {
	t1 := repByte(0x22)
	tx := &FrameTransaction{
		ChainID: *uint256.NewInt(1), Nonce: 5, SenderAddress: repByte(0x11),
		Frames: []Frame{{Mode: 0, Flags: 3, Target: &t1, Limits: mdgas.MdGas{Execution: 21000}, Value: *uint256.NewInt(1000)}},
		Fees:   FrameFees{MaxFee: *uint256.NewInt(2), TipCap: *uint256.NewInt(1)},
	}
	list := Transactions{tx}

	defer setFrameSSZTreeHash(true) // restore the devnet-2 default
	setFrameSSZTreeHash(false)
	var rlpBuf bytes.Buffer
	list.EncodeIndex(0, &rlpBuf)
	require.Equal(t, byte(FrameTxType), rlpBuf.Bytes()[0])
	require.Greater(t, rlpBuf.Len(), 1+bytesPerChunk, "RLP leaf is the full encoding, not just the root")

	setFrameSSZTreeHash(true)
	var sszBuf bytes.Buffer
	list.EncodeIndex(0, &sszBuf)
	require.Equal(t, tx.sszTxTrieValue(), sszBuf.Bytes(), "treehash on: tx-trie leaf is FRAME_TX_TYPE || root")
	require.Len(t, sszBuf.Bytes(), 1+bytesPerChunk)

	// A receipt leaf switches the same way.
	payer := repByte(0x99)
	r := &Receipt{Type: FrameTxType, CumulativeGasUsed: 21000, Payer: &payer, FrameReceipts: []FrameReceipt{
		{Status: 1, GasUsed: mdgas.MdGas{Execution: 21000}, Logs: Logs{{Address: repByte(0x01), Topics: []common.Hash{{0x11}, {0x22}}, Data: []byte{0xaa, 0xbb}}}},
	}}
	var rbuf bytes.Buffer
	Receipts{r}.EncodeIndex(0, &rbuf)
	require.Equal(t, r.sszReceiptTrieValue(), rbuf.Bytes())
	require.Equal(t, byte(FrameTxType), rbuf.Bytes()[0])
	require.Len(t, rbuf.Bytes(), 1+bytesPerChunk)
	// Sensitive to content.
	r2 := &Receipt{Type: FrameTxType, CumulativeGasUsed: 21001, Payer: &payer, FrameReceipts: r.FrameReceipts}
	require.NotEqual(t, r.sszReceiptRoot(), r2.sszReceiptRoot())
}

// A block carrying a frame transaction validates its transactions root from the
// raw payload/peer bytes (BinaryTransactions), which must match the root the
// block builder derived from decoded transactions, or engine_newPayload rejects
// it as an invalid block hash before execution.
func TestFrameSSZBinaryTxRootMatchesDecoded(t *testing.T) {
	t1 := repByte(0x22)
	tx := &FrameTransaction{
		ChainID: *uint256.NewInt(1), Nonce: 5, SenderAddress: repByte(0x11),
		Frames: []Frame{{Mode: 0, Flags: 3, Target: &t1, Limits: mdgas.MdGas{Execution: 21000}, Value: *uint256.NewInt(1000)}},
		Fees:   FrameFees{MaxFee: *uint256.NewInt(2), TipCap: *uint256.NewInt(1)},
	}
	for _, m := range []struct {
		name string
		set  func(bool)
	}{
		{"treehash", setFrameSSZTreeHash},
		{"ssz", SetFrameSSZWire},
	} {
		t.Run(m.name, func(t *testing.T) {
			// restore the devnet-2 defaults (tree-hash on, wire off)
			defer func() { setFrameSSZTreeHash(true); SetFrameSSZWire(false) }()
			m.set(true)
			var buf bytes.Buffer
			require.NoError(t, tx.MarshalBinary(&buf))
			decoded := DeriveSha(Transactions{tx})
			raw := DeriveSha(BinaryTransactions{buf.Bytes()})
			require.Equal(t, decoded, raw, "raw-bytes tx root must match the decoded tx root")
			// With the flag off the raw bytes are hashed as-is (RLP), a different root.
			setFrameSSZTreeHash(false)
			SetFrameSSZWire(false)
			require.NotEqual(t, decoded, DeriveSha(BinaryTransactions{buf.Bytes()}))
			m.set(true)
		})
	}
}
