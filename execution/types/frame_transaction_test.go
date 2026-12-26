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
	"crypto/sha3"
	"encoding/json"
	"math"
	"math/big"
	"os"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func TestFrameTransactionEncoding(t *testing.T) {
	t.Parallel()
	sender := common.HexToAddress("0x1234567890123456789012345678901234567890")
	payload, err := rlp.EncodeToBytes([]any{
		uint64(1),
		[]uint64{},
		uint64(7), sender,
		[]any{[]any{uint64(1), uint64(3), []byte{}, []uint64{100, 0}, uint64(0), []byte{}}},
		[]uint64{20, 2},
		[]common.Hash{},
	})
	require.NoError(t, err)
	encoded := append([]byte{0x06}, payload...)
	txn, err := DecodeTransaction(encoded)
	require.NoError(t, err)
	require.Equal(t, byte(0x06), txn.Type())
	require.Equal(t, uint256.NewInt(1), txn.GetChainID())
	require.Equal(t, uint64(7), txn.GetNonce())
	actualSender, err := txn.Sender(*LatestSignerForChainID(uint256.NewInt(1)))
	require.NoError(t, err)
	require.Equal(t, accounts.InternAddress(sender), actualSender)
	require.Equal(t, uint256.NewInt(2), txn.GetTipCap())
	require.Equal(t, uint256.NewInt(20), &txn.(*FrameTransaction).Fees.MaxFee)
	var binary bytes.Buffer
	require.NoError(t, txn.MarshalBinary(&binary))
	require.Equal(t, encoded, binary.Bytes())
	require.Equal(t, len(encoded), txn.EncodingSize())
	require.NoError(t, checkTxnShape(encoded))
	var enveloped bytes.Buffer
	require.NoError(t, txn.EncodeRLP(&enveloped))
	decoded, err := DecodeTransaction(enveloped.Bytes())
	require.NoError(t, err)
	require.Equal(t, txn.Hash(), decoded.Hash())
}

func TestFrameTransactionRequiresNonceKeyList(t *testing.T) {
	for name, nonceFields := range map[string][]any{
		"missing list":     {uint64(0)},
		"empty string":     {[]byte{}, uint64(0)},
		"non-empty string": {[]byte{1}, uint64(0)},
	} {
		t.Run(name, func(t *testing.T) {
			fields := append([]any{uint64(1)}, nonceFields...)
			payload, err := rlp.EncodeToBytes(append(fields, common.Address{}, []Frame{{}}, FrameFees{}, []common.Hash{}))
			require.NoError(t, err)
			_, err = DecodeTransaction(append([]byte{FrameTxType}, payload...))
			require.Error(t, err)
		})
	}
}

func TestFrameTransactionInvalidNonceFields(t *testing.T) {
	for _, tc := range []struct {
		name    string
		keys    any
		nonce   uint64
		wantErr string
	}{
		{"zero key", []uint64{0}, 0, "nonce keys must be empty"},
		{"two keys", []uint64{1, 2}, 0, "nonce keys must be empty"},
		{"wide key", []*big.Int{new(big.Int).Lsh(big.NewInt(1), 256)}, 0, "nonce keys must be empty"},
		{"exhausted nonce", []uint64{}, math.MaxUint64, "nonce has max value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload, err := rlp.EncodeToBytes([]any{
				uint64(1), tc.keys, tc.nonce, common.Address{}, []Frame{{}}, FrameFees{}, []common.Hash{{1}},
			})
			require.NoError(t, err)
			encoded := append([]byte{FrameTxType}, payload...)
			decoded, err := DecodeTransaction(encoded)
			require.NoError(t, err)
			tx := decoded.(*FrameTransaction)
			require.Equal(t, len(encoded), tx.EncodingSize())
			var bare bytes.Buffer
			require.NoError(t, tx.MarshalBinary(&bare))
			require.Equal(t, encoded, bare.Bytes())
			require.Equal(t, common.Hash(sha3.SumSHAKE256(encoded, 32)), tx.SigningHash(nil))
			require.ErrorContains(t, tx.Validate(), tc.wantErr)

			wrapper := FrameTxWrapper{FrameTransaction: tx, WrapperVersion: 1, Blobs: Blobs{{}}, Commitments: BlobKzgs{{}}, Proofs: make(KZGProofs, 128)}
			var network bytes.Buffer
			require.NoError(t, wrapper.MarshalBinaryWrapped(&network))
			_, err = DecodeWrappedTransaction(network.Bytes())
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestFrameTransactionEncodingSize(t *testing.T) {
	maxInt := *new(uint256.Int).SetAllOne()
	for _, tc := range []struct {
		name string
		tx   *FrameTransaction
	}{
		{"empty", &FrameTransaction{}},
		{"zero fields", &FrameTransaction{
			Frames:              []Frame{{}},
			BlobVersionedHashes: []common.Hash{{}},
		}},
		{"integer boundaries", &FrameTransaction{
			ChainID: maxInt,
			Nonce:   math.MaxUint64,
			Frames: []Frame{
				{Mode: 127, Flags: 128, Limits: mdgas.MdGas{Execution: 127, State: 128}, Value: *uint256.NewInt(127), Data: []byte{0}},
				{Mode: 255, Flags: 255, Target: new(common.Address), Limits: mdgas.MdGas{Execution: 255, State: 256}, Value: *uint256.NewInt(128), Data: []byte{127}},
				{Limits: mdgas.MdGas{Execution: math.MaxUint64, State: math.MaxUint64}, Value: maxInt, Data: []byte{128}},
			},
			Fees:                FrameFees{TipCap: maxInt, MaxFee: maxInt},
			BlobVersionedHashes: []common.Hash{{1}, {1, 2}},
		}},
		{"maximum counts", &FrameTransaction{
			Frames: make([]Frame, FrameMaxCount),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var encoded bytes.Buffer
			require.NoError(t, tc.tx.MarshalBinary(&encoded))
			require.Equal(t, encoded.Len(), tc.tx.EncodingSize())
			allocs := testing.AllocsPerRun(100, func() {
				if got := tc.tx.EncodingSize(); got != encoded.Len() {
					t.Fatalf("size %d, want %d", got, encoded.Len())
				}
			})
			require.Zero(t, allocs)
		})
	}
}

func TestFrameTransactionEncodingSizeBoundaries(t *testing.T) {
	t.Parallel()
	// Sweep through string and nested-list prefix boundaries, which occur at
	// different data lengths because each enclosing list adds its own fields.
	for size := 0; size <= 300; size++ {
		data := bytes.Repeat([]byte{0x80}, size)
		tx := FrameTransaction{
			Frames: []Frame{{Data: data}},
		}
		var encoded bytes.Buffer
		require.NoError(t, tx.MarshalBinary(&encoded))
		require.Equal(t, encoded.Len(), tx.EncodingSize(), "data length %d", size)
	}
}

func TestFrameTransactionProofGas(t *testing.T) {
	claimKey, claimMsg := common.Hash{1}, common.Hash{2}
	claim := NewFrameClaim(common.Address{}, claimKey[:], claimMsg[:])
	// The claim gets the zero-byte discount: its two length bytes and the
	// nonzero key and msg bytes cost 16 each. Each proof byte costs 16 even when zero.
	const wantIntrinsic = 12_000 + 475 + (62*4 + 4*16) + 2*16
	for _, witness := range [][]byte{{0, 0}, {0xff, 0xff}} {
		tx := FrameTransaction{Frames: []Frame{claim.ProofFrame(witness, 0)}}
		require.NoError(t, tx.Validate())
		intrinsic, floor, _, err := tx.GasLimits()
		require.NoError(t, err)
		require.EqualValuesf(t, wantIntrinsic, intrinsic, "witness=%x", witness)
		encoded, err := rlp.EncodeToBytes(&tx.Frames[0])
		require.NoError(t, err)
		require.EqualValues(t, 12_000+64*len(encoded), floor)
	}
}

func TestFrameTransactionConstraints(t *testing.T) {
	t.Parallel()
	expiry := common.HexToAddress("0x81413f0cF12e9b6a49B1D0439E081c577D57FfFf")
	tests := map[string]func(*FrameTransaction){
		"chain ID":                  func(tx *FrameTransaction) { tx.ChainID.SetUint64(2) },
		"empty frames":              func(tx *FrameTransaction) { tx.Frames = nil },
		"exhausted nonce":           func(tx *FrameTransaction) { tx.Nonce = math.MaxUint64 },
		"too many frames":           func(tx *FrameTransaction) { tx.Frames = make([]Frame, 65) },
		"mode":                      func(tx *FrameTransaction) { tx.Frames[0].Mode = 4 },
		"flags":                     func(tx *FrameTransaction) { tx.Frames[0].Flags = 8 },
		"value in verify":           func(tx *FrameTransaction) { tx.Frames[0].Value.SetUint64(1) },
		"execution approval target": func(tx *FrameTransaction) { tx.Frames[0].Target = &expiry },
		"atomic verify":             func(tx *FrameTransaction) { tx.Frames[0].Flags = 4; tx.Frames = append(tx.Frames, Frame{}) },
		"atomic last":               func(tx *FrameTransaction) { tx.Frames = []Frame{{Flags: 4}} },
		"atomic next verify":        func(tx *FrameTransaction) { tx.Frames = []Frame{{Flags: 4}, {Mode: 1}} },
		"atomic approval":           func(tx *FrameTransaction) { tx.Frames = []Frame{{Flags: 4}, {Flags: 1}} },
		"gas overflow":              func(tx *FrameTransaction) { tx.Frames[0].Limits.State = math.MaxUint64 },
		"execution cap":             func(tx *FrameTransaction) { tx.Frames[0].Limits.Execution = 16_777_216 },
		"floor cap":                 func(tx *FrameTransaction) { tx.Frames[0].Data = make([]byte, 262_144) },
		"blob hash version":         func(tx *FrameTransaction) { tx.BlobVersionedHashes = []common.Hash{{2}} },
		"expiry data":               func(tx *FrameTransaction) { tx.Frames = []Frame{{Mode: 1, Target: &expiry}} },
		"expiry scope": func(tx *FrameTransaction) {
			tx.Frames = []Frame{{Mode: 1, Target: &expiry, Flags: 1, Data: make([]byte, 8)}}
		},
		"expiry state": func(tx *FrameTransaction) {
			tx.Frames = []Frame{{Mode: 1, Target: &expiry, Data: make([]byte, 8), Limits: mdgas.MdGas{State: 1}}}
		},
		"duplicate expiry": func(tx *FrameTransaction) {
			tx.Frames = []Frame{{Mode: 1, Target: &expiry, Data: make([]byte, 8)}, {Mode: 1, Target: &expiry, Data: make([]byte, 8)}}
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			tx := FrameTransaction{ChainID: *uint256.NewInt(1), Frames: []Frame{{Mode: 1, Flags: 3, Limits: mdgas.MdGas{Execution: 100}}}}
			rules := &chain.Rules{IsBogota: true, ChainID: uint256.NewInt(1)}
			_, err := tx.AsMessage(Signer{}, nil, rules)
			require.NoError(t, err)
			mutate(&tx)
			_, err = tx.AsMessage(Signer{}, nil, rules)
			require.Error(t, err)
		})
	}
}

func signedFrameTransaction(t testing.TB, data []byte) (*FrameTransaction, []byte) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	claimKey, claimMsg := common.BytesToHash(sender[:]), common.Hash{}
	claim := NewFrameClaim(FrameSecp256k1Verifier, claimKey[:], claimMsg[:])
	tx := &FrameTransaction{
		ChainID: *uint256.NewInt(1), SenderAddress: sender,
		Frames: []Frame{claim.ProofFrame(make([]byte, crypto.SignatureLength), 3100), {Data: data}},
	}
	hash := tx.SigningHash(nil)
	sig, err := crypto.Sign(hash[:], key)
	require.NoError(t, err)
	witness := tx.Frames[0].Data[FrameClaim32Size:]
	witness[0] = sig[crypto.RecoveryIDOffset]
	copy(witness[1:], sig[:crypto.RecoveryIDOffset])
	highS := bytes.Clone(witness)
	// Negating s also flips the recovery bit. Keep the signer the same.
	highS[0] ^= 1
	new(big.Int).Sub(key.Curve.Params().N, new(big.Int).SetBytes(sig[32:64])).FillBytes(highS[33:])
	return tx, highS
}

func TestFrameTransactionSignatureValidation(t *testing.T) {
	t.Parallel()
	rules := &chain.Rules{IsBogota: true, ChainID: uint256.NewInt(1)}
	tx, highS := signedFrameTransaction(t, nil)
	tx.Hash()
	_, err := tx.AsMessage(Signer{}, nil, rules)
	require.NoError(t, err)
	witness := tx.Frames[0].Data[FrameClaim32Size:]
	valid := bytes.Clone(witness)
	copy(witness, highS)
	_, err = tx.AsMessage(Signer{}, nil, rules)
	require.Error(t, err, "high-s signatures must fail")
	copy(witness, valid)
	_, err = tx.AsMessage(Signer{}, nil, rules)
	require.NoError(t, err)
	tx.Frames[0].Limits.Execution--
	_, err = tx.AsMessage(Signer{}, nil, rules)
	require.ErrorContains(t, err, "verification frame 0 failed: insufficient execution gas")
}

func TestFrameTransactionSignatureValidationAfterMutation(t *testing.T) {
	t.Parallel()
	for name, mutate := range map[string]func(*FrameTransaction){
		"nonce":           func(tx *FrameTransaction) { tx.Nonce++ },
		"data":            func(tx *FrameTransaction) { tx.Frames[1].Data = []byte{1} },
		"sender":          func(tx *FrameTransaction) { tx.SenderAddress[0] ^= 1 },
		"signer":          func(tx *FrameTransaction) { tx.Frames[0].Data[0] ^= 1 },
		"message":         func(tx *FrameTransaction) { tx.Frames[0].Data[32] ^= 1 },
		"signature bytes": func(tx *FrameTransaction) { tx.Frames[0].Data[64] ^= 1 },
	} {
		t.Run(name, func(t *testing.T) {
			tx, _ := signedFrameTransaction(t, nil)
			tx.Hash()
			require.NoError(t, tx.Validate())
			mutate(tx)
			require.ErrorContains(t, tx.Validate(), "verification frame 0 failed: invalid native proof")
		})
	}
}

func TestFrameTransactionConcurrentValidation(t *testing.T) {
	tx, _ := signedFrameTransaction(t, nil)
	for range 8 {
		t.Run("reader", func(t *testing.T) {
			t.Parallel()
			for range 8 {
				require.NoError(t, tx.Validate())
				_, err := tx.Sender(*LatestSignerForChainID(&tx.ChainID))
				require.NoError(t, err)
				_, err = tx.AsMessage(Signer{}, nil, &chain.Rules{IsBogota: true, ChainID: &tx.ChainID})
				require.NoError(t, err)
			}
		})
	}
}

func TestFrameTransactionExplicitSignatureMutation(t *testing.T) {
	tx, _ := signedFrameTransaction(t, nil)
	hash := tx.SigningHash(nil)
	copy(tx.Frames[0].Data[34:66], hash[:])
	require.NoError(t, tx.Validate())
	tx.Frames[0].Data[31] ^= 1
	require.ErrorContains(t, tx.Validate(), "verification frame 0 failed: invalid native proof")
	tx.Frames[0].Data[31] ^= 1
	tx.Nonce++
	require.NoError(t, tx.Validate(), "explicit-message signatures do not bind the transaction nonce")
	tx.Frames[0].Data[32] ^= 1
	require.ErrorContains(t, tx.Validate(), "verification frame 0 failed: invalid native proof")
	tx.Frames[0].Data[32] ^= 1
	require.NoError(t, tx.Validate())
	tx.Frames[0].Data[64] ^= 1
	require.ErrorContains(t, tx.Validate(), "verification frame 0 failed: invalid native proof")
}

func TestFrameTransactionNativeProofCache(t *testing.T) {
	explicitProof := func() Frame {
		tx, _ := signedFrameTransaction(t, nil)
		message := tx.SigningHash(nil)
		copy(tx.Frames[0].Data[34:66], message[:])
		return tx.Frames[0]
	}
	claimKey, claimMsg := common.Hash{1}, common.Hash{}
	contractProof := NewFrameClaim(common.Address{}, claimKey[:], claimMsg[:]).ProofFrame([]byte{1}, 10_000)
	tx := &FrameTransaction{Frames: []Frame{explicitProof(), contractProof}}
	require.NoError(t, tx.Validate())
	allocs := testing.AllocsPerRun(100, func() {
		tx.Frames[1].Data[FrameClaim32Size]++
		if err := tx.Validate(); err != nil {
			t.Fatal(err)
		}
	})
	require.Zero(t, allocs, "a contract witness change should reuse the verified native proof")

	tx.Frames = append(tx.Frames, explicitProof())
	require.NoError(t, tx.Validate())
	last := &tx.Frames[2]
	last.Limits.Execution--
	require.ErrorContains(t, tx.Validate(), "verification frame 2 failed: insufficient execution gas")
	last.Limits.Execution++
	last.Data[64] ^= 1
	require.ErrorContains(t, tx.Validate(), "verification frame 2 failed: invalid native proof")
}

func TestFrameTransactionContractProofValidationNoAllocations(t *testing.T) {
	claimKey, claimMsg := common.Hash{1}, common.Hash{}
	frame := NewFrameClaim(common.Address{}, claimKey[:], claimMsg[:]).ProofFrame([]byte{1}, 10_000)
	tx := &FrameTransaction{Frames: []Frame{frame}}
	allocs := testing.AllocsPerRun(100, func() {
		if err := tx.Validate(); err != nil {
			t.Fatal(err)
		}
	})
	require.Zero(t, allocs)
}

func TestMalformedProofFrames(t *testing.T) {
	claimKey, claimMsg := common.Hash{1}, common.Hash{2}
	valid := NewFrameClaim(common.Address{}, claimKey[:], claimMsg[:])
	for name, change := range map[string]func(*FrameTransaction){
		"key":                  func(tx *FrameTransaction) { clear(tx.Frames[0].Data[2 : 2+len(claimKey)]) },
		"state":                func(tx *FrameTransaction) { tx.Frames[0].Limits.State = 1 },
		"reserved flag":        func(tx *FrameTransaction) { tx.Frames[0].Flags = 0x08 },
		"scope":                func(tx *FrameTransaction) { tx.Frames[0].Flags = FrameApproveBoth },
		"after ordinary frame": func(tx *FrameTransaction) { tx.Frames = append([]Frame{{}}, tx.Frames...) },
	} {
		t.Run(name, func(t *testing.T) {
			tx := FrameTransaction{Frames: []Frame{valid.ProofFrame(nil, 20_000)}}
			require.NoError(t, tx.Validate())
			change(&tx)
			require.ErrorContains(t, tx.Validate(), "mode or flags")
		})
	}
	for _, verifier := range []common.Address{FrameSecp256k1Verifier, FrameLeanSphincsVerifier} {
		t.Run(verifier.Hex(), func(t *testing.T) {
			claimKey, claimMsg := common.Hash{1}, common.Hash{}
			claim := NewFrameClaim(verifier, claimKey[:], claimMsg[:])
			tx := FrameTransaction{Frames: []Frame{claim.ProofFrame(nil, params.WarmStorageReadCostEIP2929+params.LeanSphincsVerifyGas)}}
			require.ErrorContains(t, tx.Validate(), "verification frame 0 failed: invalid native proof")
		})
	}
}

func TestFrameTransactionAsMessage(t *testing.T) {
	t.Parallel()
	tx := FrameTransaction{
		ChainID: *uint256.NewInt(1), SenderAddress: common.HexToAddress("0x1234"),
		Frames: []Frame{{Mode: FrameVerify, Flags: FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}}},
		Fees:   FrameFees{TipCap: *uint256.NewInt(2)},
	}
	tx.Fees.MaxFee.SetUint64(tx.GetGasLimit() * 20)
	rules := &chain.Rules{IsBogota: true, ChainID: uint256.NewInt(1)}
	msg, err := tx.AsMessage(Signer{}, uint256.NewInt(10), rules)
	require.NoError(t, err)
	require.Equal(t, accounts.InternAddress(tx.SenderAddress), msg.From())
	require.Equal(t, uint256.NewInt(12), msg.GasPrice())
	require.Equal(t, tx.GetGasLimit(), msg.Gas())
	rules.IsBogota = false
	_, err = tx.AsMessage(Signer{}, uint256.NewInt(10), rules)
	require.ErrorIs(t, err, ErrTxTypeNotSupported)
}

func TestFrameTransactionExpiryRequiresExplicitTarget(t *testing.T) {
	t.Parallel()
	tx := FrameTransaction{SenderAddress: FrameExpiryVerifier, Frames: []Frame{{Mode: FrameVerify, Flags: FrameApproveBoth}}}
	require.NoError(t, tx.Validate())
}

func TestFrameTransactionGasLimit(t *testing.T) {
	t.Parallel()
	t.Run("intrinsic", func(t *testing.T) {
		tx := FrameTransaction{
			Frames: []Frame{{Limits: mdgas.MdGas{Execution: 10_000, State: 1_000}, Data: []byte{0, 1}}},
		}
		require.Equal(t, uint64(12_000+475+20+10_000+1_000), tx.GetGasLimit())
	})
	t.Run("encoded frame floor", func(t *testing.T) {
		target := common.HexToAddress("0x1234")
		tx := FrameTransaction{
			Frames: []Frame{
				{Mode: FrameVerify, Flags: FrameApproveBoth},
				{
					Mode: FrameSender, Target: &target, Value: *uint256.NewInt(1),
					Limits: mdgas.MdGas{Execution: 100, State: 1_000}, Data: make([]byte, 100),
				},
			},
			BlobVersionedHashes: []common.Hash{{1}},
		}
		var frameBytes int
		for i := range tx.Frames {
			encoded, err := rlp.EncodeToBytes(&tx.Frames[i])
			require.NoError(t, err)
			frameBytes += len(encoded)
		}
		wantFloor := uint64(12_000 + 64*frameBytes)
		intrinsic, floor, limits, err := tx.GasLimits()
		require.NoError(t, err)
		require.EqualValues(t, 12_000+2*475+6_000+100*4, intrinsic)
		require.Equal(t, wantFloor, floor)
		require.Equal(t, mdgas.MdGas{Execution: wantFloor, State: 1_000}, limits)
		require.Equal(t, wantFloor+1_000, tx.GetGasLimit())
	})
	t.Run("value transfer", func(t *testing.T) {
		target := common.HexToAddress("0x1234")
		tx := FrameTransaction{
			Frames: []Frame{{Mode: 2, Target: &target, Value: *uint256.NewInt(1)}},
		}
		require.Equal(t, uint64(12_000+475+6_000), tx.GetGasLimit())
		tx.Frames[0].Target = nil
		require.Equal(t, uint64(12_000+9*64), tx.GetGasLimit()) // The nine-byte frame is floor-bound.
	})
	t.Run("protocol verifier proof floor", func(t *testing.T) {
		const proofLen = 65
		data := append([]byte{32, 32, 1}, make([]byte, 63+proofLen)...)
		contractVerifier := common.HexToAddress("0x1234")
		for target, wantProofRate := range map[common.Address]int{
			FrameSecp256k1Verifier:   48,
			FrameLeanSphincsVerifier: 48,
			contractVerifier:         64,
		} {
			tx := FrameTransaction{Frames: []Frame{{Mode: FrameProof, Target: &target, Data: data}}}
			encoded, err := rlp.EncodeToBytes(&tx.Frames[0])
			require.NoError(t, err)
			_, floor, _, err := tx.GasLimits()
			require.NoError(t, err)
			require.EqualValues(t, 12_000+64*(len(encoded)-proofLen)+wantProofRate*proofLen, floor, "verifier %x", target)
		}
	})
}

func TestFrameTransactionStaticLimits(t *testing.T) {
	t.Parallel()
	valid := func() FrameTransaction {
		return FrameTransaction{Frames: []Frame{{Mode: FrameVerify, Flags: FrameApproveBoth}}}
	}
	limit := new(uint256.Int).Lsh(uint256.NewInt(1), 128)
	below := new(uint256.Int).SubUint64(limit, 1)
	t.Run("fees below 2**128", func(t *testing.T) {
		tx := valid()
		tx.Fees.MaxFee, tx.Fees.TipCap = *below, *below
		require.NoError(t, tx.Validate())
		tx.Fees.MaxFee = *limit
		require.ErrorContains(t, tx.Validate(), "max fee")
		tx.Fees.MaxFee, tx.Fees.TipCap = *below, *limit
		require.ErrorContains(t, tx.Validate(), "priority fee")
	})
	t.Run("total gas cap", func(t *testing.T) {
		tx := valid()
		tx.Frames[0].Limits.Execution = 100_000 // Above the floor, so the state limit's encoding does not move the execution limit.
		_, _, limits, err := tx.GasLimits()
		require.NoError(t, err)
		tx.Frames[0].Limits.State = params.MaxTxnTotalGasLimit - limits.Execution
		require.NoError(t, tx.Validate())
		tx.Frames[0].Limits.State++
		require.ErrorContains(t, tx.Validate(), "total gas cap")
	})
}

func TestFrameTransactionGasLimitsNoAllocations(t *testing.T) {
	tx := FrameTransaction{Frames: []Frame{{Data: []byte{0, 1}}}}
	allocs := testing.AllocsPerRun(100, func() {
		if _, _, _, err := tx.GasLimits(); err != nil {
			t.Fatal(err)
		}
	})
	require.Zero(t, allocs)
}

func TestFrameProofHashesWithShortHeader(t *testing.T) {
	// A claim that does not parse is hashed whole, with an empty proof.
	checkFrameProofHashes(t, bytes.Repeat([]byte{1}, FrameClaim32Size-1), rlp.RawValue{0xc0}, "PROOF requires")
}

func TestFrameProofHashesWithNonceKeys(t *testing.T) {
	claimKey, claimMsg := common.Hash{1}, common.Hash{2}
	claim := NewFrameClaim(common.Address{}, claimKey[:], claimMsg[:])
	checkFrameProofHashes(t, []byte(claim.Claim), rlp.RawValue{0xc2, 1, 2}, "nonce keys must be empty")
}

func signingPreimage(tx *FrameTransaction) []byte {
	var buf bytes.Buffer
	tx.encodeSigningPreimage(&buf)
	return buf.Bytes()
}

func checkFrameProofHashes(t *testing.T, data []byte, keys rlp.RawValue, wantErr string) {
	t.Helper()
	frame := Frame{Mode: FrameProof, Data: data}
	tx := FrameTransaction{Frames: []Frame{frame}}
	require.NoError(t, rlp.DecodeBytes(keys, &tx.NonceKeys))

	// The preimage commits to claim || uint32be(len(proof)) with ELIDED_FLAG set.
	elidedData := append(bytes.Clone(frame.Data), 0, 0, 0, 0)
	elided := []any{frame.Mode, frame.Flags | FrameElided, frame.Target, frame.Limits, &frame.Value, elidedData}
	preimage, err := rlp.EncodeToBytes([]any{
		&tx.ChainID, keys, tx.Nonce, tx.SenderAddress, []any{elided}, &tx.Fees, tx.BlobVersionedHashes,
	})
	require.NoError(t, err)
	preimage = append([]byte{FrameTxType}, preimage...)
	require.Equal(t, preimage, signingPreimage(&tx))
	wide := sha3.SumSHAKE256(preimage, FrameWideSigHashSize)
	require.Equal(t, common.Hash(wide[:32]), tx.SigningHash(nil))
	require.ErrorContains(t, tx.Validate(), wantErr)
}

func TestFrameProofHashVectors(t *testing.T) {
	// The EIP publishes raw transactions with their signing preimages and hashes.
	// https://github.com/ethereum/EIPs/blob/master/assets/eip-8141/transaction-hash-vectors.json
	data, err := os.ReadFile("testdata/frame-proof-hashes.json")
	require.NoError(t, err)
	var vectors []struct {
		Name             string
		RawTransaction   hexutil.Bytes
		SigningPreimage  hexutil.Bytes
		SigHash          common.Hash
		WideSigHash      hexutil.Bytes
		ValidTransaction *bool
		Proofs           []struct{ ElidedData hexutil.Bytes }
		ResolvedClaims   []hexutil.Bytes
	}
	require.NoError(t, json.Unmarshal(data, &vectors))
	require.Len(t, vectors, 13)
	for _, v := range vectors {
		t.Run(v.Name, func(t *testing.T) {
			txn, err := DecodeTransaction(v.RawTransaction)
			require.NoError(t, err)
			tx := txn.(*FrameTransaction)
			var buf bytes.Buffer
			require.NoError(t, tx.MarshalBinary(&buf))
			require.Equal(t, []byte(v.RawTransaction), buf.Bytes())
			if v.ValidTransaction != nil {
				// A signing preimage has ELIDED_FLAG set, so it is not a valid transaction.
				require.ErrorContains(t, tx.validateStructure(), "mode or flags")
			}
			if v.SigningPreimage == nil {
				return
			}
			require.Equal(t, []byte(v.SigningPreimage), signingPreimage(tx))
			wide := tx.WideSigningHash()
			require.Equal(t, []byte(v.WideSigHash), wide[:])
			require.Equal(t, v.SigHash, tx.SigningHash(nil))
			var proofs int
			for i := range tx.Frames {
				if tx.Frames[i].Mode != FrameProof || v.Proofs == nil {
					continue
				}
				elided := tx.Frames[i].elided()
				require.Equal(t, []byte(v.Proofs[proofs].ElidedData), elided.Data)
				require.Equal(t, tx.Frames[i].Flags|FrameElided, elided.Flags)
				if v.ResolvedClaims != nil {
					claim := tx.Frames[i].Claim(tx.SenderAddress, tx.WideSigningHash)
					require.Equal(t, string(v.ResolvedClaims[proofs]), claim.Claim)
				}
				proofs++
			}
			if v.ValidTransaction == nil {
				require.Len(t, v.Proofs, proofs)
				// The transaction ID binds the signature hash to the proof digests, so it is not the vectors' txHash.
				var digests []byte
				for i := range tx.Frames {
					if _, proof, ok := tx.Frames[i].proofParts(); ok {
						digests = append(digests, crypto.Keccak256(proof)...)
					}
				}
				require.Equal(t, prefixedRlpHash(FrameTxType, []common.Hash{v.SigHash, crypto.Keccak256Hash(digests)}), tx.Hash())
			} else {
				// An already elided frame hashes unchanged, so stripping a proof keeps the hash.
				require.Nil(t, v.Proofs)
			}
		})
	}
}

func TestFrameMixedSignatureVector(t *testing.T) {
	// https://github.com/ethereum/EIPs/blob/master/assets/eip-8141/mixed-signatures.json
	data, err := os.ReadFile("testdata/frame-mixed-signatures.json")
	require.NoError(t, err)
	var v struct {
		RawTransaction  hexutil.Bytes
		SigningPreimage hexutil.Bytes
		SigHash         common.Hash
		WideSigHash     hexutil.Bytes
		ResolvedClaims  []hexutil.Bytes
	}
	require.NoError(t, json.Unmarshal(data, &v))
	txn, err := DecodeTransaction(v.RawTransaction)
	require.NoError(t, err)
	tx := txn.(*FrameTransaction)
	require.NoError(t, tx.validateStructure())
	require.Equal(t, []byte(v.SigningPreimage), signingPreimage(tx))
	require.Equal(t, v.SigHash, tx.SigningHash(nil))
	wide := tx.WideSigningHash()
	require.Equal(t, []byte(v.WideSigHash), wide[:])
	require.Len(t, v.ResolvedClaims, 2)
	for i, want := range v.ResolvedClaims {
		require.Equal(t, string(want), tx.Frames[i].Claim(tx.SenderAddress, tx.WideSigningHash).Claim)
	}
	require.Equal(t, secp256k1Verifier, accounts.InternAddress(tx.Frames[0].ResolvedTarget(tx.SenderAddress)))
	require.True(t, verifySecp256k1(tx.Frames[0].ProofInput(tx.WideSigningHash)))
	require.Equal(t, leanSphincsVerifier, accounts.InternAddress(tx.Frames[1].ResolvedTarget(tx.SenderAddress)))
	input := tx.Frames[1].ProofInput(tx.WideSigningHash)
	require.Equal(t, []byte{40, 40}, input[:2])
	require.Equal(t, wide[:], input[42:82])
	require.True(t, verifyLeanSphincs(input))
	require.NoError(t, tx.validateProtocolProofs())

	// Each proof signs its own signature hash length: swapping the messages breaks both.
	secp := tx.Frames[0].ProofInput(tx.WideSigningHash)
	copy(secp[34:66], wide[8:40])
	require.False(t, verifySecp256k1(secp))
	input[81] ^= 1
	require.False(t, verifyLeanSphincs(input))

	// Both verifiers read the key and the message at fixed offsets, so other
	// length bytes would name a different claim over the same bytes.
	for _, lengths := range [][2]byte{{33, 32}, {32, 33}} {
		secp := tx.Frames[0].ProofInput(tx.WideSigningHash)
		secp[0], secp[1] = lengths[0], lengths[1]
		require.False(t, verifySecp256k1(secp), lengths)
	}
	for _, lengths := range [][2]byte{{41, 40}, {40, 41}, {36, 44}} {
		lean := tx.Frames[1].ProofInput(tx.WideSigningHash)
		lean[0], lean[1] = lengths[0], lengths[1]
		require.False(t, verifyLeanSphincs(lean), lengths)
	}
}

func TestResolveFrameClaimMessageLengths(t *testing.T) {
	var hash [FrameWideSigHashSize]byte
	for i := range hash {
		hash[i] = byte(i + 1)
	}
	key := bytes.Repeat([]byte{1}, FrameClaimMinLen)
	for m, resolved := range map[int]bool{32: true, 33: false, 39: false, 40: true, 41: false, 64: false} {
		claim := EncodeFrameClaim(key, make([]byte, m))
		want := claim
		if resolved {
			want = EncodeFrameClaim(key, hash[:m])
		}
		require.Equal(t, want, ResolveFrameClaim(claim, func() [FrameWideSigHashSize]byte { return hash }), m)
	}
}

func TestFrameTransactionSigner(t *testing.T) {
	t.Parallel()
	tx := &FrameTransaction{ChainID: *uint256.NewInt(1), SenderAddress: common.HexToAddress("0x1234"), Frames: []Frame{{}}}
	for _, tc := range []struct {
		name   string
		signer Signer
		err    error
	}{
		{"valid", *LatestSignerForChainID(uint256.NewInt(1)), nil},
		{"wrong chain", *LatestSignerForChainID(uint256.NewInt(2)), ErrInvalidChainId},
		{"before fork", *MakeSigner(&chain.Config{ChainID: uint256.NewInt(1)}, 0, 0), ErrTxTypeNotSupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sender, err := tc.signer.Sender(tx)
			require.ErrorIs(t, err, tc.err)
			fromTx, err := tx.Sender(tc.signer)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, sender, fromTx)
			if tc.err == nil {
				require.Equal(t, tx.SenderAddress, sender.Value())
			}
		})
	}
}

func TestFrameTransactionSenderDoesNotValidateSignatures(t *testing.T) {
	t.Parallel()
	tx, highS := signedFrameTransaction(t, nil)
	copy(tx.Frames[0].Data[66:], highS)
	signer := LatestSignerForChainID(&tx.ChainID)

	from, err := tx.Sender(*signer)
	require.NoError(t, err)
	require.Equal(t, tx.SenderAddress, from.Value())
	from, err = signer.Sender(tx)
	require.NoError(t, err)
	require.Equal(t, tx.SenderAddress, from.Value())

	require.ErrorContains(t, tx.Validate(), "verification frame 0 failed: invalid native proof")
	_, err = tx.AsMessage(*signer, nil, &chain.Rules{IsBogota: true, ChainID: &tx.ChainID})
	require.ErrorContains(t, err, "verification frame 0 failed: invalid native proof")
}

func TestFrameNonceKeysJSON(t *testing.T) {
	var keys FrameNonceKeys
	for _, tc := range []struct {
		encoded []byte
		want    string
	}{
		{[]byte{0xc0}, `[]`},
		{[]byte{0xc4, 0x80, 0x81, 0x80, 0xc0}, `["0x80","0x8180","0xc0"]`},
		{[]byte{0xc1, 0x82}, `["0x82"]`}, // truncated item inside a complete list
	} {
		require.NoError(t, rlp.DecodeBytes(tc.encoded, &keys))
		out, err := json.Marshal(keys)
		require.NoError(t, err)
		require.Equal(t, tc.want, string(out))
		fast, err := jsonstream.Marshal(keys)
		require.NoError(t, err)
		require.Equal(t, out, fast)
	}

	require.Error(t, json.Unmarshal([]byte(`["0x01"]`), &keys))
	require.NoError(t, json.Unmarshal([]byte("[]"), &keys))
	require.Equal(t, FrameNonceKeys{}, keys)
}

func TestFrameTransactionJSON(t *testing.T) {
	t.Parallel()
	input := []byte(`{"type":"0x6","chainId":"0x1","nonce":"0x7","sender":"0x0000000000000000000000000000000000001234","frames":[{"mode":"0x1","flags":"0x3","target":null,"executionGas":"0x64","stateGas":"0x0","value":"0x0","data":"0x0102"},{"mode":"0x2","flags":"0x0","target":null,"executionGas":"0x64","stateGas":"0x0","value":"0x0","data":"0x0304"}],"maxPriorityFeePerGas":"0x2","maxFee":"0x14","blobVersionedHashes":[]}`)
	tx, err := UnmarshalTransactionFromJSON(input)
	require.NoError(t, err)
	require.Equal(t, uint64(7), tx.GetNonce())
	require.Equal(t, []byte{1, 2}, tx.(*FrameTransaction).Frames[0].Data)
	require.Len(t, tx.(*FrameTransaction).Frames, 2)
	require.EqualValues(t, FrameSender, tx.(*FrameTransaction).Frames[1].Mode)
	out, err := json.Marshal(tx)
	require.NoError(t, err)
	require.Contains(t, string(out), `"nonceKeys":[]`)
	decoded, err := UnmarshalTransactionFromJSON(out)
	require.NoError(t, err)
	require.Equal(t, tx.Hash(), decoded.Hash())
	for _, keys := range []string{`["0x0"]`, `null`, `"0x0"`} {
		invalid := bytes.Replace(out, []byte(`"nonceKeys":[]`), []byte(`"nonceKeys":`+keys), 1)
		_, err := UnmarshalTransactionFromJSON(invalid)
		require.Error(t, err, keys)
	}
}

func TestFrameJSONRejectsUnknownMode(t *testing.T) {
	t.Parallel()
	var frame Frame
	for _, mode := range []string{"0x4", "0x104"} {
		input := `{"mode":"` + mode + `","flags":"0x0","target":null,"executionGas":"0x0","stateGas":"0x0","value":"0x0","data":"0x"}`
		require.EqualError(t, json.Unmarshal([]byte(input), &frame), "invalid frame mode or flags", mode)
	}
}

func TestFrameTransactionBlobWrapper(t *testing.T) {
	t.Parallel()
	tx := &FrameTransaction{Frames: []Frame{{}}, BlobVersionedHashes: []common.Hash{{1}}}
	payload, err := rlp.EncodeToBytes([]any{(*frameTransactionRLP)(tx), uint64(1), Blobs{{}}, BlobKzgs{{}}, make(KZGProofs, 128)})
	require.NoError(t, err)
	wrapped := append([]byte{FrameTxType}, payload...)
	decoded, err := DecodeWrappedTransaction(wrapped)
	require.NoError(t, err)
	require.Equal(t, tx.Hash(), decoded.Hash())
	require.IsType(t, tx, decoded.Unwrap())
	var canonical bytes.Buffer
	require.NoError(t, decoded.MarshalBinary(&canonical))
	plain, err := DecodeTransaction(canonical.Bytes())
	require.NoError(t, err)
	require.Equal(t, tx.Hash(), plain.Hash())
	tx.BlobVersionedHashes = nil
	canonical.Reset()
	require.NoError(t, tx.MarshalBinary(&canonical))
	plain, err = DecodeWrappedTransaction(canonical.Bytes())
	require.NoError(t, err)
	require.IsType(t, tx, plain)
}

func TestFrameTransactionUnwrapSidecar(t *testing.T) {
	tx := &FrameTransaction{Frames: []Frame{{}}, BlobVersionedHashes: []common.Hash{{1}}}
	wrapper := &FrameTxWrapper{FrameTransaction: tx, WrapperVersion: 1, Blobs: Blobs{{}}, Commitments: BlobKzgs{{}}, Proofs: make(KZGProofs, 128)}
	var wrapped, canonical bytes.Buffer
	require.NoError(t, wrapper.MarshalBinaryWrapped(&wrapped))
	require.NoError(t, tx.MarshalBinary(&canonical))
	plain, err := UnwrapTxPlayloadRlp(wrapped.Bytes())
	require.NoError(t, err)
	require.Len(t, plain, canonical.Len())
	require.Equal(t, canonical.Bytes(), plain)
	plain, err = UnwrapTxPlayloadRlp(canonical.Bytes())
	require.NoError(t, err)
	require.Equal(t, canonical.Bytes(), plain)
}

func TestFrameTransactionCopySidecar(t *testing.T) {
	tx := &FrameTxWrapper{FrameTransaction: &FrameTransaction{Frames: []Frame{{}}, BlobVersionedHashes: []common.Hash{{1}}}, WrapperVersion: 1, Blobs: Blobs{{}}, Commitments: BlobKzgs{{}}, Proofs: make(KZGProofs, 128)}
	copied := CopyTxs(Transactions{tx})
	require.IsType(t, tx, copied[0])
	wrapper := copied[0].(*FrameTxWrapper)
	require.Equal(t, byte(1), wrapper.WrapperVersion)
	wrapper.Blobs[0][0] = 1
	require.Zero(t, tx.Blobs[0][0])
}
