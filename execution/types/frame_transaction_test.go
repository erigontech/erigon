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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"math"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestFrameTransactionEncoding(t *testing.T) {
	t.Parallel()
	sender := common.HexToAddress("0x1234567890123456789012345678901234567890")
	payload, err := rlp.EncodeToBytes([]any{
		uint64(1),
		[]uint64{1, 2},
		uint64(7), sender,
		[]any{[]any{uint64(1), uint64(3), []byte{}, []uint64{100, 0}, uint64(0), []byte{}}},
		[]any{},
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

func TestFrameTransactionEncodingSize(t *testing.T) {
	maxInt := *new(uint256.Int).SetAllOne()
	for _, tc := range []struct {
		name string
		tx   *FrameTransaction
	}{
		{"empty", &FrameTransaction{}},
		{"zero fields", &FrameTransaction{
			NonceKeys:           nil,
			Frames:              []Frame{{}},
			Signatures:          []FrameSignature{{}},
			BlobVersionedHashes: []common.Hash{{}},
		}},
		{"integer boundaries", &FrameTransaction{
			ChainID:   maxInt,
			NonceKeys: []uint256.Int{{1}, {127}, {128}, {255}, {256}, maxInt},
			Nonce:     math.MaxUint64,
			Frames: []Frame{
				{Mode: 127, Flags: 128, Limits: mdgas.MdGas{Execution: 127, State: 128}, Value: *uint256.NewInt(127), Data: []byte{0}},
				{Mode: 255, Flags: 255, Target: new(common.Address), Limits: mdgas.MdGas{Execution: 255, State: 256}, Value: *uint256.NewInt(128), Data: []byte{127}},
				{Limits: mdgas.MdGas{Execution: math.MaxUint64, State: math.MaxUint64}, Value: maxInt, Data: []byte{128}},
			},
			Signatures: []FrameSignature{
				{Scheme: 127, Signer: []byte{0}, Message: []byte{127}, Signature: []byte{128}},
				{Scheme: 128, Signature: make([]byte, 65)},
				{Scheme: 255, Signer: make([]byte, 20), Message: make([]byte, 32), Signature: make([]byte, 128)},
			},
			Fees:                FrameFees{TipCap: maxInt, MaxFee: maxInt},
			BlobVersionedHashes: []common.Hash{{1}, {1, 2}},
		}},
		{"maximum counts", &FrameTransaction{
			NonceKeys:  frameNonceKeysAtBit(FrameMaxNonceKeys, 255),
			Frames:     make([]Frame, FrameMaxCount),
			Signatures: make([]FrameSignature, FrameMaxCount),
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
			Frames:     []Frame{{Data: data}},
			Signatures: []FrameSignature{{Signer: data, Message: data, Signature: data}},
		}
		var encoded bytes.Buffer
		require.NoError(t, tx.MarshalBinary(&encoded))
		require.Equal(t, encoded.Len(), tx.EncodingSize(), "data length %d", size)
	}
}

func TestFrameTransactionNonceKeys(t *testing.T) {
	for name, keys := range map[string][]uint256.Int{
		"too many":   make([]uint256.Int, 17),
		"duplicate":  {{1}, {1}},
		"descending": {{2}, {1}},
	} {
		t.Run(name, func(t *testing.T) {
			tx := &FrameTransaction{NonceKeys: keys, Frames: []Frame{{}}}
			require.Error(t, tx.Validate())
			var data bytes.Buffer
			require.NoError(t, tx.MarshalBinary(&data))
			decoded, err := DecodeTransaction(data.Bytes())
			require.NoError(t, err)
			require.Error(t, decoded.(*FrameTransaction).Validate())

			tx.BlobVersionedHashes = []common.Hash{{1}}
			wrapped := &FrameTxWrapper{FrameTransaction: tx, WrapperVersion: 1, Blobs: Blobs{{}}, Commitments: BlobKzgs{{}}, Proofs: make(KZGProofs, 128)}
			data.Reset()
			require.NoError(t, wrapped.MarshalBinaryWrapped(&data))
			_, err = DecodeWrappedTransaction(data.Bytes())
			require.Error(t, err, "wrapped frames must enforce the same nonce-key rules")
		})
	}
}

func TestFrameTransactionNonceDomains(t *testing.T) {
	for _, test := range []struct {
		name          string
		keys          []uint256.Int
		nonce         uint64
		legacy, valid bool
	}{
		{"account", nil, 0, true, true},
		{"zero key", []uint256.Int{{}}, 0, false, true},
		{"zero and another key", []uint256.Int{{}, {1}}, 0, false, true},
		{"single use", []uint256.Int{{}}, math.MaxUint64, false, true},
		{"exhausted account", nil, math.MaxUint64, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			tx := &FrameTransaction{NonceKeys: test.keys, Nonce: test.nonce, Frames: []Frame{{}}}
			require.Equal(t, test.legacy, tx.UsesLegacyNonce())
			var encoded bytes.Buffer
			require.NoError(t, tx.MarshalBinary(&encoded))
			decoded, err := DecodeTransaction(encoded.Bytes())
			require.NoError(t, err)
			if test.valid {
				require.NoError(t, decoded.(*FrameTransaction).Validate())
			} else {
				require.Error(t, decoded.(*FrameTransaction).Validate())
			}
		})
	}
}

func TestFrameTransactionSingleUseNonceGas(t *testing.T) {
	tx := &FrameTransaction{NonceKeys: []uint256.Int{{}}, Nonce: math.MaxUint64, Frames: []Frame{{}}}
	intrinsic, floor, _, err := tx.GasLimits()
	require.NoError(t, err)
	// The selected key still pays for calldata and access; the single-use sequence is unpriced.
	require.EqualValues(t, 12_000+475+2*16+12_100, intrinsic)
	require.EqualValues(t, 12_000+475+2*64+12_100, floor)
}

func TestFrameTransactionElidedSignatureGas(t *testing.T) {
	for _, message := range [][]byte{nil, bytes.Repeat([]byte{1}, 32)} {
		tx := FrameTransaction{Frames: []Frame{{}}, Signatures: []FrameSignature{{Message: message, Signature: []byte{0, 0}}}}
		intrinsic, _, _, err := tx.GasLimits()
		require.NoError(t, err)
		want := uint64(12_000 + 475 + 2*16 + 100 + 2*16)
		if message != nil {
			want = 12_000 + 475 + 2*16 + 100 + 32*16 + 2*4
		}
		require.Equal(t, want, intrinsic)
	}
}

func TestFrameTransactionConstraints(t *testing.T) {
	t.Parallel()
	expiry := common.HexToAddress("0x81413f0cF12e9b6a49B1D0439E081c577D57FfFf")
	tests := map[string]func(*FrameTransaction){
		"chain ID":                  func(tx *FrameTransaction) { tx.ChainID.SetUint64(2) },
		"empty frames":              func(tx *FrameTransaction) { tx.Frames = nil },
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
			tx := FrameTransaction{NonceKeys: nil, ChainID: *uint256.NewInt(1), Frames: []Frame{{Mode: 1, Flags: 3, Limits: mdgas.MdGas{Execution: 100}}}}
			rules := &chain.Rules{IsBogota: true, ChainID: uint256.NewInt(1)}
			_, err := tx.AsMessage(Signer{}, nil, rules)
			require.NoError(t, err)
			mutate(&tx)
			_, err = tx.AsMessage(Signer{}, nil, rules)
			require.Error(t, err)
		})
	}
}

func signedFrameTransaction(t testing.TB, scheme uint8, data []byte) (*FrameTransaction, []byte) {
	t.Helper()
	tx := &FrameTransaction{NonceKeys: nil, ChainID: *uint256.NewInt(1), Frames: []Frame{{Data: data}}, Signatures: []FrameSignature{{Scheme: scheme}}}
	var highS []byte
	if scheme == FrameSignatureSecp256k1 {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		tx.SenderAddress = crypto.PubkeyToAddress(key.PublicKey)
		tx.Signatures[0].Signature = make([]byte, 65)
		hash := tx.SigningHash(nil)
		sig, err := crypto.Sign(hash[:], key)
		require.NoError(t, err)
		tx.Signatures[0].Signature = append([]byte{sig[64]}, sig[:64]...)
		highS = bytes.Clone(tx.Signatures[0].Signature)
		new(big.Int).Sub(key.Curve.Params().N, new(big.Int).SetBytes(sig[32:64])).FillBytes(highS[33:])
	} else {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		pub := make([]byte, 64)
		key.X.FillBytes(pub[:32])
		key.Y.FillBytes(pub[32:])
		tx.SenderAddress = common.BytesToAddress(crypto.Keccak256(pub)[12:])
		tx.Signatures[0].Signature = make([]byte, 128)
		hash := tx.SigningHash(nil)
		r, s, err := ecdsa.Sign(rand.Reader, key, hash[:])
		require.NoError(t, err)
		n := key.Curve.Params().N
		if s.Cmp(new(big.Int).Rsh(new(big.Int).Set(n), 1)) > 0 {
			s.Sub(n, s)
		}
		sig := make([]byte, 128)
		r.FillBytes(sig[:32])
		s.FillBytes(sig[32:64])
		copy(sig[64:], pub)
		tx.Signatures[0].Signature = sig
		highS = bytes.Clone(sig)
		new(big.Int).Sub(n, s).FillBytes(highS[32:64])
	}
	return tx, highS
}

func TestFrameTransactionSignatureValidation(t *testing.T) {
	t.Parallel()
	rules := &chain.Rules{IsBogota: true, ChainID: uint256.NewInt(1)}
	for _, scheme := range []uint8{FrameSignatureSecp256k1, FrameSignatureP256} {
		t.Run(string(rune('0'+scheme)), func(t *testing.T) {
			tx, highS := signedFrameTransaction(t, scheme, nil)
			tx.Hash()
			_, err := tx.AsMessage(Signer{}, nil, rules)
			require.NoError(t, err)
			valid := tx.Signatures[0].Signature
			tx.Signatures[0].Signature = highS
			_, err = tx.AsMessage(Signer{}, nil, rules)
			require.Error(t, err, "high-s signatures must fail")
			tx.Signatures[0].Signature = valid
			_, err = tx.AsMessage(Signer{}, nil, rules)
			require.NoError(t, err)
		})
	}
}

func TestFrameTransactionSignatureValidationAfterMutation(t *testing.T) {
	t.Parallel()
	for name, mutate := range map[string]func(*FrameTransaction){
		"nonce":           func(tx *FrameTransaction) { tx.Nonce++ },
		"data":            func(tx *FrameTransaction) { tx.Frames[0].Data = []byte{1} },
		"sender":          func(tx *FrameTransaction) { tx.SenderAddress[0] ^= 1 },
		"signer":          func(tx *FrameTransaction) { tx.Signatures[0].Signer = make([]byte, 20) },
		"message":         func(tx *FrameTransaction) { tx.Signatures[0].Message = bytes.Repeat([]byte{1}, 32) },
		"signature bytes": func(tx *FrameTransaction) { tx.Signatures[0].Signature[0] ^= 1 },
	} {
		t.Run(name, func(t *testing.T) {
			tx, _ := signedFrameTransaction(t, FrameSignatureSecp256k1, nil)
			tx.Hash()
			require.NoError(t, tx.Validate())
			mutate(tx)
			require.ErrorContains(t, tx.Validate(), "invalid frame signature 0")
		})
	}
}

func TestFrameTransactionConcurrentValidation(t *testing.T) {
	for _, scheme := range []uint8{FrameSignatureSecp256k1, FrameSignatureP256} {
		t.Run(string(rune('0'+scheme)), func(t *testing.T) {
			tx, _ := signedFrameTransaction(t, scheme, nil)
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
		})
	}
}

func TestFrameTransactionExplicitSignatureMutation(t *testing.T) {
	for _, scheme := range []uint8{FrameSignatureSecp256k1, FrameSignatureP256} {
		t.Run(string(rune('0'+scheme)), func(t *testing.T) {
			tx, _ := signedFrameTransaction(t, scheme, nil)
			hash := tx.SigningHash(nil)
			tx.Signatures[0].Message = hash[:]
			require.NoError(t, tx.Validate())
			tx.Nonce++
			require.NoError(t, tx.Validate(), "explicit-message signatures do not bind the transaction nonce")
			tx.Signatures[0].Message[0] ^= 1
			require.ErrorContains(t, tx.Validate(), "invalid frame signature 0")
			tx.Signatures[0].Message[0] ^= 1
			require.NoError(t, tx.Validate())
			tx.Signatures[0].Signature[0] ^= 1
			require.ErrorContains(t, tx.Validate(), "invalid frame signature 0")
		})
	}
}

func TestFrameTransactionCachedArbitrarySignatureMutation(t *testing.T) {
	t.Parallel()
	tx, _ := signedFrameTransaction(t, FrameSignatureSecp256k1, nil)
	hash := tx.SigningHash(nil)
	tx.Signatures[0].Message = hash[:]
	tx.Signatures = append(tx.Signatures, FrameSignature{Scheme: FrameSignatureArbitrary})
	require.NoError(t, tx.Validate())
	tx.Signatures[1].Signer = make([]byte, 20)
	require.EqualError(t, tx.Validate(), "invalid frame signature 1: arbitrary signature has signer")
}

func TestFrameTransactionMalformedSignature(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		sig  FrameSignature
		want string
	}{
		"scheme":           {FrameSignature{Scheme: 3}, "unknown scheme"},
		"signer length":    {FrameSignature{Signer: []byte{1}}, "invalid signer length"},
		"arbitrary signer": {FrameSignature{Signer: make([]byte, 20)}, "arbitrary signature has signer"},
		"message length":   {FrameSignature{Message: []byte{1}}, "invalid message length"},
		"zero message":     {FrameSignature{Message: make([]byte, 32)}, "zero message digest"},
		"secp length":      {FrameSignature{Scheme: 1}, "invalid signature length"},
		"p256 length":      {FrameSignature{Scheme: 2}, "invalid signature length"},
		"secp scalars":     {FrameSignature{Scheme: 1, Signature: make([]byte, 65)}, "signature verification failed"},
		"p256 scalars":     {FrameSignature{Scheme: 2, Signature: make([]byte, 128)}, "signature verification failed"},
	} {
		t.Run(name, func(t *testing.T) {
			tx := FrameTransaction{NonceKeys: nil, Frames: []Frame{{}}, Signatures: []FrameSignature{test.sig}}
			_, err := tx.AsMessage(Signer{}, nil, &chain.Rules{IsBogota: true, ChainID: new(uint256.Int)})
			require.EqualError(t, err, "invalid frame signature 0: "+test.want)
		})
	}
}

func TestFrameTransactionAsMessage(t *testing.T) {
	t.Parallel()
	tx := FrameTransaction{
		NonceKeys: nil,
		ChainID:   *uint256.NewInt(1), SenderAddress: common.HexToAddress("0x1234"),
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
	tx := FrameTransaction{NonceKeys: nil, SenderAddress: FrameExpiryVerifier, Frames: []Frame{{Mode: FrameVerify, Flags: FrameApproveBoth}}}
	require.NoError(t, tx.Validate())
}

func TestFrameTransactionGasLimit(t *testing.T) {
	t.Parallel()
	t.Run("keyed nonce access", func(t *testing.T) {
		tx := FrameTransaction{NonceKeys: []uint256.Int{{1}, {2}}, Nonce: 128, Frames: []Frame{{}}}
		intrinsic, floor, limits, err := tx.GasLimits()
		require.NoError(t, err)
		require.Equal(t, uint64(12_000+475+5*16+2*12_100), intrinsic)
		require.Equal(t, uint64(12_000+475+5*64+2*12_100), floor)
		require.Equal(t, floor, limits.Execution)
	})
	t.Run("intrinsic", func(t *testing.T) {
		tx := FrameTransaction{
			NonceKeys:  nil,
			Frames:     []Frame{{Limits: mdgas.MdGas{Execution: 10_000, State: 1_000}, Data: []byte{0, 1}}},
			Signatures: []FrameSignature{{Signature: []byte{0, 2}}},
		}
		require.Equal(t, uint64(12_000+475+32+52+100+10_000+1_000), tx.GetGasLimit())
	})
	t.Run("calldata floor", func(t *testing.T) {
		tx := FrameTransaction{
			NonceKeys: nil,
			Frames:    []Frame{{Limits: mdgas.MdGas{Execution: 100, State: 1_000}, Data: make([]byte, 100)}},
		}
		require.Equal(t, uint64(12_000+475+102*64+1_000), tx.GetGasLimit())
	})
	t.Run("value transfer", func(t *testing.T) {
		target := common.HexToAddress("0x1234")
		tx := FrameTransaction{
			NonceKeys: nil,
			Frames:    []Frame{{Mode: 2, Target: &target, Value: *uint256.NewInt(1)}},
		}
		require.Equal(t, uint64(12_000+475+128+6_000), tx.GetGasLimit())
		tx.Frames[0].Target = nil
		require.Equal(t, uint64(12_000+475+128), tx.GetGasLimit())
	})
}

func frameNonceKeysAtBit(count int, bit uint) []uint256.Int {
	keys := make([]uint256.Int, count)
	for i := range keys {
		keys[i].Lsh(uint256.NewInt(1), bit)
		keys[i].AddUint64(&keys[i], uint64(i))
	}
	return keys
}

func TestFrameTransactionNonceGasMatchesRLP(t *testing.T) {
	keys255 := frameNonceKeysAtBit(8, 240)
	keys255[0].Rsh(&keys255[0], 8)
	for _, tc := range []struct {
		name string
		keys []uint256.Int
	}{
		{"empty", nil},
		{"zero key", []uint256.Int{{}}},
		{"single byte", []uint256.Int{{1}, {127}}},
		{"prefixed integer", []uint256.Int{{128}, {255}, {256}}},
		{"full width", []uint256.Int{*new(uint256.Int).SetAllOne()}},
		{"list payload 55", []uint256.Int{*new(uint256.Int).Lsh(uint256.NewInt(1), 160), *new(uint256.Int).Lsh(uint256.NewInt(1), 248)}},
		{"list payload 56", []uint256.Int{*new(uint256.Int).Lsh(uint256.NewInt(1), 168), *new(uint256.Int).Lsh(uint256.NewInt(1), 248)}},
		{"list payload 255", keys255},
		{"list payload 256", frameNonceKeysAtBit(8, 240)},
		{"maximum key count", frameNonceKeysAtBit(FrameMaxNonceKeys, 255)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encodedKeys, err := rlp.EncodeToBytes(tc.keys)
			require.NoError(t, err)
			for _, nonce := range []uint64{0, 1, 127, 128, 255, 256, 1 << 32, math.MaxUint64} {
				tx := FrameTransaction{NonceKeys: tc.keys, Nonce: nonce, Frames: []Frame{{}}}
				encoded := encodedKeys
				if tx.UsesLegacyNonce() || nonce != math.MaxUint64 {
					encoded = rlp.AppendUint64(encodedKeys, nonce)
				}
				args := mdgas.FrameIntrinsicGasCalcArgs{
					FramesLen: 1, DataLen: uint64(len(encoded)),
					DataNonZeroLen: uint64(len(encoded) - bytes.Count(encoded, []byte{0})),
				}
				if !tx.UsesLegacyNonce() {
					args.KeyedNoncesLen = uint64(len(tc.keys))
				}
				want := mdgas.CalcFrameIntrinsicGas(args)
				intrinsic, floor, limits, err := tx.GasLimits()
				require.NoError(t, err)
				require.Equal(t, want.ExecutionGas, intrinsic, "nonce %d", nonce)
				require.Equal(t, want.FloorGasCost, floor, "nonce %d", nonce)
				require.Equal(t, max(intrinsic, floor), limits.Execution)
			}
		})
	}
}

func TestFrameTransactionGasLimitsNoAllocations(t *testing.T) {
	for _, keys := range [][]uint256.Int{{{}}, frameNonceKeysAtBit(FrameMaxNonceKeys, 255)} {
		tx := FrameTransaction{NonceKeys: keys, Nonce: math.MaxUint64, Frames: []Frame{{}}}
		allocs := testing.AllocsPerRun(100, func() {
			if _, _, _, err := tx.GasLimits(); err != nil {
				t.Fatal(err)
			}
		})
		require.Zero(t, allocs, "key count %d", len(keys))
	}
}

func TestFrameTransactionSigningHash(t *testing.T) {
	t.Parallel()
	sender := common.HexToAddress("0x1234567890123456789012345678901234567890")
	explicitMessage := bytes.Repeat([]byte{1}, 32)
	fields := []any{
		uint64(1),
		[]uint64{1, 2},
		uint64(7), sender,
		[]any{[]any{uint64(1), uint64(3), []byte{}, []uint64{100, 0}, uint64(0), []byte{}}},
		[]any{
			[]any{uint64(0), []byte{}, []byte{}, []byte{1, 2, 3}},
			[]any{uint64(0), []byte{}, explicitMessage, []byte{4, 5}},
		},
		[]uint64{20, 2},
		[]common.Hash{},
	}
	payload, err := rlp.EncodeToBytes(fields)
	require.NoError(t, err)
	encoded := append([]byte{0x06}, payload...)
	txn, err := DecodeTransaction(encoded)
	require.NoError(t, err)
	fields[5] = []any{
		[]any{uint64(0), []byte{}, []byte{}, uint64(3)},
		[]any{uint64(0), []byte{}, explicitMessage, []byte{4, 5}},
	}
	elided, err := rlp.EncodeToBytes(fields)
	require.NoError(t, err)
	expected := crypto.Keccak256Hash(append([]byte{0x06}, elided...))
	require.Equal(t, expected, txn.SigningHash(txn.GetChainID()))
	require.Equal(t, crypto.Keccak256Hash(encoded), txn.Hash())
	var binary bytes.Buffer
	require.NoError(t, txn.MarshalBinary(&binary))
	require.Equal(t, encoded, binary.Bytes())
}

func TestFrameTransactionSigner(t *testing.T) {
	t.Parallel()
	tx := &FrameTransaction{NonceKeys: nil, ChainID: *uint256.NewInt(1), SenderAddress: common.HexToAddress("0x1234"), Frames: []Frame{{}}}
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
	tx, highS := signedFrameTransaction(t, FrameSignatureSecp256k1, nil)
	tx.Signatures[0].Signature = highS
	signer := LatestSignerForChainID(&tx.ChainID)

	from, err := tx.Sender(*signer)
	require.NoError(t, err)
	require.Equal(t, tx.SenderAddress, from.Value())
	from, err = signer.Sender(tx)
	require.NoError(t, err)
	require.Equal(t, tx.SenderAddress, from.Value())

	require.ErrorContains(t, tx.Validate(), "invalid frame signature 0")
	_, err = tx.AsMessage(*signer, nil, &chain.Rules{IsBogota: true, ChainID: &tx.ChainID})
	require.ErrorContains(t, err, "invalid frame signature 0")
}

func TestFrameTransactionJSON(t *testing.T) {
	t.Parallel()
	input := []byte(`{"type":"0x6","chainId":"0x1","nonce":"0x7","nonceKeys":["0x1","0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"],"sender":"0x0000000000000000000000000000000000001234","frames":[{"mode":"0x1","flags":"0x3","target":null,"gasLimit":"0x64","stateGasLimit":"0x0","value":"0x0","data":"0x0102"},{"mode":"0x3","flags":"0x0","target":null,"gasLimit":"0x64","stateGasLimit":"0x0","value":"0x0","data":"0x0304"}],"signatures":[{"scheme":"0x0","signer":"0x","msg":"0x","signature":"0xaabb"}],"maxPriorityFeePerGas":"0x2","maxFee":"0x14","blobVersionedHashes":[]}`)
	tx, err := UnmarshalTransactionFromJSON(input)
	require.NoError(t, err)
	require.Equal(t, uint64(7), tx.GetNonce())
	require.Equal(t, []byte{1, 2}, tx.(*FrameTransaction).Frames[0].Data)
	require.Len(t, tx.(*FrameTransaction).Frames, 2)
	require.EqualValues(t, FrameAssert, tx.(*FrameTransaction).Frames[1].Mode)
	require.Equal(t, []uint256.Int{{1}, *new(uint256.Int).SetAllOne()}, tx.(*FrameTransaction).NonceKeys)
	out, err := json.Marshal(tx)
	require.NoError(t, err)
	decoded, err := UnmarshalTransactionFromJSON(out)
	require.NoError(t, err)
	require.Equal(t, tx.Hash(), decoded.Hash())
}

func TestFrameJSONRejectsUnknownMode(t *testing.T) {
	t.Parallel()
	var frame Frame
	require.EqualError(t, json.Unmarshal([]byte(`{"mode":"0x4"}`), &frame), "invalid frame mode or flags")
}

func TestFrameTransactionBlobWrapper(t *testing.T) {
	t.Parallel()
	tx := &FrameTransaction{NonceKeys: nil, Frames: []Frame{{}}, BlobVersionedHashes: []common.Hash{{1}}}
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
	tx := &FrameTransaction{NonceKeys: nil, Frames: []Frame{{}}, BlobVersionedHashes: []common.Hash{{1}}}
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
	tx := &FrameTxWrapper{FrameTransaction: &FrameTransaction{NonceKeys: nil, Frames: []Frame{{}}, BlobVersionedHashes: []common.Hash{{1}}}, WrapperVersion: 1, Blobs: Blobs{{}}, Commitments: BlobKzgs{{}}, Proofs: make(KZGProofs, 128)}
	copied := CopyTxs(Transactions{tx})
	require.IsType(t, tx, copied[0])
	wrapper := copied[0].(*FrameTxWrapper)
	require.Equal(t, byte(1), wrapper.WrapperVersion)
	wrapper.Blobs[0][0] = 1
	require.Zero(t, tx.Blobs[0][0])
}

func TestFrameTransactionJSONRequiresNonceKeys(t *testing.T) {
	tx := FrameTransaction{Frames: []Frame{{}}}
	encoded, err := json.Marshal(&tx)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &fields))
	require.JSONEq(t, "[]", string(fields["nonceKeys"]))
	var decoded FrameTransaction
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.True(t, decoded.UsesLegacyNonce())

	delete(fields, "nonceKeys")
	encoded, err = json.Marshal(fields)
	require.NoError(t, err)
	require.ErrorContains(t, json.Unmarshal(encoded, new(FrameTransaction)), "missing required frame transaction field")

	fields["nonceKeys"] = json.RawMessage("null")
	encoded, err = json.Marshal(fields)
	require.NoError(t, err)
	require.ErrorContains(t, json.Unmarshal(encoded, new(FrameTransaction)), "missing required frame transaction field")
}
