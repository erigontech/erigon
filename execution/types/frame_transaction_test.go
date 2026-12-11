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
	"encoding/binary"
	"encoding/json"
	"math"
	"math/big"
	"os"
	"slices"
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
	original := &FrameTransaction{
		ChainID: *uint256.NewInt(1), Nonce: 7, SenderAddress: sender,
		Frames: []Frame{{Mode: FrameVerify, Flags: FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}}},
		Fees:   FrameFees{MaxFee: *uint256.NewInt(20), TipCap: *uint256.NewInt(2)},
	}
	var wire bytes.Buffer
	require.NoError(t, original.MarshalBinary(&wire))
	encoded := wire.Bytes()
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
	var fromList FrameTransaction
	require.NoError(t, rlp.DecodeBytes(enveloped.Bytes(), &fromList))
	require.Equal(t, txn.Hash(), fromList.Hash())
}

func TestFrameZeroTarget(t *testing.T) {
	sender := common.Address{1}
	tx := &FrameTransaction{SenderAddress: sender, Frames: []Frame{{Mode: FrameSender, Value: *uint256.NewInt(1)}}}
	wantWire, err := tx.appendSSZ(nil)
	require.NoError(t, err)
	wantHash := tx.SigningHash(nil)
	wantLimits := tx.GetGasLimit()

	tx.Frames[0].Target = new(common.Address)
	require.Equal(t, sender, tx.Frames[0].ResolvedTarget(sender))
	require.Equal(t, wantLimits, tx.GetGasLimit())
	require.Equal(t, wantHash, tx.SigningHash(nil))
	wire, err := tx.appendSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, wantWire, wire)
	var decoded FrameTransaction
	require.NoError(t, decoded.decodeSSZ(wire))
	require.Nil(t, decoded.Frames[0].Target)
}

func TestFrameTransactionRequiresEmptyNonceKeys(t *testing.T) {
	payload, err := (&FrameTransaction{Frames: []Frame{{}}}).appendSSZ(nil)
	require.NoError(t, err)
	const start = 8 + 1 // two transaction offsets and the payload selector
	const framesAt = start + framePayloadFixed
	for _, count := range []int{1, 2} {
		keys := make([]byte, 32*count)
		data := slices.Concat(payload[:framesAt], keys, payload[framesAt:])
		for _, at := range []int{4, start + 64, start + framePayloadFixed - 4} {
			binary.LittleEndian.PutUint32(data[at:], binary.LittleEndian.Uint32(data[at:])+uint32(len(keys)))
		}
		_, err = DecodeTransaction(append([]byte{FrameTxType}, data...))
		require.ErrorContains(t, err, "nonce keys")
	}
}

func TestFrameTransactionExhaustedNonce(t *testing.T) {
	tx := &FrameTransaction{Nonce: math.MaxUint64, Frames: []Frame{{}}, BlobVersionedHashes: []common.Hash{{1}}}
	var bare bytes.Buffer
	require.NoError(t, tx.MarshalBinary(&bare))
	decoded, err := DecodeTransaction(bare.Bytes())
	require.NoError(t, err)
	require.ErrorContains(t, decoded.(*FrameTransaction).Validate(), "nonce has max value")

	wrapper := FrameTxWrapper{FrameTransaction: tx, WrapperVersion: 1, Blobs: Blobs{{}}, Commitments: BlobKzgs{{}}, Proofs: make(KZGProofs, 128)}
	var network bytes.Buffer
	require.NoError(t, wrapper.MarshalBinaryWrapped(&network))
	_, err = DecodeWrappedTransaction(network.Bytes())
	require.ErrorContains(t, err, "nonce has max value")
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
	// SSZ offsets have fixed width regardless of the data length.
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
	claim := FrameClaim{Verifier: common.Address{1}, Key: common.Hash{1}, Message: common.Hash{2}}
	// Each witness byte costs 16 gas even when zero.
	const wantIntrinsic = 12_000 + 475 + (62*4 + 2*16) + 2*16
	for _, witness := range [][]byte{{0, 0}, {0xff, 0xff}} {
		tx := FrameTransaction{Frames: []Frame{claim.ProofFrame(witness, 0)}}
		require.NoError(t, tx.Validate())
		intrinsic, _, _, err := tx.GasLimits()
		require.NoError(t, err)
		require.EqualValuesf(t, wantIntrinsic, intrinsic, "witness=%x", witness)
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

func signedFrameTransaction(t testing.TB, verifier common.Address, data []byte) (*FrameTransaction, []byte) {
	t.Helper()
	tx := &FrameTransaction{ChainID: *uint256.NewInt(1), Frames: []Frame{{}, {Data: data}}}
	setProof := func(size int, gas uint64) {
		tx.Frames[0] = (FrameClaim{Verifier: verifier, Key: common.BytesToHash(tx.SenderAddress[:])}).ProofFrame(make([]byte, size), gas)
	}
	var highS []byte
	if verifier == FrameSecp256k1Verifier {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		tx.SenderAddress = crypto.PubkeyToAddress(key.PublicKey)
		setProof(65, 3100)
		hash := tx.SigningHash(nil)
		sig, err := crypto.Sign(hash[:], key)
		require.NoError(t, err)
		copy(tx.Frames[0].Data[64:], append([]byte{sig[64]}, sig[:64]...))
		highS = bytes.Clone(tx.Frames[0].Data[64:])
		new(big.Int).Sub(key.Curve.Params().N, new(big.Int).SetBytes(sig[32:64])).FillBytes(highS[33:])
	} else {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		pub := make([]byte, 64)
		key.X.FillBytes(pub[:32])
		key.Y.FillBytes(pub[32:])
		tx.SenderAddress = common.BytesToAddress(crypto.Keccak256(pub)[12:])
		setProof(128, 7000)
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
		copy(tx.Frames[0].Data[64:], sig)
		highS = bytes.Clone(sig)
		new(big.Int).Sub(n, s).FillBytes(highS[32:64])
	}
	return tx, highS
}

func TestFrameTransactionSignatureValidation(t *testing.T) {
	t.Parallel()
	rules := &chain.Rules{IsBogota: true, ChainID: uint256.NewInt(1)}
	for _, scheme := range []common.Address{FrameSecp256k1Verifier, FrameP256Verifier} {
		t.Run(scheme.Hex(), func(t *testing.T) {
			tx, highS := signedFrameTransaction(t, scheme, nil)
			tx.Hash()
			_, err := tx.AsMessage(Signer{}, nil, rules)
			require.NoError(t, err)
			valid := bytes.Clone(tx.Frames[0].Data[64:])
			copy(tx.Frames[0].Data[64:], highS)
			_, err = tx.AsMessage(Signer{}, nil, rules)
			require.Error(t, err, "high-s signatures must fail")
			copy(tx.Frames[0].Data[64:], valid)
			_, err = tx.AsMessage(Signer{}, nil, rules)
			require.NoError(t, err)
			tx.Frames[0].Limits.Execution--
			_, err = tx.AsMessage(Signer{}, nil, rules)
			require.ErrorContains(t, err, "verification frame 0 failed: insufficient execution gas")
		})
	}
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
			tx, _ := signedFrameTransaction(t, FrameSecp256k1Verifier, nil)
			tx.Hash()
			require.NoError(t, tx.Validate())
			mutate(tx)
			require.ErrorContains(t, tx.Validate(), "verification frame 0 failed: invalid native proof")
		})
	}
}

func TestFrameTransactionConcurrentValidation(t *testing.T) {
	for _, scheme := range []common.Address{FrameSecp256k1Verifier, FrameP256Verifier} {
		t.Run(scheme.Hex(), func(t *testing.T) {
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
	for _, scheme := range []common.Address{FrameSecp256k1Verifier, FrameP256Verifier} {
		t.Run(scheme.Hex(), func(t *testing.T) {
			tx, _ := signedFrameTransaction(t, scheme, nil)
			hash := tx.SigningHash(nil)
			copy(tx.Frames[0].Data[32:64], hash[:])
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
		})
	}
}

func TestFrameTransactionNativeProofCache(t *testing.T) {
	explicitProof := func(verifier common.Address) Frame {
		tx, _ := signedFrameTransaction(t, verifier, nil)
		message := tx.SigningHash(nil)
		copy(tx.Frames[0].Data[32:64], message[:])
		return tx.Frames[0]
	}
	contractProof := (FrameClaim{Verifier: common.Address{1}, Key: common.Hash{1}}).ProofFrame([]byte{1}, 10_000)
	tx := &FrameTransaction{Frames: []Frame{explicitProof(FrameSecp256k1Verifier), contractProof}}
	require.NoError(t, tx.Validate())
	allocs := testing.AllocsPerRun(100, func() {
		tx.Frames[1].Data[64]++
		if err := tx.Validate(); err != nil {
			t.Fatal(err)
		}
	})
	require.Zero(t, allocs, "a contract witness change should reuse the verified native proof")

	tx.Frames = append(tx.Frames, explicitProof(FrameP256Verifier))
	require.NoError(t, tx.Validate())
	last := &tx.Frames[2]
	last.Limits.Execution--
	require.ErrorContains(t, tx.Validate(), "verification frame 2 failed: insufficient execution gas")
	last.Limits.Execution++
	last.Data[64] ^= 1
	require.ErrorContains(t, tx.Validate(), "verification frame 2 failed: invalid native proof")
}

func TestFrameTransactionContractProofValidationNoAllocations(t *testing.T) {
	frame := (FrameClaim{Verifier: common.Address{1}, Key: common.Hash{1}}).ProofFrame([]byte{1}, 10_000)
	tx := &FrameTransaction{Frames: []Frame{frame}}
	allocs := testing.AllocsPerRun(100, func() {
		if err := tx.Validate(); err != nil {
			t.Fatal(err)
		}
	})
	require.Zero(t, allocs)
}

func TestMalformedProofFrames(t *testing.T) {
	valid := FrameClaim{Verifier: common.Address{1}, Key: common.Hash{1}, Message: common.Hash{2}}
	for name, change := range map[string]func(*FrameTransaction){
		"implicit verifier":    func(tx *FrameTransaction) { tx.Frames[0].Target = nil },
		"zero verifier":        func(tx *FrameTransaction) { tx.Frames[0].Target = new(common.Address) },
		"key":                  func(tx *FrameTransaction) { clear(tx.Frames[0].Data[:32]) },
		"length":               func(tx *FrameTransaction) { tx.Frames[0].Data = make([]byte, 63) },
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
	for _, verifier := range []common.Address{FrameSecp256k1Verifier, FrameP256Verifier, FrameLeanSphincsVerifier} {
		t.Run(verifier.Hex(), func(t *testing.T) {
			claim := FrameClaim{Verifier: verifier, Key: common.Hash{1}}
			tx := FrameTransaction{Frames: []Frame{claim.ProofFrame(nil, 20_000)}}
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
	t.Run("calldata floor", func(t *testing.T) {
		tx := FrameTransaction{
			Frames: []Frame{{Limits: mdgas.MdGas{Execution: 100, State: 1_000}, Data: make([]byte, 100)}},
		}
		require.Equal(t, uint64(12_000+475+100*64+1_000), tx.GetGasLimit())
	})
	t.Run("value transfer", func(t *testing.T) {
		target := common.HexToAddress("0x1234")
		tx := FrameTransaction{
			Frames: []Frame{{Mode: 2, Target: &target, Value: *uint256.NewInt(1)}},
		}
		require.Equal(t, uint64(12_000+475+6_000), tx.GetGasLimit())
		tx.Frames[0].Target = nil
		require.Equal(t, uint64(12_000+475), tx.GetGasLimit())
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

func TestFrameProofHashVectors(t *testing.T) {
	// The EIP publishes the raw transactions alongside their signing hashes and IDs.
	// https://github.com/ethereum/EIPs/blob/f3d69cfabc2c65607c8d8dd6847bf38418073f4b/assets/eip-8141/transaction-hash-vectors.json
	data, err := os.ReadFile("testdata/frame-proof-hashes.json")
	require.NoError(t, err)
	var vectors []struct {
		Name                string
		RawTransaction      string
		PayloadRoot, TxRoot common.Hash
		SigHash             common.Hash
		TxHash              common.Hash
	}
	require.NoError(t, json.Unmarshal(data, &vectors))
	require.NotEmpty(t, vectors)
	for _, v := range vectors {
		t.Run(v.Name, func(t *testing.T) {
			raw := common.FromHex(v.RawTransaction)
			tx, err := DecodeTransaction(raw)
			require.NoError(t, err)
			require.Equal(t, v.PayloadRoot, common.Hash(tx.(*FrameTransaction).payloadRoot()))
			require.Equal(t, v.SigHash, tx.SigningHash(nil))
			wantLeaf := append([]byte{FrameTxType}, v.TxRoot[:]...)
			for _, list := range []DerivableList{Transactions{tx}, BinaryTransactions{raw}} {
				var leaf bytes.Buffer
				list.EncodeIndex(0, &leaf)
				require.Equal(t, wantLeaf, leaf.Bytes())
			}
			// The first transaction has RLP key 0x80 and compact leaf path 0x2080.
			beforeFork, err := (BinaryTransactions{raw}).TrieRoot(nil, false)
			require.NoError(t, err)
			require.Equal(t, RlpHash([][]byte{{0x20, 0x80}, raw}), beforeFork)
			wantTrie := RlpHash([][]byte{{0x20, 0x80}, wantLeaf})
			for _, decoded := range []Transactions{nil, {tx}} {
				root, err := (BinaryTransactions{raw}).TrieRoot(decoded, true)
				require.NoError(t, err)
				require.Equal(t, wantTrie, root)
			}
			require.Equal(t, v.TxHash, tx.Hash())
			storedHash, err := TransactionHashFromEncoding(raw)
			require.NoError(t, err)
			require.Equal(t, v.TxHash, storedHash)
			var buf bytes.Buffer
			require.NoError(t, tx.MarshalBinary(&buf))
			require.Equal(t, raw, buf.Bytes())
		})
	}
}

func TestFrameTransactionRejectsNoncanonicalSSZ(t *testing.T) {
	claim := FrameClaim{Verifier: common.Address{1}, Key: common.Hash{2}}
	tx := &FrameTransaction{Frames: []Frame{claim.ProofFrame([]byte{3, 4}, 100), {Mode: FrameVerify}}}
	var wire bytes.Buffer
	require.NoError(t, tx.MarshalBinary(&wire))
	raw := wire.Bytes()
	const payloadStart = 1 + 8 + 1 // type, transaction offsets, payload selector
	const blobOffset = payloadStart + framePayloadFixed - 4
	const frameList = payloadStart + framePayloadFixed
	firstFrame := frameList + int(binary.LittleEndian.Uint32(raw[frameList:]))
	secondFrame := frameList + int(binary.LittleEndian.Uint32(raw[frameList+4:]))
	proofs := 1 + int(binary.LittleEndian.Uint32(raw[5:]))
	// Move the enclosing SSZ offsets with the inserted byte to isolate the malformed field.
	insertByte := func(b []byte, at int, offsets ...int) []byte {
		for _, pos := range offsets {
			binary.LittleEndian.PutUint32(b[pos:], binary.LittleEndian.Uint32(b[pos:])+1)
		}
		return slices.Insert(b, at, byte(0))
	}
	for name, change := range map[string]func([]byte) []byte{
		"outer offset":               func(b []byte) []byte { b[1]++; return b },
		"proofs inside fixed fields": func(b []byte) []byte { binary.LittleEndian.PutUint32(b[5:], 8); return b },
		"unknown payload":            func(b []byte) []byte { b[9]++; return b },
		"unknown frame":              func(b []byte) []byte { b[firstFrame] = 0xff; return b },
		"implicit target selector":   func(b []byte) []byte { b[secondFrame] = 2; return b },
		"proof selector":             func(b []byte) []byte { b[firstFrame] = 3; return b },
		"witness for verify":         func(b []byte) []byte { b[firstFrame+1] = FrameVerify; return b },
		"proof without witness":      func(b []byte) []byte { b[secondFrame+1] = FrameProof; return b },
		"unaligned first frame offset": func(b []byte) []byte {
			return insertByte(b, firstFrame, 5, blobOffset, frameList, frameList+4)
		},
		"decreasing frame offsets":   func(b []byte) []byte { binary.LittleEndian.PutUint32(b[frameList+4:], 7); return b },
		"extra signed proof byte":    func(b []byte) []byte { return insertByte(b, secondFrame, 5, blobOffset, frameList+4) },
		"little-endian proof length": func(b []byte) []byte { binary.LittleEndian.PutUint32(b[secondFrame-4:], 2); return b },
		"partial blob hash":          func(b []byte) []byte { return insertByte(b, proofs, 5) },
		"proof after verify": func(b []byte) []byte {
			second := bytes.Clone(b[secondFrame:proofs])
			copy(b[firstFrame+len(second):], b[firstFrame:secondFrame])
			copy(b[firstFrame:], second)
			binary.LittleEndian.PutUint32(b[frameList+4:], uint32(8+len(second)))
			return b
		},
		"missing proof":       func(b []byte) []byte { return b[:proofs] },
		"short proof":         func(b []byte) []byte { return b[:len(b)-1] },
		"extra proof byte":    func(b []byte) []byte { return append(b, 0) },
		"extra empty proof":   func(b []byte) []byte { return append(b[:proofs], 8, 0, 0, 0, 10, 0, 0, 0, 3, 4) },
		"gap before calldata": func(b []byte) []byte { b[secondFrame+1+basicFrameFixed-4]++; return b },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := change(bytes.Clone(raw))
			_, err := DecodeTransaction(invalid)
			require.Error(t, err)
			_, err = (BinaryTransactions{invalid}).TrieRoot(nil, true)
			require.Error(t, err)
		})
	}
}

func FuzzFrameTransactionSSZRoundTrip(f *testing.F) {
	claim := FrameClaim{Verifier: common.Address{1}, Key: common.Hash{2}}
	tx := FrameTransaction{
		Frames:              []Frame{claim.ProofFrame(nil, 100), claim.ProofFrame([]byte{3}, 100), {Mode: FrameVerify}},
		BlobVersionedHashes: []common.Hash{{1}},
	}
	seed, err := tx.appendSSZ(nil)
	require.NoError(f, err)
	f.Add(seed)
	f.Fuzz(func(t *testing.T, data []byte) {
		var decoded FrameTransaction
		if err := decoded.decodeSSZ(data); err != nil {
			return
		}
		encoded, err := decoded.appendSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, data, encoded)
	})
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
	tx, highS := signedFrameTransaction(t, FrameSecp256k1Verifier, nil)
	copy(tx.Frames[0].Data[64:], highS)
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

func TestFrameTransactionJSON(t *testing.T) {
	t.Parallel()
	input := []byte(`{"type":"0x6","chainId":"0x1","nonce":"0x7","sender":"0x0000000000000000000000000000000000001234","frames":[{"mode":"0x1","flags":"0x3","target":null,"gasLimit":"0x64","stateGasLimit":"0x0","value":"0x0","data":"0x0102"},{"mode":"0x2","flags":"0x0","target":null,"gasLimit":"0x64","stateGasLimit":"0x0","value":"0x0","data":"0x0304"}],"maxPriorityFeePerGas":"0x2","maxFee":"0x14","blobVersionedHashes":[]}`)
	tx, err := UnmarshalTransactionFromJSON(input)
	require.NoError(t, err)
	zeroTarget, err := UnmarshalTransactionFromJSON(bytes.ReplaceAll(input, []byte(`"target":null`), []byte(`"target":"0x0000000000000000000000000000000000000000"`)))
	require.NoError(t, err)
	require.Equal(t, tx.Hash(), zeroTarget.Hash())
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
	require.EqualError(t, json.Unmarshal([]byte(`{"mode":"0x4"}`), &frame), "invalid frame mode or flags")
	require.EqualError(t, json.Unmarshal([]byte(`{"mode":"0x104"}`), &frame), "invalid frame mode or flags")
}

func TestFrameTransactionBlobWrapper(t *testing.T) {
	t.Parallel()
	tx := &FrameTransaction{Frames: []Frame{{}}, BlobVersionedHashes: []common.Hash{{1}}}
	body, err := tx.appendSSZ(nil)
	require.NoError(t, err)
	payload, err := rlp.EncodeToBytes([]any{body, uint64(1), Blobs{{}}, BlobKzgs{{}}, make(KZGProofs, 128)})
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
