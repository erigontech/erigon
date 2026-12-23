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
	"fmt"
	"slices"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/leansphincs"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var (
	FrameSecp256k1Verifier   = common.HexToAddress("0x81a1")
	FrameLeanSphincsVerifier = common.HexToAddress("0x81a3")
	FrameDefaultAccount      = common.HexToAddress("0x8141")

	secp256k1Verifier   = accounts.InternAddress(FrameSecp256k1Verifier)
	leanSphincsVerifier = accounts.InternAddress(FrameLeanSphincsVerifier)
)

// Claim length bytes: k and m are each between these bounds, inclusive.
const (
	FrameClaimMinLen = 32
	FrameClaimMaxLen = 64

	// FrameClaimMinSize and FrameClaimMaxSize bound an encoded claim,
	// k || m || key || msg, including both length bytes.
	FrameClaimMinSize = 2 + 2*FrameClaimMinLen
	FrameClaimMaxSize = 2 + 2*FrameClaimMaxLen
)

// FrameWideSigHashSize is the size in bytes of the wide signature hash. The canonical
// 32-byte signature hash is its prefix.
const FrameWideSigHashSize = 40

// FrameClaimLength returns the length of the claim that starts data:
// k (1 byte) || m (1 byte) || key (k bytes) || msg (m bytes). It reports false
// if the lengths are out of range, data is too short or the key is all zero.
func FrameClaimLength(data []byte) (int, bool) {
	if len(data) < 2 {
		return 0, false
	}
	k, m := int(data[0]), int(data[1])
	if k < FrameClaimMinLen || k > FrameClaimMaxLen || m < FrameClaimMinLen || m > FrameClaimMaxLen {
		return 0, false
	}
	end := 2 + k + m
	if len(data) < end || !slices.ContainsFunc(data[2:2+k], nonZero) {
		return 0, false
	}
	return end, true
}

// ResolveFrameClaim returns the claim at the start of data with a msg of
// exactly 32 or 40 zero bytes replaced by the signature hash of that length.
// Every other msg is literal. data must hold a valid claim.
func ResolveFrameClaim(data []byte, wideSigHash func() [FrameWideSigHashSize]byte) []byte {
	end, ok := FrameClaimLength(data)
	if !ok {
		panic("ResolveFrameClaim: invalid claim")
	}
	start := 2 + int(data[0])
	m := int(data[1])
	if (m == length.Hash || m == FrameWideSigHashSize) && !slices.ContainsFunc(data[start:end], nonZero) {
		hash := wideSigHash()
		claim := make([]byte, end)
		copy(claim, data[:start])
		copy(claim[start:], hash[:m])
		return claim
	}
	return data[:end]
}

func nonZero(c byte) bool { return c != 0 }

// Hashing and gas accounting can precede validation. For a PROOF frame whose
// claim does not parse, the whole data counts as the claim and the proof is empty.
func (frame *Frame) proofParts() (claim, proof []byte, ok bool) {
	if frame.Mode != FrameProof {
		return nil, nil, false
	}
	end, valid := FrameClaimLength(frame.Data)
	if !valid {
		end = len(frame.Data)
	}
	return frame.Data[:end], frame.Data[end:], true
}

// FrameClaim identifies exactly what one verifier has authorized. Claim is the
// resolved encoding k || m || key || msg, so two claims are equal when their
// verifiers match and their resolved encodings match byte for byte.
type FrameClaim struct {
	Verifier common.Address
	Claim    string
}

// NewFrameClaim encodes a claim. A msg of exactly 32 or 40 zero bytes encodes
// a claim over the signature hash of that length.
func NewFrameClaim(verifier common.Address, key, msg []byte) FrameClaim {
	return FrameClaim{Verifier: verifier, Claim: string(EncodeFrameClaim(key, msg))}
}

// FrameClaim32Size is the encoded size of a claim with a 32-byte key and msg.
const FrameClaim32Size = 2 + 2*length.Hash

// EncodeFrameClaim returns k || m || key || msg. It does not check the lengths.
func EncodeFrameClaim(key, msg []byte) []byte {
	claim := make([]byte, 0, 2+len(key)+len(msg))
	claim = append(claim, byte(len(key)), byte(len(msg)))
	claim = append(claim, key...)
	return append(claim, msg...)
}

// ProofFrame encodes a claim and its proof. A msg of exactly 32 or 40 zero
// bytes selects the transaction's signature hash of that length.
func (claim FrameClaim) ProofFrame(proof []byte, gas uint64) Frame {
	data := make([]byte, len(claim.Claim)+len(proof))
	copy(data, claim.Claim)
	copy(data[len(claim.Claim):], proof)
	verifier := claim.Verifier
	return Frame{Mode: FrameProof, Target: &verifier, Limits: mdgas.MdGas{Execution: gas}, Data: data}
}

// Claim reads a structurally valid proof frame. Only a zero message of 32 or
// 40 bytes needs the signature hash, which hashes the data of every other frame.
func (frame *Frame) Claim(sender common.Address, wideSigHash func() [FrameWideSigHashSize]byte) FrameClaim {
	return FrameClaim{
		Verifier: frame.ResolvedTarget(sender),
		Claim:    string(ResolveFrameClaim(frame.Data, wideSigHash)),
	}
}

// ProofInput is the verifier input of a structurally valid proof frame:
// the resolved claim followed by the proof.
func (frame *Frame) ProofInput(wideSigHash func() [FrameWideSigHashSize]byte) []byte {
	claim := ResolveFrameClaim(frame.Data, wideSigHash)
	input := make([]byte, len(frame.Data))
	copy(input, claim)
	copy(input[len(claim):], frame.Data[len(claim):])
	return input
}

// IsProtocolVerifier reports whether addr names a native proof verifier.
func IsProtocolVerifier(addr accounts.Address) bool {
	_, verify := frameVerifier(addr)
	return verify != nil
}

func frameVerifier(addr accounts.Address) (gas uint64, verify func(input []byte) bool) {
	switch addr {
	case secp256k1Verifier:
		return params.Secp256k1VerifyGasEIP8141, verifySecp256k1
	case leanSphincsVerifier:
		return params.LeanSphincsVerifyGas, verifyLeanSphincs
	}
	return 0, nil
}

// Native verification depends only on the verifier, the resolved claim and the proof.
type nativeProofKey struct {
	verifier  common.Address
	claimHash common.Hash
	proofHash common.Hash
}

func (tx *FrameTransaction) validateProtocolProofs() error {
	var cached []nativeProofKey
	if previous := tx.verifiedProofs.Load(); previous != nil {
		cached = *previous
	}
	var hash *[FrameWideSigHashSize]byte
	wideSigHash := func() [FrameWideSigHashSize]byte {
		if hash == nil {
			h := tx.WideSigningHash()
			hash = &h
		}
		return *hash
	}
	var updated []nativeProofKey
	matched := 0
	for i := range tx.Frames {
		f := &tx.Frames[i]
		if f.Mode != FrameProof {
			break
		}
		cost, verify := frameVerifier(accounts.InternAddress(f.ResolvedTarget(tx.SenderAddress)))
		if verify == nil {
			continue
		}
		if f.Limits.Execution < params.WarmStorageReadCostEIP2929+cost {
			return fmt.Errorf("verification frame %d failed: insufficient execution gas for native proof", i)
		}
		claim := ResolveFrameClaim(f.Data, wideSigHash)
		proof := f.Data[len(claim):]
		key := nativeProofKey{f.ResolvedTarget(tx.SenderAddress), crypto.Keccak256Hash(claim), crypto.Keccak256Hash(proof)}
		if updated == nil && matched < len(cached) && cached[matched] == key {
			matched++
			continue
		}
		input := make([]byte, 0, len(f.Data))
		input = append(append(input, claim...), proof...)
		if !verify(input) {
			return fmt.Errorf("verification frame %d failed: invalid native proof", i)
		}
		if updated == nil {
			// Concurrent validation can still read the old cache. Keep its matching prefix in the replacement.
			updated = slices.Clone(cached[:matched])
		}
		updated = append(updated, key)
	}
	if updated != nil {
		tx.verifiedProofs.Store(new(updated))
	}
	return nil
}

// secp256k1Verifier input: claim [32, 32, key (32), msg (32)] || v || r || s.
// The key is the signer address left-padded to 32 bytes, v is the recovery id
// (0 or 1), and r and s must be canonical with low s (EIP-2).
func verifySecp256k1(input []byte) bool {
	if len(input) != FrameClaim32Size+65 || input[0] != length.Hash || input[1] != length.Hash {
		return false
	}
	key, msg, proof := input[2:2+length.Hash], input[2+length.Hash:FrameClaim32Size], input[FrameClaim32Size:]
	var r, s uint256.Int
	r.SetBytes(proof[1:33])
	s.SetBytes(proof[33:])
	signer, err := recoverSignerFromHash(common.Hash(msg), proof[0], r, s)
	return err == nil && common.BytesToHash(signer[:]) == common.Hash(key)
}

// leanSphincsVerifier input: claim [40, 40, public key (40), msg (40)] || signature.
func verifyLeanSphincs(input []byte) bool {
	const k, m = leansphincs.PublicKeySize, leansphincs.MessageSize
	if len(input) != 2+k+m+leansphincs.SignatureSize || input[0] != k || input[1] != m {
		return false
	}
	return leansphincs.Verify(input[2:2+k], input[2+k:2+k+m], input[2+k+m:])
}
