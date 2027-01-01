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
	"github.com/erigontech/erigon/common/bitutil"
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

	secp256k1Verifier   = accounts.InternAddress(FrameSecp256k1Verifier)
	leanSphincsVerifier = accounts.InternAddress(FrameLeanSphincsVerifier)

	// FrameDefaultAccount is the EIP-8141 DEFAULT_ACCOUNT: a keyed account
	// delegates to its code.
	FrameDefaultAccount = common.HexToAddress("0x8141")

	// FrameKeyedAccountCode is the ECDSA-disabled delegation to DEFAULT_ACCOUNT
	// that marks a keyed account.
	FrameKeyedAccountCode = AddressToECDSADisabledDelegation(accounts.InternAddress(FrameDefaultAccount))

	frameKeySlot = uint256.MustFromHex("0x4cf110af0614b7abfdf5bfd60516d2af6541bc1d8bea938b4179b8d8c495c500")
)

// FrameAccountKeyPrefix is the stored prefix before a keyed account's key: the
// 20-byte verifier address and the 1-byte key length.
const FrameAccountKeyPrefix = length.Addr + 1

// FrameKeySlot is the i'th storage slot of a keyed account's verifier and key.
func FrameKeySlot(i int) accounts.StorageKey {
	slot := new(uint256.Int).AddUint64(frameKeySlot, uint64(i))
	return accounts.InternKey(slot.Bytes32())
}

// FrameAccountKeyWords is the number of 32-byte words a key of length k occupies.
func FrameAccountKeyWords(k int) int {
	return (FrameAccountKeyPrefix + k + length.Hash - 1) / length.Hash
}

// EncodeFrameAccountKey lays out verifier || len(key) || key in 32-byte words,
// padding the last word with zero bytes.
func EncodeFrameAccountKey(verifier common.Address, key []byte) []uint256.Int {
	data := make([]byte, FrameAccountKeyWords(len(key))*length.Hash)
	copy(data, verifier[:])
	data[length.Addr] = byte(len(key))
	copy(data[FrameAccountKeyPrefix:], key)
	words := make([]uint256.Int, len(data)/length.Hash)
	for i := range words {
		words[i].SetBytes32(data[i*length.Hash:])
	}
	return words
}

const (
	// A claim is a length-prefixed key and message: k || m || key || msg, where
	// k and m are byte lengths from MinClaimLen to MaxClaimLen inclusive.
	MinClaimLen = length.Hash // 32
	MaxClaimLen = 64

	// FrameClaim32Size is the encoded length of a claim over a 32-byte key and message.
	FrameClaim32Size = 2 + 2*length.Hash
)

// ClaimLength validates the claim prefix of data and returns the number of
// bytes it occupies, 2 + k + m. The key must not be all zero.
func ClaimLength(data []byte) (int, error) {
	if len(data) < 2 {
		return 0, fmt.Errorf("proof claim shorter than its length prefix")
	}
	k, m := int(data[0]), int(data[1])
	if k < MinClaimLen || k > MaxClaimLen || m < MinClaimLen || m > MaxClaimLen {
		return 0, fmt.Errorf("proof claim key length %d or message length %d out of range", k, m)
	}
	end := 2 + k + m
	if len(data) < end {
		return 0, fmt.Errorf("proof claim data shorter than declared key and message")
	}
	if isZero(data[2 : 2+k]) {
		return 0, fmt.Errorf("proof claim key is all zero")
	}
	return end, nil
}

func isZero(b []byte) bool {
	return !bitutil.TestBytes(b)
}

// ResolveClaim returns the resolved claim bytes k || m || key || msg. A message
// of exactly 32 or 40 zero bytes selects the signature hash of the same length;
// every other message, including all-zero messages of other lengths, is literal.
func ResolveClaim(data []byte, sigHash40 [SigHash40Size]byte) ([]byte, error) {
	return resolveClaim(data, func() [SigHash40Size]byte { return sigHash40 })
}

// resolveClaim resolves a claim, computing the signature hash only when a
// zero-message substitution needs it.
func resolveClaim(data []byte, sigHash40 func() [SigHash40Size]byte) ([]byte, error) {
	end, err := ClaimLength(data)
	if err != nil {
		return nil, err
	}
	m := int(data[1])
	start := end - m
	if (m == length.Hash || m == SigHash40Size) && isZero(data[start:end]) {
		wide := sigHash40()
		resolved := make([]byte, end)
		copy(resolved, data[:start])
		copy(resolved[start:], wide[:m])
		return resolved, nil
	}
	return data[:end], nil
}

// A proof frame's claim precedes its proof. proofParts splits the data at the
// claim boundary. Hashing can precede validation, so a short or malformed
// claim yields the whole data as the claim and an empty proof.
func (frame *Frame) proofParts() (claim, proof []byte, ok bool) {
	if frame.Mode != FrameProof {
		return nil, nil, false
	}
	end, err := ClaimLength(frame.Data)
	if err != nil {
		return frame.Data, nil, true
	}
	return frame.Data[:end], frame.Data[end:], true
}

// FrameClaim builds and describes a claim over a key and message.
type FrameClaim struct {
	Verifier     common.Address
	Key, Message []byte
}

// NewFrameClaim builds a claim over a key and message of arbitrary length.
func NewFrameClaim(verifier common.Address, key, msg []byte) FrameClaim {
	return FrameClaim{Verifier: verifier, Key: key, Message: msg}
}

// ProofFrame encodes a length-prefixed claim over the key and message followed
// by a proof. An empty message defaults to 32 zero bytes, which resolves to the
// signature hash.
func (claim FrameClaim) ProofFrame(proof []byte, gas uint64) Frame {
	msg := claim.Message
	if len(msg) == 0 {
		msg = make([]byte, length.Hash)
	}
	return ProofFrameBytes(claim.Verifier, claim.Key, msg, proof, gas)
}

// ProofFrameBytes encodes a length-prefixed claim over a key and message of
// arbitrary length (each 32..64) followed by a proof.
func ProofFrameBytes(verifier common.Address, key, msg, proof []byte, gas uint64) Frame {
	target := verifier
	data := append(ClaimBytesRaw(key, msg), proof...)
	return Frame{Mode: FrameProof, Target: &target, Limits: mdgas.MdGas{Execution: gas}, Data: data}
}

// ClaimBytesRaw returns the length-prefixed claim bytes for a key and message.
func ClaimBytesRaw(key, msg []byte) []byte {
	data := make([]byte, 0, 2+len(key)+len(msg))
	data = append(data, byte(len(key)), byte(len(msg)))
	data = append(data, key...)
	data = append(data, msg...)
	return data
}

// ClaimBytes returns the resolved claim bytes: a zero message resolves to the
// 32-byte signature hash.
func (claim FrameClaim) ClaimBytes(sigHash common.Hash) []byte {
	msg := claim.Message
	if len(msg) == 0 || (len(msg) == length.Hash && isZero(msg)) {
		msg = sigHash[:]
	}
	return ClaimBytesRaw(claim.Key, msg)
}

// Claim resolves a proof frame's claim against the 40-byte signature hash and
// returns the verifier and the resolved claim bytes a later HASCLAIM can match.
func (frame *Frame) Claim(sender common.Address, sigHash40 [SigHash40Size]byte) (verifier common.Address, claim []byte, err error) {
	claim, err = ResolveClaim(frame.Data, sigHash40)
	if err != nil {
		return common.Address{}, nil, err
	}
	return frame.ResolvedTarget(sender), claim, nil
}

// IsProtocolVerifier reports whether addr names a native proof verifier.
func IsProtocolVerifier(addr accounts.Address) bool {
	_, verify := frameVerifier(addr)
	return verify != nil
}

func frameVerifier(addr accounts.Address) (gas uint64, verify func(claim, proof []byte) bool) {
	switch addr {
	case secp256k1Verifier:
		return params.Secp256k1VerifyGasEIP8141, verifySecp256k1
	case leanSphincsVerifier:
		return params.LeanSphincsVerifyGas, verifyLeanSphincs
	}
	return 0, nil
}

// A cached native proof is keyed by its verifier, its resolved claim bytes, and
// the hash of its proof. A contract proof's witness change alters the
// transaction ID but not this key, so a cache hit avoids re-verification.
type nativeProofKey struct {
	verifier  accounts.Address
	claim     string
	proofHash common.Hash
}

func (k nativeProofKey) matches(verifier accounts.Address, claim []byte, proofHash common.Hash) bool {
	return k.verifier == verifier && k.proofHash == proofHash && k.claim == string(claim)
}

func (tx *FrameTransaction) validateProtocolProofs() error {
	var cached []nativeProofKey
	if previous := tx.verifiedProofs.Load(); previous != nil {
		cached = *previous
	}
	var sigHash *[SigHash40Size]byte
	sigHash40 := func() [SigHash40Size]byte {
		if sigHash == nil {
			h := tx.SigHash40()
			sigHash = &h
		}
		return *sigHash
	}
	var updated []nativeProofKey
	matched := 0
	for i := range tx.Frames {
		f := &tx.Frames[i]
		if f.Mode != FrameProof {
			break
		}
		resolved := accounts.InternAddress(f.ResolvedTarget(tx.SenderAddress))
		cost, verify := frameVerifier(resolved)
		if verify == nil {
			continue
		}
		if f.Limits.Execution < params.WarmStorageReadCostEIP2929+cost {
			return fmt.Errorf("verification frame %d failed: insufficient execution gas for native proof", i)
		}
		claim, err := resolveClaim(f.Data, sigHash40)
		if err != nil {
			return fmt.Errorf("verification frame %d failed: %w", i, err)
		}
		proof := f.Data[len(claim):]
		proofHash := crypto.Keccak256Hash(proof)
		if updated == nil && matched < len(cached) && cached[matched].matches(resolved, claim, proofHash) {
			matched++
			continue
		}
		if !verify(claim, proof) {
			return fmt.Errorf("verification frame %d failed: invalid native proof", i)
		}
		if updated == nil {
			// Concurrent validation can still read the old cache. Keep its matching prefix in the replacement.
			updated = slices.Clone(cached[:matched])
		}
		updated = append(updated, nativeProofKey{resolved, string(claim), proofHash})
	}
	if updated != nil {
		tx.verifiedProofs.Store(new(updated))
	}
	return nil
}

// verifySecp256k1 checks a 32-byte key and message claim against a v||r||s proof.
func verifySecp256k1(claim, proof []byte) bool {
	if len(claim) != 2+length.Hash+length.Hash || claim[0] != length.Hash || claim[1] != length.Hash {
		return false
	}
	if len(proof) != 65 {
		return false
	}
	key := claim[2 : 2+length.Hash]
	msg := common.Hash(claim[2+length.Hash:])
	var r, s uint256.Int
	r.SetBytes(proof[1:33])
	s.SetBytes(proof[33:])
	signer, err := recoverSignerFromHash(msg, proof[0], r, s)
	return err == nil && common.BytesToHash(signer[:]) == common.BytesToHash(key)
}

// verifyLeanSphincs checks a 40-byte key and message claim against a signature proof.
func verifyLeanSphincs(claim, proof []byte) bool {
	const pk = leansphincs.PublicKeySize
	const msgLen = leansphincs.MessageSize
	if len(claim) != 2+pk+msgLen || claim[0] != pk || claim[1] != msgLen {
		return false
	}
	if len(proof) != leansphincs.SignatureSize {
		return false
	}
	key := claim[2 : 2+pk]
	msg := claim[2+pk:]
	return leansphincs.Verify(key, msg, proof)
}
