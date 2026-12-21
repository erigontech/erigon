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

	secp256k1Verifier   = accounts.InternAddress(FrameSecp256k1Verifier)
	leanSphincsVerifier = accounts.InternAddress(FrameLeanSphincsVerifier)
)

// FrameProofHeaderSize covers the claim key and message that precede the witness.
const FrameProofHeaderSize = 2 * length.Hash

// Hashing can precede validation. A short PROOF frame is invalid, but its
// hashes still use all available data as the header and an empty witness.
func (frame *Frame) proofParts() (header, witness []byte, ok bool) {
	if frame.Mode != FrameProof {
		return nil, nil, false
	}
	headerLen := min(len(frame.Data), FrameProofHeaderSize)
	return frame.Data[:headerLen], frame.Data[headerLen:], true
}

// FrameClaim identifies exactly what one verifier has authorized.
type FrameClaim struct {
	Verifier     common.Address
	Key, Message common.Hash
}

// ProofFrame encodes a claim and its witness. A zero Message selects the transaction's signing hash.
func (claim FrameClaim) ProofFrame(witness []byte, gas uint64) Frame {
	data := make([]byte, FrameProofHeaderSize+len(witness))
	copy(data, claim.Key[:])
	copy(data[length.Hash:FrameProofHeaderSize], claim.Message[:])
	copy(data[FrameProofHeaderSize:], witness)
	return Frame{Mode: FrameProof, Target: &claim.Verifier, Limits: mdgas.MdGas{Execution: gas}, Data: data}
}

// Claim reads a structurally valid proof frame. Only a zero message needs
// the signing hash, which can require hashing the data of every other frame.
func (frame *Frame) Claim(sender common.Address, signingHash func() common.Hash) FrameClaim {
	msg := common.Hash(frame.Data[length.Hash:FrameProofHeaderSize])
	if msg == (common.Hash{}) {
		msg = signingHash()
	}
	return FrameClaim{
		Verifier: frame.ResolvedTarget(sender),
		Key:      common.Hash(frame.Data[:length.Hash]),
		Message:  msg,
	}
}

// IsProtocolVerifier reports whether addr names a native proof verifier.
func IsProtocolVerifier(addr accounts.Address) bool {
	_, verify := frameVerifier(addr)
	return verify != nil
}

func frameVerifier(addr accounts.Address) (gas uint64, verify func(FrameClaim, []byte) bool) {
	switch addr {
	case secp256k1Verifier:
		return params.Secp256k1VerifyGasEIP8141, FrameClaim.verifySecp256k1
	case leanSphincsVerifier:
		return params.LeanSphincsVerifyGas, FrameClaim.verifyLeanSphincs
	}
	return 0, nil
}

// Contract witnesses can change the transaction ID while the inputs to native verification stay the same.
type nativeProofKey struct {
	claim       FrameClaim
	witnessHash common.Hash
}

func (tx *FrameTransaction) validateProtocolProofs() error {
	var cached []nativeProofKey
	if previous := tx.verifiedProofs.Load(); previous != nil {
		cached = *previous
	}
	var hash common.Hash
	signingHash := func() common.Hash {
		if hash == (common.Hash{}) {
			hash = tx.SigningHash(nil)
		}
		return hash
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
		claim := f.Claim(tx.SenderAddress, signingHash)
		witness := f.Data[FrameProofHeaderSize:]
		key := nativeProofKey{claim, crypto.Keccak256Hash(witness)}
		if updated == nil && matched < len(cached) && cached[matched] == key {
			matched++
			continue
		}
		if !verify(claim, witness) {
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

func (claim FrameClaim) verifySecp256k1(proof []byte) bool {
	if len(proof) != 65 {
		return false
	}
	var r, s uint256.Int
	r.SetBytes(proof[1:33])
	s.SetBytes(proof[33:])
	signer, err := recoverSignerFromHash(claim.Message, proof[0], r, s)
	return err == nil && common.BytesToHash(signer[:]) == claim.Key
}

func (claim FrameClaim) verifyLeanSphincs(proof []byte) bool {
	if len(proof) != leansphincs.PublicKeySize+leansphincs.SignatureSize {
		return false
	}
	pub := proof[:leansphincs.PublicKeySize]
	if crypto.Keccak256Hash(pub) != claim.Key {
		return false
	}
	// EIP-8141 right-pads the 32-byte claim message with eight zero bytes.
	var message [leansphincs.MessageSize]byte
	copy(message[:], claim.Message[:])
	return leansphincs.Verify(pub, message[:], proof[leansphincs.PublicKeySize:])
}
