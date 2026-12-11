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
	"crypto/elliptic"
	"fmt"
	"math/big"
	"slices"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/leansphincs"
	"github.com/erigontech/erigon/common/crypto/secp256r1"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
)

var (
	FrameSecp256k1Verifier   = common.HexToAddress("0x81a1")
	FrameP256Verifier        = common.HexToAddress("0x81a2")
	FrameLeanSphincsVerifier = common.HexToAddress("0x81a3")
	frameP256HalfN           = new(big.Int).Rsh(elliptic.P256().Params().N, 1)
)

// FrameProofHeaderSize covers the claim key and message that precede the witness.
const FrameProofHeaderSize = 2 * length.Hash

// FrameClaim identifies exactly what one verifier has authorized.
type FrameClaim struct {
	Verifier     common.Address
	Key, Message common.Hash
}

// ProofFrame encodes a claim and its witness. A zero Message selects the transaction signature hash.
func (claim FrameClaim) ProofFrame(witness []byte, gas uint64) Frame {
	data := make([]byte, FrameProofHeaderSize+len(witness))
	copy(data, claim.Key[:])
	copy(data[length.Hash:FrameProofHeaderSize], claim.Message[:])
	copy(data[FrameProofHeaderSize:], witness)
	return Frame{Mode: FrameProof, Target: &claim.Verifier, Limits: mdgas.MdGas{Execution: gas}, Data: data}
}

// Claim resolves a zero message to the transaction signature hash. The frame must have passed structural validation.
func (frame *Frame) Claim(sender common.Address, signingHash common.Hash) FrameClaim {
	msg := common.Hash(frame.Data[length.Hash:FrameProofHeaderSize])
	if msg == (common.Hash{}) {
		msg = signingHash
	}
	return FrameClaim{
		Verifier: frame.ResolvedTarget(sender),
		Key:      common.Hash(frame.Data[:length.Hash]),
		Message:  msg,
	}
}

// FrameVerifierGas is zero for addresses that do not name a native verifier.
func FrameVerifierGas(verifier common.Address) uint64 {
	switch verifier {
	case FrameSecp256k1Verifier:
		return params.Secp256k1VerifyGasEIP8141
	case FrameP256Verifier:
		return params.P256VerifyGasEIP8141
	case FrameLeanSphincsVerifier:
		return params.LeanSphincsVerifyGas
	}
	return 0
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
	var signingHash common.Hash
	var updated []nativeProofKey
	matched := 0
	for i := range tx.Frames {
		f := &tx.Frames[i]
		if f.Mode != FrameProof {
			break
		}
		cost := FrameVerifierGas(f.ResolvedTarget(tx.SenderAddress))
		if cost == 0 {
			continue
		}
		if f.Limits.Execution < params.WarmStorageReadCostEIP2929+cost {
			return fmt.Errorf("verification frame %d failed: insufficient execution gas for native proof", i)
		}
		claim := f.Claim(tx.SenderAddress, signingHash)
		if claim.Message == (common.Hash{}) {
			signingHash = tx.SigningHash(nil)
			claim.Message = signingHash
		}
		witness := f.Data[FrameProofHeaderSize:]
		key := nativeProofKey{claim, crypto.Keccak256Hash(witness)}
		if updated == nil && matched < len(cached) && cached[matched] == key {
			matched++
			continue
		}
		if !claim.verify(witness) {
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

func (claim FrameClaim) verify(proof []byte) bool {
	switch claim.Verifier {
	case FrameSecp256k1Verifier:
		if len(proof) != 65 {
			return false
		}
		var r, s uint256.Int
		r.SetBytes(proof[1:33])
		s.SetBytes(proof[33:])
		signer, err := recoverSignerFromHash(claim.Message, proof[0], r, s)
		return err == nil && common.BytesToHash(signer[:]) == claim.Key
	case FrameP256Verifier:
		if len(proof) != 128 {
			return false
		}
		r, s := new(big.Int).SetBytes(proof[:32]), new(big.Int).SetBytes(proof[32:64])
		if s.Cmp(frameP256HalfN) > 0 || claim.Key != common.BytesToHash(crypto.Keccak256(proof[64:])[12:]) {
			return false
		}
		return secp256r1.Verify(claim.Message[:], r, s, new(big.Int).SetBytes(proof[64:96]), new(big.Int).SetBytes(proof[96:]))
	case FrameLeanSphincsVerifier:
		// The proof is pk || signature, and the claim key is keccak256(pk).
		if len(proof) != leansphincs.PublicKeySize+leansphincs.SignatureSize {
			return false
		}
		pub := proof[:leansphincs.PublicKeySize]
		if claim.Key != crypto.Keccak256Hash(pub) {
			return false
		}
		var msg [leansphincs.MessageSize]byte
		copy(msg[:], claim.Message[:])
		return leansphincs.Verify(pub, msg[:], proof[leansphincs.PublicKeySize:])
	default:
		panic("not a protocol verifier")
	}
}
