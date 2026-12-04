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

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/leansphincs"
	"github.com/erigontech/erigon/common/crypto/secp256r1"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
)

var (
	FrameSecp256k1Verifier   = common.HexToAddress("0x81a1")
	FrameP256Verifier        = common.HexToAddress("0x81a2")
	FrameLeanSphincsVerifier = common.HexToAddress("0x81a3")
	frameP256HalfN           = new(big.Int).Rsh(elliptic.P256().Params().N, 1)
)

func validFrameFlags(mode, flags uint8) bool {
	if mode == FrameProof {
		return flags&^FrameProofCommit == 0
	}
	return mode <= FrameAssert && flags&^(FrameApproveBoth|FrameAtomicBatch) == 0
}

// FrameClaim identifies exactly what one verifier has authorized.
type FrameClaim struct {
	Verifier     common.Address
	Key, Message common.Hash
}

// ProofFrame encodes a claim and its witness. A zero Message selects the transaction signature hash.
func (claim FrameClaim) ProofFrame(proof []byte, gas uint64) Frame {
	data := make([]byte, 64+len(proof))
	copy(data, claim.Key[:])
	copy(data[32:], claim.Message[:])
	copy(data[64:], proof)
	return Frame{Mode: FrameProof, Target: &claim.Verifier, Limits: mdgas.MdGas{Execution: gas}, Data: data}
}

// Claim resolves a zero message to the transaction signature hash. The frame must have passed structural validation.
func (frame *Frame) Claim(sender common.Address, signingHash common.Hash) FrameClaim {
	msg := common.Hash(frame.Data[32:64])
	if msg == (common.Hash{}) {
		msg = signingHash
	}
	return FrameClaim{frame.ResolvedTarget(sender), common.Hash(frame.Data[:32]), msg}
}

// FrameVerifierGas is zero for addresses that do not name a native verifier.
func FrameVerifierGas(verifier common.Address) uint64 {
	switch verifier {
	case FrameSecp256k1Verifier:
		return params.EcrecoverGas
	case FrameP256Verifier:
		return params.P256VerifyGasEIP7951
	case FrameLeanSphincsVerifier:
		return 13_200
	}
	return 0
}

func (tx *FrameTransaction) validateProtocolProofs() error {
	var signingHash, id common.Hash
	checked := false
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
		if !checked {
			signingHash = tx.SigningHash(nil)
			// Recompute both parts. Callers may have changed the transaction
			// or replaced an uncommitted proof since its last validation.
			id = tx.transactionHash(signingHash)
			if cached := tx.verifiedProofs.Load(); cached != nil && *cached == id {
				return nil
			}
			checked = true
		}
		claim := f.Claim(tx.SenderAddress, signingHash)
		if !claim.verify(f.Data[64:]) {
			return fmt.Errorf("verification frame %d failed: invalid native proof", i)
		}
	}
	if checked {
		tx.verifiedProofs.Store(&id)
	}
	return nil
}

func (claim *FrameClaim) verify(proof []byte) bool {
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
		return leansphincs.Verify(claim.Key[:], claim.Message[:], proof)
	default:
		panic("not a protocol verifier")
	}
}
