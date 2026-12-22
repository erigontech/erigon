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

package pq

import (
	"fmt"

	leanpq "leanvm.org/go"
)

// XMSSVerify is the spec xmss_verify: any leaf of the key is accepted, the one the signature carries.
func XMSSVerify(publicKey [XMSSPublicKeySize]byte, message [MessageSize]byte, signature []byte) error {
	if len(signature) != XMSSSignatureSize {
		return fmt.Errorf("%w: length %d, want %d", ErrInvalidSignature, len(signature), XMSSSignatureSize)
	}
	if err := leanpq.XmssVerify(publicKey, message, leanpq.XmssSignature(signature)); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSignature, err)
	}
	return nil
}

// VRFVerify is the spec is_valid_vrf_proof against the validator's vrf_root.
func VRFVerify(root [VRFRootSize]byte, slot uint64, proof []byte) error {
	if len(proof) != VRFProofSize {
		return fmt.Errorf("%w: length %d, want %d", ErrInvalidVRFProof, len(proof), VRFProofSize)
	}
	if err := leanpq.VrfVerify(root, slot, leanpq.VrfProof(proof)); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidVRFProof, err)
	}
	return nil
}
