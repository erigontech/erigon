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

//go:build leanvm && cgo && (((linux || darwin) && (amd64 || arm64)) || (windows && amd64)) && !android && !ios

package pq

import (
	"fmt"
	"strings"

	leanpq "leanvm.org/go"
)

func XMSSVerify(publicKey [XMSSPublicKeySize]byte, message [MessageSize]byte, signature []byte) error {
	if len(signature) != XMSSSignatureSize {
		return fmt.Errorf("pq: XMSS signature length is %d, want %d", len(signature), XMSSSignatureSize)
	}
	return leanpq.XmssVerify(publicKey, message, leanpq.XmssSignature(signature))
}

func VRFVerify(root [VRFRootSize]byte, slot uint64, proof []byte) error {
	if len(proof) != VRFProofSize {
		return fmt.Errorf("pq: VRF proof length is %d, want %d", len(proof), VRFProofSize)
	}
	return leanpq.VrfVerify(root, slot, leanpq.VrfProof(proof))
}

// AggregateVerify checks that proof shows that exactly the distinct XMSS public key and message pairs in claims were signed; a repeated claim counts once, and the XMSS leaf index is not checked.
func AggregateVerify(claims []Claim, proof []byte) error {
	if len(proof) > MaxSTARKProofSize {
		return fmt.Errorf("pq: aggregate proof length is %d, max %d", len(proof), MaxSTARKProofSize)
	}
	if len(claims) == 0 && len(proof) == 0 {
		return nil
	}

	xmssClaims := make([]leanpq.Claim, len(claims))
	for i, claim := range claims {
		xmssClaims[i] = leanpq.Claim(claim)
	}
	aggregate, err := leanpq.AggregateFromBytes(proof, xmssClaims, nil)
	if err != nil {
		if strings.HasPrefix(err.Error(), "leanpq: cannot start a thread") {
			return fmt.Errorf("%w: %w", ErrUnavailable, err)
		}
		return err
	}
	aggregate.Close()
	return nil
}
