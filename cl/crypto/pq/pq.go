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

// Package pq verifies the post-quantum signatures, aggregate proofs and VRF reveals of the PQ fork, and proves aggregates.
package pq

import "errors"

const (
	XMSSSignatureSize = 2264
	XMSSPublicKeySize = 40
	MessageSize       = 40
	VRFRootSize       = 40
	VRFProofSize      = 1320
	MaxSTARKProofSize = 1 << 20
)

var (
	ErrInvalidSignature = errors.New("invalid XMSS signature")
	ErrInvalidProof     = errors.New("invalid STARK proof")
	ErrInvalidVRFProof  = errors.New("invalid VRF proof")
)

type Claim struct {
	PublicKey [XMSSPublicKeySize]byte
	Message   [MessageSize]byte
}

// Statement is the spec XMSSAggregateStatement.
type Statement struct {
	Pubkeys [][XMSSPublicKeySize]byte
	Message [MessageSize]byte
}

// SigningMessage is the message leanXMSS signs for a signing root: the root followed by 8 zero bytes.
func SigningMessage(signingRoot [32]byte) (message [MessageSize]byte) {
	copy(message[:], signingRoot[:])
	return message
}

// Claims lists the public key and message pairs of statements, in order.
func Claims(statements []Statement) []Claim {
	var claims []Claim
	for _, s := range statements {
		for _, pubkey := range s.Pubkeys {
			claims = append(claims, Claim{PublicKey: pubkey, Message: s.Message})
		}
	}
	return claims
}
