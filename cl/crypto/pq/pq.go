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

// Package pq verifies the post-quantum signatures and VRF reveals of the PQ fork.
package pq

import "errors"

const (
	XMSSSignatureSize = 2264
	XMSSPublicKeySize = 40
	MessageSize       = 40
	VRFRootSize       = 40
	VRFProofSize      = 1320
)

var (
	ErrInvalidSignature = errors.New("invalid XMSS signature")
	ErrInvalidVRFProof  = errors.New("invalid VRF proof")
)

// SigningMessage is the message leanXMSS signs for a signing root: the root followed by 8 zero bytes.
func SigningMessage(signingRoot [32]byte) (message [MessageSize]byte) {
	copy(message[:], signingRoot[:])
	return message
}
