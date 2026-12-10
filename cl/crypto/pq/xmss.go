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

//go:build leanvm && cgo && (((linux || darwin) && (amd64 || arm64)) || (windows && amd64))

package pq

import (
	"encoding/binary"
	"fmt"

	leanpq "leanvm.org/go"
)

func XMSSVerify(publicKey []byte, leafIndex uint64, message [32]byte, signature []byte) error {
	if len(publicKey) != XMSSPublicKeySize {
		return fmt.Errorf("pq: XMSS public key length is %d, want %d", len(publicKey), XMSSPublicKeySize)
	}
	if len(signature) != XMSSSignatureSize {
		return fmt.Errorf("pq: XMSS signature length is %d, want %d", len(signature), XMSSSignatureSize)
	}
	if got := uint64(binary.LittleEndian.Uint32(signature)); got != leafIndex {
		return fmt.Errorf("pq: XMSS signature leaf index is %d, want %d", got, leafIndex)
	}
	return leanpq.XmssVerify([XMSSPublicKeySize]byte(publicKey), message, leanpq.XmssSignature(signature))
}
