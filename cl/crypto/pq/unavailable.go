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

//go:build !(leanvm && cgo && (((linux || darwin) && (amd64 || arm64)) || (windows && amd64)) && !android && !ios)

package pq

func XMSSVerify(publicKey [XMSSPublicKeySize]byte, leafIndex uint64, message [32]byte, signature []byte) error {
	return ErrUnavailable
}

func VRFVerify(root [32]byte, slot uint64, proof []byte) error {
	return ErrUnavailable
}

func AggregateVerify(claims []Claim, proof []byte) error {
	return ErrUnavailable
}
