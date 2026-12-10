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
	"testing"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"
)

func TestVRFVerify(t *testing.T) {
	key, err := leanpq.VrfKeyFromSeed([32]byte{2}, 0, 4)
	require.NoError(t, err)
	defer key.Close()

	root, err := key.Root()
	require.NoError(t, err)
	proof, err := key.Proof(2)
	require.NoError(t, err)
	require.NoError(t, VRFVerify(root, 2, proof[:]))
	require.Error(t, VRFVerify(root, 3, proof[:]))
	require.Error(t, VRFVerify(root, 2, proof[:len(proof)-1]))
	require.Error(t, VRFVerify(root, 2, append(proof[:], 0)))

	tampered := append([]byte(nil), proof[:]...)
	tampered[len(tampered)-1] ^= 1
	require.Error(t, VRFVerify(root, 2, tampered))
}
