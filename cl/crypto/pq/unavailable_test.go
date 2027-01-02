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

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUnavailable(t *testing.T) {
	require.ErrorIs(t, XMSSVerify([XMSSPublicKeySize]byte{}, [MessageSize]byte{}, nil), ErrUnavailable)
	require.ErrorIs(t, VRFVerify([VRFRootSize]byte{}, 0, nil), ErrUnavailable)
	require.ErrorIs(t, AggregateVerify(nil, nil), ErrUnavailable)
}
