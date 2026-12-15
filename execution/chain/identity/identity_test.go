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

package chainidentity

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func TestResolve(t *testing.T) {
	for _, tc := range []struct {
		name       string
		hash       common.Hash
		storedName string
		wantKind   Kind
	}{
		{name: "empty", wantKind: Empty},
		{name: "known", hash: chainspec.Sepolia.GenesisHash, storedName: chainspec.Sepolia.Name, wantKind: Known},
		{name: "shared genesis", hash: chainspec.Bloatnet.GenesisHash, storedName: chainspec.Bloatnet.Name, wantKind: Known},
		{name: "wrong hash", hash: chainspec.Sepolia.GenesisHash, storedName: chainspec.Mainnet.Name, wantKind: Custom},
		{name: "unknown name", hash: chainspec.Mainnet.GenesisHash, storedName: "private", wantKind: Custom},
		{name: "empty name", hash: chainspec.Sepolia.GenesisHash, wantKind: Custom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := New(tc.hash, tc.storedName).Kind
			require.Equal(t, tc.wantKind, got)
		})
	}
}
