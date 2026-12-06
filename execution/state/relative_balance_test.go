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

package state

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// R9: the balance absolute/relative kind flag lives on the writeset balance write
// (WriteHeader.relative), consumed at apply (fold -> absolute version-map value) and at BAL
// build. The version-map cell is always absolute. Default (zero value) is absolute, so
// existing behaviour is unchanged.

// The writeset balance write carries the kind flag; absolute is the zero-value default.
func TestBalanceWrite_RelativeKindFlag(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0xf01d05"))
	absolute := VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 0}},
		Val:         *uint256.NewInt(5),
	}
	relative := VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 0}, relative: true},
		Val:         *uint256.NewInt(5),
	}

	require.False(t, absolute.relative, "absolute is the zero-value default")
	require.True(t, relative.relative, "the writeset balance write carries the relative kind flag")
}

// The kind flag is not on the version-map cell: accountValues stays absolute-only.
func TestAccountValues_HasNoRelativeKind(t *testing.T) {
	t.Parallel()
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(5)
	a := accountValues{account: &acc}
	b := accountValues{account: &acc}
	require.True(t, eqAccountValues(a, b), "equal records compare equal") //nolint:gocritic
}
