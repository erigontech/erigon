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

package trace

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The table claims a rule against a named declaration, so every form a name
// can take has to resolve - a method's name carries its receiver, and a
// constant is as claimable as a function.
func TestDeclarationsNameEveryFormAClaimCanCite(t *testing.T) {
	t.Parallel()

	decls, err := Declarations("p.go", `package p

// Promote reports whether the tally clears the floor.
func Promote(tally, floor int) bool {
	return tally >= floor
}

type T struct{}

func (T) Lease(period, now int) int { return now/period*period + 2*period }

const CapAdmit = "snapshot:admit"

var Dropped = []string{}
`)
	require.NoError(t, err)

	require.Contains(t, decls, "Promote")
	require.Contains(t, decls, "T.Lease",
		"a method is named with its receiver, so two methods of one name stay distinct")
	require.Contains(t, decls, "CapAdmit",
		"a rule can be carried by a constant, not only by a function")
	require.Contains(t, decls, "Dropped")

	promote := decls["Promote"]
	require.Equal(t, 4, promote.StartLine)
	require.Equal(t, 6, promote.EndLine)
	require.True(t, promote.IsFunc, "only a function has statements coverage can count")
	require.False(t, decls["CapAdmit"].IsFunc)
}

// Real code groups constants, and the table claims the member rather than the
// block. Naming only the block would make the member unclaimable.
func TestAMemberOfAGroupedDeclarationIsNamedInItsOwnRight(t *testing.T) {
	t.Parallel()

	decls, err := Declarations("p.go", `package p

const (
	CapServe = "snapshot:serve"
	CapAdmit = "snapshot:admit"
)

type (
	View struct{}
)
`)
	require.NoError(t, err)
	require.Contains(t, decls, "CapServe")
	require.Contains(t, decls, "CapAdmit")
	require.Contains(t, decls, "View")
}

func TestDeclarationsRejectUnparseableGo(t *testing.T) {
	t.Parallel()

	_, err := Declarations("p.go", "package p\nfunc (")
	require.Error(t, err)
}
