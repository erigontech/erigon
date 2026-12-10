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

const tagged = `package p

// spec:Quorum.hasQuorum
// Promote reports whether the tally clears the floor.
func Promote(tally, floor int) bool {
	return tally >= floor
}

type T struct{}

// spec:Residency.leaseEnd
func (T) Lease(period, now int) int { return now/period*period + 2*period }

// spec:Admission.Grant
const CapAdmit = "snapshot:admit"

// spec:Quorum.demote
var Dropped = []string{}

func Untagged() {}
`

// A tag claims that a named declaration implements a rule. Resolving the
// declaration is what makes the claim checkable: a tag floating in a function
// body, or above nothing, names no implementation.
func TestImplementationsResolveTheDeclarationBelowEachTag(t *testing.T) {
	t.Parallel()

	impls, err := Implementations("p.go", tagged)
	require.NoError(t, err)

	byRule := map[string]Impl{}
	for _, i := range impls {
		byRule[i.Rule.Module+"."+i.Rule.Decl] = i
	}
	require.Len(t, byRule, 4)

	require.Equal(t, "Promote", byRule["Quorum.hasQuorum"].Decl)
	require.Equal(t, "T.Lease", byRule["Residency.leaseEnd"].Decl,
		"a method is named with its receiver, so two methods of one name stay distinct")
	require.Equal(t, "CapAdmit", byRule["Admission.Grant"].Decl,
		"a rule can be carried by a constant, not only by a function")
	require.Equal(t, "Dropped", byRule["Quorum.demote"].Decl)

	t.Run("the declaration's line range is reported", func(t *testing.T) {
		p := byRule["Quorum.hasQuorum"]
		require.Equal(t, 5, p.Code.StartLine)
		require.Equal(t, 7, p.Code.EndLine)
	})
}

// Grouping is allowed - several rules may be implemented by one function - so
// the resolver must not treat the second tag as a tag on nothing.
func TestSeveralRulesMayShareOneDeclaration(t *testing.T) {
	t.Parallel()

	impls, err := Implementations("p.go", `package p

// spec:Quorum.learn
// spec:Quorum.hasQuorum
func Observe() {}
`)
	require.NoError(t, err)
	require.Len(t, impls, 2)
	for _, i := range impls {
		require.Equal(t, "Observe", i.Decl)
	}
}

// A tag inside a body names no declaration a reader can test, so it must be
// reported rather than silently attached to the enclosing function.
func TestATagInsideABodyIsReported(t *testing.T) {
	t.Parallel()

	impls, err := Implementations("p.go", `package p

func F() {
	// spec:Quorum.learn
	_ = 1
}
`)
	require.NoError(t, err)
	require.Len(t, impls, 1)
	require.Empty(t, impls[0].Decl, "a tag that resolves to nothing must say so")
}

func TestImplementationsRejectsUnparseableGo(t *testing.T) {
	t.Parallel()

	_, err := Implementations("p.go", "package p\nfunc (")
	require.Error(t, err)
}

// Real code groups constants, and a tag sits above the one it marks rather
// than above the block. Resolving to the block would name the wrong thing;
// resolving to nothing would call correct code a defect.
func TestATagInsideAGroupedDeclarationResolvesToItsSpec(t *testing.T) {
	t.Parallel()

	impls, err := Implementations("p.go", `package p

const (
	// CapServe is the first.
	CapServe = "snapshot:serve"

	// spec:Admission.Grant
	// CapAdmit is the one the tag marks.
	CapAdmit = "snapshot:admit"

	CapLast = "snapshot:last"
)

type (
	// spec:Quorum.View
	View struct{}
)
`)
	require.NoError(t, err)
	require.Len(t, impls, 2)
	require.Equal(t, "CapAdmit", impls[0].Decl)
	require.Equal(t, "View", impls[1].Decl)
}
