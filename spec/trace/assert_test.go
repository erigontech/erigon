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

const assertable = `package p

import "cmp"

func plain() {}

type Holder struct{}

func (h *Holder) byPointer() {}

func (h Holder) byValue() {}

type Named int

const Limit = 3

var Chosen = 1

type Box[T any] struct{}

func (b *Box[T]) generic() {}

func (b *Box[U]) renaming() {}

func alsoGeneric[K comparable, V any](m map[K]V) {}

type Sorted[T cmp.Ordered] struct{}
`

// A reference has to compile, so its form follows the declaration's kind: a
// func or value is named, a method needs its receiver, and a type cannot be
// read as a value at all.
func TestAReferenceTakesTheFormItsKindNeeds(t *testing.T) {
	t.Parallel()

	decls, err := Declarations("p.go", assertable)
	require.NoError(t, err)

	require.Equal(t, "var _ = plain", decls["plain"].Ref)
	require.Equal(t, "var _ = (*Holder).byPointer", decls["Holder.byPointer"].Ref)
	require.Equal(t, "var _ = Holder.byValue", decls["Holder.byValue"].Ref)
	require.Equal(t, "var _ Named", decls["Named"].Ref)
	require.Equal(t, "var _ = Limit", decls["Limit"].Ref)
	require.Equal(t, "var _ = Chosen", decls["Chosen"].Ref)
}

// A generic declaration still has a reference, and it invents nothing: the
// declaration's own type parameters are copied, constraints and all, and used
// as the arguments. Inventing arguments instead would put a fabricated choice
// in checked-in source and could fail to build for reasons that have nothing
// to do with the rule.
func TestAGenericReferenceMirrorsItsOwnTypeParameters(t *testing.T) {
	t.Parallel()

	decls, err := Declarations("p.go", assertable)
	require.NoError(t, err)

	require.Equal(t, "func _[K comparable, V any]() { _ = alsoGeneric[K, V] }", decls["alsoGeneric"].Ref)
	require.Equal(t, "func _[T any]() { var _ Box[T] }", decls["Box"].Ref)
	require.Equal(t, "func _[T any]() { _ = (*Box[T]).generic }", decls["Box.generic"].Ref)
}

// A method may name the receiver's type parameters differently from the type
// that declares them. The names come from the method, the constraints from the
// type, matched by position.
func TestAMethodMayRenameTheReceiversTypeParameters(t *testing.T) {
	t.Parallel()

	decls, err := Declarations("p.go", assertable)
	require.NoError(t, err)

	require.Equal(t, "func _[U any]() { _ = (*Box[U]).renaming }", decls["Box.renaming"].Ref)
}

// A constraint may name another package, and the copied text then needs that
// import in the generated file.
func TestAConstraintFromAnotherPackageCarriesItsImport(t *testing.T) {
	t.Parallel()

	decls, err := Declarations("p.go", assertable)
	require.NoError(t, err)

	require.Equal(t, "func _[T cmp.Ordered]() { var _ Sorted[T] }", decls["Sorted"].Ref)
	require.Equal(t, []string{"cmp"}, decls["Sorted"].RefImports)
}

// The generated file is the compile-time half of the check: it lives in the
// claimed code's own package, so an unexported declaration is reachable and a
// rename fails the build rather than a test.
func TestAssertionsAreGeneratedPerPackage(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{
		"spec/lean/Archival/Demo.lean": leanModule,
		"db/state/thing.go": `package state

func firstTxNumOfStep() {}

type Item struct{}

func (i *Item) IsRaw() bool { return true }
`,
		"db/kv/step.go": `package kv

func ToTxNum() {}
`,
	})

	files, unassertable, err := AssertionFiles(root, "example.com/m", []Claim{
		{File: "db/state/thing.go", Decl: "firstTxNumOfStep", Rules: []string{"Demo.implemented_rule"}},
		{File: "db/state/thing.go", Decl: "Item.IsRaw", Rules: []string{"Demo.untouched_rule"}},
		{File: "db/kv/step.go", Decl: "ToTxNum", Rules: []string{"Demo.implemented_rule"}},
	})
	require.NoError(t, err)
	require.Empty(t, unassertable)
	require.Len(t, files, 2)

	state := string(files["db/state/"+AssertionsFile])
	require.Contains(t, state, "package state")
	require.Contains(t, state, "var _ = firstTxNumOfStep")
	require.Contains(t, state, "var _ = (*Item).IsRaw")
	require.Contains(t, state, "DO NOT EDIT")
	require.Contains(t, string(files["db/kv/"+AssertionsFile]), "var _ = ToTxNum")
}

// A constraint copied from another package has to bring its import with it, or
// the generated file does not compile.
func TestAGenericClaimGeneratesItsImport(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{
		"spec/lean/Archival/Demo.lean": leanModule,
		"db/state/sorted.go": `package state

import "cmp"

type Sorted[T cmp.Ordered] struct{}
`,
	})

	files, unassertable, err := AssertionFiles(root, "example.com/m", []Claim{
		{File: "db/state/sorted.go", Decl: "Sorted", Rules: []string{"Demo.implemented_rule"}},
	})
	require.NoError(t, err)
	require.Empty(t, unassertable)

	body := string(files["db/state/"+AssertionsFile])
	require.Contains(t, body, `"cmp"`)
	require.Contains(t, body, "func _[T cmp.Ordered]() { var _ Sorted[T] }")
}

// A claim naming code that is not there cannot be turned into a reference, and
// silently emitting nothing would make the compile-time check weaker than the
// table it comes from.
func TestAssertionFilesRefuseAClaimNamingAbsentCode(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{
		"spec/lean/Archival/Demo.lean": leanModule,
		"db/state/thing.go":            "package state\n",
	})

	_, _, err := AssertionFiles(root, "example.com/m", []Claim{{File: "db/state/thing.go", Decl: "gone"}})
	require.ErrorContains(t, err, "gone")
}

// The repository's own claims, as the check that the generated files on disk
// are the ones the table implies.
func TestTheGeneratedAssertionsAreCurrent(t *testing.T) {
	root := repoRoot(t)

	body, err := readFile(root, "spec/lean/implementations.json")
	require.NoError(t, err)
	recorded, err := ParseLedger(body)
	require.NoError(t, err)

	mod, err := readFile(root, "go.mod")
	require.NoError(t, err)
	files, _, err := AssertionFiles(root, ModulePath(string(mod)), recorded)
	require.NoError(t, err)
	require.NotEmpty(t, files)

	for rel, want := range files {
		got, err := readFile(root, rel)
		require.NoErrorf(t, err, "%s is missing; regenerate with: go run ./spec/trace/cmd/spectrace -assert", rel)
		require.Equalf(t, string(want), string(got),
			"%s is stale; regenerate with: go run ./spec/trace/cmd/spectrace -assert", rel)
	}
}

// A claim's rules are referenced as constants too, so the compiler checks both
// ends of the mapping: the code still exists, and the spec still declares the
// rule it is claimed to carry.
func TestAssertionsReferenceTheRuleConstants(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{
		"spec/lean/Archival/Demo.lean": leanModule,
		"db/kv/step.go":                "package kv\n\nfunc ToTxNum() {}\n",
	})

	files, _, err := AssertionFiles(root, "example.com/m", []Claim{
		{File: "db/kv/step.go", Decl: "ToTxNum", Rules: []string{"Demo.implemented_rule"}},
	})
	require.NoError(t, err)

	body := string(files["db/kv/"+AssertionsFile])
	require.Contains(t, body, `"example.com/m/spec/traced"`)
	require.Contains(t, body, "var _ = traced.Demo_implemented_rule")
	require.Contains(t, body, "var _ = ToTxNum")
}
