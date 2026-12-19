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

// A rule whose code nothing in production reaches is not implemented, however
// well it is tested: the translation has no effect on the running node. The
// generated assertions file references every claim by construction, so it must
// not be allowed to answer the question.
func TestUncalled_AGeneratedAssertionIsNotACaller(t *testing.T) {
	t.Parallel()
	root := fixture(t, map[string]string{
		"pkg/code.go": `package pkg

func Wired() {}

func Stranded() {}

func caller() { Wired() }
`,
		"pkg/" + AssertionsFile: `package pkg

var _ = Wired
var _ = Stranded
`,
		"pkg/code_test.go": `package pkg

func TestStranded() { Stranded() }
`,
	})

	claims := []Claim{
		{File: "pkg/code.go", Decl: "Wired", Rules: []string{"M.wired"}},
		{File: "pkg/code.go", Decl: "Stranded", Rules: []string{"M.stranded"}},
	}

	uncalled, err := Uncalled(root, claims)
	require.NoError(t, err)
	require.Len(t, uncalled, 1)
	require.Contains(t, uncalled[0], "Stranded")
	require.Contains(t, uncalled[0], "M.stranded")
}

// A method reached through the interface it satisfies is called: the selector
// at the call site names it even though the concrete type does not appear.
func TestUncalled_AMethodReachedThroughASelectorIsCalled(t *testing.T) {
	t.Parallel()
	root := fixture(t, map[string]string{
		"pkg/code.go": `package pkg

type Impl struct{}

func (Impl) Attests() bool { return true }

type attester interface{ Attests() bool }

func use(a attester) bool { return a.Attests() }
`,
	})

	uncalled, err := Uncalled(root, []Claim{
		{File: "pkg/code.go", Decl: "Impl.Attests", Rules: []string{"M.attests"}},
	})
	require.NoError(t, err)
	require.Empty(t, uncalled)
}

// An identifier that merely shares a name answers for nothing: a bare mention
// counts only inside the declaring package, and elsewhere only when qualified
// by an import of it.
func TestUncalled_ASameNamedIdentifierElsewhereIsNotACaller(t *testing.T) {
	t.Parallel()
	root := fixture(t, map[string]string{
		"pkg/code.go": `package pkg

func Complete() {}
`,
		"other/other.go": `package other

type thing struct{ Complete bool }

func use() bool { var t thing; return t.Complete }
`,
	})

	uncalled, err := Uncalled(root, []Claim{
		{File: "pkg/code.go", Decl: "Complete", Rules: []string{"M.complete"}},
	})
	require.NoError(t, err)
	require.Len(t, uncalled, 1, "a field in another package is not a call to pkg.Complete")
}

// A cross-package call names the package it comes from, under whatever alias
// the importing file chose.
func TestUncalled_AQualifiedCallUnderAnAliasIsACaller(t *testing.T) {
	t.Parallel()
	root := fixture(t, map[string]string{
		"go.mod":      "module example.test\n\ngo 1.26\n",
		"pkg/code.go": "package pkg\n\nfunc Wired() {}\n",
		"other/other.go": `package other

import fs "example.test/pkg"

func use() { fs.Wired() }
`,
	})

	uncalled, err := Uncalled(root, []Claim{
		{File: "pkg/code.go", Decl: "Wired", Rules: []string{"M.wired"}},
	})
	require.NoError(t, err)
	require.Empty(t, uncalled)
}
