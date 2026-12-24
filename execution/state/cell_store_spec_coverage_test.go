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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// This is the pin between the specified behaviour and the test coverage proving the code
// fulfils it. The specified behaviour is the Lean theorem set
// (cell-store-lean/CellStore.lean, namespace Lifecycle), whose totality checker guarantees
// the case partition is exhaustive — so "as complete as we can" is measurable, not a hope.
// Each specified read-rule MUST have a named TestReadRule_<ID>_* test. A rule with no test is
// a provable coverage gap, and this checker fails on it.
//
// specReadRules mirrors the Lean Lifecycle theorems (A1/A3/B3/XB1/XB2/XB4). It is kept in sync
// with Lean by regeneration (the Lean partition is the source of truth); growing the partition
// adds an ID here, which then demands a TestReadRule_<ID>_* test — closing the loop.
//
// LIMITATION: this checks a NAMING bijection (every rule ID has a same-named test, and vice
// versa). It does NOT check a test exercises its rule, nor that the production code conforms to
// the Lean model, nor is the ID list derived from the spec — it is hand-synced. A value-shortcut
// that contradicts a proven rule passes this check untouched. Executable spec↔code conformance
// (go generate processing the spec + Go AST, Lean-driven linting) is tracked in #27630.
var specReadRules = []string{"A1", "A3", "B3", "XB1", "XB2", "XB4"}

func TestSpecCoverage_EveryReadRuleHasATest(t *testing.T) {
	t.Parallel()
	names := testFuncNamesInPackage(t)

	spec := make(map[string]bool, len(specReadRules))
	for _, id := range specReadRules {
		spec[id] = true
	}

	// Direction 1 — gap: a specified rule with no test.
	for id := range spec {
		re := regexp.MustCompile(`^TestReadRule_` + regexp.QuoteMeta(id) + `_`)
		require.Truef(t, slices.ContainsFunc(names, re.MatchString),
			"specified read-rule %s has no TestReadRule_%s_* test — coverage gap against the Lean spec", id, id)
	}

	// Direction 2 — orphan: a TestReadRule_<ID>_ naming a rule the spec doesn't list (drift the
	// other way — the Lean spec must gain that rule, or the test is misnamed).
	reID := regexp.MustCompile(`^TestReadRule_([A-Za-z0-9]+)_`)
	for _, n := range names {
		if m := reID.FindStringSubmatch(n); m != nil {
			require.Truef(t, spec[m[1]],
				"test %s names read-rule %s, which is not in the Lean spec — add it to the spec or rename the test", n, m[1])
		}
	}
}

func testFuncNamesInPackage(t *testing.T) []string {
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	fset := token.NewFileSet()
	var out []string
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, e.Name(), nil, 0)
		require.NoError(t, err)
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || !strings.HasPrefix(fn.Name.Name, "Test") {
				continue
			}
			out = append(out, fn.Name.Name)
		}
	}
	return out
}
