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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTheRenderedRecordMatchesTheLedger(t *testing.T) {
	root := repoRoot(t)

	body, err := os.ReadFile(filepath.Join(root, "spec", "lean", "implementations.json"))
	require.NoError(t, err)
	recorded, err := ParseLedger(body)
	require.NoError(t, err)

	mod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	require.NoError(t, err)
	leanDirs, err := LeanModuleDirs(root)
	require.NoError(t, err)
	rendered, err := MarshalGodoc(ModulePath(string(mod)), leanDirs, recorded)
	require.NoError(t, err)

	checkedIn, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(GodocPath)))
	require.NoError(t, err)
	require.Equal(t, string(rendered), string(checkedIn),
		"%s is stale; regenerate with: go run ./spec/trace/cmd/spectrace -godoc", GodocPath)
}

func TestTheModulePathComesFromGoMod(t *testing.T) {
	require.Equal(t, "github.com/erigontech/erigon",
		ModulePath("module github.com/erigontech/erigon\n\ngo 1.26.8\n"))
	require.Empty(t, ModulePath("go 1.26.8\n"))
}

func TestAnUnexportedDeclarationIsNamedRatherThanLinked(t *testing.T) {
	const mod = "example.com/m"
	require.Equal(t, mod+"/db/state.Aggregator.OpenFolder",
		docLink(mod, Claim{File: "db/state/aggregator.go", Decl: "Aggregator.OpenFolder"}))
	require.Empty(t, docLink(mod, Claim{File: "db/state/history.go", Decl: "contiguousEnd"}))
	require.Empty(t, docLink(mod, Claim{File: "db/state/history.go", Decl: "Aggregator.lower"}))
}

func TestTwoDeclarationsOfOneNameGetDistinctEntries(t *testing.T) {
	taken := map[string]bool{}
	first := ident(Claim{File: "db/state/history.go", Decl: "contiguousEnd"}, taken)
	second := ident(Claim{File: "execution/state/trie.go", Decl: "contiguousEnd"}, taken)
	require.Equal(t, "StateContiguousEnd", first)
	require.Equal(t, "StateContiguousEnd2", second)
}
