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
	"fmt"
	"go/ast"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Uncalled reports claimed declarations that no production code reaches.
//
// A rule translated into code nothing calls has no effect on the running node,
// so the translation is not finished however well the code is tested. Tests
// and the generated assertions file are not callers: the assertions reference
// every claim by construction, so counting them would answer the question with
// its own premise.
func Uncalled(root string, claims []Claim) ([]string, error) {
	used, err := productionIdents(root)
	if err != nil {
		return nil, err
	}

	var out []string
	for _, c := range claims {
		name := c.Decl
		if dot := strings.LastIndex(name, "."); dot >= 0 {
			name = name[dot+1:]
		}
		if _, ok := used[name]; ok {
			continue
		}
		out = append(out, fmt.Sprintf("%s: %s carries %s and no production code calls it",
			c.File, c.Decl, strings.Join(c.Rules, ", ")))
	}
	sort.Strings(out)
	return out, nil
}

// productionIdents is every name production code mentions other than where it
// is declared, so a declaration's own name does not answer for it.
func productionIdents(root string) (map[string]struct{}, error) {
	used := map[string]struct{}{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if _, skip := skipDirs[d.Name()]; skip {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || name == AssertionsFile {
			return nil
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		_, file, err := parse(path, string(body))
		if err != nil {
			return nil
		}
		collectIdents(file, used)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return used, nil
}

func collectIdents(file *ast.File, used map[string]struct{}) {
	declared := map[*ast.Ident]struct{}{}
	ast.Inspect(file, func(n ast.Node) bool {
		switch d := n.(type) {
		case *ast.FuncDecl:
			declared[d.Name] = struct{}{}
		case *ast.TypeSpec:
			declared[d.Name] = struct{}{}
		case *ast.ValueSpec:
			for _, id := range d.Names {
				declared[id] = struct{}{}
			}
		}
		return true
	})
	ast.Inspect(file, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok {
			if _, isDecl := declared[id]; !isDecl {
				used[id.Name] = struct{}{}
			}
		}
		return true
	})
}
