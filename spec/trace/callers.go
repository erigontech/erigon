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
	"path"
	"path/filepath"
	"sort"
	"strings"
)

// Uncalled reports claimed declarations that no production code reaches,
// separating a rule a test reaches from one nothing reaches at all.
//
// A rule translated into code nothing calls has no effect on the running node,
// so the translation is not finished however well the code is tested. Test
// wiring and no wiring are both unfinished, but they are different states: the
// first runs the rule only where the test stands in for the node, the second
// runs it nowhere. The generated assertions file is not a caller either, since
// it references every claim by construction and would answer the question with
// its own premise.
//
// A bare mention counts only inside the declaring package; elsewhere a
// reference must be qualified by an import of that package, so an unrelated
// identifier of the same name does not answer for a claim. A method is matched
// by its selector alone, since resolving the receiver's type would need the
// type checker and the looser reading errs towards called.
func Uncalled(root string, claims []Claim) (CallSites, error) {
	var sites CallSites
	prod, tests, err := callers(root)
	if err != nil {
		return sites, err
	}

	for _, c := range claims {
		if prod.reaches(c) {
			continue
		}
		finding := fmt.Sprintf("%s: %s carries %s", c.File, c.Decl, strings.Join(c.Rules, ", "))
		if tests.reaches(c) {
			sites.TestOnly = append(sites.TestOnly, finding+" and only tests call it")
			continue
		}
		sites.Unreached = append(sites.Unreached, finding+" and nothing calls it")
	}
	sort.Strings(sites.TestOnly)
	sort.Strings(sites.Unreached)
	return sites, nil
}

// CallSites splits claimed declarations by what reaches them. Both states are
// unfinished; they differ in what finishing them takes.
type CallSites struct {
	// TestOnly is reached by tests and by no production code: the rule runs
	// where a test stands in for the node and nowhere else, so it needs
	// wiring into the path the test fakes.
	TestOnly []string
	// Unreached is reached by nothing at all, so it needs a caller or a
	// retraction.
	Unreached []string
}

func (c CallSites) All() []string {
	return append(append([]string{}, c.Unreached...), c.TestOnly...)
}

// references is what production code mentions, kept apart by how a reader of
// the claim would have to resolve it.
type references struct {
	// inPackage are bare mentions, keyed by the directory of the file making
	// them: a bare name resolves to a declaration in its own package.
	inPackage map[string]map[string]struct{}
	// qualified are selector mentions keyed by the directory the selector's
	// package alias was imported from.
	qualified map[string]map[string]struct{}
	// selectors are every selected name, whatever it was selected on, which is
	// all a method can be matched by without a type checker.
	selectors map[string]struct{}
}

func (r references) reaches(c Claim) bool {
	name := c.Decl
	method := false
	if dot := strings.LastIndex(name, "."); dot >= 0 {
		name, method = name[dot+1:], true
	}
	if method {
		_, ok := r.selectors[name]
		return ok
	}
	dir := path.Dir(c.File)
	if _, ok := r.inPackage[dir][name]; ok {
		return true
	}
	_, ok := r.qualified[dir][name]
	return ok
}

func newReferences() references {
	return references{
		inPackage: map[string]map[string]struct{}{},
		qualified: map[string]map[string]struct{}{},
		selectors: map[string]struct{}{},
	}
}

// callers walks the tree once and keeps what production code mentions apart
// from what tests mention.
func callers(root string) (prod, tests references, err error) {
	prod, tests = newReferences(), newReferences()
	modulePath, err := moduleOf(root)
	if err != nil {
		return prod, tests, err
	}

	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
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
		if !strings.HasSuffix(name, ".go") || name == AssertionsFile {
			return nil
		}
		refs := prod
		if strings.HasSuffix(name, "_test.go") {
			refs = tests
		}
		body, readErr := os.ReadFile(p)
		if readErr != nil {
			return readErr
		}
		_, file, parseErr := parse(p, string(body))
		if parseErr != nil {
			return nil
		}
		rel, relErr := filepath.Rel(root, p)
		if relErr != nil {
			return relErr
		}
		refs.collect(path.Dir(filepath.ToSlash(rel)), file, modulePath)
		return nil
	})
	return prod, tests, err
}

// collect records one file's mentions. dir is the file's own directory, which
// is the package a bare name resolves in.
func (r references) collect(dir string, file *ast.File, modulePath string) {
	imports := map[string]string{}
	for _, spec := range file.Imports {
		p := strings.Trim(spec.Path.Value, `"`)
		if modulePath == "" || !strings.HasPrefix(p, modulePath+"/") {
			continue
		}
		target := strings.TrimPrefix(p, modulePath+"/")
		alias := path.Base(target)
		if spec.Name != nil {
			alias = spec.Name.Name
		}
		imports[alias] = target
	}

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

	selected := map[*ast.Ident]struct{}{}
	ast.Inspect(file, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		selected[sel.Sel] = struct{}{}
		r.selectors[sel.Sel.Name] = struct{}{}
		if pkg, isIdent := sel.X.(*ast.Ident); isIdent {
			if target, imported := imports[pkg.Name]; imported {
				add(r.qualified, target, sel.Sel.Name)
			}
		}
		return true
	})

	ast.Inspect(file, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if !ok {
			return true
		}
		if _, isDecl := declared[id]; isDecl {
			return true
		}
		if _, isSel := selected[id]; isSel {
			return true
		}
		add(r.inPackage, dir, id.Name)
		return true
	})
}

func add(m map[string]map[string]struct{}, key, name string) {
	if m[key] == nil {
		m[key] = map[string]struct{}{}
	}
	m[key][name] = struct{}{}
}

// moduleOf reads the module path, which is what tells an import of this
// repository from an import of a dependency. A tree without a go.mod resolves
// no qualified reference, which errs towards reporting a claim as uncalled.
func moduleOf(root string) (string, error) {
	body, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", err
	}
	for line := range strings.SplitSeq(string(body), "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "module "); ok {
			return strings.TrimSpace(rest), nil
		}
	}
	return "", nil
}
