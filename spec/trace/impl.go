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
	"go/parser"
	"go/token"
	"sort"
)

// Impl is a tag resolved to the declaration it marks. Decl is empty when the
// tag names no declaration - a tag inside a function body, or trailing at the
// end of a file - which is a defect rather than a detail: a rule whose
// implementation cannot be located cannot be shown to be exercised either.
type Impl struct {
	Rule      Tag
	Decl      string
	StartLine int
	EndLine   int
	// IsFunc records whether the declaration has a body. Coverage counts
	// statements, so only a function can be judged by it; a constant or a type
	// is unmeasurable that way rather than unexercised.
	IsFunc bool
}

// Implementations resolves every tag in one Go file to the declaration it
// marks. Several tags may mark one declaration: grouping rules into a single
// function is allowed, so long as each rule's result is observable.
func Implementations(path, src string) ([]Impl, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}

	type span struct {
		name              string
		first, start, end int
		isFunc            bool
	}
	var spans []span
	for _, d := range file.Decls {
		name, first, isFunc := "", fset.Position(d.Pos()).Line, false
		switch decl := d.(type) {
		case *ast.FuncDecl:
			name, isFunc = decl.Name.Name, true
			if decl.Recv != nil && len(decl.Recv.List) > 0 {
				name = receiverName(decl.Recv.List[0].Type) + "." + name
			}
			if decl.Doc != nil {
				first = fset.Position(decl.Doc.Pos()).Line
			}
		case *ast.GenDecl:
			if decl.Doc != nil {
				first = fset.Position(decl.Doc.Pos()).Line
			}
			name = genDeclName(decl)
			// A grouped declaration is a list of its own specs, each able to
			// carry a tag above it. Those come first, so a tag above one
			// resolves to that spec rather than to the whole block.
			if decl.Lparen.IsValid() {
				for _, sp := range decl.Specs {
					specName, docLine := specName(sp)
					if specName == "" {
						continue
					}
					at := fset.Position(sp.Pos()).Line
					if docLine == 0 {
						docLine = at
					} else {
						docLine = fset.Position(token.Pos(docLine)).Line
					}
					spans = append(spans, span{
						name:  specName,
						first: docLine,
						start: at,
						end:   fset.Position(sp.End()).Line,
					})
				}
			}
		}
		if name == "" {
			continue
		}
		spans = append(spans, span{
			name:   name,
			first:  first,
			start:  fset.Position(d.Pos()).Line,
			end:    fset.Position(d.End()).Line,
			isFunc: isFunc,
		})
	}

	var out []Impl
	for _, tag := range ParseTags(path, src) {
		impl := Impl{Rule: tag}
		for _, s := range spans {
			// The tag must sit in the declaration's doc comment: at or after
			// where the comment starts, and before the declaration itself.
			if tag.Line >= s.first && tag.Line < s.start {
				impl.Decl, impl.StartLine, impl.EndLine, impl.IsFunc = s.name, s.start, s.end, s.isFunc
				break
			}
		}
		out = append(out, impl)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Rule.Line < out[j].Rule.Line })
	return out, nil
}

// specName names one spec of a grouped declaration and reports where its own
// doc comment starts, so a tag above it is attributed to it.
func specName(spec ast.Spec) (name string, docPos int) {
	switch s := spec.(type) {
	case *ast.TypeSpec:
		if s.Doc != nil {
			docPos = int(s.Doc.Pos())
		}
		return s.Name.Name, docPos
	case *ast.ValueSpec:
		if s.Doc != nil {
			docPos = int(s.Doc.Pos())
		}
		if len(s.Names) > 0 {
			return s.Names[0].Name, docPos
		}
	}
	return "", 0
}

func receiverName(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.StarExpr:
		return receiverName(t.X)
	case *ast.Ident:
		return t.Name
	case *ast.IndexExpr:
		return receiverName(t.X)
	case *ast.IndexListExpr:
		return receiverName(t.X)
	}
	return ""
}

// genDeclName names a const, var or type block by its first specification,
// which is how a reader refers to it.
func genDeclName(decl *ast.GenDecl) string {
	for _, spec := range decl.Specs {
		switch s := spec.(type) {
		case *ast.TypeSpec:
			return s.Name.Name
		case *ast.ValueSpec:
			if len(s.Names) > 0 {
				return s.Names[0].Name
			}
		}
	}
	return ""
}
