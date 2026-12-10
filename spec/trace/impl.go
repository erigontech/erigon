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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"sort"
	"strings"
)

// Decl is a Go declaration the traceability table can name as carrying a rule.
type Decl struct {
	Name      string
	StartLine int
	EndLine   int
	// IsFunc records whether the declaration has a body. Coverage counts
	// statements, so only a function can be judged by it; a constant or a type
	// is unmeasurable that way rather than unexercised.
	IsFunc bool
	// Hash identifies the declaration's code, with comments and whitespace
	// normalised away, so a reworded doc comment is not read as a changed
	// implementation and a rewritten body is.
	Hash string
}

// Impl is a tag resolved to the declaration it marks. Decl is empty when the
// tag names no declaration - a tag inside a function body, or trailing at the
// end of a file - which is a defect rather than a detail: a rule whose
// implementation cannot be located cannot be shown to be exercised either.
type Impl struct {
	Rule Tag
	Decl string
	Code Decl
}

// Declarations indexes one Go file's top-level declarations by the name a
// reader would use: a method under its receiver, a member of a grouped const
// or type block under its own name.
func Declarations(path, src string) (map[string]Decl, error) {
	fset, file, err := parse(path, src)
	if err != nil {
		return nil, err
	}
	byName, _ := index(fset, file)
	return byName, nil
}

// Implementations resolves every tag in one Go file to the declaration it
// marks. Several tags may mark one declaration: grouping rules into a single
// function is allowed, so long as each rule's result is observable.
//
// Resolution asks the AST which declaration a comment group is the doc of,
// rather than comparing line numbers. A comment carries no structure of its
// own, so the only defensible reading of "this tag marks that code" is the one
// the language itself makes, and a tag in a comment that is nobody's doc marks
// nothing.
func Implementations(path, src string) ([]Impl, error) {
	fset, file, err := parse(path, src)
	if err != nil {
		return nil, err
	}
	_, byDoc := index(fset, file)

	var out []Impl
	for _, group := range file.Comments {
		for _, line := range group.List {
			m := tagPattern.FindStringSubmatch(line.Text)
			if m == nil {
				continue
			}
			impl := Impl{Rule: Tag{
				File:       path,
				Line:       fset.Position(line.Slash).Line,
				Module:     m[2],
				Decl:       m[3],
				Deprecated: m[1] != "",
			}}
			if d, ok := byDoc[group]; ok {
				impl.Decl, impl.Code = d.Name, d
			}
			out = append(out, impl)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Rule.Line < out[j].Rule.Line })
	return out, nil
}

func parse(path, src string) (*token.FileSet, *ast.File, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, parser.ParseComments)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", path, err)
	}
	return fset, file, nil
}

// index reads one file's declarations twice over: by the name the table uses
// to assert a claim, and by the comment group that marks each one, which is
// how an advisory tag is attributed to code.
func index(fset *token.FileSet, file *ast.File) (map[string]Decl, map[*ast.CommentGroup]Decl) {
	byName := map[string]Decl{}
	byDoc := map[*ast.CommentGroup]Decl{}
	remember := func(d Decl, doc *ast.CommentGroup) {
		byName[d.Name] = d
		if doc != nil {
			byDoc[doc] = d
		}
	}
	for _, top := range file.Decls {
		switch decl := top.(type) {
		case *ast.FuncDecl:
			name := decl.Name.Name
			if decl.Recv != nil && len(decl.Recv.List) > 0 {
				name = receiverName(decl.Recv.List[0].Type) + "." + name
			}
			remember(Decl{
				Name:      name,
				StartLine: fset.Position(decl.Pos()).Line,
				EndLine:   fset.Position(decl.End()).Line,
				IsFunc:    true,
				Hash:      hashNode(fset, strippedDecl(decl)),
			}, decl.Doc)
		case *ast.GenDecl:
			if name := genDeclName(decl); name != "" {
				remember(Decl{
					Name:      name,
					StartLine: fset.Position(decl.Pos()).Line,
					EndLine:   fset.Position(decl.End()).Line,
					Hash:      hashNode(fset, strippedDecl(decl)),
				}, decl.Doc)
			}
			// A member of a grouped declaration is nameable and taggable in
			// its own right, so a claim about one member is about that member
			// and not about the block.
			for _, spec := range decl.Specs {
				name, doc := specName(spec)
				if name == "" {
					continue
				}
				remember(Decl{
					Name:      name,
					StartLine: fset.Position(spec.Pos()).Line,
					EndLine:   fset.Position(spec.End()).Line,
					Hash:      hashNode(fset, strippedSpec(spec)),
				}, doc)
			}
		}
	}
	return byName, byDoc
}

// hashNode identifies a declaration by its code alone. Whitespace is
// normalised so a reflow is not a change, and the printed form carries no
// comments, so the hash answers one question only: has the code a claim points
// at been rewritten since someone last read the rule against it?
func hashNode(fset *token.FileSet, node ast.Node) string {
	var b strings.Builder
	if err := printer.Fprint(&b, fset, node); err != nil {
		return ""
	}
	sum := sha256.Sum256([]byte(strings.Join(strings.Fields(b.String()), " ")))
	return hex.EncodeToString(sum[:])[:16]
}

func strippedDecl(decl ast.Decl) ast.Node {
	switch d := decl.(type) {
	case *ast.FuncDecl:
		copied := *d
		copied.Doc = nil
		return &copied
	case *ast.GenDecl:
		copied := *d
		copied.Doc = nil
		copied.Specs = make([]ast.Spec, 0, len(d.Specs))
		for _, spec := range d.Specs {
			copied.Specs = append(copied.Specs, strippedSpec(spec))
		}
		return &copied
	}
	return decl
}

func strippedSpec(spec ast.Spec) ast.Spec {
	switch s := spec.(type) {
	case *ast.TypeSpec:
		copied := *s
		copied.Doc, copied.Comment = nil, nil
		return &copied
	case *ast.ValueSpec:
		copied := *s
		copied.Doc, copied.Comment = nil, nil
		return &copied
	}
	return spec
}

// specName names one spec of a grouped declaration and returns its own doc
// comment, which is what attributes a tag to it.
func specName(spec ast.Spec) (name string, doc *ast.CommentGroup) {
	switch s := spec.(type) {
	case *ast.TypeSpec:
		return s.Name.Name, s.Doc
	case *ast.ValueSpec:
		if len(s.Names) > 0 {
			return s.Names[0].Name, s.Doc
		}
	}
	return "", nil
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
