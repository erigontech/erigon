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
	"slices"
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
	// Ref is a Go declaration that references this one, for the generated
	// compile-time assertions. A generic declaration is referenced through its
	// own type parameters rather than an invented instantiation.
	Ref string
	// RefImports are the import paths Ref needs, which a copied constraint can
	// introduce.
	RefImports []string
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
	refs := newReferencer(fset, file)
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
				Name:       name,
				StartLine:  fset.Position(decl.Pos()).Line,
				EndLine:    fset.Position(decl.End()).Line,
				IsFunc:     true,
				Hash:       hashNode(fset, strippedDecl(decl)),
				Ref:        refs.forFunc(decl),
				RefImports: refs.taken,
			}, decl.Doc)
		case *ast.GenDecl:
			if name := genDeclName(decl); name != "" {
				remember(Decl{
					Name:       name,
					StartLine:  fset.Position(decl.Pos()).Line,
					EndLine:    fset.Position(decl.End()).Line,
					Hash:       hashNode(fset, strippedDecl(decl)),
					Ref:        refs.forBlock(decl),
					RefImports: refs.taken,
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
					Name:       name,
					StartLine:  fset.Position(spec.Pos()).Line,
					EndLine:    fset.Position(spec.End()).Line,
					Hash:       hashNode(fset, strippedSpec(spec)),
					Ref:        refs.forSpec(spec),
					RefImports: refs.taken,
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

// referencer writes, for each declaration, a declaration that references it
// and compiles in the same package. A generic declaration is referenced
// through a blank function whose type parameters are copied from the
// declaration's own, so nothing about the instantiation is invented.
type referencer struct {
	fset       *token.FileSet
	typeParams map[string]*ast.FieldList
	imports    map[string]string
	taken      []string
}

func newReferencer(fset *token.FileSet, file *ast.File) *referencer {
	r := &referencer{
		fset:       fset,
		typeParams: map[string]*ast.FieldList{},
		imports:    map[string]string{},
	}
	for _, top := range file.Decls {
		gen, ok := top.(*ast.GenDecl)
		if !ok {
			continue
		}
		for _, spec := range gen.Specs {
			if ts, is := spec.(*ast.TypeSpec); is && ts.TypeParams != nil {
				r.typeParams[ts.Name.Name] = ts.TypeParams
			}
		}
	}
	for _, imp := range file.Imports {
		path := strings.Trim(imp.Path.Value, `"`)
		name := path[strings.LastIndex(path, "/")+1:]
		if imp.Name != nil {
			name = imp.Name.Name
		}
		r.imports[name] = path
	}
	return r
}

func (r *referencer) forFunc(decl *ast.FuncDecl) string {
	if decl.Recv == nil || len(decl.Recv.List) == 0 {
		if decl.Type.TypeParams == nil {
			return r.plain("var _ = " + decl.Name.Name)
		}
		params, args := r.params(decl.Type.TypeParams, nil)
		return r.generic(params, "_ = "+decl.Name.Name+args)
	}
	recv := decl.Recv.List[0].Type
	receiver := receiverName(recv)
	if receiver == "" {
		return ""
	}
	star := ""
	if _, pointer := recv.(*ast.StarExpr); pointer {
		star = "*"
	}
	names := receiverTypeArgs(recv)
	if len(names) == 0 {
		if star == "" {
			return r.plain("var _ = " + receiver + "." + decl.Name.Name)
		}
		return r.plain("var _ = (*" + receiver + ")." + decl.Name.Name)
	}
	params, args := r.params(r.typeParams[receiver], names)
	if params == "" {
		return ""
	}
	return r.generic(params, "_ = ("+star+receiver+args+")."+decl.Name.Name)
}

func (r *referencer) forSpec(spec ast.Spec) string {
	switch s := spec.(type) {
	case *ast.TypeSpec:
		if s.TypeParams == nil {
			return r.plain("var _ " + s.Name.Name)
		}
		params, args := r.params(s.TypeParams, nil)
		return r.generic(params, "var _ "+s.Name.Name+args)
	case *ast.ValueSpec:
		if len(s.Names) > 0 {
			return r.plain("var _ = " + s.Names[0].Name)
		}
	}
	return ""
}

func (r *referencer) forBlock(decl *ast.GenDecl) string {
	for _, spec := range decl.Specs {
		if ref := r.forSpec(spec); ref != "" {
			return ref
		}
	}
	return ""
}

func (r *referencer) plain(ref string) string {
	r.taken = nil
	return ref
}

func (r *referencer) generic(params, body string) string {
	return "func _" + params + "() { " + body + " }"
}

// params renders a type parameter list twice: as the blank function's own
// parameters, constraints included, and as the arguments that instantiate the
// declaration. names, when given, replaces the parameter names with the ones a
// method's receiver uses, since a method may rename them.
func (r *referencer) params(list *ast.FieldList, names []string) (string, string) {
	r.taken = nil
	if list == nil {
		return "", ""
	}
	var declared, args []string
	position := 0
	for _, field := range list.List {
		constraint, err := render(r.fset, field.Type)
		if err != nil {
			return "", ""
		}
		r.note(field.Type)
		for _, ident := range field.Names {
			name := ident.Name
			if names != nil {
				if position >= len(names) {
					return "", ""
				}
				name = names[position]
			}
			position++
			declared = append(declared, name+" "+constraint)
			args = append(args, name)
		}
	}
	if len(args) == 0 {
		return "", ""
	}
	return "[" + strings.Join(declared, ", ") + "]", "[" + strings.Join(args, ", ") + "]"
}

// note records the imports a copied constraint needs, which is the one way a
// reference can fail to compile for a reason of its own.
func (r *referencer) note(expr ast.Expr) {
	ast.Inspect(expr, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if qualifier, is := sel.X.(*ast.Ident); is {
			if path, known := r.imports[qualifier.Name]; known && !slices.Contains(r.taken, path) {
				r.taken = append(r.taken, path)
			}
		}
		return true
	})
}

func render(fset *token.FileSet, node ast.Node) (string, error) {
	var b strings.Builder
	if err := printer.Fprint(&b, fset, node); err != nil {
		return "", err
	}
	return b.String(), nil
}

// receiverTypeArgs names the type parameters a method's receiver declares, in
// order, which is how a method refers to its type's parameters.
func receiverTypeArgs(expr ast.Expr) []string {
	switch t := expr.(type) {
	case *ast.StarExpr:
		return receiverTypeArgs(t.X)
	case *ast.IndexExpr:
		if ident, ok := t.Index.(*ast.Ident); ok {
			return []string{ident.Name}
		}
	case *ast.IndexListExpr:
		var out []string
		for _, index := range t.Indices {
			ident, ok := index.(*ast.Ident)
			if !ok {
				return nil
			}
			out = append(out, ident.Name)
		}
		return out
	}
	return nil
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
