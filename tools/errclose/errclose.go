// Copyright 2027 The Erigon Authors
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

package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"regexp"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/ctrlflow"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
	"golang.org/x/tools/go/cfg"
)

var analyzer = &analysis.Analyzer{
	Name:     "errclose",
	Doc:      "a constructor that returns an error first closes what it opened",
	Requires: []*analysis.Analyzer{inspect.Analyzer, ctrlflow.Analyzer},
	Run:      run,
}

var (
	constructs = regexp.MustCompile(`(?i)^(new|open|create|dial|listen|begin|start|make|setup)`)
	releases   = regexp.MustCompile(`(?i)^(must)?(close|stop|unlock|rollback|commit|shutdown|release|destroy|cleanup|abort|discard|teardown|dispose|cancel)`)
)

func run(pass *analysis.Pass) (any, error) {
	in := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	cfgs := pass.ResultOf[ctrlflow.Analyzer].(*ctrlflow.CFGs)
	in.Preorder([]ast.Node{(*ast.FuncDecl)(nil), (*ast.FuncLit)(nil)}, func(n ast.Node) {
		var g *cfg.CFG
		var ft *ast.FuncType
		var body *ast.BlockStmt
		switch n := n.(type) {
		case *ast.FuncDecl:
			if n.Body == nil {
				return
			}
			g, ft, body = cfgs.FuncDecl(n), n.Type, n.Body
		case *ast.FuncLit:
			g, ft, body = cfgs.FuncLit(n), n.Type, n.Body
		}
		name := ""
		if d, ok := n.(*ast.FuncDecl); ok {
			name = d.Name.Name
		}
		if g == nil || !isConstructor(pass, name, ft) || strings.HasSuffix(pass.Fset.File(n.Pos()).Name(), "_test.go") {
			return
		}
		checkFunc(pass, g, body)
	})
	return nil, nil
}

func returnsError(pass *analysis.Pass, ft *ast.FuncType) bool {
	if ft.Results == nil || len(ft.Results.List) == 0 {
		return false
	}
	return isError(pass.TypesInfo.TypeOf(ft.Results.List[len(ft.Results.List)-1].Type))
}

func isError(t types.Type) bool {
	return t != nil && types.Identical(t, types.Universe.Lookup("error").Type())
}

// open is one call that opens a resource: owner is the local variable that holds it.
type open struct {
	stmt  ast.Node
	call  *ast.CallExpr
	owner *types.Var
	err   *types.Var
	// cleanup is the function returned next to the resource: db, closeDB, err := openDB()
	cleanup *types.Var
	// gates are the other results, such as ok in db, ok, err := tryOpen(): they tell whether the resource is open
	gates map[*types.Var]bool
}

// isConstructor reports whether the function returns an error, and next to it a resource that its caller closes.
func isConstructor(pass *analysis.Pass, name string, ft *ast.FuncType) bool {
	return returnsError(pass, ft) && (constructs.MatchString(name) && ft.Results.NumFields() > 1 ||
		slices.ContainsFunc(ft.Results.List, func(f *ast.Field) bool { return closable(pass.TypesInfo.TypeOf(f.Type)) }))
}

func checkFunc(pass *analysis.Pass, g *cfg.CFG, body *ast.BlockStmt) {
	for _, b := range g.Blocks {
		if !b.Live {
			continue
		}
		for i, n := range b.Nodes {
			if o := openedBy(pass, n, body); o != nil {
				if ret := leak(pass, o, b, i+1, body); ret != nil {
					pass.ReportRangef(ret, "%s (line %d) stays open when this error returns: close it first", o.owner.Name(), pass.Fset.Position(o.call.Pos()).Line)
				}
			}
		}
	}
}

func openedBy(pass *analysis.Pass, n ast.Node, body *ast.BlockStmt) *open {
	as, ok := n.(*ast.AssignStmt)
	if !ok || len(as.Rhs) != 1 {
		return nil
	}
	call, ok := ast.Unparen(as.Rhs[0]).(*ast.CallExpr)
	if !ok || borrows(pass, call) {
		return nil
	}
	var o *open
	var err, cleanup *types.Var
	gates := map[*types.Var]bool{}
	for _, l := range as.Lhs {
		v := rootVar(pass, l)
		if v == nil {
			continue
		}
		t := pass.TypesInfo.TypeOf(l)
		if isError(t) {
			err = v
			continue
		}
		if sig, ok := t.Underlying().(*types.Signature); ok && sig.Params().Len() == 0 {
			cleanup = v
			continue
		}
		// A parameter, receiver or outer variable outlives the function: its owner closes it.
		if !closable(t) {
			gates[v] = true
		} else if o == nil && isLocal(v, body) {
			o = &open{stmt: n, call: call, owner: v}
		}
	}
	if o == nil || err == nil {
		return nil
	}
	o.err, o.cleanup, o.gates = err, cleanup, gates
	return o
}

// borrows reports a call whose result the function does not own: a view of the caller's bytes,
// or a resource that the test closes.
func borrows(pass *analysis.Pass, call *ast.CallExpr) bool {
	return strings.HasSuffix(calleeName(call), "OnBytes") || slices.ContainsFunc(call.Args, func(a ast.Expr) bool {
		t := pass.TypesInfo.TypeOf(a)
		if t == nil {
			return false
		}
		obj, _, _ := types.LookupFieldOrMethod(t, true, nil, "Cleanup")
		_, ok := obj.(*types.Func)
		return ok
	})
}

func calleeName(c *ast.CallExpr) string {
	f := ast.Unparen(c.Fun)
	switch x := f.(type) {
	case *ast.IndexExpr:
		f = x.X
	case *ast.IndexListExpr:
		f = x.X
	}
	switch f := f.(type) {
	case *ast.Ident:
		return f.Name
	case *ast.SelectorExpr:
		return f.Sel.Name
	}
	return ""
}

func closable(t types.Type) bool {
	if t == nil || types.TypeString(t, nil) == "reflect.Value" {
		return false
	}
	for _, name := range []string{"Close", "Rollback", "Stop"} {
		obj, _, _ := types.LookupFieldOrMethod(t, true, nil, name)
		f, ok := obj.(*types.Func)
		if ok && f.Signature().Params().Len() == 0 {
			return true
		}
	}
	return false
}

// rootVar is x of x, x.f and x.f[i].
func rootVar(pass *analysis.Pass, e ast.Expr) *types.Var {
	for {
		switch x := e.(type) {
		case *ast.Ident:
			v, _ := pass.TypesInfo.ObjectOf(x).(*types.Var)
			return v
		case *ast.SelectorExpr:
			e = x.X
		case *ast.IndexExpr:
			e = x.X
		case *ast.ParenExpr:
			e = x.X
		case *ast.StarExpr:
			e = x.X
		case *ast.UnaryExpr:
			e = x.X
		case *ast.CallExpr:
			e = x.Fun
		default:
			return nil
		}
	}
}

func mentions(pass *analysis.Pass, n ast.Node, vs map[*types.Var]bool) bool {
	found := false
	ast.Inspect(n, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok {
			if v, ok := pass.TypesInfo.ObjectOf(id).(*types.Var); ok && vs[v] {
				found = true
			}
		}
		return !found
	})
	return found
}

type state struct {
	b *cfg.Block
	// errOfOpen: err still holds the result of the open call
	errOfOpen bool
}

// leak returns the first error return that o reaches while still open.
func leak(pass *analysis.Pass, o *open, start *cfg.Block, from int, body *ast.BlockStmt) *ast.ReturnStmt {
	holders := holdersOf(pass, o, body)
	if deferredBefore(pass, o, holders, body) {
		return nil
	}
	seen := map[state]bool{}
	var walk func(b *cfg.Block, from int, errOfOpen bool) *ast.ReturnStmt
	walk = func(b *cfg.Block, from int, errOfOpen bool) *ast.ReturnStmt {
		for _, n := range b.Nodes[from:] {
			if n == o.stmt {
				return nil
			}
			if r, ok := n.(*ast.ReturnStmt); ok {
				if len(r.Results) == 0 || mentions(pass, r, holders) {
					return nil
				}
				last := ast.Unparen(r.Results[len(r.Results)-1])
				if id, ok := last.(*ast.Ident); ok && id.Name == "nil" {
					return nil
				}
				return r
			}
			if handsOver(pass, n, o, holders, body) {
				return nil
			}
			if cond, ok := n.(ast.Expr); ok && mentions(pass, cond, o.gates) {
				return nil
			}
			if as, ok := n.(*ast.AssignStmt); ok {
				for _, l := range as.Lhs {
					if id, ok := l.(*ast.Ident); ok && pass.TypesInfo.ObjectOf(id) == o.err {
						errOfOpen = false
					}
				}
			}
		}
		succs := b.Succs
		if len(succs) == 2 && len(b.Nodes) > 0 {
			if cond, ok := b.Nodes[len(b.Nodes)-1].(ast.Expr); ok {
				if value, known := valueWhenOpen(pass, cond, o, errOfOpen); known && value {
					succs = succs[:1]
				} else if known {
					succs = succs[1:]
				}
			}
		}
		for _, s := range succs {
			st := state{s, errOfOpen}
			if seen[st] {
				continue
			}
			seen[st] = true
			if r := walk(s, 0, errOfOpen); r != nil {
				return r
			}
		}
		return nil
	}
	return walk(start, from, true)
}

// valueWhenOpen evaluates cond for an open resource: the owner is not nil, and err is nil while errOfOpen holds.
// known is false when that does not decide cond.
func valueWhenOpen(pass *analysis.Pass, cond ast.Expr, o *open, errOfOpen bool) (value, known bool) {
	isErr := func(e ast.Expr) bool { return errOfOpen && rootVar(pass, e) == o.err }
	switch c := ast.Unparen(cond).(type) {
	case *ast.UnaryExpr:
		if c.Op == token.NOT {
			value, known = valueWhenOpen(pass, c.X, o, errOfOpen)
			return !value, known
		}
	case *ast.BinaryExpr:
		switch c.Op {
		case token.LAND, token.LOR:
			x, xKnown := valueWhenOpen(pass, c.X, o, errOfOpen)
			y, yKnown := valueWhenOpen(pass, c.Y, o, errOfOpen)
			decisive := c.Op == token.LOR
			if xKnown && x == decisive || yKnown && y == decisive {
				return decisive, true
			}
			return !decisive, xKnown && yKnown
		case token.EQL, token.NEQ:
			if rootVar(pass, c.X) == o.owner && isNil(c.Y) {
				return c.Op == token.NEQ, true
			}
			if isErr(c.X) {
				return isNil(c.Y) == (c.Op == token.EQL), true
			}
		}
	case *ast.CallExpr:
		// errors.Is(err, target), os.IsNotExist(err)
		return false, slices.ContainsFunc(c.Args, isErr)
	}
	return false, false
}

func isNil(e ast.Expr) bool {
	id, ok := ast.Unparen(e).(*ast.Ident)
	return ok && id.Name == "nil"
}

// holdersOf is the owner and every local variable built from it, such as s in s := &S{db: db}.
func holdersOf(pass *analysis.Pass, o *open, body *ast.BlockStmt) map[*types.Var]bool {
	holders := map[*types.Var]bool{o.owner: true}
	if o.cleanup != nil {
		holders[o.cleanup] = true
	}
	for grown := true; grown; {
		grown = false
		ast.Inspect(body, func(n ast.Node) bool {
			as, ok := n.(*ast.AssignStmt)
			if !ok || as.Pos() < o.stmt.Pos() || as == o.stmt {
				return true
			}
			for i, l := range as.Lhs {
				v := rootVar(pass, l)
				if !isLocal(v, body) || holders[v] || !closable(v.Type()) {
					continue
				}
				r := as.Rhs[min(i, len(as.Rhs)-1)]
				if mentions(pass, r, holders) {
					holders[v] = true
					grown = true
				}
			}
			return true
		})
	}
	return holders
}

// deferredBefore reports whether a defer registered before the open call closes a holder:
// defer func() { if err != nil { x.Close() } }()
func deferredBefore(pass *analysis.Pass, o *open, holders map[*types.Var]bool, body *ast.BlockStmt) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if d, ok := n.(*ast.DeferStmt); ok && d.Pos() < o.stmt.Pos() {
			ast.Inspect(d, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				found = found || ok && closes(pass, call, o, holders)
				return !found
			})
		}
		return !found
	})
	return found
}

// handsOver reports whether n closes a holder, or gives it an owner that outlives the function.
func handsOver(pass *analysis.Pass, n ast.Node, o *open, holders map[*types.Var]bool, body *ast.BlockStmt) bool {
	found := false
	ast.Inspect(n, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.DeferStmt:
			found = found || mentions(pass, n, holders)
		case *ast.GoStmt:
			found = found || mentions(pass, n, holders)
		case *ast.FuncLit:
			found = found || mentions(pass, n, holders)
			return false
		case *ast.CallExpr:
			if closes(pass, n, o, holders) {
				found = true
			}
			if id, ok := n.Fun.(*ast.Ident); ok {
				if v, ok := pass.TypesInfo.ObjectOf(id).(*types.Var); ok && holders[v] {
					found = true
				}
			}
			if id, ok := n.Fun.(*ast.Ident); ok && id.Name == "append" && mentions(pass, n, holders) {
				found = true
			}
		case *ast.SendStmt:
			found = found || mentions(pass, n.Value, holders)
		case *ast.AssignStmt:
			for i, l := range n.Lhs {
				_, element := l.(*ast.IndexExpr)
				if (element || !isLocal(rootVar(pass, l), body)) && !isBlank(l) && mentions(pass, n.Rhs[min(i, len(n.Rhs)-1)], holders) {
					found = true
				}
			}
		}
		return !found
	})
	return found
}

// closes reports whether call closes a holder, or what the open call took: agg.Close() after db := New(agg).
func closes(pass *analysis.Pass, call *ast.CallExpr, o *open, holders map[*types.Var]bool) bool {
	if !releases.MatchString(calleeName(call)) {
		return false
	}
	if mentions(pass, call, holders) {
		return true
	}
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return false
	}
	closed := rootVar(pass, sel.X)
	return closed != nil && closable(closed.Type()) && mentions(pass, o.call, map[*types.Var]bool{closed: true})
}

func isLocal(v *types.Var, body *ast.BlockStmt) bool {
	return v != nil && v.Pos() >= body.Pos() && v.Pos() < body.End()
}

func isBlank(e ast.Expr) bool {
	id, ok := e.(*ast.Ident)
	return ok && id.Name == "_"
}
